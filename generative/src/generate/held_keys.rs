//! Erroring rows, drawn on purpose: the held-key tier's programs
//! (`docs/generative-test-suite.md` §10, "The oracle and erroring rows").
//!
//! A raising definition's derived field divides by `<slot> - K`, with no
//! `NULLIF`, so Postgres raises `division by zero` for exactly the rows whose
//! `slot` column is `K`. The engine holds those keys in quarantine, and the
//! held-key run ([`crate::run::run_convergence_with_held_keys`]) models them.
//! Which rows hit `K` is drawn, not left to chance: [`aim_rows`] sets the
//! column to `K` where a draw says so and moves every other value off it, so
//! the rate is the draw's, whatever the expression. Every other derived field
//! keeps the raise-free guard ([`crate::expr_gen::Profile::END_TO_END`]).
//!
//! The 1-1 `JOIN` and star programs do the same with one more field
//! ([`raising_join_definition`]) and aim the writes of the column it divides
//! by ([`aim_ops`]). A plain aggregate's raising field wraps the quotient in
//! `SUM`, `AVG` or `COUNT` ([`with_raising_aggregate`]), and its programs
//! move held keys between groups ([`hold_then_move`]). A `JOIN` aggregate's
//! raising fields do the same over one side's column each
//! ([`raising_join_aggregate_definition`]).

use trellis::dev::defs::ast::{Expr, Operator};

use super::{DerivedShape, Mutate, TableSpec, VALUE_MAX};

/// Which numeric column a raising field divides by.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DivisorSlot {
    C1,
    C2,
}

impl DivisorSlot {
    /// The [`super::DERIVED_SLOTS`] name of the column.
    fn slot(self) -> &'static str {
        match self {
            DivisorSlot::C1 => super::DERIVED_SLOTS[0].0,
            DivisorSlot::C2 => super::DERIVED_SLOTS[1].0,
        }
    }
}

/// `dividend / (<divisor> - trigger)`: raises `division by zero` for a row
/// whose `divisor` column is `trigger` and whose `dividend` is a number (a
/// `NULL` or `NaN` dividend gives `NULL` or `NaN`), and computes for every
/// other row.
pub fn raising_shape(dividend: Expr, divisor: DivisorSlot, trigger: i64) -> DerivedShape {
    DerivedShape::from_expr(Expr::BinaryOp {
        op: Operator::Divide,
        lhs: Box::new(dividend),
        rhs: Box::new(Expr::BinaryOp {
            op: Operator::Subtract,
            lhs: Box::new(Expr::Column(divisor.slot().to_string())),
            rhs: Box::new(Expr::NumberLiteral(trigger.to_string())),
        }),
    })
}

/// A value next to `trigger` in the `0..=VALUE_MAX` range, for a value that
/// must not hit it.
fn off(trigger: i64) -> i64 {
    (trigger + 1) % (VALUE_MAX + 1)
}

/// Aims `spec`'s writes of `divisor`'s column at `trigger`: the `i`th write
/// of that column (seeds first, then mutates, in order) is set to `trigger`
/// when `hits[i]` is true, and moved off it otherwise. A write past the end
/// of `hits` is a miss. Returns how many writes hit.
pub fn aim_rows(spec: &mut TableSpec, divisor: DivisorSlot, trigger: i64, hits: &[bool]) -> usize {
    let mut index = 0;
    let mut hit_count = 0;
    let mut aim = |value: &mut Option<i64>| {
        let hit = hits.get(index).copied().unwrap_or(false);
        index += 1;
        if hit {
            *value = Some(trigger);
            hit_count += 1;
        } else if *value == Some(trigger) {
            *value = Some(off(trigger));
        }
    };
    for (c1, c2) in &mut spec.seed_values {
        aim(match divisor {
            DivisorSlot::C1 => c1,
            DivisorSlot::C2 => c2,
        });
    }
    for mutate in &mut spec.mutates {
        match (mutate, divisor) {
            (
                Mutate::Update { c1: col, .. } | Mutate::DuplicateInsert { c1: col, .. },
                DivisorSlot::C1,
            )
            | (
                Mutate::Update { c2: col, .. } | Mutate::DuplicateInsert { c2: col, .. },
                DivisorSlot::C2,
            ) => aim(col),
            (Mutate::ToggleNull { value, .. }, DivisorSlot::C1) => {
                let mut v = Some(*value);
                aim(&mut v);
                *value = v.expect("aim keeps a value a value");
            }
            _ => {}
        }
    }
    hit_count
}

/// Holds a key that had a target row, then deletes it: the first mutate of
/// `spec` updates a seed whose `c2` misses `trigger` onto it (the `seed`th
/// such seed, wrapping), and a delete of that key goes in at mutate `at`
/// (clamped to the end). Its delete is parked like every change to a held
/// key, so the target row stays. Does nothing when every seed hits.
pub fn hold_then_delete(spec: &mut TableSpec, trigger: i64, seed: usize, at: usize) {
    hold_then(spec, trigger, seed, at, |pk| Mutate::Delete { pk });
}

/// [`hold_then_delete`] with a move to group `grain` in place of the
/// delete: the move is parked too, so the held key's contribution stays in
/// its old group and the new group lacks it.
pub fn hold_then_move(spec: &mut TableSpec, trigger: i64, seed: usize, at: usize, grain: i64) {
    hold_then(spec, trigger, seed, at, |pk| Mutate::MoveGroup {
        pk,
        grain: Some(grain),
    });
}

/// Updates the `seed`th seed whose `c2` misses `trigger` onto it as the
/// first mutate, and inserts `then(pk)` at mutate `at` (clamped).
fn hold_then(
    spec: &mut TableSpec,
    trigger: i64,
    seed: usize,
    at: usize,
    then: impl FnOnce(i64) -> Mutate,
) {
    let misses: Vec<usize> = (0..spec.seed_values.len())
        .filter(|&i| spec.seed_values[i].1 != Some(trigger))
        .collect();
    if misses.is_empty() {
        return;
    }
    let index = misses[seed % misses.len()];
    let pk = index as i64 + 1;
    spec.mutates.insert(
        0,
        Mutate::Update {
            pk,
            c1: spec.seed_values[index].0,
            c2: Some(trigger),
        },
    );
    let at = at.clamp(1, spec.mutates.len());
    spec.mutates.insert(at, then(pk));
}

/// The aggregate a group-basis definition's raising field wraps
/// ([`with_raising_aggregate`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RaisingAggregate {
    Sum,
    Avg,
    Count,
}

impl RaisingAggregate {
    pub fn name(self) -> &'static str {
        match self {
            RaisingAggregate::Sum => "SUM",
            RaisingAggregate::Avg => "AVG",
            RaisingAggregate::Count => "COUNT",
        }
    }
}

/// Gives `program`'s definition `def`, a plain aggregate, one more field,
/// [`RAISED_FIELD`]: `func(dividend / (c2 - trigger))` over its source's
/// columns, so a row whose `c2` is `trigger` makes the group's aggregate
/// raise `division by zero`, and the engine holds its key.
pub fn with_raising_aggregate(
    program: &mut crate::model::Program,
    def: usize,
    func: RaisingAggregate,
    dividend: Expr,
    trigger: i64,
) {
    let source = &program.defs[def].source;
    let table = program
        .tables
        .iter()
        .find(|table| &table.name == source)
        .unwrap_or_else(|| panic!("{source:?} is no table of the program"));
    let columns: Vec<&str> = table.columns[1..=4]
        .iter()
        .map(|c| c.name.as_str())
        .collect();
    let argument = raising_shape(dividend, DivisorSlot::C2, trigger)
        .build_expr(columns[0], columns[1], columns[2], columns[3]);
    program.defs[def]
        .fields
        .push(trellis::dev::defs::ast::FieldDef {
            name: RAISED_FIELD.to_string(),
            expr: Expr::FunctionCall {
                name: func.name().to_string(),
                args: vec![argument],
            },
        });
}

/// The name of a 1-1 `JOIN` or aggregate definition's raising field
/// ([`raising_join_definition`], [`with_raising_aggregate`]).
pub const RAISED_FIELD: &str = "raised";

/// The column a 1-1 `JOIN` or star's raising field divides by at `position`:
/// `ja.x` at the root, the joined table's `y` past it
/// ([`super::join_one_to_one::star_tables`]).
pub fn join_divisor(position: u8) -> (&'static str, &'static str) {
    let table = super::join_one_to_one::table_at(position);
    (table, if position == 0 { "x" } else { "y" })
}

/// `spec`'s definition text targeting `name`, with one more field,
/// [`RAISED_FIELD`]: `1.5 / (ja.x - K)` at position `0`, and
/// `(ja.x + 0.5) / (<table>.y - K)` past it, so a joined row whose `y` is
/// `trigger` raises `division by zero` for every `ja` row on its key with
/// an `x` (an unmatched `LEFT` position reads `NULL` and computes).
pub fn raising_join_definition(
    name: &str,
    spec: &super::join_one_to_one::OneToOneSpec,
    position: u8,
    trigger: i64,
) -> trellis::dev::defs::ast::TransformDef {
    let (table, column) = join_divisor(position);
    let dividend = if position == 0 { "1.5" } else { "(ja.x + 0.5)" };
    let text = format!(
        "{}, {dividend} / ({table}.{column} - {trigger}) AS {RAISED_FIELD}",
        super::join_one_to_one::one_to_one_definition_text(name, spec)
    );
    trellis::dev::defs::parse(&text).unwrap_or_else(|e| panic!("{text}: {e:?}"))
}

/// The name of a `JOIN` aggregate's raising field over its joined table
/// ([`raising_join_aggregate_definition`]); the `FROM` table's is
/// [`RAISED_FIELD`].
pub const RAISED_JOINED_FIELD: &str = "raised_b";

/// Which side of a `JOIN` aggregate a raising field reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RaisingSide {
    /// `ja.x`, as [`RAISED_FIELD`].
    From,
    /// `jb.y`, as [`RAISED_JOINED_FIELD`].
    Joined,
}

impl RaisingSide {
    /// The table and column its field divides by.
    pub fn divisor(self) -> (&'static str, &'static str) {
        match self {
            RaisingSide::From => (super::join::FROM_TABLE, "x"),
            RaisingSide::Joined => (super::join::JOINED_TABLE, "y"),
        }
    }
}

/// `spec`'s `JOIN` aggregate text targeting `name`, with one more field per
/// entry of `raising`: `func(12.5 / (<table>.<column> - trigger))` over the
/// side's column ([`RaisingSide::divisor`]), so a row of that side whose
/// column is `trigger` makes the side's partial raise `division by zero`,
/// and the engine holds that side's key.
pub fn raising_join_aggregate_definition(
    name: &str,
    spec: &super::join::JoinDefSpec,
    raising: &[(RaisingSide, RaisingAggregate, i64)],
) -> trellis::dev::defs::ast::TransformDef {
    let mut text = super::join::join_definition_text(name, spec);
    for (side, func, trigger) in raising {
        let (table, column) = side.divisor();
        let field = match side {
            RaisingSide::From => RAISED_FIELD,
            RaisingSide::Joined => RAISED_JOINED_FIELD,
        };
        text.push_str(&format!(
            ", {}(12.5 / ({table}.{column} - {trigger})) AS {field}",
            func.name()
        ));
    }
    trellis::dev::defs::parse(&text).unwrap_or_else(|e| panic!("{text}: {e:?}"))
}

/// Aims the program's writes of `table`'s `column` at `trigger`, as
/// [`aim_rows`] does a plain table's: the `i`th write of a value there (an
/// insert's or an update's, in op order; a `NULL` isn't one) is set to
/// `trigger` when `hits[i]` is true, and moved off it otherwise. Returns how
/// many writes hit.
pub fn aim_ops(
    ops: &mut [crate::model::Op],
    table: &str,
    column: &str,
    trigger: i64,
    hits: &[bool],
) -> usize {
    use crate::model::Op;
    let mut index = 0;
    let mut hit_count = 0;
    for op in ops {
        let values = match op {
            Op::Insert { table: t, row, .. } if t == table => row,
            Op::Update {
                table: t, changes, ..
            } if t == table => changes,
            _ => continue,
        };
        for (name, value) in values.iter_mut() {
            if name != column || value.is_none() {
                continue;
            }
            let hit = hits.get(index).copied().unwrap_or(false);
            index += 1;
            if hit {
                *value = Some(trigger.to_string());
                hit_count += 1;
            } else if value.as_deref() == Some(trigger.to_string().as_str()) {
                *value = Some((trigger + 1).to_string());
            }
        }
    }
    hit_count
}

#[cfg(test)]
mod tests {
    use super::*;

    fn spec() -> TableSpec {
        TableSpec {
            seed_values: vec![(Some(5), Some(5)), (Some(1), Some(2)), (None, Some(5))],
            text_values: vec![None; 3],
            bool_values: vec![None; 3],
            uuid_values: vec![None; 3],
            grain_values: vec![None; 3],
            mutates: vec![
                Mutate::Update {
                    pk: 2,
                    c1: Some(5),
                    c2: Some(5),
                },
                Mutate::ToggleNull { pk: 1, value: 5 },
                Mutate::Delete { pk: 1 },
            ],
        }
    }

    #[test]
    fn aiming_sets_the_hits_and_moves_every_other_value_off_the_trigger() {
        let mut spec = spec();
        let hits = aim_rows(&mut spec, DivisorSlot::C2, 5, &[false, true, false, true]);
        assert_eq!(hits, 2);
        assert_eq!(
            spec.seed_values,
            vec![(Some(5), Some(6)), (Some(1), Some(5)), (None, Some(6))]
        );
        assert_eq!(
            spec.mutates[0],
            Mutate::Update {
                pk: 2,
                c1: Some(5),
                c2: Some(5),
            }
        );
        // `c1` is not the divisor here: its values stay.
        assert_eq!(spec.mutates[1], Mutate::ToggleNull { pk: 1, value: 5 });
    }

    #[test]
    fn aiming_at_c1_reaches_a_toggle_null_value_and_wraps_off_the_top() {
        let mut spec = spec();
        spec.mutates[1] = Mutate::ToggleNull {
            pk: 1,
            value: VALUE_MAX,
        };
        let hits = aim_rows(&mut spec, DivisorSlot::C1, VALUE_MAX, &[]);
        assert_eq!(hits, 0);
        assert_eq!(spec.mutates[1], Mutate::ToggleNull { pk: 1, value: 0 });
    }

    #[test]
    fn hold_then_delete_updates_a_missing_seed_onto_the_trigger_then_deletes_it() {
        let mut held = spec();
        hold_then_delete(&mut held, 5, 1, 9);
        // Seeds 1 and 3 hit 5 on `c2`; seed 2 is the only miss.
        assert_eq!(
            held.mutates[0],
            Mutate::Update {
                pk: 2,
                c1: Some(1),
                c2: Some(5),
            }
        );
        assert_eq!(held.mutates.last(), Some(&Mutate::Delete { pk: 2 }));
        assert_eq!(held.mutates.len(), 5);

        let mut all_hit = spec();
        all_hit.seed_values = vec![(None, Some(5))];
        let before = all_hit.mutates.clone();
        hold_then_delete(&mut all_hit, 5, 0, 1);
        assert_eq!(all_hit.mutates, before);
    }

    #[test]
    fn hold_then_move_parks_a_move_of_the_held_key() {
        let mut held = spec();
        hold_then_move(&mut held, 5, 0, 2, 1);
        assert!(matches!(
            held.mutates[0],
            Mutate::Update {
                pk: 2,
                c2: Some(5),
                ..
            }
        ));
        assert_eq!(
            held.mutates[2],
            Mutate::MoveGroup {
                pk: 2,
                grain: Some(1)
            }
        );
    }

    #[test]
    fn a_raising_aggregate_wraps_the_quotient_over_its_sources_columns() {
        let mut spec = spec();
        spec.mutates.clear();
        let mut program = super::super::build_program_multi_with_shapes_and_derived(
            &[spec],
            &[(
                0,
                super::super::DefShape::Aggregate {
                    functions: vec![super::super::AggregateFn::Count],
                },
            )],
            &[None],
        );
        with_raising_aggregate(
            &mut program,
            0,
            RaisingAggregate::Avg,
            Expr::NumberLiteral("1".to_string()),
            7,
        );
        let raised = program.defs[0].fields.last().expect("the raising field");
        assert_eq!(raised.name, RAISED_FIELD);
        let c2 = &program.tables[0].columns[2].name;
        assert_eq!(
            crate::expr_gen::render_text(&raised.expr, Default::default()),
            format!("AVG(1 / ({c2} - 7))")
        );
    }

    #[test]
    fn a_raising_join_aggregate_divides_by_each_sides_column() {
        let spec = super::super::join::JoinDefSpec {
            left: true,
            key: super::super::join::JoinKey::Single,
            groups: super::super::join::JoinGroups::Joined,
            fields: vec![super::super::join::JoinField::SumX],
        };
        let def = raising_join_aggregate_definition(
            "j0",
            &spec,
            &[
                (RaisingSide::From, RaisingAggregate::Avg, 3),
                (RaisingSide::Joined, RaisingAggregate::Count, -2),
            ],
        );
        let field = |name: &str| {
            let field = def.fields.iter().find(|f| f.name == name).expect(name);
            crate::expr_gen::render_text(&field.expr, Default::default())
        };
        assert_eq!(field(RAISED_FIELD), "AVG(12.5 / (ja.x - 3))");
        assert_eq!(field(RAISED_JOINED_FIELD), "COUNT(12.5 / (jb.y - -2))");
    }

    #[test]
    fn aiming_ops_reaches_inserts_and_updates_of_the_column_and_skips_nulls() {
        use crate::model::{Op, OpOutcome};
        let value = |v: Option<&str>| v.map(str::to_string);
        let mut ops = vec![
            Op::Insert {
                table: "jb".to_string(),
                row: vec![
                    ("id".to_string(), value(Some("1"))),
                    ("y".to_string(), value(Some("7"))),
                ],
                expect: OpOutcome::Succeeds,
            },
            Op::Insert {
                table: "ja".to_string(),
                row: vec![("x".to_string(), value(Some("3")))],
                expect: OpOutcome::Succeeds,
            },
            Op::Update {
                table: "jb".to_string(),
                pk: "1".to_string(),
                changes: vec![("y".to_string(), None)],
                expect: OpOutcome::Succeeds,
            },
            Op::Update {
                table: "jb".to_string(),
                pk: "1".to_string(),
                changes: vec![("y".to_string(), value(Some("2")))],
                expect: OpOutcome::Succeeds,
            },
        ];
        assert_eq!(aim_ops(&mut ops, "jb", "y", 7, &[false, true]), 1);
        let Op::Insert { row, .. } = &ops[0] else {
            unreachable!()
        };
        assert_eq!(
            row[1].1.as_deref(),
            Some("8"),
            "a miss moves off the trigger"
        );
        let Op::Insert { row, .. } = &ops[1] else {
            unreachable!()
        };
        assert_eq!(row[0].1.as_deref(), Some("3"), "another table is left");
        let Op::Update { changes, .. } = &ops[2] else {
            unreachable!()
        };
        assert_eq!(changes[0].1, None, "a NULL isn't a write of a value");
        let Op::Update { changes, .. } = &ops[3] else {
            unreachable!()
        };
        assert_eq!(changes[0].1.as_deref(), Some("7"));
    }

    #[test]
    fn a_raising_join_field_divides_by_its_positions_column() {
        use super::super::join_one_to_one::{OnShape, OneToOneField, OneToOneSpec};
        let spec = OneToOneSpec {
            left: true,
            on: OnShape::KeyPk,
            fields: vec![OneToOneField::AX],
            more: Vec::new(),
        };
        for (position, divisor) in [(0, "ja.x"), (1, "jb.y")] {
            let def = raising_join_definition("j", &spec, position, -3);
            let raised = def.fields.last().expect("the raising field");
            assert_eq!(raised.name, RAISED_FIELD);
            let text = crate::expr_gen::render_text(&raised.expr, Default::default());
            assert!(text.contains(&format!("{divisor} - -3")), "{text}");
        }
    }

    #[test]
    fn a_raising_shape_divides_by_its_slot_less_the_trigger() {
        let shape = raising_shape(Expr::NumberLiteral("1".to_string()), DivisorSlot::C2, 7);
        let expr = shape.build_expr("a", "b", "t", "f");
        assert_eq!(
            crate::expr_gen::render_text(&expr, crate::expr_gen::TextStyle::default()),
            "1 / (b - 7)"
        );
    }
}
