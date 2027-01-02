//! Source-DDL plans for a program (#2184), and privilege-change plans
//! (#2182): which [`SourceDdl`] fires after which op, on which table, with
//! how many ops in flight around it.

use proptest::prelude::*;
use trellis::dev::defs::IntWidth;
use trellis::dev::defs::ast::{Expr, FieldDef, KeySpace, Operator, TransformDef, ValueType};

use super::wiring::with_wiring;
use crate::model::{
    Collation, ConcurrentPlan, IndexChange, Op, OpOutcome, PartitionAction, Program, RetypeShape,
    SourceDdl, SourceDdlEvent, SourceDdlPlan, SqlType, Table, reads,
};

/// The most events one plan draws.
pub const MAX_SOURCE_DDL_EVENTS: usize = 2;

/// The most ops one event's window spans.
pub const MAX_SOURCE_DDL_WINDOW: usize = 3;
/// The most ops a plan's lanes issue together just before an event.
pub const MAX_SOURCE_DDL_LEAD: usize = 4;

/// One drawn event before it is fitted to the program: where it falls as a
/// share of the ops, which action, the table and column picks as indexes
/// taken modulo what the program has, the window and the pass.
type Draw = (u16, u8, usize, usize, usize, bool);

/// The programs this tier draws: a plain one, one read through a `KEY (…)`,
/// a partitioned source with its maintenance, and one with a definition
/// comparing the `text` column ([`with_text_comparison`]).
pub fn source_ddl_program() -> impl Strategy<Value = Program> {
    prop_oneof![
        2 => super::trivial_program().prop_map(with_numeric_passthrough).boxed(),
        2 => super::source_key::keyed_program(false).boxed(),
        3 => super::partitioned_program().boxed(),
        3 => super::trivial_program()
            .prop_map(|p| with_text_comparison(with_numeric_passthrough(p)))
            .boxed(),
    ]
}

/// `program` with every 1-1 definition also passing its source's
/// `numeric` columns through (`c1 AS c1`). `total = c1 + c2` takes the larger
/// of the two columns' scales, so narrowing one column's scale leaves its
/// text alone; a passthrough re-renders when its own column's scale changes,
/// so the oracle checks that the 1-1 target carries the new text (#2376).
pub fn with_numeric_passthrough(mut program: Program) -> Program {
    for def in &mut program.defs {
        if def.key_space != KeySpace::OneToOne {
            continue;
        }
        let Some(table) = program.tables.iter().find(|t| t.name == def.source) else {
            continue;
        };
        let numeric: Vec<String> = table
            .columns
            .iter()
            .filter(|c| c.name != table.pk_col && c.value_type == ValueType::Numeric)
            .map(|c| c.name.clone())
            .collect();
        for name in numeric {
            if def.fields.iter().all(|f| f.name != name) {
                def.fields.push(FieldDef {
                    name: name.clone(),
                    expr: Expr::Column(name),
                });
            }
        }
    }
    program
}

/// The text values [`with_text_comparison`] writes: two a case-insensitive
/// collation decides between (`'OPEN' = 'open'`), and two it orders apart
/// from `"C"`.
const TEXT_VALUES: [&str; 4] = ["open", "B", "OPEN", "OPEN"];

/// `program` with a definition that compares a `text` column, which a
/// collation change decides (the register's "A read column given a
/// nondeterministic collation"): on its first table with a 1-1 definition
/// and a `text` column nothing keys or makes unique, every 1-1 definition
/// also computes `text = 'open'`, an aggregate over the table groups by the
/// column (a key to the collation check, not a field), and the seeded and
/// inserted values are [`TEXT_VALUES`]. A program with no such table is
/// returned as it is.
pub fn with_text_comparison(mut program: Program) -> Program {
    let found = program.tables.iter().find_map(|t| {
        let text = t.columns.iter().find(|c| {
            c.name != t.pk_col
                && c.value_type == ValueType::Text
                && !t.unique_cols.contains(&c.name)
                && !t.unique_sets.iter().any(|set| set.contains(&c.name))
                && !t
                    .source_key
                    .as_ref()
                    .is_some_and(|k| k.columns.contains(&c.name))
        })?;
        let one_to_one = program
            .defs
            .iter()
            .any(|d| d.source == t.name && d.key_space == KeySpace::OneToOne);
        (t.partitioning.is_none() && one_to_one).then(|| (t.name.clone(), text.name.clone()))
    });
    let Some((table, text)) = found else {
        return program;
    };
    for def in program.defs.iter_mut().filter(|d| d.source == table) {
        match &mut def.key_space {
            KeySpace::OneToOne => def.fields.push(FieldDef {
                name: "is_open".to_string(),
                expr: Expr::BinaryOp {
                    op: Operator::Equal,
                    lhs: Box::new(Expr::Column(text.clone())),
                    rhs: Box::new(Expr::StringLiteral("open".to_string())),
                },
            }),
            KeySpace::Aggregate { group_by } => {
                let old = std::mem::replace(group_by, vec![text.clone()]);
                for field in &mut def.fields {
                    if old.contains(&field.name) {
                        *field = FieldDef {
                            name: text.clone(),
                            expr: Expr::Column(text.clone()),
                        };
                    }
                }
            }
            _ => {}
        }
    }
    let mut written = 0;
    let mut next = |value: &mut Option<String>| {
        if value.is_some() {
            *value = Some(TEXT_VALUES[written % TEXT_VALUES.len()].to_string());
            written += 1;
        }
    };
    for op in program.ops.iter_mut().filter(|o| o.table() == table) {
        match op {
            Op::Insert { row, .. } => row
                .iter_mut()
                .filter(|(c, _)| *c == text)
                .for_each(|(_, v)| next(v)),
            Op::BulkInsert { rows, .. } => rows
                .iter_mut()
                .flatten()
                .filter(|(c, _)| *c == text)
                .for_each(|(_, v)| next(v)),
            _ => {}
        }
    }
    program
}

/// A plan for `program`: up to [`MAX_SOURCE_DDL_EVENTS`] events, in op
/// order and never overlapping, each on one of the program's tables that a
/// definition reads. A
/// column rewrite takes one of the table's numeric columns other than its
/// primary key. Draws that don't fit (an event past the last op, or one
/// inside the previous one's window) are dropped, so a plan can be empty.
pub fn source_ddl_plan_for(program: &Program) -> impl Strategy<Value = SourceDdlPlan> + use<> {
    plan_for(program, Menu::Maintenance)
}

/// [`source_ddl_plan_for`]'s privilege and ownership changes
/// ([`SourceDdl::privilege`]) in place of its schema and maintenance ones.
/// A drain refusal names a target reading the event's table.
pub fn privilege_plan_for(program: &Program) -> impl Strategy<Value = SourceDdlPlan> + use<> {
    plan_for(program, Menu::Privilege)
}

/// Which actions a plan draws from.
#[derive(Debug, Clone, Copy)]
enum Menu {
    Maintenance,
    Privilege,
}

impl Menu {
    fn actions(self) -> u8 {
        match self {
            Menu::Maintenance => 29,
            Menu::Privilege => 11,
        }
    }
}

fn plan_for(program: &Program, menu: Menu) -> impl Strategy<Value = SourceDdlPlan> + use<> {
    let program = program.clone();
    let draw = (
        any::<u16>(),
        0u8..menu.actions(),
        any::<usize>(),
        any::<usize>(),
        0..=MAX_SOURCE_DDL_WINDOW,
        any::<bool>(),
    );
    // A privilege change's window is the application's own session's.
    let lanes = match menu {
        Menu::Maintenance => prop_oneof![
            Just((1, 0, false)),
            (2..=super::MAX_LANES, 0..=MAX_SOURCE_DDL_LEAD, any::<bool>()),
        ]
        .boxed(),
        Menu::Privilege => Just((1, 0, false)).boxed(),
    };
    (
        prop::collection::vec(draw, 0..=MAX_SOURCE_DDL_EVENTS),
        lanes,
    )
        .prop_map(move |(draws, (lanes, lead, race_pass))| SourceDdlPlan {
            lanes,
            lead,
            race_pass,
            ..fit(&program, &draws, menu)
        })
}

fn fit(program: &Program, draws: &[Draw], menu: Menu) -> SourceDdlPlan {
    let ops = program.ops.len();
    let mut events: Vec<SourceDdlEvent> = Vec::new();
    let mut placed: Vec<(usize, &Draw)> = draws
        .iter()
        .map(|draw| {
            (
                (usize::from(draw.0) * ops) / (usize::from(u16::MAX) + 1),
                draw,
            )
        })
        .collect();
    placed.sort_by_key(|(op, _)| *op);
    // The tables a wiring's foreign key touches (#2181): the referenced
    // table, and the shadow table its `ON DELETE` action deletes from. The
    // wiring is a function of the program.
    let wiring = match menu {
        Menu::Privilege => with_wiring(ConcurrentPlan::default(), program).wiring,
        Menu::Maintenance => Vec::new(),
    };
    let referenced: Vec<&str> = wiring
        .iter()
        .filter_map(|w| w.shadow.as_ref().filter(|s| s.fk.is_some()).map(|s| (w, s)))
        .flat_map(|(w, s)| [w.table.as_str(), s.table.as_str()])
        .collect();
    // Each re-typed column's type as the plan's earlier events left it.
    let mut retyped: Vec<((String, String), SqlType)> = Vec::new();
    for (op, &(_, action, table, pick, window, pass_inside)) in placed {
        // Only a table a definition reads is a tracked source: the others
        // have no capture to disrupt.
        let tracked: Vec<_> = program
            .tables
            .iter()
            .filter(|t| program.defs.iter().any(|d| reads(d, &t.name)))
            .collect();
        if tracked.is_empty() || op >= ops {
            continue;
        }
        // A column an earlier event made an integer, where the plan has
        // one, is the one a column re-type takes, and the event right after
        // the narrowing always re-types it: re-typing it again is how a
        // widening outgrows a copy a `RESUME` made of it, and drawn
        // independently the two would hardly ever meet.
        let narrowed = events.last().is_some_and(|last| {
            matches!(
                last.action,
                SourceDdl::Retype {
                    to: SqlType::Int4,
                    shape: RetypeShape::Narrow,
                    ..
                }
            )
        });
        let action = match menu {
            Menu::Maintenance if narrowed => 7,
            _ => action,
        };
        let integer = match (menu, action) {
            (Menu::Maintenance, 7) => retyped
                .iter()
                .rev()
                .find(|(_, ty)| matches!(ty, SqlType::Int4 | SqlType::Int8))
                .map(|((t, c), _)| (t.clone(), c.clone())),
            _ => None,
        };
        let table = match &integer {
            Some((name, _)) => *tracked
                .iter()
                .find(|t| &t.name == name)
                .expect("a re-typed table is tracked"),
            None => tracked[table % tracked.len()],
        };
        let joined = program
            .defs
            .iter()
            .any(|d| reads(d, &table.name) && is_join(d));
        // A plain table's changes take its `numeric` columns; a table a
        // `JOIN` reads has `integer` ones too, its `ON` and `GROUP BY`
        // columns among them.
        let numeric: Vec<&str> = table
            .columns
            .iter()
            .filter(|c| c.name != table.pk_col)
            .filter(|c| {
                c.value_type == ValueType::Numeric
                    || (joined && matches!(c.value_type, ValueType::Integer(_)))
            })
            .map(|c| c.name.as_str())
            .collect();
        // A value-changing rewrite of a column a `UNIQUE` constraint holds
        // would collide with the rows later ops write.
        let unique = |c: &str| {
            table.unique_cols.iter().any(|u| u == c)
                || table
                    .unique_sets
                    .iter()
                    .any(|set| set.iter().any(|u| u == c))
        };
        let rewritable: Vec<&str> = numeric.iter().copied().filter(|c| !unique(c)).collect();
        let column =
            (!rewritable.is_empty()).then(|| rewritable[pick % rewritable.len()].to_string());
        let readers: Vec<&str> = program
            .defs
            .iter()
            .filter(|d| reads(d, &table.name))
            .map(|d| d.target.as_str())
            .collect();
        let target = readers[pick % readers.len()].to_string();
        let declared = |column: &str| {
            retyped
                .iter()
                .rev()
                .find(|((t, c), _)| t == &table.name && c == column)
                .map(|(_, ty)| *ty)
                .or_else(|| declared_type(table, column))
        };
        let action = match (menu, action) {
            (Menu::Maintenance, 7 | 8) => {
                let prefer = integer.as_ref().map(|(_, c)| c.as_str());
                retype(
                    program,
                    table,
                    &declared,
                    prefer,
                    action == 8,
                    op + 1 == ops,
                    pick,
                )
                .unwrap_or(SourceDdl::VacuumFull)
            }
            (Menu::Maintenance, 9..=15) => {
                columns(action, &numeric, &declared, op, pick).unwrap_or(SourceDdl::VacuumFull)
            }
            (Menu::Maintenance, 16..=18) => {
                attributes(action, program, table, &numeric, pick).unwrap_or(SourceDdl::VacuumFull)
            }
            (Menu::Maintenance, 19..=22) => whole_table(action, table),
            (Menu::Maintenance, 23..=25) => key_index(action, program, table, pick),
            (Menu::Maintenance, 26) => shadow_virtual(table, &numeric, pick),
            (Menu::Maintenance, 27 | 28) => narrow_passthrough(program, table, &declared, pick)
                .or_else(|| retype(program, table, &declared, None, false, op + 1 == ops, pick))
                .unwrap_or(SourceDdl::VacuumFull),
            (Menu::Maintenance, _) => maintenance(action, column, pick),
            (Menu::Privilege, _) => privilege(action, target),
        };
        let action = match action {
            // A foreign key's check reads the referenced table as its owner,
            // so taking the owner's `SELECT` or `USAGE` fails the
            // application's write in Postgres itself. Revoking the owner
            // from Trellis takes Trellis's read alone.
            SourceDdl::RevokeSelect if referenced.contains(&table.name.as_str()) => {
                SourceDdl::RevokeMembership
            }
            SourceDdl::RevokeSchemaUsage if !referenced.is_empty() => SourceDdl::RevokeMembership,
            action => action,
        };
        // A change later ops couldn't write through fires after the last.
        let (op, window) = if action.terminal() {
            (ops - 1, 0)
        } else {
            (op, window.min(ops - 1 - op))
        };
        // A column or attribute change on a partitioned root that a table
        // attached later (a leaf detached meanwhile, or its own) wouldn't
        // match fires as a rewrite instead: Postgres refuses the attach.
        let action = if table.partitioning.is_some()
            && action.changes_columns()
            && attaches_after(program, &table.name, op)
        {
            SourceDdl::VacuumFull
        } else {
            action
        };
        // Partition maintenance names the root, which a table moved away
        // doesn't answer to: the window ends before the table's first. On
        // a partitioned table it ends there for every action, so a leaf
        // brought into the tree is never removed again with no reconcile
        // pass between (a documented gap: "A short-lived leaf beside a
        // `DEFAULT` partition"), as the other tiers keep it.
        let window = if action.moves_table() || table.partitioning.is_some() {
            program.ops[op + 1..=op + window]
                .iter()
                .position(|o| matches!(o, Op::Partition { table: t, .. } if t == &table.name))
                .unwrap_or(window)
        } else {
            window
        };
        // A virtual column takes no write and has no value in a transition
        // table: the window ends before the first op on the table other
        // than an update that leaves the column alone.
        let window = match &action {
            SourceDdl::ShadowVirtualColumn { column } => program.ops[op + 1..=op + window]
                .iter()
                .position(|o| o.table() == table.name && !leaves_column_alone(o, column))
                .unwrap_or(window),
            _ => window,
        };
        // A write the key's index refuses would go through while it is
        // dropped, and an `ON CONFLICT (<key>)` upsert has no arbiter index
        // to infer (42P10): the window ends before the table's first.
        let window = if matches!(
            action,
            SourceDdl::KeyIndex {
                change: IndexChange::Drop,
                ..
            }
        ) {
            program.ops[op + 1..=op + window]
                .iter()
                .position(|o| {
                    o.table() == table.name
                        && (*o.expect() == OpOutcome::Fails || matches!(o, Op::Upsert { .. }))
                })
                .unwrap_or(window)
        } else {
            window
        };
        let event = SourceDdlEvent {
            op,
            table: table.name.clone(),
            action,
            window,
            pass_inside,
        };
        if events.last().is_some_and(|last| event.op <= last.last_op()) {
            continue;
        }
        if let SourceDdl::Retype { column, to, .. } = &event.action {
            retyped.push(((event.table.clone(), column.clone()), *to));
        }
        events.push(event);
    }
    // A narrowing to `integer` no draw followed is followed all the same,
    // where an op is left, as the loop's own override says.
    if let Some(last) = events.last()
        && let SourceDdl::Retype {
            column,
            to: SqlType::Int4,
            shape: RetypeShape::Narrow,
            ..
        } = &last.action
        && last.last_op() + 1 < ops
    {
        let op = last.last_op() + 1;
        events.push(SourceDdlEvent {
            op,
            table: last.table.clone(),
            action: SourceDdl::Retype {
                column: column.clone(),
                to: if (op / 2) % 2 == 0 {
                    SqlType::Int8
                } else {
                    SqlType::Numeric {
                        precision: 16,
                        scale: 2,
                    }
                },
                // A value-changing rewrite would collide on a `UNIQUE` column.
                using: last.op % 2 == 1
                    && !program.tables.iter().any(|t| {
                        t.name == last.table
                            && (t.unique_cols.contains(column)
                                || t.unique_sets.iter().any(|set| set.contains(column)))
                    }),
                shape: RetypeShape::Outgrow,
            },
            window: 0,
            pass_inside: !last.pass_inside,
        });
    }
    SourceDdlPlan {
        events,
        lanes: 1,
        lead: 0,
        race_pass: false,
    }
}

/// The maintenance action `action` names, on `column` where it takes one.
fn maintenance(action: u8, column: Option<String>, pick: usize) -> SourceDdl {
    match (action, column) {
        (0, _) => SourceDdl::VacuumFull,
        (1, _) => SourceDdl::Cluster,
        // The column pick's parity: drawn apart from the pass.
        (2, _) => SourceDdl::Reindex {
            concurrently: pick % 2 == 1,
        },
        (3, Some(column)) => SourceDdl::RewriteColumn { column },
        (4, Some(column)) => SourceDdl::RewriteBesideDefault { column },
        (3 | 4, None) => SourceDdl::VacuumFull,
        _ => SourceDdl::DisableCaptureTriggers,
    }
}

/// The column change `action` names (#2184 slice 4) on one of `numeric`,
/// a table's numeric columns other than its key, `declared` giving each
/// column's type now. A swap takes a second column of the same type, or
/// shadows the first where there is none. `None` where the table has no
/// such column.
fn columns(
    action: u8,
    numeric: &[&str],
    declared: &dyn Fn(&str) -> Option<SqlType>,
    op: usize,
    pick: usize,
) -> Option<SourceDdl> {
    if numeric.is_empty() {
        return None;
    }
    let column = numeric[pick % numeric.len()].to_string();
    Some(match action {
        9 => SourceDdl::RenameColumn { column },
        10 => SourceDdl::DropColumn { column },
        11 => SourceDdl::DropAndAddColumn { column },
        12 => SourceDdl::AddColumn {
            column: format!("added_{op}"),
        },
        13 => match numeric
            .iter()
            .find(|other| **other != column && declared(other) == declared(&column))
        {
            Some(other) => SourceDdl::SwapColumnNames {
                column,
                other: other.to_string(),
            },
            None => SourceDdl::ShadowColumn { column },
        },
        14 => SourceDdl::ShadowColumn { column },
        _ => SourceDdl::GeneratedColumn { column },
    })
}

/// The `NOT NULL`, default or collation change `action` names (#2184
/// slice 5): a `NOT NULL` flip of one of `numeric`, `table`'s numeric
/// columns other than its key, that no op writes `NULL` to (a default set
/// on one where none is free of them), a default set on one, beside a
/// `VACUUM FULL` or not, or the table's `text` column given `"C"` or a
/// case-insensitive collation. On a table read through a `KEY (…)` the flip
/// also takes a key column no op writes `NULL` to. `None` where the table
/// has no such column.
fn attributes(
    action: u8,
    program: &Program,
    table: &Table,
    numeric: &[&str],
    pick: usize,
) -> Option<SourceDdl> {
    // A collation change takes the table's `text` column, whatever else
    // the table has, but not a key column: a key's collation is the pass's
    // to check.
    if action == 18 {
        let column = table
            .columns
            .iter()
            .find(|c| {
                c.name != table.pk_col
                    && c.value_type == ValueType::Text
                    && !table
                        .source_key
                        .as_ref()
                        .is_some_and(|key| key.columns.contains(&c.name))
            })?
            .name
            .clone();
        // A case-insensitive collation on a `UNIQUE` column holding `k0` and
        // `K0` makes Postgres refuse the change (23505), so it draws only `C`.
        let unique = table.unique_cols.contains(&column)
            || table.unique_sets.iter().any(|set| set.contains(&column));
        return Some(SourceDdl::Collate {
            column,
            collation: if pick.is_multiple_of(2)
                || unique
                || calls_collation_refusing_function(program, table)
            {
                Collation::C
            } else {
                Collation::CaseInsensitive
            },
        });
    }
    // A key column's flip is the `KEY (…)` tier's (`FlipNotNull::key`).
    let key_columns: Vec<&str> = table
        .source_key
        .iter()
        .flat_map(|key| key.columns.iter().map(String::as_str))
        .filter(|c| !writes_null(program, &table.name, c))
        .collect();
    if numeric.is_empty() && key_columns.is_empty() {
        return None;
    }
    let set_default = || {
        (!numeric.is_empty()).then(|| SourceDdl::SetDefault {
            column: numeric[pick % numeric.len()].to_string(),
            rewrite: (pick / numeric.len()) % 2 == 1,
        })
    };
    match action {
        16 => {
            let plain: Vec<&str> = numeric
                .iter()
                .copied()
                .filter(|c| !writes_null(program, &table.name, c))
                .collect();
            // A keyed table's flip takes a key column half the time.
            let key = !key_columns.is_empty() && (plain.is_empty() || (pick / 5).is_multiple_of(2));
            let columns = if key { &key_columns } else { &plain };
            if columns.is_empty() {
                set_default()
            } else {
                Some(SourceDdl::FlipNotNull {
                    column: columns[pick % columns.len()].to_string(),
                    key,
                })
            }
        }
        17 => set_default(),
        _ => unreachable!("action 18 returned above"),
    }
}

/// The virtual generated column that takes a read column's name
/// ([`SourceDdl::ShadowVirtualColumn`]): one of `numeric`, on a table that
/// isn't partitioned; `VACUUM FULL` otherwise.
fn shadow_virtual(table: &Table, numeric: &[&str], pick: usize) -> SourceDdl {
    if table.partitioning.is_some() || numeric.is_empty() {
        return SourceDdl::VacuumFull;
    }
    SourceDdl::ShadowVirtualColumn {
        column: numeric[pick % numeric.len()].to_string(),
    }
}

/// Whether `op`, an op on a table whose column `column` is a virtual
/// generated column, is an update that doesn't write it.
fn leaves_column_alone(op: &Op, column: &str) -> bool {
    matches!(op, Op::Update { changes, .. } if changes.iter().all(|(c, _)| c != column))
}

/// Whether one of `program`'s ops after `op` attaches a table to the
/// partitioned `table`.
fn attaches_after(program: &Program, table: &str, op: usize) -> bool {
    program.ops[op + 1..].iter().any(|o| {
        matches!(
            o,
            Op::Partition { table: t, action: PartitionAction::Attach { .. }, .. } if t == table
        )
    })
}

/// The change to the whole table `action` names (#2184 slice 6): renamed
/// away and back, moved to another schema and back, renamed away for good,
/// or dropped and created again with its rows. Only a plain table is
/// created again (a tree's leaves would have to be too); a partitioned one
/// draws `VACUUM FULL` instead.
fn whole_table(action: u8, table: &Table) -> SourceDdl {
    match action {
        19 => SourceDdl::RenameTable,
        20 => SourceDdl::MoveSchema,
        21 => SourceDdl::RenameTableAway,
        _ if table.partitioning.is_some() => SourceDdl::VacuumFull,
        _ => SourceDdl::RecreateTable,
    }
}

/// The change to the index backing `table`'s key `action` names (#2184
/// slices 7 and 8): its `KEY (…)`'s, or, by `pick`'s parity, its unique
/// key within a 1-1 `JOIN`'s `ON` columns where it is joined at a position
/// (`docs/transforms.md`, "Key"), or its primary key's. A partitioned
/// table's key index is a tree of indexes no `CONCURRENTLY` build makes, so
/// it draws `REINDEX TABLE CONCURRENTLY` instead.
fn key_index(action: u8, program: &Program, table: &Table, pick: usize) -> SourceDdl {
    if table.partitioning.is_some() {
        return SourceDdl::Reindex { concurrently: true };
    }
    let columns = match (&table.source_key, joined_unique_key(program, table)) {
        (Some(key), _) => key.columns.clone(),
        (None, Some(columns)) if pick % 2 == 1 => columns,
        _ => vec![table.pk_col.clone()],
    };
    let change = match action {
        23 => IndexChange::Drop,
        24 => IndexChange::Replace,
        _ => IndexChange::RebuildConcurrently,
    };
    SourceDdl::KeyIndex { columns, change }
}

/// The columns of `table`'s unique key within the `ON` columns of a 1-1
/// `JOIN` joining it, where it has one: a unique column, or set of
/// columns, all of which the `ON` names on `table`'s side.
fn joined_unique_key(program: &Program, table: &Table) -> Option<Vec<String>> {
    let on: Vec<&str> = program
        .defs
        .iter()
        .filter_map(|d| match &d.key_space {
            KeySpace::JoinOneToOne(spec) => Some(spec),
            _ => None,
        })
        .flat_map(|spec| &spec.joins)
        .filter(|j| j.right == table.name)
        .flat_map(|j| j.on.iter().flat_map(|on| [&on.lhs, &on.rhs]))
        .filter(|c| c.table == table.name)
        .map(|c| c.column.as_str())
        .collect();
    let single = table
        .unique_cols
        .iter()
        .find(|c| on.contains(&c.as_str()))
        .map(|c| vec![c.clone()]);
    single.or_else(|| {
        table
            .unique_sets
            .iter()
            .find(|set| set.iter().all(|c| on.contains(&c.as_str())))
            .cloned()
    })
}

/// Whether `def` joins tables.
fn is_join(def: &TransformDef) -> bool {
    matches!(def.key_space, KeySpace::Join(_) | KeySpace::JoinOneToOne(_))
}

/// The functions Postgres refuses over a nondeterministic collation for
/// every row (`docs/errors.md`, T0109).
pub const COLLATION_REFUSING_FUNCTIONS: [&str; 2] = ["STRPOS", "REGEXP_COUNT"];

/// Whether a definition reading `table` calls one of
/// [`COLLATION_REFUSING_FUNCTIONS`] anywhere. Under a case-insensitive
/// collation each changed row's key is held (`docs/transforms.md`, "Per
/// row"): reported, not a register entry, and a drain that never converges
/// past the held keys, so such a table only draws `"C"`.
pub fn calls_collation_refusing_function(program: &Program, table: &Table) -> bool {
    program
        .defs
        .iter()
        .filter(|d| reads(d, &table.name))
        .flat_map(|d| d.fields.iter().map(|f| &f.expr).chain(d.predicate.filter()))
        .any(|expr| {
            let mut calls = false;
            expr.walk(&mut |e| {
                calls |= matches!(
                    e,
                    trellis::dev::defs::ast::Expr::FunctionCall { name, .. }
                        if COLLATION_REFUSING_FUNCTIONS.contains(&name.as_str())
                );
            });
            calls
        })
}

/// `column`'s declared type as the generator creates it, where a
/// [`SourceDdl::Retype`] can change it.
fn declared_type(table: &Table, column: &str) -> Option<SqlType> {
    match table.column_type(column)? {
        ValueType::Numeric => Some(SqlType::Numeric {
            precision: 14,
            scale: 2,
        }),
        ValueType::Integer(IntWidth::Int4) => Some(SqlType::Int4),
        ValueType::Integer(IntWidth::Int8) => Some(SqlType::Int8),
        _ => None,
    }
}

/// A re-type of one of `table`'s columns: of its primary key when `key`,
/// else of another numeric-family column, `declared` giving each column's
/// type now, and `prefer` the column to take where it is one. A key re-type changes values (`USING`) only when `last`, the
/// event firing after the program's last op, since later ops address the
/// keys. `None` where the table has no such column: a partitioned table's
/// partition key can't be re-typed, and a primary key read through a
/// `KEY (…)` isn't re-typed.
fn retype(
    program: &Program,
    table: &Table,
    declared: &dyn Fn(&str) -> Option<SqlType>,
    prefer: Option<&str>,
    key: bool,
    last: bool,
    pick: usize,
) -> Option<SourceDdl> {
    // A key's re-type changes what every reader and the table's own
    // constraints name: a partitioned table's partition key can't be
    // re-typed, and a `KEY (…)` table's primary key isn't what its readers
    // key by.
    if key && (table.partitioning.is_some() || table.source_key.is_some()) {
        return None;
    }
    let columns: Vec<(&str, SqlType)> = table
        .columns
        .iter()
        .filter(|c| (c.name == table.pk_col) == key)
        .filter(|c| {
            table
                .partitioning
                .as_ref()
                .is_none_or(|p| p.column != c.name)
        })
        .filter_map(|c| Some((c.name.as_str(), declared(&c.name)?)))
        .collect();
    if columns.is_empty() {
        return None;
    }
    let (column, from) = columns
        .iter()
        .find(|(c, _)| Some(*c) == prefer)
        .copied()
        .unwrap_or(columns[pick % columns.len()]);
    let rest = pick / columns.len();
    let unique = table.unique_cols.iter().any(|u| u == column)
        || table
            .unique_sets
            .iter()
            .any(|set| set.iter().any(|u| u == column));
    let using = (rest / 4) % 2 == 1 && !unique;
    // `integer` holds no `NaN`: the re-type, or a later write, would fail.
    let integer = |shape| (!writes_nan(program, &table.name, column)).then_some(shape);
    let wider = |precision: u8| SqlType::Numeric {
        precision: precision + 2,
        scale: 2,
    };
    let (shape, to, using) = if key {
        let to = match (from, rest % 3) {
            (_, 2) if last => from,
            // A key define refuses, made a `bigint` again.
            (SqlType::NumericFree, _) => SqlType::Int8,
            (_, 1) => SqlType::NumericFree,
            (SqlType::Int8, _) => SqlType::Int4,
            _ => SqlType::Int8,
        };
        // A key `USING` changes the keys later ops address, so only at the
        // last op; a same-type re-type without it would change nothing.
        let using = to == from || (last && using);
        (RetypeShape::Key, to, using)
    } else {
        let (shape, to) = match (from, rest % 4) {
            (SqlType::Numeric { precision, .. }, 0) => (RetypeShape::Widen, wider(precision)),
            (SqlType::Numeric { .. }, 1) => (RetypeShape::Widen, SqlType::NumericFree),
            (SqlType::Numeric { precision, scale }, 2) if scale > 0 => (
                RetypeShape::Narrow,
                SqlType::Numeric {
                    precision,
                    scale: scale - 1,
                },
            ),
            (SqlType::Numeric { precision, .. }, _) => {
                integer((RetypeShape::Narrow, SqlType::Int4))
                    .unwrap_or((RetypeShape::Widen, wider(precision)))
            }
            (SqlType::NumericFree, 0 | 1) => (RetypeShape::Narrow, wider(14)),
            (SqlType::NumericFree, _) => integer((RetypeShape::Narrow, SqlType::Int4))
                .unwrap_or((RetypeShape::Narrow, wider(14))),
            (SqlType::Int4, 0 | 1) => (RetypeShape::Outgrow, SqlType::Int8),
            (SqlType::Int4, _) => (RetypeShape::Outgrow, wider(14)),
            (SqlType::Int8, 0 | 1) => (RetypeShape::Outgrow, wider(16)),
            (SqlType::Int8, _) => integer((RetypeShape::Narrow, SqlType::Int4))
                .unwrap_or((RetypeShape::Outgrow, wider(16))),
        };
        (shape, to, using)
    };
    Some(SourceDdl::Retype {
        column: column.to_string(),
        to,
        using,
        shape,
    })
}

/// A scale narrowing of a `numeric` column a 1-1 definition over `table`
/// passes through ([`with_numeric_passthrough`]): a cell's text changes and
/// its value doesn't, which only the exact-text oracle sees (#2376). Drawn
/// apart from [`retype`], which narrows a scale too rarely for a run to meet
/// one on such a column. `None` where the table has no such column.
fn narrow_passthrough(
    program: &Program,
    table: &Table,
    declared: &dyn Fn(&str) -> Option<SqlType>,
    pick: usize,
) -> Option<SourceDdl> {
    let columns: Vec<(&str, u8, u8)> = passed_through(program, table)
        .into_iter()
        .filter_map(|c| match declared(c)? {
            SqlType::Numeric { precision, scale } if scale > 0 => Some((c, precision, scale)),
            _ => None,
        })
        .collect();
    let (column, precision, scale) = *columns.get(pick % columns.len().max(1))?;
    // Without `USING`, whose `+ 1` changes every value: a write by value
    // would make the same change.
    Some(SourceDdl::Retype {
        column: column.to_string(),
        to: SqlType::Numeric {
            precision,
            scale: scale - 1,
        },
        using: false,
        shape: RetypeShape::Narrow,
    })
}

/// `table`'s `numeric` columns, other than its key and its partition key
/// (which Postgres won't re-type), that a 1-1 definition passes through.
fn passed_through<'a>(program: &Program, table: &'a Table) -> Vec<&'a str> {
    table
        .columns
        .iter()
        .filter(|c| c.name != table.pk_col && c.value_type == ValueType::Numeric)
        .filter(|c| {
            table
                .partitioning
                .as_ref()
                .is_none_or(|p| p.column != c.name)
        })
        .filter(|c| {
            program.defs.iter().any(|d| {
                d.source == table.name
                    && d.key_space == KeySpace::OneToOne
                    && d.fields
                        .iter()
                        .any(|f| f.expr == Expr::Column(c.name.clone()))
            })
        })
        .map(|c| c.name.as_str())
        .collect()
}

/// The column values one write names.
type Values<'a> = &'a [(String, Option<String>)];

/// The values each write of `op` names, and whether it inserts (a column
/// it leaves out takes its default). An upserted update inserts too:
/// Postgres checks the row it proposes against `NOT NULL` before it looks
/// for the conflict.
fn written_values(op: &Op) -> Vec<(bool, Values<'_>)> {
    let upsert = matches!(op, Op::Upsert { .. });
    match op.write() {
        Op::Insert { row, .. } => vec![(true, row.as_slice())],
        Op::Update { changes, .. } => vec![(upsert, changes.as_slice())],
        Op::BulkInsert { rows, .. } => rows.iter().map(|row| (true, row.as_slice())).collect(),
        Op::Leaf { op, .. } => written_values(op),
        _ => Vec::new(),
    }
}

/// Whether any of `program`'s ops writes `NaN` to `column` of `table`.
fn writes_nan(program: &Program, table: &str, column: &str) -> bool {
    program
        .ops
        .iter()
        .filter(|op| op.table() == table)
        .flat_map(written_values)
        .flat_map(|(_, values)| values)
        .any(|(c, v)| c == column && v.as_deref() == Some("NaN"))
}

/// Whether any of `program`'s ops writes `NULL` to `column` of `table`,
/// or inserts a row without it.
fn writes_null(program: &Program, table: &str, column: &str) -> bool {
    program
        .ops
        .iter()
        .filter(|op| op.table() == table)
        .flat_map(written_values)
        .any(
            |(insert, values)| match values.iter().find(|(c, _)| c == column) {
                Some((_, value)) => value.is_none(),
                None => insert,
            },
        )
}

/// The privilege change `action` names, a drain refusal on `target`.
fn privilege(action: u8, target: String) -> SourceDdl {
    match action {
        0 => SourceDdl::OwnerToHeir,
        1 => SourceDdl::OwnerToOther,
        2 => SourceDdl::RevokeSelect,
        3 => SourceDdl::RevokeSchemaUsage,
        4 => SourceDdl::Rls {
            trellis_policy: false,
        },
        5 => SourceDdl::Rls {
            trellis_policy: true,
        },
        6 => SourceDdl::WriterChange,
        7 => SourceDdl::RevokeTargetWrites { target },
        8 => SourceDdl::TargetRls { target },
        9 => SourceDdl::TargetTriggerRefused { target },
        _ => SourceDdl::RevokeMembership,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// An upserted update that leaves a column out proposes a row with
    /// `NULL` in it, so a column set `NOT NULL` under it would fail the
    /// upsert. A plain update and a `MERGE` keep what the row holds.
    #[test]
    fn an_upserted_update_writes_null_to_the_columns_it_leaves_out() {
        let update = || {
            Box::new(Op::Update {
                table: "ja".into(),
                pk: "1".into(),
                changes: vec![("k".into(), Some("2".into()))],
                expect: OpOutcome::Succeeds,
            })
        };
        let writes = |op: Op, column: &str| {
            let program = Program {
                tables: Vec::new(),
                defs: Vec::new(),
                def_install_after_op: Vec::new(),
                ops: vec![op],
                restart_after_ops: Vec::new(),
                scale_out_after_ops: Vec::new(),
            };
            writes_null(&program, "ja", column)
        };
        let upsert = || Op::Upsert {
            op: update(),
            update: true,
            expect: OpOutcome::Succeeds,
        };
        assert!(writes(upsert(), "x"));
        assert!(!writes(upsert(), "k"));
        assert!(!writes(*update(), "x"));
        let merge = Op::Merge {
            op: update(),
            expect: OpOutcome::Succeeds,
        };
        assert!(!writes(merge, "x"));
    }
}
