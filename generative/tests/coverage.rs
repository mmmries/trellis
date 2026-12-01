//! Generator coverage meta-tests (design doc §3 "Generator coverage
//! meta-tests"): no database, run in milliseconds. These check the
//! *generator's own surface*, not any oracle comparison — that coverage that
//! silently drops out (a type stops appearing in a derivation, an operator
//! stops being exercised, a widening quietly changes what used to be drawn)
//! is otherwise invisible until someone notices a property stopped catching
//! anything.

use std::collections::HashSet;

use generative::generate::{
    Mutate, build_program, bulk_insert_program, checkpoint_plan_for, concurrent_plan,
    cooling_key_case, db_admin_plan_for, hot_key_case, mid_burst_case, noise_plan_for,
    partitioned_hot_key_case, partitioned_program, program_with_client_restart,
    program_with_mid_stream_def_install, program_with_scale_out, table_streams, trivial_program,
    trivial_program_with,
};
use generative::model::{
    CounterLimit, DbAdminAction, NoiseAction, NoiseEventKind, Op, Program, Table,
};
use generative::run::{ConcurrentShape, Coverage};
use proptest::strategy::{Strategy, ValueTree};
use proptest::test_runner::{Config, RngAlgorithm, TestCaseError, TestError, TestRng, TestRunner};
use trellis::dev::defs::IntWidth;
use trellis::dev::defs::ast::{Expr, KeySpace, Operator, ValueType};

/// `ValueType` has no `Hash` impl (it's an engine type, not owned by this
/// crate), so scalar-type-surface comparisons here go through a sorted `Vec`
/// instead of a `HashSet`.
fn sorted_value_types(types: impl IntoIterator<Item = ValueType>) -> Vec<&'static str> {
    let mut names: Vec<&'static str> = types
        .into_iter()
        .map(|t| match t {
            ValueType::Numeric => "numeric",
            ValueType::Integer(width) => width.pg_name(),
            ValueType::Float(width) => width.pg_name(),
            ValueType::Text => "text",
            ValueType::Boolean => "boolean",
            ValueType::Uuid => "uuid",
            ValueType::Other(pg_type) => pg_type.name(),
        })
        .collect();
    names.sort_unstable();
    names.dedup();
    names
}

/// Every **value** column's scalar type appears both as a plain column and
/// via a derivation.
///
/// The generator's type surface goes past Numeric-only (design doc §3):
/// every table also gets one `Text`, one `Boolean`, and one `Uuid` column, each with its own identity-passthrough
/// field (`SELECT <col> AS <col>`) on every def sourced from that table — see
/// `generate::build_program_multi`'s doc comment. This test's whole point is
/// to fail loudly the day a scalar type is added to the generated schema
/// without a matching derivation landing alongside it — exactly the
/// "coverage that silently drops out" the design doc warns about — so its
/// expected surface grows with the schema, never weakened or dropped.
///
/// The **primary-key** column is excluded, and that exclusion is the
/// assertion's shape, not a hole in it: the pk exists to be a *key*, and its
/// `bigint` type (`model::PRIMARY_KEY_VALUE_TYPE`, an honest type rather
/// than a `Numeric` placeholder) is exercised on
/// every single op of every single program — as the target's own primary
/// key, as the identity every `Update`/`Delete` addresses a row by, and as
/// the value every snapshot comparison is keyed on. Requiring it to *also*
/// appear inside a derivation would pin a passthrough field the generator
/// has no reason to emit, since a 1-1 target already carries the key column.
#[test]
fn every_column_scalar_type_appears_via_a_derivation() {
    let program = build_program(&[(Some(1), Some(2))], &[]);
    let source = &program.tables[0];

    let column_types = sorted_value_types(value_column_types(source));
    assert_eq!(
        column_types,
        vec!["boolean", "numeric", "text", "uuid"],
        "the generator's column type surface changed — widen this assertion (and the \
         derivation check below) alongside it, don't just let it pass silently"
    );

    let def = &program.defs[0];
    assert_eq!(
        def.fields.len(),
        4,
        "expected `total` plus one passthrough field per new column"
    );
    let mut derivation_types_raw = Vec::new();
    for field in &def.fields {
        collect_column_types(&field.expr, source, &mut derivation_types_raw);
    }
    let derivation_types = sorted_value_types(derivation_types_raw);
    assert_eq!(
        derivation_types, column_types,
        "every column scalar type must appear via a derivation, not just as a column"
    );
}

/// Every column's [`ValueType`] *except* the primary key's — see
/// [`every_column_scalar_type_appears_via_a_derivation`] for why the pk is
/// held to the key role rather than the derivation role.
fn value_column_types(table: &Table) -> impl Iterator<Item = ValueType> + '_ {
    table
        .columns
        .iter()
        .filter(|c| c.name != table.pk_col)
        .map(|c| c.value_type)
}

fn collect_column_types(expr: &Expr, source: &Table, out: &mut Vec<ValueType>) {
    match expr {
        Expr::Column(name) | Expr::SourceColumn { column: name, .. } => {
            let column = source
                .columns
                .iter()
                .find(|c| &c.name == name)
                .expect("the derivation must only reference declared columns");
            out.push(column.value_type);
        }
        Expr::BinaryOp { lhs, rhs, .. } => {
            collect_column_types(lhs, source, out);
            collect_column_types(rhs, source, out);
        }
        Expr::FunctionCall { args, .. } => {
            for arg in args {
                collect_column_types(arg, source, out);
            }
        }
        Expr::Negate(operand) | Expr::Cast { expr: operand, .. } => {
            collect_column_types(operand, source, out);
        }
        Expr::Not(_)
        | Expr::IsNull { .. }
        | Expr::InList { .. }
        | Expr::Between { .. }
        | Expr::Case { .. } => {
            for child in expr.children() {
                collect_column_types(child, source, out);
            }
        }
        // A literal carries no *source column* type — including a typed
        // literal, whose type is its own, not a column's.
        Expr::NumberLiteral(_)
        | Expr::StringLiteral(_)
        | Expr::BooleanLiteral(_)
        | Expr::Null
        | Expr::TypedLiteral { .. } => {}
    }
}

/// `build_program`'s fixed `total = c1 + c2` field (unaffected by
/// the "derived" field — see
/// `generate::build_program_multi_with_derived`'s doc comment, which layers
/// on top of `build_program_multi` rather than changing its output) still
/// draws exactly `Operator::Add` over `Numeric, Numeric`.
/// `Operator::GreaterThan` is drawn too, but only by the proptest strategy's independent `derived` field — see
/// `trivial_program_sometimes_draws_greater_than` below for that floor.
#[test]
fn every_supported_operator_appears_over_every_supported_argument_type() {
    let program = build_program(&[(Some(1), Some(2))], &[]);
    let def = &program.defs[0];
    let Expr::BinaryOp { op, lhs, rhs } = &def.fields[0].expr else {
        panic!("expected the sole field's derivation to be a binary op");
    };
    assert_eq!(
        *op,
        Operator::Add,
        "the generator's only operator today is `+`"
    );

    for operand in [lhs.as_ref(), rhs.as_ref()] {
        match operand {
            Expr::Column(name) => {
                let column = program.tables[0]
                    .columns
                    .iter()
                    .find(|c| &c.name == name)
                    .expect("operand column must be declared");
                assert_eq!(
                    column.value_type,
                    ValueType::Numeric,
                    "`+`'s only supported argument type today is Numeric"
                );
            }
            other => panic!("expected a column operand, got {other:?}"),
        }
    }
}

/// `table`'s grain column name in `program`, if `table` is one of
/// `program`'s tables. Every table gets a grain column unconditionally
/// at a fixed position (`Table::new`'s
/// `columns[6]` — see `generate::build_program_multi_with_shapes`'s doc
/// comment on that index), and `generate::strategy::grain_value` draws an
/// occasional `NULL` for it *unconditionally*, independent of the
/// `awkward_values` flag — so a "never draws NULL" check scoped
/// to the flag must exclude this one structurally-always-on column.
fn grain_column(program: &Program, table: &str) -> Option<String> {
    program
        .tables
        .iter()
        .find(|t| t.name == table)
        .map(|t| t.columns[6].name.clone())
}

/// Every value drawn from an `Op::Insert`/`Op::Update`/`Op::BulkInsert` in
/// `program`, in draw order, excluding each row's grain-column value (see
/// [`grain_column`] — it draws `NULL` unconditionally, independent of
/// `awkward_values`, so it isn't part of what this helper's callers are
/// checking). Ignores `Op::Delete`/`Op::Truncate` (neither carries a field
/// value — the `Truncate` is exactly as value-free as
/// `Delete` here).
fn all_op_values(program: &generative::model::Program) -> Vec<Option<String>> {
    let not_grain = |table: &str, name: &str| grain_column(program, table).as_deref() != Some(name);
    program
        .ops
        .iter()
        .flat_map(|op| match op.write() {
            Op::Insert { table, row, .. } => row
                .iter()
                .filter(|(name, _)| not_grain(table, name))
                .map(|(_, v)| v.clone())
                .collect::<Vec<_>>(),
            Op::Update { table, changes, .. } => changes
                .iter()
                .filter(|(name, _)| not_grain(table, name))
                .map(|(_, v)| v.clone())
                .collect(),
            Op::Delete { .. }
            | Op::Truncate { .. }
            | Op::Leaf { .. }
            | Op::Partition { .. }
            | Op::Upsert { .. }
            | Op::Merge { .. }
            | Op::Cte { .. } => Vec::new(),
            Op::BulkInsert { table, rows, .. } => rows
                .iter()
                .flat_map(|row| {
                    row.iter()
                        .filter(|(name, _)| not_grain(table, name))
                        .map(|(_, v)| v.clone())
                })
                .collect(),
        })
        .collect()
}

/// With the awkward-value feature flag off, the generator's *flag-gated*
/// value draws are structurally plain: a bare `0..=VALUE_MAX` integer,
/// never `None`/SQL `NULL`. Every
/// table's grain column is excluded from this check ([`all_op_values`]/
/// [`grain_column`]) because it draws an occasional `NULL` unconditionally,
/// regardless of this flag — see `generate::strategy::grain_value`'s
/// doc comment. Sampling many programs (rather than instrumenting the exact
/// strategy call sequence) is the practical way to prove the *behavior* —
/// what actually gets drawn — hasn't silently changed; see
/// `trivial_program_with`'s doc comment for why the off-path strategy shape
/// is deliberately kept byte-for-byte the same for every flag-gated column.
#[test]
fn awkward_values_off_never_draws_null() {
    let mut runner = TestRunner::deterministic();
    let strategy = trivial_program_with(false);
    for _ in 0..200 {
        let program = strategy
            .new_tree(&mut runner)
            .expect("strategy must produce a value")
            .current();
        assert!(
            all_op_values(&program).iter().all(Option::is_some),
            "awkward_values=false must never draw NULL: {program:#?}"
        );
    }
}

/// With the awkward-value feature flag on, the new NULL shapes actually
/// appear — the other half of the same coverage meta-test (design doc §3).
#[test]
fn awkward_values_on_sometimes_draws_null() {
    let mut runner = TestRunner::deterministic();
    let strategy = trivial_program_with(true);
    let saw_null = (0..500).any(|_| {
        let program = strategy
            .new_tree(&mut runner)
            .expect("strategy must produce a value")
            .current();
        all_op_values(&program).iter().any(Option::is_none)
    });
    assert!(
        saw_null,
        "awkward_values=true must draw NULL at least once across 500 samples"
    );
}

/// With the awkward-value feature flag on, the numeric `NaN` is drawn too
/// (the generated `Numeric` columns are `numeric(14,2)`, which admits it), as
/// an insert's value and as an update's, at a low rate; with it off, never.
/// `Infinity` is never drawn: `numeric(p,s)` refuses it.
#[test]
fn awkward_values_draw_numeric_nan_on_insert_and_update_only_when_on() {
    let count = |awkward_values: bool| {
        let mut runner = TestRunner::deterministic();
        let strategy = trivial_program_with(awkward_values);
        let (mut inserted, mut updated, mut values, mut infinite) =
            (0usize, 0usize, 0usize, 0usize);
        for _ in 0..500 {
            let program = strategy
                .new_tree(&mut runner)
                .expect("strategy must produce a value")
                .current();
            for op in &program.ops {
                let (nan, other) = match op {
                    Op::Insert { row, .. } => (&mut inserted, row.as_slice()),
                    Op::Update { changes, .. } => (&mut updated, changes.as_slice()),
                    _ => continue,
                };
                for (_, value) in other {
                    values += 1;
                    match value.as_deref() {
                        Some("NaN") => *nan += 1,
                        Some(text) if text.contains("nfinity") => infinite += 1,
                        _ => {}
                    }
                }
            }
        }
        (inserted, updated, values, infinite)
    };
    let (inserted, updated, values, infinite) = count(true);
    assert!(inserted > 0, "no NaN insert in 500 programs");
    assert!(updated > 0, "no NaN update in 500 programs");
    assert_eq!(infinite, 0, "numeric(p,s) refuses Infinity");
    assert!(
        (inserted + updated) * 100 < values * 5,
        "NaN should stay rare: {} of {values} values",
        inserted + updated
    );
    let (inserted, updated, _, _) = count(false);
    assert_eq!(
        (inserted, updated),
        (0, 0),
        "awkward_values=false must never draw NaN"
    );
}

/// The `JOIN` tier's cases draw `NaN` only into the aggregate arguments of
/// a case whose `ja.x`/`jb.y` are `numeric` or a float (#1119; an `integer`
/// column refuses it), a `numeric` case carries no `SUM(ja.x + 1)` (define
/// refuses a sum over an unconstrained `numeric`), and both `numeric` and
/// `integer` cases are drawn.
#[test]
fn join_cases_draw_nan_only_into_numeric_arguments() {
    let mut runner = TestRunner::deterministic();
    let strategy = generative::generate::join::join_case_strategy();
    let (mut numeric_cases, mut integer_cases, mut nans) = (0usize, 0usize, 0usize);
    for _ in 0..200 {
        let case = strategy
            .new_tree(&mut runner)
            .expect("strategy must produce a value")
            .current();
        let program = &case.program;
        let column_type = |table: &str, column: &str| {
            program
                .tables
                .iter()
                .find(|t| t.name == table)
                .and_then(|t| t.columns.iter().find(|c| c.name == column))
                .map(|c| c.value_type)
        };
        let numeric = column_type("ja", "x") == Some(ValueType::Numeric);
        assert_eq!(numeric, column_type("jb", "y") == Some(ValueType::Numeric));
        if numeric {
            numeric_cases += 1;
            assert!(
                program
                    .defs
                    .iter()
                    .all(|def| def.fields.iter().all(|f| f.name != "sx1")),
                "a numeric case keeps SUM(ja.x + 1)"
            );
        } else if column_type("ja", "x") == Some(ValueType::Integer(IntWidth::Int4)) {
            integer_cases += 1;
        }
        for op in &program.ops {
            let (table, cells) = match op {
                Op::Insert { table, row, .. } => (table, row),
                Op::Update { table, changes, .. } => (table, changes),
                _ => continue,
            };
            for (column, value) in cells {
                if value.as_deref() == Some("NaN") {
                    nans += 1;
                    assert!(
                        matches!(
                            column_type(table, column),
                            Some(ValueType::Numeric | ValueType::Float(_))
                        ),
                        "NaN written to {table}.{column}"
                    );
                }
            }
        }
    }
    assert!(
        numeric_cases > 0 && integer_cases > numeric_cases,
        "{numeric_cases} numeric of 200"
    );
    assert!(nans > 0, "no NaN in {numeric_cases} numeric cases");
}

/// A grouping (grain) value's `NULL` draw
/// actually appears, and does so **regardless of `awkward_values`** —
/// unlike every other awkward-value column, `generate::strategy::grain_value`
/// is not gated by the flag (see `trivial_program_with`'s doc comment), so
/// this samples both `false` and `true` and expects to see it either way.
/// Complements [`awkward_values_off_never_draws_null`]/
/// `awkward_values_on_sometimes_draws_null` above, which deliberately
/// exclude the grain column from their own check via [`all_op_values`]/
/// [`grain_column`] — this is the other half, asserting what those two
/// leave out actually happens.
#[test]
fn grain_value_sometimes_draws_null_regardless_of_awkward_values() {
    for awkward_values in [false, true] {
        let mut runner = TestRunner::deterministic();
        let strategy = trivial_program_with(awkward_values);
        let saw_null_grain = (0..500).any(|_| {
            let program = strategy
                .new_tree(&mut runner)
                .expect("strategy must produce a value")
                .current();
            program.ops.iter().any(|op| match op {
                Op::Insert { table, row, .. } => row.iter().any(|(name, v)| {
                    v.is_none() && grain_column(&program, table).as_deref() == Some(name)
                }),
                Op::BulkInsert { table, rows, .. } => rows.iter().any(|row| {
                    row.iter().any(|(name, v)| {
                        v.is_none() && grain_column(&program, table).as_deref() == Some(name)
                    })
                }),
                _ => false,
            })
        });
        assert!(
            saw_null_grain,
            "grain_value must draw NULL at least once across 500 samples \
             (awkward_values={awkward_values})"
        );
    }
}

/// The default [`trivial_program`] strategy (awkward values on) also
/// occasionally draws a genuine `apply()`-failing duplicate-pk insert
/// — sampled the same way as the NULL check above.
#[test]
fn trivial_program_sometimes_draws_a_duplicate_pk_insert() {
    let mut runner = TestRunner::deterministic();
    let strategy = trivial_program();
    let saw_duplicate = (0..500).any(|_| {
        let program = strategy
            .new_tree(&mut runner)
            .expect("strategy must produce a value")
            .current();
        program.ops.iter().any(|op| matches!(op, Op::Insert { .. }))
            && has_duplicate_pk_insert(&program)
    });
    assert!(
        saw_duplicate,
        "the generator must sometimes draw a duplicate-pk insert across 500 samples"
    );
}

/// Whether any table in `program` has two inserts at the same pk. Keyed by
/// `(table name, pk)`, not pk alone: a program
/// can draw multiple tables, and every table's seeded pks independently
/// start at 1 (see `generate::tests::pk_liveness_multi_table`) — table A's
/// pk 1 and table B's pk 1 are two different rows, not a duplicate, so
/// pk-alone dedup would false-positive on the common case of two tables each
/// seeding a pk-1 row. Each insert's pk column is looked up on *its own*
/// target table (via `Op::Insert`'s `table` field), not assumed to be
/// `program.tables[0]`'s — a different table's pk column has a different
/// name (see `NamePool`), so that assumption would otherwise panic the
/// first time an insert targeted any table but the first one drawn.
fn has_duplicate_pk_insert(program: &generative::model::Program) -> bool {
    let mut seen = HashSet::new();
    for op in &program.ops {
        if let Op::Insert {
            table: table_name,
            row,
            ..
        } = op
        {
            let table = program
                .tables
                .iter()
                .find(|t| &t.name == table_name)
                .expect("insert must target a declared table");
            let pk = row
                .iter()
                .find(|(name, _)| *name == table.pk_col)
                .and_then(|(_, v)| v.clone())
                .expect("insert must carry a pk value");
            if !seen.insert((table_name.clone(), pk)) {
                return true;
            }
        }
    }
    false
}

/// Generator invariants survive generation (design doc §2's structural
/// invariant): the primary-key column is always declared on its table, and
/// every `Insert` always carries a non-NULL value for it. `Mutate` is a
/// hand-built enum with no representable state that could null or drop the
/// pk (see [`Mutate`] and `build_program`, which always writes
/// `Some(pk.to_string())` for the pk column of every insert it emits) — so
/// there is no proptest shrink step that could strand this invariant, and
/// sampling broadly here is a check on the generator's actual behavior, not
/// just its types.
#[test]
fn pk_column_is_never_null_or_missing_across_many_generated_programs() {
    let mut runner = TestRunner::deterministic();
    let strategy = trivial_program();
    for _ in 0..200 {
        let program = strategy
            .new_tree(&mut runner)
            .expect("strategy must produce a value")
            .current();
        for table in &program.tables {
            assert!(
                table.columns.iter().any(|c| c.name == table.pk_col),
                "every table must declare its own pk column: {program:#?}"
            );
        }
        for op in &program.ops {
            if let Op::Insert {
                table: table_name,
                row,
                ..
            } = op
            {
                let table = program
                    .tables
                    .iter()
                    .find(|t| &t.name == table_name)
                    .expect("insert must target a declared table");
                let pk_value = row
                    .iter()
                    .find(|(name, _)| name == &table.pk_col)
                    .map(|(_, v)| v);
                assert!(
                    matches!(pk_value, Some(Some(_))),
                    "the pk column must be present and non-NULL on every insert: {program:#?}"
                );
            }
        }
    }
}

/// Sanity check on the `Mutate` shape itself, independent of sampling: a
/// `DuplicateInsert` targets a seeded pk (never `seed_count + 1`, which would
/// miss and not be a duplicate). Cheap, no DB, and pins the invariant the
/// `mutate()` strategy relies on.
#[test]
fn duplicate_insert_is_a_distinct_mutate_from_update_and_delete() {
    let program = build_program(
        &[(Some(1), Some(2))],
        &[Mutate::DuplicateInsert {
            pk: 1,
            c1: Some(3),
            c2: Some(4),
        }],
    );
    assert_eq!(program.ops.len(), 2);
    assert!(matches!(program.ops[1], Op::Insert { .. }));
}

/// The [`Coverage`] accumulator's floors — no
/// database, no `Harness`, just the default strategy sampled many times, same
/// as every other test in this file. This is the fast half of the coverage accumulator's payoff: if
/// the generator's own machinery ever stopped drawing one of these shapes (a
/// `Delete`, a genuinely-failing op, a zero-row no-op, `+`, a numeric column, a
/// `OneToOne` def), this test would catch it in milliseconds, without ever
/// standing up a cluster. It deliberately does not check NULL or
/// duplicate-pk-insert specifically — the two tests above already cover those,
/// and `Coverage` itself only looks at op kind/outcome/structure, never op
/// values.
#[test]
fn a_real_run_of_the_default_strategy_meets_its_coverage_floors() {
    let mut runner = TestRunner::deterministic();
    let strategy = trivial_program();
    let mut coverage = generative::run::Coverage::new();
    for _ in 0..500 {
        let program = strategy
            .new_tree(&mut runner)
            .expect("strategy must produce a value")
            .current();

        // Unlike NULL/duplicate-insert (genuinely
        // probabilistic, checked only in aggregate below), every table
        // always gets one Text/Boolean/Uuid column — so this is checked on
        // *every* sampled program, not just "at least one of 500", the
        // stronger form the task calls for where it actually holds.
        for table in &program.tables {
            let types = sorted_value_types(value_column_types(table));
            assert_eq!(
                types,
                vec!["boolean", "numeric", "text", "uuid"],
                "every table must always have exactly this value-column type surface: \
                 {program:#?}"
            );
            // The pk is excluded above because it is a key, not a value —
            // but it is still pinned, since its recorded type is an
            // honest `bigint` that every DDL and cast site
            // renders straight from (`backend::sql::column_pg_type`).
            let pk = table
                .columns
                .iter()
                .find(|c| c.name == table.pk_col)
                .expect("every table has its pk column");
            assert_eq!(
                pk.value_type,
                generative::model::PRIMARY_KEY_VALUE_TYPE,
                "the primary key's recorded type must stay the one the DDL renders: \
                 {program:#?}"
            );
        }

        coverage.record_program(&program);
    }

    for kind in ["Insert", "Update", "Delete"] {
        assert!(
            coverage.ops_by_kind.get(kind).copied().unwrap_or(0) > 0,
            "coverage floor failed: expected at least one {kind} op across 500 samples:\n{coverage}"
        );
    }

    for outcome in ["Succeeds", "Fails", "AffectsNoRows"] {
        assert!(
            coverage.ops_by_outcome.get(outcome).copied().unwrap_or(0) > 0,
            "coverage floor failed: expected at least one op with outcome {outcome} across 500 \
             samples:\n{coverage}"
        );
    }

    // Every table always gets one Text, one
    // Boolean, and one Uuid column (not a probabilistically-drawn shape like
    // NULL/duplicate-insert above), so these are an unconditional floor —
    // "every single sample", not "at least one of 500" — over 500 samples of
    // a strategy that always draws at least one table.
    for value_type in ["numeric", "text", "boolean", "uuid"] {
        assert!(
            coverage.types_exercised.contains(value_type),
            "coverage floor failed: expected {value_type:?} among types_exercised:\n{coverage}"
        );
    }

    assert!(
        coverage.key_spaces.contains_key("OneToOne"),
        "coverage floor failed: expected \"OneToOne\" among key_spaces:\n{coverage}"
    );

    for shape in ["Column", "BinaryOp"] {
        assert!(
            coverage.expr_shapes.contains(shape),
            "coverage floor failed: expected {shape:?} among expr_shapes:\n{coverage}"
        );
    }

    assert!(
        coverage.operators.contains("Add"),
        "coverage floor failed: expected \"Add\" among operators:\n{coverage}"
    );
}

/// The default strategy must sometimes draw more
/// than one source table — sampled the same way as
/// `awkward_values_on_sometimes_draws_null`/
/// `trivial_program_sometimes_draws_a_duplicate_pk_insert` above. A single-table
/// generator could never draw this; this is the coverage meta-test that would
/// catch the multi-table widening silently regressing back to always-one (design doc §3 "coverage
/// that silently drops out").
#[test]
fn trivial_program_sometimes_draws_more_than_one_table() {
    let mut runner = TestRunner::deterministic();
    let strategy = trivial_program();
    let saw_multiple_tables = (0..500).any(|_| {
        let program = strategy
            .new_tree(&mut runner)
            .expect("strategy must produce a value")
            .current();
        program.tables.len() > 1
    });
    assert!(
        saw_multiple_tables,
        "the generator must sometimes draw more than one table across 500 samples"
    );
}

/// The definition-count half of the multi-table coverage floor: the default strategy
/// must sometimes draw more than one definition in the same program
/// (whether or not those definitions share a source table — this test only
/// asserts the count, not the fan-out shape).
#[test]
fn trivial_program_sometimes_draws_more_than_one_definition() {
    let mut runner = TestRunner::deterministic();
    let strategy = trivial_program();
    let saw_multiple_defs = (0..500).any(|_| {
        let program = strategy
            .new_tree(&mut runner)
            .expect("strategy must produce a value")
            .current();
        program.defs.len() > 1
    });
    assert!(
        saw_multiple_defs,
        "the generator must sometimes draw more than one definition across 500 samples"
    );
}

/// Both "two defs sharing one source table" and "defs spread across
/// different source tables" must be reachable — the goal is that
/// neither shape is forced out by the other. Sampled together (rather than
/// as two separate single-shape tests) so a single 500-sample run has to
/// produce both, matching how the strategy actually draws (independently,
/// not correlated).
#[test]
fn trivial_program_sometimes_draws_defs_sharing_a_source_and_sometimes_draws_defs_on_different_sources()
 {
    let mut runner = TestRunner::deterministic();
    let strategy = trivial_program();
    let mut saw_shared_source = false;
    let mut saw_different_sources = false;
    for _ in 0..500 {
        let program = strategy
            .new_tree(&mut runner)
            .expect("strategy must produce a value")
            .current();
        if program.defs.len() < 2 {
            continue;
        }
        let sources: Vec<&str> = program.defs.iter().map(|d| d.source.as_str()).collect();
        let mut deduped = sources.clone();
        deduped.sort_unstable();
        deduped.dedup();
        if deduped.len() < sources.len() {
            // At least two defs collapsed onto the same source.
            saw_shared_source = true;
        }
        if deduped.len() == sources.len() {
            // Every def in this sample has its own distinct source.
            saw_different_sources = true;
        }
    }
    assert!(
        saw_shared_source,
        "expected at least one sample where two or more defs share a source table across 500 samples"
    );
    assert!(
        saw_different_sources,
        "expected at least one sample where all defs draw distinct source tables across 500 samples"
    );
}

/// The default strategy's new "derived" field
/// (`generate::DerivedShape`) must sometimes draw `Operator::GreaterThan` —
/// sampled the same way as every other genuinely-probabilistic floor above
/// (many samples, not every sample: which expression a def draws is random).
#[test]
fn trivial_program_sometimes_draws_greater_than() {
    let mut runner = TestRunner::deterministic();
    let strategy = trivial_program();
    let mut coverage = generative::run::Coverage::new();
    for _ in 0..500 {
        let program = strategy
            .new_tree(&mut runner)
            .expect("strategy must produce a value")
            .current();
        coverage.record_program(&program);
    }
    assert!(
        coverage.operators.contains("GreaterThan"),
        "coverage floor failed: expected \"GreaterThan\" among operators across 500 samples:\n{coverage}"
    );
}

/// Every scalar function in the registry, and `COALESCE`, must appear at
/// least once across many samples — the same "each shape reachable across a
/// bounded number of samples" floor as `GreaterThan` above, applied to every
/// function `generate::DerivedShape` can draw (which is every one the registry
/// admits).
#[test]
fn trivial_program_draws_every_scalar_function_at_least_once() {
    let mut runner = TestRunner::deterministic();
    let strategy = trivial_program();
    let mut coverage = generative::run::Coverage::new();
    // Many registry entries share the draw (every comparison family, `CASE`,
    // `NULLIF`), so a function is rare enough to need the larger sample.
    for _ in 0..4000 {
        let program = strategy
            .new_tree(&mut runner)
            .expect("strategy must produce a value")
            .current();
        coverage.record_program(&program);
    }
    // Every function the registry admits, so a new entry is held to the same
    // floor with no change here.
    for function in trellis::dev::defs::registry::FUNCTIONS
        .iter()
        .map(|spec| spec.name)
        .chain(["COALESCE"])
    {
        assert!(
            coverage.functions.contains(function),
            "coverage floor failed: expected {function:?} among functions across 4000 samples:\n{coverage}"
        );
    }
}

/// The default strategy must sometimes draw a
/// nested (depth >= 3) expression tree — e.g. `(c1 + c2) > c1` or
/// `STRPOS(text_col, 'x') > 0` — not just the single-operator/single-function
/// leaves a shallow draw (and `total`) gives. `Coverage::max_expr_depth` is the accumulator this asserts
/// against; see its doc comment for why it's tracked separately from
/// `expr_shapes`.
#[test]
fn trivial_program_sometimes_draws_a_nested_expression() {
    let mut runner = TestRunner::deterministic();
    let strategy = trivial_program();
    let mut coverage = generative::run::Coverage::new();
    for _ in 0..500 {
        let program = strategy
            .new_tree(&mut runner)
            .expect("strategy must produce a value")
            .current();
        coverage.record_program(&program);
    }
    assert!(
        coverage.max_expr_depth >= 3,
        "coverage floor failed: expected a nested expression of depth >= 3 across 500 samples \
         (max depth seen: {}):\n{coverage}",
        coverage.max_expr_depth
    );
}

/// The aggregate calls a `GROUP BY` definition can draw: the group basis's admitted
/// set. Define refuses every other aggregate function on a plain aggregate.
const ADMITTED_AGGREGATE_CALLS: &[(&str, &str)] = &[
    ("COUNT", "*"),
    ("COUNT", "column"),
    ("SUM", "column"),
    ("AVG", "column"),
];

/// Every aggregate function the generator draws on a
/// `GROUP BY` definition is one the group basis admits, and every admitted
/// call shape is actually drawn. A `SUM`/`AVG` argument is a bare column of a
/// `numeric` (declared `numeric(14,2)` by the DDL) or integer type, never an
/// expression, whose type would be unconstrained `numeric`.
#[test]
fn trivial_program_draws_exactly_the_admitted_aggregate_set() {
    let mut runner = TestRunner::deterministic();
    let strategy = trivial_program();
    let mut coverage = generative::run::Coverage::new();
    for _ in 0..1000 {
        let program = strategy
            .new_tree(&mut runner)
            .expect("strategy must produce a value")
            .current();
        for def in program
            .defs
            .iter()
            .filter(|def| matches!(def.key_space, KeySpace::Aggregate { .. }))
        {
            let source = program
                .tables
                .iter()
                .find(|t| t.name == def.source)
                .expect("a definition's source is one of the program's tables");
            for field in &def.fields[1..] {
                let Expr::FunctionCall { name, args } = &field.expr else {
                    panic!("an aggregate field must be an aggregate call: {def:#?}");
                };
                let argument_type = match args.as_slice() {
                    [] => None,
                    [Expr::Column(column)] => Some(
                        source
                            .columns
                            .iter()
                            .find(|c| &c.name == column)
                            .expect("an aggregated column exists")
                            .value_type,
                    ),
                    _ => panic!("an aggregate argument must be a bare column: {def:#?}"),
                };
                match (name.as_str(), argument_type) {
                    ("COUNT", _) => {}
                    ("SUM" | "AVG", Some(ValueType::Numeric | ValueType::Integer(_))) => {}
                    _ => panic!("{name} over {argument_type:?} is not admitted: {def:#?}"),
                }
            }
        }
        coverage.record_program(&program);
    }
    for (function, argument) in ADMITTED_AGGREGATE_CALLS {
        assert!(
            coverage
                .aggregate_call_cases
                .get(&("Aggregate", function, argument))
                .is_some_and(|&n| n > 0),
            "expected {function}({argument}) inside a GROUP BY def across 1000 samples:              {coverage}"
        );
    }
}

/// The key-space half of the aggregate coverage floor: the default strategy must
/// sometimes draw a `KeySpace::Aggregate` definition at all (not just
/// `OneToOne`) — sampled the same way as
/// `trivial_program_sometimes_draws_more_than_one_table` above.
#[test]
fn trivial_program_sometimes_draws_an_aggregate_key_space() {
    let mut runner = TestRunner::deterministic();
    let strategy = trivial_program();
    let saw_aggregate = (0..500).any(|_| {
        let program = strategy
            .new_tree(&mut runner)
            .expect("strategy must produce a value")
            .current();
        program
            .defs
            .iter()
            .any(|def| matches!(def.key_space, KeySpace::Aggregate { .. }))
    });
    assert!(
        saw_aggregate,
        "the generator must sometimes draw a KeySpace::Aggregate definition across 500 samples"
    );
}

/// Regression coverage floor for a real engine bug (in the old, now-deleted
/// aggregate apply path's contribution folding): a brand-new `Aggregate` group
/// whose only source row has a `NULL` value for its sole `SUM`/`AVG`
/// argument used to never get a target row written at all. The generator's
/// existing `awkward_values` `NULL`-drawing logic (`generate::strategy::value`,
/// exercised on every column including a table's very first seed row) already
/// draws exactly this shape by construction — nothing new needed there, see
/// `awkward_values_on_sometimes_draws_null` above for the general NULL floor
/// this specializes — so this is purely a coverage floor confirming the
/// specific "NULL on the table's very first live row, for a column that is
/// some Aggregate def's SUM/AVG argument" shape stays reliably reachable, the
/// same "coverage that silently drops out" principle every other floor test
/// in this file already checks for its own shape.
#[test]
fn trivial_program_sometimes_draws_a_null_first_row_for_an_aggregate_sum_avg_argument() {
    let mut runner = TestRunner::deterministic();
    let strategy = trivial_program();
    let saw_it = (0..2000).any(|_| {
        let program = strategy
            .new_tree(&mut runner)
            .expect("strategy must produce a value")
            .current();
        program_has_null_first_row_sum_avg_arg(&program)
    });
    assert!(
        saw_it,
        "expected at least one sample with a NULL value on a table's very first \
         live row for a column used as some Aggregate def's SUM/AVG argument, \
         across 2000 samples"
    );
}

/// Whether any [`KeySpace::Aggregate`] def in `program` has a `SUM`/`AVG`
/// field whose argument column is `NULL` on its source table's very first
/// `Insert` op (in program order — seed-before-mutate means this is always
/// the table's first-ever seeded row, never a later mutate). Mirrors the
/// exact shape that used to make `add_contributions`'s missing-entry bug
/// bite: a group whose only contributing row is that same first row, with a
/// `NULL` argument and no other row yet to anchor a write.
fn program_has_null_first_row_sum_avg_arg(program: &Program) -> bool {
    for def in &program.defs {
        if !matches!(def.key_space, KeySpace::Aggregate { .. }) {
            continue;
        }
        let sum_avg_columns = def.fields.iter().filter_map(|field| match &field.expr {
            Expr::FunctionCall { name, args } if name == "SUM" || name == "AVG" => {
                match args.first() {
                    Some(Expr::Column(col)) => Some(col.as_str()),
                    _ => None,
                }
            }
            _ => None,
        });
        let Some(Op::Insert { row, .. }) = program
            .ops
            .iter()
            .find(|op| matches!(op, Op::Insert { table, .. } if table == &def.source))
        else {
            continue;
        };
        for col in sum_avg_columns {
            if row
                .iter()
                .any(|(name, value)| name == col && value.is_none())
            {
                return true;
            }
        }
    }
    false
}

/// `noise_plan_for` must sometimes draw a non-empty
/// plan at all (as opposed to always drawing zero events, which would make
/// `tests/noise.rs`'s property vacuous) — sampled at a representative op
/// count (4, `generate::MAX_MUTATES`'s own ceiling) the same way every other
/// floor test here samples `trivial_program()`.
#[test]
fn noise_plan_for_sometimes_draws_at_least_one_event() {
    let mut runner = TestRunner::deterministic();
    let strategy = noise_plan_for(4);
    let saw_nonempty = (0..500).any(|_| {
        let plan = strategy
            .new_tree(&mut runner)
            .expect("strategy must produce a value")
            .current();
        !plan.events.is_empty()
    });
    assert!(
        saw_nonempty,
        "noise_plan_for must sometimes draw at least one event across 500 samples"
    );
}

/// Every [`NoiseAction`] variant — both DML (`Insert`/`Update`/`Delete`)
/// and DDL (`AddColumn`/`DropColumn`) — must be reachable across enough
/// samples, matching this suite's own "every shape reachable across a
/// bounded number of samples" convention (e.g.
/// `trivial_program_draws_every_scalar_function_at_least_once` above). If
/// `AddColumn`/`DropColumn` silently stopped being drawn, the noise would
/// quietly regress to DML-only without any test noticing.
#[test]
fn noise_plan_for_draws_every_action_variant_across_enough_samples() {
    let mut runner = TestRunner::deterministic();
    let strategy = noise_plan_for(4);
    let mut saw_insert = false;
    let mut saw_update = false;
    let mut saw_delete = false;
    let mut saw_add_column = false;
    let mut saw_drop_column = false;
    for _ in 0..500 {
        let plan = strategy
            .new_tree(&mut runner)
            .expect("strategy must produce a value")
            .current();
        for event in &plan.events {
            let NoiseEventKind::Table(action) = &event.kind else {
                panic!("noise_plan_for must only ever draw Table(..) events, got {event:?}");
            };
            match action {
                NoiseAction::Insert { .. } => saw_insert = true,
                NoiseAction::Update { .. } => saw_update = true,
                NoiseAction::Delete { .. } => saw_delete = true,
                NoiseAction::AddColumn { .. } => saw_add_column = true,
                NoiseAction::DropColumn { .. } => saw_drop_column = true,
            }
        }
        if saw_insert && saw_update && saw_delete && saw_add_column && saw_drop_column {
            break;
        }
    }
    assert!(
        saw_insert,
        "expected an Insert noise action across 500 samples"
    );
    assert!(
        saw_update,
        "expected an Update noise action across 500 samples"
    );
    assert!(
        saw_delete,
        "expected a Delete noise action across 500 samples"
    );
    assert!(
        saw_add_column,
        "expected an AddColumn noise action across 500 samples"
    );
    assert!(
        saw_drop_column,
        "expected a DropColumn noise action across 500 samples"
    );
}

/// `noise_plan_for` must sometimes draw an event at position `0` (fires
/// before any real op) and sometimes at the last legal position (`op_count`,
/// fires after the very last real op) — both ends of the interleaving range
/// need real coverage, not just the middle.
#[test]
fn noise_plan_for_sometimes_fires_at_both_ends_of_the_op_stream() {
    let mut runner = TestRunner::deterministic();
    let op_count = 4;
    let strategy = noise_plan_for(op_count);
    let mut saw_start = false;
    let mut saw_end = false;
    for _ in 0..500 {
        let plan = strategy
            .new_tree(&mut runner)
            .expect("strategy must produce a value")
            .current();
        if plan.events.iter().any(|e| e.before_op == 0) {
            saw_start = true;
        }
        if plan.events.iter().any(|e| e.before_op == op_count) {
            saw_end = true;
        }
        if saw_start && saw_end {
            break;
        }
    }
    assert!(
        saw_start,
        "expected a noise event at position 0 (before any real op) across 500 samples"
    );
    assert!(
        saw_end,
        "expected a noise event at the last position (after the last real op) across 500 samples"
    );
}

/// `checkpoint_plan_for` must sometimes draw at least
/// one `CHECKPOINT` event (not always zero, which would make
/// `tests/noise.rs`'s checkpoint property vacuous), and every drawn event
/// must actually be the `CHECKPOINT` admin statement (the whole
/// point), never a `Table(..)` event (this plan never installs a table at
/// all).
#[test]
fn checkpoint_plan_for_sometimes_draws_at_least_one_checkpoint() {
    let mut runner = TestRunner::deterministic();
    let strategy = checkpoint_plan_for(4);
    let mut saw_checkpoint = false;
    for _ in 0..500 {
        let plan = strategy
            .new_tree(&mut runner)
            .expect("strategy must produce a value")
            .current();
        assert!(
            plan.table.is_none(),
            "checkpoint_plan_for must never install a noise table: {plan:?}"
        );
        for event in &plan.events {
            match &event.kind {
                NoiseEventKind::Admin(sql) => {
                    assert_eq!(
                        sql, "CHECKPOINT",
                        "checkpoint_plan_for must only draw CHECKPOINT"
                    );
                    saw_checkpoint = true;
                }
                NoiseEventKind::Table(action) => {
                    panic!("checkpoint_plan_for must never draw a Table(..) event, got {action:?}")
                }
            }
        }
    }
    assert!(
        saw_checkpoint,
        "checkpoint_plan_for must sometimes draw at least one CHECKPOINT across 500 samples"
    );
}

/// The coverage floor for the `db_admin` property's aging actions: across
/// 400 drawn plans, at least 10% hold a `VACUUM FREEZE` and at least 10% a
/// wrap across the xid epoch boundary, and the wraps' tails draw each band:
/// crossing at once (0), within the next few ops (1-16), and within the
/// engine's later drains (17-256).
#[test]
fn db_admin_plans_draw_freezes_and_wraps_across_every_tail_band() {
    let mut runner = TestRunner::deterministic();
    let strategy = trivial_program().prop_flat_map(|program| db_admin_plan_for(&program));
    let samples = 400;
    let (mut freezes, mut wraps) = (0, 0);
    let mut bands = [false; 3];
    for _ in 0..samples {
        let plan = strategy
            .new_tree(&mut runner)
            .expect("strategy must produce a value")
            .current();
        let mut has = (false, false);
        for event in &plan.events {
            match event.action {
                DbAdminAction::VacuumFreeze => has.0 = true,
                DbAdminAction::WrapXids { tail } => {
                    has.1 = true;
                    bands[match tail {
                        0 => 0,
                        1..=16 => 1,
                        _ => 2,
                    }] = true;
                }
                _ => {}
            }
        }
        freezes += usize::from(has.0);
        wraps += usize::from(has.1);
    }
    assert!(
        freezes * 10 >= samples,
        "{freezes} of {samples} plans freeze"
    );
    assert!(wraps * 10 >= samples, "{wraps} of {samples} plans wrap");
    assert_eq!(bands, [true; 3], "tail bands drawn: {bands:?}");
}

/// The coverage floor for the `db_admin` property's engine clock steps:
/// across 400 drawn plans, at least 10% step the engine's clock, and every
/// step (hours and days forward, seconds back) is drawn.
#[test]
fn db_admin_plans_step_the_engine_clock_every_way() {
    let mut runner = TestRunner::deterministic();
    let strategy = trivial_program().prop_flat_map(|program| db_admin_plan_for(&program));
    let samples = 400;
    let mut stepping = 0;
    let mut steps = [false; 3];
    for _ in 0..samples {
        let plan = strategy
            .new_tree(&mut runner)
            .expect("strategy must produce a value")
            .current();
        let mut stepped = false;
        for event in &plan.events {
            if let DbAdminAction::StepEngineClock(step) = event.action {
                steps[step as usize] = true;
                stepped = true;
            }
        }
        stepping += usize::from(stepped);
    }
    assert!(
        stepping * 10 >= samples,
        "{stepping} of {samples} plans step the engine clock"
    );
    assert_eq!(steps, [true; 3], "engine clock steps drawn: {steps:?}");
}

/// The coverage floor for the `db_admin` property's counter starts: across
/// 400 drawn plans, at least 10% start the counters near `i32::MAX` and at
/// least 10% near `i64::MAX`.
#[test]
fn db_admin_plans_start_counters_near_both_limits() {
    let mut runner = TestRunner::deterministic();
    let strategy = trivial_program().prop_flat_map(|program| db_admin_plan_for(&program));
    let samples = 400;
    let (mut narrow, mut wide) = (0, 0);
    for _ in 0..samples {
        let plan = strategy
            .new_tree(&mut runner)
            .expect("strategy must produce a value")
            .current();
        match plan.counters_near {
            Some(CounterLimit::Int32 { .. }) => narrow += 1,
            Some(CounterLimit::Int64) => wide += 1,
            None => {}
        }
    }
    assert!(
        narrow * 10 >= samples,
        "{narrow} of {samples} near i32::MAX"
    );
    assert!(wide * 10 >= samples, "{wide} of {samples} near i64::MAX");
}

/// The coverage floor: `program_with_mid_stream_def_install`
/// must actually draw a deferred install (a nonzero `def_install_after_op`
/// entry) across enough samples — sampled the same way as
/// `trivial_program_sometimes_draws_more_than_one_table` above, via the
/// `Coverage` accumulator's own tally rather than hand-walking the field here
/// a second time.
#[test]
fn mid_stream_def_installs_actually_get_drawn() {
    let mut runner = TestRunner::deterministic();
    let strategy = program_with_mid_stream_def_install(true);
    let mut coverage = generative::run::Coverage::new();
    for _ in 0..500 {
        let program = strategy
            .new_tree(&mut runner)
            .expect("strategy must produce a value")
            .current();
        coverage.record_program(&program);
    }
    assert!(
        coverage.mid_stream_def_installs > 0,
        "coverage floor failed: expected at least one deferred (mid-stream) definition install \
         across 500 samples:\n{coverage}"
    );
}

/// The coverage floor, restart half:
/// `program_with_client_restart` must actually schedule a restart across
/// enough samples.
#[test]
fn client_restarts_actually_get_drawn() {
    let mut runner = TestRunner::deterministic();
    let strategy = program_with_client_restart(true);
    let mut coverage = generative::run::Coverage::new();
    for _ in 0..500 {
        let program = strategy
            .new_tree(&mut runner)
            .expect("strategy must produce a value")
            .current();
        coverage.record_program(&program);
    }
    assert!(
        coverage.client_restarts > 0,
        "coverage floor failed: expected at least one scheduled client restart across 500 \
         samples:\n{coverage}"
    );
}

/// The coverage floor, scale-out half: same shape as
/// `client_restarts_actually_get_drawn` above, over `program_with_scale_out`.
#[test]
fn client_scale_outs_actually_get_drawn() {
    let mut runner = TestRunner::deterministic();
    let strategy = program_with_scale_out(true);
    let mut coverage = generative::run::Coverage::new();
    for _ in 0..500 {
        let program = strategy
            .new_tree(&mut runner)
            .expect("strategy must produce a value")
            .current();
        coverage.record_program(&program);
    }
    assert!(
        coverage.client_scale_outs > 0,
        "coverage floor failed: expected at least one scheduled client scale-out across 500 \
         samples:\n{coverage}"
    );
}

/// The coverage floor, TRUNCATE half: the *default*
/// strategy (`trivial_program`, not a dedicated one — `Mutate::Truncate` is
/// drawn by the same shared `mutate()` strategy every other `Mutate` variant
/// is) must sometimes draw a `Truncate` op across enough samples.
#[test]
fn trivial_program_sometimes_draws_a_truncate() {
    let mut runner = TestRunner::deterministic();
    let strategy = trivial_program();
    let mut coverage = generative::run::Coverage::new();
    for _ in 0..500 {
        let program = strategy
            .new_tree(&mut runner)
            .expect("strategy must produce a value")
            .current();
        coverage.record_program(&program);
    }
    assert!(
        coverage.ops_by_kind.get("Truncate").copied().unwrap_or(0) > 0,
        "coverage floor failed: expected at least one Truncate op across 500 samples:\n{coverage}"
    );
}

/// The coverage floor, bulk-insert half:
/// `bulk_insert_program`'s row-count dimension must actually get
/// meaningfully large (not just "sometimes more than 1") across its shrink
/// range — sampled the same way as the other floor tests above, checking
/// `Coverage::max_bulk_insert_rows` against a threshold well above
/// `MAX_SEED_ROWS`/`MAX_MUTATES`-scale counts so this floor could only pass
/// if the dimension is real.
#[test]
fn bulk_insert_row_count_gets_meaningfully_large() {
    let mut runner = TestRunner::deterministic();
    let strategy = bulk_insert_program();
    let mut coverage = generative::run::Coverage::new();
    for _ in 0..500 {
        let program = strategy
            .new_tree(&mut runner)
            .expect("strategy must produce a value")
            .current();
        coverage.record_program(&program);
    }
    assert!(
        coverage.max_bulk_insert_rows > 100,
        "coverage floor failed: expected a bulk insert of more than 100 rows across 500 \
         samples:\n{coverage}"
    );
}

/// The generator draws `COUNT(<col>)` inside a `GROUP BY` def,
/// which counts only the group's rows whose column is not `NULL`.
///
/// Sampled with [`TestRunner::deterministic`] rather than `default()`, so
/// this pins what a fixed seed draws instead of being a probabilistic floor.
#[test]
fn trivial_program_draws_count_of_a_column_in_a_group_by() {
    let mut runner = TestRunner::deterministic();
    let strategy = trivial_program();
    let mut coverage = generative::run::Coverage::new();
    for _ in 0..500 {
        let program = strategy
            .new_tree(&mut runner)
            .expect("strategy must produce a value")
            .current();
        coverage.record_program(&program);
    }
    assert!(
        coverage
            .aggregate_call_cases
            .get(&("Aggregate", "COUNT", "column"))
            .is_some_and(|&n| n > 0),
        "the generator must draw COUNT(column) inside a GROUP BY def across 500 deterministic \
         samples: {coverage}"
    );
}

/// A failure that doesn't need the tables interleaved shrinks
/// back to the table-by-table order, within proptest's real shrink budget
/// (`4 * cases` iterations; `16` is the convergence properties' default
/// case count). The planted failure is "a `TRUNCATE` in a program with at
/// least two tables", which op order can't affect. Each run is seeded, so
/// this pins what the shrinker does rather than being a probabilistic floor.
///
/// Over 250 seeds about 78% of the shrunk counterexamples come back in table
/// order (from 176/243 to 197/236 across five seed families); the rest run
/// out of shrink budget. The bar is 70% over 250 seeds, below the lowest of
/// those: a bar at the mean passes or fails with whichever seeds a generator
/// change happens to shift.
#[test]
fn an_order_independent_failure_shrinks_to_the_table_by_table_order() {
    let is_table_ordered = |program: &Program| {
        let order: Vec<usize> = table_streams(program).concat();
        order.iter().copied().eq(0..program.ops.len())
    };
    let (mut failures, mut table_ordered) = (0, 0);
    for seed in 1..=250u8 {
        let mut runner = TestRunner::new_with_rng(
            Config {
                cases: 16,
                failure_persistence: None,
                ..Config::default()
            },
            TestRng::from_seed(RngAlgorithm::ChaCha, &[seed; 32]),
        );
        let result = runner.run(&trivial_program(), |program| {
            let truncates = program
                .ops
                .iter()
                .any(|op| matches!(op, Op::Truncate { .. }));
            if truncates && program.tables.len() >= 2 {
                Err(TestCaseError::fail("planted"))
            } else {
                Ok(())
            }
        });
        if let Err(TestError::Fail(_, shrunk)) = result {
            failures += 1;
            table_ordered += usize::from(is_table_ordered(&shrunk));
        }
    }
    assert!(
        failures >= 125,
        "the planted failure must be found: {failures}/250 seeds"
    );
    assert!(
        table_ordered * 100 >= failures * 70,
        "an order-independent failure must shrink to the table-by-table order: only \
         {table_ordered} of {failures} shrunk counterexamples did"
    );
}

/// The concurrent tier's hot-key cases reach every
/// [`ConcurrentShape`] in most cases, where the tier's original draw
/// (`trivial_program` in bursts of 1 to 4 ops, one lane) reaches almost
/// none. Both tallies are printed, so a run of this test is the before/after
/// comparison. The floors are loose next to what the strategy draws today
/// (every shape in nearly every case), so they only catch a shape dropping
/// out, not ordinary sampling noise.
#[test]
fn the_hot_key_tier_draws_every_concurrent_shape() {
    const SAMPLES: usize = 40;
    let mut runner = TestRunner::deterministic();

    let mut before = generative::run::Coverage::new();
    let serial = (trivial_program(), 1..=4usize);
    for _ in 0..SAMPLES {
        let (program, burst_size) = serial
            .new_tree(&mut runner)
            .expect("strategy must produce a value")
            .current();
        before.record_concurrent_plan(&program, &concurrent_plan(&program, burst_size, 1));
    }

    let mut after = generative::run::Coverage::new();
    let strategy = hot_key_case();
    for _ in 0..SAMPLES {
        let case = strategy
            .new_tree(&mut runner)
            .expect("strategy must produce a value")
            .current();
        after.record_program(&case.program);
        after.record_concurrent_plan(&case.program, &case.plan);
    }

    eprintln!(
        "concurrent shapes over {SAMPLES} cases, before (trivial_program, bursts of 1-4, one \
         lane): {:?}\nafter (hot_key_case): {:?}",
        before.concurrent_shape_cases, after.concurrent_shape_cases
    );
    assert!(
        after.concurrent_actions.is_empty(),
        "hot_key_case takes no mid-burst action (mid_burst_case does): {after}"
    );
    for shape in ConcurrentShape::HOT_KEY {
        let reached = after
            .concurrent_shape_cases
            .get(shape.name())
            .copied()
            .unwrap_or(0);
        assert!(
            reached * 2 >= SAMPLES,
            "hot_key_case must reach {} in at least half of {SAMPLES} cases, got {reached}: \
             {after}",
            shape.name()
        );
    }
}

/// The partitioned hot-key cases (#1331) reach every hot-key
/// [`ConcurrentShape`] as the unpartitioned ones do, over all three
/// partition strategies, and take no mid-burst action.
#[test]
fn the_partitioned_hot_key_tier_draws_every_concurrent_shape() {
    const SAMPLES: usize = 40;
    let mut runner = TestRunner::deterministic();
    let mut coverage = generative::run::Coverage::new();
    let strategy = partitioned_hot_key_case();
    for _ in 0..SAMPLES {
        let case = strategy
            .new_tree(&mut runner)
            .expect("strategy must produce a value")
            .current();
        coverage.record_program(&case.program);
        coverage.record_concurrent_plan(&case.program, &case.plan);
    }
    eprintln!(
        "partitioned hot-key shapes over {SAMPLES} cases: {:?}",
        coverage.concurrent_shape_cases
    );
    assert!(
        coverage.concurrent_actions.is_empty(),
        "partitioned_hot_key_case takes no mid-burst action: {coverage}"
    );
    for shape in ConcurrentShape::HOT_KEY {
        let reached = coverage
            .concurrent_shape_cases
            .get(shape.name())
            .copied()
            .unwrap_or(0);
        assert!(
            reached * 2 >= SAMPLES,
            "partitioned_hot_key_case must reach {} in at least half of {SAMPLES} cases, got \
             {reached}: {coverage}",
            shape.name()
        );
    }
}

/// The mid-burst cases reach every [`ConcurrentShape`],
/// the mid-burst actions included (`hot_key_case` takes no
/// action at all: `the_hot_key_tier_draws_every_concurrent_shape` checks
/// that). Prints the shape tally and the per-action counts. The action
/// shapes depend on which actions a case draws, so their floors are lower
/// than the hot-key shapes'.
#[test]
fn the_mid_burst_tier_draws_every_action_shape() {
    const SAMPLES: usize = 40;
    let mut runner = TestRunner::deterministic();
    let strategy = mid_burst_case();
    let mut after = generative::run::Coverage::new();
    for _ in 0..SAMPLES {
        let case = strategy
            .new_tree(&mut runner)
            .expect("strategy must produce a value")
            .current();
        after.record_program(&case.program);
        after.record_concurrent_plan(&case.program, &case.plan);
    }

    eprintln!(
        "concurrent shapes over {SAMPLES} cases (mid_burst_case): {:?}\nactions: {:?}",
        after.concurrent_shape_cases, after.concurrent_actions
    );
    // Cooling keys are `cooling_key_case`'s shape, checked on their own.
    for shape in ConcurrentShape::ALL
        .into_iter()
        .filter(|&s| s != ConcurrentShape::CoolingKey)
    {
        let reached = after
            .concurrent_shape_cases
            .get(shape.name())
            .copied()
            .unwrap_or(0);
        let floor = if ConcurrentShape::HOT_KEY.contains(&shape) {
            SAMPLES / 2
        } else {
            SAMPLES / 8
        };
        assert!(
            reached >= floor,
            "mid_burst_case must reach {} in at least {floor} of {SAMPLES} cases, got \
             {reached}: {after}",
            shape.name()
        );
    }
}

/// The cooling-key cases keep every hot-key shape and
/// add cooling keys, in nearly every case, and take no mid-burst action.
#[test]
fn the_cooling_key_tier_draws_cooling_keys_and_every_hot_key_shape() {
    const SAMPLES: usize = 24;
    let mut runner = TestRunner::deterministic();
    let strategy = cooling_key_case();
    let mut after = generative::run::Coverage::new();
    for _ in 0..SAMPLES {
        let case = strategy
            .new_tree(&mut runner)
            .expect("strategy must produce a value")
            .current();
        after.record_program(&case.program);
        after.record_concurrent_plan(&case.program, &case.plan);
    }

    eprintln!(
        "concurrent shapes over {SAMPLES} cases (cooling_key_case): {:?}",
        after.concurrent_shape_cases
    );
    assert!(after.concurrent_actions.is_empty(), "{after}");
    let reached = |shape: ConcurrentShape| {
        after
            .concurrent_shape_cases
            .get(shape.name())
            .copied()
            .unwrap_or(0)
    };
    for shape in ConcurrentShape::HOT_KEY {
        assert!(
            reached(shape) * 2 >= SAMPLES,
            "cooling_key_case must reach {} in at least half of {SAMPLES} cases: {after}",
            shape.name()
        );
    }
    assert_eq!(
        reached(ConcurrentShape::CoolingKey),
        SAMPLES,
        "every cooling_key_case has cooling keys: {after}"
    );
}

/// ADR-0017: every `partitioned_program` case reads a partitioned source (its
/// first table, through at least one definition), and 500 samples draw every
/// partitioning strategy and every partition operation, so the
/// partitioned properties can't pass vacuously over plain tables or a tree
/// that never changes.
///
/// Sampled with [`TestRunner::deterministic`], so this pins what a fixed
/// seed draws rather than being a probabilistic floor: some partition
/// operations come up only a few times in 500 random samples.
#[test]
fn partitioned_program_always_reads_a_partitioned_source_and_draws_every_strategy() {
    let mut runner = TestRunner::deterministic();
    let strategy = partitioned_program();
    let mut coverage = Coverage::new();
    for _ in 0..500 {
        let program = strategy
            .new_tree(&mut runner)
            .expect("strategy must produce a value")
            .current();
        let partitioned: Vec<&Table> = program
            .tables
            .iter()
            .filter(|t| t.partitioning.is_some())
            .collect();
        assert_eq!(partitioned.len(), 1, "{program:?}");
        assert!(
            program.defs.iter().any(|d| d.source == partitioned[0].name),
            "no definition reads the partitioned source: {program:?}"
        );
        coverage.record_program(&program);
    }
    for name in ["hash", "list", "list_default", "range"] {
        assert!(
            coverage
                .partition_strategies
                .get(name)
                .copied()
                .unwrap_or(0)
                > 0,
            "no {name} partitioning across 500 deterministic samples:\n{coverage}"
        );
    }
    // Partition maintenance, partition-key updates and writes
    // named on a leaf, each drawn, and the outcomes that turn on the tree.
    for name in [
        "detach",
        "detach_concurrently",
        "attach",
        "drop",
        "truncate_leaf",
        "create_empty",
        "create_written",
        "create_attached",
        "attach_rebound",
        "attach_widened",
        "create_resplit",
        "create_middle",
        "create_middle_attached",
        "middle_default",
        "attach_middle",
        "detach_middle",
        "drop_middle",
        "middle_leaf_write",
        "leaf_insert",
        "leaf_update",
        "leaf_delete",
        "key_update",
        "key_update_refused",
    ] {
        assert!(
            coverage.partition_ops.get(name).copied().unwrap_or(0) > 0,
            "no {name} across 500 deterministic samples:\n{coverage}"
        );
    }
}

/// The aggregate definitions the generator draws really land
/// on the group basis, checked against the catalog: after a real run, the
/// instance has one `agg_<id>` hidden table per `GROUP BY` definition. Without this floor a generator or engine change
/// that silently routed definitions to the ledger would still pass every
/// convergence property.
#[tokio::test(flavor = "multi_thread")]
async fn drawn_aggregate_definitions_land_on_the_group_basis() {
    use generative::backend::ManualBackend;
    use generative::run::run_convergence;
    use trellis::Config;
    use trellis::dev::pool::Pool;

    const PROGRAMS: usize = 4;
    let cluster = testkit::TestCluster::start();
    let mut runner = TestRunner::deterministic();
    let strategy = trivial_program();
    let mut checked = 0;
    let mut group_basis_defs = 0;
    while checked < PROGRAMS {
        let program = strategy
            .new_tree(&mut runner)
            .expect("strategy must produce a value")
            .current();
        let plain_aggregates = program
            .defs
            .iter()
            .filter(|def| matches!(def.key_space, KeySpace::Aggregate { .. }))
            .count();
        if plain_aggregates == 0 {
            continue;
        }
        let db = cluster.create_isolated_database().await;
        let mut backend = ManualBackend::connect(db.dsn())
            .await
            .expect("connect manual backend");
        let pool =
            Pool::new(&Config::from_dsn(db.dsn().to_string()).expect("config")).expect("pool");
        let outcome = run_convergence(&mut backend, &pool, &program)
            .await
            .unwrap_or_else(|err| panic!("{err:?}\n{program:#?}"));
        assert!(outcome.as_pass(), "{outcome}");
        let tables = backend
            .group_basis_table_count()
            .await
            .expect("count group-basis tables");
        assert_eq!(
            tables,
            i64::try_from(plain_aggregates).expect("small"),
            "every plain aggregate definition must be maintained on the group basis: \
             {program:#?}"
        );
        checked += 1;
        group_basis_defs += plain_aggregates;
    }
    assert!(group_basis_defs >= PROGRAMS);
}

/// Samples `count` values of `strategy` with a deterministic runner.
fn sample<T: std::fmt::Debug>(strategy: impl Strategy<Value = T>, count: usize) -> Vec<T> {
    let mut runner = TestRunner::deterministic();
    (0..count)
        .map(|_| {
            strategy
                .new_tree(&mut runner)
                .expect("strategy must produce a value")
                .current()
        })
        .collect()
}

/// #2043: every crossing bucket of a `WHERE` (a change that keeps a row in,
/// takes it out, brings it in, or keeps it out) is drawn, for each key space
/// that draws a `WHERE`: the plain aggregate and the plain 1-1 (the serial
/// and concurrent tiers), the join aggregate (the `JOIN` tier) and the 1-1
/// `JOIN` (its two-table and star tiers). An empty bucket is coverage that
/// dropped out.
#[test]
fn every_where_crossing_bucket_is_drawn_for_each_filtering_key_space() {
    use generative::generate::join::join_case_strategy;
    use generative::generate::join_one_to_one::{one_to_one_case_strategy, star_case_strategy};
    use generative::generate::where_clause::BUCKETS;

    let mut programs: Vec<(&str, Program)> = Vec::new();
    programs.extend(
        sample(trivial_program(), 200)
            .into_iter()
            .map(|p| ("trivial", p)),
    );
    programs.extend(
        sample(hot_key_case(), 16)
            .into_iter()
            .map(|c| ("hot_key", c.program)),
    );
    programs.extend(
        sample(cooling_key_case(), 16)
            .into_iter()
            .map(|c| ("cooling_key", c.program)),
    );
    programs.extend(
        sample(join_case_strategy(), 24)
            .into_iter()
            .map(|c| ("join", c.program)),
    );
    programs.extend(
        sample(one_to_one_case_strategy(), 24)
            .into_iter()
            .map(|c| ("join_one_to_one", c.program)),
    );
    programs.extend(
        sample(star_case_strategy(), 24)
            .into_iter()
            .map(|c| ("join_star", c.case.program)),
    );
    let mut by_tier: std::collections::BTreeMap<&str, Coverage> = Default::default();
    for (tier, program) in &programs {
        by_tier.entry(tier).or_default().record_program(program);
    }
    for (tier, key_space) in [
        ("trivial", "Aggregate"),
        ("trivial", "OneToOne"),
        ("hot_key", "Aggregate"),
        ("cooling_key", "OneToOne"),
        ("join", "Join"),
        ("join_one_to_one", "JoinOneToOne"),
        ("join_star", "JoinOneToOne"),
    ] {
        let coverage = &by_tier[tier];
        assert!(
            coverage.filtered_defs.get(key_space).copied().unwrap_or(0) > 0,
            "{tier}: no {key_space} definition drew a WHERE:\n{coverage}"
        );
        for bucket in BUCKETS {
            assert!(
                coverage
                    .where_crossings
                    .get(&(key_space, bucket))
                    .copied()
                    .unwrap_or(0)
                    > 0,
                "{tier}: no {key_space} change is {bucket}:\n{coverage}"
            );
        }
    }
}

/// #2043: a drawn `WHERE` renders and parses back to itself (the backend
/// installs a definition from its text), and define's checks admit every
/// drawn plain aggregate's and plain 1-1's: the predicates are total (#1991
/// rule 4). The join aggregate's per-side rule is
/// `where_clause`'s own unit test.
#[test]
fn every_drawn_where_round_trips_and_is_admitted() {
    use generative::generate::join_one_to_one::star_case_strategy;
    use trellis::dev::defs::{parse, render_definition_text, validate};

    let mut programs = sample(trivial_program(), 200);
    programs.extend(sample(hot_key_case(), 8).into_iter().map(|c| c.program));
    programs.extend(
        sample(generative::generate::join::join_case_strategy(), 24)
            .into_iter()
            .map(|c| c.program),
    );
    programs.extend(
        sample(star_case_strategy(), 24)
            .into_iter()
            .map(|c| c.case.program),
    );
    let mut filtered = 0;
    for program in &programs {
        for def in program
            .defs
            .iter()
            .filter(|d| d.predicate.filter().is_some())
        {
            filtered += 1;
            let text = render_definition_text(def);
            let back = parse(&text).unwrap_or_else(|e| panic!("{text}: {e:?}"));
            assert_eq!(back.predicate, def.predicate, "{text}");
            if let KeySpace::Aggregate { .. } | KeySpace::OneToOne = def.key_space {
                let table = program
                    .tables
                    .iter()
                    .find(|t| t.name == def.source)
                    .expect("the source");
                let columns = table
                    .columns
                    .iter()
                    .map(|c| (c.name.clone(), c.value_type))
                    .collect();
                validate(def, &columns).unwrap_or_else(|e| panic!("{text}: {e:?}"));
            }
        }
    }
    assert!(
        filtered > 50,
        "only {filtered} drawn definitions have a WHERE"
    );
}

// ---------------------------------------------------------------------
// Transaction shapes and statement forms (#2181).
// ---------------------------------------------------------------------

/// The concurrent tiers' cases, sampled, with their plans tallied.
fn txn_shape_coverage() -> Coverage {
    concurrent_tier_coverage(1)
}

/// [`txn_shape_coverage`] over `scale` times as many cases.
fn concurrent_tier_coverage(scale: usize) -> Coverage {
    use generative::generate::join::join_case_strategy;
    use generative::generate::join_chained::chained_case_strategy;
    use generative::generate::join_one_to_one::{one_to_one_case_strategy, star_case_strategy};
    use generative::generate::min_max::min_max_case;

    let mut coverage = Coverage::new();
    let mut cases: Vec<(Program, generative::model::ConcurrentPlan)> = Vec::new();
    for strategy in [
        hot_key_case().boxed(),
        cooling_key_case().boxed(),
        mid_burst_case().boxed(),
    ] {
        cases.extend(
            sample(strategy, 4 * scale)
                .into_iter()
                .map(|c| (c.program, c.plan)),
        );
    }
    cases.extend(
        sample(min_max_case(false), 4 * scale)
            .into_iter()
            .map(|c| (c.program, c.plan)),
    );
    for strategy in [
        join_case_strategy().boxed(),
        one_to_one_case_strategy().boxed(),
        chained_case_strategy().boxed(),
    ] {
        cases.extend(
            sample(strategy, 12 * scale)
                .into_iter()
                .map(|c| (c.program, c.plan)),
        );
    }
    cases.extend(
        sample(star_case_strategy(), 12 * scale)
            .into_iter()
            .map(|c| (c.case.program, c.case.plan)),
    );
    for (program, plan) in &cases {
        coverage.record_program(program);
        coverage.record_concurrent_plan(program, plan);
    }
    coverage
}

/// #2181: every transaction shape and statement form is drawn, on a table
/// a definition of each key space reads. The `JOIN` tiers draw no write that
/// fails, so the shapes made from one (a failing statement in its own
/// savepoint, an insert of an existing row that `ON CONFLICT DO NOTHING` or
/// `MERGE` skips) are the plain key spaces' only.
#[test]
fn every_transaction_shape_is_drawn_against_every_key_space() {
    const FROM_A_FAILING_WRITE: [&str; 3] = [
        "failing_statement",
        "upsert_nothing_conflict",
        "merge_insert_matched",
    ];
    let coverage = txn_shape_coverage();
    let mut missing = Vec::new();
    for shape in generative::generate::txn_shapes::SHAPES {
        for key_space in ["Aggregate", "OneToOne", "Join", "JoinOneToOne"] {
            if FROM_A_FAILING_WRITE.contains(shape) && key_space.starts_with("Join") {
                continue;
            }
            if coverage
                .txn_shapes
                .get(&(*shape, key_space))
                .copied()
                .unwrap_or(0)
                == 0
            {
                missing.push(format!("{shape}:{key_space}"));
            }
        }
    }
    assert!(missing.is_empty(), "never drawn: {missing:?}\n{coverage}");
}

/// #2181 2d: a held prepared transaction is drawn in a burst that pauses or
/// resumes. This counts draws; that an action really runs while one is in
/// doubt is floored by
/// `prepared_transactions::generated_actions_run_while_a_transaction_is_in_doubt`.
#[test]
fn a_held_prepared_transaction_is_drawn_in_a_pausing_burst() {
    let coverage = concurrent_tier_coverage(4);
    let drawn: usize = coverage
        .txn_shapes
        .iter()
        .filter(|((shape, _), _)| *shape == generative::generate::txn_shapes::HELD_ACROSS_PAUSE)
        .map(|(_, n)| n)
        .sum();
    assert!(drawn > 0, "never drawn\n{coverage}");
}

/// #2181 2c: every application wiring shape (a shadow kept by each kind of
/// trigger, in the same table and another, each foreign-key action, each
/// rewrite) is drawn, on a table a definition of each key space reads. The
/// `AFTER` rewrite isn't drawn on a 1-1 `JOIN`'s tables until #2209 is fixed.
#[test]
fn every_wiring_shape_is_drawn_against_every_key_space() {
    // A wiring is drawn per table, not per op: a larger sample.
    let coverage = concurrent_tier_coverage(4);
    let mut missing = Vec::new();
    for shape in generative::generate::wiring::SHAPES {
        for key_space in ["Aggregate", "OneToOne", "Join", "JoinOneToOne"] {
            // Not drawn under a 1-1 `JOIN` until #2209 is fixed.
            if *shape == "rewrite_after" && key_space == "JoinOneToOne" {
                continue;
            }
            if coverage
                .txn_shapes
                .get(&(*shape, key_space))
                .copied()
                .unwrap_or(0)
                == 0
            {
                missing.push(format!("{shape}:{key_space}"));
            }
        }
    }
    assert!(missing.is_empty(), "never drawn: {missing:?}\n{coverage}");
}

/// #2185 (6a): the held-key tier's isolation family draws every kind of
/// pair (the `interval` one only where Postgres has infinite intervals),
/// each sibling shape, writes after the pair in some cases, and a raising
/// 1-1 field beside it in every one, so the failing alone and failing in
/// combination draws meet in one program. The pair is always a two-row
/// `INSERT` with ops of the held-key program around it.
#[test]
fn the_isolation_family_draws_every_failure_kind_beside_rows_that_fail_alone() {
    use generative::generate::exact_sums::interval_infinities;
    use generative::generate::isolation::{FailKind, SIBLING, TABLE, isolation_program};
    let cases = sample(isolation_program(), 200);
    let mut kinds = HashSet::new();
    let (mut aggregate_sibling, mut copy_sibling, mut after, mut among) = (0, 0, 0, 0);
    for case in &cases {
        kinds.insert(format!("{:?}", case.draw.kind));
        let ops = &case.program.ops;
        assert!(
            matches!(&ops[case.draw.pair_op], Op::BulkInsert { table, rows, .. }
                if table == TABLE && rows.len() == 2),
            "{:?}",
            ops[case.draw.pair_op]
        );
        let sibling = case
            .program
            .defs
            .iter()
            .find(|d| d.target == SIBLING)
            .expect("a sibling");
        if matches!(sibling.key_space, KeySpace::Aggregate { .. }) {
            aggregate_sibling += 1;
        } else {
            copy_sibling += 1;
        }
        let iso_writes = |range: &[Op]| range.iter().filter(|op| op.table() == TABLE).count();
        after += usize::from(iso_writes(&ops[case.draw.pair_op + 1..]) > 0);
        among += usize::from(ops.iter().any(|op| op.table() != TABLE));
        // The held-key program's first definition raises (`/ (c2 - K)`).
        assert_eq!(case.program.defs[0].key_space, KeySpace::OneToOne);
    }
    let mut expected: Vec<FailKind> = vec![
        FailKind::FloatSum,
        FailKind::UniqueTarget,
        FailKind::TriggerTarget,
    ];
    if interval_infinities() {
        expected.push(FailKind::IntervalInfinities);
    }
    for kind in expected {
        assert!(
            kinds.contains(&format!("{kind:?}")),
            "{kind:?} never drawn: {kinds:?}"
        );
    }
    let floor = cases.len() / 5;
    assert!(
        aggregate_sibling >= floor,
        "aggregate siblings: {aggregate_sibling}"
    );
    assert!(copy_sibling >= floor, "1-1 siblings: {copy_sibling}");
    assert!(after >= floor, "cases writing iso after the pair: {after}");
    assert_eq!(
        among,
        cases.len(),
        "every case has the held-key program's own ops"
    );
}

// ---------------------------------------------------------------------
// #2183: definition changes mid-stream under load.
// ---------------------------------------------------------------------

/// #2183: the mid-burst and steady-load tiers draw every definition change
/// (a field `ADD`, a widening `ADD`, an `ALTER` and a `DROP`, a drop and
/// redefine in each of its four shapes, and a second definition with its
/// drop), over both key spaces they draw: a plain 1-1's field changes, and
/// a redefinition of a plain 1-1 and of an aggregate. Every definition a
/// change leaves passes define's checks, so the engine refuses none of them.
#[test]
fn the_mid_burst_tiers_draw_every_definition_change() {
    use generative::generate::steady_load_case;
    use generative::model::BurstAction;
    use trellis::dev::defs::validate;

    const SAMPLES: usize = 64;
    let mut cases = sample(mid_burst_case(), SAMPLES);
    cases.extend(sample(steady_load_case(), SAMPLES));
    let mut coverage = Coverage::new();
    let mut redefined: HashSet<&'static str> = HashSet::new();
    for case in &cases {
        coverage.record_concurrent_plan(&case.program, &case.plan);
        for timed in case.plan.bursts.iter().flat_map(|b| &b.actions) {
            let def = match &timed.action {
                BurstAction::EditField { def, .. } | BurstAction::Define { def, .. } => def,
                _ => continue,
            };
            if let BurstAction::Define { .. } = &timed.action {
                redefined.insert(match def.key_space {
                    KeySpace::OneToOne => "OneToOne",
                    KeySpace::Aggregate { .. } => "Aggregate",
                    _ => "Other",
                });
            }
            let table = case
                .program
                .tables
                .iter()
                .find(|t| t.name == def.source)
                .expect("a changed definition reads a program table");
            let columns = table
                .columns
                .iter()
                .map(|c| (c.name.clone(), c.value_type))
                .collect();
            validate(def, &columns).unwrap_or_else(|e| panic!("{def:?}: {e:?}"));
        }
    }
    eprintln!(
        "actions over {} cases: {:?}",
        cases.len(),
        coverage.concurrent_actions
    );
    for name in [
        "add_field",
        "add_field_widen",
        "alter_field",
        "drop_field",
        "drop",
        "define_second",
        "redefine_same",
        "redefine_changed",
        "redefine_renamed",
        "redefine_renamed_changed",
    ] {
        let reached = coverage.concurrent_actions.get(name).copied().unwrap_or(0);
        assert!(
            reached >= 4,
            "the mid-burst tiers must draw {name} at least 4 times in {} cases, got \
             {reached}: {coverage}",
            cases.len()
        );
    }
    assert_eq!(
        redefined,
        HashSet::from(["OneToOne", "Aggregate"]),
        "a definition of each key space is redefined"
    );
}

/// #2183: the `JOIN`, 1-1 `JOIN` and star tiers drop and redefine a
/// definition, under its name and a new one, and define and drop a second
/// one beside it.
#[test]
fn the_join_tiers_draw_every_redefinition() {
    use generative::generate::join::join_case_strategy;
    use generative::generate::join_one_to_one::{one_to_one_case_strategy, star_case_strategy};

    const SAMPLES: usize = 96;
    let plans: Vec<(&str, Program, generative::model::ConcurrentPlan)> =
        sample(join_case_strategy(), SAMPLES)
            .into_iter()
            .map(|c| ("join", c.program, c.plan))
            .chain(
                sample(one_to_one_case_strategy(), SAMPLES)
                    .into_iter()
                    .map(|c| ("join_one_to_one", c.program, c.plan)),
            )
            .chain(
                sample(star_case_strategy(), SAMPLES)
                    .into_iter()
                    .map(|c| ("join_star", c.case.program, c.case.plan)),
            )
            .collect();
    let mut by_tier: std::collections::BTreeMap<&str, Coverage> = Default::default();
    for (tier, program, plan) in &plans {
        by_tier
            .entry(tier)
            .or_default()
            .record_concurrent_plan(program, plan);
    }
    for (tier, coverage) in &by_tier {
        eprintln!("{tier}: {:?}", coverage.concurrent_actions);
        for name in ["drop", "redefine_same", "redefine_renamed", "define_second"] {
            let reached = coverage.concurrent_actions.get(name).copied().unwrap_or(0);
            assert!(
                reached >= 3,
                "{tier} must draw {name} at least 3 times in {SAMPLES} cases, got {reached}"
            );
        }
    }
}

// ---------------------------------------------------------------------
// #2187: epoch chains.
// ---------------------------------------------------------------------

/// #2187: the epoch tier draws every step at an epoch's start (a drop, each
/// definition shape, a restore in a later epoch than its drop, a definition
/// over a source nothing read since an earlier epoch, a restart, an epoch
/// that leaves nothing defined), and chains of ten or more epochs. Every
/// definition a step defines passes define's checks, under a name nothing
/// defined holds, and both key spaces are defined again.
#[test]
fn the_epoch_tier_draws_every_step() {
    use generative::generate::epoch::{
        DEFAULT_MAX_EPOCHS, EpochStep, apply_step, chain, chain_shapes, epoch_case_with,
    };
    use generative::model::BurstAction;
    use trellis::dev::defs::validate;

    const SAMPLES: usize = 64;
    let mut totals: std::collections::BTreeMap<&'static str, usize> = Default::default();
    let mut long = 0;
    let mut redefined: HashSet<&'static str> = HashSet::new();
    // The default length, not `GENERATIVE_MAX_EPOCHS`, so the floors hold
    // whatever a deep run exports.
    for case in sample(epoch_case_with(DEFAULT_MAX_EPOCHS), SAMPLES) {
        let chain = chain(&case);
        for (name, n) in chain_shapes(&chain) {
            *totals.entry(name).or_insert(0) += n;
        }
        if chain.epochs.len() > 10 {
            long += 1;
        }
        let mut live = chain.program.defs.clone();
        for step in chain.epochs.iter().flat_map(|e| &e.steps) {
            if let EpochStep::Act(BurstAction::Define { def, .. }) = step {
                assert!(
                    !live.iter().any(|d| d.target == def.target),
                    "{} is defined twice",
                    def.target
                );
                redefined.insert(match def.key_space {
                    KeySpace::OneToOne => "OneToOne",
                    KeySpace::Aggregate { .. } => "Aggregate",
                    _ => "Other",
                });
                let table = chain
                    .program
                    .tables
                    .iter()
                    .find(|t| t.name == def.source)
                    .expect("a definition reads a program table");
                let columns = table
                    .columns
                    .iter()
                    .map(|c| (c.name.clone(), c.value_type))
                    .collect();
                validate(def, &columns).unwrap_or_else(|e| panic!("{def:?}: {e:?}"));
            }
            apply_step(&mut live, step);
        }
    }
    eprintln!("epoch shapes over {SAMPLES} cases: {totals:?}; {long} chains past ten epochs");
    for name in [
        "drop",
        "restart",
        "define_same",
        "define_changed",
        "define_renamed",
        "define_renamed_changed",
        "define_second",
        "restore",
        "define_unread_table",
        "none_defined",
    ] {
        let reached = totals.get(name).copied().unwrap_or(0);
        assert!(
            reached >= 4,
            "the epoch tier must draw {name} at least 4 times in {SAMPLES} cases, got {reached}"
        );
    }
    assert!(
        long >= 8,
        "only {long} of {SAMPLES} chains run past ten epochs"
    );
    assert_eq!(
        redefined,
        HashSet::from(["OneToOne", "Aggregate"]),
        "a definition of each key space is defined again"
    );
}

/// #2171: the convergence properties' draw reads a source through a
/// `KEY (...)` in about a quarter of its programs, and across them draws
/// every key shape, key space, key value class and key move the dimension
/// exists for (`generative::generate::source_key`).
#[test]
fn the_convergence_draw_covers_every_source_key_variant() {
    use generative::generate::source_key::{drawn, trivial_or_keyed_program};
    let mut runner = TestRunner::deterministic();
    let strategy = trivial_or_keyed_program();
    let mut seen = std::collections::BTreeSet::new();
    let mut keyed = 0;
    for _ in 0..1000 {
        let program = strategy
            .new_tree(&mut runner)
            .expect("strategy must produce a value")
            .current();
        let names = drawn(&program);
        keyed += usize::from(!names.is_empty());
        seen.extend(names);
    }
    assert!((150..=350).contains(&keyed), "{keyed} of 1000 keyed");
    for name in [
        "single",
        "composite",
        "not_null",
        "nullable",
        "primary_key",
        "no_primary_key",
        "one_to_one",
        "aggregate",
        "value_null",
        "value_empty",
        "value_chr1",
        "value_doubledchr1",
        "value_separator",
        "value_plain",
        "twins",
        "move",
        "move_to_null",
        "move_from_null",
        "collision",
    ] {
        assert!(seen.contains(name), "never drew {name}: {seen:?}");
    }
}

/// #2171: the `source_key` sweep tier's cases always read a source through
/// a nullable `KEY (...)`, so its plant (`null_key_as_empty`) can fire in
/// every case, and keep that table's writes in one lane.
#[test]
fn the_source_key_tier_always_draws_a_nullable_key_in_one_lane() {
    use generative::generate::source_key::keyed_case;
    let mut runner = TestRunner::deterministic();
    let strategy = keyed_case();
    for _ in 0..200 {
        let case = strategy
            .new_tree(&mut runner)
            .expect("strategy must produce a value")
            .current();
        let table = case
            .program
            .tables
            .iter()
            .find(|t| t.source_key.is_some())
            .expect("a keyed table");
        assert!(!table.source_key.as_ref().unwrap().nullable.is_empty());
        for burst in &case.plan.bursts {
            let lanes = burst
                .lanes
                .iter()
                .filter(|lane| {
                    lane.iter()
                        .any(|&i| case.program.ops[i].table() == table.name)
                })
                .count();
            assert!(lanes <= 1, "{:?}", case.plan);
        }
    }
}

/// #2171: the 1-1 JOIN tier reads its joined table through a `KEY (...)`
/// in about a quarter of its cases, and across them draws every key shape,
/// key value class, key move and collision, `ja` rows on the `NULL` and the
/// `''` keys, and live `NULL` and `''` `jb` rows side by side
/// (`generative::generate::join_one_to_one::key_joined`).
#[test]
fn the_one_to_one_join_tier_covers_every_joined_key_variant() {
    use generative::generate::join_one_to_one::{joined_key_drawn, one_to_one_case_strategy};
    let mut runner = TestRunner::deterministic();
    let strategy = one_to_one_case_strategy();
    let mut seen = std::collections::BTreeSet::new();
    let mut keyed = 0;
    for _ in 0..200 {
        let case = strategy
            .new_tree(&mut runner)
            .expect("strategy must produce a value")
            .current();
        let names = joined_key_drawn(&case.program);
        keyed += usize::from(!names.is_empty());
        seen.extend(names);
    }
    assert!((25..=75).contains(&keyed), "{keyed} of 200 keyed");
    for name in [
        "joined",
        "single",
        "composite",
        "not_null",
        "nullable",
        "primary_key",
        "no_primary_key",
        "value_null",
        "value_empty",
        "value_chr1",
        "value_doubledchr1",
        "value_separator",
        "value_plain",
        "move",
        "move_to_null",
        "move_from_null",
        "collision",
        "a_null",
        "a_empty",
        "twins_live",
    ] {
        assert!(seen.contains(name), "never drew {name}: {seen:?}");
    }
    assert!(!seen.contains("one_to_one") && !seen.contains("aggregate"));
}

/// #2171: the `join_one_to_one_key` sweep tier's cases always read `jb`
/// through a nullable `KEY (...)`, so `null_key_as_empty` can fire in every
/// case, and most have live `NULL` and `''` rows side by side.
#[test]
fn the_joined_key_tier_always_draws_a_nullable_joined_key() {
    use generative::generate::join_one_to_one::{
        JOINED_TABLE, joined_key_case_strategy, joined_key_drawn,
    };
    let mut runner = TestRunner::deterministic();
    let strategy = joined_key_case_strategy();
    let mut twins_live = 0;
    for _ in 0..100 {
        let case = strategy
            .new_tree(&mut runner)
            .expect("strategy must produce a value")
            .current();
        let jb = case
            .program
            .tables
            .iter()
            .find(|t| t.name == JOINED_TABLE)
            .expect("jb");
        assert!(
            !jb.source_key
                .as_ref()
                .expect("a keyed jb")
                .nullable
                .is_empty()
        );
        twins_live += usize::from(joined_key_drawn(&case.program).contains("twins_live"));
    }
    assert!(twins_live >= 50, "{twins_live} of 100");
}

/// #2184: the source-DDL tier's verdicts, counted per drawn action, and the
/// floors on the ones that a green run could silently stop reaching. Every
/// definition at the check after an event is judged `exact`,
/// `resumed_exact`, `listed_gap` or `resume_refused`
/// (`generative::run::judge::Verdict`); an action whose verdicts are all
/// `exact` is coverage that proves nothing about the pause and rebuild
/// paths.
///
/// - `listed_gap`: the register's `alter-type-rewrite` shapes, which
///   `self_check` finds and `request_backfill` repairs: a same-type rewrite
///   beside a `SET DEFAULT` inside one reconcile interval, and a widening
///   that changes values; and its `column-name-swap` shapes, a read
///   column's name taken and given back inside one interval, a read
///   column made case-insensitive (`nondeterministic-collation`: a 1-1
///   comparing the `text` column, `with_text_comparison`), and a
///   partitioned source renamed or moved and back inside one interval
///   (`source-rename-roundtrip`). Only a draw the register lists on the
///   server counts toward it (`SourceDdlEvent::listed_gaps`).
/// - `resumed_exact`: disabling the capture triggers pauses the readers by
///   the capture audit; a narrowing that changes the type a reader evaluates
///   the column as, and a widening that outgrows a copy, pause them by the
///   pass's type checks. Each `RESUME` makes them exact.
/// - `resume_refused`: a read column renamed away or dropped pauses its
///   readers, and their `RESUME` refuses while it is missing; so does the
///   table renamed away for good.
/// - `resumed_exact` also: the table renamed, or moved to another schema,
///   across a pass, or dropped and created again, pauses its readers by the
///   capture audit; renamed or moved and back inside one interval, the
///   drain's purge while it is away pauses them.
///
/// - `resumed_exact` also: a key's index dropped (a `KEY (…)`'s or a
///   primary key's) pauses its readers at a pass, or halts them at a
///   drained change.
///
/// Draws are deterministic. Only a draw with an event a floor still waits
/// for is run, until every floor holds, so this costs a few dozen cases
/// rather than a sweep.
#[tokio::test(flavor = "multi_thread")]
async fn source_ddl_actions_reach_their_verdict_floors() {
    use generative::backend::{CaseDatabase, ManualBackend};
    use generative::gaps::Gap;
    use generative::generate::source_ddl::{source_ddl_plan_for, source_ddl_program};
    use generative::model::Server;
    use generative::run::run_convergence_with_source_ddl;
    use std::collections::BTreeMap;
    use trellis::Config;
    use trellis::dev::pool::Pool;

    const DRAWS: usize = 30000;
    const MAX_RUNS: usize = 100;
    /// The actions a floor counts, and the verdict one of them must reach.
    const FLOORS: &[(&[&str], &str)] = &[
        (&["rewrite_beside_default"], "listed_gap"),
        (&["disable_capture_triggers"], "resumed_exact"),
        (&["retype_widen_using"], "listed_gap"),
        (&["retype_narrow", "retype_narrow_using"], "resumed_exact"),
        (&["retype_outgrow", "retype_outgrow_using"], "resumed_exact"),
        (&["swap_column_names", "shadow_column"], "listed_gap"),
        (&["rename_column", "drop_column"], "resume_refused"),
        (
            &["rename_table", "move_schema", "recreate_table"],
            "resumed_exact",
        ),
        (&["rename_table_away"], "resume_refused"),
        (&["drop_key_index"], "resumed_exact"),
        (&["collate_nondeterministic"], "listed_gap"),
        (&["rename_table", "move_schema"], "listed_gap"),
    ];
    // A collation or a table name taken only costs a write the window makes
    // to the table: an event with none is exact.
    let writes_in_window = |program: &generative::model::Program,
                            e: &generative::model::SourceDdlEvent| {
        use generative::model::Op;
        program.ops[e.op + 1..=e.last_op()].iter().any(|o| {
            o.table() == e.table
                && *o.expect() == generative::model::OpOutcome::Succeeds
                && matches!(
                    o.write(),
                    Op::Insert { .. } | Op::Update { .. } | Op::BulkInsert { .. }
                )
        })
    };
    let cluster = testkit::TestCluster::start();
    let server = {
        let db = CaseDatabase::provision(&cluster).await;
        let (client, connection) = tokio_postgres::connect(db.dsn(), tokio_postgres::NoTls)
            .await
            .expect("connect the probe");
        tokio::spawn(connection);
        Server::probe(&client).await.expect("probe the server")
    };
    let mut runner = TestRunner::deterministic();
    let strategy = source_ddl_program().prop_flat_map(|program| {
        let plan = source_ddl_plan_for(&program);
        (proptest::strategy::Just(program), plan)
    });
    // Action kind, then verdict kind, to the number of definitions.
    let mut tally: BTreeMap<(&'static str, &'static str), usize> = BTreeMap::new();
    let holds = |tally: &BTreeMap<(&'static str, &'static str), usize>,
                 (actions, verdict): &(&[&str], &str)| {
        tally
            .iter()
            .any(|((a, v), n)| actions.contains(a) && v == verdict && *n > 0)
    };
    let mut runs = 0;
    for _ in 0..DRAWS {
        let waiting: Vec<_> = FLOORS.iter().filter(|f| !holds(&tally, f)).collect();
        if runs == MAX_RUNS || waiting.is_empty() {
            break;
        }
        let (program, plan) = strategy
            .new_tree(&mut runner)
            .expect("strategy must produce a value")
            .current();
        // A listed gap only from an event the register lists on this
        // server.
        let wanted = plan.events.iter().any(|e| {
            waiting.iter().any(|(actions, verdict)| {
                actions.contains(&e.action.kind())
                    && (*verdict != "listed_gap"
                        || (!e.listed_gaps(&program, server).is_empty()
                            && writes_in_window(&program, e)
                            && (e.action.kind() != "collate_nondeterministic"
                                || program.defs.iter().any(|d| {
                                    e.reaches(d, Gap::NondeterministicCollation)
                                        && d.fields.iter().any(|f| f.name == "is_open")
                                }))))
            })
        });
        if !wanted {
            continue;
        }
        let db = CaseDatabase::provision(&cluster).await;
        let mut backend = ManualBackend::connect_as(db.roles())
            .await
            .expect("connect manual backend");
        let pool =
            Pool::new(&Config::from_dsn(db.dsn().to_string()).expect("config")).expect("pool");
        let run = run_convergence_with_source_ddl(&mut backend, &pool, &program, &plan)
            .await
            .unwrap_or_else(|err| panic!("{err:?}\n{program:#?}\n{plan:?}"));
        runs += 1;
        for (event, judged) in &run.checks {
            let Some(event) = event else { continue };
            for j in judged {
                *tally
                    .entry((event.action.kind(), j.verdict.kind()))
                    .or_default() += 1;
            }
        }
    }
    let report = format!("{runs} runs; verdicts per action:\n{tally:#?}");
    eprintln!("{report}");
    for floor in FLOORS {
        assert!(
            holds(&tally, floor),
            "coverage floor failed: no {:?} reached {}:\n{report}",
            floor.0,
            floor.1
        );
    }
}

/// #2275: [`source_ddl_actions_reach_their_verdict_floors`] over the `JOIN`
/// key spaces. A program is a `JOIN`, a 1-1 `JOIN`, a star or a chained
/// `JOIN` (a reader of another definition's target); an event on a table
/// it reads is judged per definition, and the floors are per key space, so a
/// space that stops reaching a pause or a repair path fails here even while
/// another keeps the tally green.
///
/// - `resumed_exact`: the capture triggers disabled, the table renamed or
///   moved and back, or dropped and created again, pause every kind of
///   reader; each `RESUME` makes them exact.
/// - `resume_refused`: a read column renamed away or dropped pauses its
///   readers, and their `RESUME` refuses while it is missing.
/// - `listed_gap`: a same-type rewrite beside a `SET DEFAULT` inside one
///   interval (the aggregate `JOIN`'s `alter-type-rewrite`), and a read
///   column's name taken and given back inside one interval
///   (`column-name-swap`; a chained reader is excused through its
///   upstream's target). A plain joined table has no `source-rename-roundtrip`
///   shape: its rename and back is a purge pause, `resumed_exact`.
///
/// Draws are deterministic, and only a draw with an event a floor still
/// waits for is run.
#[tokio::test(flavor = "multi_thread")]
async fn join_source_ddl_actions_reach_their_verdict_floors() {
    use generative::backend::{CaseDatabase, ManualBackend};
    use generative::generate::join::join_case_strategy;
    use generative::generate::join_chained::chained_case_strategy;
    use generative::generate::join_one_to_one::{one_to_one_case_strategy, star_case_strategy};
    use generative::generate::source_ddl::source_ddl_plan_for;
    use generative::model::{Program, Server, reads};
    use generative::run::run_convergence_with_source_ddl;
    use proptest::prelude::*;
    use std::collections::BTreeMap;
    use trellis::Config as TrellisConfig;
    use trellis::dev::pool::Pool;

    const DRAWS: usize = 30000;
    const MAX_RUNS: usize = 250;
    const MAX_JOIN_OPS: usize = 16;
    /// A key space, the actions a floor counts, and the verdict one of them
    /// must reach in a definition of that space.
    const FLOORS: &[(&str, &[&str], &str)] = &[
        ("join", &["disable_capture_triggers"], "resumed_exact"),
        ("join", &["rename_column", "drop_column"], "resume_refused"),
        (
            "join",
            &["rename_table", "move_schema", "recreate_table"],
            "resumed_exact",
        ),
        ("join", &["rewrite_beside_default"], "listed_gap"),
        (
            "join",
            &["swap_column_names", "shadow_column"],
            "listed_gap",
        ),
        (
            "one_to_one_join",
            &["disable_capture_triggers"],
            "resumed_exact",
        ),
        (
            "one_to_one_join",
            &["rename_column", "drop_column"],
            "resume_refused",
        ),
        (
            "one_to_one_join",
            &["rename_table", "move_schema", "recreate_table"],
            "resumed_exact",
        ),
        ("star", &["disable_capture_triggers"], "resumed_exact"),
        ("star", &["rename_column", "drop_column"], "resume_refused"),
        (
            "star",
            &["rename_table", "move_schema", "recreate_table"],
            "resumed_exact",
        ),
        ("chained", &["disable_capture_triggers"], "resumed_exact"),
        (
            "chained",
            &["rename_column", "drop_column"],
            "resume_refused",
        ),
        (
            "chained",
            &["rename_table", "move_schema", "recreate_table"],
            "resumed_exact",
        ),
    ];
    let space_of =
        |program: &Program, def: &trellis::dev::defs::ast::TransformDef| match &def.key_space {
            KeySpace::Join(_) if program.defs.iter().any(|d| d.target == def.source) => "chained",
            KeySpace::Join(_) => "join",
            KeySpace::JoinOneToOne(_) if program.defs.iter().any(|d| d.target == def.source) => {
                "chained"
            }
            KeySpace::JoinOneToOne(spec) if spec.joins.len() > 1 => "star",
            KeySpace::JoinOneToOne(_) => "one_to_one_join",
            _ => "other",
        };
    let writes_in_window = |program: &Program, e: &generative::model::SourceDdlEvent| {
        program.ops[e.op + 1..=e.last_op()].iter().any(|o| {
            o.table() == e.table
                && *o.expect() == generative::model::OpOutcome::Succeeds
                && matches!(
                    o.write(),
                    Op::Insert { .. } | Op::Update { .. } | Op::BulkInsert { .. }
                )
        })
    };
    let cluster = testkit::TestCluster::start();
    let server = {
        let db = CaseDatabase::provision(&cluster).await;
        let (client, connection) = tokio_postgres::connect(db.dsn(), tokio_postgres::NoTls)
            .await
            .expect("connect the probe");
        tokio::spawn(connection);
        Server::probe(&client).await.expect("probe the server")
    };
    let mut runner = TestRunner::deterministic();
    let strategy = prop_oneof![
        join_case_strategy().prop_map(|case| case.program),
        one_to_one_case_strategy().prop_map(|case| case.program),
        star_case_strategy().prop_map(|star| star.case.program),
        chained_case_strategy().prop_map(|case| case.program),
    ]
    .prop_map(|mut program| {
        program.ops.truncate(MAX_JOIN_OPS);
        program.def_install_after_op = vec![0; program.defs.len()];
        program.restart_after_ops.clear();
        program.scale_out_after_ops.clear();
        program
    })
    .prop_flat_map(|program| {
        let plan = source_ddl_plan_for(&program);
        (Just(program), plan)
    });
    // Key space, action kind, then verdict kind, to the number of definitions.
    let mut tally: BTreeMap<(&'static str, &'static str, &'static str), usize> = BTreeMap::new();
    let holds = |tally: &BTreeMap<(&'static str, &'static str, &'static str), usize>,
                 (space, actions, verdict): &(&str, &[&str], &str)| {
        tally
            .iter()
            .any(|((s, a, v), n)| s == space && actions.contains(a) && v == verdict && *n > 0)
    };
    let mut runs = 0;
    for _ in 0..DRAWS {
        let waiting: Vec<_> = FLOORS.iter().filter(|f| !holds(&tally, f)).collect();
        if runs == MAX_RUNS || waiting.is_empty() {
            break;
        }
        let (program, plan) = strategy
            .new_tree(&mut runner)
            .expect("strategy must produce a value")
            .current();
        let wanted = plan.events.iter().any(|e| {
            waiting.iter().any(|(space, actions, verdict)| {
                actions.contains(&e.action.kind())
                    && program
                        .defs
                        .iter()
                        .any(|d| reads(d, &e.table) && space_of(&program, d) == *space)
                    && (*verdict != "listed_gap"
                        || (!e.listed_gaps(&program, server).is_empty()
                            && writes_in_window(&program, e)))
            })
        });
        if !wanted {
            continue;
        }
        let db = CaseDatabase::provision(&cluster).await;
        let mut backend =
            ManualBackend::connect_as_with_options(db.roles(), plan.lanes.max(1), None)
                .await
                .expect("connect manual backend");
        let pool = Pool::new(&TrellisConfig::from_dsn(db.dsn().to_string()).expect("config"))
            .expect("pool");
        let run = run_convergence_with_source_ddl(&mut backend, &pool, &program, &plan)
            .await
            .unwrap_or_else(|err| panic!("{err:?}\n{program:#?}\n{plan:?}"));
        runs += 1;
        for (event, judged) in &run.checks {
            let Some(event) = event else { continue };
            for j in judged {
                let def = program
                    .defs
                    .iter()
                    .find(|d| d.target == j.target)
                    .expect("a judged definition");
                *tally
                    .entry((
                        space_of(&program, def),
                        event.action.kind(),
                        j.verdict.kind(),
                    ))
                    .or_default() += 1;
            }
        }
    }
    let report = format!("{runs} runs; verdicts per key space and action:\n{tally:#?}");
    eprintln!("{report}");
    for floor in FLOORS {
        assert!(
            holds(&tally, floor),
            "coverage floor failed: no {:?} reached {} in a {} definition:\n{report}",
            floor.1,
            floor.2,
            floor.0
        );
    }
}
