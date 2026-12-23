//! Plain-data description of a generated program (design doc §1,
//! `docs/generative-test-suite.md`).
//!
//! A [`Program`] is exactly what the (future) shrinker minimizes and what
//! prints on a failing case: no engine internals beyond the AST types it
//! deliberately reuses ([`TransformDef`], [`ValueType`]) so a definition
//! this crate generates is byte-for-byte the same shape the parser produces
//! from concrete syntax.

use trellis::dev::defs::IntWidth;
use trellis::dev::defs::ast::{TransformDef, ValueType};

/// One column on a [`Table`].
#[derive(Debug, Clone, PartialEq)]
pub struct Column {
    pub name: String,
    pub value_type: ValueType,
}

/// A source table's shape. `pk_col` always names one of `columns` — see
/// [`Table::new`].
#[derive(Debug, Clone, PartialEq)]
pub struct Table {
    pub name: String,
    pub pk_col: String,
    pub columns: Vec<Column>,
    /// Names of columns that carry a single-column `UNIQUE` constraint.
    /// Every entry must also appear in `columns`; the primary
    /// key is *not* listed here (it's already unique by virtue of being the
    /// primary key — see `pk_col`). The generator's tables leave it empty;
    /// a hand-built pin sets it to give a source a unique column.
    pub unique_cols: Vec<String>,
    /// Column sets that carry a composite `UNIQUE` constraint (a set of one
    /// column is [`Table::unique_cols`]'s). Every column must appear in
    /// `columns`. A row with a `NULL` in the set conflicts with nothing, as
    /// Postgres has it. The generator's tables leave it empty; the 1-1 JOIN
    /// tier's joined table sets it, so a composite `ON` is unique.
    pub unique_sets: Vec<Vec<String>>,
    /// How the table is partitioned (ADR-0017), or `None` for a plain table.
    /// A partitioned table's primary key is `(pk_col, column)`, the
    /// partition column is `NOT NULL`, and it has no `UNIQUE` constraint
    /// (`unique_cols` is empty): Postgres requires every unique index on a
    /// partitioned table to hold the partition key.
    pub partitioning: Option<Partitioning>,
    /// The unique index a `KEY (...)` reads the table by (ADR-0026), or
    /// `None` for a table every definition reads by its primary key.
    pub source_key: Option<SourceKey>,
}

/// A source [`Table`]'s `KEY (...)` (ADR-0026): the unique index every
/// definition over the table names in its `KEY (...)`, its columns' `NULL`
/// rule, and whether the table keeps a primary key beside it.
///
/// `pk_col` still names every row (ops address rows by it): without a
/// primary key it is `NOT NULL UNIQUE`, an index no definition reads.
#[derive(Debug, Clone, PartialEq)]
pub struct SourceKey {
    /// The key's columns in index order, each a `Text` column of the table.
    pub columns: Vec<String>,
    /// The key columns that can hold `NULL`; the rest are `NOT NULL`. When
    /// any can, the index is `NULLS NOT DISTINCT`.
    pub nullable: Vec<String>,
    /// Whether `pk_col` is the table's primary key.
    pub primary_key: bool,
}

impl SourceKey {
    /// Whether `column` is a key column that can hold `NULL`.
    pub fn is_nullable(&self, column: &str) -> bool {
        self.nullable.iter().any(|c| c == column)
    }
}

/// A partitioned [`Table`]'s single level: the column it is partitioned by,
/// and how.
#[derive(Debug, Clone, PartialEq)]
pub struct Partitioning {
    pub column: String,
    pub strategy: PartitionStrategy,
}

/// How a partitioned [`Table`] routes its rows to its leaves.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PartitionStrategy {
    /// `HASH`, with this many leaves (`1..`).
    Hash { modulus: u8 },
    /// `LIST`: one leaf per value in `0..=values - 1`, plus a `DEFAULT` leaf
    /// when `default`. Without one, the strategy must hold every value the
    /// program writes.
    List { values: u8, default: bool },
    /// `RANGE`: leaves `(MINVALUE, 1)`, `[1, 2)`, ..., `[bounds - 1,
    /// MAXVALUE)`, so every value routes.
    Range { bounds: u8 },
}

/// The [`ValueType`] every generated table's primary-key column carries.
///
/// The generator seeds primary keys as consecutive integers
/// (`1..=seed_count`, see `crate::generate::build_program_multi_with_shapes`),
/// and [`ValueType`] can *say* that: `bigint`.
///
/// Recording the real type on the PK's own [`Column`] means no DDL or cast
/// site special-cases it. A `numeric` primary key is not an option: the
/// engine rejects it outright (`defs::ddl::DdlError::UnsupportedPrimaryKeyType`:
/// `::text` key matching is not sound for `numeric`, since
/// `1.0::text != 1.00::text` though the two are numerically equal). It also
/// gives the whole generative suite continuous end-to-end coverage of an
/// exact-integer primary key against the Postgres oracle.
pub const PRIMARY_KEY_VALUE_TYPE: ValueType = ValueType::Integer(IntWidth::Int8);

impl Table {
    /// Builds a table from `pool`, giving it a primary-key column
    /// unconditionally — before any of `column_types` — so no future shrink
    /// step can strand a definition that references it (design doc §1).
    ///
    /// The PK column's [`ValueType`] is [`PRIMARY_KEY_VALUE_TYPE`], and
    /// that is an honest `bigint` rather than a `ValueType::Numeric`
    /// placeholder the DDL and cast sites would have to override — see that
    /// constant.
    pub fn new(pool: &mut NamePool, column_types: &[ValueType]) -> Table {
        let name = pool.next_table_name();
        let pk_col = pool.next_styled_column_name();
        let mut columns = Vec::with_capacity(column_types.len() + 1);
        columns.push(Column {
            name: pk_col.clone(),
            value_type: PRIMARY_KEY_VALUE_TYPE,
        });
        for value_type in column_types {
            let name = pool.next_styled_column_name();
            columns.push(Column {
                name,
                value_type: *value_type,
            });
        }
        Table {
            name,
            pk_col,
            columns,
            unique_cols: Vec::new(),
            unique_sets: Vec::new(),
            partitioning: None,
            source_key: None,
        }
    }

    /// The type of `column` on this table, or `None` if it has no such
    /// column.
    pub fn column_type(&self, column: &str) -> Option<ValueType> {
        self.columns
            .iter()
            .find(|c| c.name == column)
            .map(|c| c.value_type)
    }
}

/// What a generator expects an op's `apply()` to actually do at the backend
/// (design doc §4 "operation errors are checked, not swallowed"). Carried on
/// the [`Op`] itself (not a parallel `Vec`) so it shrinks with the op and
/// prints in a failing proptest counterexample.
#[derive(Debug, Clone, PartialEq)]
pub enum OpOutcome {
    /// The op is accepted and affects at least one row.
    Succeeds,
    /// The op is rejected outright — `apply()` returns `Err`. The
    /// classifier that produces this (see `run::run_convergence`) does not
    /// inspect *why* — any `Err` counts, not specifically the constraint
    /// violation a generator like `DuplicateInsert` is built to trigger. An
    /// op expecting `Fails` that instead errors for an unrelated reason
    /// (e.g. a transient connection failure) would still "match"; an op
    /// expecting `Succeeds`/`AffectsNoRows` that errors for any reason is
    /// still caught. A `FailsWith(kind)` variant would close that gap; not
    /// worth it until a generator actually needs to distinguish error kinds.
    Fails,
    /// The op is accepted but affects zero rows (e.g. an update/delete
    /// targeting a primary key that was never seeded).
    AffectsNoRows,
    /// Any of the listed outcomes is acceptable. Unused today — kept so the
    /// classifier stays exhaustive-ready for future nondeterministic
    /// (fault-injection) cases, where more than one real outcome is valid.
    AnyOf(Vec<OpOutcome>),
}

impl OpOutcome {
    /// Whether `actual` — a real, observed outcome, never itself `AnyOf` —
    /// satisfies `self`. For every variant but `AnyOf` this is plain
    /// equality; `AnyOf` is satisfied if any of its members is.
    pub fn matches(&self, actual: &OpOutcome) -> bool {
        match self {
            OpOutcome::AnyOf(options) => options.iter().any(|option| option.matches(actual)),
            _ => self == actual,
        }
    }
}

/// One source-table mutation. Values are the column's rendered *text* form
/// (`None` is SQL `NULL`), not a typed value: the backend seam applies each
/// op as raw source DML (design doc §1), where every bound parameter is
/// cast to its column's type in SQL text anyway, so there is no separate
/// typed representation to keep in sync here.
#[derive(Debug, Clone, PartialEq)]
pub enum Op {
    Insert {
        table: String,
        row: Vec<(String, Option<String>)>,
        expect: OpOutcome,
    },
    Update {
        table: String,
        pk: String,
        changes: Vec<(String, Option<String>)>,
        expect: OpOutcome,
    },
    Delete {
        table: String,
        pk: String,
        expect: OpOutcome,
    },
    /// Clears every row of `table` in one statement. Rendered by
    /// [`crate::backend::ManualBackend::apply`] as a plain `TRUNCATE TABLE`, **not** trusted for
    /// its own affected-row count: Postgres's `TRUNCATE` command tag always reports `0` regardless
    /// of how many rows existed, so the backend synthesizes a real count itself (a
    /// `SELECT count(*)` in the same transaction, before issuing the
    /// `TRUNCATE`) rather than letting `tokio_postgres::Client::execute`'s
    /// raw return value flow into `run_convergence`'s
    /// `Ok(0) => AffectsNoRows` classifier — see that function's module doc
    /// comment and `ManualBackend::apply`'s own `Op::Truncate` arm for why
    /// this is load-bearing: a naive pass-through would misclassify every
    /// non-empty truncate as `AffectsNoRows`, silently defeating the "an op
    /// that errors changed nothing" / "operation errors are checked, not
    /// swallowed" invariant the whole run loop is built on.
    Truncate { table: String, expect: OpOutcome },
    /// Inserts every row of `rows` in a single `INSERT ... VALUES (...),
    /// (...), ...` statement (the bulk-insert
    /// dimension) rather than [`Op::Insert`]'s one-row-per-statement shape.
    /// Every entry of `rows` must carry the same columns, in the same order,
    /// as every other entry — [`crate::backend::ManualBackend::apply`] takes
    /// the column list from `rows[0]` and panics (a generator bug) if a later
    /// row disagrees. A single multi-row `INSERT` is atomic exactly like a
    /// single-row one (Postgres either inserts every row or none), so
    /// `expect` covers the whole statement, not each row individually.
    BulkInsert {
        table: String,
        rows: Vec<Vec<(String, Option<String>)>>,
        expect: OpOutcome,
    },
    /// `op`, a write on a partitioned table (ADR-0017), issued naming the
    /// table `leaf` instead of the root: a leaf of the tree, or a table
    /// detached from it. `op` names the root, whose [`Table`] gives the
    /// columns' types; only the statement's relation changes. `op.expect()`
    /// is this op's expectation.
    Leaf { leaf: String, op: Box<Op> },
    /// Partition maintenance on the partitioned `table` (ADR-0017): DDL that
    /// changes which rows the root holds without a write any capture trigger
    /// sees. A backend reports a successful one as one affected row, so its
    /// `expect` is [`OpOutcome::Succeeds`] or [`OpOutcome::Fails`].
    Partition {
        table: String,
        action: PartitionAction,
        expect: OpOutcome,
    },
    /// `op` (an [`Op::Insert`] or [`Op::Update`]) as one `INSERT … ON
    /// CONFLICT (<key>)` statement (#2181): `DO UPDATE SET` the columns `op`
    /// writes from `EXCLUDED` when `update`, else `DO NOTHING`. Its source
    /// effect is `op`'s: an update upserts only a row that exists, and a
    /// `DO NOTHING` insert of a row that exists changes nothing
    /// ([`OpOutcome::AffectsNoRows`] where `op` expects
    /// [`OpOutcome::Fails`]). See [`Op::write`].
    Upsert {
        op: Box<Op>,
        update: bool,
        expect: OpOutcome,
    },
    /// `op` (an [`Op::Insert`], [`Op::Update`] or [`Op::Delete`]) as one
    /// `MERGE` statement on one source row, matched by key (#2181): `WHEN
    /// NOT MATCHED THEN INSERT`, `WHEN MATCHED THEN UPDATE` or `WHEN MATCHED
    /// THEN DELETE`. An insert of a row that exists matches and changes
    /// nothing. See [`Op::write`].
    Merge { op: Box<Op>, expect: OpOutcome },
    /// `op` (an [`Op::Insert`], [`Op::Update`] or [`Op::Delete`]) as a
    /// writable CTE, `WITH w AS (<op> RETURNING 1) SELECT count(*) FROM w`
    /// (#2181). Same effect and outcome as `op`. See [`Op::write`].
    Cte { op: Box<Op>, expect: OpOutcome },
}

/// One [`Op::Partition`] statement. Every leaf is named unqualified, beside
/// its root, and `bound` is a partition bound clause as `CREATE TABLE ...
/// PARTITION OF` takes it (`for values in (1)`, `default`).
#[derive(Debug, Clone, PartialEq)]
pub enum PartitionAction {
    /// `ALTER TABLE <root> DETACH PARTITION <leaf> [CONCURRENTLY]`. The
    /// table stays, with its rows, outside the tree.
    Detach { leaf: String, concurrently: bool },
    /// `ALTER TABLE <root> ATTACH PARTITION <leaf> <bound>` of a table
    /// detached earlier, with whatever rows it holds.
    Attach { leaf: String, bound: String },
    /// `DROP TABLE <leaf>` of a leaf in the tree.
    Drop { leaf: String },
    /// A new leaf holding `rows` (each a full row of the root's columns), in
    /// one transaction: created `PARTITION OF` the root and then written
    /// directly, or, when `standalone`, created `LIKE` the root, written,
    /// and then attached.
    Create {
        leaf: String,
        bound: String,
        rows: Vec<Vec<(String, Option<String>)>>,
        standalone: bool,
    },
    /// A new middle: a table partitioned `BY LIST` on the root's partition
    /// key, with a leaf per entry of `leaves` (its name and bound, `for
    /// values in (1)` or `default`), holding `rows`, in one transaction:
    /// created `PARTITION OF` the root under `bound`, given its leaves and
    /// then written through, or, when `standalone`, created `LIKE` the root,
    /// given its leaves, written, and then attached.
    CreateMiddle {
        middle: String,
        bound: String,
        leaves: Vec<(String, String)>,
        rows: Vec<Vec<(String, Option<String>)>>,
        standalone: bool,
    },
}

impl Op {
    /// The outcome the generator expects this op's `apply()` to produce
    /// (design doc §4). See [`OpOutcome`].
    pub fn expect(&self) -> &OpOutcome {
        match self {
            Op::Insert { expect, .. }
            | Op::Update { expect, .. }
            | Op::Delete { expect, .. }
            | Op::Truncate { expect, .. }
            | Op::BulkInsert { expect, .. }
            | Op::Partition { expect, .. }
            | Op::Upsert { expect, .. }
            | Op::Merge { expect, .. }
            | Op::Cte { expect, .. } => expect,
            Op::Leaf { op, .. } => op.expect(),
        }
    }

    /// Sets the outcome the generator expects of this op (of the wrapped
    /// write, for an [`Op::Leaf`]).
    pub fn set_expect(&mut self, outcome: OpOutcome) {
        match self {
            Op::Insert { expect, .. }
            | Op::Update { expect, .. }
            | Op::Delete { expect, .. }
            | Op::Truncate { expect, .. }
            | Op::BulkInsert { expect, .. }
            | Op::Partition { expect, .. }
            | Op::Upsert { expect, .. }
            | Op::Merge { expect, .. }
            | Op::Cte { expect, .. } => *expect = outcome,
            Op::Leaf { op, .. } => op.set_expect(outcome),
        }
    }

    /// The program table this op writes: the root, for an [`Op::Leaf`].
    pub fn table(&self) -> &str {
        match self {
            Op::Insert { table, .. }
            | Op::Update { table, .. }
            | Op::Delete { table, .. }
            | Op::Truncate { table, .. }
            | Op::BulkInsert { table, .. }
            | Op::Partition { table, .. } => table,
            Op::Leaf { op, .. }
            | Op::Upsert { op, .. }
            | Op::Merge { op, .. }
            | Op::Cte { op, .. } => op.table(),
        }
    }

    /// The plain write whose source effect this op has: the wrapped op of
    /// an [`Op::Upsert`], [`Op::Merge`] or [`Op::Cte`] (#2181), and the op
    /// itself otherwise. A replay of the program's source state (coverage,
    /// lanes) reads ops through it.
    pub fn write(&self) -> &Op {
        match self {
            Op::Upsert { op, .. } | Op::Merge { op, .. } | Op::Cte { op, .. } => op,
            _ => self,
        }
    }
}

/// A generated program: a schema, the transform definitions over it, and a
/// sequence of source mutations (design doc §1).
#[derive(Debug, Clone, PartialEq)]
pub struct Program {
    pub tables: Vec<Table>,
    pub defs: Vec<TransformDef>,
    /// `def_install_after_op[i]` is how many of `ops` must already have been
    /// applied before `defs[i]` is installed:
    /// `0` (the default) means "install up front, alongside every table,
    /// before any op runs". A nonzero value `N` means "install this
    /// definition only once `ops[0..N]` have already been applied" — real rows can already exist
    /// in `defs[i].source` by then, exercising the build
    /// over pre-existing rows (the same path
    /// `generative/tests/backfill.rs` exercises by hand, now reachable from
    /// inside the harness's own op-stream loop). Must be index-aligned with
    /// `defs` (same length) — see [`crate::generate::defer_def_install`] for
    /// the one supported way to set an entry away from `0`, which enforces
    /// `1 <= N < ops.len()` (deferring to before op 0 is just the default;
    /// deferring to on/after the very last op would never reach a subsequent
    /// per-op convergence check, so [`crate::run::run_convergence`] never
    /// looks for it and a generator asking for it is a bug worth panicking on
    /// rather than silently dropping the install).
    pub def_install_after_op: Vec<usize>,
    pub ops: Vec<Op>,
    /// Op indices after which
    /// [`crate::run::run_convergence`] calls [`crate::backend::Backend::restart`]
    /// on the backend — simulating an in-process engine client crash-and-restart
    /// mid-stream (see that trait method's doc comment). Entries must satisfy
    /// `1 <= n < ops.len()` (see [`crate::generate::schedule_restart`], the one
    /// supported way to add one) for the same "never after the last op" reason
    /// `def_install_after_op` documents. Empty unless the program schedules a restart.
    pub restart_after_ops: Vec<usize>,
    /// Op indices after which
    /// [`crate::run::run_convergence`] calls [`crate::backend::Backend::scale_out`]
    /// on the backend — starting an additional application-worker-only engine
    /// client alongside the existing one(s). Same index contract as
    /// `restart_after_ops` — see [`crate::generate::schedule_scale_out`].
    pub scale_out_after_ops: Vec<usize>,
}

/// One action against a "noise" table: a table
/// [`crate::backend::ManualBackend::install_noise_table`] creates (a real
/// Postgres table, so DDL/DML against it behaves exactly like against any
/// other) but never registers as tracked — never in a [`Program`]'s own
/// `tables`, so `run::check_program`'s oracle can never resolve a
/// definition's source/target against it (that function only ever walks
/// `Program.tables`/`Program.defs`), and no definition reads it, so the
/// engine never captures it either.
/// Values follow the same rendered-text convention [`Op`] uses (`None` is
/// SQL `NULL`).
#[derive(Debug, Clone, PartialEq)]
pub enum NoiseAction {
    Insert {
        pk: i64,
        value: Option<String>,
    },
    Update {
        pk: i64,
        value: Option<String>,
    },
    Delete {
        pk: i64,
    },
    /// `ALTER TABLE ... ADD COLUMN`: DDL noise, alongside the DML noise.
    AddColumn {
        name: String,
        value_type: ValueType,
    },
    /// `ALTER TABLE ... DROP COLUMN`.
    DropColumn {
        name: String,
    },
}

/// What a [`NoiseEvent`] fires: either a [`NoiseAction`] against the
/// [`NoisePlan`]'s own noise table, or a bare administrative SQL
/// statement with no table involved at all (e.g. `"CHECKPOINT"`).
#[derive(Debug, Clone, PartialEq)]
pub enum NoiseEventKind {
    Table(NoiseAction),
    Admin(String),
}

/// One point in a program's op stream where a [`NoiseEventKind`] fires,
/// interleaved with the real ops by
/// [`crate::run::run_convergence_with_noise`]. `before_op` is
/// `0..=ops.len()`: `0` fires once, immediately after install and before
/// `ops[0]`; `i` (`i >= 1`) fires once, immediately after `ops[i - 1]`'s own
/// apply -> quiesce -> snapshot -> compare cycle completes. Multiple events
/// may share the same `before_op` and fire in the order they appear in
/// [`NoisePlan::events`].
#[derive(Debug, Clone, PartialEq)]
pub struct NoiseEvent {
    pub before_op: usize,
    pub kind: NoiseEventKind,
}

/// A full noise/administration schedule for one program run: an optional untracked table to create
/// once at install time (`None` for an administration-only schedule, e.g. a `CHECKPOINT`-only
/// plan that needs no table at all), plus the [`NoiseEvent`]s to
/// fire against it (or standalone) as the real op stream plays out.
///
/// Deliberately never checked against the oracle, and — by construction,
/// since neither the noise table nor a bare admin statement is ever named in
/// a [`Program`]'s own `tables`/`defs` — structurally unable to perturb
/// `run::check_program`'s per-op comparison (see that function's doc
/// comment: it only ever resolves a definition's source/target through
/// `Program.tables`/`Program.defs`).
#[derive(Debug, Clone, PartialEq, Default)]
pub struct NoisePlan {
    pub table: Option<Table>,
    pub events: Vec<NoiseEvent>,
}

impl NoisePlan {
    /// A schedule with no table and no events — the property/harness case
    /// where a draw happens to produce zero noise, and a convenient base for
    /// a hand-built pin that only needs `events.push`.
    pub fn empty() -> Self {
        Self::default()
    }
}

/// How the concurrent tier issues a [`Program`]'s ops: a
/// sequence of [`Burst`]s, run one after another. Every burst is checked
/// against the oracle once, after all of its lanes have finished and the
/// engine has quiesced; nothing is checked mid-burst.
///
/// Built by `crate::generate::concurrent_plan`, which is the one place the
/// rules for what may share a burst or be split across lanes live.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct ConcurrentPlan {
    pub bursts: Vec<Burst>,
    /// A steady load the whole run is issued under, or `None` to issue every
    /// burst flat out.
    pub steady_load: Option<SteadyLoad>,
    /// Whether the run waits, after installing, for every definition to
    /// settle before the first burst's first op. The JOIN tier draws
    /// it for some cases, so their up-front definitions build over empty
    /// tables; the others race the first burst. Every other tier leaves it
    /// off.
    pub settle_after_install: bool,
    /// The longest stall each page takes between its last write and its
    /// commit, for the whole run (`trellis::dev::interleave::set_commit_stall`),
    /// or `None`. The JOIN tier draws it for some cases, so a page
    /// that skipped a lock reads another's uncommitted write now and then.
    pub commit_stall: Option<std::time::Duration>,
    /// The transactions the lanes wrap around runs of their ops (#2181);
    /// an op in none is its own autocommit statement. Each wraps ops of one
    /// lane, consecutive in it.
    pub txns: Vec<TxnWrap>,
    /// Application triggers and foreign keys on the sources (#2181),
    /// installed with the tables, before any definition.
    pub wiring: Vec<Wiring>,
    /// Stalls on the ring the run holds while bursts write (#2200).
    pub stalls: Vec<TimedStall>,
}

/// A [`RingStall`] in a [`ConcurrentPlan`]: it starts once `after` of burst
/// `burst`'s ops have been applied and holds for at least `hold`, and until
/// the burst's lanes have all finished (a [`RingStall::HeldPage`], for
/// `hold` alone), so writes, seals, drains and retires go on under it. One
/// whose `hold` outlasts the lanes holds into the burst's quiesce, which
/// waits it out.
#[derive(Debug, Clone, PartialEq)]
pub struct TimedStall {
    pub burst: usize,
    pub after: usize,
    pub stall: RingStall,
    pub hold: std::time::Duration,
}

/// Something that holds the ring back without changing what the sources
/// hold (#2200): an oracle identity, as a database administrator's or an
/// application's long transaction is. A writer held open across seals is a
/// drawn transaction's [`TxnWrap::linger`] instead, since its writes must be
/// the program's own.
///
/// A new stall is a variant here, its session statements in
/// `crate::run::concurrent`'s `hold_stall`, and its draw in
/// `crate::generate::ring_stall`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RingStall {
    /// `ACCESS SHARE` on every ring slot, as `pg_dump` takes: a slot's
    /// retire, which needs `ACCESS EXCLUSIVE NOWAIT`, gives up until it ends.
    ShareLockRing,
    /// A `REPEATABLE READ` transaction that holds its first statement's
    /// snapshot, with no transaction id and no table lock: the oldest `xmin`
    /// every vacuum and horizon waits on.
    LongSnapshot,
    /// The next drain page or build chunk that reaches its entry-lock step
    /// waits there for the stall's `hold`
    /// (`trellis::dev::interleave::hold_next_page`), holding its claim, so
    /// later batches drain past it.
    HeldPage,
    /// A transaction that holds an xid and writes no captured table (#2426
    /// rule 4), open while the stall forces rotations, so it spans many of
    /// them. It holds into the burst's quiesce, and then, still open, the
    /// ring must retire a slot rotated after it took its xid: retire waits
    /// for the slot's writers, never for every older transaction.
    UnrelatedXid,
    /// [`RingStall::UnrelatedXid`] ended by `PREPARE TRANSACTION`: the
    /// prepared transaction holds the xid with no session.
    UnrelatedPrepared,
}

impl RingStall {
    pub const ALL: &'static [RingStall] = &[
        RingStall::ShareLockRing,
        RingStall::LongSnapshot,
        RingStall::HeldPage,
        RingStall::UnrelatedXid,
        RingStall::UnrelatedPrepared,
    ];

    /// Whether the stall holds into its burst's settled state and checks the
    /// ring there, after every other stall of the burst ended.
    pub fn holds_until_settled(self) -> bool {
        matches!(self, RingStall::UnrelatedXid | RingStall::UnrelatedPrepared)
    }

    /// The stall's name in a coverage report.
    pub fn name(self) -> &'static str {
        match self {
            RingStall::ShareLockRing => "share_lock_ring",
            RingStall::LongSnapshot => "long_snapshot",
            RingStall::HeldPage => "held_page",
            RingStall::UnrelatedXid => "unrelated_xid",
            RingStall::UnrelatedPrepared => "unrelated_prepared",
        }
    }
}

/// A steady load on the engine, for a whole [`ConcurrentPlan`].
/// Flat out, a burst's lanes issue every op in tens of milliseconds:
/// a build an action starts runs its chunks after the writes are over, and
/// a page is never slow next to another, so segments drain in order. Two
/// races the tier exists to catch then never get a window: a build chunk
/// reading an entry that a page has locked but not yet written, and a
/// segment draining past an older one whose page hasn't taken its entry
/// lock yet. The pace holds only from an action that starts a build to the
/// end of its burst, unless [`SteadyLoad::pace_from_start`]: every other
/// burst still goes flat out, so it still seals into batches large enough
/// to split across workers.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct SteadyLoad {
    /// How long each lane waits after each op, once an action has started a
    /// build, so the rest of the burst's writes trickle in, as a steady
    /// source's do, while the build runs.
    pub pace: std::time::Duration,
    /// Whether the pace holds from every burst's start, rather than only
    /// once an action starts a build. The cooling-backfill tier paces
    /// its whole run, so a `request_backfill`'s rebuild runs among the
    /// writes of the keys going quiet around it rather than after a burst
    /// written flat out in tens of milliseconds.
    pub pace_from_start: bool,
    /// The longest stall a page or a build chunk takes at its entry-lock
    /// step (`trellis::dev::interleave::set_stall`), all run long, so some
    /// pages are slow next to others, as a busy worker's are. A fresh
    /// build's write-once first statement sleeps up to it too.
    pub stall: std::time::Duration,
    /// Whether the stall also holds a group-basis aggregate's page before
    /// its group lock (`trellis::dev::interleave::set_group_lock_stall`), so
    /// a later segment's page of the group can drain first. Only the
    /// `MIN`/`MAX` shape (`crate::generate::min_max`) sets it.
    pub group_lock_stall: bool,
}

/// One burst of a [`ConcurrentPlan`]: `lanes[i]` is the `program.ops`
/// indices lane `i` applies, in order, from its own harness task and its own
/// connection, concurrently with every other lane. Across lanes there is no
/// order at all, so Postgres commits their ops in whatever order the tasks
/// happen to reach it.
///
/// `actions` are operator actions the harness takes while the lanes run,
/// in order of [`TimedAction::after`]: each fires once
/// that many of the burst's ops have been applied, by whichever lanes, so
/// the work it starts overlaps the burst's CDC rather than landing at a
/// quiescent point.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Burst {
    pub lanes: Vec<Vec<usize>>,
    pub actions: Vec<TimedAction>,
}

/// A [`BurstAction`] and when in its burst it fires.
#[derive(Debug, Clone, PartialEq)]
pub struct TimedAction {
    /// How many of the burst's ops must have been applied, across all its
    /// lanes, before the action fires: `0` fires as the lanes start, the
    /// burst's op count once they have all applied their last op (while the
    /// engine is still draining them).
    pub after: usize,
    pub action: BurstAction,
}

/// An operator action the concurrent tier takes mid-burst.
/// Each is named after the public API call an operator makes, not the
/// engine mechanism behind it. The burst is checked once it settles, like
/// any other, against the definitions as the last statement left them: a
/// re-read, pause or resume changes nothing the oracle checks, and a
/// definition change is one line on its definition list (bucket 2,
/// `docs/generative-test-suite.md` §7).
#[derive(Debug, Clone, PartialEq)]
pub enum BurstAction {
    /// `Trellis::request_backfill(table)`: re-derive every definition that
    /// reads `table`.
    RequestBackfill { table: String },
    /// `PAUSE TRANSFORM <target>` or, with a column, `PAUSE TRANSFORM
    /// <target>.<column>`. A generated plan always resumes it later in the
    /// same burst: a definition left paused would never converge.
    Pause {
        target: String,
        column: Option<String>,
    },
    /// `RESUME TRANSFORM <target>[.<column>]`. A whole-transform resume
    /// rebuilds the target from the source; a column resume re-derives the
    /// column on every row. The column form is the same call that recovers a
    /// column after its poison fuse trips (ADR-0014: one paused state, two
    /// triggers).
    Resume {
        target: String,
        column: Option<String>,
    },
    /// `DEFINE TRANSFORM` for `program.defs[def]`, whose
    /// [`Program::def_install_after_op`] falls in this burst: its build runs
    /// while the burst still writes the source (the shape a
    /// build-under-load divergence needs).
    Install { def: usize },
    /// `ALTER TRANSFORM <target> ALTER <field> AS <expr>`, a redefinition of
    /// one of a 1-1 definition's fields (ADR-0015): the transform rewrites
    /// the field on every row in the background, and applies the new
    /// expression to every change from the statement's commit. `def` is the
    /// definition as the statement leaves it (its `target` names the
    /// transform), which the oracle checks from then on.
    Alter {
        def: Box<TransformDef>,
        field: String,
        expr: String,
    },
    /// `ALTER TRANSFORM <target> ADD|ALTER|DROP` of one field of a plain 1-1
    /// definition (ADR-0015), as [`FieldEdit`] says. `def` is the
    /// definition as the statement leaves it, which the oracle checks from
    /// then on (bucket 2, `docs/generative-test-suite.md` §7); an added or
    /// altered field's expression is its field in `def`.
    EditField {
        def: Box<TransformDef>,
        edit: FieldEdit,
    },
    /// `PAUSE TRANSFORM <target>` and then `DROP TRANSFORM <target>`. The
    /// oracle stops checking the definition.
    Drop { target: String },
    /// `DEFINE TRANSFORM` of `def`, a definition outside
    /// [`Program::defs`]: the definition again after a [`BurstAction::Drop`]
    /// of it, or a second one over a source a loaded definition reads, as
    /// [`DefineShape`] says. Its build runs under the burst's writes, and
    /// the oracle checks it from then on.
    Define {
        def: Box<TransformDef>,
        shape: DefineShape,
    },
}

/// Which field change a [`BurstAction::EditField`] makes.
#[derive(Debug, Clone, PartialEq)]
pub enum FieldEdit {
    /// `ADD <expr> AS <field>`. `widens` when no definition read the column
    /// it reads at the time the plan was drawn, so the source's capture must
    /// widen before the field applies (the capture gate).
    Add { field: String, widens: bool },
    /// `ALTER <field> AS <expr>`, with the same column type.
    Alter { field: String },
    /// `DROP <field>`.
    Drop { field: String },
}

/// What a [`BurstAction::Define`] defines, relative to the definition it
/// follows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DefineShape {
    /// A second definition over the source of one already loaded, under a
    /// new name; a later burst drops it when there is one.
    Second,
    /// The dropped definition again, under its name, unchanged.
    Same,
    /// The dropped definition under its name, with a field changed.
    Changed,
    /// The dropped definition unchanged, under a new name.
    Renamed,
    /// The dropped definition with a field changed, under a new name.
    RenamedChanged,
}

impl BurstAction {
    /// Whether the action starts a Re-derive build: an install or define, a
    /// whole-transform resume, which rebuilds over the target's existing
    /// ledger entries, or a field `ADD` or `ALTER` of the generated
    /// definition changes, which builds the field.
    pub fn starts_build(&self) -> bool {
        matches!(
            self,
            BurstAction::Install { .. }
                | BurstAction::Resume { column: None, .. }
                | BurstAction::Define { .. }
                | BurstAction::EditField {
                    edit: FieldEdit::Add { .. } | FieldEdit::Alter { .. },
                    ..
                }
        )
    }

    /// The name coverage reports this action under.
    pub fn name(&self) -> &'static str {
        match self {
            BurstAction::RequestBackfill { .. } => "request_backfill",
            BurstAction::Pause { column: None, .. } => "pause",
            BurstAction::Pause {
                column: Some(_), ..
            } => "pause_column",
            BurstAction::Resume { column: None, .. } => "resume",
            BurstAction::Resume {
                column: Some(_), ..
            } => "resume_column",
            BurstAction::Install { .. } => "install",
            BurstAction::Alter { .. } => "alter",
            BurstAction::EditField { edit, .. } => match edit {
                FieldEdit::Add { widens: false, .. } => "add_field",
                FieldEdit::Add { widens: true, .. } => "add_field_widen",
                FieldEdit::Alter { .. } => "alter_field",
                FieldEdit::Drop { .. } => "drop_field",
            },
            BurstAction::Drop { .. } => "drop",
            BurstAction::Define { shape, .. } => match shape {
                DefineShape::Second => "define_second",
                DefineShape::Same => "redefine_same",
                DefineShape::Changed => "redefine_changed",
                DefineShape::Renamed => "redefine_renamed",
                DefineShape::RenamedChanged => "redefine_renamed_changed",
            },
        }
    }
}

impl Burst {
    /// The highest op index in this burst: the op a divergence found after
    /// it is reported against, as in `crate::run::run_convergence_bursty`.
    /// `None` for a burst with no ops.
    pub fn last_op(&self) -> Option<usize> {
        self.lanes.iter().flatten().copied().max()
    }

    /// Every op index in this burst, in program order.
    pub fn ops(&self) -> Vec<usize> {
        let mut ops: Vec<usize> = self.lanes.iter().flatten().copied().collect();
        ops.sort_unstable();
        ops
    }
}

/// How a [`DbAdminAction::RestartPostgres`] stops the server before starting
/// it again.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RestartMode {
    /// An orderly shutdown: open transactions roll back, clients are
    /// disconnected, a shutdown checkpoint is written.
    Fast,
    /// No shutdown checkpoint, so the next start replays WAL through crash
    /// recovery — what a power loss or an OOM kill of the postmaster leaves.
    Immediate,
}

/// A database-administration action (layer-3 bucket 5 in
/// `docs/generative-test-suite.md` §7). Each one leaves the correct
/// converged state unchanged, so the oracle needs no changes: the run
/// quiesces after the op the action is anchored to and compares as usual.
/// What each action adds is a demand on the engine, stated per variant.
#[derive(Debug, Clone, PartialEq)]
pub enum DbAdminAction {
    /// `CHECKPOINT`, fired after the anchor op is applied and before the
    /// run waits for it, so the op's change is usually still in flight.
    Checkpoint,
    /// Restarts the Postgres server, at the same point as `Checkpoint`.
    /// Every connection the engine holds (producer session, pool, wake
    /// listener) is severed while work is in flight, and
    /// the engine has to reconnect by itself: the harness never restarts the
    /// engine client for it.
    RestartPostgres(RestartMode),
    /// `VACUUM FREEZE` of the whole case database as the superuser
    /// (catalogs, Trellis's ring, ledgers and hidden tables, sources and
    /// targets), at the same point as `Checkpoint`. A freeze keeps each
    /// row's raw `xmin`, so capture's drift checks, which compare catalog
    /// rows' `xmin`s with their recorded values, must read no change.
    VacuumFreeze,
    /// Ages the cluster's transaction ids, at the same point as
    /// `Checkpoint`: freezes every database and moves the next id with
    /// `pg_resetwal` to one commit-log page short of the next 32-bit epoch
    /// boundary (`testkit::TestCluster::age_xids_to_epoch_edge`; each jump
    /// restarts the server, as `RestartPostgres(Fast)` does), then burns all
    /// but `tail` of the ids left. The engine's own transactions and the
    /// program's next ops then cross the boundary while ring rows, fences
    /// and bases from the old epoch are live. Rows written before the action
    /// are frozen, and are usually more than `2^31` ids old after it, so
    /// their `age(xmin)` has wrapped negative.
    WrapXids {
        /// Ids left before the boundary once the action ends.
        tail: u32,
    },
    /// Steps the Postgres server's wall clock (libfaketime;
    /// `testkit::TestCluster::start_with_fake_clock`), at the same point as
    /// `Checkpoint`. Steps add up. `now()`, `clock_timestamp()` and every
    /// timestamp the server stores move; tokio's monotonic clock and the
    /// engine's own `Instant`s do not, as a real NTP step leaves them
    /// alone. The engine reads no wall clock of its own, so the server is the
    /// only process that needs the shim. A heartbeat, claim or gauge
    /// compared against `now()` sees the jump, and none may read as the
    /// death of a live process. The run needs a cluster with a fake clock.
    StepClock(ClockStep),
    /// Steps the engine's own monotonic clock (`trellis::dev::clock`), the
    /// one every schedule, backoff, budget and grace of the engine reads, at
    /// the same point as `Checkpoint`. Steps add up. Postgres's clock does
    /// not move, so a forward step brings every engine deadline and schedule
    /// due at once while every server timestamp stays fresh, and a step back
    /// (a regressed `Instant`) puts each off by the step. Needs no fake-clock
    /// cluster.
    StepEngineClock(EngineClockStep),
    /// Holds an `ACCESS EXCLUSIVE` lock on every target for
    /// [`LOCK_TARGETS_HOLD`], as a `VACUUM FULL`, `CLUSTER` or slow migration
    /// of them does, taken after the anchor op is applied. The op's other
    /// events fire while it is held, and the run waits it out before the
    /// op's quiesce. A drain that reaches a target waits on the lock holding
    /// its claim, longer than the run's reclaim TTL, so the heartbeat must
    /// keep the claim alive the whole time.
    LockTargets,
}

/// How long [`DbAdminAction::LockTargets`] holds its locks: past the
/// run's reclaim TTL (`crate::backend::SERVER_STOP_RECLAIM_TTL`), inside
/// the engine's lock timeout and the quiesce's no-progress budget.
pub const LOCK_TARGETS_HOLD: std::time::Duration = std::time::Duration::from_secs(15);

impl DbAdminAction {
    /// Whether the action can legitimately leave a claim a reclaim TTL old
    /// with its worker alive. A server stop (a restart, or the stops an xid
    /// wrap makes) strands the claims of the pages it cut off, and a forward
    /// step of the server's clock ages every claim at once. No other action
    /// may: the run fails when a claim is reclaimed at an op with none of
    /// these.
    pub fn may_reclaim_claims(&self) -> bool {
        match self {
            DbAdminAction::RestartPostgres(_) | DbAdminAction::WrapXids { .. } => true,
            DbAdminAction::StepClock(step) => step.seconds() > 0,
            DbAdminAction::Checkpoint
            | DbAdminAction::VacuumFreeze
            | DbAdminAction::StepEngineClock(_)
            | DbAdminAction::LockTargets => false,
        }
    }
}

/// One [`DbAdminAction::StepEngineClock`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EngineClockStep {
    /// Three hours forward.
    ForwardHours,
    /// Two days forward.
    ForwardDays,
    /// Ten seconds back. A leader that lost its session to a server stop
    /// then retakes it ten seconds later, so the generator fires this step
    /// before a restart at the same op, never after it, as it does
    /// [`ClockStep::BackMinutes`].
    BackSeconds,
}

impl EngineClockStep {
    /// How far the step moves the engine's clock, in seconds.
    pub fn seconds(self) -> i64 {
        match self {
            EngineClockStep::ForwardHours => 3 * 3600,
            EngineClockStep::ForwardDays => 2 * 86_400,
            EngineClockStep::BackSeconds => -10,
        }
    }
}

/// One [`DbAdminAction::StepClock`]: two steps forward and one back.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClockStep {
    /// Ten minutes forward.
    ForwardMinutes,
    /// Three hours forward.
    ForwardHours,
    /// Five minutes back (an NTP correction). A claim a server stop
    /// stranded then waits five minutes longer for its reclaim, so the
    /// generator fires this step before a restart at the same op, never
    /// after it.
    BackMinutes,
}

impl ClockStep {
    /// How far the step moves the clock, in seconds.
    pub fn seconds(self) -> i64 {
        match self {
            ClockStep::ForwardMinutes => 10 * 60,
            ClockStep::ForwardHours => 3 * 3600,
            ClockStep::BackMinutes => -5 * 60,
        }
    }
}

/// One [`DbAdminAction`], anchored to `ops[op]` (so `op < ops.len()`). See
/// each action for where exactly around that op it fires. Several events
/// may share an anchor. They fire in the order they appear in
/// [`DbAdminPlan::events`].
#[derive(Debug, Clone, PartialEq)]
pub struct DbAdminEvent {
    pub op: usize,
    pub action: DbAdminAction,
}

/// The database-administration schedule for one program run,
/// interleaved with its ops by `crate::run::run_convergence_with_db_admin`.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct DbAdminPlan {
    pub events: Vec<DbAdminEvent>,
    /// Start the engine's counters near this limit before the install
    /// (`ManualBackend::advance_counters`), so the definitions and the whole
    /// program run across it. Not an event: the ring's segment number can
    /// only be moved while the ring is pristine.
    pub counters_near: Option<CounterLimit>,
}

/// Where [`DbAdminPlan::counters_near`] starts the engine's `bigint`
/// counters (the ring's change ids and segment numbers, the catalog's
/// definition, build and self-check ids). They are `bigint`s, so a program
/// crosses `2^31` without a type change; what it asks of the engine is that
/// nothing narrows an id to 32 bits, and that nothing breaks on one of 19
/// digits. Each leaves the correct converged state unchanged.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CounterLimit {
    /// Within `headroom` of `i32::MAX`, so the program crosses it.
    Int32 { headroom: u16 },
    /// A million short of `i64::MAX`: every id is huge, none reaches the
    /// limit. A counter at the limit itself would fail on the sequence's
    /// own `maxvalue`, which no program can be asked to survive.
    Int64,
}

impl CounterLimit {
    /// The value the counters start at.
    pub fn target(self) -> i64 {
        match self {
            CounterLimit::Int32 { headroom } => i64::from(i32::MAX) - i64::from(headroom),
            CounterLimit::Int64 => i64::MAX - (1 << 20),
        }
    }
}

/// How a [`RestorePlan`] backs the source cluster up. Trellis's
/// catalog, ring, capture triggers and targets all live in the backed-up
/// database, so a restore rolls them all back together.
///
/// There is no `pg_basebackup` kind. A physical restore of any kind is a
/// transactionally consistent snapshot of ordinary logged tables and the
/// engine holds nothing outside them, so a base backup restores to the same
/// kind of state a cold copy does and would exercise Postgres's recovery,
/// not Trellis. (The one difference, an unlogged source emptied by the
/// recovery a base backup goes through, is a documented gap and not something
/// the generator draws.) The upgrade battery's `basebackup` scenario restores
/// one taken while writers ran.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BackupKind {
    /// A file-level copy of the whole data directory, taken while the
    /// server is stopped. Capture carries on from the restored point with no
    /// pause.
    ColdCopy,
}

/// A backup-and-restore schedule for one program run, driven by
/// `crate::run::run_convergence_with_restore`: back the cluster up right
/// after `ops[backup_op]` is applied, run the program to its end, restore
/// the backup into a fresh cluster, then replay `ops[backup_op + 1..]`
/// against the restored database and converge again.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RestorePlan {
    pub backup_op: usize,
    pub kind: BackupKind,
}

/// The composite row-key convention for an [`trellis::dev::defs::ast::KeySpace::Aggregate`]
/// target: every row in a `GROUP BY` target is
/// keyed by its grouping column(s)' rendered text values, but unlike a 1-1
/// target's primary key (never `NULL`, enforced by the source table's own
/// `primary key` constraint), a grouping column genuinely can be `NULL` —
/// Postgres's `GROUP BY` groups every `NULL` grouping value together as one
/// group — but the generative suite's grain column never actually draws
/// `NULL` (see `crate::generate::strategy::grain_value`'s doc comment for the
/// real engine bug a `NULL` grouping value hits, which is why this stays
/// scoped out of the generator for now); this function still handles a
/// `NULL` component correctly regardless, since a hand-built pin can
/// construct one directly (see [`crate::generate::TableSpec::grain_values`]'s
/// doc comment).
/// [`crate::oracle`]'s SQL oracle and [`crate::backend::ManualBackend`]'s
/// persisted-target reader both key their rows through this one function, so
/// a group's identity lines up across both sides of the comparison
/// regardless of whether any grouping column is `NULL`.
///
/// Each component is length-prefixed (`"{len}:{value}"`, `NULL` rendered as
/// the empty string before prefixing) rather than joined on a bare
/// separator, so a grouping column whose value itself contains the
/// separator character can never make two distinct groupings collide.
pub fn group_key(values: &[Option<String>]) -> String {
    values
        .iter()
        .map(|v| v.clone().unwrap_or_default())
        .map(|v| format!("{}:{v}", v.len()))
        .collect()
}

/// The text a `KEY (...)` row is keyed by on both sides of a comparison:
/// each part length-prefixed like [`group_key`]'s, but a `NULL` part is `-`,
/// which no prefixed part starts with, so a `NULL` part never stands for
/// `''` (the #2126 shape).
pub fn source_key_text(values: &[Option<String>]) -> String {
    values
        .iter()
        .map(|v| match v {
            None => "-".to_string(),
            Some(v) => format!("{}:{v}", v.len()),
        })
        .collect()
}

/// Small, fixed name pools (`t0`, `d0`, `c0`, ...) rather than random
/// identifiers — a shrunk counterexample you can read at a glance beats one
/// that is technically smaller (design doc §1). Each kind of name has its
/// own counter, so tables, definitions, and columns each start at 0
/// independently.
#[derive(Debug, Default, Clone)]
pub struct NamePool {
    tables: usize,
    defs: usize,
    columns: usize,
}

impl NamePool {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn next_table_name(&mut self) -> String {
        let n = self.tables;
        self.tables += 1;
        format!("t{n}")
    }

    pub fn next_def_name(&mut self) -> String {
        let n = self.defs;
        self.defs += 1;
        format!("d{n}")
    }

    pub fn next_column_name(&mut self) -> String {
        let n = self.columns;
        self.columns += 1;
        format!("c{n}")
    }

    /// The next column name, spelled one of four ways by its index (the
    /// index keeps names unique and the draw deterministic): `c3`, `C3`,
    /// `c_3` and `c3_`. Every kind of column takes every spelling, so keys,
    /// grains and numeric columns exercise names that need quoting.
    ///
    /// `C3` sorts differently under `C` and an ICU collation (case), and
    /// `c_3` / `c3_` sort differently against their plain neighbours (`_`
    /// versus digits): the pairs a collation-sensitive key match gets wrong
    /// (#2501).
    pub fn next_styled_column_name(&mut self) -> String {
        let n = self.columns;
        let plain = self.next_column_name();
        match (n + n / 4) % 4 {
            0 => plain,
            1 => format!("C{n}"),
            2 => format!("c_{n}"),
            _ => format!("c{n}_"),
        }
    }
}

// ---------------------------------------------------------------------
// Transaction shapes (#2181).
// ---------------------------------------------------------------------

/// A transaction's isolation level.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Isolation {
    ReadCommitted,
    RepeatableRead,
    Serializable,
}

impl Isolation {
    pub const ALL: [Isolation; 3] = [
        Isolation::ReadCommitted,
        Isolation::RepeatableRead,
        Isolation::Serializable,
    ];

    /// The level as `BEGIN ISOLATION LEVEL` takes it.
    pub fn sql(self) -> &'static str {
        match self {
            Isolation::ReadCommitted => "read committed",
            Isolation::RepeatableRead => "repeatable read",
            Isolation::Serializable => "serializable",
        }
    }
}

/// One transaction a lane draws around a run of its ops (#2181):
/// `BEGIN ISOLATION LEVEL <isolation>`, the ops, `COMMIT`. A
/// serialization failure or deadlock anywhere in it rolls it back and runs
/// it again from the start. An op that may fail runs in a savepoint of its
/// own, so its error doesn't abort the transaction, as an application's
/// would. A rolled-back transaction or savepoint is an oracle identity:
/// its ops run again before the commit, so every op's outcome is what the
/// program expects.
#[derive(Debug, Clone, PartialEq)]
pub struct TxnWrap {
    /// The program op indices it wraps, in lane order.
    pub ops: Vec<usize>,
    pub isolation: Isolation,
    /// Whether it first reads the first op's row (`SELECT … WHERE <key> =
    /// …`), so a `REPEATABLE READ` or `SERIALIZABLE` snapshot is taken
    /// before any write assigns the transaction an id.
    pub read_first: bool,
    /// How long it waits after the read and after each op but the last, as
    /// an application doing work between statements does.
    pub think: std::time::Duration,
    /// How long it stays open after its last op, before it commits or
    /// prepares: a writer in flight across seals, the `ring_stall` shape's
    /// held writer (#2200). Zero in every other shape.
    pub linger: std::time::Duration,
    /// Whether it takes its xid first, on no captured table, then waits
    /// [`TxnWrap::think`] before its ops: a captured writer older than the
    /// rotations it then writes across, which reads its slot late (#2426
    /// rule 4). False in every shape but `ring_stall`.
    pub early_xid: bool,
    /// Whether it runs once and rolls back before the run that commits.
    pub rehearse: bool,
    pub savepoint: Option<SavepointWrap>,
    /// Whether it ends in `PREPARE TRANSACTION` and a `COMMIT PREPARED` or
    /// `ROLLBACK PREPARED` instead of `COMMIT` (#2181, 2d).
    pub prepare: Option<PrepareWrap>,
}

/// How a [`TxnWrap`] is prepared. A rolled-back prepared transaction is an
/// oracle identity like a rehearsal: its ops run again in a transaction that
/// commits.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PrepareWrap {
    /// `COMMIT PREPARED` (else `ROLLBACK PREPARED`).
    pub commit: bool,
    /// Whether it stays prepared, its locks held, until the burst's actions
    /// have all fired (or [`PREPARED_HOLD_MAX`] has passed), so a restart,
    /// pause or resume lands while it is in doubt. Only the last position
    /// of a lane holds, so nothing of the lane waits on its locks.
    pub hold: bool,
}

/// The longest a held prepared transaction waits for its burst's actions
/// before it is resolved anyway, so an action that waits on old
/// transactions can't wait forever on it.
pub const PREPARED_HOLD_MAX: std::time::Duration = std::time::Duration::from_secs(6);

/// A savepoint around `ops[start..end]` of a [`TxnWrap`]: released, or
/// rolled back to and the ops run again inside it before the release.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SavepointWrap {
    pub start: usize,
    pub end: usize,
    pub rollback: bool,
}

// ---------------------------------------------------------------------
// Application wiring: triggers and foreign keys (#2181).
// ---------------------------------------------------------------------

/// Keys at or past this magnitude are the wiring's own rows: a drawn op's
/// key is always smaller. A [`Shadow`] row of key `k` is `k + SHADOW_OFFSET`.
pub const SHADOW_OFFSET: i64 = 1_000_000_000_000;

/// A [`Shadow`]'s statement trigger toggles the row keyed
/// `TALLY_BASE + pg_backend_pid()`: one row per connection, so per lane.
pub const TALLY_BASE: i64 = 2 * SHADOW_OFFSET;

/// Application triggers and a foreign key on one source table (#2181), as
/// an application installs them. Every row they write is owned by the lane
/// whose statement fired them: the written row's own key, its shadow
/// (`k + SHADOW_OFFSET`), or the connection's tally row. No drawn op names
/// any of those, so every op's expected outcome holds, and the oracle reads
/// whatever they wrote from the source.
#[derive(Debug, Clone, PartialEq)]
pub struct Wiring {
    /// The table whose writes fire the triggers.
    pub table: String,
    pub shadow: Option<Shadow>,
    pub rewrite: Option<Rewrite>,
}

/// Before or after the row change, or the statement.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Timing {
    Before,
    After,
}

/// What a foreign key from a shadow to its row does when the row goes.
/// Every one also has `ON UPDATE CASCADE`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum FkAction {
    Cascade,
    SetNull,
}

/// Triggers on [`Wiring::table`] that keep a shadow row in `table` (which
/// may be the same table) for each of its rows `k` under
/// [`SHADOW_OFFSET`]: inserted with the row, its [`Shadow::toggle`] column
/// flipped on each update of it, and deleted with it.
///
/// - A row trigger writes each shadow from the row's own event. A statement
///   trigger writes them from the statement's transition tables (`AFTER`),
///   or, as a `BEFORE` statement trigger has none, only flips the
///   connection's tally row ([`TALLY_BASE`]). An `AFTER` statement trigger
///   flips the tally too.
/// - Only an `AFTER` trigger links the shadow to its row (column `lnk`),
///   since the row doesn't exist yet before an insert. A linked shadow can
///   carry the foreign key `fk`, which then deletes it ([`FkAction::Cascade`])
///   or unlinks it ([`FkAction::SetNull`]) in place of the trigger.
/// - `before_capture` names a statement trigger so it fires ahead of
///   Trellis's capture triggers on the table (`a_…`), else after them
///   (`zz_…`). Row triggers fire before any statement trigger.
#[derive(Debug, Clone, PartialEq)]
pub struct Shadow {
    pub table: String,
    pub statement: bool,
    pub timing: Timing,
    pub before_capture: bool,
    pub fk: Option<FkAction>,
    /// The shadow row's values by column, each one the program writes to
    /// that column of `table` (`NULL` for a budgeted one, see
    /// `generate::wiring`). The key and `lnk` are the trigger's.
    pub template: Vec<(String, Option<String>)>,
    /// A column of `table` and the two values the program writes to it
    /// that an update of the row flips its shadow's between.
    pub toggle: (String, Option<String>, Option<String>),
}

/// A row trigger on [`Wiring::table`] that flips `column` between two
/// values the program writes to it, on each insert or update of a row with
/// an even key: `BEFORE`, by changing the row it writes; `AFTER`, by an
/// update of the row it wrote, a nested statement on the same table.
#[derive(Debug, Clone, PartialEq)]
pub struct Rewrite {
    pub column: String,
    pub timing: Timing,
    pub values: (Option<String>, Option<String>),
}

mod source_ddl;
pub use source_ddl::{
    Collation, IndexChange, MOVED_SCHEMA, RetypeShape, Server, SourceDdl, SourceDdlEvent,
    SourceDdlPlan, SqlType, columns_read_of, reads, table_away, upstream_of,
};

#[cfg(test)]
mod tests {
    use super::*;

    /// #2171: `NULL`, `''`, `chr(1)`, a doubled `chr(1)` and `chr(31)` each
    /// key a row of their own, alone or as either part of a composite key.
    #[test]
    fn every_source_key_part_combination_keys_its_own_row() {
        let parts: Vec<Option<String>> = std::iter::once(None)
            .chain(
                [
                    "",
                    "\u{1}",
                    "\u{1}\u{1}",
                    "a\u{1}\u{1}",
                    "\u{1f}",
                    "-",
                    "0:",
                    "1:a",
                ]
                .into_iter()
                .map(|v| Some(v.to_string())),
            )
            .collect();
        let mut keys: Vec<Vec<Option<String>>> = parts.iter().map(|p| vec![p.clone()]).collect();
        for a in &parts {
            for b in &parts {
                keys.push(vec![a.clone(), b.clone()]);
            }
        }
        let texts: std::collections::HashSet<String> =
            keys.iter().map(|k| source_key_text(k)).collect();
        assert_eq!(texts.len(), keys.len());
    }

    #[test]
    fn name_pools_are_stable_and_independent_across_construction() {
        let mut pool = NamePool::new();
        assert_eq!(pool.next_table_name(), "t0");
        assert_eq!(pool.next_table_name(), "t1");
        assert_eq!(pool.next_def_name(), "d0");
        assert_eq!(pool.next_column_name(), "c0");
        assert_eq!(pool.next_column_name(), "c1");
        assert_eq!(pool.next_def_name(), "d1");
        assert_eq!(pool.next_table_name(), "t2");
    }

    #[test]
    fn every_table_gets_its_pk_column_unconditionally() {
        let mut pool = NamePool::new();
        let table = Table::new(&mut pool, &[]);
        assert_eq!(table.columns.len(), 1);
        assert_eq!(table.columns[0].name, table.pk_col);
        // An honest `bigint`, not the `Numeric` placeholder the
        // DDL and cast sites used to have to override — see
        // [`PRIMARY_KEY_VALUE_TYPE`].
        assert_eq!(table.columns[0].value_type, PRIMARY_KEY_VALUE_TYPE);
        assert_eq!(
            table.columns[0].value_type,
            ValueType::Integer(IntWidth::Int8)
        );
    }

    #[test]
    fn a_table_with_extra_columns_still_has_the_pk_first() {
        let mut pool = NamePool::new();
        let table = Table::new(&mut pool, &[ValueType::Numeric, ValueType::Text]);
        assert_eq!(table.pk_col, "c0");
        assert_eq!(
            table
                .columns
                .iter()
                .map(|c| c.name.as_str())
                .collect::<Vec<_>>(),
            vec!["c0", "C1", "c_2"]
        );
        assert_eq!(table.columns[1].value_type, ValueType::Numeric);
        assert_eq!(table.columns[2].value_type, ValueType::Text);
    }

    #[test]
    fn group_key_distinguishes_null_from_a_real_value() {
        assert_ne!(group_key(&[None]), group_key(&[Some("0".to_string())]));
    }

    #[test]
    fn group_key_is_stable_for_equal_inputs() {
        assert_eq!(
            group_key(&[Some("1".to_string()), None]),
            group_key(&[Some("1".to_string()), None])
        );
    }

    #[test]
    fn group_key_length_prefixing_avoids_a_naive_join_collision() {
        // A bare `,`-joined key would make these two distinct groupings
        // collide (`("x,y", "z")` vs. `("x", "y,z")`); length-prefixing each
        // component keeps them apart.
        let a = group_key(&[Some("x,y".to_string()), Some("z".to_string())]);
        let b = group_key(&[Some("x".to_string()), Some("y,z".to_string())]);
        assert_ne!(a, b);
    }

    #[test]
    fn a_program_round_trips_and_prints_legibly_via_debug() {
        let mut pool = NamePool::new();
        let table = Table::new(&mut pool, &[ValueType::Numeric]);
        let program = Program {
            tables: vec![table.clone()],
            defs: Vec::new(),
            def_install_after_op: Vec::new(),
            ops: vec![Op::Insert {
                table: table.name.clone(),
                row: vec![
                    (table.pk_col.clone(), Some("1".to_string())),
                    ("c1".to_string(), Some("2".to_string())),
                ],
                expect: OpOutcome::Succeeds,
            }],
            restart_after_ops: Vec::new(),
            scale_out_after_ops: Vec::new(),
        };
        let printed = format!("{program:?}");
        assert!(printed.contains("Program"));
        assert!(printed.contains("t0"));
        assert!(printed.contains("Insert"));
        assert_eq!(program, program.clone());
    }
}
