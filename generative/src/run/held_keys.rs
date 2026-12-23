//! The held-key run: a sequential convergence run whose programs draw
//! erroring rows on purpose ([`crate::generate::held_keys`]), with an oracle
//! that models what the engine does with them
//! (`docs/generative-test-suite.md` §10, "The oracle and erroring rows").
//!
//! A row a plain 1-1 definition's field raises for is a held key
//! ([ADR-0003](../../../docs/decisions/0003-quarantine-storage-and-api.md)),
//! and so is a row of a 1-1 `JOIN`'s `FROM` table, whichever side's change
//! made its field raise:
//! the definition leaves it out of its apply, its target row stays as it was
//! when the key was held (absent if it had none), and every later change to
//! the key is parked, so the key stays held however its source row changes.
//! Once the definition holds [`TRANSFORM_FUSE`] keys the whole-transform
//! fuse trips: it goes `quarantined` and its target holds its current value.
//! [`DefModel`] is that contract, step by step; [`GroupModel`] is a plain or
//! `JOIN` aggregate's, where a held key's last applied contribution stays in
//! its group, or its side's cell. The run compares each target with its model after every op, and
//! checks that `Trellis::status` and `Trellis::sample_quarantined` report
//! exactly the keys it holds.
//!
//! A held key blocks every engine convergence wait, so the run quiesces with
//! [`HeldKeys::Settle`]: everything but the held keys' parked changes drains.
//! A case with a held key therefore settles as fast as one without, and a
//! failing case shrinks without paying a timeout per step.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt;

use trellis::dev::defs::ast::{KeySpace, ValueType};
use trellis::dev::pool::Pool;

use crate::backend::{Backend, DefinitionState, HeldKeyReport, HeldKeys, ManualBackend};
use crate::generate::isolation::{self, IsolationCase, IsolationDraw};
use crate::model::{Op, Program};
use crate::oracle::{self, Rows};

use super::pause::{RunKind, allowance, check_no_unexpected_pause};
use super::{Divergence, RunError, apply_and_check_outcome, source_table};

/// How many held keys trip a definition's whole-transform fuse
/// (`trellis::staging::quarantine::DEFAULT_TRANSFORM_DEATH_THRESHOLD`; the
/// status reference's "Limits and defaults").
pub const TRANSFORM_FUSE: usize = 5;

/// How long a settled run gives its ring's segments to read drained
/// ([`ManualBackend::ring_unretired`]): a stuck page never does.
const RING_RETIRE_WAIT: std::time::Duration = std::time::Duration::from_secs(30);

/// One plain 1-1 or 1-1 `JOIN` definition's held keys and expected target,
/// as the engine's contract has them after each settled check.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct DefModel {
    /// The keys it holds.
    held: BTreeSet<String>,
    /// Each held key's target row when it was held; a key that had none
    /// isn't here.
    frozen: Rows,
    /// The target the last check expected.
    last_expected: Rows,
    /// Whether the whole-transform fuse tripped.
    quarantined: bool,
}

impl DefModel {
    /// The target expected once the source reads `rows`, with `raised` the
    /// keys whose row raises (both from [`oracle::sql_oracle_per_row`]).
    ///
    /// A raising key not yet held is held now, keeping the row the last
    /// check expected for it. A held key keeps that row whatever its source
    /// row now reads, until a `TRUNCATE` of the source (`truncated`) clears
    /// the target, its held keys' rows with it; the keys stay held. Every
    /// other key is `rows`' own. Once the fuse trips, the target expected at
    /// the trip holds.
    pub fn step(&mut self, rows: Rows, raised: BTreeSet<String>, truncated: bool) -> Rows {
        if self.quarantined {
            return self.last_expected.clone();
        }
        if truncated {
            self.frozen.clear();
            self.last_expected.clear();
        }
        for key in raised {
            if self.held.insert(key.clone())
                && let Some(row) = self.last_expected.get(&key)
            {
                self.frozen.insert(key, row.clone());
            }
        }
        let mut expected: Rows = rows
            .into_iter()
            .filter(|(key, _)| !self.held.contains(key))
            .collect();
        expected.extend(self.frozen.clone());
        self.quarantined = self.held.len() >= TRANSFORM_FUSE;
        self.last_expected = expected.clone();
        expected
    }

    /// What the definition should report about its held keys, every one a
    /// key of `table`, its `FROM` table.
    pub fn expectation(&self, table: &str) -> HeldExpectation {
        HeldExpectation::new(self.quarantined, &self.held, table)
    }

    pub fn is_quarantined(&self) -> bool {
        self.quarantined
    }

    pub fn held(&self) -> &BTreeSet<String> {
        &self.held
    }
}

/// One plain aggregate (group basis) or `JOIN` aggregate definition's held
/// keys, as the engine's contract has them after each settled check
/// (`docs/transforms.md#held-keys`, "Aggregate" and "Aggregate over
/// `JOIN`"): a held key's changes are skipped, so its last applied
/// contribution stays in the group (or, over a `JOIN`, the side's cell) it
/// was in, and every other key keeps applying. A `JOIN`'s other side keeps
/// applying against it. The model tracks which row of each source table
/// each key contributes; the run aggregates those rows
/// ([`oracle::group_sql_oracle_over`], [`oracle::join_sql_oracle_over`]) for
/// the expected target, `E`.
///
/// Whole-group rewrites (another key's release, a page's `Recompute`, the
/// `MIN`/`MAX` probe, partition correction, a backfill, a rebuild) count a
/// held key's live row instead. The held-key programs reach none of them:
/// they release nothing, request nothing, draw no partitions, and draw no
/// `MIN`/`MAX` field, which [`GroupModel::step`] asserts.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct GroupModel<E = Rows> {
    /// Each source table's held keys and contributions, by bare name.
    sides: BTreeMap<String, SideModel>,
    /// The target the last check expected.
    last_expected: E,
    /// Whether the whole-transform fuse tripped.
    quarantined: bool,
}

/// One source table's share of a [`GroupModel`].
#[derive(Debug, Clone, Default, PartialEq)]
struct SideModel {
    /// The keys it holds.
    held: BTreeSet<String>,
    /// Each held key's source row (`row_to_json` text) when it was held,
    /// its contribution since; a key that had none isn't here.
    frozen: BTreeMap<String, String>,
    /// The source rows the last check read.
    last_images: BTreeMap<String, String>,
}

/// What one check read of one source table of a [`GroupModel`].
#[derive(Debug, Clone, PartialEq)]
pub struct SideRead {
    /// The table, by bare name.
    pub table: String,
    /// Its rows, `row_to_json` text by primary key.
    pub images: BTreeMap<String, String>,
    /// The keys whose row alone raises.
    pub raised: BTreeSet<String>,
    /// Whether the op before the check truncated it.
    pub truncated: bool,
}

impl SideModel {
    fn step(&mut self, read: SideRead) -> Vec<String> {
        if read.truncated {
            self.frozen.clear();
        }
        for key in read.raised {
            if self.held.insert(key.clone())
                && let Some(image) = self.last_images.get(&key)
            {
                self.frozen.insert(key, image.clone());
            }
        }
        let mut contributing: Vec<String> = read
            .images
            .iter()
            .filter(|(key, _)| !self.held.contains(*key))
            .map(|(_, image)| image.clone())
            .collect();
        contributing.extend(self.frozen.values().cloned());
        self.last_images = read.images;
        contributing
    }
}

impl<E: Clone> GroupModel<E> {
    /// The source rows a plain aggregate's target should aggregate once its
    /// source reads `images`: [`GroupModel::step_sides`] over the one table.
    pub fn step(
        &mut self,
        def: &trellis::dev::defs::ast::TransformDef,
        images: BTreeMap<String, String>,
        raised: BTreeSet<String>,
        truncated: bool,
    ) -> Option<Vec<String>> {
        let read = SideRead {
            table: def.source.clone(),
            images,
            raised,
            truncated,
        };
        self.step_sides(def, vec![read])
            .map(|mut sides| sides.remove(&def.source).unwrap_or_default())
    }

    /// The rows of each table in `reads` the target should aggregate, by
    /// table, or `None` once the fuse tripped before this check: the target
    /// then holds [`GroupModel::last_expected`].
    ///
    /// A raising key not yet held is held now, contributing the row the
    /// last check read for it (nothing if it had none). A held key keeps
    /// that contribution whatever its source row now reads, until a
    /// `TRUNCATE` of its table clears that table's contributions, its held
    /// keys' with them; the keys stay held. Every other key contributes its
    /// row in the read. The keys held over every table count toward the
    /// fuse. Pass the expected target to [`GroupModel::record`] before the
    /// next step.
    pub fn step_sides(
        &mut self,
        def: &trellis::dev::defs::ast::TransformDef,
        reads: Vec<SideRead>,
    ) -> Option<BTreeMap<String, Vec<String>>> {
        if self.quarantined {
            return None;
        }
        let contributing: BTreeMap<String, Vec<String>> = reads
            .into_iter()
            .map(|read| {
                let table = read.table.clone();
                let rows = self.sides.entry(table.clone()).or_default().step(read);
                (table, rows)
            })
            .collect();
        let held = self.held_count();
        assert!(
            held == 0 || !reads_an_extreme(def),
            "{:?} holds a key and has a MIN/MAX field, whose probe counts a held key's \
             live row: the group-basis held-key model doesn't cover it",
            def.target
        );
        self.quarantined = held >= TRANSFORM_FUSE;
        Some(contributing)
    }

    /// Records the target this check expected.
    pub fn record(&mut self, expected: E) {
        self.last_expected = expected;
    }

    /// The target the last check expected.
    pub fn last_expected(&self) -> &E {
        &self.last_expected
    }

    /// What the definition should report about its held keys.
    pub fn expectation(&self) -> HeldExpectation {
        HeldExpectation {
            status: status_of(self.quarantined),
            held: self.held(),
        }
    }

    pub fn is_quarantined(&self) -> bool {
        self.quarantined
    }

    /// The keys it holds, each with its table.
    pub fn held(&self) -> BTreeSet<(String, String)> {
        self.sides
            .iter()
            .flat_map(|(table, side)| side.held.iter().map(|key| (table.clone(), key.clone())))
            .collect()
    }

    fn held_count(&self) -> usize {
        self.sides.values().map(|side| side.held.len()).sum()
    }
}

/// Whether any of `def`'s fields calls `MIN` or `MAX`.
fn reads_an_extreme(def: &trellis::dev::defs::ast::TransformDef) -> bool {
    fn calls(expr: &trellis::dev::defs::ast::Expr) -> bool {
        matches!(expr, trellis::dev::defs::ast::Expr::FunctionCall { name, .. }
            if name == "MIN" || name == "MAX")
            || expr.children().into_iter().any(calls)
    }
    def.fields.iter().any(|field| calls(&field.expr))
}

/// A definition's expected status and held keys.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HeldExpectation {
    pub status: &'static str,
    /// Each held key with its table's bare name. A 1-1 `JOIN` charges a
    /// field's failure to the `FROM` row whichever side's change caused it,
    /// so a joined table's key is never held there; a `JOIN` aggregate
    /// holds a key of the side whose partial raised.
    pub held: BTreeSet<(String, String)>,
}

fn status_of(quarantined: bool) -> &'static str {
    if quarantined { "quarantined" } else { "live" }
}

impl HeldExpectation {
    fn new(quarantined: bool, held: &BTreeSet<String>, table: &str) -> Self {
        HeldExpectation {
            status: status_of(quarantined),
            held: held
                .iter()
                .map(|key| (table.to_string(), key.clone()))
                .collect(),
        }
    }

    /// Whether `reported` says exactly this: the status, `held_keys.count`,
    /// and the keys `sample_quarantined` lists, each with its table.
    pub fn matches(&self, reported: &HeldKeyReport) -> bool {
        let reported_held: BTreeSet<(String, String)> = reported
            .held
            .iter()
            .map(|(table, key)| {
                (
                    table.rsplit('.').next().unwrap_or(table).to_string(),
                    key.clone(),
                )
            })
            .collect();
        reported.status == self.status
            && reported.count == self.held.len() as u64
            && reported_held == self.held
    }
}

impl fmt::Display for HeldExpectation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}, held keys {:?}", self.status, self.held)
    }
}

/// What a held-key run reached, for its coverage.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct HeldKeySummary {
    /// Keys held at the end, summed over the definitions.
    pub held: usize,
    /// Definitions the fuse quarantined.
    pub quarantined: usize,
    /// Definitions paused because their share of a page failed alone
    /// (T0247): the isolation draw's.
    pub paused_alone: usize,
}

/// Installs `program`, then applies each op and, once the engine settles
/// around its held keys, checks every target against the held-key model and
/// every definition's reported held keys against it. Sequential, like
/// [`super::run_convergence`]; a program with deferred installs, restarts or
/// scale-outs is a generator bug here. Once the last op settled, nothing
/// may keep the ring from retiring
/// ([`ManualBackend::ring_unretired`]).
pub async fn run_convergence_with_held_keys(
    backend: &mut ManualBackend,
    pool: &Pool,
    program: &Program,
) -> Result<HeldKeySummary, RunError> {
    run(backend, pool, program, None).await
}

/// [`run_convergence_with_held_keys`] over an isolation case
/// ([`crate::generate::isolation`]): the definitions are installed, then
/// the target-side refusal the draw names, then the ops run. Until the
/// pair, `iso_d` is held to the oracle like every definition. From the
/// pair on, the #2130 invariant: `iso_d` is paused with T0247, naming the
/// page's SQLSTATE and both of the pair's keys, and its target holds what
/// it had before the pair, while every other definition, `iso_s` over the
/// same rows included, keeps converging and none is paused; and once the
/// last op settled the ring retires. `iso_d` is the one target the run
/// excuses from the oracle, so it is where "status tells the truth" bites
/// ([`RunError::StatusLies`]): it may not report `live` while inexact.
pub async fn run_convergence_with_isolation(
    backend: &mut ManualBackend,
    pool: &Pool,
    case: &IsolationCase,
) -> Result<HeldKeySummary, RunError> {
    run(backend, pool, &case.program, Some(&case.draw)).await
}

async fn run(
    backend: &mut ManualBackend,
    pool: &Pool,
    program: &Program,
    isolation: Option<&IsolationDraw>,
) -> Result<HeldKeySummary, RunError> {
    assert!(
        program.def_install_after_op.iter().all(|&at| at == 0)
            && program.restart_after_ops.is_empty()
            && program.scale_out_after_ops.is_empty(),
        "the held-key run installs every definition up front and never restarts"
    );
    backend.set_held_keys(HeldKeys::Settle);
    backend
        .install(program)
        .await
        .map_err(|e| RunError::Install(format!("{e:?}")))?;
    if let Some(draw) = isolation {
        for ddl in draw
            .kind
            .target_ddl(&backend.qualified_target(isolation::FAILING))
        {
            backend
                .execute_admin(&ddl)
                .await
                .map_err(|e| RunError::Install(format!("{ddl}: {e:?}")))?;
        }
    }
    let mut models: BTreeMap<String, DefModel> = BTreeMap::new();
    let mut group_models: BTreeMap<String, GroupModel> = BTreeMap::new();
    let mut join_models: BTreeMap<String, GroupModel<oracle::JoinExpected>> = BTreeMap::new();
    // `iso_d`'s target as the last check before the pair read it.
    let mut before_pair: Option<Rows> = None;
    let mut paused_alone = 0;

    for (op_index, op) in program.ops.iter().enumerate() {
        apply_and_check_outcome(backend, op_index, op, false).await?;
        backend
            .quiesce()
            .await
            .map_err(|e| RunError::Quiesce(format!("{e:?}")))?;
        // From the pair on, `iso_d` is the isolation's to judge.
        let excused = |target: &str| {
            isolation.is_some_and(|draw| op_index >= draw.pair_op && target == isolation::FAILING)
        };
        let states = backend
            .definition_states(&program.defs)
            .await
            .map_err(|e| RunError::Snapshot(format!("definition states: {e:?}")))?;
        let judged: Vec<DefinitionState> = states
            .iter()
            .filter(|state| !excused(&state.target))
            .cloned()
            .collect();
        check_no_unexpected_pause(op_index, &judged, allowance(RunKind::HeldKeys, program))?;
        let snapshot = backend
            .snapshot()
            .await
            .map_err(|e| RunError::Snapshot(format!("{e:?}")))?;

        let mut diverged = Vec::new();
        for def in &program.defs {
            let source = source_table(program, &program.defs, &def.source)
                .unwrap_or_else(|| panic!("{:?} reads no table of the program", def.target));
            let source_columns: HashMap<String, ValueType> = source
                .columns
                .iter()
                .map(|c| (c.name.clone(), c.value_type))
                .collect();
            let target = snapshot.get(&def.target).ok_or_else(|| {
                RunError::Snapshot(format!("target {:?} missing from snapshot", def.target))
            })?;
            let modelled = matches!(
                def.key_space,
                KeySpace::OneToOne | KeySpace::JoinOneToOne(_)
            ) && def.source_key.is_none();
            let grouped =
                matches!(def.key_space, KeySpace::Aggregate { .. }) && def.source_key.is_none();
            let joined = matches!(def.key_space, KeySpace::Join(_)) && def.source_key.is_none();
            let report = if joined && !excused(&def.target) {
                let pk_column = |table: &str| {
                    source_table(program, &program.defs, table)
                        .unwrap_or_else(|| panic!("{table:?} is no table of the program"))
                        .pk_col
                        .clone()
                };
                let sides = oracle::join_side_images(pool, def, &pk_column)
                    .await
                    .map_err(|e| RunError::Oracle(format!("{e:?}")))?;
                let mut reads = Vec::new();
                for (table, images) in sides {
                    let raised = oracle::join_side_raised_keys(pool, def, &table, &images)
                        .await
                        .map_err(|e| RunError::Oracle(format!("{e:?}")))?;
                    let truncated = matches!(op, Op::Truncate { table: t, .. } if *t == table);
                    reads.push(SideRead {
                        table,
                        images,
                        raised,
                        truncated,
                    });
                }
                let model = join_models.entry(def.target.clone()).or_default();
                let expected = match model.step_sides(def, reads) {
                    Some(contributing) => oracle::join_sql_oracle_over(pool, def, &contributing)
                        .await
                        .map_err(|e| RunError::Oracle(format!("{e:?}")))?,
                    None => model.last_expected().clone(),
                };
                model.record(expected.clone());
                oracle::compare_join(program, def, target, &expected)
            } else if grouped && !excused(&def.target) {
                let images = oracle::source_row_images(pool, def, &source.pk_col)
                    .await
                    .map_err(|e| RunError::Oracle(format!("{e:?}")))?;
                let raised = oracle::group_raised_keys(pool, def, &images)
                    .await
                    .map_err(|e| RunError::Oracle(format!("{e:?}")))?;
                let truncated = matches!(op, Op::Truncate { table, .. } if *table == def.source);
                let model = group_models.entry(def.target.clone()).or_default();
                let expected = match model.step(def, images, raised, truncated) {
                    Some(contributing) => {
                        let contributing: Vec<&str> =
                            contributing.iter().map(String::as_str).collect();
                        oracle::group_sql_oracle_over(pool, def, &contributing)
                            .await
                            .map_err(|e| RunError::Oracle(format!("{e:?}")))?
                    }
                    None => model.last_expected().clone(),
                };
                model.record(expected.clone());
                let target = oracle::target_fields(target, &source.pk_col);
                oracle::compare(program, def, &source_columns, &target, &expected)
            } else if modelled && !excused(&def.target) {
                let join = matches!(def.key_space, KeySpace::JoinOneToOne(_));
                let (rows, raised) = if join {
                    oracle::join_one_to_one_sql_oracle_per_row(pool, def, &source.pk_col).await
                } else {
                    oracle::sql_oracle_per_row(pool, def, &source.pk_col).await
                }
                .map_err(|e| RunError::Oracle(format!("{e:?}")))?;
                // Only a truncate of the `FROM` table clears held rows: one of
                // a joined table rebuilds around them.
                let truncated = matches!(op, Op::Truncate { table, .. } if *table == def.source);
                let expected = models
                    .entry(def.target.clone())
                    .or_default()
                    .step(rows, raised, truncated);
                let target = oracle::target_fields(target, &source.pk_col);
                if join {
                    oracle::compare_join_one_to_one(program, def, &target, &expected)
                } else {
                    oracle::compare(program, def, &source_columns, &target, &expected)
                }
            } else {
                oracle::check_over(
                    pool,
                    program,
                    &program.defs,
                    def,
                    &source.pk_col,
                    &source_columns,
                    target,
                )
                .await
                .map_err(|e| RunError::Oracle(format!("{e:?}")))?
            };
            if excused(&def.target) {
                let draw = isolation.expect("only an isolation run excuses a target");
                let state = states
                    .iter()
                    .find(|state| state.target == def.target)
                    .expect("a state per definition");
                if let Some(lie) =
                    super::status_lies(std::slice::from_ref(state), |_| report.diverged()).pop()
                {
                    return Err(RunError::StatusLies {
                        op_index,
                        state: lie.clone(),
                    });
                }
                let problem = isolation_problem(draw, state, target, before_pair.as_ref());
                if let Some(problem) = problem {
                    return Err(RunError::Isolation {
                        op_index,
                        target: def.target.clone(),
                        problem,
                        program: format!("{program:#?}"),
                    });
                }
                continue;
            }
            if isolation.is_some_and(|draw| op_index + 1 == draw.pair_op)
                && def.target == isolation::FAILING
            {
                before_pair = Some(target.clone());
            }
            if report.diverged() {
                diverged.push((def.target.clone(), report));
            }
        }
        if let Some(divergence) = Divergence::from_checked(op_index, diverged, states) {
            return Err(RunError::Diverged(divergence));
        }

        for def in &program.defs {
            if excused(&def.target) {
                continue;
            }
            let expected = models
                .get(&def.target)
                .map(|model| model.expectation(&def.source))
                .or_else(|| group_models.get(&def.target).map(GroupModel::expectation))
                .or_else(|| join_models.get(&def.target).map(GroupModel::expectation))
                .unwrap_or(HeldExpectation {
                    status: "live",
                    held: BTreeSet::new(),
                });
            let reported = backend
                .held_key_report(&def.target)
                .await
                .map_err(|e| RunError::Snapshot(format!("held keys of {}: {e:?}", def.target)))?;
            if !expected.matches(&reported) {
                return Err(RunError::HeldKeys {
                    op_index,
                    target: def.target.clone(),
                    expected: expected.to_string(),
                    reported: format!(
                        "{}, held_keys.count {}, sample_quarantined {:?}",
                        reported.status, reported.count, reported.held
                    ),
                    program: format!("{program:#?}"),
                });
            }
        }
        if isolation.is_some_and(|draw| op_index == draw.pair_op) {
            paused_alone += 1;
        }
    }

    if let Some(unretired) = backend
        .ring_unretired(RING_RETIRE_WAIT)
        .await
        .map_err(|e| RunError::Snapshot(format!("ring: {e:?}")))?
    {
        return Err(RunError::Isolation {
            op_index: program.ops.len().saturating_sub(1),
            target: "<ring>".to_string(),
            problem: format!("the ring didn't retire once the run settled: {unretired}"),
            program: format!("{program:#?}"),
        });
    }

    Ok(HeldKeySummary {
        held: models.values().map(|m| m.held().len()).sum::<usize>()
            + group_models.values().map(|m| m.held().len()).sum::<usize>()
            + join_models.values().map(|m| m.held().len()).sum::<usize>(),
        quarantined: models.values().filter(|m| m.is_quarantined()).count()
            + group_models.values().filter(|m| m.is_quarantined()).count()
            + join_models.values().filter(|m| m.is_quarantined()).count(),
        paused_alone,
    })
}

/// What's wrong with `iso_d` at a check from the pair on, or `None`: it must
/// be paused, with a T0247 reason naming the page's SQLSTATE and both of
/// the pair's keys, and its `target` must still read `before_pair`.
fn isolation_problem(
    draw: &IsolationDraw,
    state: &DefinitionState,
    target: &BTreeMap<String, BTreeMap<String, Option<String>>>,
    before_pair: Option<&Rows>,
) -> Option<String> {
    if state.status != "paused" || state.reported != "paused" {
        return Some(format!(
            "expected paused (T0247), found {state}; the {:?} pair should have paused it",
            draw.kind
        ));
    }
    let reason = state.reason.as_deref().unwrap_or("");
    let mut wants = vec![
        "T0247".to_string(),
        draw.kind.sqlstate().to_string(),
        format!("'{}'", isolation::FAILING),
    ];
    wants.extend(draw.pair_keys.iter().map(|key| format!("key={key}")));
    let missing: Vec<&String> = wants
        .iter()
        .filter(|want| !reason.contains(*want))
        .collect();
    if !missing.is_empty() {
        return Some(format!("its pause reason lacks {missing:?}: {reason:?}"));
    }
    match before_pair {
        Some(before) if before != target => Some(format!(
            "its target moved after the pause: before the pair {before:?}, now {target:?}"
        )),
        Some(_) => None,
        None => Some("no check read its target before the pair".to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(value: &str) -> BTreeMap<String, Option<String>> {
        BTreeMap::from([("derived".to_string(), Some(value.to_string()))])
    }

    fn rows(entries: &[(&str, &str)]) -> Rows {
        entries
            .iter()
            .map(|(key, value)| (key.to_string(), row(value)))
            .collect()
    }

    fn keys(keys: &[&str]) -> BTreeSet<String> {
        keys.iter().map(|k| k.to_string()).collect()
    }

    fn held(table: &str, keys: &[&str]) -> BTreeSet<(String, String)> {
        keys.iter()
            .map(|k| (table.to_string(), k.to_string()))
            .collect()
    }

    /// Both models' expectation, one way: a plain 1-1's names its table.
    trait ExpectationOf {
        fn expectation_of(&self, table: &str) -> HeldExpectation;
    }

    impl ExpectationOf for DefModel {
        fn expectation_of(&self, table: &str) -> HeldExpectation {
            self.expectation(table)
        }
    }

    impl ExpectationOf for GroupModel {
        fn expectation_of(&self, _: &str) -> HeldExpectation {
            self.expectation()
        }
    }

    #[test]
    fn a_key_that_raises_on_insert_is_held_with_no_row() {
        let mut model = DefModel::default();
        assert_eq!(
            model.step(rows(&[("1", "a")]), keys(&["2"]), false),
            rows(&[("1", "a")])
        );
        assert_eq!(model.expectation_of("t0").held, held("t0", &["2"]));
        assert_eq!(model.expectation_of("t0").status, "live");
    }

    #[test]
    fn a_key_that_raises_on_update_keeps_its_row_through_later_changes() {
        let mut model = DefModel::default();
        model.step(rows(&[("1", "a"), ("2", "b")]), keys(&[]), false);
        assert_eq!(
            model.step(rows(&[("1", "a")]), keys(&["2"]), false),
            rows(&[("1", "a"), ("2", "b")])
        );
        // Fixed at the source, then deleted: still held, still the old row.
        assert_eq!(
            model.step(rows(&[("1", "a"), ("2", "c")]), keys(&[]), false),
            rows(&[("1", "a"), ("2", "b")])
        );
        assert_eq!(
            model.step(rows(&[("1", "a")]), keys(&[]), false),
            rows(&[("1", "a"), ("2", "b")])
        );
        assert_eq!(model.expectation_of("t0").held, held("t0", &["2"]));
        // A truncate clears the held key's row; the key stays held, and a
        // row written for it since stays out.
        assert_eq!(model.step(rows(&[]), keys(&[]), true), rows(&[]));
        assert_eq!(model.step(rows(&[("2", "d")]), keys(&[]), false), rows(&[]));
        assert_eq!(model.expectation_of("t0").held, held("t0", &["2"]));
    }

    #[test]
    fn the_fuse_trips_at_its_threshold_and_freezes_the_target() {
        let mut model = DefModel::default();
        model.step(rows(&[("9", "z")]), keys(&["1", "2", "3", "4"]), false);
        assert!(!model.is_quarantined());
        let at_trip = model.step(rows(&[("9", "z")]), keys(&["1", "2", "3", "4", "5"]), false);
        assert!(model.is_quarantined());
        assert_eq!(model.expectation_of("t0").status, "quarantined");
        assert_eq!(at_trip, rows(&[("9", "z")]));
        // Nothing applies once quarantined, and no further key is held.
        assert_eq!(
            model.step(rows(&[("9", "y"), ("7", "x")]), keys(&["6"]), false),
            at_trip
        );
        assert_eq!(model.held().len(), TRANSFORM_FUSE);
    }

    fn images(entries: &[(&str, &str)]) -> BTreeMap<String, String> {
        entries
            .iter()
            .map(|(key, image)| (key.to_string(), image.to_string()))
            .collect()
    }

    fn aggregate(fields: &[&str]) -> trellis::dev::defs::ast::TransformDef {
        let text = format!(
            "TRANSFORM g FROM t0 GROUP BY c6 SELECT c6 AS c6, {}",
            fields.join(", ")
        );
        trellis::dev::defs::parse(&text).unwrap_or_else(|e| panic!("{text}: {e:?}"))
    }

    #[test]
    fn a_held_group_key_contributes_its_row_from_the_check_before_its_hold() {
        let def = aggregate(&["SUM(c1) AS s"]);
        let mut model = GroupModel::<Rows>::default();
        let contributing = |model: &mut GroupModel, now, raised, truncated| {
            let mut rows = model
                .step(&def, images(now), keys(raised), truncated)
                .expect("live");
            rows.sort();
            rows
        };
        // Key 2 raises on insert: held, contributing nothing.
        assert_eq!(
            contributing(&mut model, &[("1", "a"), ("2", "b!")], &["2"], false),
            ["a"]
        );
        // Key 1 raises on update: its row from the last check stays, through
        // a fix and a delete; key 2's later rows stay out.
        assert_eq!(
            contributing(&mut model, &[("1", "a!"), ("2", "b")], &["1"], false),
            ["a"]
        );
        assert_eq!(
            contributing(&mut model, &[("3", "c")], &[], false),
            ["a", "c"]
        );
        assert_eq!(model.expectation_of("t0").held, held("t0", &["1", "2"]));
        // A truncate clears the held rows; the keys stay held.
        assert_eq!(
            contributing(&mut model, &[], &[], true),
            Vec::<String>::new()
        );
        assert_eq!(
            contributing(&mut model, &[("1", "a2"), ("4", "d")], &[], false),
            ["d"]
        );
        assert_eq!(model.expectation_of("t0").status, "live");
    }

    #[test]
    fn a_group_targets_fuse_freezes_it_at_the_trip() {
        let def = aggregate(&["COUNT(*) AS n"]);
        let mut model = GroupModel::<Rows>::default();
        let raised = ["1", "2", "3", "4", "5"];
        let now: Vec<(&str, &str)> = raised.iter().map(|k| (*k, "x")).collect();
        assert_eq!(
            model.step(&def, images(&now), keys(&raised), false),
            Some(Vec::new())
        );
        assert!(model.is_quarantined());
        model.record(rows(&[("g", "0")]));
        assert_eq!(model.step(&def, images(&[]), keys(&["6"]), false), None);
        assert_eq!(model.last_expected(), &rows(&[("g", "0")]));
        assert_eq!(model.held().len(), TRANSFORM_FUSE);
    }

    fn read(table: &str, now: &[(&str, &str)], raised: &[&str], truncated: bool) -> SideRead {
        SideRead {
            table: table.to_string(),
            images: images(now),
            raised: keys(raised),
            truncated,
        }
    }

    #[test]
    fn a_join_aggregates_sides_hold_apart_and_share_the_fuse() {
        let def = trellis::dev::defs::parse(
            "TRANSFORM j FROM ja JOIN jb ON ja.k = jb.k GROUP BY jb.gb \
             SELECT jb.gb AS gb, COUNT(*) AS n",
        )
        .expect("parses");
        let mut model = GroupModel::<Rows>::default();
        let step = |model: &mut GroupModel, a, b| {
            model
                .step_sides(&def, vec![a, b])
                .map(|sides| sides.into_values().collect::<Vec<_>>())
        };
        step(
            &mut model,
            read("ja", &[("1", "a1")], &[], false),
            read("jb", &[("1", "b1")], &[], false),
        );
        // Key 1 of each side raises: each keeps its row from the check
        // before, through a later fix.
        assert_eq!(
            step(
                &mut model,
                read("ja", &[("1", "a1!")], &["1"], false),
                read("jb", &[("1", "b1!")], &["1"], false),
            ),
            Some(vec![vec!["a1".to_string()], vec!["b1".to_string()]])
        );
        // A truncate of `jb` clears its held row and leaves `ja`'s.
        assert_eq!(
            step(
                &mut model,
                read("ja", &[("1", "a1"), ("2", "a2")], &[], false),
                read("jb", &[("1", "b1")], &[], true),
            ),
            Some(vec![vec!["a2".to_string(), "a1".to_string()], Vec::new()])
        );
        assert_eq!(
            model.expectation().held,
            &held("ja", &["1"]) | &held("jb", &["1"])
        );
        // Three more keys over both sides make five: the fuse trips.
        step(
            &mut model,
            read("ja", &[("2", "a2!"), ("3", "a3!")], &["2", "3"], false),
            read("jb", &[("2", "b2!")], &["2"], false),
        );
        assert!(model.is_quarantined());
        assert_eq!(model.held().len(), TRANSFORM_FUSE);
    }

    #[test]
    #[should_panic(expected = "MIN/MAX")]
    fn a_held_key_of_a_group_target_with_an_extreme_is_out_of_the_model() {
        let def = aggregate(&["MAX(c1) AS m"]);
        GroupModel::<Rows>::default().step(&def, images(&[("1", "a")]), keys(&["1"]), false);
    }

    #[test]
    fn a_held_key_of_another_table_fails_the_expectation() {
        let expected = HeldExpectation {
            status: "live",
            held: held("ja", &["1"]),
        };
        let report = |held: &[(&str, &str)]| HeldKeyReport {
            status: "live".to_string(),
            count: held.len() as u64,
            held: held
                .iter()
                .map(|(t, k)| (t.to_string(), k.to_string()))
                .collect(),
        };
        assert!(expected.matches(&report(&[("public.ja", "1")])));
        assert!(!expected.matches(&report(&[("public.jb", "1")])));
        assert!(!expected.matches(&report(&[("public.ja", "1"), ("public.jb", "1")])));
    }
}
