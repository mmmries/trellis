//! The concurrent tier's runner: a [`ConcurrentPlan`]'s lanes
//! issued from separate tasks, each on its own connection, against a
//! multi-worker engine.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use tokio::sync::watch;
use tokio::task::JoinSet;
use trellis::dev::defs::ast::TransformDef;
use trellis::dev::pool::Pool;

use super::pause::RunKind;
use super::{Outcome, RunError, check_op_outcome, quiesce_snapshot_and_check};
use crate::backend::{ConcurrentBackend, DrainAudit, HeldPrepared, OpApplier};
use crate::invariant::{self, InRunInvariant, SampleStats};
use crate::model::{BurstAction, ConcurrentPlan, Op, Program, RingStall, TimedStall, TxnWrap};

/// What [`run_convergence_concurrent`] reports alongside [`Outcome::Ran`]:
/// how the engine actually sealed and claimed the run's batches, and what
/// the in-run invariant's samples did.
#[derive(Debug)]
pub struct ConcurrentRun {
    pub outcome: Outcome,
    pub drain: DrainAudit,
    pub invariant: SampleStats,
    /// How many times a drawn transaction (#2181) was rolled back and run
    /// again after a serialization failure or deadlock.
    pub txn_retries: u64,
    /// How many of the burst actions started while a transaction of the
    /// suite was in `pg_prepared_xacts` (#2181 2d): a real overlap of an
    /// action with an in-doubt transaction, counted by reading the view as
    /// the action starts, not drawn.
    pub in_doubt_actions: u64,
}

/// Installs `program`, then runs `plan`'s bursts one after another. Within a
/// burst, each lane is one spawned task applying its ops in order on its own
/// [`OpApplier`], concurrently with the other lanes, and checking each op's
/// outcome against [`Op::expect`] as [`super::run_convergence`] does. Once
/// every lane has finished, the engine is quiesced and every definition
/// installed so far is checked against the oracle, once per burst.
///
/// While the lanes run, this task takes the burst's operator actions
/// ([`crate::model::Burst::actions`]) in order, each once
/// its [`crate::model::TimedAction::after`] count of the burst's ops has been
/// applied, through [`ConcurrentBackend::act`]. A definition deferred by
/// [`Program::def_install_after_op`] is installed by the plan's
/// [`BurstAction::Install`] rather than up front.
///
/// Like [`super::run_convergence_bursty`], a divergence is only localized to
/// its burst: [`super::Divergence::op_index`] is the burst's highest op
/// index. Unlike it, the order the burst's ops committed in isn't known
/// either, since lanes race. See `tests/concurrent_convergence.rs`'s
/// shrink-trust convention before treating a shrunk case as minimal.
///
/// The drain audit ([`ConcurrentBackend::start_drain_audit`]) is on for the
/// whole run, and its counts come back with the outcome. With
/// [`ConcurrentPlan::settle_after_install`], the first burst waits for every
/// definition installed up front to settle.
///
/// With a [`ConcurrentPlan::steady_load`], the engine's pages and build
/// chunks stall at their entry-lock step for the whole run, and once an
/// action starts a build ([`BurstAction::starts_build`]) each lane waits
/// its pace after every op for the rest of the burst; from the burst's
/// start, with [`crate::model::SteadyLoad::pace_from_start`].
///
/// # Panics
///
/// If `plan` doesn't cover `program.ops` exactly once, a lane isn't in
/// program order, or the plan's install actions aren't exactly the
/// program's deferred definitions: each is a generator bug
/// (`crate::generate::concurrent_plan` builds every plan).
pub async fn run_convergence_concurrent<B: ConcurrentBackend>(
    backend: &mut B,
    pool: &Pool,
    program: &Program,
    plan: &ConcurrentPlan,
) -> Result<ConcurrentRun, RunError> {
    run_convergence_concurrent_sampled(backend, pool, program, plan, None).await
}

/// [`run_convergence_concurrent`], and with `invariant`, the in-run
/// hidden-state invariant ([`crate::invariant`]) of every 1-1 `JOIN`
/// definition installed so far: sampled through `pool` while each burst's
/// lanes and actions run, a round of every such definition every
/// [`InRunInvariant::interval`], and once more after the burst settles and
/// its oracle check passes. A sample that breaks it is
/// [`RunError::InRunInvariant`], reported ahead of any error the burst's lanes
/// or actions hit. The sampler draws nothing, so the plan is the same with or
/// without it.
pub async fn run_convergence_concurrent_sampled<B: ConcurrentBackend>(
    backend: &mut B,
    pool: &Pool,
    program: &Program,
    plan: &ConcurrentPlan,
    invariant: Option<InRunInvariant>,
) -> Result<ConcurrentRun, RunError> {
    let _exclusive = InterleaveExclusive::acquire();
    let mut stats = SampleStats::default();
    let mut covered: Vec<usize> = plan.bursts.iter().flat_map(|b| b.ops()).collect();
    covered.sort_unstable();
    assert!(
        covered.iter().copied().eq(0..program.ops.len()),
        "run_convergence_concurrent: the plan must issue every op exactly once — a generator bug"
    );
    assert!(
        plan.bursts
            .iter()
            .flat_map(|b| &b.lanes)
            .all(|lane| lane.is_sorted()),
        "run_convergence_concurrent: every lane must be in program order — a generator bug"
    );
    let mut installs: Vec<usize> = plan
        .bursts
        .iter()
        .flat_map(|b| &b.actions)
        .filter_map(|a| match a.action {
            BurstAction::Install { def } => Some(def),
            _ => None,
        })
        .collect();
    installs.sort_unstable();
    let deferred: Vec<usize> = (0..program.defs.len())
        .filter(|&def| program.def_install_after_op[def] != 0)
        .collect();
    assert_eq!(
        installs, deferred,
        "run_convergence_concurrent: the plan must install each deferred definition once — a \
         generator bug"
    );
    let timing_enabled = std::env::var_os("GENERATIVE_COST_TIMING").is_some();
    let txn_at = txn_starts(plan);
    let txn_retries = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let max_txn_retries = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let mut in_doubt_actions = 0u64;

    let mut installed: Vec<TransformDef> = program
        .defs
        .iter()
        .zip(&program.def_install_after_op)
        .filter(|(_, at)| **at == 0)
        .map(|(def, _)| def.clone())
        .collect();
    backend.set_wiring(&plan.wiring);
    backend
        .expect(&with_defined(
            program,
            plan.bursts
                .iter()
                .flat_map(|b| &b.actions)
                .map(|a| &a.action),
        ))
        .map_err(|e| RunError::Install(format!("{e:?}")))?;
    backend
        .install(&Program {
            tables: program.tables.clone(),
            defs: installed.clone(),
            def_install_after_op: vec![0; installed.len()],
            ops: Vec::new(),
            restart_after_ops: Vec::new(),
            scale_out_after_ops: Vec::new(),
        })
        .await
        .map_err(|e| RunError::Install(format!("{e:?}")))?;
    backend
        .start_drain_audit()
        .await
        .map_err(|e| RunError::Install(format!("drain audit: {e:?}")))?;
    if plan.settle_after_install {
        backend
            .quiesce()
            .await
            .map_err(|e| RunError::Quiesce(format!("after install: {e:?}")))?;
    }

    // The plan's steady load's stall, if any, holds for the whole run, and
    // is cleared when the run ends, however it ends.
    let _stall = plan
        .steady_load
        .map(|load| StallGuard::set(load.stall, load.group_lock_stall));
    let _commit_stall = plan.commit_stall.map(CommitStallGuard::set);
    let pace = plan.steady_load.map(|load| load.pace);
    let paced_from_start = plan.steady_load.is_some_and(|load| load.pace_from_start);

    let lane_count = plan.bursts.iter().map(|b| b.lanes.len()).max().unwrap_or(0);
    let mut appliers = Vec::with_capacity(lane_count);
    for _ in 0..lane_count {
        appliers.push(Some(backend.applier().await.map_err(|e| {
            RunError::Install(format!("open a lane's connection: {e:?}"))
        })?));
    }

    for (index, burst) in plan.bursts.iter().enumerate() {
        let Some(last_op) = burst.last_op() else {
            continue;
        };
        backend
            .begin_burst(index)
            .await
            .map_err(|e| RunError::Quiesce(format!("drain audit: {e:?}")))?;

        // How many of the burst's ops the lanes have applied so far, which
        // is what an action waits on. A lane that stops at a failed op
        // counts the rest of its ops as applied, so no action waits forever.
        let progress = Arc::new(watch::channel(0usize).0);
        // Set once the burst's actions have all fired, which releases the
        // prepared transactions its lanes hold.
        let actions_fired = Arc::new(watch::channel(false).0);
        // Set once one of the burst's actions starts a build (or from the
        // start, for a load paced from it): from then on, under a steady
        // load, the lanes keep to its pace.
        let building = Arc::new(AtomicBool::new(paced_from_start));
        // Set once the burst's lanes have all finished, which ends its
        // stalls (each after its own hold).
        let lanes_done = Arc::new(watch::channel(false).0);
        // Set once the burst's quiesce returned and its other stalls ended:
        // an unrelated-transaction stall, still open, then checks retire.
        let settled = Arc::new(watch::channel(false).0);
        let _held_page = plan
            .stalls
            .iter()
            .any(|s| s.burst == index && s.stall == RingStall::HeldPage)
            .then_some(HeldPageGuard);
        let mut stalls = JoinSet::new();
        let mut unrelated = JoinSet::new();
        for timed in plan.stalls.iter().filter(|s| s.burst == index) {
            let (set, settled) = if timed.stall.holds_until_settled() {
                (&mut unrelated, Some(settled.subscribe()))
            } else {
                (&mut stalls, None)
            };
            set.spawn(hold_stall(
                timed.clone(),
                pool.clone(),
                progress.subscribe(),
                lanes_done.subscribe(),
                settled,
            ));
        }
        let mut tasks = JoinSet::new();
        for (lane_index, lane) in burst.lanes.iter().enumerate() {
            let building = Arc::clone(&building);
            let mut applier = appliers[lane_index]
                .take()
                .expect("each lane's applier is returned before the next burst");
            let ops: Vec<(usize, Op)> = lane.iter().map(|&i| (i, program.ops[i].clone())).collect();
            let wraps: Vec<Option<TxnWrap>> = lane.iter().map(|i| txn_at.get(i).cloned()).collect();
            let progress = Arc::clone(&progress);
            let actions_fired = Arc::clone(&actions_fired);
            let txn_retries = Arc::clone(&txn_retries);
            let max_txn_retries = Arc::clone(&max_txn_retries);
            tasks.spawn(async move {
                let mut result = Ok(());
                let mut done = 0;
                let mut held = None;
                while done < ops.len() {
                    // One autocommit op, or the transaction drawn from it.
                    let step = match &wraps[done] {
                        Some(wrap) => {
                            let span = &ops[done..done + wrap.ops.len()];
                            let checked = apply_wrapped(&mut applier, wrap, span).await;
                            if let Ok((retries, _)) = &checked {
                                txn_retries.fetch_add(*retries, Ordering::Relaxed);
                                max_txn_retries.fetch_max(*retries, Ordering::Relaxed);
                            }
                            (
                                span.len(),
                                checked.map(|(_, left)| {
                                    held = left.map(|h| (h, wrap.clone(), span.to_vec()));
                                }),
                            )
                        }
                        None => {
                            let (op_index, op) = &ops[done];
                            let applied = applier.apply(op).await;
                            (1, check_op_outcome(*op_index, op, &applied))
                        }
                    };
                    if let Err(e) = step.1 {
                        result = Err(e);
                        progress.send_modify(|n| *n += ops.len() - done);
                        break;
                    }
                    done += step.0;
                    progress.send_modify(|n| *n += step.0);
                    if let Some(pace) = pace.filter(|_| building.load(Ordering::Relaxed)) {
                        tokio::time::sleep(pace).await;
                    }
                }
                // A prepared transaction the lane left in doubt is resolved
                // once the burst's actions have fired, or after a while.
                if let Some((left, wrap, span)) = held {
                    let mut fired = actions_fired.subscribe();
                    let _ = tokio::time::timeout(
                        crate::model::PREPARED_HOLD_MAX,
                        fired.wait_for(|&fired| fired),
                    )
                    .await;
                    let plain: Vec<Op> = span.iter().map(|(_, op)| op.clone()).collect();
                    let finished = match applier.finish_prepared(&left, &wrap, &plain).await {
                        Ok(applied) => applied.results.iter().zip(&span).try_for_each(
                            |(result, (op_index, op))| check_op_outcome(*op_index, op, result),
                        ),
                        Err(e) => Err(RunError::Transaction {
                            op_index: span[0].0,
                            error: format!("finish prepared: {e:?}"),
                        }),
                    };
                    if result.is_ok() {
                        result = finished;
                    }
                }
                (lane_index, applier, result)
            });
        }

        let sampled: std::cell::RefCell<Vec<String>> =
            std::cell::RefCell::new(join1_targets(&installed));
        let done = std::cell::Cell::new(false);
        let burst_run = async {
            let mut action_error: Option<RunError> = None;
            let mut applied = progress.subscribe();
            let holds = burst.lanes.iter().flatten().any(|i| {
                txn_at
                    .get(i)
                    .is_some_and(|w| w.prepare.is_some_and(|p| p.hold))
            });
            let burst_ops = burst.ops().len();
            for timed in &burst.actions {
                // A held transaction prepares as its lane ends, so a pause
                // or resume that fires on an earlier count would land before
                // it is in doubt: a resume waits for every lane's last op,
                // and so does a pause drawn at an even count. A pause at an
                // odd count keeps its place, so writes still land while it
                // is paused. A held transaction is released only once the
                // actions have fired (or the cap passes), so the wait ends.
                let after = match &timed.action {
                    BurstAction::Resume { .. } if holds => timed.after.max(burst_ops),
                    BurstAction::Pause { .. } if holds && timed.after % 2 == 0 => {
                        timed.after.max(burst_ops)
                    }
                    _ => timed.after,
                };
                applied
                    .wait_for(|&n| n >= after)
                    .await
                    .expect("this task holds the sender");
                if timed.action.starts_build() {
                    building.store(true, Ordering::Relaxed);
                }
                // The sampler stops reading a target before it is dropped.
                if let BurstAction::Drop { target } = &timed.action {
                    sampled.borrow_mut().retain(|t| t != target);
                }
                if holds && prepared_in_doubt(pool).await {
                    in_doubt_actions += 1;
                }
                if let Err(e) = backend.act(program, &timed.action).await {
                    action_error = Some(RunError::BurstAction {
                        burst: index,
                        action: timed.action.clone(),
                        error: format!("{e:?}"),
                    });
                    break;
                }
                match &timed.action {
                    BurstAction::Install { def } => {
                        installed.push(program.defs[*def].clone());
                        *sampled.borrow_mut() = join1_targets(&installed);
                    }
                    // The oracle checks the definition as the statement left it.
                    BurstAction::Alter { def, .. } | BurstAction::EditField { def, .. } => {
                        let at = installed
                            .iter()
                            .position(|d| d.target == def.target)
                            .expect("an ALTER names an installed definition — a generator bug");
                        installed[at] = (**def).clone();
                    }
                    BurstAction::Drop { target } => {
                        installed.retain(|d| &d.target != target);
                        *sampled.borrow_mut() = join1_targets(&installed);
                    }
                    BurstAction::Define { def, .. } => {
                        installed.push((**def).clone());
                        *sampled.borrow_mut() = join1_targets(&installed);
                    }
                    _ => {}
                }
            }

            actions_fired.send_replace(true);

            // Every lane runs to completion (or its own first failure) before
            // any error is reported, so no task outlives the burst.
            let mut first_error: Option<RunError> = None;
            while let Some(joined) = tasks.join_next().await {
                let (lane_index, applier, result) = joined.expect("a lane task panicked");
                appliers[lane_index] = Some(applier);
                if let Err(e) = result {
                    let earlier = match (&first_error, &e) {
                        (
                            Some(RunError::UnexpectedOpOutcome { op_index: a, .. }),
                            RunError::UnexpectedOpOutcome { op_index: b, .. },
                        ) => b < a,
                        (None, _) => true,
                        _ => false,
                    };
                    if earlier {
                        first_error = Some(e);
                    }
                }
            }
            done.set(true);
            first_error.or(action_error)
        };
        let sampler = async {
            let Some(invariant) = invariant else {
                return (SampleStats::default(), None);
            };
            let mut stats = SampleStats::default();
            while !done.get() {
                let targets = sampled.borrow().clone();
                for target in &targets {
                    match invariant::sample(pool, target, &mut stats).await {
                        Ok(None) => {}
                        Ok(Some(failure)) => return (stats, Some(Ok(failure))),
                        // A target dropped while its sample ran.
                        Err(_) if !sampled.borrow().contains(target) => {}
                        Err(e) => return (stats, Some(Err(e))),
                    }
                }
                tokio::time::sleep(invariant.interval).await;
            }
            (stats, None)
        };
        let (burst_error, (burst_stats, sampled_failure)) = tokio::join!(burst_run, sampler);
        lanes_done.send_replace(true);
        stats.add(&burst_stats);
        if let Some(failure) = sampled_failure {
            return Err(RunError::InRunInvariant {
                burst: index,
                settled: false,
                failure,
            });
        }
        if let Some(e) = burst_error {
            return Err(e);
        }

        quiesce_snapshot_and_check(
            backend,
            pool,
            program,
            last_op,
            &installed,
            timing_enabled,
            RunKind::Concurrent,
        )
        .await?;
        // A stall drawn as the lanes end holds into the quiesce, which waits
        // it out; every stall has ended by the time the quiesce returns or
        // soon after.
        while let Some(joined) = stalls.join_next().await {
            if let Err(error) = joined.expect("a stall task panicked") {
                return Err(RunError::Stall {
                    burst: index,
                    error,
                });
            }
        }
        settled.send_replace(true);
        while let Some(joined) = unrelated.join_next().await {
            if let Err(error) = joined.expect("a stall task panicked") {
                return Err(RunError::Stall {
                    burst: index,
                    error,
                });
            }
        }
        if invariant.is_some() {
            for target in join1_targets(&installed) {
                let failure = match invariant::sample(pool, &target, &mut stats).await {
                    Ok(None) => continue,
                    Ok(Some(failure)) => Ok(failure),
                    Err(e) => Err(e),
                };
                return Err(RunError::InRunInvariant {
                    burst: index,
                    settled: true,
                    failure,
                });
            }
        }
        let targets: Vec<String> = installed.iter().map(|d| d.target.clone()).collect();
        let failures = backend
            .strict_audit(&targets)
            .await
            .map_err(|e| RunError::Quiesce(format!("strict audit: {e:?}")))?;
        if !failures.is_empty() {
            return Err(RunError::Audit {
                burst: index,
                failures,
            });
        }
    }

    let drain = backend
        .drain_audit()
        .await
        .map_err(|e| RunError::Snapshot(format!("drain audit: {e:?}")))?;
    // Starvation shows up as a long tail, not a total: say when one
    // transaction needed many attempts (#2283).
    let max_retries = max_txn_retries.load(Ordering::Relaxed);
    if max_retries >= 20 {
        eprintln!(
            "generative: a transaction needed {max_retries} retries (run total {})",
            txn_retries.load(Ordering::Relaxed)
        );
    }
    Ok(ConcurrentRun {
        outcome: Outcome::Ran,
        drain,
        invariant: stats,
        txn_retries: txn_retries.load(Ordering::Relaxed),
        in_doubt_actions,
    })
}

/// Each drawn transaction of `plan` (#2181), by its first op.
///
/// # Panics
///
/// If a transaction is empty, overlaps another, or its ops aren't
/// consecutive in one lane: a generator bug.
fn txn_starts(plan: &ConcurrentPlan) -> std::collections::HashMap<usize, TxnWrap> {
    let mut lane_of = std::collections::HashMap::new();
    for lane in plan.bursts.iter().flat_map(|b| &b.lanes) {
        for (at, &op) in lane.iter().enumerate() {
            lane_of.insert(op, (lane, at));
        }
    }
    let mut wrapped = std::collections::HashSet::new();
    let mut starts = std::collections::HashMap::new();
    for wrap in &plan.txns {
        let first = *wrap
            .ops
            .first()
            .expect("run_convergence_concurrent: an empty transaction — a generator bug");
        let (lane, at) = lane_of[&first];
        assert!(
            lane.get(at..at + wrap.ops.len()) == Some(&wrap.ops[..])
                && wrap.ops.iter().all(|op| wrapped.insert(*op)),
            "run_convergence_concurrent: a transaction wraps ops consecutive in one lane, once \
             — a generator bug"
        );
        starts.insert(first, wrap.clone());
    }
    starts
}

/// Applies `ops` as `wrap`'s transaction and checks each op's outcome, as
/// an autocommit op's is checked. Returns how many times it was retried, and the
/// transaction if it was left prepared.
async fn apply_wrapped<A: OpApplier>(
    applier: &mut A,
    wrap: &TxnWrap,
    ops: &[(usize, Op)],
) -> Result<(u64, Option<HeldPrepared>), RunError> {
    let plain: Vec<Op> = ops.iter().map(|(_, op)| op.clone()).collect();
    let applied = applier
        .apply_txn(wrap, &plain)
        .await
        .map_err(|e| RunError::Transaction {
            op_index: ops[0].0,
            error: format!("{e:?}"),
        })?;
    let checked = ops
        .iter()
        .zip(&applied.results)
        .try_for_each(|((op_index, op), result)| check_op_outcome(*op_index, op, result));
    if let Err(e) = checked {
        // A failing case leaves nothing prepared: a sweep's cases share one
        // cluster, with few prepared-transaction slots, and a database with
        // a transaction prepared in it can't be dropped.
        if let Some(held) = &applied.held {
            let rollback = HeldPrepared {
                commit: false,
                ..held.clone()
            };
            let _ = applier.finish_prepared(&rollback, wrap, &[]).await;
        }
        return Err(e);
    }
    assert_eq!(
        applied.results.len(),
        ops.len(),
        "apply_txn ends its results early only at an op that failed unexpectedly"
    );
    Ok((applied.retries, applied.held))
}

/// The targets of `installed`'s 1-1 `JOIN` definitions, stars included,
/// which the in-run invariant samples (its snapshot read covers every
/// position).
fn join1_targets(installed: &[TransformDef]) -> Vec<String> {
    installed
        .iter()
        .filter(|def| {
            matches!(
                &def.key_space,
                trellis::dev::defs::ast::KeySpace::JoinOneToOne(_)
            )
        })
        .map(|def| def.target.clone())
        .collect()
}

static INTERLEAVE_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

thread_local! {
    static INTERLEAVE_HELD: std::cell::RefCell<(usize, Option<std::sync::MutexGuard<'static, ()>>)> =
        const { std::cell::RefCell::new((0, None)) };
}

/// Holds the process-wide lock that keeps cases of different properties
/// from overlapping. The `trellis::dev::interleave` knobs (stalls, re-derived
/// pages) are process-wide, so a case that sets one slows every other case
/// draining in the same binary and can time out its settle wait. A case
/// holds this for its whole run, so each runs under only its own knobs.
/// Re-entrant on one thread (a star case holds it across its runs); a case
/// runs on the thread that called it, so the hold is per thread, and the
/// token is `!Send` to keep it so.
pub struct InterleaveExclusive(std::marker::PhantomData<*const ()>);

impl InterleaveExclusive {
    /// Blocks until no other thread's case is running.
    pub fn acquire() -> Self {
        INTERLEAVE_HELD.with(|held| {
            let mut held = held.borrow_mut();
            if held.0 == 0 {
                held.1 = Some(INTERLEAVE_LOCK.lock().unwrap_or_else(|e| e.into_inner()));
            }
            held.0 += 1;
        });
        InterleaveExclusive(std::marker::PhantomData)
    }
}

impl Drop for InterleaveExclusive {
    fn drop(&mut self) {
        INTERLEAVE_HELD.with(|held| {
            let mut held = held.borrow_mut();
            held.0 -= 1;
            if held.0 == 0 {
                held.1 = None;
            }
        });
    }
}

/// Sets a stall (`trellis::dev::interleave::set_stall`) for as long as it
/// lives.
struct StallGuard;

impl StallGuard {
    fn set(stall: std::time::Duration, group_lock: bool) -> Self {
        trellis::dev::interleave::set_stall(Some(stall));
        trellis::dev::interleave::set_group_lock_stall(group_lock);
        StallGuard
    }
}

impl Drop for StallGuard {
    fn drop(&mut self) {
        trellis::dev::interleave::set_stall(None);
        trellis::dev::interleave::set_group_lock_stall(false);
    }
}

/// Disarms a held page (`trellis::dev::interleave::hold_next_page`) when it
/// drops: one armed as a burst's lanes end with no page left to take it
/// would otherwise hold the first page of a later burst or of the next case.
struct HeldPageGuard;

impl Drop for HeldPageGuard {
    fn drop(&mut self) {
        trellis::dev::interleave::hold_next_page(std::time::Duration::ZERO);
    }
}

/// Sets a commit stall (`trellis::dev::interleave::set_commit_stall`) for as
/// long as it lives.
struct CommitStallGuard;

impl CommitStallGuard {
    fn set(stall: std::time::Duration) -> Self {
        trellis::dev::interleave::set_commit_stall(Some(stall));
        CommitStallGuard
    }
}

impl Drop for CommitStallGuard {
    fn drop(&mut self) {
        trellis::dev::interleave::set_commit_stall(None);
    }
}

/// The longest a stall outlives its hold waiting for its burst's lanes, so
/// a lane that waits on the stall can't hold the run forever.
const STALL_RELEASE_MAX: std::time::Duration = std::time::Duration::from_secs(20);

/// Holds `timed`'s stall (#2200): starts once `progress` reaches its
/// `after`, then holds until its `hold` has passed and `lanes_done` is set
/// (or [`STALL_RELEASE_MAX`] past the hold), so one that starts as the
/// lanes end holds into the burst's quiesce. A held page is armed in the
/// engine and holds on its own, so it waits for nothing. Each session stall
/// runs on a connection of its own from `pool` and ends with a rollback.
async fn hold_stall(
    timed: TimedStall,
    pool: Pool,
    mut progress: watch::Receiver<usize>,
    mut lanes_done: watch::Receiver<bool>,
    settled: Option<watch::Receiver<bool>>,
) -> Result<(), String> {
    // A lane that stops at a failure counts its other ops as applied, so
    // this ends; a dropped sender means the burst is over.
    let _ = progress.wait_for(|&n| n >= timed.after).await;
    let client = match timed.stall {
        RingStall::HeldPage => {
            trellis::dev::interleave::hold_next_page(timed.hold);
            return Ok(());
        }
        RingStall::UnrelatedXid | RingStall::UnrelatedPrepared => {
            let settled = settled.expect("an unrelated stall holds until settled");
            return hold_unrelated(timed, pool, lanes_done, settled).await;
        }
        RingStall::ShareLockRing | RingStall::LongSnapshot => {
            pool.get().await.map_err(|e| format!("{e:?}"))?
        }
    };
    let take = match timed.stall {
        // Every ring slot of this instance's schema, as `pg_dump` locks
        // every table it dumps.
        RingStall::ShareLockRing => {
            let slots: String = client
                .query_one(
                    "select string_agg(format('%I.%I', n.nspname, c.relname), ', ') \
                     from pg_class c join pg_namespace n on n.oid = c.relnamespace \
                     where n.nspname = current_schema() and c.relname ~ '^seg_[0-9]+$'",
                    &[],
                )
                .await
                .map_err(|e| format!("{e:?}"))?
                .get(0);
            format!("begin; lock table {slots} in access share mode")
        }
        // The snapshot is taken by the first statement and kept; reading no
        // table, it locks nothing a lane or the engine waits on.
        RingStall::LongSnapshot => "begin isolation level repeatable read; select 1".to_string(),
        RingStall::HeldPage | RingStall::UnrelatedXid | RingStall::UnrelatedPrepared => {
            unreachable!("held above")
        }
    };
    client
        .batch_execute(&take)
        .await
        .map_err(|e| format!("{e:?}"))?;
    tokio::time::sleep(timed.hold).await;
    let _ = tokio::time::timeout(STALL_RELEASE_MAX, lanes_done.wait_for(|&done| done)).await;
    client
        .batch_execute("rollback")
        .await
        .map_err(|e| format!("{e:?}"))
}

/// How often an unrelated-transaction stall forces a rotation while it
/// holds: several rotations a second, where the engine's own wait a second
/// per slot ([`trellis::dev::staging::rotate_if_due`]).
const FORCED_ROTATION_EVERY: std::time::Duration = std::time::Duration::from_millis(250);

/// The longest an unrelated-transaction stall waits for its burst's quiesce
/// once its lanes have ended. A run whose quiesce fails never sends it.
const SETTLED_MAX: std::time::Duration = std::time::Duration::from_secs(600);

/// How many rotate-and-retire rounds the settled check makes before it
/// fails: a retire pass skips a slot whose lock a reader of the engine holds
/// at that moment (`NOWAIT`), so one pass may free nothing.
const SETTLED_RETIRE_ROUNDS: usize = 20;

/// A prepared transaction a stall made, rolled back when dropped if the
/// stall didn't end it, so a cancelled run leaves nothing prepared.
struct PreparedStall {
    pool: Pool,
    gid: Option<String>,
}

impl PreparedStall {
    async fn rollback(&mut self) -> Result<(), String> {
        let Some(gid) = self.gid.take() else {
            return Ok(());
        };
        let client = self.pool.get().await.map_err(|e| format!("{e:?}"))?;
        client
            .batch_execute(&format!("rollback prepared '{gid}'"))
            .await
            .map_err(|e| format!("{e:?}"))
    }
}

impl Drop for PreparedStall {
    fn drop(&mut self) {
        if let Some(gid) = self.gid.take() {
            let pool = self.pool.clone();
            tokio::spawn(async move {
                if let Ok(client) = pool.get().await {
                    let _ = client
                        .batch_execute(&format!("rollback prepared '{gid}'"))
                        .await;
                }
            });
        }
    }
}

/// An unrelated-transaction stall (#2426 rule 4): takes an xid on no
/// captured table (and, for [`RingStall::UnrelatedPrepared`], prepares
/// it), forces a rotation every [`FORCED_ROTATION_EVERY`] for its `hold`,
/// stays open until its lanes end and the burst settles, then checks
/// [`retired_past`] before it ends.
async fn hold_unrelated(
    timed: TimedStall,
    pool: Pool,
    mut lanes_done: watch::Receiver<bool>,
    mut settled: watch::Receiver<bool>,
) -> Result<(), String> {
    let holder = pool.get().await.map_err(|e| format!("{e:?}"))?;
    holder
        .batch_execute("begin")
        .await
        .map_err(|e| format!("{e:?}"))?;
    let xid: String = holder
        .query_one("select pg_current_xact_id()::text", &[])
        .await
        .map_err(|e| format!("{e:?}"))?
        .get(0);
    let mut prepared = PreparedStall {
        pool: pool.clone(),
        gid: None,
    };
    if timed.stall == RingStall::UnrelatedPrepared {
        // Not the suite's prefix: the oracle fails a case that leaves one of
        // those prepared, and this one is prepared through the quiesce on
        // purpose. `PreparedStall` ends it.
        let gid = format!("trellis_stall_{}_{xid}", std::process::id());
        holder
            .batch_execute(&format!("prepare transaction '{gid}'"))
            .await
            .map_err(|e| format!("{e:?}"))?;
        prepared.gid = Some(gid);
    }
    let mut ring = pool.get().await.map_err(|e| format!("{e:?}"))?;
    let rotations = async {
        loop {
            trellis::dev::staging::rotate(&mut ring)
                .await
                .map_err(|e| format!("forced rotation: {e:?}"))?;
            tokio::time::sleep(FORCED_ROTATION_EVERY).await;
        }
    };
    let held = tokio::select! {
        failed = rotations => failed,
        () = tokio::time::sleep(timed.hold) => Ok(()),
    };
    let _ = tokio::time::timeout(STALL_RELEASE_MAX, lanes_done.wait_for(|&done| done)).await;
    let checked = match held {
        Err(e) => Err(e),
        Ok(()) => {
            let reached = matches!(
                tokio::time::timeout(SETTLED_MAX, settled.wait_for(|&s| s)).await,
                Ok(Ok(_))
            );
            // Unreached: the run failed before the burst settled, so
            // there is nothing to check.
            if reached {
                retired_past(&mut ring, &xid).await
            } else {
                Ok(())
            }
        }
    };
    let ended = if prepared.gid.is_some() {
        prepared.rollback().await
    } else {
        holder
            .batch_execute("rollback")
            .await
            .map_err(|e| format!("{e:?}"))
    };
    checked.and(ended)
}

/// #2426 rule 4's property, at the op boundary after a burst settled, with
/// the unrelated transaction of xid `xid` still open: retire frees a slot
/// whose rotation came after `xid`. Every row of the ring is drained, so
/// only the writer test could hold such a slot, and the open transaction is
/// no writer of the ring. Each round forces a rotation, so a slot rotated
/// after `xid` is `retiring`, then runs a retire pass.
async fn retired_past(ring: &mut tokio_postgres::Client, xid: &str) -> Result<(), String> {
    for _ in 0..SETTLED_RETIRE_ROUNDS {
        trellis::dev::staging::rotate(ring)
            .await
            .map_err(|e| format!("forced rotation: {e:?}"))?;
        trellis::dev::staging::retire_drained_segments(ring)
            .await
            .map_err(|e| format!("retire: {e:?}"))?;
        let retired: bool = ring
            .query_one(
                "select exists (select 1 from ring_slots \
                                where retired_rot_xid > $1::text::xid8)",
                &[&xid],
            )
            .await
            .map_err(|e| format!("{e:?}"))?
            .get(0);
        if retired {
            return Ok(());
        }
        tokio::time::sleep(FORCED_ROTATION_EVERY).await;
    }
    let slots: Vec<String> = ring
        .query(
            "select format('%s %s rot_xid=%s retired_rot_xid=%s', slot, state, rot_xid, \
                           retired_rot_xid) from ring_slots order by slot",
            &[],
        )
        .await
        .map_err(|e| format!("{e:?}"))?
        .iter()
        .map(|r| r.get(0))
        .collect();
    Err(format!(
        "with only an unrelated transaction (xid {xid}) open and the ring drained, no slot \
         rotated after it was retired: {slots:?}"
    ))
}

/// Whether a transaction of the suite is in `pg_prepared_xacts` now.
async fn prepared_in_doubt(pool: &Pool) -> bool {
    let Ok(client) = pool.get().await else {
        return false;
    };
    client
        .query_opt(
            "select 1 from pg_prepared_xacts \
             where database = current_database() and gid like $1 limit 1",
            &[&format!("{}%", crate::backend::PREPARED_GID_PREFIX)],
        )
        .await
        .is_ok_and(|row| row.is_some())
}

/// `program` with the definitions `actions` define mid-run added, for
/// [`Backend::expect`](crate::backend::Backend::expect).
pub(super) fn with_defined<'a>(
    program: &Program,
    actions: impl Iterator<Item = &'a BurstAction>,
) -> Program {
    let mut every = program.clone();
    for action in actions {
        if let BurstAction::Define { def, .. } = action {
            every.defs.push((**def).clone());
            every.def_install_after_op.push(0);
        }
    }
    every
}

#[cfg(test)]
mod tests {
    use crate::generate::join_one_to_one::{
        OnShape, OneToOneField, OneToOneSpec, StarPosition, one_to_one_definition,
    };

    /// The in-run invariant samples a two-table 1-1 JOIN's target and a
    /// star's.
    #[test]
    fn the_sampler_samples_stars() {
        let spec = |more: Vec<StarPosition>| OneToOneSpec {
            left: true,
            on: OnShape::KeyPk,
            fields: vec![OneToOneField::AX, OneToOneField::BY],
            more,
        };
        let two = one_to_one_definition("two", &spec(Vec::new()));
        let star = one_to_one_definition(
            "star",
            &spec(vec![StarPosition {
                left: false,
                on: OnShape::KeyUnique,
                own_key: true,
                fields: vec![OneToOneField::BW],
            }]),
        );
        assert_eq!(super::join1_targets(&[two, star]), ["two", "star"]);
    }

    /// `InterleaveExclusive` is re-entrant on one thread, excludes every
    /// other thread until the outermost hold drops, and survives a case that
    /// panicked while holding it.
    #[test]
    fn interleave_exclusive_excludes_other_threads_and_reenters() {
        use super::InterleaveExclusive;
        use std::sync::mpsc;
        use std::time::Duration;

        let held = |wait: Duration| {
            let (tx, rx) = mpsc::channel();
            let other = std::thread::spawn(move || {
                let _exclusive = InterleaveExclusive::acquire();
                tx.send(()).unwrap();
            });
            let got = rx.recv_timeout(wait).is_ok();
            (got, other, rx)
        };

        let outer = InterleaveExclusive::acquire();
        let inner = InterleaveExclusive::acquire();
        let (got, other, rx) = held(Duration::from_millis(200));
        assert!(!got, "another thread acquired it during a nested hold");
        drop(inner);
        assert!(
            rx.recv_timeout(Duration::from_millis(200)).is_err(),
            "dropping the inner hold released it"
        );
        drop(outer);
        rx.recv_timeout(Duration::from_secs(10))
            .expect("the other thread acquires it once the outer hold drops");
        other.join().unwrap();

        // A panic while holding it poisons the mutex; later holds still work.
        let panicked = std::thread::spawn(|| {
            let _exclusive = InterleaveExclusive::acquire();
            panic!("a failing case");
        })
        .join();
        assert!(panicked.is_err());
        let (got, other, _rx) = held(Duration::from_secs(10));
        assert!(got, "a poisoned lock blocked a later case");
        other.join().unwrap();
    }
}
