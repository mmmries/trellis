//! The staging worker's capture reconcile pass.
//!
//! Every reconcile pass of the maintenance loop brings each table's capture
//! triggers to what the catalog needs, one table at a time, before the builds
//! it readies start
//! (`docs/staging-and-claiming/01-capture-by-triggers.md#installing-widening-narrowing-and-uninstalling`).
//!
//! # Entry points
//!
//! - [`reconcile`] is one pass. In order, it: answers a logical restore
//!   ([`super::restore`]); follows renamed types and relabelled enum values;
//!   finishes pending resumes; then, per table some definition reads
//!   ([`crate::defs::tables_to_capture`]), runs the checks that pause its
//!   readers (`pause_changed_readers`, which lists them in order) and, if
//!   none paused, installs, widens or narrows its capture to its
//!   [`super::columns::capture_spec`] ([`super::install::reconcile`]); last,
//!   it uninstalls capture from every table nothing reads any more. A table
//!   whose check pauses a reader is left for the next pass, whose catalog no
//!   longer counts that reader. What each check responds to is
//!   `docs/staging-and-claiming/capture-drift.md`.
//! - A partitioned root is not "in a hierarchy": the pass fingerprints its
//!   tree and records it once capture covers every node
//!   ([`super::partitions`]), then sweeps it for groups that route to no
//!   current leaf ([`super::complement`]); ADR-0017.
//! - [`PassOutcome::ready`] lists the waiting definitions whose build may
//!   start (`ready_definitions`):
//!   `docs/staging-and-claiming/01-capture-by-triggers.md#which-definitions-may-start-a-build`.
//!   The staging worker starts only those
//!   (`staging::build::start_ready_builds`).
//! - [`refresh_stale`] is `migrate`'s refresh of out-of-date functions
//!   (ADR-0023).
//!
//! # Never waiting on `apply`'s path
//!
//! Defining a transform only registers it; installing and widening lock the
//! application's table, so they run only here. A pass spends at most its
//! `deadline` retrying locked tables, and the first attempt on each table
//! always runs, so a held table only makes itself [`Progress::Waiting`]. Its
//! [`LockWait`], or the error of a table whose capture fails for another
//! reason, is recorded in `capture_holdups`, which [`crate::Trellis::status`]
//! reports in any process. Each pass rewrites that table.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::{Mutex, PoisonError};
use std::time::Instant;

use tokio_postgres::types::Type;
use tokio_postgres::{Client, GenericClient};

use super::CaptureError;
use super::columns::{CaptureCatalog, capture_spec, load_catalog_for};
use super::install::{self, CaptureAction, LockWait, Progress};
use super::partitions;
use super::sql::{CaptureEvent, trigger_name};
use crate::defs::StoredStatus;

/// What one [`reconcile`] pass did and found.
#[derive(Debug, Default)]
pub struct PassOutcome {
    /// Every table whose capture is installed and current for the catalog
    /// this pass read.
    pub captured: BTreeSet<String>,
    /// The `waiting_to_backfill` definitions whose build may start
    /// (`ready_definitions`), in id order.
    pub ready: Vec<i64>,
    /// Each table an install, widen or uninstall is still waiting on. One
    /// whose capture is current but whose changed partition tree couldn't be
    /// read is in [`Self::captured`] too.
    pub waiting: Vec<LockWait>,
    /// Each table whose capture couldn't be brought current for another
    /// reason (no primary key, a missing column, a failed statement), with
    /// the error. The pass goes on with the other tables.
    pub failed: Vec<(String, CaptureError)>,
    /// Each table whose capture functions are out of date but capture what
    /// its readers need, and which the worker's role can't re-create (as the
    /// catalog shows, before any lock, or as `42501`), with the message to
    /// report (T0255). It counts as captured: its readers start, and nothing
    /// is paused, on the functions as they are.
    pub refused_refreshes: Vec<(String, String)>,
    /// Each partitioned source whose tree the pass read in full because a
    /// fingerprint changed, none was stored, the process had not yet checked
    /// it, or it was non-compliant (ADR-0017, [`super::partitions`]).
    pub partition_deep_checks: Vec<String>,
    /// Each partitioned source's every-pass sweep for groups that route to
    /// no current leaf ([`super::complement`]).
    pub partition_sweeps: Vec<(String, super::complement::Sweep)>,
}

/// One pass: brings every table in `desired` (the tables some definition
/// reads, as [`crate::defs::tables_to_capture`] lists them) that some
/// unpaused reader reads to its capture spec, uninstalls this instance's
/// capture from every other table, and
/// works out which waiting definitions are ready. `deadline` bounds the
/// retries on locked tables, shared by the whole pass.
///
/// An `Err` means the pass couldn't read the catalog; a table that fails on
/// its own is in [`PassOutcome::failed`].
///
/// A resume this pass completes stamps the floor of this build
/// ([`reconcile_with_floors`] takes a handle's).
#[cfg(any(test, feature = "internals"))]
pub async fn reconcile(
    client: &mut Client,
    schema: &str,
    desired: &[String],
    deadline: Instant,
) -> Result<PassOutcome, CaptureError> {
    reconcile_with_floors(
        client,
        schema,
        &crate::defs::floor::Floors::of_this_binary(),
        desired,
        &Default::default(),
        deadline,
    )
    .await
}

/// [`reconcile`], with the definition floors the resumes it completes
/// stamp (ADR-0024): the handle's, whose binary version a test may inject.
/// The definitions and tables in `unusable` are left out of every step,
/// their capture left as it is.
pub(crate) async fn reconcile_with_floors(
    client: &mut Client,
    schema: &str,
    floors: &crate::defs::floor::Floors,
    desired: &[String],
    unusable: &crate::staging::halt::Unusable,
    deadline: Instant,
) -> Result<PassOutcome, CaptureError> {
    // A definition paused by its upstream's re-type resumes once that
    // upstream is live; a re-type that requests is done by the next call.
    // A resume left waiting on re-typed copies is finished first, so
    // this pass's snapshot sees the ones it completes as waiting.
    //
    // Before any resume, and before any table is looked at: a logical
    // restore pauses every definition and discards the ring, so nothing below
    // acts on the original database's records.
    super::restore::detect(client).await?;
    // A type renamed or moved to another schema keeps its OID
    // and its values. Each definition recorded the OID beside the name, so
    // its name is re-recorded wherever Trellis casts by it, and the key-type
    // checks below find the name current. After the restore check, which
    // leaves a restored definition's OIDs out of the comparison. A failure
    // (an owner's row locked past the lock timeout) is retried by the next
    // pass and stops nothing else: no check below compares a type's name.
    if let Err(err) = super::baseline::follow_renamed_types(client).await {
        crate::instance_log::warn!(
            "a renamed type's new name could not be recorded; retrying next pass: {err}"
        );
    }
    // An enum value relabelled (`RENAME VALUE`) pauses every reader of
    // its type, whose staged changes and keys name the old label. After the
    // restore check too, and before the resumes below, so a resume finishing
    // in this pass is never one the relabel should have stopped. A failure
    // is retried by the next pass.
    if let Err(err) =
        crate::staging::schema_change::pause_readers_of_relabelled(client, &unusable.definitions)
            .await
    {
        crate::instance_log::warn!(
            "the enum labels the definitions read could not be compared; retrying next pass: {err}"
        );
    }
    crate::staging::quarantine::resume_caused_definitions(client, schema, floors).await?;
    crate::staging::quarantine::finish_requested_resumes(client, schema, floors).await?;
    let mut snapshot = read_snapshot(client, floors).await?;
    snapshot
        .catalog
        .definitions
        .retain(|reader| !unusable.definitions.contains(&reader.id));
    let installed = installed_tables(&*client, schema).await?;
    let database: String = client
        .query_typed_one("select pg_catalog.current_database()::text", &[])
        .await?
        .get(0);
    let instance = instance_key(&database, schema);
    let instance = instance.as_str();
    // Read before any check, so a change that commits during the pass
    // is checked again by the next one (`staging::drift_memo`).
    let drift =
        crate::staging::drift_memo::Fingerprints::read(&*client, schema, &snapshot.catalog).await?;
    let mut outcome = PassOutcome::default();
    // The tables some definition reads whose capture no reader can use: the
    // uninstall below removes it, as for a table nothing reads.
    let mut unserved: BTreeSet<String> = BTreeSet::new();

    for table in desired.iter().filter(|t| !unusable.tables.contains(*t)) {
        // A table some definition reads that is gone from its name
        // (dropped, renamed away, moved to another schema) pauses its readers;
        // a resume re-validates them against whatever is there then, and
        // reinstalls capture. Until then capture serves no reader, and the
        // triggers it left on the table under its new name refuse any write
        // whose capture re-reads the live row by the recorded name.
        match super::triggers::pause_readers_of_gone_table(client, &snapshot.catalog, table).await {
            Ok(false) => {}
            Ok(true) => {
                unserved.insert(table.clone());
                continue;
            }
            Err(err) => {
                outcome.failed.push((table.clone(), err));
                continue;
            }
        }
        // Every reader paused or quarantined: each resume rebuilds from the
        // source, so nothing staged until then is ever applied. The resume
        // makes the table served again, and the pass installs capture before
        // the rebuild is ready ([`ready_definitions`]). A partition is left
        // as it is: its readers are paused for the hierarchy, and its
        // triggers may be a captured root's, which the root's readers need.
        // A partitioned root still has its tree checked and recorded, with
        // nothing queued: a recorded tree from another cluster is a restore,
        // which pauses every definition of the database.
        if !snapshot.catalog.serves(table) {
            match is_partition(&*client, table).await {
                Ok(false) => {
                    match partitions::begin(client, instance, &snapshot.catalog, table).await {
                        Ok(
                            partitions::Begin::Held { deep: true }
                            | partitions::Begin::Proceed(partitions::Proceed { deep: true, .. }),
                        ) => outcome.partition_deep_checks.push(table.clone()),
                        Ok(_) => {}
                        Err(err) => {
                            outcome.failed.push((table.clone(), err));
                            continue;
                        }
                    }
                    unserved.insert(table.clone());
                }
                Ok(true) => {}
                Err(err) => outcome.failed.push((table.clone(), err)),
            }
            continue;
        }
        // ADR-0017, "The reconcile pass detects tree changes by two persisted
        // fingerprints": a partitioned root that is no partition and in no
        // inheritance hierarchy is not "in a hierarchy". The pass fingerprints
        // its tree instead, pauses the readers it stopped complying for, and
        // records what it found once capture covers every node.
        let mut partitioned = None;
        let began = crate::clock::now();
        match partitions::begin(client, instance, &snapshot.catalog, table).await {
            Ok(partitions::Begin::Held { deep }) => {
                if deep {
                    outcome.partition_deep_checks.push(table.clone());
                }
                continue;
            }
            Ok(partitions::Begin::Proceed(proceed)) => {
                if proceed.deep {
                    outcome.partition_deep_checks.push(table.clone());
                }
                partitioned = Some(proceed);
            }
            Ok(partitions::Begin::NotPartitioned) => {}
            Err(err) => {
                outcome.failed.push((table.clone(), err));
                continue;
            }
        }
        let checked = pause_changed_readers(
            client,
            schema,
            floors,
            instance,
            &snapshot.catalog,
            &drift,
            table,
            partitioned.is_none(),
        );
        match checked.await {
            Ok(false) => {}
            // Neither waiting nor failing: the next pass decides afresh.
            Ok(true) => continue,
            Err(err) => {
                outcome.failed.push((table.clone(), err));
                continue;
            }
        }
        let spec = match capture_spec(&*client, &snapshot.catalog, table).await {
            Ok(spec) => spec,
            Err(err) => {
                outcome.failed.push((table.clone(), err));
                continue;
            }
        };
        let installed_now = match install::installed(&*client, schema, table).await {
            Ok(installed) => installed,
            Err(err) => {
                outcome.failed.push((table.clone(), err));
                continue;
            }
        };
        // A refresh the role can't do is reported without taking the table
        // lock it would wait for; a refusal the catalog doesn't show is
        // caught as the DDL's `42501` below.
        let missing = if install::is_refresh(&installed_now, &spec) {
            install::missing_refresh_privilege(&*client, schema, table).await
        } else {
            Ok(None)
        };
        let mut reconciled = match missing {
            Ok(Some(reason)) => {
                outcome
                    .refused_refreshes
                    .push((table.clone(), refresh_refusal(table, &reason)));
                Ok(Progress::Done(CaptureAction::Unchanged))
            }
            Ok(None) => {
                install::reconcile_for(
                    client,
                    schema,
                    floors,
                    &installed_now,
                    &spec,
                    Some(deadline),
                )
                .await
            }
            Err(err) => Err(err),
        };
        if let Err(err) = &reconciled
            && refresh_refused(&*client, schema, &spec, err).await
        {
            let reason =
                crate::staging::quarantine::pg_message(err).unwrap_or_else(|| err.to_string());
            outcome
                .refused_refreshes
                .push((table.clone(), refresh_refusal(table, &reason)));
            reconciled = Ok(Progress::Done(CaptureAction::Unchanged));
        }
        match reconciled {
            Ok(Progress::Done(action)) => {
                if action != CaptureAction::Unchanged {
                    crate::instance_log::info!(table = %table, action = ?action, "capture reconciled");
                }
                // Every node carries capture now, so a new leaf's rows are
                // corrected from here on: record the tree and queue them.
                let unread = partitioned.as_ref().is_some_and(|p| p.unread);
                if let Some(proceed) = partitioned {
                    match partitions::commit(client, instance, proceed).await {
                        Ok(queued) if queued > 0 => {
                            crate::instance_log::info!(table = %table, corrections = queued, "partition maintenance detected; corrections queued");
                        }
                        Ok(_) => {}
                        Err(err) => {
                            outcome.failed.push((table.clone(), err));
                            continue;
                        }
                    }
                    // ADR-0017: groups that route to no current leaf, which
                    // a leaf created and dropped between two passes leaves.
                    match super::complement::sweep(client, schema, &snapshot.catalog, table).await {
                        Ok(sweep) => {
                            if sweep.queued {
                                crate::instance_log::info!(table = %table, "groups that route to no partition found; correction queued");
                            }
                            outcome.partition_sweeps.push((table.clone(), sweep));
                        }
                        Err(err) => {
                            outcome.failed.push((table.clone(), err));
                            continue;
                        }
                    }
                }
                if unread {
                    match install::tree_read_wait(&*client, table, began).await {
                        Ok(wait) => leave_waiting(client, instance, wait, &mut outcome).await?,
                        Err(err) => {
                            outcome.failed.push((table.clone(), err));
                            continue;
                        }
                    }
                } else {
                    forget_report(instance, table);
                }
                outcome.captured.insert(table.clone());
            }
            Ok(Progress::Waiting(wait)) => {
                leave_waiting(client, instance, *wait, &mut outcome).await?;
            }
            // Checked again at once, so the readers pause now and don't stay
            // live and wrong until the next pass. A check that finds nothing
            // (the plan was overtaken by partition maintenance or a
            // `migrate`) leaves the table to that pass.
            Ok(Progress::Changed) => {
                match pause_disrupted(client, schema, &snapshot.catalog, table).await {
                    Ok(true) => {}
                    Ok(false) => {
                        crate::instance_log::info!(table = %table, "capture changed while it was being brought current; retrying next pass");
                    }
                    Err(err) => outcome.failed.push((table.clone(), err)),
                }
            }
            Err(err) => {
                outcome.failed.push((table.clone(), err));
            }
        }
    }

    // A paused definition's message is evaluated again when a relation it
    // reads changed (`staging::pause_message`), against the fingerprints read
    // before the checks above. It changes only the message, so a failure is
    // retried by the next pass and stops nothing else.
    if let Err(err) = crate::staging::pause_message::refresh_paused(
        client,
        schema,
        floors,
        instance,
        &snapshot.catalog,
        &drift,
    )
    .await
    {
        crate::instance_log::warn!(
            "the messages of paused definitions could not be refreshed; retrying next pass: {err}"
        );
    }

    let desired_set: HashSet<&String> = desired.iter().collect();
    // A table another definition targets isn't in `desired` (the
    // seam feeds it, not a trigger), but its readers read it as the
    // worker's role all the same (not the ring's owner: no capture function
    // reads it), and the seam doesn't see a subscription's writes to it
    // either. And the definition that targets it writes it as the
    // worker's role, so row-level security that applies to that role pauses
    // the writer. This loop runs over every target, read or not. A seam-fed
    // table whose check pauses a definition, or fails, isn't current for
    // `ready_definitions` either.
    let mut seam_held: HashSet<String> = HashSet::new();
    let mut seam_fed: Vec<&String> = snapshot
        .targets
        .iter()
        .filter(|t| !desired_set.contains(t) && !unusable.tables.contains(*t))
        .collect();
    seam_fed.sort();
    for &table in &seam_fed {
        let checked = pause_changed_seam_readers(
            client,
            schema,
            floors,
            instance,
            &snapshot.catalog,
            &drift,
            table,
        );
        match checked.await {
            Ok(false) => {}
            Ok(true) => {
                seam_held.insert(table.clone());
            }
            Err(err) => {
                seam_held.insert(table.clone());
                outcome.failed.push((table.clone(), err));
            }
        }
    }
    // The uninstall of an unserved table, or of an unread one gone from its
    // name, drops the triggers of the tables that carry them under another
    // name, which are listed as installed too: they are left to it, so a held
    // one is reported once, under the name its readers know. A carrier is a
    // table at its name, so it never hands its own carriers on.
    let unread: Vec<&String> = installed
        .iter()
        .filter(|t| !desired_set.contains(*t))
        .collect();
    let mut carriers: HashSet<String> = HashSet::new();
    for table in unserved.iter().chain(unread.iter().copied()) {
        let found = async {
            if !unserved.contains(table) && !gone_from_its_name(&*client, table).await? {
                return Ok(Vec::new());
            }
            install::bearers(&*client, schema, table).await
        };
        match found.await {
            Ok(found) => carriers.extend(found),
            Err(err) => outcome.failed.push((table.clone(), err)),
        }
    }
    let unread = unread.into_iter().filter(|t| !carriers.contains(*t));
    for table in unserved.iter().chain(unread) {
        match install::uninstall(client, schema, table, Some(deadline)).await {
            Ok(Progress::Done(removed)) => {
                if removed && unserved.contains(table) {
                    crate::instance_log::info!(table = %table, "capture uninstalled: no reader can use it");
                } else if removed {
                    crate::instance_log::info!(table = %table, "capture uninstalled: nothing reads the table");
                }
                forget_report(instance, table);
            }
            Ok(Progress::Waiting(wait)) => {
                leave_waiting(client, instance, *wait, &mut outcome).await?;
            }
            // Only for what installs or replaces capture.
            Ok(Progress::Changed) => {}
            Err(err) => {
                outcome.failed.push((table.clone(), err));
            }
        }
    }

    // A table that is neither read nor installed any more can't be waited on.
    let known: HashSet<&String> = desired.iter().chain(installed.iter()).collect();
    forget_reports_except(instance, &known);
    crate::staging::drift_memo::retain_tables(
        instance,
        &known
            .iter()
            .chain(seam_fed.iter())
            .map(|t| t.as_str())
            .collect(),
    );

    for (table, err) in &outcome.failed {
        // No longer waiting for a lock, whatever it did last pass.
        crate::fence::in_transaction(client, async |txn| remember_failure(txn, table, err).await)
            .await?;
        let text = err.to_string();
        report(instance, table, &text, || {
            crate::instance_log::warn!(table = %table, error = %err, "capture of a source table failed; retrying next pass");
        });
    }

    // Every other table's capture is current, or none is wanted: nothing
    // holds it back any more.
    let held: Vec<&str> = outcome
        .waiting
        .iter()
        .map(|wait| wait.table.as_str())
        .chain(outcome.failed.iter().map(|(table, _)| table.as_str()))
        .collect();
    let kept: Vec<&str> = known.iter().map(|t| t.as_str()).collect();
    crate::fence::in_transaction(client, async |txn| {
        txn.execute_typed(
            "delete from capture_holdups where table_name <> all($1)",
            &[(&held, Type::TEXT_ARRAY)],
        )
        .await?;
        // A source nothing reads any more has no recorded tree to keep.
        partitions::forget_except(txn, desired).await?;
        // Nor a baseline, once nothing captures it.
        super::baseline::forget_except(txn, &kept).await?;
        super::triggers::forget_except(txn, &kept).await?;
        Ok::<_, CaptureError>(())
    })
    .await?;

    let gated = super::gate::held_tables(&*client).await?;
    outcome.ready = ready_definitions(&snapshot, desired, &outcome.captured, &gated, &seam_held);
    Ok(outcome)
}

/// Whether `err`, from bringing `spec`'s table to `spec`, is the worker's
/// role refused (`42501`) a refresh of functions that already capture
/// `spec` ([`install::is_refresh`]). Any other failure, or one the catalog
/// can't be read back for, stays a failure.
async fn refresh_refused(
    client: &impl GenericClient,
    schema: &str,
    spec: &super::sql::CaptureSpec,
    err: &CaptureError,
) -> bool {
    crate::staging::quarantine::is_insufficient_privilege(err)
        && install::installed(client, schema, spec.table())
            .await
            .is_ok_and(|installed| install::is_refresh(&installed, spec))
}

/// How long `migrate`'s refresh waits, in all, for the locks of the tables
/// it refreshes ([`refresh_stale`]): the staging leader's pass budget.
const MIGRATE_REFRESH_BUDGET: std::time::Duration = std::time::Duration::from_secs(1);

/// `migrate`'s refresh of capture (ADR-0023): re-creates the capture
/// functions of every table `tables` lists (those some definition reads)
/// that are out of date but image what their readers need
/// ([`install::is_refresh`]), with `install::refresh`, which keeps the
/// columns they image (the leader narrows them). Each table it leaves
/// out of date is returned with the message to show the operator: one its
/// role can't refresh (T0255), one whose lock wasn't free within
/// [`MIGRATE_REFRESH_BUDGET`], or one whose refresh failed. It installs,
/// widens and drops nothing, and a table that needs any of those is the
/// staging leader's.
///
/// What it costs when nothing is out of date: one catalog read per table.
pub(crate) async fn refresh_stale(
    client: &mut Client,
    schema: &str,
    floors: &crate::defs::floor::Floors,
    tables: &[String],
) -> Result<Vec<(String, String)>, CaptureError> {
    let mut stale = Vec::new();
    for table in tables {
        // A table it can't read (in a schema its role can't use) is the
        // staging leader's, as one that needs more than a refresh is.
        if let Ok(installed @ install::Installed::Complete { current: false, .. }) =
            install::installed(&*client, schema, table).await
        {
            stale.push((table, installed));
        }
    }
    if stale.is_empty() {
        return Ok(Vec::new());
    }
    let catalog = load_catalog_for(&*client, floors).await?;
    let deadline = crate::clock::now() + MIGRATE_REFRESH_BUDGET;
    let mut left = Vec::new();
    for (table, installed) in stale {
        // A table whose spec can't be built is the staging leader's to
        // report, with the definitions it pauses.
        let Ok(spec) = capture_spec(&*client, &catalog, table).await else {
            continue;
        };
        if !install::is_refresh(&installed, &spec) {
            continue;
        }
        let install::Installed::Complete { spec: recorded, .. } = &installed else {
            continue;
        };
        let message = match install::refresh(client, schema, recorded, deadline).await {
            Ok(install::Refreshed::Done) => {
                crate::instance_log::info!(table = %table, "capture functions refreshed");
                continue;
            }
            Ok(install::Refreshed::NotARefresh) => continue,
            Ok(install::Refreshed::Refused(reason)) => refresh_refusal(table, &reason),
            Ok(install::Refreshed::Waiting) => format!(
                "the capture functions of {table} are out of date, and its lock wasn't free \
                 to re-create them; the staging worker re-creates them if its role owns the \
                 sources, or run `trellis migrate` again"
            ),
            Err(err) => format!(
                "the capture functions of {table} are out of date, and re-creating them \
                 failed: {err}"
            ),
        };
        crate::instance_log::warn!(table = %table, "{message}");
        left.push((table.clone(), message));
    }
    Ok(left)
}

/// The T0255 message of a refused refresh of `table`'s capture functions,
/// for `reason`, as Postgres words the refusal. `migrate` reports it too.
pub(crate) fn refresh_refusal(table: &str, reason: &str) -> String {
    format!(
        "{}: the capture functions of {table} are out of date and this role can't re-create \
         them ({reason}); its definitions run on them as they are. Run `trellis migrate` as \
         the role that owns the sources",
        crate::error_code::SharedCondition::CaptureRefreshRefused.error_id()
    )
}

/// The checks that pause `table`'s readers before its capture is
/// reconciled, in order: `true` once one has paused some (or held the
/// table), and the rest wait for the next pass. `unpartitioned`: no
/// partitioned root, whose tree [`partitions::begin`] checks instead.
#[allow(clippy::too_many_arguments)]
async fn pause_changed_readers(
    client: &mut Client,
    schema: &str,
    floors: &crate::defs::floor::Floors,
    instance: &str,
    catalog: &CaptureCatalog,
    drift: &crate::staging::drift_memo::Fingerprints,
    table: &str,
    unpartitioned: bool,
) -> Result<bool, CaptureError> {
    use crate::staging::schema_change as change;
    // A table that joined a partition or inheritance hierarchy
    // after define, or was recreated as one, can't be captured: its
    // readers pause, and its capture is left as it is.
    if unpartitioned && change::pause_readers_in_hierarchy(client, catalog, table).await? {
        return Ok(true);
    }
    // Row-level security that applies to Trellis's role filters
    // every read of the table, and a subscription's changes to it
    // are never captured, so its readers pause, whatever capture does.
    if change::pause_readers_of_unsupported(client, schema, catalog, table).await? {
        return Ok(true);
    }
    // Capture triggers or functions changed outside Trellis pause
    // the table's readers, and nothing is reinstalled until a resume.
    if super::triggers::check(client, schema, catalog, table).await? {
        return Ok(true);
    }
    // A definition that reads a column the table no longer has
    // pauses before the table's functions are regenerated, whether or
    // not a write has marked it yet. The next pass's catalog no longer
    // counts it.
    if change::pause_readers_of_missing(client, schema, catalog, table).await? {
        return Ok(true);
    }
    // A read column capture can't image (one dropped and added again as
    // a virtual generated column, or another renamed onto its name)
    // pauses its readers before the functions are regenerated: until
    // then, an insert or a delete that reaches its image fails, and an
    // update stages it as `NULL`. The next pass's
    // catalog no longer counts them, so it regenerates the functions
    // without the column.
    if change::pause_readers_of_uncapturable(client, catalog, table).await? {
        return Ok(true);
    }
    // A 1-1 `JOIN` whose joined table no longer has a unique key
    // within its `ON` columns (an index dropped) pauses: the table can
    // take two rows on one join key now, which the target can't hold.
    if change::pause_joins_without_unique_key(client, instance, catalog, drift, table).await? {
        return Ok(true);
    }
    // A table keyed by a declared `KEY (...)` with no unique index
    // backing it any more (dropped, or invalid) pauses every reader, with
    // no grace: the table can take two rows with one key now.
    if change::pause_readers_of_unbacked_key(client, instance, catalog, drift, table).await? {
        return Ok(true);
    }
    // A `MIN`/`MAX` definition whose probe index has been missing or
    // invalid on every check for its grace pauses.
    if change::pause_readers_of_missing_probe_index(client, instance, catalog, drift, table).await?
    {
        return Ok(true);
    }
    // A key column whose type or collation define would
    // refuse now, a join pair that no longer matches, a type change that
    // renders the stored keys differently, or a widening past a typed
    // copy pauses the definitions it concerns. After the missing-column
    // check, which owns a key column that's gone.
    if change::pause_readers_of_retyped(client, schema, floors, instance, catalog, drift, table)
        .await?
    {
        return Ok(true);
    }
    // A read column dropped and re-added, retyped, or
    // its values rewritten in place, since the last pass. Its readers
    // rebuild, or pause where their definition may no longer be valid.
    super::baseline::check(client, schema, floors, catalog, table).await
}

/// [`pause_changed_readers`] for `table`, another definition's target that
/// no definition reads through capture: the seam feeds it, so only the
/// checks of who reads and writes it and of its key columns and typed
/// copies apply.
async fn pause_changed_seam_readers(
    client: &mut Client,
    schema: &str,
    floors: &crate::defs::floor::Floors,
    instance: &str,
    catalog: &CaptureCatalog,
    drift: &crate::staging::drift_memo::Fingerprints,
    table: &str,
) -> Result<bool, CaptureError> {
    use crate::staging::schema_change as change;
    if change::pause_readers_of_unsupported(client, schema, catalog, table).await? {
        return Ok(true);
    }
    // A chained definition's key columns and typed copies
    // are checked on its source target too, which a resume upstream can
    // re-type.
    change::pause_readers_of_retyped(client, schema, floors, instance, catalog, drift, table).await
}

/// The catalog one pass works from, read in one snapshot so the capture
/// specs and the waiting definitions agree.
struct Snapshot {
    catalog: CaptureCatalog,
    /// Every `waiting_to_backfill` definition: id, qualified source, and the
    /// other tables it reads (a `JOIN`'s joined table).
    waiting: Vec<(i64, String, BTreeSet<String>)>,
    /// Every definition's target: the tables the target-mutation seam feeds.
    targets: HashSet<String>,
}

/// The disruption half of a capture pass, alone and on the
/// caller's connection: for each of `desired`, pauses the readers of a table
/// that is gone from its name or whose capture triggers or functions were
/// changed outside Trellis, exactly as [`reconcile`] does, and installs and
/// repairs nothing. Returns the tables it found disrupted (including ones an
/// earlier pass already paused the readers of).
///
/// A test helper calls it after a fixture load so that the readers are
/// paused when it returns, instead of at the staging worker's next pass.
/// It is safe beside a running worker: a pause is recorded once per
/// definition.
pub async fn detect_disruptions(
    client: &mut Client,
    schema: &str,
    floors: &crate::defs::floor::Floors,
    desired: &[String],
) -> Result<Vec<String>, CaptureError> {
    let snapshot = read_snapshot(client, floors).await?;
    let mut found = Vec::new();
    // A logical restore pauses every definition.
    if super::restore::detect(client).await? {
        found.extend(desired.iter().cloned());
        return Ok(found);
    }
    for table in desired {
        if pause_disrupted(client, schema, &snapshot.catalog, table).await? {
            found.push(table.clone());
        }
    }
    Ok(found)
}

/// Pauses `table`'s readers if it is gone from its name or its capture was
/// changed outside Trellis, and returns whether either is so.
async fn pause_disrupted(
    client: &mut Client,
    schema: &str,
    catalog: &CaptureCatalog,
    table: &str,
) -> Result<bool, CaptureError> {
    Ok(
        super::triggers::pause_readers_of_gone_table(client, catalog, table).await?
            || super::triggers::check(client, schema, catalog, table).await?,
    )
}

async fn read_snapshot(
    client: &mut Client,
    floors: &crate::defs::floor::Floors,
) -> Result<Snapshot, CaptureError> {
    let txn = crate::fence::build(client)
        .isolation_level(tokio_postgres::IsolationLevel::RepeatableRead)
        .read_only(true)
        .start()
        .await?;
    let catalog = load_catalog_for(&*txn, floors).await?;
    let rows = txn
        .query(
            &format!(
                "select d.id, d.source_table, {} \
                 from transform_definitions d where d.status = $1 order by d.id",
                crate::defs::catalog::joined_tables_array_sql("d")
            ),
            &[&StoredStatus::WaitingToBackfill.as_str()],
        )
        .await?;
    let targets = txn
        .query_typed("select target_table from transform_definitions", &[])
        .await?
        .into_iter()
        .map(|row| row.get(0))
        .collect();
    txn.commit().await?;
    let mut waiting = Vec::with_capacity(rows.len());
    for row in rows {
        // A JOIN's joined tables are read like its source.
        let others: BTreeSet<String> = row.get::<_, Vec<String>>(2).into_iter().collect();
        waiting.push((row.get(0), row.get(1), others));
    }
    Ok(Snapshot {
        catalog,
        waiting,
        targets,
    })
}

/// The waiting definitions whose build may start: a definition starts
/// applying ring rows as soon as its build starts, so no table it reads may
/// lack a column it needs in its images.
///
/// 1. Its source is captured and current after this pass, or is another
///    definition's target (the target-mutation seam feeds it); a source whose
///    functions capture every column its readers need counts as captured
///    even when the worker's role is refused their refresh
///    ([`PassOutcome::refused_refreshes`]).
/// 2. So is a `JOIN`'s joined table.
/// 3. The joined table (other than the source itself) has no capture gate
///    ([`super::gate`]) that a pending change still holds: a `JOIN` sourced
///    from `U` that reads a new column of its joined table `T` isn't held by
///    `U`'s gate, so it waits on `T`'s own.
fn ready_definitions(
    snapshot: &Snapshot,
    desired: &[String],
    captured: &BTreeSet<String>,
    gated: &HashSet<String>,
    seam_held: &HashSet<String>,
) -> Vec<i64> {
    let desired: HashSet<&String> = desired.iter().collect();
    // A table another definition targets is fed by the seam: nothing to
    // capture, unless this pass held it back (`seam_held`). Any other
    // table not in `desired` is read by a definition registered after the
    // pass read `desired` (which it does before the snapshot), so nothing
    // captures it yet.
    let current = |table: &String| {
        captured.contains(table)
            || (!desired.contains(table)
                && snapshot.targets.contains(table)
                && !seam_held.contains(table))
    };
    snapshot
        .waiting
        .iter()
        .filter(|(_, source, others)| {
            current(source)
                && others
                    .iter()
                    .all(|t| current(t) && (t == source || !gated.contains(t)))
        })
        .map(|(id, _, _)| *id)
        .collect()
}

/// Whether the table at `table`'s name is a partition.
async fn is_partition(client: &impl GenericClient, table: &str) -> Result<bool, CaptureError> {
    Ok(client
        .query_typed_one(
            "select coalesce((select c.relispartition from pg_catalog.pg_class c \
                 where c.oid = pg_catalog.to_regclass($1)), false)",
            &[(&crate::defs::ddl::regclass_arg(table), Type::TEXT)],
        )
        .await?
        .get(0))
}

/// Whether nothing is at `table`'s name: it was dropped, renamed away or
/// moved to another schema.
async fn gone_from_its_name(
    client: &impl GenericClient,
    table: &str,
) -> Result<bool, CaptureError> {
    Ok(client
        .query_typed_one(
            "select pg_catalog.to_regclass($1) is null",
            &[(&crate::defs::ddl::regclass_arg(table), Type::TEXT)],
        )
        .await?
        .get(0))
}

/// Every table instance `schema` has any capture piece on: a function whose
/// comment names it, or one of the instance's triggers.
///
/// A partition of a captured root is not listed: its triggers belong to the
/// root's. Neither is a table (or one under a table) whose `DETACH
/// CONCURRENTLY` is still pending: a writer with an older snapshot can still
/// write through the parent into it, so its triggers come off only once the
/// detach has completed (ADR-0017). Both exclusions are each one subtree
/// walk per recorded table or pending detach, not an ancestor walk per
/// trigger, so a steady pass over a large tree stays cheap. The walks read
/// `pg_inherits` alone: `pg_partition_tree` locks every node, and a leaf under
/// `ACCESS EXCLUSIVE` would stall the whole pass, which no `lock_timeout`
/// bounds.
pub async fn installed_tables(
    client: &impl GenericClient,
    schema: &str,
) -> Result<BTreeSet<String>, CaptureError> {
    let triggers: Vec<String> = CaptureEvent::ALL
        .iter()
        .map(|event| trigger_name(schema, *event))
        .collect();
    Ok(client
        .query_typed(
            "with recursive recorded as ( \
                 select c.j ->> 'table' as name from ( \
                     select d.description::jsonb as j \
                     from pg_catalog.pg_proc p \
                     join pg_catalog.pg_description d \
                       on d.objoid = p.oid \
                      and d.classoid = 'pg_catalog.pg_proc'::pg_catalog.regclass \
                      and d.objsubid = 0 \
                     where p.pronamespace = ( \
                         select oid from pg_catalog.pg_namespace where nspname = $1) \
                       and d.description like '{\"trellis_capture\":1,%') c \
                 where c.j ->> 'table' is not null), \
             covered(relid) as ( \
                 select k.oid from (select distinct name from recorded) x \
                 join pg_catalog.pg_namespace kn \
                   on kn.nspname = pg_catalog.split_part(x.name, '.', 1)::name \
                 join pg_catalog.pg_class k \
                   on k.relnamespace = kn.oid \
                  and k.relname = pg_catalog.split_part(x.name, '.', 2)::name \
                 union \
                 select i.inhrelid from covered c \
                 join pg_catalog.pg_class p on p.oid = c.relid and p.relkind = 'p' \
                 join pg_catalog.pg_inherits i \
                   on i.inhparent = c.relid and not i.inhdetachpending), \
             pending(relid) as ( \
                 select i.inhrelid from pg_catalog.pg_inherits i \
                 where i.inhdetachpending \
                 union \
                 select i.inhrelid from pending d \
                 join pg_catalog.pg_inherits i on i.inhparent = d.relid) \
             select name from recorded \
             union \
             select n.nspname::text || '.' || r.relname::text \
             from pg_catalog.pg_class r \
             join pg_catalog.pg_namespace n on n.oid = r.relnamespace \
             where r.oid in ( \
                   select t.tgrelid from pg_catalog.pg_trigger t \
                   where t.tgname = any($2) and not t.tgisinternal) \
               and r.oid not in (select relid from pending) \
               and not (r.relispartition and r.oid in (select relid from covered))",
            &[(&schema, Type::TEXT), (&triggers, Type::TEXT_ARRAY)],
        )
        .await?
        .into_iter()
        .map(|row| row.get(0))
        .collect())
}

// ---------------------------------------------------------------------
// What holds each table's capture back: `capture_holdups`
// ---------------------------------------------------------------------

// `since` is when a pass first found the table held up, whatever held it up
// then: a table that waits and fails by turns is captured at neither. Only an
// uninstall's wait doesn't count towards what a later reader needs.

/// Records, logs and lists in `outcome` that this pass leaves a table
/// waiting for a lock.
async fn leave_waiting(
    client: &mut Client,
    instance: &str,
    wait: LockWait,
    outcome: &mut PassOutcome,
) -> Result<(), CaptureError> {
    let wait =
        crate::fence::in_transaction(client, async |txn| remember_wait(txn, wait).await).await?;
    report(instance, &wait.table, wait.operation.as_str(), || {
        crate::instance_log::info!(table = %wait.table, "{wait}; retrying next pass");
    });
    outcome.waiting.push(wait);
    Ok(())
}

/// Records `wait` in `capture_holdups`, replacing any failure. Returns what
/// it recorded, with the `since` kept. The blockers are stored as the lines
/// [`crate::CaptureWait::blockers`] reports.
async fn remember_wait(
    client: &impl GenericClient,
    mut wait: LockWait,
) -> Result<LockWait, CaptureError> {
    let blockers: Vec<String> = wait
        .blockers
        .iter()
        .map(|blocker| blocker.describe(wait.observed_at))
        .collect();
    wait.waiting_since = client
        .query_one(
            "insert into capture_holdups as h \
                 (table_name, since, operation, lock_mode, observed_at, blockers) \
             values ($1, $2, $3, $4, $5, $6) \
             on conflict (table_name) do update set \
                 since = case when h.operation = 'uninstall' \
                                   and excluded.operation <> 'uninstall' \
                              then excluded.since \
                              else least(h.since, excluded.since) end, \
                 operation = excluded.operation, lock_mode = excluded.lock_mode, \
                 observed_at = excluded.observed_at, blockers = excluded.blockers, \
                 error = null, columns = null \
             returning since",
            &[
                &wait.table,
                &wait.waiting_since,
                &wait.operation.as_str(),
                &wait.lock_mode,
                &wait.observed_at,
                &blockers,
            ],
        )
        .await?
        .get(0);
    Ok(wait)
}

/// Records `table`'s failure in `capture_holdups`, replacing any wait.
async fn remember_failure(
    client: &impl GenericClient,
    table: &str,
    err: &CaptureError,
) -> Result<(), CaptureError> {
    let error = err.to_string();
    let columns = match err {
        CaptureError::MissingColumn { column, .. } => vec![column.clone()],
        _ => Vec::new(),
    };
    client
        .execute(
            "insert into capture_holdups as h (table_name, since, error, columns) \
             values ($1, pg_catalog.clock_timestamp(), $2, $3) \
             on conflict (table_name) do update set \
                 since = case when h.operation = 'uninstall' then excluded.since \
                              else h.since end, \
                 error = excluded.error, columns = excluded.columns, \
                 operation = null, lock_mode = null, observed_at = null, blockers = null",
            &[&table, &error, &columns],
        )
        .await?;
    Ok(())
}

/// Forgets what [`report`] last logged for `table`: its capture landed.
fn forget_report(instance: &str, table: &str) {
    with_reports(|reports| reports.remove(&(instance.to_string(), table.to_string())));
}

/// How often [`report`] repeats a table's unchanged wait or failure at its
/// full level. A pass runs every `reconcile_interval` (5 s by default), and a
/// wait can last as long as an autovacuum.
const REPORT_INTERVAL: std::time::Duration = std::time::Duration::from_secs(60);

/// What [`report`] last logged per `(schema, table)`, and when.
type Reports = HashMap<(String, String), (String, Instant)>;

static REPORTS: Mutex<Option<Reports>> = Mutex::new(None);

fn with_reports<T>(f: impl FnOnce(&mut Reports) -> T) -> T {
    let mut guard = REPORTS.lock().unwrap_or_else(PoisonError::into_inner);
    f(guard.get_or_insert_with(HashMap::new))
}

/// Runs `log` when `table` newly waits or fails, when what it reports
/// (`what`) changed, or once [`REPORT_INTERVAL`] has passed since it last
/// ran; otherwise logs `what` at `debug`. Cleared when the table's capture
/// lands.
fn report(instance: &str, table: &str, what: &str, log: impl FnOnce()) {
    let key = (instance.to_string(), table.to_string());
    let due = with_reports(|reports| {
        let due = reports
            .get(&key)
            .is_none_or(|(last, at)| last != what || crate::clock::elapsed(*at) >= REPORT_INTERVAL);
        if due {
            reports.insert(key, (what.to_string(), crate::clock::now()));
        }
        due
    });
    if due {
        log();
    } else {
        crate::instance_log::debug!(table = %table, "{what}; still retrying");
    }
}

/// Forgets every report of the instance with schema `schema` in database
/// `database`: its staging worker in this process stopped, so a worker that
/// takes over logs afresh. Its `capture_holdups` rows stay: they are what
/// its last pass found, and the next worker's first pass rewrites them.
pub fn forget_instance(database: &str, schema: &str) {
    let instance = instance_key(database, schema);
    with_reports(|reports| reports.retain(|(i, _), _| *i != instance));
    crate::staging::drift_memo::forget_instance(&instance);
}

fn forget_reports_except(instance: &str, known: &HashSet<&String>) {
    with_reports(|reports| reports.retain(|(i, table), _| i != instance || known.contains(table)));
}

/// The registry's key for one instance: its database and schema. Two
/// instances in one process can share a schema name in different databases.
pub(crate) fn instance_key(database: &str, schema: &str) -> String {
    format!("{database}\u{1f}{schema}")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn snapshot(waiting: &[(i64, &str, &[&str])]) -> Snapshot {
        Snapshot {
            catalog: CaptureCatalog::default(),
            waiting: waiting
                .iter()
                .map(|(id, source, others)| {
                    (
                        *id,
                        source.to_string(),
                        others.iter().map(|t| t.to_string()).collect(),
                    )
                })
                .collect(),
            targets: HashSet::new(),
        }
    }

    fn set(tables: &[&str]) -> BTreeSet<String> {
        tables.iter().map(|t| t.to_string()).collect()
    }

    fn strings(tables: &[&str]) -> Vec<String> {
        tables.iter().map(|t| t.to_string()).collect()
    }

    #[test]
    fn a_definition_is_ready_once_its_source_is_captured() {
        let snap = snapshot(&[(1, "public.u", &[]), (2, "public.v", &[])]);
        let desired = strings(&["public.u", "public.v"]);
        let ready = ready_definitions(
            &snap,
            &desired,
            &set(&["public.u"]),
            &HashSet::new(),
            &HashSet::new(),
        );
        assert_eq!(ready, vec![1], "v's install is still waiting");
    }

    #[test]
    fn a_seam_fed_source_needs_no_capture() {
        let mut snap = snapshot(&[(1, "public.target", &[])]);
        snap.targets.insert("public.target".to_string());
        let ready = ready_definitions(
            &snap,
            &[],
            &BTreeSet::new(),
            &HashSet::new(),
            &HashSet::new(),
        );
        assert_eq!(ready, vec![1]);
    }

    #[test]
    fn a_seam_fed_table_the_pass_held_back_holds_its_readers() {
        // Row-level security applies to the target another definition
        // reads, as its source or its JOIN table.
        let mut snap = snapshot(&[
            (1, "public.target", &[]),
            (2, "public.u", &["public.target"]),
            (3, "public.u", &[]),
        ]);
        snap.targets.insert("public.target".to_string());
        let desired = strings(&["public.u"]);
        let held: HashSet<String> = ["public.target".to_string()].into();
        let ready = ready_definitions(&snap, &desired, &set(&["public.u"]), &HashSet::new(), &held);
        assert_eq!(ready, vec![3]);
    }

    #[test]
    fn a_source_missing_from_desired_that_nothing_targets_is_not_seam_fed() {
        // Registered between the pass's read of `desired` and its snapshot.
        let snap = snapshot(&[(1, "public.u", &[]), (2, "public.v", &["public.w"])]);
        let desired = strings(&["public.u"]);
        let ready = ready_definitions(
            &snap,
            &desired,
            &set(&["public.u"]),
            &HashSet::new(),
            &HashSet::new(),
        );
        assert_eq!(ready, vec![1], "neither v nor w is captured yet");
    }

    #[test]
    fn a_joined_table_whose_widen_waits_holds_the_reader() {
        let snap = snapshot(&[(1, "public.u", &["public.t"])]);
        let desired = strings(&["public.u", "public.t"]);
        let ready = ready_definitions(
            &snap,
            &desired,
            &set(&["public.u"]),
            &HashSet::new(),
            &HashSet::new(),
        );
        assert!(ready.is_empty());
    }

    #[test]
    fn a_joined_table_s_held_gate_holds_the_reader_but_the_source_s_own_gate_does_not() {
        let desired = strings(&["public.u", "public.t"]);
        let captured = set(&["public.u", "public.t"]);
        let gated: HashSet<String> = ["public.t".to_string()].into();
        let snap = snapshot(&[(1, "public.u", &["public.t"]), (2, "public.t", &[])]);
        assert_eq!(
            ready_definitions(&snap, &desired, &captured, &gated, &HashSet::new()),
            vec![2],
            "a definition is held by its own source's gate, not by rule 3"
        );
        assert_eq!(
            ready_definitions(&snap, &desired, &captured, &HashSet::new(), &HashSet::new()),
            vec![1, 2]
        );
    }
}
