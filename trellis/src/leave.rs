//! Leaving a release: `rollback` and `uninstall`
//! ([ADR-0024](../../docs/decisions/0024-compatibility-floors-and-rollback.md),
//! "Rolling back below the catalog floor"; ADR-0023, rule 4).
//!
//! Both are run by the release being left, the instance's owner, which alone
//! reads its catalog and knows everything it owns, and share one wipe:
//!
//! 1. Under the attach lock, take the handover lock exclusive, which waits
//!    out the owner's own fenced writes and holds every later one, and check
//!    that this binary owns the instance and meets the catalog floor.
//! 2. Write the version hold (a comment on the instance schema,
//!    [`crate::handover::ROLLBACK_HOLD_PREFIX`]) and commit it, so a
//!    background process of this release or a later one that starts during
//!    the wipe or after it stands by instead of creating the catalog again.
//! 3. Drop the capture triggers, one source table per transaction, each
//!    attempt under the capture install's lock budget, retried until it
//!    lands: an application transaction holding its table and waiting for a
//!    ring table in its capture trigger would deadlock with a bare
//!    `DROP SCHEMA … CASCADE`.
//! 4. In one transaction, retried the same way: drop the instance schema
//!    and the ledgers. `rollback` then truncates the targets, creates the
//!    schema again with nothing in it but the restore queue
//!    ([`crate::dump::RESTORE_QUEUE`]) and writes the hold again;
//!    `uninstall` drops the targets.
//!
//! An earlier release's ordinary `migrate` then restores the queue into the
//! emptied targets and rebuilds them; it refuses a schema holding anything
//! but the queue, a leftover ledger, or a target that isn't empty.

use std::time::Duration;

use tokio_postgres::GenericClient;

use crate::config::Config;
use crate::error::Error;
use crate::handover;
use crate::locks::{self, DdlRetry, USER_TABLE_DDL_LOCK_TIMEOUT};
use crate::pool::{Pool, quote_ident};
use crate::{TrellisError, identity};

/// The oldest release that restores a queue `rollback` leaves (ADR-0025).
const OLDEST_RESTORING_RELEASE: &str = "0.2.0";

/// Which way a release leaves the database.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Leave {
    /// `rollback`, for an earlier release (`to`, when the operator named
    /// one) to restore and rebuild.
    Rollback { to: Option<String> },
    /// `uninstall`: nothing of Trellis remains.
    Uninstall,
}

/// What [`crate::Trellis::rollback`] or [`crate::Trellis::uninstall`] does,
/// or did: what it drops and empties, and, for `rollback`, the definitions
/// it queues for the earlier release.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct LeavePlan {
    /// The instance schema: dropped by `uninstall`; emptied by `rollback`
    /// but for the restore queue and the version hold.
    pub schema: String,
    /// Each source table whose capture triggers are dropped, quoted and
    /// schema-qualified.
    pub captured_tables: Vec<String>,
    /// Each 1-1 target's ledger, dropped.
    pub ledgers: Vec<String>,
    /// Each target, quoted and schema-qualified: emptied by `rollback`
    /// (its indexes, grants and triggers stay), dropped by `uninstall`.
    pub targets: Vec<String>,
    /// The definitions `rollback` queues, one row each, in restore order;
    /// empty for `uninstall`.
    pub definitions: Vec<LeftDefinition>,
    /// The release `rollback --to` named, if any.
    pub to: Option<String>,
    /// It is `rollback`'s plan; `uninstall`'s otherwise.
    pub rollback: bool,
}

/// One definition `rollback` queues for the earlier release.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct LeftDefinition {
    /// Its target, `schema.table` as the catalog records it.
    pub target: String,
    /// Its floor: the oldest release that runs it (ADR-0024). An earlier
    /// release below it stores the definition paused, and its target stays
    /// empty until a release that meets the floor resumes it.
    pub floor: String,
    /// It is 1-1 (its target has a ledger). Stored paused by an earlier
    /// release, such a definition can't be resumed after rolling forward: it
    /// is dropped and defined again there (ADR-0025).
    pub one_to_one: bool,
}

impl LeavePlan {
    /// The definitions the earlier release won't run, which `rollback`
    /// reports: those whose floor is above the release named with `--to`,
    /// or, without it, every definition, each with its floor.
    pub fn above_to(&self) -> Vec<&LeftDefinition> {
        self.definitions
            .iter()
            .filter(|definition| {
                self.to
                    .as_deref()
                    .is_none_or(|to| handover::newer(&definition.floor, to))
            })
            .collect()
    }

    /// What the command does, for the operator to confirm before it runs:
    /// every surface (the CLI, the Mix and Rake tasks) prints this.
    pub fn describe(&self) -> String {
        let mut out = String::new();
        list(
            &mut out,
            "Drops the capture triggers on",
            &self.captured_tables,
        );
        list(&mut out, "Drops the ledgers", &self.ledgers);
        if !self.rollback {
            list(&mut out, "Drops the targets", &self.targets);
            out.push_str(&format!("Drops schema {}.\n", self.schema));
            return out.trim_end().to_string();
        }
        list(
            &mut out,
            "Empties the targets (indexes, grants and triggers stay)",
            &self.targets,
        );
        out.push_str(&format!(
            "Drops everything in schema {} and leaves in it a restore queue of {} \
             definitions and a version hold.\n",
            self.schema,
            self.definitions.len()
        ));
        let above = self.above_to();
        if !above.is_empty() {
            match &self.to {
                Some(to) => out.push_str(&format!(
                    "Release {to} won't run these: it stores them paused, and their \
                     targets stay empty until a release that meets the floor resumes them:\n"
                )),
                None => out.push_str(
                    "Each definition's floor: a release below it stores the definition \
                     paused, and its target stays empty:\n",
                ),
            }
            for definition in above {
                out.push_str(&format!(
                    "  {} (floor {}){}\n",
                    definition.target,
                    definition.floor,
                    if definition.one_to_one {
                        ": 1-1, so after rolling forward it is dropped and defined again, \
                         not resumed"
                    } else {
                        ""
                    }
                ));
            }
        }
        out.trim_end().to_string()
    }
}

/// `items` under `heading`, one per line; nothing when there are none.
fn list(out: &mut String, heading: &str, items: &[String]) {
    if !items.is_empty() {
        out.push_str(&format!("{heading}:\n"));
        for item in items {
            out.push_str(&format!("  {item}\n"));
        }
    }
}

/// `to`, checked: a release before this binary's `version` that restores a
/// queue.
fn check_to(to: Option<&str>, version: &str) -> Result<(), Error> {
    let Some(to) = to else {
        return Ok(());
    };
    if crate::release_version::ReleaseVersion::parse(to).is_none() {
        return Err(Error::RollbackTarget(format!(
            "`{to}` isn't a release version; name the release to roll back to, as `0.3.1`"
        )));
    }
    if !handover::newer(version, to) {
        return Err(Error::RollbackTarget(format!(
            "release {to} isn't older than this binary (version {version}); `rollback` hands the \
             instance to an earlier release. To run {to}, run `migrate` with it"
        )));
    }
    if handover::newer(OLDEST_RESTORING_RELEASE, to) {
        return Err(Error::RollbackTarget(format!(
            "release {to} is older than {OLDEST_RESTORING_RELEASE}, the first release that \
             restores the definitions `rollback` queues; roll back to \
             {OLDEST_RESTORING_RELEASE} or later"
        )));
    }
    Ok(())
}

/// What `leave` would do to `config`'s instance, read now, without changing
/// anything. Refuses as `leave` does: below the catalog floor, from a
/// version that doesn't own the instance, and a `to` it can't roll back to.
pub(crate) async fn plan(
    pool: &Pool,
    config: &Config,
    leave: &Leave,
    grace: Duration,
) -> Result<LeavePlan, TrellisError> {
    let client = pool.get().await?;
    refuse_unless_owner(&**client, config, grace).await?;
    read_plan(&**client, config, leave).await
}

/// This binary may leave `config`'s instance: it meets the catalog floor
/// and owns the instance.
async fn refuse_unless_owner(
    client: &impl GenericClient,
    config: &Config,
    grace: Duration,
) -> Result<(), TrellisError> {
    let version = config.binary_version();
    if let Some(refused) =
        crate::migrate::below_catalog_floor(client, config.schema(), version).await?
    {
        return Err(refused.into_error().into());
    }
    let observed = handover::observe(client, config.schema(), false).await?;
    if !observed.owned_by(version) {
        return Err(TrellisError::NotOwner(observed.not_owner(version, grace)));
    }
    Ok(())
}

/// [`LeavePlan`] for `config`'s instance, whose owner is this binary.
async fn read_plan(
    client: &impl GenericClient,
    config: &Config,
    leave: &Leave,
) -> Result<LeavePlan, TrellisError> {
    let schema = config.schema();
    let to = match leave {
        Leave::Rollback { to } => to.clone(),
        Leave::Uninstall => None,
    };
    check_to(to.as_deref(), config.binary_version())?;
    let recorded = crate::dump::recorded_definitions(client, schema).await?;
    let ledgers = crate::dump::existing_ledgers(client, &recorded).await?;
    let mut targets = Vec::new();
    for definition in &recorded {
        let Some((target_schema, target)) = definition.target_table.split_once('.') else {
            continue;
        };
        if let Some(qualified) = existing(client, target_schema, target).await?
            && !targets.contains(&qualified)
        {
            targets.push(qualified);
        }
    }
    let mut quoted_ledgers = Vec::new();
    for (target_schema, ledger) in &ledgers {
        quoted_ledgers.extend(existing(client, target_schema, ledger).await?);
    }
    let ledger_targets: Vec<String> = ledgers
        .iter()
        .map(|(target_schema, ledger)| {
            let target = ledger
                .strip_suffix(crate::defs::ledger::LEDGER_SUFFIX)
                .unwrap_or(ledger);
            format!("{target_schema}.{target}")
        })
        .collect();
    let definitions = match leave {
        Leave::Rollback { .. } => restore_order_targets(&recorded)
            .into_iter()
            .map(|(target, floor)| LeftDefinition {
                one_to_one: ledger_targets.contains(&target),
                target,
                floor,
            })
            .collect(),
        Leave::Uninstall => Vec::new(),
    };
    Ok(LeavePlan {
        schema: schema.to_string(),
        captured_tables: captured_tables(client, schema).await?,
        ledgers: quoted_ledgers,
        targets,
        definitions,
        to,
        rollback: matches!(leave, Leave::Rollback { .. }),
    })
}

/// `(target, floor)` of each of `recorded`, in the restore queue's order.
fn restore_order_targets(recorded: &[crate::dump::Recorded]) -> Vec<(String, String)> {
    crate::dump::restore_order(recorded.to_vec())
        .into_iter()
        .map(|definition| (definition.target_table, definition.floor_version))
        .collect()
}

/// `schema.table` quoted for SQL as Postgres quotes it (only where a name
/// needs it), when the table exists.
async fn existing(
    client: &impl GenericClient,
    schema: &str,
    table: &str,
) -> Result<Option<String>, tokio_postgres::Error> {
    Ok(client
        .query_opt(
            "select format('%I.%I', $1::text, $2::text) \
             where to_regclass(format('%I.%I', $1::text, $2::text)) is not null",
            &[&schema, &table],
        )
        .await?
        .map(|row| row.get(0)))
}

/// Each table outside `schema` that has a trigger running one of `schema`'s
/// functions (a capture trigger), quoted and schema-qualified, by name.
/// Each partition carries its own.
async fn captured_tables(
    client: &impl GenericClient,
    schema: &str,
) -> Result<Vec<String>, tokio_postgres::Error> {
    Ok(client
        .query(
            "select distinct format('%I.%I', tn.nspname, c.relname) as qualified \
             from pg_catalog.pg_trigger t \
             join pg_catalog.pg_proc p on p.oid = t.tgfoid \
             join pg_catalog.pg_namespace n on n.oid = p.pronamespace \
             join pg_catalog.pg_class c on c.oid = t.tgrelid \
             join pg_catalog.pg_namespace tn on tn.oid = c.relnamespace \
             where n.nspname = $1 and tn.oid <> n.oid \
               and not t.tgisinternal and t.tgparentid = 0 \
             order by qualified",
            &[&schema],
        )
        .await?
        .iter()
        .map(|row| row.get(0))
        .collect())
}

/// Leaves `config`'s instance as `leave` says (see the module docs), and
/// returns what it did. Refuses, changing nothing, below the catalog floor,
/// from a version that doesn't own the instance (`T0220`), and a `to` it
/// can't roll back to.
pub(crate) async fn leave(
    pool: &Pool,
    config: &Config,
    leave: &Leave,
    grace: Duration,
) -> Result<LeavePlan, TrellisError> {
    if let Leave::Rollback { to } = leave {
        check_to(to.as_deref(), config.binary_version())?;
    }
    // A claim's scope: every transaction here is unfenced, since this
    // session holds the handover lock exclusive (`crate::fence::claiming`).
    crate::fence::claiming(async {
        let mut lock = identity::AttachLock::acquire(pool).await?;
        let left = leave_under_attach_lock(lock.client(), config, leave, grace).await;
        lock.release().await;
        left
    })
    .await
}

async fn leave_under_attach_lock(
    client: &mut tokio_postgres::Client,
    config: &Config,
    leave: &Leave,
    grace: Duration,
) -> Result<LeavePlan, TrellisError> {
    let key = handover::handover_lock_key(config.schema());
    client
        .execute("select pg_advisory_lock($1)", &[&key])
        .await?;
    let left = leave_under_handover(client, config, leave, grace).await;
    let _ = client
        .execute("select pg_advisory_unlock($1)", &[&key])
        .await;
    left
}

async fn leave_under_handover(
    client: &mut tokio_postgres::Client,
    config: &Config,
    leave: &Leave,
    grace: Duration,
) -> Result<LeavePlan, TrellisError> {
    let schema = config.schema();
    refuse_unless_owner(&*client, config, grace).await?;
    let plan = read_plan(&*client, config, leave).await?;
    let appendix = match leave {
        Leave::Rollback { .. } => {
            let recorded = crate::dump::recorded_definitions(&*client, schema).await?;
            Some(crate::dump::queue_appendix(schema, recorded))
        }
        Leave::Uninstall => None,
    };
    let hold = format!(
        "comment on schema {} is {}",
        quote_ident(schema),
        crate::pool::quote_literal(&handover::rollback_hold_comment(config.binary_version()))
    );
    client.batch_execute(&hold).await?;
    crate::instance_log::info!(
        "{}: wrote the version hold; dropping the capture triggers of {} tables",
        what(leave),
        plan.captured_tables.len()
    );

    let deadline = crate::deadline::current().map(|d| crate::clock::now() + d.remaining());
    for table in &plan.captured_tables {
        drop_capture_triggers(client, schema, table, deadline).await?;
    }

    let mut wipe = format!("drop schema {} cascade;", quote_ident(schema));
    for ledger in &plan.ledgers {
        wipe.push_str(&format!(" drop table if exists {ledger};"));
    }
    match (leave, &appendix) {
        (Leave::Rollback { .. }, Some(appendix)) => {
            if !plan.targets.is_empty() {
                wipe.push_str(&format!(" truncate {};", plan.targets.join(", ")));
            }
            wipe.push('\n');
            wipe.push_str(appendix);
            wipe.push_str(&hold);
        }
        _ => {
            for target in &plan.targets {
                wipe.push_str(&format!(" drop table if exists {target};"));
            }
        }
    }
    let mut retry = DdlRetry::new(what(leave), USER_TABLE_DDL_LOCK_TIMEOUT, deadline);
    loop {
        match run_locked(client, &wipe, retry.lock_timeout()).await {
            Err(err) if locks::is_lock_not_available(&err) => {
                if !retry.again(&err).await {
                    return Err(gave_up(leave, err));
                }
            }
            outcome => {
                outcome?;
                break;
            }
        }
    }
    crate::instance_log::info!(
        "{}: done; {} targets {}",
        what(leave),
        plan.targets.len(),
        match leave {
            Leave::Rollback { .. } => "emptied and the definitions queued",
            Leave::Uninstall => "dropped",
        }
    );
    Ok(plan)
}

fn what(leave: &Leave) -> &'static str {
    match leave {
        Leave::Rollback { .. } => "rollback",
        Leave::Uninstall => "uninstall",
    }
}

/// The lock wait that outlasted the call's deadline, as the call's error.
fn gave_up(leave: &Leave, err: tokio_postgres::Error) -> TrellisError {
    crate::instance_log::warn!(
        "{} ran out of time waiting for a table lock; run it again: {err}",
        what(leave)
    );
    TrellisError::Engine(Error::Connect(err))
}

/// Drops `table`'s triggers that run `schema`'s functions, in one
/// transaction per attempt under the capture install's lock budget, retried
/// until it lands or the next attempt couldn't end by `deadline`.
async fn drop_capture_triggers(
    client: &mut tokio_postgres::Client,
    schema: &str,
    table: &str,
    deadline: Option<std::time::Instant>,
) -> Result<(), TrellisError> {
    let triggers: Vec<String> = client
        .query(
            "select t.tgname::text from pg_catalog.pg_trigger t \
             join pg_catalog.pg_proc p on p.oid = t.tgfoid \
             join pg_catalog.pg_namespace n on n.oid = p.pronamespace \
             where t.tgrelid = $1::text::regclass and n.nspname = $2 \
               and not t.tgisinternal and t.tgparentid = 0 \
             order by 1",
            &[&table, &schema],
        )
        .await?
        .iter()
        .map(|row| row.get(0))
        .collect();
    if triggers.is_empty() {
        return Ok(());
    }
    let sql: String = triggers
        .iter()
        .map(|trigger| {
            format!(
                "drop trigger if exists {} on {table};",
                quote_ident(trigger)
            )
        })
        .collect();
    let mut retry = DdlRetry::new(
        "drop capture triggers",
        USER_TABLE_DDL_LOCK_TIMEOUT,
        deadline,
    );
    loop {
        match run_locked(client, &sql, retry.lock_timeout()).await {
            Err(err) if locks::is_lock_not_available(&err) => {
                if !retry.again(&err).await {
                    return Err(TrellisError::Engine(Error::Connect(err)));
                }
            }
            outcome => return Ok(outcome?),
        }
    }
}

/// `sql` in one transaction whose lock waits each end after `lock_timeout`.
async fn run_locked(
    client: &mut tokio_postgres::Client,
    sql: &str,
    lock_timeout: Duration,
) -> Result<(), tokio_postgres::Error> {
    let txn = crate::fence::begin(client).await?;
    locks::set_local_lock_timeout(&*txn, lock_timeout).await?;
    txn.batch_execute(sql).await?;
    txn.commit().await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn to_must_be_an_earlier_release_that_restores_a_queue() {
        assert!(check_to(None, "0.5.0").is_ok());
        assert!(check_to(Some("0.4.0"), "0.5.0").is_ok());
        assert!(check_to(Some("0.2.0"), "0.5.0").is_ok());
        for (to, says) in [
            ("latest", "isn't a release version"),
            ("0.5.0", "isn't older"),
            ("0.6.0", "isn't older"),
            ("0.1.0", "older than 0.2.0"),
        ] {
            let err = check_to(Some(to), "0.5.0").expect_err(to);
            assert_eq!(err.error_id().to_string(), "T0257");
            assert!(err.to_string().contains(says), "{to}: {err}");
        }
    }

    fn plan(to: Option<&str>) -> LeavePlan {
        let definition = |target: &str, floor: &str, one_to_one| LeftDefinition {
            target: target.to_string(),
            floor: floor.to_string(),
            one_to_one,
        };
        LeavePlan {
            schema: "trellis".to_string(),
            captured_tables: Vec::new(),
            ledgers: Vec::new(),
            targets: Vec::new(),
            definitions: vec![
                definition("public.a", "0.2.0", false),
                definition("public.b", "0.4.0", true),
                definition("public.c", "0.5.0", false),
            ],
            to: to.map(str::to_string),
            rollback: true,
        }
    }

    #[test]
    fn rollback_reports_the_floors_above_to_or_every_floor_without_it() {
        let targets = |plan: &LeavePlan| -> Vec<String> {
            plan.above_to().iter().map(|d| d.target.clone()).collect()
        };
        assert_eq!(targets(&plan(None)), ["public.a", "public.b", "public.c"]);
        assert_eq!(targets(&plan(Some("0.3.1"))), ["public.b", "public.c"]);
        assert_eq!(targets(&plan(Some("0.4.0"))), ["public.c"]);
    }

    #[test]
    fn describe_names_what_each_command_drops_and_the_floors_above_to() {
        let mut rollback = plan(Some("0.3.1"));
        rollback.targets = vec!["public.a".to_string()];
        let text = rollback.describe();
        assert!(text.contains("Empties the targets"), "{text}");
        assert!(text.contains("restore queue of 3 definitions"), "{text}");
        assert!(text.contains("Release 0.3.1 won't run these"), "{text}");
        assert!(!text.contains("public.a (floor"), "{text}");
        assert!(
            text.contains("public.b (floor 0.4.0): 1-1, so after rolling forward"),
            "{text}"
        );
        assert!(
            text.contains("  public.c (floor 0.5.0)\n")
                || text.ends_with("  public.c (floor 0.5.0)")
        );

        let uninstall = LeavePlan {
            definitions: Vec::new(),
            rollback: false,
            ..rollback
        };
        let text = uninstall.describe();
        assert!(text.contains("Drops the targets:\n  public.a"), "{text}");
        assert!(text.ends_with("Drops schema trellis."), "{text}");
        assert!(!text.contains("floor"), "{text}");
    }
}
