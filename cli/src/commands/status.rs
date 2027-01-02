//! `trellis status [--database-url <URL>]` — a one-shot, read-only snapshot
//! of what's registered against the configured database.
//!
//! This command never calls `.migrate()`: `status` is safe to run at any
//! time, including against a database an operator doesn't expect to change.
//! On an unmigrated database the Postgres "relation does not exist" error
//! surfaces as-is.
//!
//! What this prints: every registered transform definition
//! ([`Trellis::definitions`]) — id, tables, `created_at`, and its whole-
//! keyspace lifecycle status (`TransformStatus`), plus, on a
//! line of its own, the failure of its source's backfill if that keeps
//! failing (`backfill_failure`), on another why the drain
//! halted on it, if it did (`halt`), on another why it is paused otherwise
//! (its `capture_failure`, such as the floor a release below it paused it
//! for, ADR-0024) or why capture of a table it reads keeps failing while it
//! isn't paused, on another the lock that capture waits for
//! (`capture_wait`), and on another the page the
//! drain keeps failing on with nothing charged or paused, if one holds it
//! back (`drain_failure` from [`Trellis::status`]), and one per
//! source index it lacks (`source_index_gaps`), and one per node of its partitioned
//! source it is being corrected for (`correcting`, ADR-0017), and one per
//! column of its own that is paused ([`Trellis::quarantined`]): a paused
//! column leaves the definition `live`, so only that line shows it. Then the
//! ring line ([`Trellis::ring_status`]), with its warning under it.
//!
//! [`Trellis::poisoned_since`] is called with `UNIX_EPOCH` as the
//! watermark. The `poison` table (`trellis::staging::quarantine`) is a live
//! marker of which `(src_table, key)` pairs are *currently* held for which
//! definition, not an append-only log: rows are deleted on release. So
//! `poisoned_since(UNIX_EPOCH)` returns exactly the outstanding quarantine
//! set.

use std::time::{SystemTime, UNIX_EPOCH};
use trellis::{
    CaptureFailure, CaptureFailureKind, CaptureWait, Config, CorrectingNode, DefinitionStatus,
    DefinitionSummary, DrainFailure, ExtremeIndexGap, IndexRole, JoinBuildStep, JoinSide,
    JoinSidePart, JoinStatus, OneToOneBuildStep, PendingFanOut, QuarantineEntry, QuarantineState,
    QuarantineTarget, RingStatus, RingWarning, SourceIndexGap, Trellis, TrellisError,
    TrellisOptions,
};

use super::release::shell_quote;

/// Help text for `trellis status -h`/`--help`, and prefixed to any
/// argument-parsing error so a mistake also shows correct usage.
pub const USAGE: &str = "\
Usage: trellis status [--database-url <URL>] [--ring-warn-bytes <BYTES>]

Prints every registered TRANSFORM definition with its lifecycle status and
any warnings, then the staging ring's size and the age of its oldest
undrained change, then the source rows held in quarantine. Read-only:
unlike `apply`/`run`, this does not apply pending migrations, so it fails
plainly against a database with no Trellis schema yet. Needs no Trellis
process running.

Options:
  --ring-warn-bytes <BYTES>  Warn when the ring is larger than this many
                             bytes (default 1073741824, 1 GiB; 0 checks no
                             size). It also warns when its oldest undrained
                             change is more than 5 minutes old.
  -d, --database-url <URL>  Postgres connection string. May be given before
                             or after the subcommand name. Falls back to
                             TRELLIS_DATABASE_URL, then PGHOST/PGPORT/PGUSER/
                             PGPASSWORD/PGDATABASE, if omitted.
  -h, --help                 Print this help and exit.
";

/// A parsed `status` invocation, once `--database-url`/`-d` has been pulled
/// out of argv by the caller (see `connection::extract_database_url`).
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Args {
    /// `--ring-warn-bytes`; `None` keeps the library default.
    pub ring_warn_bytes: Option<u64>,
}

/// Parses the remaining args after `--database-url`/`-d` (and the `status`
/// subcommand name itself) have been stripped. Any other argument is a usage
/// error rather than something silently ignored.
pub fn parse(args: &[String]) -> Result<Args, String> {
    let (ring_warn_bytes, rest) = take_ring_warn_bytes(args, USAGE)?;
    if rest.is_empty() {
        Ok(Args { ring_warn_bytes })
    } else {
        Err(format!(
            "{USAGE}\nerror: trellis status takes no arguments, got {}: {:?}",
            rest.len(),
            rest
        ))
    }
}

/// Pulls `--ring-warn-bytes <BYTES>` (at most once) out of `args`, returning
/// its value and the arguments left; `usage` prefixes an error.
pub fn take_ring_warn_bytes(
    args: &[String],
    usage: &str,
) -> Result<(Option<u64>, Vec<String>), String> {
    let mut bound = None;
    let mut rest = Vec::new();
    let mut iter = args.iter();
    while let Some(arg) = iter.next() {
        if arg != "--ring-warn-bytes" {
            rest.push(arg.clone());
            continue;
        }
        if bound.is_some() {
            return Err(format!(
                "{usage}\nerror: --ring-warn-bytes may only be specified once"
            ));
        }
        let value = iter.next().ok_or_else(|| {
            format!("{usage}\nerror: --ring-warn-bytes requires a value, e.g. --ring-warn-bytes 0")
        })?;
        bound = Some(value.parse::<u64>().map_err(|_| {
            format!(
                "{usage}\nerror: --ring-warn-bytes expects a whole number of bytes, got {value:?}"
            )
        })?);
    }
    Ok((bound, rest))
}

/// Connects (without migrating), prints the definition listing and the
/// quarantined rows, then disconnects.
///
/// `shutdown` is called even if the listing failed; the earlier error
/// takes priority over a shutdown failure when both occur.
pub async fn run(args: Args, database_url: Option<String>) -> Result<String, String> {
    let config = Config::resolve(database_url).map_err(|err| err.to_string())?;
    let mut options = TrellisOptions::default();
    if let Some(bound) = args.ring_warn_bytes {
        options.ring_warn_bytes = bound;
    }
    let trellis = Trellis::connect(config, options)
        .await
        .map_err(|err| err.to_string())?;

    let outcome = report(&trellis).await;
    let shutdown_outcome = trellis.shutdown().await.map_err(|err| err.to_string());

    let message = outcome?;
    shutdown_outcome?;
    Ok(message)
}

/// Builds the full human-readable status report: definitions, poisoned keys,
/// then the quarantined source rows.
async fn report(trellis: &Trellis) -> Result<String, String> {
    let definitions = match trellis.definitions().await {
        Ok(definitions) => definitions,
        // ADR-0023: this binary's migrations haven't run, and the catalog
        // can't be read until they do.
        Err(TrellisError::MigrationsPending { pending, error }) => {
            return Ok(format!(
                "Migrations pending: {pending}\n\nThe definitions can't be read until they \
                 run: {error}\n"
            ));
        }
        Err(err) => return Err(err.to_string()),
    };
    // `definitions()` doesn't carry a drain failure, the source index gaps
    // or the nodes under correction, so each definition's own status
    // is read for them, by the qualified target name `definitions()` lists.
    let mut listed = Vec::with_capacity(definitions.len());
    // Every paused column, of every definition: one small read of the
    // sparse `column_status` table. A paused column leaves its definition
    // `live`, so the definition's own status can't show it.
    let quarantined = trellis.quarantined().await.map_err(|err| err.to_string())?;
    // ADR-0023: set while another Trellis version owns the instance.
    let mut handover = None;
    // ADR-0024: set while this binary is below the catalog floor.
    let mut below_floor = None;
    // ADR-0023: set while this binary's migrations haven't run.
    let mut pending = None;
    for def in definitions {
        let status = trellis
            .status(&def.target_table)
            .await
            .map_err(|err| err.to_string())?;
        if handover.is_none() {
            handover = status.as_ref().and_then(|s| s.version_handover.clone());
        }
        if below_floor.is_none() {
            below_floor = status.as_ref().and_then(|s| s.below_catalog_floor.clone());
        }
        if pending.is_none() {
            pending = status.as_ref().and_then(|s| s.migrations_pending.clone());
        }
        let paused_columns = paused_columns_of(&quarantined, &def.target_table);
        let mut warnings = status.map_or_else(StatusWarnings::default, StatusWarnings::from);
        // Also for a definition `status()` finds no row for (dropped since
        // the listing): its columns are read apart from it.
        warnings.paused_columns = paused_columns;
        listed.push((def, warnings));
    }
    let poisoned = trellis
        .poisoned_since(UNIX_EPOCH)
        .await
        .map_err(|err| err.to_string())?;
    let unindexed = trellis
        .unindexed_ring_slots()
        .await
        .map_err(|err| err.to_string())?;
    // Read apart from any definition's status, so it is printed with none.
    let ring = trellis.ring_status().await.map_err(|err| err.to_string());

    let mut out = String::new();
    if let Some(seen) = below_floor {
        out.push_str(&format!("Standing by: {seen}\n\n"));
    }
    if let Some(seen) = handover {
        out.push_str(&format!("Standing by: {seen}\n\n"));
    }
    if let Some(pending) = pending {
        out.push_str(&format!("Migrations pending: {pending}\n\n"));
    }
    out.push_str(&format_unindexed_ring_slots(&unindexed));
    out.push_str("Transform definitions:\n");
    out.push_str(&format_definitions(&listed));
    out.push('\n');
    out.push_str(&format_ring(&ring));
    out.push('\n');
    out.push_str(&format_poisoned(&poisoned));

    Ok(out)
}

/// The ring slots without their `row_txid` index, on one line, or nothing
/// when every slot has it.
fn format_unindexed_ring_slots(slots: &[i16]) -> String {
    if slots.is_empty() {
        return String::new();
    }
    let tables: Vec<String> = slots.iter().map(|slot| format!("seg_{slot}")).collect();
    format!(
        "Ring slots without their row_txid index: {} (read by sequential scan until the \
         staging worker builds it)\n\n",
        tables.join(", ")
    )
}

/// The ring line, and under it the ring's warning if it has one.
fn format_ring(ring: &Result<RingStatus, String>) -> String {
    let ring = match ring {
        Ok(ring) => ring,
        Err(err) => return format!("Ring: unreadable: {err}\n"),
    };
    let oldest = match ring.oldest_undrained_age {
        Some(age) => format!("oldest undrained change {}", format_age(age)),
        None => "nothing undrained".to_string(),
    };
    let mut out = format!("Ring: {}; {oldest}\n", format_bytes(ring.bytes));
    if let Some(pending) = &ring.pending_fan_out {
        out.push_str(&format!("JOIN {}\n", format_fan_out(pending)));
    }
    if let Some(warning) = ring_warning(ring) {
        out.push_str(&format!("  warning: {warning}\n"));
    }
    out
}

/// What the ring's warning says, `None` without one: its size against the
/// bound, then the cause and where to look.
pub fn ring_warning(ring: &RingStatus) -> Option<String> {
    let warning = ring.warning.as_ref()?;
    let over = ring.warn_bytes > 0 && ring.bytes > ring.warn_bytes;
    let size = if over {
        format!(
            "ring is {} (ring_warn_bytes {})",
            format_bytes(ring.bytes),
            format_bytes(ring.warn_bytes)
        )
    } else {
        format!("ring is {}", format_bytes(ring.bytes))
    };
    let age = ring
        .oldest_undrained_age
        .map(format_age)
        .unwrap_or_default();
    let cause = match warning {
        RingWarning::DrainBehind { tables } => format!(
            "oldest undrained change is {age} old ({}): the drain is behind, no worker \
             runs, or a page is stuck; see drain_failure",
            tables.join(", ")
        ),
        RingWarning::ReclaimWaiting { writers, lockers } => {
            let mut cause = "rotation waits on a ring slot unreclaimed for over 5 minutes, and \
                             the active slot grows"
                .to_string();
            if !writers.is_empty() {
                cause.push_str("; ring writers open since before it rotated: ");
                cause.push_str(&writers.join("; "));
            }
            if !lockers.is_empty() {
                cause.push_str("; sessions locking the slot: ");
                cause.push_str(&lockers.join("; "));
            }
            if writers.is_empty() && lockers.is_empty() {
                cause.push_str("; whatever held it has let go since");
            }
            cause
        }
        RingWarning::OverBound => {
            "no change has waited 5 minutes: capture is outrunning the drain, a large \
             write just landed, or a stall began less than 5 minutes ago"
                .to_string()
        }
        other => format!("{other:?}"),
    };
    Some(format!("{size}: {cause}"))
}

/// `bytes` in 1024-based units, labelled as `pg_size_pretty` labels them:
/// one decimal under 10 of a unit, whole units from there.
fn format_bytes(bytes: u64) -> String {
    const UNITS: [&str; 4] = ["kB", "MB", "GB", "TB"];
    if bytes < 1024 {
        return format!("{bytes} bytes");
    }
    let mut value = bytes as f64 / 1024.0;
    let mut unit = 0;
    while value >= 1024.0 && unit + 1 < UNITS.len() {
        value /= 1024.0;
        unit += 1;
    }
    if value < 10.0 {
        format!("{value:.1} {}", UNITS[unit])
    } else {
        format!("{value:.0} {}", UNITS[unit])
    }
}

/// `fan-out pending: 3 markers, oldest 4 min`: the work a 1-1 JOIN's joined
/// table changes left, which the target rows reading them wait on. No age
/// when none of the markers knows its source change's time.
fn format_fan_out(pending: &PendingFanOut) -> String {
    let oldest = pending
        .oldest_age
        .map(|age| format!(", oldest {}", format_age(age)))
        .unwrap_or_default();
    format!(
        "fan-out pending: {} marker{}{oldest}",
        pending.count,
        if pending.count == 1 { "" } else { "s" },
    )
}

/// An age in seconds under two minutes, minutes under two hours, else hours.
fn format_age(age: std::time::Duration) -> String {
    let secs = age.as_secs();
    if secs < 120 {
        format!("{secs} s")
    } else if secs < 120 * 60 {
        format!("{} min", secs / 60)
    } else {
        format!("{} h", secs / 3600)
    }
}

fn format_poisoned(poisoned: &[trellis::PoisonEntry]) -> String {
    if poisoned.is_empty() {
        return "Quarantined source rows: none\n".to_string();
    }
    let mut out = format!("Quarantined source rows: {}\n", poisoned.len());
    // The transform, table and key are quoted for a POSIX shell where they
    // need it (`release::shell_quote`), so each pastes into `trellis
    // release` as the engine reports it. The error is only read, so
    // it keeps Rust's escaping, which holds it on one line.
    for entry in poisoned {
        out.push_str(&format!(
            "  transform={} table={} key={} error={:?}\n",
            shell_quote(&entry.transform),
            shell_quote(&entry.src_table),
            shell_quote(&entry.key),
            entry.last_error
        ));
    }
    out.push_str(
        "  Fix the cause, then release a key with \
         `trellis release <transform> <table> <key>`, pasting each as shown \
         (quoted for the shell where it needs it).\n",
    );
    out
}

/// What a definition's [`Trellis::status`] reports that its summary doesn't.
#[derive(Debug, Default)]
struct StatusWarnings {
    drain_failure: Option<DrainFailure>,
    correcting: Vec<CorrectingNode>,
    source_index_gaps: Vec<SourceIndexGap>,
    extreme_index_gaps: Vec<ExtremeIndexGap>,
    join: Option<JoinStatus>,
    pending_fan_out: Option<PendingFanOut>,
    paused_upstream_columns: Vec<String>,
    /// The definition's own paused columns: its fuse tripped, or `PAUSE
    /// TRANSFORM t.col` froze it, or it reads one that is paused. The
    /// definition itself keeps reading `live`.
    paused_columns: Vec<PausedColumn>,
    /// The oldest release that can run the definition (ADR-0024).
    floor: Option<String>,
    /// Why capture or a resume holds it paused, other than a halt: its
    /// `capture_failure`, such as the reason a release below its floor
    /// paused it (ADR-0024).
    paused: Option<CaptureFailure>,
    /// Its `capture_failure` while it isn't paused: a table it reads whose
    /// capture every pass fails on and retries.
    capture_failing: Option<CaptureFailure>,
    /// The lock the capture of a table it reads waits for.
    capture_wait: Option<CaptureWait>,
}

impl From<DefinitionStatus> for StatusWarnings {
    fn from(status: DefinitionStatus) -> StatusWarnings {
        // A halt is on the summary's own line already.
        let failure = status
            .capture_failure
            .filter(|failure| failure.kind != CaptureFailureKind::Halt);
        let (paused, capture_failing) = if status.status.is_frozen() {
            (failure, None)
        } else {
            (None, failure)
        };
        StatusWarnings {
            drain_failure: status.drain_failure,
            correcting: status.correcting,
            source_index_gaps: status.source_index_gaps,
            extreme_index_gaps: status.extreme_index_gaps,
            join: status.join,
            pending_fan_out: status.pending_fan_out,
            paused_upstream_columns: status.paused_upstream_columns,
            paused_columns: Vec::new(),
            floor: Some(status.floor),
            paused,
            capture_failing,
            capture_wait: status.capture_wait,
        }
    }
}

/// One paused column of a definition ([`Trellis::quarantined`]).
#[derive(Clone, Debug, PartialEq, Eq)]
struct PausedColumn {
    /// The bare target table, as `RESUME TRANSFORM <transform>.<column>` names it.
    transform: String,
    column: String,
    paused_at: Option<SystemTime>,
    /// `None` for a column paused with no failure of its own: frozen by
    /// `PAUSE TRANSFORM t.col`, or because an upstream column it reads is.
    last_error: Option<String>,
}

/// The paused columns among `entries` that belong to the definition whose
/// qualified target is `target_table` (`schema.table`). `column_status` keys a
/// column by the bare table name, as [`Trellis::quarantined`] reports it.
fn paused_columns_of(entries: &[QuarantineEntry], target_table: &str) -> Vec<PausedColumn> {
    let bare = target_table.split('.').nth(1).unwrap_or(target_table);
    entries
        .iter()
        .filter(|entry| entry.state == QuarantineState::Paused)
        .filter_map(|entry| match &entry.target {
            QuarantineTarget::Column(transform, column) if transform == bare => {
                Some(PausedColumn {
                    transform: transform.clone(),
                    column: column.clone(),
                    paused_at: entry.paused_at,
                    last_error: entry.last_error.clone(),
                })
            }
            _ => None,
        })
        .collect()
}

/// The line a paused column gets under its definition: its error and the
/// remedy. The error keeps Rust's escaping, which holds it on one line.
fn format_paused_column(column: &PausedColumn) -> String {
    let since = column.paused_at.map_or(String::new(), |at| {
        format!(" since {}", format_timestamp(at))
    });
    let cause = match &column.last_error {
        Some(error) => format!("error={error:?}"),
        None => "no error of its own (paused by an operator, or an upstream column it reads is)"
            .to_string(),
    };
    format!(
        "    column {} paused{since}: {cause}; the column is no longer updated; once the cause is \
         fixed, run `RESUME TRANSFORM {}.{}`\n",
        column.column, column.transform, column.column
    )
}

/// One line per definition, each followed by an indented line per thing
/// holding it back: a failing backfill, a halt, what its tables' capture
/// fails on or waits for, and the drain failure its status reports, if any;
/// then one per node it is being corrected for, and one per source index it
/// lacks.
fn format_definitions(definitions: &[(DefinitionSummary, StatusWarnings)]) -> String {
    if definitions.is_empty() {
        return "  no transform definitions registered\n".to_string();
    }
    definitions
        .iter()
        .map(|(def, warnings)| {
            // The floor is what an operator reads before a rollback: each
            // definition above the release rolled back to is dropped first.
            let floor = warnings
                .floor
                .as_ref()
                .map_or(String::new(), |floor| format!(" floor={floor}"));
            let mut line = format!(
                "  target={} status={}{floor} created_at={}\n",
                def.target_table,
                def.status.as_str(),
                format_timestamp(def.created_at)
            );
            // A failing backfill is retried after a
            // backoff, narrowed to the key that fails it, or charged until
            // the definition pauses. While it fails, this line is
            // where the error, attempts and next attempt show; the status
            // alone still reads `backfilling`.
            if let Some(failure) = &def.backfill_failure {
                line.push_str(&format!(
                    "    backfill of {} failing: attempts={} next_attempt_at={} error={:?}\n",
                    failure.source_table,
                    failure.attempts,
                    format_timestamp(failure.next_attempt_at),
                    failure.last_error
                ));
            }
            // The drain halted on it, so it stays paused until
            // the cause is fixed and it is resumed.
            if let Some(halt) = &def.halt {
                line.push_str(&format!(
                    "    halted on {} at {}: error={:?}\n",
                    halt.source_table,
                    format_timestamp(halt.detected_at),
                    halt.error
                ));
            }
            // Why it is paused, other than a halt: its remedy is in the
            // reason (a release below its floor names the release to roll
            // forward to, ADR-0024).
            if let Some(paused) = &warnings.paused {
                line.push_str(&format!(
                    "    paused reading {} since {}: error={:?}\n",
                    paused.source_table,
                    format_timestamp(paused.detected_at),
                    paused.error
                ));
            }
            // Capture of a table it reads pauses nobody by failing or
            // waiting, so the status alone can read `live` while changes
            // to the table's partitions aren't picked up.
            if let Some(failure) = &warnings.capture_failing {
                line.push_str(&format!(
                    "    capture failing on {} since {}: error={:?}\n",
                    failure.source_table,
                    format_timestamp(failure.detected_at),
                    failure.error
                ));
            }
            if let Some(wait) = &warnings.capture_wait {
                line.push_str(&format!(
                    "    capture {} on {} waiting for a lock since {}: blockers={:?}\n",
                    wait.operation,
                    wait.table,
                    format_timestamp(wait.waiting_since),
                    wait.blockers
                ));
            }
            // A page the drain keeps failing on holds the definition's
            // target back without pausing it, so its status alone can read
            // `live`. Every drain pass retries the page until the cause the
            // error names is fixed.
            if let Some(failure) = &warnings.drain_failure {
                line.push_str(&format_drain_failure(failure));
            }
            // ADR-0017: why a definition reads `backfilling` with no build
            // of its own asked for: a partition of its source was attached,
            // detached, dropped or truncated, and its keys are re-derived.
            for node in &warnings.correcting {
                line.push_str(&format_correcting(node));
            }
            // A source index the target's `self_check` pages by.
            for gap in &warnings.source_index_gaps {
                line.push_str(&format_source_index_gap(gap));
            }
            // A source index a `MIN`/`MAX` probe reads one entry of.
            // Without the `GROUP BY` index too, each probe scans the source.
            let no_group_index = warnings
                .source_index_gaps
                .iter()
                .any(|gap| gap.role == IndexRole::GroupBy);
            for gap in &warnings.extreme_index_gaps {
                line.push_str(&format_extreme_index_gap(gap, no_group_index));
            }
            // Why a `live` definition reads `catching_up`: it reads
            // a paused column of an upstream target, and resuming that column
            // writes through to it.
            if !warnings.paused_upstream_columns.is_empty() {
                line.push_str(&format!(
                    "    reads paused upstream column(s) {}; resuming them brings it back to live\n",
                    warnings.paused_upstream_columns.join(", ")
                ));
            }
            // A column whose fuse tripped (or that was paused) stops
            // updating while the definition keeps its status, so `live`
            // alone would hide it.
            for column in &warnings.paused_columns {
                line.push_str(&format_paused_column(column));
            }
            // Fan-out markers are work the drain owes the target, which the
            // ring line doesn't count.
            if let Some(pending) = &warnings.pending_fan_out {
                line.push_str(&format!("    {}\n", format_fan_out(pending)));
            }
            // A JOIN's hidden tables and the size of its partials.
            if let Some(join) = &warnings.join {
                line.push_str(&format_join(join));
            }
            line
        })
        .collect()
}

fn format_correcting(node: &CorrectingNode) -> String {
    let remaining = node
        .keys_remaining
        .map_or(String::new(), |keys| format!(" keys_remaining={keys}"));
    format!(
        "    correcting {} since={}{}\n",
        node.node,
        format_timestamp(node.since),
        remaining
    )
}

fn format_source_index_gap(gap: &SourceIndexGap) -> String {
    let columns = gap.columns.join(", ");
    let role = gap.role.describe();
    if gap.opted_out {
        format!(
            "    warning: runs without a source index on {} ({columns}) for {role}, as defined \
             WITHOUT SOURCE INDEX; self_check scans the source once per page; {}\n",
            gap.table,
            gap.fix()
        )
    } else {
        format!(
            "    warning: source index on {} ({columns}) for {role} is missing; self_check refuses \
             until it exists; {}\n",
            gap.table,
            gap.fix()
        )
    }
}

/// `no_group_index`: the source lacks the `GROUP BY` index as well, so each
/// probe scans the whole source rather than the group's rows.
fn format_extreme_index_gap(gap: &ExtremeIndexGap, no_group_index: bool) -> String {
    let opted_out = if gap.opted_out {
        ", as defined WITHOUT SOURCE INDEX"
    } else {
        ""
    };
    let scanned = if no_group_index {
        "the whole source"
    } else {
        "the group's rows"
    };
    format!(
        "    warning: no source index on {} ({}) for MIN/MAX({}){opted_out}; a retraction of a \
         group's extreme scans {scanned} instead of reading one index entry; {}\n",
        gap.table,
        gap.columns.join(", "),
        gap.argument,
        gap.fix()
    )
}

fn format_join(join: &JoinStatus) -> String {
    let mut out = String::new();
    if !join.hidden_tables.is_empty() {
        let tables: Vec<String> = join
            .hidden_tables
            .iter()
            .map(|t| format!("{}~{}rows/{}B", t.table, t.estimated_rows, t.bytes))
            .collect();
        out.push_str(&format!("    join tables {}\n", tables.join(" ")));
    }
    if let Some(step) = &join.building {
        out.push_str(&format!("    join build {}\n", format_join_step(step)));
    }
    if let Some(w) = &join.partials_warning {
        out.push_str(&format!(
            "    warning: P holds ~{} rows against ~{} in the fact table; \
             the GROUP BY barely compresses it\n",
            w.partials_rows, w.fact_rows
        ));
    }
    for w in &join.fan_out_warnings {
        out.push_str(&format!(
            "    warning: {} rows of the FROM table share join key {}{}, past the {}: one \
             change of its JOIN row takes seconds to rewrite them all\n",
            w.rows,
            w.key,
            match w.position {
                1 => String::new(),
                n => format!(" at joined position {n}"),
            },
            w.threshold
        ));
    }
    out
}

/// The `M` of a 1-1 `JOIN`'s joined `position`, as `status()` labels it in
/// `hidden_tables`: `M` at position 1, `M2` and on after it.
fn m_label(position: usize) -> String {
    match position {
        1 => "M".to_string(),
        n => format!("M{n}"),
    }
}

/// The step a `JOIN` build runs now or next ([`JoinStatus::building`]).
fn format_join_step(step: &JoinBuildStep) -> String {
    match step {
        JoinBuildStep::Whole => "both sides in one transaction".to_string(),
        JoinBuildStep::Final => "final step (T and the target)".to_string(),
        JoinBuildStep::OneToOne(step) => match step {
            OneToOneBuildStep::JoinedRows { position } => {
                format!("{} pass: the JOIN side's rows", m_label(*position))
            }
            OneToOneBuildStep::JoinedNullKeys { position } => format!(
                "{} pass: the JOIN side's rows keyed with a NULL part",
                m_label(*position)
            ),
            OneToOneBuildStep::JoinedGone { position } => {
                format!("{} pass: entries of rows that are gone", m_label(*position))
            }
            OneToOneBuildStep::PlanningChunks => "planning the FROM side's chunks".to_string(),
            OneToOneBuildStep::Chunks { remaining } => {
                format!("FROM side chunks, {remaining} to run")
            }
            OneToOneBuildStep::SweepStale => "sweep: stale R entries".to_string(),
            OneToOneBuildStep::SweepOrphans => "sweep: target rows no R entry backs".to_string(),
            _ => "an unrecognized step".to_string(),
        },
        JoinBuildStep::Side { side, part } => {
            let side = match side {
                JoinSide::From => "FROM side",
                JoinSide::Joined => "JOIN side",
                _ => "side",
            };
            match part {
                JoinSidePart::Whole => format!("{side} whole"),
                JoinSidePart::Leaf(name) => format!("{side} leaf {name}"),
                JoinSidePart::Remainder => format!("{side} remainder"),
                JoinSidePart::Unroutable => {
                    format!("{side}: its partition tree can't be routed (see the backfill failure)")
                }
                _ => format!("{side}: an unrecognized part"),
            }
        }
        _ => "an unrecognized step".to_string(),
    }
}

fn format_drain_failure(failure: &DrainFailure) -> String {
    let sqlstate = failure
        .sqlstate
        .as_deref()
        .map_or(String::new(), |code| format!(" sqlstate={code}"));
    format!(
        "    drain failing on segment {} ({}): attempts={} since={} last_seen={}{} error={:?}; \
         the ring grows behind it\n",
        failure.seg_seq,
        failure.tables.join(", "),
        failure.attempts,
        format_timestamp(failure.since),
        format_timestamp(failure.last_seen),
        sqlstate,
        failure.error
    )
}

/// Formats a `created_at`/`poisoned_at`-style timestamp as `YYYY-MM-DD
/// HH:MM:SS UTC`. Hand-rolled off [`civil_from_days`] rather than pulling in
/// a date/time crate.
fn format_timestamp(time: SystemTime) -> String {
    match time.duration_since(UNIX_EPOCH) {
        Ok(duration) => {
            let total_secs = duration.as_secs();
            let days = (total_secs / 86_400) as i64;
            let secs_of_day = total_secs % 86_400;
            let (year, month, day) = civil_from_days(days);
            let hour = secs_of_day / 3_600;
            let minute = (secs_of_day % 3_600) / 60;
            let second = secs_of_day % 60;
            format!("{year:04}-{month:02}-{day:02} {hour:02}:{minute:02}:{second:02} UTC")
        }
        Err(_) => "(timestamp before the Unix epoch)".to_string(),
    }
}

/// Converts a day count since the Unix epoch (1970-01-01) into a
/// proleptic-Gregorian `(year, month, day)`. This is Howard Hinnant's public
/// domain `civil_from_days` algorithm (see
/// <http://howardhinnant.github.io/date_algorithms.html>).
fn civil_from_days(z: i64) -> (i64, u32, u32) {
    let z = z + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097); // [0, 146096]
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365; // [0, 399]
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100); // [0, 365]
    let mp = (5 * doy + 2) / 153; // [0, 11]
    let day = (doy - (153 * mp + 2) / 5 + 1) as u32; // [1, 31]
    let month = if mp < 10 { mp + 3 } else { mp - 9 } as u32; // [1, 12]
    let year = if month <= 2 { y + 1 } else { y };
    (year, month, day)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn no_args_parses_to_empty() {
        assert_eq!(parse(&[]).unwrap(), Args::default());
    }

    fn args(args: &[&str]) -> Vec<String> {
        args.iter().map(|arg| arg.to_string()).collect()
    }

    #[test]
    fn ring_warn_bytes_parses_whole_bytes_zero_included() {
        for (value, bound) in [("0", 0), ("1048576", 1 << 20)] {
            assert_eq!(
                parse(&args(&["--ring-warn-bytes", value])).unwrap(),
                Args {
                    ring_warn_bytes: Some(bound)
                }
            );
        }
        for bad in [
            &["--ring-warn-bytes"][..],
            &["--ring-warn-bytes", "1GB"],
            &["--ring-warn-bytes", "-1"],
        ] {
            let err = parse(&args(bad)).unwrap_err();
            assert!(err.contains("--ring-warn-bytes"), "{err}");
        }
        let err = parse(&args(&["--ring-warn-bytes", "1", "--ring-warn-bytes", "2"])).unwrap_err();
        assert!(err.contains("only be specified once"), "{err}");
        let err = parse(&args(&["--ring-warn-bytes", "1", "stray"])).unwrap_err();
        assert!(err.contains("takes no arguments"), "{err}");
    }

    fn ring(bytes: u64, age: Option<u64>, warning: Option<RingWarning>) -> RingStatus {
        trellis::fixture!(RingStatus {
            bytes,
            oldest_undrained_age: age.map(Duration::from_secs),
            warn_bytes: 1 << 30,
            warning,
        })
    }

    #[test]
    fn the_ring_line_shows_its_size_and_oldest_change() {
        assert_eq!(
            format_ring(&Ok(ring(65536, None, None))),
            "Ring: 64 kB; nothing undrained\n"
        );
        assert_eq!(
            format_ring(&Ok(ring(3 << 20, Some(4), None))),
            "Ring: 3.0 MB; oldest undrained change 4 s\n"
        );
        assert_eq!(
            format_ring(&Err("permission denied".to_string())),
            "Ring: unreadable: permission denied\n"
        );
    }

    #[test]
    fn pending_fan_out_shows_on_the_ring_line_and_the_definition() {
        let pending = trellis::fixture!(PendingFanOut {
            count: 18_156,
            oldest_age: Some(Duration::from_secs(4 * 3600)),
        });
        let mut status = ring(65536, None, None);
        status.pending_fan_out = Some(pending.clone());
        assert_eq!(
            format_ring(&Ok(status)),
            "Ring: 64 kB; nothing undrained\nJOIN fan-out pending: 18156 markers, oldest 4 h\n"
        );
        let one = trellis::fixture!(PendingFanOut {
            count: 1,
            oldest_age: Some(Duration::from_secs(5))
        });
        assert_eq!(
            format_fan_out(&one),
            "fan-out pending: 1 marker, oldest 5 s"
        );
        let unaged = trellis::fixture!(PendingFanOut {
            count: 2,
            oldest_age: None
        });
        assert_eq!(format_fan_out(&unaged), "fan-out pending: 2 markers");
    }

    #[test]
    fn each_ring_warning_names_its_cause_and_the_bound_only_when_past_it() {
        let gb = 2254857830; // 2.1 GiB
        let behind = RingWarning::DrainBehind {
            tables: vec!["public.orders".to_string(), "public.lines".to_string()],
        };
        assert_eq!(
            format_ring(&Ok(ring(gb, Some(540), Some(behind.clone())))),
            "Ring: 2.1 GB; oldest undrained change 9 min\n  warning: ring is 2.1 GB \
             (ring_warn_bytes 1.0 GB): oldest undrained change is 9 min old (public.orders, \
             public.lines): the drain is behind, no worker runs, or a page is stuck; see \
             drain_failure\n"
        );
        // Under the bound, warned for its age: no bound named.
        let line = ring_warning(&ring(40 << 20, Some(540), Some(behind))).unwrap();
        assert!(line.starts_with("ring is 40 MB: oldest"), "{line}");
        let waiting = |writers: &[&str], lockers: &[&str]| {
            let warning = RingWarning::ReclaimWaiting {
                writers: writers.iter().map(|line| line.to_string()).collect(),
                lockers: lockers.iter().map(|line| line.to_string()).collect(),
            };
            ring_warning(&ring(40 << 20, None, Some(warning))).unwrap()
        };
        assert_eq!(
            waiting(&[], &[]),
            "ring is 40 MB: rotation waits on a ring slot unreclaimed for over 5 minutes, \
             and the active slot grows; whatever held it has let go since"
        );
        assert_eq!(
            waiting(
                &["pid 7 (client backend, xid 4294967300, open for 400s): update orders"],
                &["pid 9 (client backend, holds AccessShareLock for 401.0s): copy seg_1"]
            ),
            "ring is 40 MB: rotation waits on a ring slot unreclaimed for over 5 minutes, \
             and the active slot grows; ring writers open since before it rotated: pid 7 \
             (client backend, xid 4294967300, open for 400s): update orders; sessions locking \
             the slot: pid 9 (client backend, holds AccessShareLock for 401.0s): copy seg_1"
        );
        let line = ring_warning(&ring(gb, Some(2), Some(RingWarning::OverBound))).unwrap();
        assert_eq!(
            line,
            "ring is 2.1 GB (ring_warn_bytes 1.0 GB): no change has waited 5 minutes: \
             capture is outrunning the drain, a large write just landed, or a stall began \
             less than 5 minutes ago"
        );
        assert_eq!(ring_warning(&ring(gb, Some(2), None)), None);
    }

    #[test]
    fn bytes_and_ages_read_at_a_glance() {
        assert_eq!(format_bytes(512), "512 bytes");
        assert_eq!(format_bytes(10 * 1024), "10 kB");
        assert_eq!(format_bytes(75 << 20), "75 MB");
        assert_eq!(format_bytes(5 << 40), "5.0 TB");
        assert_eq!(format_age(Duration::from_secs(119)), "119 s");
        assert_eq!(format_age(Duration::from_secs(120)), "2 min");
        assert_eq!(format_age(Duration::from_secs(7200)), "2 h");
    }

    #[test]
    fn stray_positional_argument_is_an_error() {
        let err = parse(&["bogus".to_string()]).unwrap_err();
        assert!(err.contains("takes no arguments"));
        assert!(err.contains("Usage: trellis status"));
    }

    #[test]
    fn the_ring_slots_without_their_index_are_named_on_one_line() {
        assert_eq!(format_unindexed_ring_slots(&[]), "");
        let line = format_unindexed_ring_slots(&[0, 3]);
        assert!(
            line.starts_with("Ring slots without their row_txid index: seg_0, seg_3 ("),
            "{line}"
        );
        assert!(line.ends_with(")\n\n"), "{line}");
    }

    #[test]
    fn multiple_stray_arguments_are_reported_together() {
        let args = vec!["one".to_string(), "two".to_string()];
        let err = parse(&args).unwrap_err();
        assert!(err.contains("got 2"));
    }

    #[test]
    fn a_join_build_step_is_printed_only_while_building() {
        let mut join = trellis::fixture!(JoinStatus {
            hidden_tables: Vec::new(),
            partials_warning: None,
            building: None,
        });
        assert_eq!(format_join(&join), "");
        join.building = Some(JoinBuildStep::Side {
            side: JoinSide::From,
            part: JoinSidePart::Leaf("public.a1".to_string()),
        });
        assert_eq!(
            format_join(&join),
            "    join build FROM side leaf public.a1\n"
        );
        join.building = Some(JoinBuildStep::Final);
        assert_eq!(
            format_join(&join),
            "    join build final step (T and the target)\n"
        );
        join.building = Some(JoinBuildStep::OneToOne(OneToOneBuildStep::Chunks {
            remaining: 7,
        }));
        assert_eq!(
            format_join(&join),
            "    join build FROM side chunks, 7 to run\n"
        );
    }

    #[test]
    fn a_fan_out_warning_names_its_key_and_size_one_line_per_position() {
        let mut join = trellis::fixture!(JoinStatus {
            hidden_tables: Vec::new(),
            partials_warning: None,
            building: None,
        });
        join.fan_out_warnings = vec![trellis::fixture!(FanOutWarning {
            key: "30".to_string(),
            rows: 120_000,
            threshold: 100_000,
        })];
        assert_eq!(
            format_join(&join),
            "    warning: 120000 rows of the FROM table share join key 30, past the 100000: \
             one change of its JOIN row takes seconds to rewrite them all\n"
        );
        join.fan_out_warnings.push(trellis::fixture!(FanOutWarning {
            position: 2,
            key: "7".to_string(),
            rows: 110_000,
            threshold: 100_000,
        }));
        assert_eq!(
            format_join(&join),
            "    warning: 120000 rows of the FROM table share join key 30, past the 100000: \
             one change of its JOIN row takes seconds to rewrite them all\n    \
             warning: 110000 rows of the FROM table share join key 7 at joined position 2, \
             past the 100000: one change of its JOIN row takes seconds to rewrite them all\n"
        );
        join.fan_out_warnings.remove(0);
        join.building = Some(JoinBuildStep::OneToOne(OneToOneBuildStep::JoinedRows {
            position: 2,
        }));
        assert!(
            format_join(&join).starts_with("    join build M2 pass: the JOIN side's rows\n"),
            "{}",
            format_join(&join)
        );
    }

    #[test]
    fn timestamp_at_unix_epoch() {
        assert_eq!(format_timestamp(UNIX_EPOCH), "1970-01-01 00:00:00 UTC");
    }

    #[test]
    fn timestamp_at_a_known_date() {
        // `date -u -d "2024-01-01 00:00:00" +%s` => 1704067200
        let time = UNIX_EPOCH + Duration::from_secs(1_704_067_200);
        assert_eq!(format_timestamp(time), "2024-01-01 00:00:00 UTC");
    }

    #[test]
    fn timestamp_with_time_of_day_component() {
        // `date -u -d "2000-03-01 12:34:56" +%s` => 951914096
        let time = UNIX_EPOCH + Duration::from_secs(951_914_096);
        assert_eq!(format_timestamp(time), "2000-03-01 12:34:56 UTC");
    }

    #[test]
    fn timestamp_before_epoch_does_not_panic() {
        let time = UNIX_EPOCH - Duration::from_secs(1);
        assert_eq!(format_timestamp(time), "(timestamp before the Unix epoch)");
    }

    #[test]
    fn empty_definitions_say_so_clearly() {
        assert_eq!(
            format_definitions(&[]),
            "  no transform definitions registered\n"
        );
    }

    #[test]
    fn a_definition_is_formatted_with_its_fields() {
        let def = trellis::fixture!(DefinitionSummary {
            target_table: "order_totals".to_string(),
            status: trellis::TransformStatus::Live,
            created_at: UNIX_EPOCH,
            backfill_failure: None,
            halt: None,
        });
        let formatted = format_definitions(&[(def, StatusWarnings::default())]);
        assert!(formatted.contains("target=order_totals"));
        assert!(formatted.contains("status=live"));
        assert!(formatted.contains("1970-01-01 00:00:00 UTC"));
        assert!(!formatted.contains("floor="), "got {formatted:?}");
    }

    #[test]
    fn a_definition_shows_its_floor_on_its_line() {
        let def = trellis::fixture!(DefinitionSummary {
            target_table: "order_totals".to_string(),
            status: trellis::TransformStatus::Live,
            created_at: UNIX_EPOCH,
            backfill_failure: None,
            halt: None,
        });
        let warnings = StatusWarnings {
            floor: Some("0.3.1".to_string()),
            ..StatusWarnings::default()
        };
        assert_eq!(
            format_definitions(&[(def, warnings)]),
            "  target=order_totals status=live floor=0.3.1 created_at=1970-01-01 00:00:00 UTC\n"
        );
    }

    #[test]
    fn a_healthy_definition_is_one_line() {
        let def = trellis::fixture!(DefinitionSummary {
            target_table: "order_totals".to_string(),
            status: trellis::TransformStatus::Live,
            created_at: UNIX_EPOCH,
            backfill_failure: None,
            halt: None,
        });
        let formatted = format_definitions(&[(def, StatusWarnings::default())]);
        assert_eq!(formatted.lines().count(), 1, "got {formatted:?}");
        assert!(!formatted.contains("backfill"), "got {formatted:?}");
    }

    #[test]
    fn a_failing_backfill_is_shown_under_its_definition() {
        // `date -u -d "2024-01-01 00:00:00" +%s` => 1704067200
        let next_attempt_at = UNIX_EPOCH + Duration::from_secs(1_704_067_200);
        let def = trellis::fixture!(DefinitionSummary {
            target_table: "public.order_totals".to_string(),
            status: trellis::TransformStatus::WaitingToBackfill,
            created_at: UNIX_EPOCH,
            backfill_failure: Some(trellis::fixture!(BackfillFailure {
                source_table: "public.orders".to_string(),
                attempts: 3,
                last_error: "table \"public.orders\" has no primary key".to_string(),
                next_attempt_at,
            })),
            halt: None,
        });
        let formatted = format_definitions(&[(def, StatusWarnings::default())]);
        assert_eq!(
            formatted,
            "  target=public.order_totals \
             status=waiting_to_backfill created_at=1970-01-01 00:00:00 UTC\n    \
             backfill of public.orders failing: attempts=3 \
             next_attempt_at=2024-01-01 00:00:00 UTC \
             error=\"table \\\"public.orders\\\" has no primary key\"\n"
        );
    }

    #[test]
    fn a_halt_is_shown_under_its_definition() {
        // `date -u -d "2024-01-01 00:00:00" +%s` => 1704067200
        let detected_at = UNIX_EPOCH + Duration::from_secs(1_704_067_200);
        let def = trellis::fixture!(DefinitionSummary {
            target_table: "public.order_totals".to_string(),
            status: trellis::TransformStatus::Paused,
            created_at: UNIX_EPOCH,
            backfill_failure: None,
            halt: Some(trellis::fixture!(CaptureFailure {
                kind: trellis::CaptureFailureKind::Halt,
                source_table: "public.orders".to_string(),
                columns: Vec::new(),
                error: "the drain halted: no primary key".to_string(),
                detected_at,
            })),
        });
        let formatted = format_definitions(&[(def, StatusWarnings::default())]);
        assert_eq!(
            formatted,
            "  target=public.order_totals \
             status=paused created_at=1970-01-01 00:00:00 UTC\n    \
             halted on public.orders at 2024-01-01 00:00:00 UTC: \
             error=\"the drain halted: no primary key\"\n"
        );
    }

    /// A definition a release below its floor paused shows its floor and
    /// the reason, with the remedy, under it (ADR-0024).
    #[test]
    fn a_definition_paused_below_its_floor_shows_the_floor_and_the_reason() {
        // `date -u -d "2024-01-01 00:00:00" +%s` => 1704067200
        let detected_at = UNIX_EPOCH + Duration::from_secs(1_704_067_200);
        let def = trellis::fixture!(DefinitionSummary {
            target_table: "public.order_totals".to_string(),
            status: trellis::TransformStatus::Paused,
            created_at: UNIX_EPOCH,
            backfill_failure: None,
            halt: None,
        });
        let reason = "this release can't run transform public.order_totals: its floor, the \
                      oldest Trellis release that can run it, is 0.3.0, and this binary runs \
                      release 0.2.0; roll forward to 0.3.0 or later, then RESUME it or DROP \
                      it there";
        let warnings = StatusWarnings {
            floor: Some("0.3.0".to_string()),
            paused: Some(trellis::fixture!(CaptureFailure {
                kind: CaptureFailureKind::Capture,
                source_table: "public.orders".to_string(),
                columns: Vec::new(),
                error: reason.to_string(),
                detected_at,
            })),
            ..StatusWarnings::default()
        };
        let formatted = format_definitions(&[(def, warnings)]);
        assert_eq!(
            formatted,
            format!(
                "  target=public.order_totals status=paused floor=0.3.0 \
                 created_at=1970-01-01 00:00:00 UTC\n    \
                 paused reading public.orders since 2024-01-01 00:00:00 UTC: error={reason:?}\n"
            )
        );
    }

    /// What [`format_definitions`] prints for a definition whose `status()`
    /// is `status`.
    fn formatted(status: DefinitionStatus) -> String {
        let def = trellis::fixture!(DefinitionSummary {
            target_table: "public.order_totals".to_string(),
            status: status.status,
            created_at: UNIX_EPOCH,
            backfill_failure: None,
            halt: None,
        });
        format_definitions(&[(def, StatusWarnings::from(status))])
    }

    /// A definition whose table's capture keeps failing keeps its status
    /// word; only one that is paused reads as paused for it.
    #[test]
    fn a_capture_failure_is_shown_under_its_definition() {
        let with = |status: trellis::TransformStatus| {
            formatted(trellis::fixture!(DefinitionStatus {
                status,
                floor: "0.2.0".to_string(),
                capture_failure: Some(trellis::fixture!(CaptureFailure {
                    kind: CaptureFailureKind::Capture,
                    source_table: "public.orders".to_string(),
                    columns: Vec::new(),
                    error: "permission denied for table orders_9".to_string(),
                    // `date -u -d "2024-01-01 00:00:00" +%s` => 1704067200
                    detected_at: UNIX_EPOCH + Duration::from_secs(1_704_067_200),
                })),
            }))
        };
        for (status, line) in [
            (
                trellis::TransformStatus::Live,
                "capture failing on public.orders",
            ),
            (
                trellis::TransformStatus::WaitingToBackfill,
                "capture failing on public.orders",
            ),
            (
                trellis::TransformStatus::Paused,
                "paused reading public.orders",
            ),
        ] {
            assert_eq!(
                with(status),
                format!(
                    "  target=public.order_totals status={} floor=0.2.0 \
                     created_at=1970-01-01 00:00:00 UTC\n    \
                     {line} since 2024-01-01 00:00:00 UTC: \
                     error=\"permission denied for table orders_9\"\n",
                    status.as_str()
                )
            );
        }
    }

    /// The lock a table's capture waits for, with each blocker's query kept
    /// on the line.
    #[test]
    fn a_capture_wait_is_shown_under_its_definition() {
        let since = UNIX_EPOCH + Duration::from_secs(1_704_067_200);
        let status = trellis::fixture!(DefinitionStatus {
            status: trellis::TransformStatus::Live,
            floor: "0.2.0".to_string(),
            capture_wait: Some(trellis::fixture!(CaptureWait {
                table: "public.orders".to_string(),
                operation: "install".to_string(),
                lock_mode: "ShareRowExclusiveLock".to_string(),
                waiting_since: since,
                observed_at: since + Duration::from_secs(90),
                blockers: vec![
                    "pid 7 (client backend, holds RowExclusiveLock for 92.0s): update\norders"
                        .to_string(),
                    "pid 9 (autovacuum worker, waits for ShareLock)".to_string(),
                ],
            })),
        });
        assert_eq!(
            formatted(status),
            "  target=public.order_totals status=live floor=0.2.0 \
             created_at=1970-01-01 00:00:00 UTC\n    \
             capture install on public.orders waiting for a lock since \
             2024-01-01 00:00:00 UTC: blockers=[\
             \"pid 7 (client backend, holds RowExclusiveLock for 92.0s): update\\norders\", \
             \"pid 9 (autovacuum worker, waits for ShareLock)\"]\n"
        );
    }

    #[test]
    fn a_drain_failure_is_shown_under_its_definition() {
        // `date -u -d "2024-01-01 00:00:00" +%s` => 1704067200
        let since = UNIX_EPOCH + Duration::from_secs(1_704_067_200);
        let def = trellis::fixture!(DefinitionSummary {
            target_table: "public.order_totals".to_string(),
            status: trellis::TransformStatus::Live,
            created_at: UNIX_EPOCH,
            backfill_failure: None,
            halt: None,
        });
        let failure = trellis::fixture!(DrainFailure {
            seg_seq: 17,
            tables: vec!["public.lines".to_string(), "public.orders".to_string()],
            error: "permission denied for function audit_hook".to_string(),
            sqlstate: Some("42501".to_string()),
            since,
            last_seen: since + Duration::from_secs(90),
            attempts: 5,
        });
        let formatted = format_definitions(&[(
            def,
            StatusWarnings {
                drain_failure: Some(failure),
                ..StatusWarnings::default()
            },
        )]);
        assert_eq!(
            formatted,
            "  target=public.order_totals \
             status=live created_at=1970-01-01 00:00:00 UTC\n    \
             drain failing on segment 17 (public.lines, public.orders): attempts=5 \
             since=2024-01-01 00:00:00 UTC last_seen=2024-01-01 00:01:30 UTC \
             sqlstate=42501 error=\"permission denied for function audit_hook\"; \
             the ring grows behind it\n"
        );
    }

    #[test]
    fn a_missing_source_index_is_shown_with_its_fix_and_whether_it_opted_out() {
        let def = || {
            trellis::fixture!(DefinitionSummary {
                target_table: "public.order_totals".to_string(),
                status: trellis::TransformStatus::Live,
                created_at: UNIX_EPOCH,
                backfill_failure: None,
                halt: None,
            })
        };
        let gap = |opted_out| StatusWarnings {
            source_index_gaps: vec![trellis::fixture!(SourceIndexGap {
                table: "public.orders".to_string(),
                columns: vec!["customer_id".to_string()],
                role: trellis::IndexRole::JoinJoined,
                opted_out,
            })],
            ..StatusWarnings::default()
        };
        let head = "  target=public.order_totals status=live created_at=1970-01-01 00:00:00 UTC\n";
        assert_eq!(
            format_definitions(&[(def(), gap(false))]),
            format!(
                "{head}    warning: source index on public.orders (customer_id) for the JOIN's ON columns \
                 (joined side) is missing; \
                 self_check refuses until it exists; \
                 create index on \"public\".\"orders\" (\"customer_id\")\n"
            )
        );
        assert_eq!(
            format_definitions(&[(def(), gap(true))]),
            format!(
                "{head}    warning: runs without a source index on public.orders (customer_id) for the \
                 JOIN's ON columns (joined side), as defined WITHOUT SOURCE INDEX; self_check scans the source once per page; \
                 create index on \"public\".\"orders\" (\"customer_id\")\n"
            )
        );
    }

    #[test]
    fn a_missing_source_index_names_its_role() {
        let gap = |role| {
            format_source_index_gap(&trellis::fixture!(SourceIndexGap {
                table: "public.t".to_string(),
                columns: vec!["a".to_string()],
                role,
                opted_out: false,
            }))
        };
        assert!(gap(trellis::IndexRole::GroupBy).contains(" for the GROUP BY columns is missing"));
        assert!(
            gap(trellis::IndexRole::JoinFrom)
                .contains(" for the JOIN's ON columns (from side) is missing")
        );
    }

    #[test]
    fn a_missing_min_max_index_names_the_argument_and_the_cost() {
        let gap = |opted_out| {
            format_extreme_index_gap(
                &trellis::fixture!(ExtremeIndexGap {
                    table: "public.orders".to_string(),
                    columns: vec!["region".to_string(), "placed_at".to_string()],
                    argument: "placed_at".to_string(),
                    opted_out,
                }),
                opted_out,
            )
        };
        assert_eq!(
            gap(false),
            "    warning: no source index on public.orders (region, placed_at) for \
             MIN/MAX(placed_at); a retraction of a group's extreme scans the group's rows \
             instead of reading one index entry; \
             create index on \"public\".\"orders\" (\"region\", \"placed_at\")\n"
        );
        assert!(gap(true).contains(
            "(placed_at), as defined WITHOUT SOURCE INDEX; a retraction of a group's extreme \
             scans the whole source instead"
        ));
        // The statement quotes each name; the message shows them as named.
        let odd = trellis::fixture!(ExtremeIndexGap {
            table: "Sales.Order".to_string(),
            columns: vec!["select".to_string(), "a\"b".to_string()],
            argument: "a\"b".to_string(),
            opted_out: false,
        });
        assert!(
            format_extreme_index_gap(&odd, false).ends_with(
                "Sales.Order (select, a\"b) for MIN/MAX(a\"b); a retraction of a group's \
                 extreme scans the group's rows instead of reading one index entry; \
                 create index on \"Sales\".\"Order\" (\"select\", \"a\"\"b\")\n"
            ),
            "{}",
            format_extreme_index_gap(&odd, false)
        );
    }

    #[test]
    fn each_node_under_correction_is_shown_under_its_definition() {
        let def = trellis::fixture!(DefinitionSummary {
            target_table: "public.order_totals".to_string(),
            status: trellis::TransformStatus::Backfilling,
            created_at: UNIX_EPOCH,
            backfill_failure: None,
            halt: None,
        });
        let warnings = StatusWarnings {
            correcting: vec![
                trellis::fixture!(CorrectingNode {
                    node: "public.orders_2026".to_string(),
                    since: UNIX_EPOCH + Duration::from_secs(60),
                    keys_remaining: Some(1200),
                }),
                trellis::fixture!(CorrectingNode {
                    node: "public.orders_2027".to_string(),
                    since: UNIX_EPOCH + Duration::from_secs(90),
                    keys_remaining: None,
                }),
            ],
            ..StatusWarnings::default()
        };
        assert_eq!(
            format_definitions(&[(def, warnings)]),
            "  target=public.order_totals \
             status=backfilling created_at=1970-01-01 00:00:00 UTC\n    \
             correcting public.orders_2026 since=1970-01-01 00:01:00 UTC keys_remaining=1200\n    \
             correcting public.orders_2027 since=1970-01-01 00:01:30 UTC\n"
        );
    }

    #[test]
    fn a_paused_upstream_column_is_named_under_the_catching_up_reader() {
        let def = trellis::fixture!(DefinitionSummary {
            target_table: "public.order_totals".to_string(),
            status: trellis::TransformStatus::CatchingUp,
            created_at: UNIX_EPOCH,
            backfill_failure: None,
            halt: None,
        });
        let warnings = StatusWarnings {
            paused_upstream_columns: vec!["t.a".to_string(), "t.b".to_string()],
            ..StatusWarnings::default()
        };
        assert_eq!(
            format_definitions(&[(def, warnings)]),
            "  target=public.order_totals \
             status=catching_up created_at=1970-01-01 00:00:00 UTC\n    \
             reads paused upstream column(s) t.a, t.b; resuming them brings it back to live\n"
        );
    }

    fn column_entry(
        transform: &str,
        column: &str,
        state: QuarantineState,
        last_error: Option<&str>,
    ) -> QuarantineEntry {
        trellis::fixture!(QuarantineEntry {
            target: QuarantineTarget::Column(transform.to_string(), column.to_string()),
            state,
            paused_at: Some(UNIX_EPOCH + Duration::from_secs(60)),
            last_error: last_error.map(str::to_string),
        })
    }

    #[test]
    fn a_paused_column_is_named_under_its_live_definition_with_its_error_and_remedy() {
        let entries = [
            column_entry("other", "x", QuarantineState::Paused, Some("not mine")),
            column_entry(
                "q1",
                "big",
                QuarantineState::Paused,
                Some("bigint out of range"),
            ),
            // A whole transform's quarantine is on its status already.
            trellis::fixture!(QuarantineEntry {
                target: QuarantineTarget::Transform("q1".to_string()),
                state: QuarantineState::Quarantined,
                paused_at: None,
                last_error: None,
            }),
        ];
        let def = trellis::fixture!(DefinitionSummary {
            target_table: "public.q1".to_string(),
            status: trellis::TransformStatus::Live,
            created_at: UNIX_EPOCH,
            backfill_failure: None,
            halt: None,
        });
        let warnings = StatusWarnings {
            paused_columns: paused_columns_of(&entries, &def.target_table),
            ..StatusWarnings::default()
        };
        assert_eq!(
            format_definitions(&[(def, warnings)]),
            "  target=public.q1 status=live created_at=1970-01-01 00:00:00 UTC\n    \
             column big paused since 1970-01-01 00:01:00 UTC: error=\"bigint out of range\"; \
             the column is no longer updated; once the cause is fixed, \
             run `RESUME TRANSFORM q1.big`\n"
        );
    }

    #[test]
    fn a_column_paused_without_an_error_of_its_own_says_so() {
        let entries = [column_entry("q1", "n", QuarantineState::Paused, None)];
        let paused = paused_columns_of(&entries, "public.q1");
        let line = format_paused_column(&paused[0]);
        assert!(line.contains("no error of its own"), "got {line:?}");
        assert!(line.contains("`RESUME TRANSFORM q1.n`"), "got {line:?}");
        assert_eq!(line.lines().count(), 1, "got {line:?}");
    }

    #[test]
    fn a_live_column_entry_is_not_a_paused_column() {
        let entries = [column_entry("q1", "n", QuarantineState::Live, None)];
        assert!(paused_columns_of(&entries, "public.q1").is_empty());
    }

    #[test]
    fn a_drain_failure_without_a_sqlstate_leaves_it_out() {
        let failure = trellis::fixture!(DrainFailure {
            seg_seq: 3,
            tables: vec!["public.orders".to_string()],
            error: "records fail only together\nDETAIL: twice".to_string(),
            sqlstate: None,
            since: UNIX_EPOCH,
            last_seen: UNIX_EPOCH,
            attempts: 1,
        });
        let formatted = format_drain_failure(&failure);
        assert_eq!(formatted.lines().count(), 1, "got {formatted:?}");
        assert!(!formatted.contains("sqlstate"), "got {formatted:?}");
        assert!(
            formatted.contains(r#"error="records fail only together\nDETAIL: twice""#),
            "got {formatted:?}"
        );
    }

    #[test]
    fn a_multi_line_backfill_error_stays_on_its_line() {
        let def = trellis::fixture!(DefinitionSummary {
            target_table: "public.order_totals".to_string(),
            status: trellis::TransformStatus::WaitingToBackfill,
            created_at: UNIX_EPOCH,
            backfill_failure: Some(trellis::fixture!(BackfillFailure {
                source_table: "public.orders".to_string(),
                attempts: 1,
                last_error: "db error: ERROR: permission denied for table orders\n\
                             DETAIL: role lacks SELECT\nHINT: grant it"
                    .to_string(),
                next_attempt_at: UNIX_EPOCH,
            })),
            halt: None,
        });
        let formatted = format_definitions(&[(def, StatusWarnings::default())]);
        assert_eq!(formatted.lines().count(), 2, "got {formatted:?}");
        assert!(
            formatted.contains(r"orders\nDETAIL: role lacks SELECT\nHINT: grant it"),
            "got {formatted:?}"
        );
    }

    #[test]
    fn no_poisoned_entries_say_so_clearly() {
        assert_eq!(format_poisoned(&[]), "Quarantined source rows: none\n");
    }

    #[test]
    fn a_poisoned_entry_is_formatted_with_its_fields() {
        let entry = trellis::fixture!(PoisonEntry {
            transform: "order_totals".to_string(),
            src_table: "orders".to_string(),
            key: "42".to_string(),
            last_error: "division by zero".to_string(),
            poisoned_at: UNIX_EPOCH,
        });
        let formatted = format_poisoned(std::slice::from_ref(&entry));
        assert!(formatted.contains("Quarantined source rows: 1"));
        assert!(formatted.contains("transform=order_totals"));
        assert!(formatted.contains("table=orders"));
        assert!(formatted.contains("key=42 "));
        assert!(formatted.contains("error=\"division by zero\""));
    }

    /// The `transform=`, `table=` and `key=` words of `entry`'s `status`
    /// line, pasted after `trellis release` and split by `shell` as an
    /// operator's shell would, and parsed by `release`.
    fn paste_into_release(
        shell: &str,
        entry: &trellis::PoisonEntry,
    ) -> super::super::release::Args {
        let formatted = format_poisoned(std::slice::from_ref(entry));
        let line = formatted
            .lines()
            .find(|line| line.starts_with("  transform="))
            .expect("the entry's line");
        assert!(!line.chars().any(char::is_control), "{line:?}");
        let words = &line.trim_start()[..line.trim_start().rfind(" error=").expect("error=")];

        // The shell prints each argument NUL-terminated.
        let output = std::process::Command::new(shell)
            .arg("-c")
            .arg(format!("printf '%s\\0' {words}"))
            .output()
            .unwrap_or_else(|err| panic!("run {shell}: {err}"));
        assert!(output.status.success(), "{output:?}");
        let argv: Vec<String> = String::from_utf8(output.stdout)
            .expect("utf-8")
            .split_terminator('\0')
            .zip(["transform=", "table=", "key="])
            .map(|(word, label)| {
                word.strip_prefix(label)
                    .unwrap_or_else(|| panic!("{word:?} starts with {label}"))
                    .to_string()
            })
            .collect();
        super::super::release::parse(&argv).expect("release takes the pasted words")
    }

    fn held(transform: &str, src_table: &str, key: &str) -> trellis::PoisonEntry {
        trellis::fixture!(PoisonEntry {
            transform: transform.to_string(),
            src_table: src_table.to_string(),
            key: key.to_string(),
            last_error: "division by zero".to_string(),
            poisoned_at: UNIX_EPOCH,
        })
    }

    /// A held key that needs quoting round-trips from `status`'s listing to
    /// `release`'s arguments through a real POSIX shell.
    #[test]
    fn a_held_key_pastes_from_status_into_release_unchanged() {
        for entry in [
            held(
                "order_totals",
                "public.orders",
                r#"it's a "key" \ with $HOME `and` \"#,
            ),
            held("order_totals", "public.orders", "=ls"),
            held("order totals", "public.my orders", "-7"),
        ] {
            assert_eq!(
                paste_into_release("sh", &entry),
                super::super::release::Args {
                    transform: entry.transform,
                    source_table: entry.src_table,
                    key: entry.key,
                }
            );
        }
    }

    /// A key with control characters in it, as every composite key has
    /// (its columns' separator, U+001F) and a NULL column's sentinel
    /// (U+0001) adds, is printed without them raw, and still round-trips:
    /// through bash, which reads the `$'...'` words they're written as.
    #[test]
    fn a_composite_or_control_character_key_pastes_from_status_into_release_unchanged() {
        for key in [
            "1\u{1f}east",
            "\u{1}\u{1f}it's",
            "line\none\u{1b}[2J\u{85}é",
        ] {
            let entry = held("order_totals", "public.orders", key);
            assert_eq!(
                paste_into_release("bash", &entry),
                super::super::release::Args {
                    transform: entry.transform,
                    source_table: entry.src_table,
                    key: entry.key,
                }
            );
        }
    }
}
