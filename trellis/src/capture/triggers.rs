//! Disruption of a captured table's capture that Trellis didn't make, and
//! the cases where a captured table is gone. The pass pauses the table's
//! readers and reinstalls or rebuilds nothing on its own; which changes
//! pause, and why, is
//! `docs/staging-and-claiming/capture-drift.md#capture-changed-outside-trellis`.
//!
//! # Entry points
//!
//! - [`record`]: `capture_triggers` keeps, for each of a table's five capture
//!   triggers (a partitioned source's: of every node, by `node_oid`; a plain
//!   table's rows keep 0, because the table at a name is judged by its
//!   name), its `pg_trigger` oid, `xmin` and enabled mode. An install
//!   ([`Mode::Overwrite`]) writes the rows in its own transaction, with the
//!   triggers, so a crash mid-install leaves both or neither; a widen or
//!   narrow ([`Mode::IfAbsent`]) changes no trigger, so it keeps the rows it
//!   finds and never absorbs a disruption it didn't see.
//! - [`check`]: the pass compares the live triggers and functions with the
//!   record ([`compare`]: [`findings`], and `tree_findings` per node of a
//!   partitioned source) and pauses the readers on a difference. A table
//!   captured with no rows (restored from a dump) gets them from it.
//! - [`changed`], [`functions_changed`]: the same comparison, asked again by
//!   an install, widen or narrow before it changes anything.
//! - [`pause_readers_of_gone_table`]: the table is gone from its name, or a
//!   partitioned root isn't the recorded one.
//! - [`forget`] and its variants: an uninstall's side.
//!
//! A capture function whose source differs from the hash its own comment
//! records (`sql::comment_text`) was replaced by hand: that pauses. One that
//! still matches its hash but isn't what this build generates is a function
//! an older Trellis left; the ordinary widen replaces it, with no pause.
//!
//! Each row carries the cluster's `system_identifier` and the oid of
//! `capture_triggers` itself. A stored identifier that differs under the
//! same oid is `pg_upgrade`, which recreates every trigger under a new oid:
//! the pass forgets the rows. New trigger oids under the same values are a
//! recreation in this cluster: that pauses. A stored `catalog_oid` that
//! differs is a logical restore, which [`super::restore`] answers first.

use std::collections::BTreeMap;

use tokio_postgres::types::Type;
use tokio_postgres::{Client, GenericClient};

use super::CaptureError;
use super::columns::CaptureCatalog;
use super::sql::{self, CaptureEvent};

/// How [`record`] treats rows already there.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Mode {
    /// An install (or repair): the triggers are what Trellis just made them.
    Overwrite,
    /// A widen or narrow: no trigger changes, so a table with rows keeps
    /// them.
    IfAbsent,
}

/// Which of a table's capture triggers [`record`] writes and [`compare`]
/// reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Covers<'a> {
    /// The plain table's, or a partitioned root's and every node's.
    Whole,
    /// A partitioned root's own.
    Root,
    /// One node's, a `schema.table` text.
    Node(&'a str),
}

async fn oid_of(client: &impl GenericClient, name: &str) -> Result<Option<u32>, CaptureError> {
    Ok(client
        .query_typed(
            "select pg_catalog.to_regclass($1)::oid",
            &[(&crate::defs::ddl::regclass_arg(name), Type::TEXT)],
        )
        .await?
        .first()
        .and_then(|row| row.get(0)))
}

/// Records `table`'s capture triggers as they are now, in the caller's
/// transaction, on the tables `covers` names. A table
/// that is neither a plain table nor a partitioned root gets no rows, and
/// loses any it had.
pub(crate) async fn record(
    client: &impl GenericClient,
    schema: &str,
    table: &str,
    mode: Mode,
    covers: Covers<'_>,
) -> Result<(), CaptureError> {
    if mode == Mode::IfAbsent {
        let has: bool = client
            .query_typed(
                "select exists (select 1 from capture_triggers where table_name = $1)",
                &[(&table, Type::TEXT)],
            )
            .await?
            .first()
            .is_some_and(|row| row.get(0));
        if has {
            return Ok(());
        }
    }
    // The tables to read, and whether the table is a plain one (its rows
    // keep node 0).
    let (tables, plain): (Vec<u32>, bool) = match covers {
        Covers::Whole => {
            let tree = super::install::tree_nodes(client, table).await?;
            if tree.is_empty() {
                (oid_of(client, table).await?.into_iter().collect(), true)
            } else {
                (tree.into_iter().map(|(oid, _)| oid).collect(), false)
            }
        }
        Covers::Root => (oid_of(client, table).await?.into_iter().collect(), false),
        Covers::Node(node) => (oid_of(client, node).await?.into_iter().collect(), false),
    };
    if mode == Mode::Overwrite {
        if covers == Covers::Whole {
            forget(client, table).await?;
        } else {
            client
                .execute_typed(
                    "delete from capture_triggers where table_name = $1 and node_oid = any($2)",
                    &[(&table, Type::TEXT), (&tables, Type::OID_ARRAY)],
                )
                .await?;
        }
    }
    let names: Vec<String> = CaptureEvent::ALL
        .into_iter()
        .map(|event| sql::trigger_name(schema, event))
        .collect();
    client
        .execute_typed(
            "insert into capture_triggers \
                 (table_name, node_oid, trigger_name, trigger_oid, trigger_xmin, enabled, \
                  system_identifier, catalog_oid) \
             select $1, case when $4 then 0::oid else g.tgrelid end, g.tgname::text, g.oid, \
                    g.xmin::text, g.tgenabled, \
                    (select system_identifier::text from pg_catalog.pg_control_system()), \
                    'capture_triggers'::pg_catalog.regclass::pg_catalog.oid \
             from pg_catalog.pg_trigger g \
             join pg_catalog.pg_class c on c.oid = g.tgrelid \
             where g.tgrelid = any($2) and c.relkind in ('r', 'p') \
               and g.tgname = any($3) and not g.tgisinternal \
             on conflict (table_name, node_oid, trigger_name) do nothing",
            &[
                (&table, Type::TEXT),
                (&tables, Type::OID_ARRAY),
                (&names, Type::TEXT_ARRAY),
                (&plain, Type::BOOL),
            ],
        )
        .await?;
    Ok(())
}

/// Forgets `table`'s trigger record: its capture is uninstalled, or a resume
/// asks for a fresh one.
pub(crate) async fn forget(
    client: &impl GenericClient,
    table: &str,
) -> Result<(), tokio_postgres::Error> {
    client
        .execute_typed(
            "delete from capture_triggers where table_name = $1",
            &[(&table, Type::TEXT)],
        )
        .await?;
    Ok(())
}

/// Forgets the trigger record of `node` (its quoted identifier), one table
/// of `table`'s tree: its triggers are uninstalled.
pub(crate) async fn forget_node(
    client: &impl GenericClient,
    table: &str,
    node: &str,
) -> Result<(), CaptureError> {
    let oid: Option<u32> = client
        .query_typed(
            "select pg_catalog.to_regclass($1)::oid",
            &[(&node, Type::TEXT)],
        )
        .await?
        .first()
        .and_then(|row| row.get(0));
    if let Some(oid) = oid {
        forget_nodes(client, table, &[oid]).await?;
    }
    Ok(())
}

/// Forgets the trigger record of each of `nodes` (quoted identifiers) as a
/// node of whichever partitioned root's tree recorded it: an uninstall is
/// dropping their triggers. A leaf the pass found in its root's tree, and
/// that was detached again before the pass's uninstall dropped its triggers,
/// is one: kept, its record would name triggers Trellis dropped, and once the
/// leaf is attached again the root's next pass would take that for a
/// disruption.
pub(crate) async fn forget_as_nodes(
    client: &impl GenericClient,
    nodes: &[String],
) -> Result<(), tokio_postgres::Error> {
    client
        .execute_typed(
            "delete from capture_triggers where node_oid <> 0 and node_oid in ( \
                 select pg_catalog.to_regclass(n)::oid \
                 from pg_catalog.unnest($1::text[]) n)",
            &[(&nodes, Type::TEXT_ARRAY)],
        )
        .await?;
    Ok(())
}

async fn forget_nodes(
    client: &impl GenericClient,
    table: &str,
    nodes: &[u32],
) -> Result<(), tokio_postgres::Error> {
    client
        .execute_typed(
            "delete from capture_triggers where table_name = $1 and node_oid = any($2)",
            &[(&table, Type::TEXT), (&nodes, Type::OID_ARRAY)],
        )
        .await?;
    Ok(())
}

/// Forgets the trigger record of every table but `keep`.
pub(crate) async fn forget_except(
    client: &impl GenericClient,
    keep: &[&str],
) -> Result<(), tokio_postgres::Error> {
    client
        .execute_typed(
            "delete from capture_triggers where table_name <> all($1)",
            &[(&keep, Type::TEXT_ARRAY)],
        )
        .await?;
    Ok(())
}

/// One recorded or live capture trigger.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Trigger {
    pub name: String,
    pub oid: u32,
    pub xmin: String,
    /// `pg_trigger.tgenabled`: `A` is `ENABLE ALWAYS`.
    pub enabled: String,
}

/// One live capture function: its source, and the hash its comment records.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Function {
    pub name: String,
    pub source: String,
    /// `None` for a function whose comment records no hash.
    pub recorded_hash: Option<String>,
}

/// One way the live capture differs from what Trellis recorded.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Finding {
    /// A recorded trigger isn't on the table at that name.
    Gone(String),
    /// A trigger has an oid other than the recorded one.
    Recreated(String),
    /// A trigger isn't `ENABLE ALWAYS`, with its mode.
    Mode(String, String),
    /// A trigger's `xmin` moved under the recorded oid.
    Altered(String),
    /// A capture function's source isn't the one its comment hashes.
    FunctionReplaced(String),
}

impl Finding {
    /// The finding on one node of a partition tree.
    fn describe_on(&self, node: &str) -> String {
        format!("{} (on {node})", self.describe())
    }

    fn describe(&self) -> String {
        match self {
            Finding::Gone(t) => format!("the capture trigger {t} is gone"),
            Finding::Recreated(t) => {
                format!("the capture trigger {t} was dropped and created again")
            }
            Finding::Mode(t, mode) => format!(
                "the capture trigger {t} is {} (it must be ENABLE ALWAYS)",
                match mode.as_str() {
                    "D" => "disabled",
                    "O" => "enabled in ORIGIN mode",
                    "R" => "enabled in REPLICA mode",
                    _ => "not enabled ALWAYS",
                }
            ),
            Finding::Altered(t) => format!("the capture trigger {t} was altered"),
            Finding::FunctionReplaced(f) => {
                format!("the capture function {f} was replaced")
            }
        }
    }
}

/// What the live `triggers` and `functions` show against the `recorded`
/// triggers. Pure. A trigger is reported once, by the first thing wrong with
/// it: missing, recreated, not `ENABLE ALWAYS`, altered.
pub(crate) fn findings(
    recorded: &[Trigger],
    triggers: &[Trigger],
    functions: &[Function],
) -> Vec<Finding> {
    let live: BTreeMap<&str, &Trigger> = triggers.iter().map(|t| (t.name.as_str(), t)).collect();
    let mut found = Vec::new();
    for was in recorded {
        let Some(now) = live.get(was.name.as_str()) else {
            found.push(Finding::Gone(was.name.clone()));
            continue;
        };
        if now.oid != was.oid {
            found.push(Finding::Recreated(was.name.clone()));
            continue;
        }
        // Planted bug: the trigger's state isn't read (#2184). See
        // `crate::plant`.
        #[cfg(any(test, feature = "test-util"))]
        if crate::plant::fires(
            crate::plant::Plant::CaptureSkipTriggerState,
            now.enabled != "A" || now.xmin != was.xmin,
        ) {
            continue;
        }
        if now.enabled != "A" {
            found.push(Finding::Mode(was.name.clone(), now.enabled.clone()));
        } else if now.xmin != was.xmin {
            found.push(Finding::Altered(was.name.clone()));
        }
    }
    for function in functions {
        if sql::replaced_by_hand(&function.source, function.recorded_hash.as_deref()) {
            found.push(Finding::FunctionReplaced(function.name.clone()));
        }
    }
    found
}

/// What a partitioned source's pass found in its tree.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct TreeReport {
    /// One text per disruption, on the recorded nodes still in the tree.
    pub found: Vec<String>,
    /// Recorded nodes that left the tree (detached, dropped, replaced): their
    /// rows go.
    pub departed: Vec<u32>,
    /// Nodes of the tree with no rows that carry all five triggers `ENABLE
    /// ALWAYS` (a detached leaf attached again): recorded as they are.
    pub unrecorded: Vec<(u32, String)>,
}

/// Compares the live `tree` (oid and name of the root and every node) with
/// the `recorded` triggers by node, and the capture `functions` once. Pure.
/// Nodes absent from the record are not disruptions (a leaf partition
/// maintenance added carries no triggers until the pass installs them); nodes
/// absent from the tree are not either.
pub(crate) fn tree_findings(
    tree: &[(u32, String)],
    recorded: &BTreeMap<u32, Vec<Trigger>>,
    live: &BTreeMap<u32, Vec<Trigger>>,
    functions: &[Function],
) -> TreeReport {
    let mut report = TreeReport::default();
    let none = Vec::new();
    for (oid, name) in tree {
        let now = live.get(oid).unwrap_or(&none);
        match recorded.get(oid) {
            Some(was) => report.found.extend(
                findings(was, now, &[])
                    .iter()
                    .map(|finding| finding.describe_on(name)),
            ),
            None if now.len() == CaptureEvent::ALL.len()
                && now.iter().all(|t| t.enabled == "A") =>
            {
                report.unrecorded.push((*oid, name.clone()));
            }
            None => {}
        }
    }
    report.departed = recorded
        .keys()
        .filter(|oid| !tree.iter().any(|(n, _)| n == *oid))
        .copied()
        .collect();
    report
        .found
        .extend(findings(&[], &[], functions).iter().map(Finding::describe));
    report
}

/// How many findings a `capture_failure` lists before it counts the rest.
const LISTED_FINDINGS: usize = 5;

/// The `capture_failure` sentence for `what` (one text per finding) on
/// `table`.
fn disrupted_error(table: &str, what: &[String]) -> String {
    let mut listed = what
        .iter()
        .take(LISTED_FINDINGS)
        .cloned()
        .collect::<Vec<_>>()
        .join("; ");
    if what.len() > LISTED_FINDINGS {
        listed.push_str(&format!("; and {} more", what.len() - LISTED_FINDINGS));
    }
    format!(
        "Trellis's capture of {table} was changed outside Trellis: {listed}. Changes made to the \
         table meanwhile may be missing from this definition, so Trellis can't guarantee it is \
         correct. Resume the definition to reinstall capture and rebuild it, or drop the \
         definition"
    )
}

/// The `capture_failure` sentence for a definition whose `table` is gone:
/// the pass's, and a drain's purge of the table's staged changes
/// (`staging::quarantine::purge_dropped_table`).
pub(crate) fn gone_error(table: &str) -> String {
    format!(
        "the table {table} no longer exists at that name (it was dropped, renamed away, moved \
         to another schema, or replaced by something that isn't a table). Changes made to it meanwhile may be missing from this definition, \
         so Trellis can't guarantee it is correct. Put a table there again and resume the \
         definition to re-validate it against that table and rebuild it (a resume refuses while \
         the table is missing), or drop the definition"
    )
}

/// A transaction for one of [`check`]'s writes, fenced as the running task
/// says (`crate::fence`): `Trellis::detect_capture_disruptions` and the
/// capture pass both run [`check`].
async fn fenced_transaction(
    client: &mut Client,
) -> Result<crate::fence::Transaction<'_>, CaptureError> {
    Ok(crate::fence::begin(client).await?)
}

/// Pauses each definition that reads `table` and isn't paused for a capture
/// failure yet, with `error`.
async fn pause_readers(
    client: &mut Client,
    catalog: &CaptureCatalog,
    table: &str,
    error: &str,
) -> Result<(), CaptureError> {
    let readers = crate::staging::schema_change::unpaused_readers(catalog, table);
    if readers.is_empty() {
        return Ok(());
    }
    let txn = fenced_transaction(client).await?;
    let reason = crate::staging::pause_message::PauseReason::Disruption {
        table: table.to_string(),
        text: error.to_string(),
    };
    let pauses = readers.into_iter().map(|id| (id, reason.clone()));
    for (id, _) in crate::defs::lifecycle::pause_many(&txn, pauses).await? {
        crate::instance_log::warn!(transform_id = id, table = %table, "definition paused: {error}");
    }
    txn.commit().await?;
    Ok(())
}

/// The capture pass's check that `table`, which some definition reads, still
/// exists at that name as a table (plain or partitioned), and, for a
/// partitioned source the pass has recorded, is still the root it recorded.
/// When it doesn't, pauses every definition that reads it and isn't paused
/// yet and returns `true`, and the caller leaves the table alone: its
/// capture can't be installed, and a table swapped in meanwhile is
/// for a resume to re-validate. A view, materialized view or foreign table put
/// at the name (a table renamed away behind a compatibility view, say) is no
/// table: the table is gone from the name all the same.
///
/// A partitioned root renamed away, moved to another schema, swapped in by
/// renames, or dropped and recreated (empty, or with leaves attached) is table
/// maintenance, not partition maintenance: the readers pause and nothing is
/// corrected or reinstalled until a resume. A source whose recorded state
/// came from another database (a restore, or `pg_upgrade`) is not judged
/// here: [`super::partitions`] classifies it.
pub(crate) async fn pause_readers_of_gone_table(
    client: &mut Client,
    catalog: &CaptureCatalog,
    table: &str,
) -> Result<bool, CaptureError> {
    let live: Option<(u32, String)> = client
        .query_typed(
            "select c.oid, c.relkind::text from pg_catalog.pg_class c \
             where c.oid = pg_catalog.to_regclass($1) and c.relkind in ('r', 'p')",
            &[(&crate::defs::ddl::regclass_arg(table), Type::TEXT)],
        )
        .await?
        .first()
        .map(|row| (row.get(0), row.get(1)));
    // The recorded root, if the recorded state is this database's own.
    let recorded_root: Option<u32> = client
        .query_typed(
            "select s.root_oid::oid from partition_sources s \
             where s.table_name = $1 \
               and s.catalog_oid = pg_catalog.to_regclass('partition_sources')::oid \
               and s.system_identifier = \
                   (select system_identifier::text from pg_catalog.pg_control_system())",
            &[(&table, Type::TEXT)],
        )
        .await?
        .first()
        .map(|row| row.get(0));
    let error = match (&live, recorded_root) {
        (None, _) => gone_error(table),
        (Some((oid, _)), Some(root)) if *oid != root => {
            disrupted_error(table, &[root_replaced(table)])
        }
        _ => return Ok(false),
    };
    pause_readers(client, catalog, table, &error).await?;
    Ok(true)
}

/// Pauses every reader of the partitioned source `table` that isn't paused
/// yet, because the root at its name is not the recorded one: what
/// [`pause_readers_of_gone_table`] does, for a swap that commits after it
/// ran ([`super::partitions`]).
pub(crate) async fn pause_readers_of_replaced_root(
    client: &mut Client,
    catalog: &CaptureCatalog,
    table: &str,
) -> Result<(), CaptureError> {
    pause_readers(
        client,
        catalog,
        table,
        &disrupted_error(table, &[root_replaced(table)]),
    )
    .await
}

/// The finding for a partitioned root that isn't the recorded one.
fn root_replaced(table: &str) -> String {
    format!(
        "the partitioned table {table} at that name is not the one Trellis captured (it was \
         dropped and created again, or swapped in by renames)"
    )
}

/// The finding for a table at `table` of the other kind than the one Trellis
/// captured there.
fn kind_replaced(table: &str, partitioned: bool) -> String {
    let (was, now) = if partitioned {
        ("a plain table", "a partitioned table")
    } else {
        ("a partitioned table", "a plain table")
    };
    format!("{table} was {was} and is now {now} (it was dropped and created again)")
}

/// The `relkind` of the relation at `table`'s name: `r` plain, `p`
/// partitioned, `None` for nothing there.
async fn relkind(client: &impl GenericClient, table: &str) -> Result<Option<String>, CaptureError> {
    Ok(client
        .query_typed(
            "select c.relkind::text from pg_catalog.pg_class c \
             where c.oid = pg_catalog.to_regclass($1)",
            &[(&crate::defs::ddl::regclass_arg(table), Type::TEXT)],
        )
        .await?
        .first()
        .map(|row| row.get(0)))
}

/// The rows of `capture_triggers` for a table ([`recorded_triggers`]).
#[derive(PartialEq, Eq)]
struct Recorded {
    /// By node, 0 for a plain table.
    triggers: BTreeMap<u32, Vec<Trigger>>,
    /// Whether any came from another cluster: a stored `system_identifier`
    /// that isn't the live one (`pg_upgrade`). A stored `catalog_oid` that
    /// differs is a logical restore, which [`super::restore`] answers before
    /// any table is checked.
    restored: bool,
}

/// The recorded triggers of `table`, or of its `node` alone.
async fn recorded_triggers(
    client: &impl GenericClient,
    table: &str,
    node: Option<u32>,
) -> Result<Recorded, CaptureError> {
    let mut recorded = Recorded {
        triggers: BTreeMap::new(),
        restored: false,
    };
    for row in client
        .query_typed(
            "select node_oid, trigger_name, trigger_oid, trigger_xmin, enabled::text, \
                    system_identifier is distinct from \
                        (select system_identifier::text from pg_catalog.pg_control_system()) \
             from capture_triggers \
             where table_name = $1 and ($2::oid is null or node_oid = $2) \
             order by node_oid, trigger_name",
            &[(&table, Type::TEXT), (&node, Type::OID)],
        )
        .await?
    {
        recorded.restored |= row.get::<_, bool>(5);
        recorded
            .triggers
            .entry(row.get(0))
            .or_default()
            .push(Trigger {
                name: row.get(1),
                oid: row.get(2),
                xmin: row.get(3),
                enabled: row.get(4),
            });
    }
    Ok(recorded)
}

/// The live capture triggers on each of the tables `nodes`, by table.
async fn live_triggers(
    client: &impl GenericClient,
    schema: &str,
    nodes: &[u32],
) -> Result<BTreeMap<u32, Vec<Trigger>>, CaptureError> {
    let names: Vec<String> = CaptureEvent::ALL
        .into_iter()
        .map(|event| sql::trigger_name(schema, event))
        .collect();
    let mut by_node: BTreeMap<u32, Vec<Trigger>> = BTreeMap::new();
    for row in client
        .query_typed(
            "select g.tgrelid, g.tgname::text, g.oid, g.xmin::text, g.tgenabled::text \
             from pg_catalog.pg_trigger g \
             where g.tgrelid = any($1) and g.tgname = any($2) and not g.tgisinternal \
             order by g.tgrelid, g.tgname",
            &[(&nodes, Type::OID_ARRAY), (&names, Type::TEXT_ARRAY)],
        )
        .await?
    {
        by_node.entry(row.get(0)).or_default().push(Trigger {
            name: row.get(1),
            oid: row.get(2),
            xmin: row.get(3),
            enabled: row.get(4),
        });
    }
    Ok(by_node)
}

/// `table`'s capture functions that exist, with the hash each comment records.
async fn live_functions(
    client: &impl GenericClient,
    schema: &str,
    table: &str,
) -> Result<Vec<Function>, CaptureError> {
    let names: Vec<String> = CaptureEvent::ALL
        .into_iter()
        .map(|event| sql::function_name(table, event))
        .collect::<Result<_, _>>()?;
    Ok(client
        .query_typed(
            "select p.proname::text, p.prosrc, \
                    case when d.description like '{\"trellis_capture\":1,%' \
                         then d.description::jsonb ->> 'body' end \
             from pg_catalog.pg_proc p \
             left join pg_catalog.pg_description d \
               on d.objoid = p.oid \
              and d.classoid = 'pg_catalog.pg_proc'::pg_catalog.regclass and d.objsubid = 0 \
             where p.pronamespace = (select oid from pg_catalog.pg_namespace where nspname = $1) \
               and p.pronargs = 0 and p.proname = any($2) \
             order by p.proname",
            &[(&schema, Type::TEXT), (&names, Type::TEXT_ARRAY)],
        )
        .await?
        .into_iter()
        .map(|row| Function {
            name: row.get(0),
            source: row.get(1),
            recorded_hash: row.get(2),
        })
        .collect())
}

/// How a table's live capture compares with its record ([`compare`]).
enum Comparison {
    /// No record applies, so nothing can be told: the table has none, or
    /// (`stale`) it came from another cluster or names something that isn't a
    /// table any more.
    NoRecord { stale: bool },
    /// What differs, if anything does.
    Report(TreeReport),
}

/// Compares the live triggers and functions of the tables `covers` names with
/// what Trellis recorded. [`check`] and [`changed`] both judge by this, so
/// what an install is refused for under its lock is always something the
/// pass's check pauses for, and never something every pass trips over.
async fn compare(
    client: &impl GenericClient,
    schema: &str,
    table: &str,
    covers: Covers<'_>,
) -> Result<Comparison, CaptureError> {
    // One table of a tree: its oid, and its rows alone.
    let one = match covers {
        Covers::Whole => None,
        Covers::Root => Some(table),
        Covers::Node(node) => Some(node),
    };
    let one = match one {
        Some(name) => Some((oid_of(client, name).await?.unwrap_or(0), name.to_string())),
        None => None,
    };
    let node = one.as_ref().map(|(oid, _)| *oid);
    loop {
        let recorded = recorded_triggers(client, table, node).await?;
        let compared = compare_with(client, schema, table, covers, one.as_ref(), &recorded).await?;
        // Trellis changes the triggers and their record in one transaction.
        // One that landed between the two reads (the worker's, beside
        // `Trellis::detect_capture_disruptions`) reads as a finding, so a
        // finding stands only if the record hasn't changed since.
        if !matches!(&compared, Comparison::Report(report) if !report.found.is_empty())
            || recorded_triggers(client, table, node).await? == recorded
        {
            return Ok(compared);
        }
    }
}

/// [`compare`] with `recorded`, its rows; `one` is the only table of a tree
/// `covers` names.
async fn compare_with(
    client: &impl GenericClient,
    schema: &str,
    table: &str,
    covers: Covers<'_>,
    one: Option<&(u32, String)>,
    recorded: &Recorded,
) -> Result<Comparison, CaptureError> {
    let Recorded {
        triggers: recorded,
        restored,
    } = recorded;
    if recorded.is_empty() {
        return Ok(Comparison::NoRecord { stale: false });
    }
    let kind = relkind(client, table).await?;
    if *restored || !matches!(kind.as_deref(), Some("r" | "p")) {
        return Ok(Comparison::NoRecord { stale: true });
    }
    let partitioned = kind.as_deref() == Some("p");
    // Rows recorded for the other kind of table than the one at the name now
    // (a plain table's, a partitioned root holds the name; or the reverse):
    // no `ALTER` turns one into the other, so the table was dropped and
    // created again.
    if recorded.keys().any(|node| (*node == 0) == partitioned) {
        return Ok(Comparison::Report(TreeReport {
            found: vec![kind_replaced(table, partitioned)],
            ..TreeReport::default()
        }));
    }
    // An install of one node leaves the functions alone.
    let functions = match covers {
        Covers::Node(_) => Vec::new(),
        Covers::Whole | Covers::Root => live_functions(client, schema, table).await?,
    };
    if !partitioned {
        let live =
            live_triggers(client, schema, &[oid_of(client, table).await?.unwrap_or(0)]).await?;
        let now: Vec<Trigger> = live.into_values().next().unwrap_or_default();
        let was = recorded.get(&0).map_or(&[][..], Vec::as_slice);
        return Ok(Comparison::Report(TreeReport {
            found: findings(was, &now, &functions)
                .iter()
                .map(Finding::describe)
                .collect(),
            ..TreeReport::default()
        }));
    }
    let mut tree = match one {
        Some(node) => vec![node.clone()],
        None => super::install::tree_nodes(client, table).await?,
    };
    let oids: Vec<u32> = tree.iter().map(|(oid, _)| *oid).collect();
    #[cfg(any(test, feature = "test-util"))]
    crate::staging::interleave::pause_between_transactions(
        client,
        crate::staging::interleave::PausePoint::BeforeLiveTriggerRead,
        table,
    )
    .await?;
    let live = live_triggers(client, schema, &oids).await?;
    let mut report = tree_findings(&tree, recorded, &live, &functions);
    // A node dropped after the tree was read reads as a recorded node
    // whose triggers are gone. The tree read again after the triggers
    // tells them apart: a node still in it existed, without its
    // triggers, when they were read (oids aren't reused), and one that
    // left departed.
    if !report.found.is_empty() {
        let after = super::install::tree_nodes(client, table).await?;
        let before = tree.len();
        tree.retain(|(oid, _)| after.iter().any(|(n, _)| n == oid));
        if tree.len() < before {
            report = tree_findings(&tree, recorded, &live, &functions);
        }
    }
    Ok(Comparison::Report(report))
}

/// The capture pass's check of `table`'s capture against what Trellis
/// recorded. Returns whether it found a disruption, in
/// which case it has paused the table's readers and the caller installs
/// nothing on the table.
///
/// With no record, a complete capture is recorded as it is, for the next pass
/// to compare; a record from another database is forgotten the same way.
pub(crate) async fn check(
    client: &mut Client,
    schema: &str,
    catalog: &CaptureCatalog,
    table: &str,
) -> Result<bool, CaptureError> {
    let report = match compare(&*client, schema, table, Covers::Whole).await? {
        Comparison::NoRecord { stale } => {
            if stale {
                let txn = fenced_transaction(client).await?;
                forget(&*txn, table).await?;
                txn.commit().await?;
            }
            if matches!(
                super::install::installed(&*client, schema, table).await?,
                super::install::Installed::Complete { .. }
            ) {
                let txn = fenced_transaction(client).await?;
                record(&*txn, schema, table, Mode::Overwrite, Covers::Whole).await?;
                txn.commit().await?;
            }
            return Ok(false);
        }
        Comparison::Report(report) => report,
    };
    let records = report.found.is_empty() && !report.unrecorded.is_empty();
    if !report.departed.is_empty() || records {
        let txn = fenced_transaction(client).await?;
        if !report.departed.is_empty() {
            forget_nodes(&*txn, table, &report.departed).await?;
        }
        if records {
            for (_, name) in &report.unrecorded {
                record(&*txn, schema, table, Mode::Overwrite, Covers::Node(name)).await?;
            }
        }
        txn.commit().await?;
    }
    if report.found.is_empty() {
        #[cfg(any(test, feature = "test-util"))]
        crate::staging::interleave::pause_between_transactions(
            &*client,
            crate::staging::interleave::PausePoint::AfterTriggerCheck,
            table,
        )
        .await?;
        return Ok(false);
    }
    pause_readers(
        client,
        catalog,
        table,
        &disrupted_error(table, &report.found),
    )
    .await?;
    Ok(true)
}

/// Whether [`check`] would find the capture on the tables `covers` names
/// changed, asked by an install in its own transaction and under its lock.
/// The pass checked before it waited for that lock, so an application
/// transaction that changed the capture may have committed since, and the
/// install would record its own triggers over the evidence.
pub(crate) async fn changed(
    client: &impl GenericClient,
    schema: &str,
    table: &str,
    covers: Covers<'_>,
) -> Result<bool, CaptureError> {
    Ok(matches!(
        compare(client, schema, table, covers).await?,
        Comparison::Report(report) if !report.found.is_empty()
    ))
}

/// [`changed`] for an operation that replaces `table`'s functions and no
/// trigger: it keeps the triggers' record, so a change of those stays the
/// next pass's to find.
pub(crate) async fn functions_changed(
    client: &impl GenericClient,
    schema: &str,
    table: &str,
) -> Result<bool, CaptureError> {
    let functions = live_functions(client, schema, table).await?;
    Ok(!findings(&[], &[], &functions).is_empty())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn trigger(name: &str, oid: u32, xmin: &str, enabled: &str) -> Trigger {
        Trigger {
            name: name.to_string(),
            oid,
            xmin: xmin.to_string(),
            enabled: enabled.to_string(),
        }
    }

    fn recorded() -> Vec<Trigger> {
        vec![
            trigger("t_a", 10, "100", "A"),
            trigger("t_b", 11, "100", "A"),
        ]
    }

    /// What an install is refused for under its lock, the pass's check finds
    /// too: one that only the install saw would refuse it on every pass, and
    /// nobody would pause.
    #[tokio::test]
    async fn an_install_is_refused_only_for_what_the_check_finds() {
        use crate::capture::install;
        let tree = "create table public.t (id int, g int, primary key (g, id)) \
                 partition by list (g); \
             create table public.t_l0 partition of public.t for values in (0); \
             create table public.t_l1 partition of public.t for values in (1);";
        let plain = "create table public.t (id int, g int, primary key (g, id));";
        let drop_l1 = "do $$ declare r record; begin \
             for r in select tgname from pg_trigger where tgrelid = 'public.t_l1'::regclass \
                 loop execute format('drop trigger %I on public.t_l1', r.tgname); end loop; end $$;";
        let unhashed = "do $$ declare f record; begin \
             for f in select p.oid::regprocedure::text as name, \
                             obj_description(p.oid, 'pg_proc') as comment \
                      from pg_proc p where p.proname ~ '^cap_[a-z_]+_t_[0-9a-f]+$' loop \
               execute format('comment on function %s is %L', f.name, \
                   regexp_replace(f.comment, ',\"body\":\"[^\"]*\"', '')); \
             end loop; end $$;";
        let other_cluster = "update capture_triggers set system_identifier = '1';";
        let detach = "alter table public.t detach partition public.t_l1;";
        let drop_function = "do $$ begin execute (select 'drop function ' \
                 || p.oid::regprocedure::text || ' cascade' from pg_proc p \
                 where p.proname like 'cap\\_insert\\_t\\_%'); end $$;";
        let cluster = testkit::TestCluster::start();
        for (ddl, change, found) in [
            (
                tree,
                "alter table public.t_l1 disable trigger all;".into(),
                true,
            ),
            (tree, drop_function.to_string(), true),
            (plain, drop_function.to_string(), true),
            (plain, format!("drop table public.t; {tree}"), true),
            (tree, format!("drop table public.t; {plain}"), true),
            (plain, unhashed.to_string(), false),
            (tree, unhashed.to_string(), false),
            (tree, format!("{detach} {drop_l1}"), false),
            (tree, "drop table public.t_l1;".into(), false),
            (tree, format!("drop table public.t; {tree}"), false),
            (tree, format!("{drop_l1} {other_cluster}"), false),
            (
                plain,
                "alter table public.t rename to t_away; \
                 create view public.t as select * from public.t_away;"
                    .into(),
                false,
            ),
        ] {
            let db = cluster.create_isolated_database().await;
            let config = crate::config::Config::from_dsn(db.dsn().to_string()).expect("dsn");
            crate::migrate::migrate(&config).await.expect("migrate");
            let mut client = crate::pool::Pool::new(&config)
                .expect("pool")
                .connect_unpooled()
                .await
                .expect("connect");
            client.batch_execute(ddl).await.expect("source");
            let schema = config.schema();
            let spec = sql::CaptureSpec::new("public.t", vec!["g".into(), "id".into()], vec![])
                .expect("spec");
            let installed = install::install(&mut client, schema, &spec, None);
            assert_eq!(installed.await.expect("install").done(), Some(true));
            client.batch_execute(&change).await.expect("change");

            let mut refused = functions_changed(&client, schema, "public.t")
                .await
                .expect("compare the functions");
            for covers in [
                Covers::Whole,
                Covers::Root,
                Covers::Node("public.t_l1"),
                Covers::Node("public.t_l0"),
            ] {
                refused |= changed(&client, schema, "public.t", covers)
                    .await
                    .expect("compare");
            }
            let paused = check(&mut client, schema, &CaptureCatalog::default(), "public.t")
                .await
                .expect("check");
            assert_eq!((refused, paused), (found, found), "{ddl} {change}");
        }
    }

    fn function(source: &str, hash_of: &str) -> Function {
        Function {
            name: "f".to_string(),
            source: source.to_string(),
            recorded_hash: Some(sql::body_hash(hash_of)),
        }
    }

    #[test]
    fn untouched_capture_finds_nothing() {
        assert_eq!(
            findings(&recorded(), &recorded(), &[function("body", "body")]),
            vec![]
        );
    }

    #[test]
    fn each_kind_of_disruption_is_found_once_per_trigger() {
        let found = findings(
            &recorded(),
            &[trigger("t_a", 99, "200", "D")],
            &[function("edited", "body")],
        );
        assert_eq!(
            found,
            vec![
                Finding::Recreated("t_a".into()),
                Finding::Gone("t_b".into()),
                Finding::FunctionReplaced("f".into()),
            ]
        );
        assert_eq!(
            findings(
                &recorded(),
                &[
                    trigger("t_a", 10, "100", "O"),
                    trigger("t_b", 11, "300", "A")
                ],
                &[]
            ),
            vec![
                Finding::Mode("t_a".into(), "O".into()),
                Finding::Altered("t_b".into()),
            ]
        );
    }

    #[test]
    fn a_function_with_no_recorded_hash_is_not_judged() {
        let f = Function {
            name: "f".into(),
            source: "anything".into(),
            recorded_hash: None,
        };
        assert_eq!(findings(&[], &[], &[f]), vec![]);
    }

    #[test]
    fn the_error_says_what_was_found_and_that_correctness_is_not_guaranteed() {
        let text = disrupted_error(
            "public.t",
            &[Finding::Mode("trellis_capture_insert".into(), "O".into()).describe()],
        );
        assert!(text.contains("ORIGIN"), "{text}");
        assert!(text.contains("can't guarantee"), "{text}");
        assert!(text.contains("Resume"), "{text}");
    }

    fn five(node: u32, oid_base: u32, enabled: &str) -> Vec<Trigger> {
        (0..5)
            .map(|i| trigger(&format!("t{i}"), oid_base + i, &format!("{node}"), enabled))
            .collect()
    }

    fn by_node(nodes: &[(u32, Vec<Trigger>)]) -> BTreeMap<u32, Vec<Trigger>> {
        nodes.iter().cloned().collect()
    }

    fn tree(nodes: &[u32]) -> Vec<(u32, String)> {
        nodes.iter().map(|n| (*n, format!("public.n{n}"))).collect()
    }

    #[test]
    fn partition_maintenance_is_no_disruption() {
        let recorded = by_node(&[(1, five(1, 100, "A")), (2, five(2, 200, "A"))]);
        // Node 2 detached or dropped; node 3 (a new leaf, a re-split, a
        // DEFAULT) has no triggers yet; node 4 (re-created leaf) likewise.
        let live = by_node(&[(1, five(1, 100, "A"))]);
        let report = tree_findings(&tree(&[1, 3, 4]), &recorded, &live, &[]);
        assert_eq!(report.found, Vec::<String>::new());
        assert_eq!(report.departed, vec![2]);
        assert!(report.unrecorded.is_empty());
    }

    #[test]
    fn a_node_attached_again_with_its_triggers_is_recorded_as_found() {
        let live = by_node(&[(1, five(1, 100, "A")), (5, five(5, 500, "A"))]);
        let recorded = by_node(&[(1, five(1, 100, "A"))]);
        let report = tree_findings(&tree(&[1, 5]), &recorded, &live, &[]);
        assert_eq!(report.unrecorded, vec![(5, "public.n5".to_string())]);
        // Triggers that aren't all ENABLE ALWAYS, or not all there, are the
        // install's to repair, not recorded.
        let live = by_node(&[(1, five(1, 100, "A")), (5, five(5, 500, "O"))]);
        assert!(
            tree_findings(&tree(&[1, 5]), &recorded, &live, &[])
                .unrecorded
                .is_empty()
        );
    }

    #[test]
    fn a_disrupted_recorded_node_or_root_is_found_naming_the_node() {
        let recorded = by_node(&[(1, five(1, 100, "A")), (2, five(2, 200, "A"))]);
        let mut live = recorded.clone();
        live.get_mut(&2).unwrap()[0].enabled = "D".into();
        live.remove(&1);
        let report = tree_findings(&tree(&[1, 2]), &recorded, &live, &[]);
        assert_eq!(report.found.len(), 6, "{:?}", report.found);
        assert!(
            report.found[0].contains("(on public.n1)"),
            "{:?}",
            report.found
        );
        assert!(report.found[5].contains("disabled"), "{:?}", report.found);
        assert!(
            report.found[5].contains("(on public.n2)"),
            "{:?}",
            report.found
        );
    }

    #[test]
    fn a_long_list_of_findings_is_cut_short() {
        let many: Vec<String> = (0..9).map(|i| format!("f{i}")).collect();
        let text = disrupted_error("public.t", &many);
        assert!(text.contains("f4; and 4 more"), "{text}");
        assert!(!text.contains("f5"), "{text}");
    }
}
