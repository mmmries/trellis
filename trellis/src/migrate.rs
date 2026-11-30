//! Applies Trellis's ordered SQL migrations via `refinery`.
//!
//! Migration files live in `trellis/migrations/` and are embedded into the
//! binary at compile time by [`refinery::embed_migrations!`] — nothing is
//! read from disk at runtime, so a deployed binary carries its own
//! migrations. Applied versions are tracked in refinery's own
//! `refinery_schema_history` table, created (like everything else Trellis
//! owns) in the schema configured on [`Config`] via `search_path`
//! (see [`crate::pool`]).
//!
//! Each migration runs in its own transaction (refinery's behavior, not
//! something built here): a failing migration rolls back cleanly and is
//! not recorded as applied, so the ledger never reflects a partial
//! migration.
//!
//! Before the runner ever touches the schema, [`crate::identity`] decides
//! whether attaching to it is safe at all — see that module for what
//! "safe" means — and [`crate::catalog_floor`] whether this binary can read
//! the catalog: its version meets the catalog floor, and the applied history
//! fits its migrations. Applied migrations newer than any this binary carries
//! are a newer release's, which the floor says this one can read, so the
//! runner runs with refinery's `abort_missing` off, and only after that check
//! has classified the history.
//!
//! # Numbering and editing
//!
//! Versions are contiguous from 1 (a test checks the ledger against the files).
//! A migration that has shipped is never edited; a schema change is a new file
//! at the next version. Before the first release the files were compacted into
//! topic migrations, so a catalog schema created earlier is recreated rather
//! than migrated.
//!
//! # Raising the catalog floor
//!
//! Each migration declares the oldest release that can read the catalog after
//! it (ADR-0024). One the previous releases can read declares nothing: it adds
//! a table, or a column that is nullable or has a default, and the code that
//! reads it takes a `NULL` (or the default) as a row an older release wrote,
//! since an older release at or above the floor runs on the catalog and writes
//! rows without it. One they can't read, and every change to the shape of the
//! capture objects on source tables, raises the floor in its own SQL, to the
//! greater of the stored floor and its own:
//!
//! ```sql
//! update catalog_floor set version = '0.3.0'
//!  where string_to_array(version, '.')::int[] < '{0,3,0}';
//! ```
//!
//! and [`crate::catalog_floor::CATALOG_FLOOR`] moves with it.
//!
//! # Instance-wide formats
//!
//! These instance-wide values and formats are read by every release at or
//! above the catalog floor, so any change to them raises the floor
//! (ADR-0024 rules 1 and 6):
//!
//! - the ring's `op` (`seg_N_op_check`): an op an older release doesn't know
//!   would fold as an upsert, or be dropped by the group basis;
//! - the ring's `transition_images` shape, and the key text encoding of the
//!   ring's `key` and of every stored key (`defs::ddl::split_pk_key`);
//! - `segments.state`, `schema_edges.kind`, and `partition_corrections`'
//!   `kind` and `cause`;
//! - the shape of `partition_sources.nodes`, a partitioned source's recorded
//!   tree (`capture::partitions::Recorded`).
//!
//! Each enum-like column of these has a check that admits exactly the words
//! a release writes, so a new word needs a migration that relaxes it, and
//! that migration raises the floor: a release below it refuses to attach
//! rather than read the word. The recorded tree's JSON has no check: a
//! release that changes its shape raises the floor in a migration of its
//! own, and a release that meets a shape it can't read anyway pauses the
//! source's readers and leaves the record alone. A per-definition value is read strictly
//! instead, and a word an older release doesn't know pauses the definition
//! it belongs to (`defs::floor::unknown_value_sql`).
//!
//! # Rebuilding a catalog table
//!
//! A migration must never rebuild `partition_sources`, `capture_baselines` or
//! `capture_triggers`
//! by create-copy-rename; use `ALTER`. Rows copied into a new table look
//! exactly like a dump and restore: `partition_sources` and
//! `capture_triggers` record the oid of the table that holds each row, and a
//! stored oid that no longer names it pauses every definition
//! (`capture::restore`). Any `ALTER`, rewriting or not, keeps the oid.

mod embedded {
    #![allow(clippy::needless_raw_string_hashes)]
    refinery::embed_migrations!("migrations");
}

use crate::catalog_floor::{self, MigrationRecord};
use crate::config::Config;
use crate::error::Error;
use crate::handover;
use crate::identity;
use crate::pool::{Pool, quote_ident};

/// The migrations a binary carries, and the catalog floor they leave.
pub(crate) struct Migrations {
    list: Vec<refinery::Migration>,
    floor: String,
}

impl Migrations {
    /// This binary's own: the files in `trellis/migrations/`.
    pub(crate) fn embedded() -> Self {
        Migrations {
            list: embedded::migrations::runner().get_migrations().clone(),
            floor: catalog_floor::CATALOG_FLOOR.to_string(),
        }
    }

    /// The runner over this set. `abort_missing` is off: an applied migration
    /// this set lacks is a newer release's, and [`catalog_floor::check`] has
    /// refused every other case before a runner runs.
    fn runner(&self) -> refinery::Runner {
        refinery::Runner::new(&self.list).set_abort_missing(false)
    }

    /// A key that changes whenever the set changes: every version, name and
    /// checksum, in order. Unkeyed, so stable across runs of one toolchain.
    #[cfg(any(test, feature = "test-util"))]
    pub(crate) fn fingerprint(&self) -> String {
        use std::hash::{DefaultHasher, Hash, Hasher};
        let mut hasher = DefaultHasher::new();
        for migration in &self.list {
            (migration.version(), migration.name(), migration.checksum()).hash(&mut hasher);
        }
        format!("{:016x}", hasher.finish())
    }

    fn records(&self) -> Vec<MigrationRecord> {
        self.list
            .iter()
            .map(|migration| MigrationRecord {
                version: migration.version(),
                name: migration.name().to_string(),
                checksum: migration.checksum().to_string(),
            })
            .collect()
    }
}

/// Whether a binary of `version`, carrying this binary's migrations, is below
/// `schema`'s catalog floor ([`catalog_floor::check_floor`]): what every
/// background process checks before it stages, drains or builds, and every
/// state-changing call before it changes anything (ADR-0024, rule 2).
pub(crate) async fn below_catalog_floor(
    client: &impl tokio_postgres::GenericClient,
    schema: &str,
    version: &str,
) -> Result<Option<catalog_floor::FloorRefused>, tokio_postgres::Error> {
    let migrations = Migrations::embedded();
    catalog_floor::check_floor(
        client,
        schema,
        version,
        &migrations.floor,
        &migrations.records(),
    )
    .await
}

/// Whether some migration this binary carries hasn't run on `schema`'s
/// instance ([`pending_migrations`] finds one).
pub(crate) async fn migrations_pending(
    client: &impl tokio_postgres::GenericClient,
    schema: &str,
) -> Result<bool, tokio_postgres::Error> {
    Ok(!pending_migrations(client, schema).await?.is_empty())
}

/// The migrations this binary carries that haven't run on `schema`'s
/// instance, by name (`V9__worker_versions`), oldest first: refinery's history
/// lacks their versions. A schema with no history has never been migrated, so
/// no process of any version can be running on it, and reads as nothing
/// pending: `migrate` creates it, and a background process started before
/// that fails as it reads the catalog. A version the history has and this
/// binary lacks doesn't count either: it is a newer release's, or a gap the
/// attach refuses ([`catalog_floor::decide`]).
pub(crate) async fn pending_migrations(
    client: &impl tokio_postgres::GenericClient,
    schema: &str,
) -> Result<Vec<String>, tokio_postgres::Error> {
    if !has_history(client, schema).await? {
        return Ok(Vec::new());
    }
    let runner = embedded::migrations::runner();
    let mut carried = unapplied(client, schema, runner.get_migrations()).await?;
    carried.sort_by_key(|migration| migration.version());
    Ok(carried.into_iter().map(migration_name).collect())
}

/// The migrations of `list` that refinery's history on `schema` lacks, which
/// it must have.
async fn unapplied<'a>(
    client: &impl tokio_postgres::GenericClient,
    schema: &str,
    list: &'a [refinery::Migration],
) -> Result<Vec<&'a refinery::Migration>, tokio_postgres::Error> {
    let history = format!("{}.refinery_schema_history", quote_ident(schema));
    let applied: std::collections::HashSet<i32> = client
        .query(&format!("select version from {history}"), &[])
        .await?
        .iter()
        .map(|row| row.get(0))
        .collect();
    Ok(list
        .iter()
        .filter(|migration| !applied.contains(&migration.version()))
        .collect())
}

/// Whether a background process of `version` runs the takeover work before
/// it takes over, with nothing pending (ADR-0023, rule 3): the marker records
/// another version as the last to run it (or none), or a schema dump's
/// restore queue waits.
pub(crate) async fn takeover_work_due(
    client: &impl tokio_postgres::GenericClient,
    schema: &str,
    version: &str,
) -> Result<bool, tokio_postgres::Error> {
    let marker = format!("{}.trellis_instance", quote_ident(schema));
    Ok(client
        .query_one(
            &format!(
                "select (select attached_version from {marker}) is distinct from $1 \
                    or pg_catalog.to_regclass($2) is not null"
            ),
            &[&version, &restore_queue(schema)],
        )
        .await?
        .get(0))
}

/// A migration as the log and `status()` name it: `V9__worker_versions`.
fn migration_name(migration: &refinery::Migration) -> String {
    format!("V{}__{}", migration.version(), migration.name())
}

/// Whether `schema` has refinery's history table: it has been migrated.
async fn has_history(
    client: &impl tokio_postgres::GenericClient,
    schema: &str,
) -> Result<bool, tokio_postgres::Error> {
    let history = format!("{}.refinery_schema_history", quote_ident(schema));
    Ok(client
        .query_one("select to_regclass($1) is not null", &[&history])
        .await?
        .get(0))
}

/// Ensures `config.schema()` exists and is safe to attach to (see
/// `crate::identity`), then applies any migrations not yet recorded as
/// applied. A no-op if everything is already up to date.
///
/// Attaches to one database run one at a time (see
/// `identity::AttachLock`), and a catalog schema that belongs to another
/// instance sharing the database is refused.
///
/// Deliberately public — a tier-2 composable primitive under ADR-0012, not a
/// leaked internal. [`crate::Trellis::migrate`] and
/// [`crate::BlockingTrellis::migrate`] do the same on their own pool, and an
/// embedder (or a shared test bootstrap such as `testkit`'s) may call it
/// directly to bring a schema up to date without standing up a facade. It
/// opens the one connection it needs from `config` and closes it before
/// returning.
pub async fn migrate(config: &Config) -> Result<(), Error> {
    migrate_with_pool(&Pool::new(config)?, config).await
}

/// [`migrate`] on `pool`'s connection settings rather than a pool of its own
/// built from `config`.
pub async fn migrate_with_pool(pool: &Pool, config: &Config) -> Result<(), Error> {
    migrate_with_report(pool, config).await.map(drop)
}

/// What a `migrate` left for the operator to act on
/// ([`crate::Trellis::migrate_with_report`]).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct Migrated {
    /// Each source table whose capture functions are out of date and that
    /// `migrate` couldn't re-create, by name, with the message saying why
    /// and what to do: `T0255` when its role can't. `migrate` succeeds
    /// anyway; the table's definitions run on the functions as they are.
    pub stale_capture: Vec<(String, String)>,
}

/// [`migrate_with_pool`], returning what it couldn't do. After the
/// migrations it re-creates every capture function that is out of date but
/// captures what its readers need, when its role can (ADR-0023): see
/// [`Migrated::stale_capture`] for what it leaves. Each table left is also
/// logged at `warn`.
pub async fn migrate_with_report(pool: &Pool, config: &Config) -> Result<Migrated, Error> {
    Ok(migrate_carrying(pool, config, &Migrations::embedded())
        .await?
        .migrated)
}

/// [`migrate_with_pool`] as a background process runs it when it takes over
/// with this binary's migrations or takeover work pending (ADR-0023, rule
/// 3): the migrations it ran, by name (`V9__worker_versions`), oldest first,
/// or `None` when it ran no takeover work. With nothing pending, it runs the
/// work only while it is still due under the handover lock, so of processes
/// that find it due at once, the first runs it and the rest change nothing.
pub(crate) async fn migrate_reporting(
    pool: &Pool,
    config: &Config,
) -> Result<Option<Vec<String>>, Error> {
    Ok(
        attach_with_lock(pool, config, &Migrations::embedded(), Attach::WhenDue)
            .await?
            .map(|attached| attached.ran),
    )
}

/// What an attach that took over did.
#[derive(Debug, Default)]
struct Attached {
    /// The migrations it ran, by name, oldest first.
    ran: Vec<String>,
    /// What it left for the operator.
    migrated: Migrated,
}

/// [`migrate_with_pool`] for a binary carrying `migrations`: a test stands
/// in for another release with its own set.
async fn migrate_carrying(
    pool: &Pool,
    config: &Config,
    migrations: &Migrations,
) -> Result<Attached, Error> {
    attach_with_lock(pool, config, migrations, Attach::Always)
        .await
        .map(Option::unwrap_or_default)
}

/// Whether an attach with nothing pending runs the takeover work.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Attach {
    /// Every time: an explicit `migrate`.
    Always,
    /// Only while [`takeover_work_due`]: a background process's takeover.
    WhenDue,
}

async fn attach_with_lock(
    pool: &Pool,
    config: &Config,
    migrations: &Migrations,
    when: Attach,
) -> Result<Option<Attached>, Error> {
    // One attach at a time per database: the instance-conflict check reads
    // the markers other attaches write. The attach runs on the lock's own
    // session, so the lock can't end before it. See `identity::AttachLock`.
    //
    // A claim (`crate::fence::claiming`): its transactions are unfenced. It
    // holds the handover lock exclusive while it changes anything, and
    // records this binary as the owner first, so no other version's fenced
    // write commits meanwhile, and a fence on another of its connections (a
    // restore's) would wait on the claim itself.
    crate::fence::claiming(async {
        let mut lock = identity::AttachLock::acquire(pool).await?;
        let attached = attach(lock.client(), pool, config, migrations, when).await;
        lock.release().await;
        attached
    })
    .await
}

async fn attach(
    pg_client: &mut tokio_postgres::Client,
    pool: &Pool,
    config: &Config,
    migrations: &Migrations,
    when: Attach,
) -> Result<Option<Attached>, Error> {
    identity::prepare_attach(pg_client, config).await?;

    // ADR-0024: refuse a catalog this binary can't read before anything
    // runs on it. A handle that connects without migrating runs the floor
    // half of this check ([`below_catalog_floor`]).
    catalog_floor::check(
        &*pg_client,
        config.schema(),
        config.binary_version(),
        &migrations.floor,
        &migrations.records(),
    )
    .await?;

    // ADR-0023: the handover lock for the rest of the attach, so no background
    // process registers between the check below and the migrations it allows.
    // Session-level on the attach's own session, which closes with it.
    let handover_key = handover::handover_lock_key(config.schema());
    pg_client
        .execute("select pg_advisory_lock($1)", &[&handover_key])
        .await?;
    let attached = attach_under_handover(pg_client, pool, config, migrations, when).await;
    let _ = pg_client
        .execute("select pg_advisory_unlock($1)", &[&handover_key])
        .await;
    attached
}

/// [`attach`] once the handover lock is held. Migrations never run while a
/// Trellis process is live (ADR-0023, rule 3): one is of an older version
/// than the migrations. While another version is live and nothing is
/// pending, the attach changes nothing: it has run its checks (the catalog
/// floor and history among them), and refuses if the grammar check would
/// pause a definition or the marker would change. Otherwise it runs the
/// pending migrations, then the takeover work, which records this version on
/// the marker.
async fn attach_under_handover(
    pg_client: &mut tokio_postgres::Client,
    pool: &Pool,
    config: &Config,
    migrations: &Migrations,
    when: Attach,
) -> Result<Option<Attached>, Error> {
    let observed = handover::observe(&*pg_client, config.schema(), true).await?;
    let other_version =
        match handover::decide(config.binary_version(), &observed, handover::Asker::Migrate) {
            handover::Verdict::TakeOver => None,
            handover::Verdict::Refuse(seen) if seen.migrations_pending => {
                return Err(Error::OtherVersionLive(seen));
            }
            handover::Verdict::Refuse(seen) => Some(seen),
            handover::Verdict::StandBy(_) => unreachable!("only a background process stands by"),
        };
    if let Some(seen) = other_version {
        let would_pause =
            crate::defs::grammar::check_stored_versions_dry_run(pg_client, &config.floors())
                .await?;
        if would_pause > 0
            || identity::marker_would_change(pg_client, config).await?
            || restore_queued(pg_client, config).await?
        {
            return Err(Error::OtherVersionLive(seen));
        }
        return Ok(None);
    }

    // No runner when nothing is pending: refinery's `create table if not
    // exists` of its history needs `CREATE` on the schema even when the table
    // exists, and a role without it still runs the takeover work below.
    let pending = !has_history(&*pg_client, config.schema()).await?
        || !unapplied(&*pg_client, config.schema(), &migrations.list)
            .await?
            .is_empty();
    let ran = if pending {
        run_migrations(pg_client, migrations).await?
    } else if when == Attach::WhenDue
        && !takeover_work_due(&*pg_client, config.schema(), config.binary_version()).await?
    {
        // Another process of this version ran it since this one decided.
        return Ok(None);
    } else {
        Vec::new()
    };

    // The takeover work, in one transaction with the marker recording this
    // version ran it (ADR-0023, rule 3), so a kill leaves all of it or none.
    // ADR-0018, ADR-0024 rule 3: before anything reads a stored definition,
    // pause each one this binary can't run (its floor or its grammar is
    // newer) or read (outside the support window, or text it refuses), each
    // on its own, so the rest of the instance runs beside it. The marker is
    // seeded every time, not just on a "fresh attach": see
    // `identity::seed_marker`.
    let txn = crate::fence::begin(pg_client).await?;
    let unrunnable = crate::defs::grammar::check_stored_versions(&txn, &config.floors()).await?;
    identity::seed_marker(&*txn, config, when == Attach::Always).await?;
    txn.commit().await?;
    crate::defs::grammar::log_unrunnable_pauses(&unrunnable);

    // A database loaded from a schema dump has its definitions queued, not
    // defined (`crate::dump`): restore them now, with the catalog current.
    crate::dump::restore_queued(pool, config).await?;

    // ADR-0023: an explicit `migrate` brings out-of-date capture functions
    // current. A background takeover leaves it to its staging leader's pass.
    let migrated = if when == Attach::Always {
        Migrated {
            stale_capture: refresh_capture(pg_client, pool, config).await,
        }
    } else {
        Migrated::default()
    };
    Ok(Some(Attached { ran, migrated }))
}

/// [`crate::capture::reconcile::refresh_stale`] on the attach's session:
/// the tables it left out of date. A catalog read that fails is logged and
/// leaves the refresh to the staging leader: the migrations have run, and
/// `migrate` doesn't fail for it.
async fn refresh_capture(
    pg_client: &mut tokio_postgres::Client,
    pool: &Pool,
    config: &Config,
) -> Vec<(String, String)> {
    let refreshed = async {
        let tables = crate::defs::catalog::tables_to_capture(pool).await?;
        crate::capture::reconcile::refresh_stale(
            pg_client,
            config.schema(),
            &config.floors(),
            &tables,
        )
        .await
    };
    match refreshed.await {
        Ok(left) => left,
        Err(err) => {
            crate::instance_log::warn!(
                "migrate couldn't check the capture functions for an out-of-date one; the \
                 staging worker re-creates them: {err}"
            );
            Vec::new()
        }
    }
}

/// Whether a schema dump's restore queue is waiting in `config`'s schema
/// (`crate::dump::RESTORE_QUEUE`): restoring it changes state, which an
/// attach beside another live version mustn't.
async fn restore_queued(client: &tokio_postgres::Client, config: &Config) -> Result<bool, Error> {
    Ok(client
        .query_one(
            "select pg_catalog.to_regclass($1) is not null",
            &[&restore_queue(config.schema())],
        )
        .await?
        .get(0))
}

/// The restore queue's qualified name in `schema`.
fn restore_queue(schema: &str) -> String {
    format!("{}.{}", quote_ident(schema), crate::dump::RESTORE_QUEUE)
}

/// Runs the pending migrations. Inside a public call (issue #599) it runs
/// them one `run_async` per migration, so that each migration's transaction
/// can be given the budget remaining when it starts rather than what was left
/// when the connection was opened: a migration that doesn't fit is stopped by
/// the server and rolled back, and the ones before it stay applied, which is
/// refinery's migration-at-a-time model anyway. Outside a call it is one
/// `run_async`, as before. Returns the migrations it ran, by name, oldest
/// first.
async fn run_migrations(
    pg_client: &mut tokio_postgres::Client,
    migrations: &Migrations,
) -> Result<Vec<String>, Error> {
    if crate::deadline::current().is_none() {
        let report = migrations.runner().run_async(pg_client).await?;
        return Ok(applied_names(&report));
    }
    let mut versions: Vec<i32> = migrations
        .list
        .iter()
        .map(|migration| migration.version())
        .collect();
    versions.sort_unstable();
    let Some(&first) = versions.first() else {
        return Ok(Vec::new());
    };
    // The first pass creates refinery's history table, which the query for
    // what is applied needs.
    let mut ran = run_up_to(pg_client, migrations, first).await?;
    let applied: std::collections::HashSet<i32> = migrations
        .runner()
        .get_applied_migrations_async(pg_client)
        .await?
        .iter()
        .map(|migration| migration.version())
        .collect();
    for version in versions.into_iter().filter(|v| !applied.contains(v)) {
        ran.extend(run_up_to(pg_client, migrations, version).await?);
    }
    // Nothing is pending now; this last pass is refinery's divergence check
    // over the whole set, as an unbounded run does.
    run_up_to_latest(pg_client, migrations).await?;
    Ok(ran)
}

/// The migrations a runner's `report` says it ran, by name, oldest first.
fn applied_names(report: &refinery::Report) -> Vec<String> {
    let mut applied: Vec<&refinery::Migration> = report.applied_migrations().iter().collect();
    applied.sort_by_key(|migration| migration.version());
    applied.into_iter().map(migration_name).collect()
}

/// The budget the running call has left, as this session's
/// `statement_timeout`.
async fn refresh_call_budget(pg_client: &tokio_postgres::Client) -> Result<(), Error> {
    if let Some(deadline) = crate::deadline::current() {
        pg_client
            .simple_query(&deadline.set_statement_timeout_sql(false))
            .await?;
    }
    Ok(())
}

async fn run_up_to(
    pg_client: &mut tokio_postgres::Client,
    migrations: &Migrations,
    version: i32,
) -> Result<Vec<String>, Error> {
    refresh_call_budget(pg_client).await?;
    let report = migrations
        .runner()
        .set_target(refinery::Target::Version(version))
        .run_async(pg_client)
        .await?;
    Ok(applied_names(&report))
}

async fn run_up_to_latest(
    pg_client: &mut tokio_postgres::Client,
    migrations: &Migrations,
) -> Result<(), Error> {
    refresh_call_budget(pg_client).await?;
    migrations.runner().run_async(pg_client).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{Duration, Instant};

    /// #2244: a cache of migrated databases keys on this, so it must change
    /// when a migration is added, edited or renamed.
    #[test]
    fn the_fingerprint_changes_with_the_migration_set() {
        let base = Migrations::embedded();
        assert_eq!(base.fingerprint(), Migrations::embedded().fingerprint());
        let mut added = Migrations::embedded();
        let next = added.list.len() + 1000;
        added.list.push(
            refinery::Migration::unapplied(&format!("V{next}__x"), "SELECT 1").expect("migration"),
        );
        assert_ne!(base.fingerprint(), added.fingerprint());
        let mut edited = Migrations::embedded();
        let last = edited.list.pop().expect("a migration");
        edited.list.push(
            refinery::Migration::unapplied(
                &format!("V{}__{}", last.version(), last.name()),
                "SELECT 2",
            )
            .expect("migration"),
        );
        assert_ne!(base.fingerprint(), edited.fingerprint());
        let mut renamed = Migrations::embedded();
        let last = renamed.list.pop().expect("a migration");
        renamed.list.push(
            refinery::Migration::unapplied(
                &format!("V{}__{}_renamed", last.version(), last.name()),
                last.sql().expect("embedded sql"),
            )
            .expect("migration"),
        );
        assert_ne!(base.fingerprint(), renamed.fingerprint());
    }

    /// Issue #599: inside a call, each migration pass runs under the budget
    /// left when the pass starts, not the one the session was opened with.
    /// The session's `statement_timeout` after the run is the budget the
    /// last pass was given.
    #[tokio::test]
    async fn each_migration_pass_gets_the_budget_left_when_it_starts() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let config = Config::from_dsn(db.dsn().to_string()).expect("dsn");
        let pool = Pool::new(&config).expect("pool");
        let setting = "select setting::bigint from pg_settings where name = 'statement_timeout'";
        let (opened, last) =
            crate::deadline::bounded(Instant::now(), Duration::from_secs(20), async {
                let attach = async {
                    let mut client = pool.connect_unpooled().await?;
                    let opened: i64 = client.query_one(setting, &[]).await?.get(0);
                    identity::prepare_attach(&mut client, &config).await?;
                    // Stands for the time the earlier migrations took.
                    tokio::time::sleep(Duration::from_millis(1500)).await;
                    run_migrations(&mut client, &Migrations::embedded()).await?;
                    let last: i64 = client.query_one(setting, &[]).await?.get(0);
                    Ok::<_, Error>((opened, last))
                };
                attach.await.map_err(crate::TrellisError::Engine)
            })
            .await
            .expect("migrate inside a call");
        assert!((19_000..=20_000).contains(&opened), "when opened: {opened}");
        assert!((1..=18_500).contains(&last), "for the last pass: {last}");
    }

    /// This binary's migrations plus `extra` (`(file name, sql)`), leaving
    /// the floor `floor`: a newer release, in one test.
    fn newer_release(extra: &[(&str, &str)], floor: &str) -> Migrations {
        let mut migrations = Migrations::embedded();
        for (name, sql) in extra {
            migrations
                .list
                .push(refinery::Migration::unapplied(name, sql).expect("migration"));
        }
        migrations.floor = floor.to_string();
        migrations
    }

    /// An additive migration of a newer release: a nullable column on a
    /// table this binary writes.
    const ADDITIVE: (&str, &str) = (
        "V9001__newer_additive",
        "alter table transform_definitions add column newer_note text",
    );

    /// A newer release's migration this binary can't read: it raises the
    /// floor, as ADR-0024 has every such migration do.
    const RAISES_FLOOR: (&str, &str) = (
        "V9002__newer_raises_floor",
        "update catalog_floor set version = '0.5.0' \
         where string_to_array(version, '.')::int[] < '{0,5,0}'",
    );

    async fn history(client: &tokio_postgres::Client) -> Vec<i32> {
        client
            .query(
                "select version from trellis.refinery_schema_history order by version",
                &[],
            )
            .await
            .expect("history")
            .iter()
            .map(|row| row.get(0))
            .collect()
    }

    /// ADR-0024 rules 2, 3 and 5: a binary at or above the catalog floor
    /// attaches to a catalog a newer release migrated, tolerating the
    /// migration it doesn't carry and applying nothing, and writes rows the
    /// newer release's additive column leaves `NULL`. Once the newer release
    /// raises the floor above it, it refuses, naming both versions, and
    /// changes nothing.
    #[tokio::test]
    async fn an_older_binary_attaches_above_the_floor_and_refuses_below_it() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let base = Config::from_dsn(db.dsn().to_string()).expect("dsn");
        let current = base.clone().with_binary_version("0.4.0");
        let newer = base.clone().with_binary_version("0.5.0");
        let pool = Pool::new(&base).expect("pool");
        let raw = pool.connect_unpooled().await.expect("connect");
        raw.batch_execute("create table public.src (id bigint primary key, v int)")
            .await
            .expect("source");

        migrate_carrying(&pool, &newer, &newer_release(&[ADDITIVE], "0.4.0"))
            .await
            .expect("the newer release migrates");
        let migrated = history(&raw).await;
        assert_eq!(migrated.last(), Some(&9001));

        migrate_carrying(&pool, &current, &Migrations::embedded())
            .await
            .expect("this release attaches at the floor and tolerates V9001");
        assert_eq!(history(&raw).await, migrated, "nothing applied or re-run");

        // It runs: a define writes a definition row without the newer column.
        let handle = crate::Trellis::connect(current.clone(), crate::TrellisOptions::default())
            .await
            .expect("connect");
        handle
            .apply("TRANSFORM src_copy FROM src SELECT v AS v")
            .await
            .expect("define");
        handle.shutdown().await.expect("shutdown");
        let note: Option<String> = raw
            .query_one(
                "select newer_note from trellis.transform_definitions \
                 where target_table like '%src_copy'",
                &[],
            )
            .await
            .expect("the definition row")
            .get(0);
        assert_eq!(note, None, "a row an older release wrote");

        migrate_carrying(
            &pool,
            &newer,
            &newer_release(&[ADDITIVE, RAISES_FLOOR], "0.5.0"),
        )
        .await
        .expect("the newer release raises the floor");
        let raised = history(&raw).await;

        let err = migrate_carrying(&pool, &current, &Migrations::embedded())
            .await
            .expect_err("below the floor");
        assert_eq!(err.code(), crate::ErrorCode::VersionFloor, "{err}");
        let message = err.to_string();
        assert!(
            message.contains("floor is 0.5.0") && message.contains("version 0.4.0"),
            "{message}"
        );
        assert_eq!(history(&raw).await, raised, "the refusal changed nothing");

        migrate_carrying(
            &pool,
            &newer,
            &newer_release(&[ADDITIVE, RAISES_FLOOR], "0.5.0"),
        )
        .await
        .expect("the newer release still attaches");
    }

    /// The floor a fresh migrate records is the one this binary's
    /// migrations declare ([`catalog_floor::CATALOG_FLOOR`]), and the marker's
    /// retired format version is 2, which releases before 0.2.0 refuse.
    #[tokio::test]
    async fn a_fresh_migrate_records_the_floor_this_binary_declares() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let config = Config::from_dsn(db.dsn().to_string()).expect("dsn");
        migrate(&config).await.expect("migrate");
        let raw = Pool::new(&config)
            .expect("pool")
            .connect_unpooled()
            .await
            .expect("connect");
        assert_eq!(
            catalog_floor::read_floor(&raw, config.schema())
                .await
                .expect("floor")
                .as_deref(),
            Some(catalog_floor::CATALOG_FLOOR)
        );
        let format: i32 = raw
            .query_one(
                "select instance_format_version from trellis.trellis_instance",
                &[],
            )
            .await
            .expect("marker")
            .get(0);
        assert_eq!(format, 2);
    }

    /// ADR-0024: the migration that adds definition floors gives every
    /// definition already stored floor 0.2.0, the baseline.
    #[tokio::test]
    async fn the_floor_migration_gives_every_existing_definition_the_baseline() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_empty_database().await;
        let config = Config::from_dsn(db.dsn().to_string()).expect("dsn");
        let pool = Pool::new(&config).expect("pool");
        let mut client = pool.connect_unpooled().await.expect("connect");
        identity::prepare_attach(&mut client, &config)
            .await
            .expect("prepare");
        let migrations = Migrations::embedded();
        let floor_migration = migrations
            .list
            .iter()
            .find(|migration| migration.name() == "definition_floor")
            .expect("the floor migration")
            .version();
        let before = migrations
            .list
            .iter()
            .map(|migration| migration.version())
            .filter(|&version| version < floor_migration)
            .max()
            .expect("a migration before it");
        run_up_to(&mut client, &migrations, before)
            .await
            .expect("migrate to before");
        client
            .batch_execute(
                "insert into source_table_versions (source_table, version) \
                 values ('public.s', 1), ('public.u', 1); \
                 insert into transform_definitions \
                 (target_table, source_table, source_version, definition_text, status) \
                 values ('public.t', 'public.s', 1, 'TRANSFORM t FROM s SELECT a AS a', 'live'), \
                        ('public.g', 'public.u', 1, \
                         'TRANSFORM g FROM u GROUP BY k SELECT k AS k, COUNT(*) AS n', 'paused')",
            )
            .await
            .expect("definitions stored before floors");

        run_up_to_latest(&mut client, &migrations)
            .await
            .expect("migrate");

        let floors: Vec<(String, String)> = client
            .query(
                "select target_table, floor_version from transform_definitions order by id",
                &[],
            )
            .await
            .expect("read the floors")
            .iter()
            .map(|row| (row.get(0), row.get(1)))
            .collect();
        assert_eq!(
            floors,
            [
                ("public.t".to_string(), "0.2.0".to_string()),
                ("public.g".to_string(), "0.2.0".to_string()),
            ]
        );
        let refused = client
            .execute(
                "update transform_definitions set floor_version = '0.2.0-rc.1'",
                &[],
            )
            .await;
        assert!(refused.is_err(), "a floor is a release: {refused:?}");
    }

    /// #2147: the key-encoding migration fills each existing record from
    /// the reading the release before it encoded by (each key column that
    /// can hold `NULL` now), rewrites no stored key, raises the floor, and
    /// changes nothing when it runs again.
    #[tokio::test]
    async fn the_key_encoding_migration_records_todays_reading() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_empty_database().await;
        let config = Config::from_dsn(db.dsn().to_string()).expect("dsn");
        let pool = Pool::new(&config).expect("pool");
        let mut client = pool.connect_unpooled().await.expect("connect");
        identity::prepare_attach(&mut client, &config)
            .await
            .expect("prepare");
        let migrations = Migrations::embedded();
        let encoding = migrations
            .list
            .iter()
            .find(|migration| migration.name() == "definition_key_encoding")
            .expect("the key encoding migration")
            .version();
        run_up_to(&mut client, &migrations, encoding - 1)
            .await
            .expect("migrate to before");
        // `public.dot` is a decoy for `public."dot.ted"`, whose name holds
        // the separator.
        client
            .batch_execute(
                "create table public.pk (id int primary key); \
                 create table public.mixed (t text not null, code text); \
                 create unique index on public.mixed (t, code) nulls not distinct; \
                 create table public.\"dot.ted\" (k text); \
                 create unique index on public.\"dot.ted\" (k) nulls not distinct; \
                 create table public.dot (k text not null unique); \
                 insert into definition_keys (table_name, key_columns, relation_oid, catalog_oid) \
                 select t, k, pg_catalog.to_regclass(r)::oid, \
                        'definition_keys'::pg_catalog.regclass::oid \
                 from (values ('public.pk', '{id}'::text[], 'public.pk'), \
                              ('public.mixed', '{t,code}', 'public.mixed'), \
                              ('public.dot.ted', '{k}', 'public.\"dot.ted\"'), \
                              ('public.dot', '{k}', 'public.dot')) v(t, k, r)",
            )
            .await
            .expect("records stored before the migration");
        let keys = "select table_name, key_columns, relation_oid from definition_keys order by 1";
        let rows = |rows: Vec<tokio_postgres::Row>| -> Vec<(String, Vec<String>, u32)> {
            rows.iter()
                .map(|r| (r.get(0), r.get(1), r.get(2)))
                .collect()
        };
        let before = rows(client.query(keys, &[]).await.expect("records"));

        run_up_to_latest(&mut client, &migrations)
            .await
            .expect("migrate");
        let encoded = "select table_name, encoded_columns from definition_keys order by 1";
        let read = |rows: Vec<tokio_postgres::Row>| -> Vec<(String, Vec<String>)> {
            rows.iter().map(|r| (r.get(0), r.get(1))).collect()
        };
        let expected: Vec<(String, Vec<String>)> = [
            ("public.dot", &[][..]),
            ("public.dot.ted", &["k"][..]),
            ("public.mixed", &["code"][..]),
            ("public.pk", &[][..]),
        ]
        .iter()
        .map(|(t, e)| (t.to_string(), e.iter().map(|c| c.to_string()).collect()))
        .collect();
        assert_eq!(
            read(client.query(encoded, &[]).await.expect("encodings")),
            expected
        );
        assert_eq!(
            rows(client.query(keys, &[]).await.expect("records")),
            before,
            "no key rewritten"
        );
        let floor = "select version from catalog_floor";
        let floor_after: String = client.query_one(floor, &[]).await.expect("floor").get(0);
        assert_eq!(floor_after, catalog_floor::CATALOG_FLOOR);

        // Again, after a column's `NOT NULL` changed: nothing moves.
        client
            .batch_execute(concat!(
                "alter table public.mixed alter column code set not null; ",
                include_str!("../migrations/V22__definition_key_encoding.sql")
            ))
            .await
            .expect("the migration again");
        assert_eq!(
            read(client.query(encoded, &[]).await.expect("encodings")),
            expected
        );
        let floor_again: String = client.query_one(floor, &[]).await.expect("floor").get(0);
        assert_eq!(floor_again, floor_after);
    }

    /// #1770: the migration that adds `definition_join_tables` leaves a
    /// JOIN definition stored before it as it was, and every reader of the
    /// joined tables reads its `join_table` as position 1 and nothing after
    /// it. It raises no floor.
    #[tokio::test]
    async fn the_joined_tables_migration_reads_an_existing_join_as_position_one() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_empty_database().await;
        let config = Config::from_dsn(db.dsn().to_string()).expect("dsn");
        let pool = Pool::new(&config).expect("pool");
        let mut client = pool.connect_unpooled().await.expect("connect");
        identity::prepare_attach(&mut client, &config)
            .await
            .expect("prepare");
        let migrations = Migrations::embedded();
        let joined_migration = migrations
            .list
            .iter()
            .find(|migration| migration.name() == "definition_join_tables")
            .expect("the joined tables migration")
            .version();
        run_up_to(&mut client, &migrations, joined_migration - 1)
            .await
            .expect("migrate to before");
        let floor_before: String = client
            .query_one("select version from catalog_floor", &[])
            .await
            .expect("floor")
            .get(0);
        let stored = "insert into source_table_versions (source_table, version) \
             values ('public.a', 1), ('public.s', 1); \
             insert into transform_definitions \
             (target_table, source_table, source_version, definition_text, status, \
              join_table, join_columns) \
             values ('public.v', 'public.a', 1, \
                     'TRANSFORM v FROM a JOIN b ON a.k = b.k SELECT b.x AS x', 'live', \
                     'public.b', '{\"x\": \"text\"}'), \
                    ('public.t', 'public.s', 1, 'TRANSFORM t FROM s SELECT a AS a', 'live', \
                     null, null)";
        client
            .batch_execute(stored)
            .await
            .expect("definitions stored before the migration");
        let row_before: String = client
            .query_one(
                "select row_to_json(d)::text from transform_definitions d where target_table = 'public.v'",
                &[],
            )
            .await
            .expect("row")
            .get(0);

        run_up_to_latest(&mut client, &migrations)
            .await
            .expect("migrate");

        let row_after: String = client
            .query_one(
                "select row_to_json(d)::text from transform_definitions d where target_table = 'public.v'",
                &[],
            )
            .await
            .expect("row")
            .get(0);
        assert_eq!(row_after, row_before, "the definition row is unchanged");
        let ids: Vec<i64> = client
            .query("select id from transform_definitions order by id", &[])
            .await
            .expect("ids")
            .iter()
            .map(|row| row.get(0))
            .collect();
        let joined = crate::defs::catalog::joined_tables_of(&client, ids[0])
            .await
            .expect("joined tables");
        assert_eq!(joined, ["public.b"]);
        let sides = crate::defs::catalog::join_sides_of(&client, ids[0])
            .await
            .expect("join sides");
        assert_eq!(sides.len(), 1);
        assert_eq!(sides[0].0, "public.b");
        assert_eq!(sides[0].1.len(), 1, "{:?}", sides[0].1);
        assert!(
            crate::defs::catalog::joined_tables_of(&client, ids[1])
                .await
                .expect("joined tables")
                .is_empty()
        );
        let floor_after: String = client
            .query_one("select version from catalog_floor", &[])
            .await
            .expect("floor")
            .get(0);
        // Only the key-encoding migration after it raises the floor.
        assert_ne!(floor_before, catalog_floor::CATALOG_FLOOR);
        assert_eq!(
            floor_after,
            catalog_floor::CATALOG_FLOOR,
            "the migration raises no floor"
        );
        // Position 1 is the definition row's own: a row for it is refused.
        let refused = client
            .execute(
                "insert into definition_join_tables (transform_id, position, table_name, columns) \
                 values ($1, 1, 'public.c', '{}')",
                &[&ids[0]],
            )
            .await;
        assert!(refused.is_err(), "{refused:?}");
    }

    /// ADR-0023 rule 3: a background process's takeover `migrate` runs the
    /// takeover work only while it is still due under the handover lock. Of
    /// two processes that found it due at once, the second finds the marker
    /// the first wrote, and runs nothing (here: leaves text this release
    /// refuses unpaused); an explicit `migrate` runs it every time. (That it
    /// runs when due: `tests/client_app/version_handover.rs`.)
    #[tokio::test]
    async fn a_takeover_migrate_runs_the_work_only_while_it_is_due() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let config = Config::from_dsn(db.dsn().to_string()).expect("dsn");
        let pool = Pool::new(&config).expect("pool");
        let raw = pool.connect_unpooled().await.expect("connect");
        raw.batch_execute("create table public.s (id bigint primary key, a numeric)")
            .await
            .expect("source");
        let handle = crate::Trellis::connect(config.clone(), crate::TrellisOptions::default())
            .await
            .expect("connect");
        handle
            .apply("TRANSFORM t FROM s SELECT a + 1 AS x")
            .await
            .expect("define");
        handle.shutdown().await.expect("shutdown");
        raw.batch_execute(
            "update trellis.transform_definitions \
             set definition_text = 'TRANSFORM t FROM s SELECT a+1AS x'",
        )
        .await
        .expect("text this release refuses");
        let paused = async || -> bool {
            raw.query_one(
                "select status = 'paused' from trellis.transform_definitions",
                &[],
            )
            .await
            .expect("t")
            .get(0)
        };

        let ran = migrate_reporting(&pool, &config).await.expect("migrate");
        assert_eq!(ran, None, "the marker names this version: not due");
        assert!(!paused().await, "ran no work");

        migrate_with_pool(&pool, &config).await.expect("migrate");
        assert!(
            paused().await,
            "an explicit migrate runs the work every time"
        );
    }
}
