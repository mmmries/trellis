//! Applies Trellis's ordered SQL migrations via `refinery`.
//!
//! Migration files live in `trellis/migrations/` and are embedded into the
//! binary by [`refinery::embed_migrations!`]. Applied versions are tracked in
//! refinery's `refinery_schema_history` table, in the schema configured on
//! [`Config`]. Each migration runs in its own transaction, so the ledger
//! never reflects a partial migration.
//!
//! Start at [`migrate`]. Before the runner touches the schema,
//! [`crate::identity`] decides whether attaching to it is safe, and
//! [`crate::catalog_floor`] whether this binary can read the catalog: its
//! version meets the catalog floor, and the applied history fits its
//! migrations. Applied migrations newer than any this binary carries are a
//! newer release's, which the floor says this one can read, so the runner
//! runs with refinery's `abort_missing` off, and only after that check has
//! classified the history.
//!
//! # Numbering and editing
//!
//! Versions are contiguous from 1 (a test checks the ledger against the files).
//! A migration that has shipped is never edited; a schema change is a new file
//! at the next version.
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

use std::time::Duration;

use crate::catalog_floor::{self, MigrationRecord};
use crate::config::Config;
use crate::error::Error;
use crate::handover;
use crate::identity;
use crate::pool::{Pool, quote_ident};
use crate::takeover;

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
/// [`crate::Trellis::migrate`] and [`crate::BlockingTrellis::migrate`] do
/// the same on their own pool; an embedder may call this directly to bring a
/// schema up to date without standing up a facade (ADR-0012). It opens the
/// one connection it needs from `config` and closes it before returning.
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

/// [`migrate`] as an older release would: this binary's migrations up to
/// version `last`, declaring the catalog floor `floor`, claimed as
/// `config`'s binary version. Released migrations are never edited, so this
/// builds the catalog of the release whose last migration is `last`.
#[cfg(any(test, feature = "test-util"))]
pub async fn migrate_as_release_through(
    config: &Config,
    last: i32,
    floor: &str,
) -> Result<(), Error> {
    let mut migrations = Migrations::embedded();
    migrations
        .list
        .retain(|migration| migration.version() <= last);
    migrations.floor = floor.to_string();
    migrate_carrying(&Pool::new(config)?, config, &migrations)
        .await
        .map(drop)
}

/// A background process's claim (ADR-0023, rules 5 and 6, or its own
/// version's pending migrations or restore): [`migrate_with_pool`] once the
/// claim is decided again under the handover lock taken exclusive, with
/// `grace` the grace period, so a `migrate` that overtook the decision wins.
/// Returns the migrations it ran, by name (`V9__worker_versions`), oldest
/// first, or `None` when the claim no longer holds and it changed nothing.
pub(crate) async fn claim_as_worker(
    pool: &Pool,
    config: &Config,
    grace: Duration,
) -> Result<Option<Vec<String>>, Error> {
    Ok(attach_with_lock(
        pool,
        config,
        &Migrations::embedded(),
        Attach::Worker { grace },
    )
    .await?
    .map(|attached| attached.ran))
}

/// What an attach that claimed did.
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

/// Who claims.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Attach {
    /// An explicit `migrate` (rule 3): it claims whoever owns the instance.
    Always,
    /// A background process (rules 5 and 6): it claims only while the rules
    /// still say so under the handover lock, with this grace period.
    Worker { grace: Duration },
}

async fn attach_with_lock(
    pool: &Pool,
    config: &Config,
    migrations: &Migrations,
    when: Attach,
) -> Result<Option<Attached>, Error> {
    // A claim (`crate::fence::claiming`): its transactions are unfenced. It
    // holds the handover lock exclusive while it changes anything, and
    // records this binary as the owner first, so no other version's fenced
    // write commits meanwhile, and a fence on another of its connections (a
    // restore's) would wait on the claim itself.
    crate::fence::claiming(async {
        if take_over_pre_claim(pool, config, migrations, when).await? == TakeOver::NoClaim {
            return Ok(None);
        }
        attach_locked(pool, config, migrations, when).await
    })
    .await
}

/// `migrate` as a public call ([`crate::Trellis::migrate_with_report`]): the
/// takeover from a release before the claim, when the catalog needs one,
/// within its own budget ([`takeover::BUDGET`]), then the claim within the
/// call's `budget`, from `submitted` or from the end of the takeover's wait.
pub(crate) async fn migrate_call(
    pool: &Pool,
    config: &Config,
    submitted: std::time::Instant,
    budget: Duration,
) -> Result<Migrated, crate::TrellisError> {
    migrate_call_carrying(
        pool,
        config,
        &Migrations::embedded(),
        submitted,
        budget,
        takeover::BUDGET,
    )
    .await
}

/// [`migrate_call`] for a binary carrying `migrations`, with the takeover's
/// budget `takeover_budget`: a test stands in for another release, and waits
/// less.
async fn migrate_call_carrying(
    pool: &Pool,
    config: &Config,
    migrations: &Migrations,
    submitted: std::time::Instant,
    budget: Duration,
    takeover_budget: Duration,
) -> Result<Migrated, crate::TrellisError> {
    use crate::TrellisError;
    crate::fence::claiming(async {
        let took_over = crate::deadline::bounded(crate::clock::now(), takeover_budget, async {
            take_over_pre_claim(pool, config, migrations, Attach::Always)
                .await
                .map_err(TrellisError::Engine)
        })
        .await?;
        let from = match took_over {
            TakeOver::Waited => crate::clock::now(),
            TakeOver::NotNeeded | TakeOver::NoClaim => submitted,
        };
        crate::deadline::bounded(from, budget, async {
            attach_locked(pool, config, migrations, Attach::Always)
                .await
                .map(|attached| attached.unwrap_or_default().migrated)
                .map_err(TrellisError::Engine)
        })
        .await
    })
    .await
}

/// [`attach`] under the attach lock.
async fn attach_locked(
    pool: &Pool,
    config: &Config,
    migrations: &Migrations,
    when: Attach,
) -> Result<Option<Attached>, Error> {
    // One attach at a time per database: the instance-conflict check reads
    // the markers other attaches write. The attach runs on the lock's own
    // session, so the lock can't end before it. See `identity::AttachLock`.
    let mut lock = identity::AttachLock::acquire(pool).await?;
    let attached = attach(lock.client(), pool, config, migrations, when).await;
    lock.release().await;
    attached
}

/// What [`take_over_pre_claim`] did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TakeOver {
    /// A release with the claim attached last, or none has: nothing to do.
    NotNeeded,
    /// A release before the claim yielded: the claim goes ahead.
    Waited,
    /// A background process's claim no longer holds: it changes nothing.
    NoClaim,
}

/// The start of every claim (ADR-0023, rule 11; `crate::takeover`): when a
/// release before the claim attached last, and this binary can read the
/// catalog, and the claim still holds ([`claim_holds`]), it commits the
/// catalog floor raised to the first claim release and waits for that
/// release to yield. The wait gives up only inside a deadline, with
/// [`Error::TakeoverTimeout`], leaving the raised floor; a retry finishes.
async fn take_over_pre_claim(
    pool: &Pool,
    config: &Config,
    migrations: &Migrations,
    when: Attach,
) -> Result<TakeOver, Error> {
    // Its own session, as the attach's: `migrate` never waits on the pool.
    let client = pool.connect_unpooled().await?;
    let schema = config.schema();
    if !takeover::predates_claim(&client, schema).await? {
        return Ok(TakeOver::NotNeeded);
    }
    // Nothing is raised on a catalog this binary would refuse.
    catalog_floor::check(
        &client,
        schema,
        config.binary_version(),
        &migrations.floor,
        &migrations.records(),
    )
    .await?;
    if !claim_holds(&client, config, when).await? {
        return Ok(TakeOver::NoClaim);
    }
    if takeover::raise_floor(&client, schema).await? {
        crate::instance_log::info!(
            "a Trellis release before {first} attached to this instance last: raised the catalog \
             floor to {first}, so its processes stand by; claiming once they have and their \
             transactions in flight have ended",
            first = takeover::FIRST_CLAIM_RELEASE
        );
    }
    let started = crate::clock::now();
    let give_up = || {
        crate::deadline::current().is_some_and(|deadline| deadline.remaining() <= TAKEOVER_MARGIN)
    };
    match takeover::wait_for_yield(&client, schema, config.binary_version(), give_up).await? {
        Ok(()) => {
            crate::instance_log::info!(
                "the release before {} yielded this instance after {} ms; claiming",
                takeover::FIRST_CLAIM_RELEASE,
                started.elapsed().as_millis()
            );
            Ok(TakeOver::Waited)
        }
        Err(holdouts) => Err(Error::TakeoverTimeout {
            budget: crate::deadline::current()
                .map(|deadline| deadline.budget())
                .unwrap_or_default(),
            waiting_on: holdouts.to_string(),
        }),
    }
}

/// How much of its budget a takeover's wait leaves when it gives up, so it
/// reports what it waited on before the server's `statement_timeout` cuts a
/// poll off.
const TAKEOVER_MARGIN: Duration = Duration::from_millis(500);

/// Whether a claim still holds: an explicit `migrate` (rule 3) claims every
/// time; a background process's claim only while the rules still say so, with
/// its grace period, and no `rollback`'s version hold stops it
/// ([`handover::decide`]). Every claim asks this before it changes anything:
/// as it starts the takeover from a release before the claim, so a held
/// process never raises the floor on a catalog an older release rebuilt, and
/// under the handover lock.
async fn claim_holds(
    client: &impl tokio_postgres::GenericClient,
    config: &Config,
    when: Attach,
) -> Result<bool, Error> {
    let Attach::Worker { grace } = when else {
        return Ok(true);
    };
    let observed = handover::observe(client, config.schema(), true).await?;
    Ok(matches!(
        handover::decide(config.binary_version(), &observed, grace),
        handover::Verdict::Claim(_)
    ))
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

    // ADR-0023: the claim holds the handover lock exclusive for the rest of
    // the attach, so it waits for every fenced write in flight and none of
    // another version commits after it. Session-level on the attach's own
    // session, which closes with it.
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

/// [`attach`] once the handover lock is held: the claim (ADR-0023). An
/// explicit `migrate` claims whatever runs (rule 3). A background process's
/// claim decides again first, and changes nothing when the rules no longer
/// let it claim: a `migrate` or another process claimed since it decided.
/// The claim runs the pending migrations, then the takeover work, which
/// records this version as owner.
async fn attach_under_handover(
    pg_client: &mut tokio_postgres::Client,
    pool: &Pool,
    config: &Config,
    migrations: &Migrations,
    when: Attach,
) -> Result<Option<Attached>, Error> {
    if !claim_holds(&*pg_client, config, when).await? {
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
    // Rule 4: an explicit `migrate`, of any version, takes the instance and
    // clears a `rollback`'s version hold. A background claim never gets
    // here while the hold stops it (`handover::decide`).
    let cleared = if when == Attach::Always {
        handover::clear_rollback_hold(&*txn, config.schema()).await?
    } else {
        None
    };
    // Rule 8: what another version's processes held is freed now, as their
    // own releases would be fenced out.
    let released = handover::release_other_versions(&*txn, config.binary_version()).await?;
    txn.commit().await?;
    crate::defs::grammar::log_unrunnable_pauses(&unrunnable);
    if let Some(hold) = cleared {
        crate::instance_log::info!(
            "migrate took the instance and cleared the version hold version {hold}'s `rollback` \
             left"
        );
    }
    if released.any() {
        crate::instance_log::info!(
            "the claim freed what other versions' processes held: {} segment claims, {} \
             drainers, {} chunk claims, {} self_check jobs",
            released.segment_claims,
            released.drainers,
            released.chunk_claims,
            released.self_check_jobs
        );
    }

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

/// Runs the pending migrations. Inside a public call it runs them one
/// `run_async` per migration, so that each migration's transaction gets the
/// budget remaining when it starts: a migration that doesn't fit is stopped
/// by the server and rolled back, and the ones before it stay applied.
/// Outside a call it is one `run_async`. Returns the migrations it ran, by
/// name, oldest first.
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
        "update catalog_floor set version = '0.6.0' \
         where string_to_array(version, '.')::int[] < '{0,6,0}'",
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
        let current = base.clone().with_binary_version("0.5.0");
        let newer = base.clone().with_binary_version("0.6.0");
        let pool = Pool::new(&base).expect("pool");
        let raw = pool.connect_unpooled().await.expect("connect");
        raw.batch_execute("create table public.src (id bigint primary key, v int)")
            .await
            .expect("source");

        migrate_carrying(&pool, &newer, &newer_release(&[ADDITIVE], "0.5.0"))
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
            &newer_release(&[ADDITIVE, RAISES_FLOOR], "0.6.0"),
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
            message.contains("floor is 0.6.0") && message.contains("version 0.5.0"),
            "{message}"
        );
        assert_eq!(history(&raw).await, raised, "the refusal changed nothing");

        migrate_carrying(
            &pool,
            &newer,
            &newer_release(&[ADDITIVE, RAISES_FLOOR], "0.6.0"),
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
                "select (to_jsonb(d) - 'build_xid')::text from transform_definitions d \
                 where target_table = 'public.v'",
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
                "select (to_jsonb(d) - 'build_xid')::text from transform_definitions d \
                 where target_table = 'public.v'",
                &[],
            )
            .await
            .expect("row")
            .get(0);
        // A later migration's new column aside (V29's `build_xid`).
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

    /// ADR-0023: a background process's claim runs only while the rules
    /// still say so under the handover lock. Of two processes that decided
    /// to claim at once, the second finds the owner the first wrote, and
    /// runs nothing (here: leaves text this release refuses unpaused); an
    /// explicit `migrate` claims every time. (That a worker claims when the
    /// rules say so: `tests/client_app/version_handover.rs`.)
    #[tokio::test]
    async fn a_worker_claim_runs_only_while_the_rules_still_say_so() {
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

        let ran = claim_as_worker(&pool, &config, Duration::from_secs(600))
            .await
            .expect("migrate");
        assert_eq!(ran, None, "the marker names this version: no claim");
        assert!(!paused().await, "ran no work");

        migrate_with_pool(&pool, &config).await.expect("migrate");
        assert!(
            paused().await,
            "an explicit migrate runs the work every time"
        );
    }

    /// A catalog a release before the claim left (ADR-0023, rule 11):
    /// migrated through V21, the last migration 0.3.x carries, and owned by
    /// 0.3.1. Returns a session on it.
    async fn pre_claim_catalog(config: &Config) -> tokio_postgres::Client {
        let pool = Pool::new(config).expect("pool");
        let mut client = pool.connect_unpooled().await.expect("connect");
        identity::prepare_attach(&mut client, config)
            .await
            .expect("prepare");
        run_up_to(&mut client, &Migrations::embedded(), 21)
            .await
            .expect("migrate as 0.3.1 did");
        client
            .execute(
                "insert into trellis_instance (schema_name, target_schema, attached_version) \
                 values ($1, $2, '0.3.1')",
                &[&config.schema(), &config.target_schema()],
            )
            .await
            .expect("0.3.1's marker");
        client
    }

    async fn owner_and_floor(client: &tokio_postgres::Client) -> (Option<String>, String) {
        let row = client
            .query_one(
                "select (select attached_version from trellis_instance), \
                        (select version from catalog_floor)",
                &[],
            )
            .await
            .expect("owner and floor");
        (row.get(0), row.get(1))
    }

    /// #2302 rules 1, 2, 5 and 6: an explicit `migrate` from a release
    /// before the claim raises the floor first, then waits for that
    /// release's live, not-standing-by registry rows. Out of budget, it fails
    /// with its own timeout code naming what it waited on, and leaves only
    /// the raised floor: no migration ran and the owner is unchanged. Once
    /// the old rows have aged out, a retry claims and migrates, and a define
    /// in the same deploy goes through.
    #[tokio::test]
    async fn a_takeover_from_a_release_before_the_claim_waits_for_it_and_retries() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_empty_database().await;
        let config = Config::from_dsn(db.dsn().to_string())
            .expect("dsn")
            .with_binary_version("0.4.0");
        let pool = Pool::new(&config).expect("pool");
        let raw = pre_claim_catalog(&config).await;
        raw.batch_execute(
            "create table public.src (id bigint primary key, v int); \
             insert into worker_registry (worker_id, version, standby) values \
               ('old-live', '0.3.1', false), ('old-standby', '0.3.1', true), \
               ('new-live', '0.4.0', false); \
             insert into worker_registry (worker_id, version, last_seen) values \
               ('old-gone', '0.3.1', now() - interval '1 minute')",
        )
        .await
        .expect("the old release's processes");
        let migrate = async || {
            migrate_call_carrying(
                &pool,
                &config,
                &Migrations::embedded(),
                crate::clock::now(),
                Duration::from_secs(30),
                Duration::from_secs(2),
            )
            .await
        };

        let err = migrate().await.expect_err("old-live never stands by");
        assert_eq!(err.code(), crate::ErrorCode::Timeout, "{err}");
        assert!(
            matches!(
                &err,
                crate::TrellisError::Engine(Error::TakeoverTimeout { .. })
            ),
            "{err}"
        );
        let message = err.to_string();
        assert!(
            message.contains("live: worker old-live at 0.3.1)")
                && message.contains("raised the catalog floor to 0.4.0"),
            "{message}"
        );
        assert_eq!(
            owner_and_floor(&raw).await,
            (Some("0.3.1".to_string()), "0.4.0".to_string()),
            "only the floor moved"
        );
        assert_eq!(history(&raw).await.last(), Some(&21), "no migration ran");

        raw.batch_execute(
            "update worker_registry set last_seen = now() - interval '1 minute' \
             where worker_id = 'old-live'",
        )
        .await
        .expect("old-live stood by and aged out");
        migrate().await.expect("the retry claims");
        assert_eq!(
            owner_and_floor(&raw).await,
            (
                Some("0.4.0".to_string()),
                catalog_floor::CATALOG_FLOOR.to_string()
            )
        );
        assert_eq!(
            history(&raw).await.last(),
            Migrations::embedded()
                .list
                .iter()
                .map(|migration| migration.version())
                .max()
                .as_ref()
        );
        let handle = crate::Trellis::connect(config.clone(), crate::TrellisOptions::default())
            .await
            .expect("connect");
        handle
            .apply("TRANSFORM src_copy FROM src SELECT v AS v")
            .await
            .expect("a define in the same deploy");
        handle.shutdown().await.expect("shutdown");
    }

    /// #2302 rule 2: once the old release's processes have stood by, the
    /// takeover waits for every transaction that held a lock on an instance
    /// relation, so an old drain page in flight across the yield commits
    /// before the claim, not after it.
    #[tokio::test]
    async fn a_takeover_waits_for_the_old_releases_transactions_in_flight() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_empty_database().await;
        let config = Config::from_dsn(db.dsn().to_string())
            .expect("dsn")
            .with_binary_version("0.4.0");
        let pool = Pool::new(&config).expect("pool");
        let raw = pre_claim_catalog(&config).await;
        let old = pool.connect_unpooled().await.expect("connect");
        old.batch_execute("begin; select count(*) from segments")
            .await
            .expect("an old drain page");
        let page = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(1500)).await;
            let last: std::time::SystemTime = old
                .query_one("select clock_timestamp()", &[])
                .await
                .expect("its last statement")
                .get(0);
            old.batch_execute("commit").await.expect("it commits");
            last
        });

        migrate_call_carrying(
            &pool,
            &config,
            &Migrations::embedded(),
            crate::clock::now(),
            Duration::from_secs(30),
            Duration::from_secs(30),
        )
        .await
        .expect("migrate");
        let page_ended = page.await.expect("the page");
        let claimed_at: std::time::SystemTime = raw
            .query_one("select claimed_at from trellis_instance", &[])
            .await
            .expect("the claim")
            .get(0);
        assert!(
            claimed_at > page_ended,
            "the claim ({claimed_at:?}) came after the old page ended ({page_ended:?})"
        );
    }

    /// #2337 rule 1: an old drain paging a large share keeps its claim fresh
    /// and opens a transaction per page, with no standby check between
    /// pages. The takeover waits until that claim goes quiet before its
    /// `pg_locks` snapshot, so the share's later pages commit before the
    /// claim, not after it.
    #[tokio::test]
    async fn a_takeover_waits_for_an_old_paged_drain_to_finish_its_share() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_empty_database().await;
        let config = Config::from_dsn(db.dsn().to_string())
            .expect("dsn")
            .with_binary_version("0.4.0");
        let pool = Pool::new(&config).expect("pool");
        let raw = pre_claim_catalog(&config).await;
        raw.batch_execute(
            "insert into worker_registry (worker_id, version, last_seen) values \
               ('old-drainer', '0.3.1', now() - interval '1 minute'); \
             insert into seg_claims (seg_seq, bucket, claimed_by) values (1, 0, 'old-drainer')",
        )
        .await
        .expect("an old drain's claim, its process's row aged out");
        let old = pool.connect_unpooled().await.expect("connect");
        let drain = tokio::spawn(async move {
            // The heartbeat refreshes the claim while the first page applies.
            for _ in 0..6 {
                tokio::time::sleep(Duration::from_millis(250)).await;
                old.execute(
                    "update seg_claims set claimed_at = clock_timestamp() \
                     where claimed_by = 'old-drainer'",
                    &[],
                )
                .await
                .expect("a heartbeat");
            }
            // The second and last page: its own transaction, begun now.
            old.batch_execute(
                "begin; select count(*) from segments; \
                 delete from seg_claims where claimed_by = 'old-drainer'",
            )
            .await
            .expect("the last page");
            let last: std::time::SystemTime = old
                .query_one("select clock_timestamp()", &[])
                .await
                .expect("its last statement")
                .get(0);
            old.batch_execute("commit").await.expect("it commits");
            last
        });

        migrate_call_carrying(
            &pool,
            &config,
            &Migrations::embedded(),
            crate::clock::now(),
            Duration::from_secs(30),
            Duration::from_secs(30),
        )
        .await
        .expect("migrate");
        let page_ended = drain.await.expect("the drain");
        let claimed_at: std::time::SystemTime = raw
            .query_one("select claimed_at from trellis_instance", &[])
            .await
            .expect("the claim")
            .get(0);
        assert!(
            claimed_at > page_ended,
            "the claim ({claimed_at:?}) came after the old drain's last page ({page_ended:?})"
        );
    }

    /// #2337 rules 1 and 2: a fresh build-chunk claim holds the takeover, and
    /// an explicit `migrate` past its budget fails with the takeover timeout
    /// naming it, leaving only the raised floor. Claims not refreshed within
    /// the quiet window (a dead process's) hold nothing, and the takeover
    /// reclaims none of them before the claim.
    #[tokio::test]
    async fn fresh_claims_hold_a_takeover_and_stale_ones_dont() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_empty_database().await;
        let config = Config::from_dsn(db.dsn().to_string())
            .expect("dsn")
            .with_binary_version("0.4.0");
        let pool = Pool::new(&config).expect("pool");
        let raw = pre_claim_catalog(&config).await;
        // No definition behind the chunks: the foreign key isn't the point.
        raw.batch_execute(
            "set session_replication_role = replica; \
             insert into seg_claims (seg_seq, bucket, claimed_by, claimed_at) values \
               (1, 0, 'dead-drainer', now() - interval '1 minute'); \
             insert into backfill_chunks (id, definition_id, kind, claimed_by, claimed_at) values \
               (1, 1, 'sweep', 'dead-builder', now() - interval '1 minute'), \
               (2, 1, 'sweep', 'old-builder', now()); \
             set session_replication_role = origin",
        )
        .await
        .expect("old claims");
        let migrate = async || {
            migrate_call_carrying(
                &pool,
                &config,
                &Migrations::embedded(),
                crate::clock::now(),
                Duration::from_secs(30),
                Duration::from_secs(2),
            )
            .await
        };

        let err = migrate().await.expect_err("old-builder's claim is fresh");
        assert!(
            matches!(
                &err,
                crate::TrellisError::Engine(Error::TakeoverTimeout { .. })
            ),
            "{err}"
        );
        assert!(
            err.to_string()
                .contains("1 drain or build claim refreshed in the last 20 s"),
            "{err}"
        );
        assert_eq!(
            owner_and_floor(&raw).await,
            (Some("0.3.1".to_string()), "0.4.0".to_string()),
            "only the floor moved"
        );
        let left: i64 = raw
            .query_one(
                "select (select count(*) from seg_claims) \
                      + (select count(*) from backfill_chunks where claimed_by is not null)",
                &[],
            )
            .await
            .expect("claims")
            .get(0);
        assert_eq!(left, 3, "the takeover reclaims nothing before the claim");

        raw.batch_execute(
            "update backfill_chunks set claimed_at = now() - interval '1 minute' where id = 2",
        )
        .await
        .expect("old-builder went quiet");
        migrate().await.expect("stale claims don't hold the retry");
        assert_eq!(owner_and_floor(&raw).await.0, Some("0.4.0".to_string()));
    }

    /// #2337 rule 1, the window: an old release may refresh its claims as
    /// rarely as half its default reclaim TTL (15 s), so a claim that old
    /// still holds the takeover; one past the window, below the TTL, doesn't.
    #[tokio::test]
    async fn the_quiet_window_covers_the_slowest_old_heartbeat() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_empty_database().await;
        let config = Config::from_dsn(db.dsn().to_string())
            .expect("dsn")
            .with_binary_version("0.4.0");
        let raw = pre_claim_catalog(&config).await;
        raw.batch_execute(
            "set session_replication_role = replica; \
             insert into seg_claims (seg_seq, bucket, claimed_by, claimed_at) values \
               (1, 0, 'slow-drainer', now() - interval '15 seconds'), \
               (2, 0, 'dead-drainer', now() - interval '25 seconds'); \
             insert into backfill_chunks (id, definition_id, kind, claimed_by, claimed_at) values \
               (1, 1, 'sweep', 'slow-builder', now() - interval '15 seconds'), \
               (2, 1, 'sweep', 'dead-builder', now() - interval '25 seconds'); \
             set session_replication_role = origin",
        )
        .await
        .expect("old claims");
        assert_eq!(
            takeover::claims_held(&raw, config.schema())
                .await
                .expect("claims"),
            2,
            "the slow heartbeat's claims hold; the dead ones don't"
        );
    }

    /// #2302 rule 2: the staging-worker lock holds a takeover until no
    /// session but one a registry row of this version names holds it; a
    /// row of another version naming the holder doesn't count.
    #[tokio::test]
    async fn the_staging_lock_holds_a_takeover_unless_this_version_holds_it() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_empty_database().await;
        let config = Config::from_dsn(db.dsn().to_string()).expect("dsn");
        let raw = pre_claim_catalog(&config).await;
        let holds = async || {
            takeover::processes_holding_out(&raw, config.schema(), "0.4.0")
                .await
                .expect("read")
                .staging_lock
        };
        assert!(!holds().await, "nobody holds it");

        let leader = Pool::new(&config)
            .expect("pool")
            .connect_unpooled()
            .await
            .expect("connect");
        let pid: i32 = leader
            .query_one(
                "select pg_backend_pid() from (select pg_advisory_lock($1)) l",
                &[&crate::staging::session::producer_singleton_lock_key(
                    config.schema(),
                )],
            )
            .await
            .expect("take the staging lock")
            .get(0);
        assert!(
            holds().await,
            "a release before 0.2.0's leader, with no row"
        );
        raw.execute(
            "insert into worker_registry (worker_id, version, staging_pid) \
             values ('old', '0.3.1', $1)",
            &[&pid],
        )
        .await
        .expect("an old leader's row");
        assert!(holds().await, "the old release's leader");
        raw.execute(
            "update worker_registry set version = '0.4.0' where worker_id = 'old'",
            &[],
        )
        .await
        .expect("this version's row");
        assert!(!holds().await, "this version's own leader");
    }

    /// #2302 rules 1 and 4: a background process's claim from a release
    /// before the claim asks the claim rules before it raises anything, and
    /// then takes over with no budget.
    #[tokio::test]
    async fn a_background_takeover_raises_the_floor_only_when_it_claims() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_empty_database().await;
        let base = Config::from_dsn(db.dsn().to_string()).expect("dsn");
        let pool = Pool::new(&base).expect("pool");
        let raw = pre_claim_catalog(&base).await;
        raw.batch_execute(
            "insert into worker_registry (worker_id, version) values ('old', '0.3.1')",
        )
        .await
        .expect("0.3.1 is live");

        let older = base.clone().with_binary_version("0.3.0");
        let ran = claim_as_worker(&pool, &older, Duration::from_secs(600))
            .await
            .expect("an older process beside a live owner");
        assert_eq!(ran, None);
        assert_eq!(
            owner_and_floor(&raw).await,
            (Some("0.3.1".to_string()), "0.2.0".to_string()),
            "it raised nothing"
        );

        raw.batch_execute("update worker_registry set standby = true")
            .await
            .expect("the old process stands by");
        let newer = base.clone().with_binary_version("0.4.0");
        let ran = claim_as_worker(&pool, &newer, Duration::from_secs(600))
            .await
            .expect("a newer process claims")
            .expect("it claimed");
        assert!(
            ran.first().is_some_and(|name| name.starts_with("V22__")),
            "{ran:?}"
        );
        assert_eq!(
            owner_and_floor(&raw).await,
            (
                Some("0.4.0".to_string()),
                catalog_floor::CATALOG_FLOOR.to_string()
            )
        );
    }

    /// #2304 rule 5: after a `rollback` by 0.4.0, the older release rebuilds
    /// the catalog and owns it, and the hold the rollback left survives the
    /// rebuild. A background process at or above the hold stands by: it
    /// doesn't raise the floor on the rebuilt catalog, though the old
    /// release's processes stand by and it would otherwise take over. An
    /// explicit `migrate` then takes over and clears the hold.
    #[tokio::test]
    async fn a_rollback_hold_stops_a_background_takeover_until_migrate() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_empty_database().await;
        let base = Config::from_dsn(db.dsn().to_string()).expect("dsn");
        let pool = Pool::new(&base).expect("pool");
        let raw = pre_claim_catalog(&base).await;
        raw.batch_execute(&format!(
            "comment on schema {} is {}; \
             insert into worker_registry (worker_id, version, standby) \
             values ('old', '0.3.1', true)",
            quote_ident(base.schema()),
            crate::pool::quote_literal(&handover::rollback_hold_comment("0.4.0")),
        ))
        .await
        .expect("the hold, and 0.3.1 standing by");

        for version in ["0.4.0", "0.5.0"] {
            let worker = base.clone().with_binary_version(version);
            let ran = claim_as_worker(&pool, &worker, Duration::from_secs(600))
                .await
                .expect("a held process stands by");
            assert_eq!(ran, None, "{version} claimed past the hold");
            assert_eq!(
                owner_and_floor(&raw).await,
                (Some("0.3.1".to_string()), "0.2.0".to_string()),
                "{version} raised the floor past the hold"
            );
        }

        let migrate = base.clone().with_binary_version("0.4.0");
        migrate_with_pool(&pool, &migrate)
            .await
            .expect("an explicit migrate takes over");
        assert_eq!(
            owner_and_floor(&raw).await,
            (
                Some("0.4.0".to_string()),
                catalog_floor::CATALOG_FLOOR.to_string()
            )
        );
        assert_eq!(
            handover::rollback_hold(&raw, base.schema())
                .await
                .expect("hold"),
            None,
            "migrate cleared the hold"
        );
    }

    /// A catalog a release with the claim migrated never waits, and one no
    /// release has migrated has no one to wait for.
    #[tokio::test]
    async fn only_a_catalog_before_the_claim_predates_it() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_empty_database().await;
        let config = Config::from_dsn(db.dsn().to_string()).expect("dsn");
        let raw = Pool::new(&config)
            .expect("pool")
            .connect_unpooled()
            .await
            .expect("connect");
        assert!(
            !takeover::predates_claim(&raw, config.schema())
                .await
                .expect("read")
        );
        let pre = pre_claim_catalog(&config).await;
        assert!(
            takeover::predates_claim(&pre, config.schema())
                .await
                .expect("read")
        );
        migrate(&config).await.expect("migrate");
        assert!(
            !takeover::predates_claim(&pre, config.schema())
                .await
                .expect("read")
        );
    }
}
