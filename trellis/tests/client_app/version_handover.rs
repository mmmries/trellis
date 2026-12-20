//! Version handover (`docs/decisions/0023-version-handover.md`), with the
//! binary version injected (`Config::with_binary_version`) so several
//! versions share one database in one test. Each check is driven directly: a
//! background process's first handover pass runs inside `Trellis::connect`,
//! later passes are stepped with `client::handover_pass_as`, the grace period
//! is stepped with an engine clock (`trellis::dev::clock::EngineClock`), and
//! calls are made after the state they test is set up. Nothing waits for a
//! poll or for the grace period.
//!
//! `OLD`, `MID` and `NEW` are three releases at or above the catalog floor,
//! in that order. `OLD` is this build's own release, so the harness's claim of
//! the database as this build is a claim as `OLD`; `MID` is a pre-release of
//! `OLD`'s next patch, so it stays between them at every version.

use std::sync::LazyLock;
use std::time::Duration;

use testkit::TestCluster;
use tokio_postgres::Client;
use trellis::client::{HandoverPass, handover_pass_as};
use trellis::dev::clock::EngineClock;
use trellis::pool::Pool;
use trellis::staging::ProducerSession;
use trellis::{Config, ErrorCode, Trellis, TrellisError, TrellisOptions};

const OLD: &str = env!("CARGO_PKG_VERSION");
static MID: LazyLock<String> = LazyLock::new(|| {
    let patch: u64 = env!("CARGO_PKG_VERSION_PATCH").parse().expect("patch");
    format!(
        "{}.{}.{}-handover-test",
        env!("CARGO_PKG_VERSION_MAJOR"),
        env!("CARGO_PKG_VERSION_MINOR"),
        patch + 1
    )
});
const NEW: &str = "9.9.9-handover-test";
const OTHER: &str = NEW;

/// The grace period every stepped pass runs with.
const GRACE: Duration = Duration::from_secs(600);

fn config(db: &testkit::TestDatabase) -> Config {
    Config::from_dsn(db.dsn().to_string()).expect("config")
}

fn at(db: &testkit::TestDatabase, version: &str) -> Config {
    config(db).with_binary_version(version)
}

async fn raw(db: &testkit::TestDatabase) -> Client {
    let (client, connection) = tokio_postgres::connect(db.dsn(), tokio_postgres::NoTls)
        .await
        .expect("connect");
    tokio::spawn(async move {
        let _ = connection.await;
    });
    client
        .batch_execute(&format!(
            "set search_path to {}, public",
            trellis::config::DEFAULT_SCHEMA
        ))
        .await
        .expect("search_path");
    client
}

/// `(worker_id, version, standby)` of every registered row, by worker id.
async fn registry(raw: &Client) -> Vec<(String, Option<String>, bool)> {
    raw.query(
        "select worker_id, version, standby from worker_registry order by worker_id",
        &[],
    )
    .await
    .expect("read the registry")
    .iter()
    .map(|row| (row.get(0), row.get(1), row.get(2)))
    .collect()
}

/// `(owner, claimed by an explicit rollback, claimed at)` as the marker
/// records them.
async fn owner(raw: &Client) -> (Option<String>, bool, Option<String>) {
    let row = raw
        .query_one(
            "select attached_version, claimed_by_rollback, claimed_at::text from trellis_instance",
            &[],
        )
        .await
        .expect("the marker");
    (row.get(0), row.get(1), row.get(2))
}

fn refused(result: Result<impl std::fmt::Debug, TrellisError>) -> TrellisError {
    let err = result.expect_err("refused: another version owns the instance");
    assert_eq!(err.code(), ErrorCode::VersionHandover, "{err}");
    err
}

/// One stepped handover pass of a drain-only process of `version`
/// registered as `worker`.
async fn pass(db: &testkit::TestDatabase, version: &str, worker: &str) -> HandoverPass {
    pass_between(db, version, worker, async || {}).await
}

/// [`pass`], running `between` after the pass decides and before it claims.
async fn pass_between(
    db: &testkit::TestDatabase,
    version: &str,
    worker: &str,
    between: impl AsyncFnOnce(),
) -> HandoverPass {
    let cfg = at(db, version);
    let pool = Pool::new(&cfg).expect("pool");
    handover_pass_as(&pool, &cfg, worker, GRACE, between)
        .await
        .expect("pass")
}

/// A define-only handle of `version`.
async fn definer(db: &testkit::TestDatabase, version: &str) -> Trellis {
    Trellis::connect(at(db, version), TrellisOptions::default())
        .await
        .expect("connect a define-only handle")
}

/// An explicit `migrate` of `version`.
async fn migrate_as(db: &testkit::TestDatabase, version: &str) {
    let handle = definer(db, version).await;
    handle.migrate().await.expect("migrate");
    handle.shutdown().await.expect("shutdown");
}

fn stands_by(pass: &HandoverPass) -> bool {
    !pass.works && pass.claimed.is_none() && pass.standing_by.is_some()
}

/// Rules 3, 7 and 10 across a cross-version deploy: the old release's worker
/// owns the instance; a newer handle's calls refuse, naming the owner and
/// the remedy, while its reads and `status` work and say why. The newer
/// release's `migrate` then claims at once beside the live old worker, which
/// stands by at its next pass; the old version's calls refuse and the new
/// one's go through.
#[tokio::test]
async fn an_explicit_migrate_claims_at_once_beside_a_live_owner() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let raw = raw(&db).await;
    raw.batch_execute(
        "create table public.m (id bigint primary key, g bigint not null); \
         create index on public.m (g)",
    )
    .await
    .expect("source");

    // The old worker's first pass, in `connect`, claims: OLD is newer than
    // the build that migrated the database (rule 5).
    let old = Trellis::connect(
        at(&db, OLD),
        TrellisOptions {
            staging: true,
            drain_threads: 1,
            ..Default::default()
        },
    )
    .await
    .expect("connect the old version");
    assert_eq!(owner(&raw).await.0.as_deref(), Some(OLD));
    old.apply("TRANSFORM m_agg FROM m GROUP BY g SELECT g AS g, COUNT(*) AS n")
        .await
        .expect("the owner defines");
    let old_worker = registry(&raw).await[0].0.clone();

    // Rule 10: every state-changing call refuses from a handle of a version
    // that doesn't own the instance; read-only calls keep working.
    let new = definer(&db, NEW).await;
    let err = refused(new.apply("TRANSFORM m_copy FROM m SELECT g AS g").await);
    let text = err.to_string();
    for needle in [
        NEW,
        &format!("version {OLD} owns it"),
        &old_worker,
        "run `migrate`",
    ] {
        assert!(text.contains(needle), "{needle:?} missing from {text}");
    }
    refused(new.apply("PAUSE TRANSFORM m_agg").await);
    refused(new.request_backfill("public.m").await);
    refused(new.release_key("m_agg", "public.m", "1").await);
    refused(new.detect_capture_disruptions().await);
    refused(
        new.self_check(
            "m_agg",
            trellis::SelfCheckMode::Standard,
            Duration::from_secs(1),
        )
        .await,
    );
    assert_eq!(new.definitions().await.expect("listing").len(), 1);
    let seen = new
        .status("m_agg")
        .await
        .expect("status")
        .expect("defined")
        .version_handover
        .expect("status says why");
    assert_eq!(seen.this_version, NEW);
    assert_eq!(seen.owner.as_deref(), Some(OLD));
    assert!(
        seen.processes.iter().any(|p| p.worker_id == old_worker),
        "{seen:?}"
    );

    // Rule 3: the newer release's `migrate` claims beside the live owner.
    new.migrate()
        .await
        .expect("migrate claims beside a live process");
    assert_eq!(owner(&raw).await.0.as_deref(), Some(NEW));
    assert!(!owner(&raw).await.1, "a claim upward is no rollback");
    new.apply("PAUSE TRANSFORM m_agg")
        .await
        .expect("the owner changes state");
    refused(old.apply("RESUME TRANSFORM m_agg").await);
    assert!(stands_by(&pass(&db, OLD, &old_worker).await));
    let rows = registry(&raw).await;
    assert!(
        rows.iter()
            .any(|(id, _, standby)| *id == old_worker && *standby),
        "the old worker stands by: {rows:?}"
    );

    // The old worker isn't the owner: its clean shutdown leaves the owner's
    // last heartbeat (`owner_seen_at`) unset.
    old.shutdown().await.expect("shutdown");
    let seen: Option<String> = raw
        .query_one("select owner_seen_at::text from trellis_instance", &[])
        .await
        .expect("the marker")
        .get(0);
    assert_eq!(seen, None, "a non-owner's shutdown records nothing");
    new.shutdown().await.expect("shutdown");
}

/// Rules 3 and 4: an explicit `migrate` of an older release takes the
/// instance from a newer owner and sticks: the newer worker, live or
/// restarted, stands by rather than claiming it back. An explicit `migrate`
/// of the newer release clears it. A `migrate` of the owner's own version
/// changes neither the claim time nor the rollback flag.
#[tokio::test]
async fn an_explicit_rollback_sticks_until_an_explicit_migrate() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let raw = raw(&db).await;
    migrate_as(&db, NEW).await;
    assert!(pass(&db, NEW, "new-1").await.works);

    migrate_as(&db, OLD).await;
    let rolled_back = owner(&raw).await;
    assert_eq!(rolled_back.0.as_deref(), Some(OLD));
    assert!(rolled_back.1, "a migrate down is an explicit rollback");
    assert!(pass(&db, OLD, "old-1").await.works);
    assert!(
        stands_by(&pass(&db, NEW, "new-1").await),
        "the live newer worker stands by"
    );
    assert!(
        stands_by(&pass(&db, NEW, "new-2").await),
        "so does a restarted one"
    );

    migrate_as(&db, OLD).await;
    assert_eq!(
        owner(&raw).await,
        rolled_back,
        "the owner's own migrate changes nothing"
    );

    migrate_as(&db, NEW).await;
    let forward = owner(&raw).await;
    assert_eq!(forward.0.as_deref(), Some(NEW));
    assert!(!forward.1, "the newer migrate clears the rollback");
    assert!(pass(&db, NEW, "new-1").await.works);
    assert!(stands_by(&pass(&db, OLD, "old-1").await));
}

/// Rule 5: a background process newer than the owner claims by itself at
/// once, beside a live owner, and the owner's process then stands by. An
/// older one never claims that way.
#[tokio::test]
async fn a_newer_worker_claims_by_itself() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let raw = raw(&db).await;
    migrate_as(&db, &MID).await;
    assert!(pass(&db, &MID, "mid-1").await.works);
    assert!(
        stands_by(&pass(&db, OLD, "old-1").await),
        "an older worker never claims by rule 5"
    );

    let new = pass(&db, NEW, "new-1").await;
    assert!(new.works, "{new:?}");
    assert_eq!(new.claimed.as_deref(), Some("Newer"));
    let log = new.log.expect("the claim is logged");
    assert!(log.contains("newer than the owner"), "{log}");
    assert_eq!(owner(&raw).await.0.as_deref(), Some(NEW));
    assert!(!owner(&raw).await.1);
    assert!(stands_by(&pass(&db, &MID, "mid-1").await));
}

/// A handle that runs no background work never claims: connecting a
/// define-only handle of a newer release leaves the owner as it was.
#[tokio::test]
async fn a_define_only_handle_never_claims() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let raw = raw(&db).await;
    migrate_as(&db, OLD).await;
    let new = definer(&db, NEW).await;
    refused(new.apply("PAUSE TRANSFORM nothing").await);
    assert_eq!(owner(&raw).await.0.as_deref(), Some(OLD));
    new.shutdown().await.expect("shutdown");
}

/// Rule 6 for an older worker: once the owner's version has been silent for
/// the grace period (no live row, no claim since), a standing-by older
/// process claims; not a second earlier. Such a claim isn't an explicit
/// rollback, so a newer worker then claims back by rule 5.
#[tokio::test]
async fn an_older_worker_claims_after_the_grace_period() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let raw = raw(&db).await;
    migrate_as(&db, NEW).await;
    let clock = EngineClock::new();
    let _entered = clock.enter();

    assert!(stands_by(&pass(&db, OLD, "old-1").await));
    clock.step(GRACE.as_secs() as i64 - 5);
    assert!(
        stands_by(&pass(&db, OLD, "old-1").await),
        "not before the grace period"
    );
    clock.step(10);
    let claim = pass(&db, OLD, "old-1").await;
    assert!(claim.works, "{claim:?}");
    assert_eq!(claim.claimed.as_deref(), Some("Silent"));
    let log = claim.log.expect("the claim is logged");
    assert!(log.contains("silent for the grace period"), "{log}");
    let claimed = owner(&raw).await;
    assert_eq!(claimed.0.as_deref(), Some(OLD));
    assert!(!claimed.1, "a claim after the grace period doesn't stick");

    assert_eq!(
        pass(&db, NEW, "new-1").await.claimed.as_deref(),
        Some("Newer")
    );
}

/// #2321: a handle connected the way `trellis run` connects one (staging and
/// drain threads, `--claim-grace-period`, no `migrate`) claims only by the
/// background-process rules. Older than a live owner, it stands by and
/// claims nothing, so no rollback is recorded; restarted once the owner has
/// been silent for its own grace period (90 s here, not the default), it
/// claims, and the claim doesn't stick.
#[tokio::test]
async fn a_run_shaped_handle_older_than_the_owner_claims_only_after_its_grace_period() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let raw = raw(&db).await;
    let grace = Duration::from_secs(90);
    let run_options = || TrellisOptions {
        staging: true,
        drain_threads: 2,
        claim_grace_period: grace,
        ..Default::default()
    };
    migrate_as(&db, NEW).await;
    let owner_worker = Trellis::connect(
        at(&db, NEW),
        TrellisOptions {
            drain_threads: 1,
            ..Default::default()
        },
    )
    .await
    .expect("the owner's worker");

    let run = Trellis::connect(at(&db, OLD), run_options())
        .await
        .expect("an older `run` connects and stands by");
    let marker = owner(&raw).await;
    assert_eq!(marker.0.as_deref(), Some(NEW), "it didn't claim");
    assert!(!marker.1, "no rollback recorded");
    let rows = registry(&raw).await;
    assert!(
        rows.iter()
            .any(|(_, version, standby)| version.as_deref() == Some(OLD) && *standby),
        "{rows:?}"
    );
    run.shutdown().await.expect("shutdown");
    owner_worker.shutdown().await.expect("the owner stops");

    let clock = EngineClock::new();
    let _entered = clock.enter();
    clock.step(grace.as_secs() as i64 - 5);
    let run = Trellis::connect(at(&db, OLD), run_options())
        .await
        .expect("a restart before the grace period");
    assert_eq!(owner(&raw).await.0.as_deref(), Some(NEW), "not before it");
    run.shutdown().await.expect("shutdown");

    clock.step(10);
    let run = Trellis::connect(at(&db, OLD), run_options())
        .await
        .expect("a restart after the grace period");
    let marker = owner(&raw).await;
    assert_eq!(marker.0.as_deref(), Some(OLD), "it claims");
    assert!(!marker.1, "a claim after the grace period doesn't stick");
    run.shutdown().await.expect("shutdown");
}

/// Rule 6 for a newer worker behind an explicit rollback: it claims once the
/// rolled-back owner's version has been silent for the grace period.
#[tokio::test]
async fn a_newer_worker_behind_a_rollback_claims_after_the_grace_period() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let raw = raw(&db).await;
    migrate_as(&db, NEW).await;
    migrate_as(&db, OLD).await;
    assert!(owner(&raw).await.1, "sticky");
    let clock = EngineClock::new();
    let _entered = clock.enter();

    assert!(stands_by(&pass(&db, NEW, "new-1").await));
    clock.step(GRACE.as_secs() as i64 + 1);
    let claim = pass(&db, NEW, "new-1").await;
    assert_eq!(claim.claimed.as_deref(), Some("Silent"), "{claim:?}");
    assert_eq!(owner(&raw).await.0.as_deref(), Some(NEW));
}

/// Rule 6 never fires beside a live owner, in either direction, however long
/// ago the owner claimed: a row of the owner's version within the TTL is a
/// heartbeat.
#[tokio::test]
async fn the_grace_period_never_runs_out_beside_a_live_owner() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    migrate_as(&db, NEW).await;
    let clock = EngineClock::new();
    let _entered = clock.enter();
    clock.step(10 * GRACE.as_secs() as i64);

    // A live newer owner; an older standby.
    assert!(pass(&db, NEW, "new-1").await.works);
    assert!(stands_by(&pass(&db, OLD, "old-1").await));
    // A live older owner behind a rollback; a newer standby.
    migrate_as(&db, OLD).await;
    assert!(pass(&db, OLD, "old-1").await.works);
    assert!(stands_by(&pass(&db, NEW, "new-1").await));
}

/// Rule 6 applies only at or above the catalog floor: below it a process
/// stands by however long the owner has been silent.
#[tokio::test]
async fn the_grace_period_never_claims_below_the_catalog_floor() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let raw = raw(&db).await;
    migrate_as(&db, NEW).await;
    raw.execute("update catalog_floor set version = '9.9.9'", &[])
        .await
        .expect("the owner raised the floor");
    let clock = EngineClock::new();
    let _entered = clock.enter();
    clock.step(10 * GRACE.as_secs() as i64);
    let below = pass(&db, OLD, "old-1").await;
    assert!(!below.works && below.claimed.is_none(), "{below:?}");
    assert!(
        below
            .standing_by
            .as_deref()
            .is_some_and(|why| why.starts_with("BelowCatalogFloor")),
        "{below:?}"
    );
    assert_eq!(owner(&raw).await.0.as_deref(), Some(NEW));
}

/// The timer restarts only when the owner changes: the owner's repeated
/// `migrate` keeps the claim time, so a standby claims as soon as the grace
/// period from the first claim runs out.
#[tokio::test]
async fn the_owners_repeated_migrate_does_not_restart_the_timer() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let raw = raw(&db).await;
    migrate_as(&db, NEW).await;
    let first = owner(&raw).await;
    // A minute on by the database's clock, the owner migrates again.
    raw.execute(
        "update trellis_instance set claimed_at = claimed_at - interval '1 minute'",
        &[],
    )
    .await
    .expect("the claim was a minute ago");
    let backdated = owner(&raw).await;
    migrate_as(&db, NEW).await;
    assert_eq!(owner(&raw).await, backdated, "the claim time stands");
    assert_ne!(backdated, first);

    let clock = EngineClock::new();
    let _entered = clock.enter();
    clock.step(GRACE.as_secs() as i64 - 30);
    assert_eq!(
        pass(&db, OLD, "old-1").await.claimed.as_deref(),
        Some("Silent"),
        "the grace period runs from the first claim"
    );
}

/// A clean shutdown of the owner's last process deletes its registry row
/// but keeps its heartbeat on the marker, so the owner's silence runs from
/// the shutdown, not from the claim long before it.
#[tokio::test]
async fn the_owners_clean_shutdown_restarts_its_silence() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let raw = raw(&db).await;
    migrate_as(&db, NEW).await;
    raw.execute(
        "update trellis_instance set claimed_at = claimed_at - interval '1 day'",
        &[],
    )
    .await
    .expect("the claim was a day ago");
    let worker = Trellis::connect(
        at(&db, NEW),
        TrellisOptions {
            drain_threads: 1,
            ..Default::default()
        },
    )
    .await
    .expect("the owner's worker");
    worker.shutdown().await.expect("a clean shutdown");
    assert_eq!(registry(&raw).await, [], "its row went");

    let clock = EngineClock::new();
    let _entered = clock.enter();
    assert!(
        stands_by(&pass(&db, OLD, "old-1").await),
        "silent only since the shutdown"
    );
    clock.step(GRACE.as_secs() as i64 + 1);
    assert_eq!(
        pass(&db, OLD, "old-1").await.claimed.as_deref(),
        Some("Silent")
    );
}

/// An owner whose last process was killed (no clean shutdown) leaves its
/// registry row behind: once the row is past the TTL it is no longer live,
/// but its last heartbeat still counts, so the owner's silence runs from it,
/// not from the claim long before.
#[tokio::test]
async fn a_killed_owners_last_heartbeat_starts_its_silence() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let raw = raw(&db).await;
    migrate_as(&db, NEW).await;
    raw.execute(
        "update trellis_instance set claimed_at = claimed_at - interval '1 day'",
        &[],
    )
    .await
    .expect("the claim was a day ago");
    raw.execute(
        "insert into worker_registry (worker_id, version, drain, last_seen) \
         values ('killed', $1, true, now() - interval '2 minutes')",
        &[&NEW],
    )
    .await
    .expect("a killed owner's row, past the TTL");

    let clock = EngineClock::new();
    let _entered = clock.enter();
    assert!(
        stands_by(&pass(&db, OLD, "old-1").await),
        "silent only since the last heartbeat"
    );
    clock.step(GRACE.as_secs() as i64);
    assert_eq!(
        pass(&db, OLD, "old-1").await.claimed.as_deref(),
        Some("Silent")
    );
}

/// A worker's claim is decided again under the handover lock taken
/// exclusive, so an explicit `migrate` that overtakes it wins: a newer
/// worker decides to claim from `MID` (rule 5), an explicit rollback to
/// `OLD` commits before its claim runs, and the claim changes nothing: the
/// worker stands by behind the rollback.
#[tokio::test]
async fn a_worker_claim_overtaken_by_an_explicit_migrate_changes_nothing() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let raw = raw(&db).await;
    migrate_as(&db, &MID).await;

    let overtaken = pass_between(&db, NEW, "new-1", async || {
        migrate_as(&db, OLD).await;
    })
    .await;
    assert!(stands_by(&overtaken), "{overtaken:?}");
    let after = owner(&raw).await;
    assert_eq!(after.0.as_deref(), Some(OLD), "the explicit migrate won");
    assert!(after.1, "and its rollback sticks");
    assert!(pass(&db, OLD, "old-1").await.works);
}

/// Puts the database back to before migration V9 (every migration after it
/// undone too): the catalog a release before 0.2.0 left.
async fn rewind_to_v8(raw: &Client) {
    raw.batch_execute(
        "alter table worker_registry drop column version, drop column staging, \
           drop column drain, drop column standby, drop column staging_pid; \
         drop table join1_fan_out; \
         drop table catalog_floor; \
         alter table transform_definitions drop column floor_version; \
         alter table capture_baselines drop column generated_stored, drop column expr_hash; \
         alter table partition_corrections drop constraint partition_corrections_cause_check; \
         drop table definition_keys; \
         update trellis_instance set instance_format_version = 1; \
         delete from refinery_schema_history where version > 8",
    )
    .await
    .expect("a database at V8");
}

/// Whether migration V9 has run.
async fn v9_ran(raw: &Client) -> bool {
    raw.query_one(
        "select exists (select 1 from refinery_schema_history where version = 9)",
        &[],
    )
    .await
    .expect("history")
    .get(0)
}

/// Two background processes of the owner's version that find its
/// migrations pending at once claim one after the other under the locks:
/// one runs them, the other decides again under the lock, finds nothing
/// left, and both work.
#[tokio::test]
async fn two_processes_racing_to_migrate_run_the_migrations_once() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let raw = raw(&db).await;
    rewind_to_v8(&raw).await;

    let pool = Pool::new(&config(&db)).expect("pool");
    let cfg = config(&db);
    let (first, second) = tokio::join!(
        handover_pass_as(&pool, &cfg, "first", GRACE, async || {}),
        handover_pass_as(&pool, &cfg, "second", GRACE, async || {}),
    );
    let (first, second) = (first.expect("pass"), second.expect("pass"));
    assert!(first.works && second.works, "{first:?} {second:?}");
    assert_eq!(
        [&first, &second]
            .iter()
            .filter(|pass| !pass.migrated.is_empty())
            .count(),
        1,
        "exactly one ran the migrations: {first:?} {second:?}"
    );
    let ran: i64 = raw
        .query_one(
            "select count(*) from refinery_schema_history where version = 9",
            &[],
        )
        .await
        .expect("history")
        .get(0);
    assert_eq!(ran, 1);
    assert_eq!(registry(&raw).await.len(), 2, "both registered");
}

/// A worker's claim is the ordinary `migrate`, so it refuses a history that
/// doesn't fit this binary's migrations (a changed migration), and the
/// process stands by and says why, trying again every pass, until it fits.
#[tokio::test]
async fn a_changed_migration_stands_the_process_by() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let raw = raw(&db).await;
    rewind_to_v8(&raw).await;
    let checksum: String = raw
        .query_one(
            "select checksum from refinery_schema_history where version = 1",
            &[],
        )
        .await
        .expect("history")
        .get(0);
    raw.execute(
        "update refinery_schema_history set checksum = '1' where version = 1",
        &[],
    )
    .await
    .expect("a changed migration");

    let refused = pass(&db, env!("CARGO_PKG_VERSION"), "probe").await;
    assert!(!refused.works && refused.migrated.is_empty(), "{refused:?}");
    let log = refused.log.expect("the standby is logged");
    assert!(log.contains("migrate refused"), "{log}");
    assert!(!v9_ran(&raw).await);

    raw.execute(
        "update refinery_schema_history set checksum = $1 where version = 1",
        &[&checksum],
    )
    .await
    .expect("the history fits again");
    let fits = pass(&db, env!("CARGO_PKG_VERSION"), "probe").await;
    assert!(fits.works && !fits.migrated.is_empty(), "{fits:?}");
}

/// Rule 5: a define-only handle runs no background work, so nothing
/// migrates on its behalf: connecting leaves the migrations pending.
#[tokio::test]
async fn a_define_only_handle_never_migrates() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let raw = raw(&db).await;
    rewind_to_v8(&raw).await;
    let definer = Trellis::connect(config(&db), TrellisOptions::default())
        .await
        .expect("connect");
    refused(definer.status("anything").await);
    assert!(!v9_ran(&raw).await);
    definer.migrate().await.expect("an explicit migrate");
    assert!(v9_ran(&raw).await);
    definer.shutdown().await.expect("shutdown");
}

/// Rule 3 with ADR-0024: an explicit `migrate` meets the catalog floor
/// first, so it never claims a database a newer binary migrated past what it
/// can read. Below the floor it refuses and changes nothing, alone and beside
/// a live process of the newer version alike. At or above the floor, it
/// tolerates the newer migration.
#[tokio::test]
async fn migrate_beside_a_newer_version_still_refuses_below_the_catalog_floor() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let raw = raw(&db).await;
    raw.execute(
        "insert into refinery_schema_history (version, name, applied_on, checksum) \
         values (9999, 'from_a_newer_binary', '2026-11-02T00:00:00Z', '1')",
        &[],
    )
    .await
    .expect("a migration this binary lacks");
    // A release at the floor: a development build's own version can be below
    // it, and its own migrations' floor doesn't cover one it lacks.
    let floor: String = raw
        .query_one("select version from catalog_floor", &[])
        .await
        .expect("the floor")
        .get(0);
    let trellis = Trellis::connect(
        config(&db).with_binary_version(&floor),
        TrellisOptions::default(),
    )
    .await
    .expect("connect");
    trellis
        .migrate()
        .await
        .expect("at the floor, a newer binary's migration is tolerated");

    raw.execute("update catalog_floor set version = '9.9.9'", &[])
        .await
        .expect("the newer binary raised the floor");
    let alone = trellis.migrate().await.expect_err("below the floor");
    assert_eq!(alone.code(), ErrorCode::VersionFloor, "{alone}");
    assert!(alone.to_string().contains("9.9.9"), "{alone}");

    raw.execute(
        "insert into worker_registry (worker_id, version) values ('trellis-new-1-00', $1)",
        &[&OTHER],
    )
    .await
    .expect("a live process of the newer version");
    let before = owner(&raw).await;
    let beside = trellis
        .migrate()
        .await
        .expect_err("refused beside the newer version too");
    assert_eq!(beside.code(), ErrorCode::VersionFloor, "{beside}");
    assert_eq!(owner(&raw).await, before, "nothing changed");
    trellis.shutdown().await.expect("shutdown");
}

/// Two processes of one version never hold each other back, whatever their
/// roles: a second worker beside a leading one (a rolling deploy of the same
/// release, or a restart beside the old process's row) works, and a call
/// goes through.
#[tokio::test]
async fn processes_of_one_version_never_stand_by() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let raw = raw(&db).await;
    let worker = TrellisOptions {
        staging: true,
        drain_threads: 1,
        ..Default::default()
    };
    let leader = Trellis::connect(config(&db), worker.clone())
        .await
        .expect("connect the leader");
    assert!(leader.has_live_staging_worker().await.expect("read"));
    let second = Trellis::connect(config(&db), worker)
        .await
        .expect("connect a second worker");
    let rows = registry(&raw).await;
    assert_eq!(rows.len(), 2, "{rows:?}");
    assert!(rows.iter().all(|(_, _, standby)| !standby), "{rows:?}");
    assert!(pass(&db, env!("CARGO_PKG_VERSION"), "probe").await.works);
    let err = second
        .apply("TRANSFORM m_copy FROM m SELECT g AS g")
        .await
        .expect_err("there is no source table");
    assert_ne!(err.code(), ErrorCode::VersionHandover, "{err}");
    second.shutdown().await.expect("shutdown");
    leader.shutdown().await.expect("shutdown");
}

/// #2155: an outage longer than the registry TTL leaves every row stale, and
/// the first maintenance pass of the process that retakes the staging lock
/// sweeps stale rows before its next heartbeat. The sweep keeps the lock
/// holder's row, and the next pass works.
#[tokio::test]
async fn the_staging_lock_holder_keeps_its_row_through_a_sweep_after_an_outage() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let raw = raw(&db).await;
    let schema = trellis::config::DEFAULT_SCHEMA;
    let trellis = Trellis::connect(config(&db), TrellisOptions::default())
        .await
        .expect("connect");
    trellis::staging::register_worker(
        &raw,
        &trellis::staging::Registration::drain_worker("leader"),
    )
    .await
    .expect("register the leader");
    let leader = ProducerSession::connect(db.dsn(), schema)
        .await
        .expect("the leader retakes the staging lock");
    trellis::staging::worker_registry::claim_staging(leader.client(), "leader")
        .await
        .expect("its row names the session");
    raw.execute(
        "update worker_registry set last_seen = now() - interval '1 minute'",
        &[],
    )
    .await
    .expect("no heartbeat during the outage");
    trellis::staging::reclaim_stale_workers(&raw, schema, std::time::Duration::from_secs(30))
        .await
        .expect("the leader's first maintenance pass");

    assert!(pass(&db, env!("CARGO_PKG_VERSION"), "probe").await.works);
    leader.release().await.expect("release");
    trellis.shutdown().await.expect("shutdown");
}

/// `has_live_drain_workers` counts the owner's live rows whose drain
/// threads run and that don't stand by: not a staging-only row, a row that
/// stands by, a row of another version however fresh its heartbeat (one
/// killed just after a claim), or a row with no version.
#[tokio::test]
async fn has_live_drain_workers_counts_only_the_owners_running_drain_threads() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let raw = raw(&db).await;
    let trellis = Trellis::connect(config(&db), TrellisOptions::default())
        .await
        .expect("connect");
    let own = owner(&raw)
        .await
        .0
        .expect("the build that migrated owns it");
    raw.batch_execute(&format!(
        "insert into worker_registry (worker_id, version, staging, drain, standby) values \
           ('staging-only', '{own}', true, false, false), \
           ('standing-by', '{own}', false, true, true), \
           ('other-version', '{OTHER}', false, true, false); \
         insert into worker_registry (worker_id) values ('trellis-old-1-00')"
    ))
    .await
    .expect("rows that drain nothing for the owner");
    assert!(!trellis.has_live_drain_workers().await.expect("read"));
    raw.execute(
        "update trellis_instance set attached_version = $1",
        &[&OTHER],
    )
    .await
    .expect("the other version owns the instance");
    assert!(
        trellis.has_live_drain_workers().await.expect("read"),
        "the owner's drain worker counts"
    );
    raw.batch_execute(&format!(
        "update trellis_instance set attached_version = '{own}'; \
         update worker_registry set standby = false where worker_id = 'standing-by'"
    ))
    .await
    .expect("the owner's drain worker takes over");
    assert!(trellis.has_live_drain_workers().await.expect("read"));
    trellis.shutdown().await.expect("shutdown");
}

/// On a catalog a release before 0.2.0 left (no registry versions, so no
/// version owns it), both health checks read nothing live instead of
/// failing: its drain worker's row is not the owner's.
#[tokio::test]
async fn the_health_checks_read_an_older_releases_catalog_as_nothing_live() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let raw = raw(&db).await;
    let trellis = Trellis::connect(config(&db), TrellisOptions::default())
        .await
        .expect("connect");
    rewind_to_v8(&raw).await;
    raw.execute(
        "insert into worker_registry (worker_id) values ('trellis-old-1-00')",
        &[],
    )
    .await
    .expect("a pre-0.2.0 drain worker's row");
    assert!(!trellis.has_live_drain_workers().await.expect("read"));
    assert!(!trellis.has_live_staging_worker().await.expect("read"));
    trellis.shutdown().await.expect("shutdown");
}

/// `has_live_staging_worker` counts a lock holder of the owner's version
/// only: a leader whose version lost the instance holds the lock until its
/// next pass, and stages nothing meanwhile.
#[tokio::test]
async fn has_live_staging_worker_counts_only_a_leader_of_the_owners_version() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let raw = raw(&db).await;
    let leader = Trellis::connect(
        config(&db),
        TrellisOptions {
            staging: true,
            ..Default::default()
        },
    )
    .await
    .expect("connect a staging worker");
    assert!(leader.has_live_staging_worker().await.expect("read"));
    raw.execute(
        "update trellis_instance set attached_version = $1",
        &[&OTHER],
    )
    .await
    .expect("another version claims the instance");
    assert!(
        !leader.has_live_staging_worker().await.expect("read"),
        "a leader of a version that doesn't own the instance doesn't count"
    );
    leader.shutdown().await.expect("shutdown");
}

/// The ring gauges keep reporting from a process that stands by: with the
/// owner's version not running, no staging leader sets them, and a process
/// of another version reads them at its passes, the first in `connect`.
#[tokio::test]
async fn a_process_standing_by_reports_the_ring_gauges() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let raw = raw(&db).await;
    let database: String = raw
        .query_one("select current_database()::text", &[])
        .await
        .expect("database name")
        .get(0);
    let label = format!(
        "trellis_instance=\"{database}/{}\"",
        trellis::config::DEFAULT_SCHEMA
    );
    let age = || {
        trellis::Metrics::new()
            .render_prometheus()
            .lines()
            .any(|line| {
                line.starts_with("trellis_ring_oldest_undrained_age_seconds{")
                    && line.contains(&label)
            })
    };
    migrate_as(&db, NEW).await;
    assert!(!age(), "no process has read the ring yet");
    let worker = Trellis::connect(
        at(&db, OLD),
        TrellisOptions {
            drain_threads: 1,
            ..Default::default()
        },
    )
    .await
    .expect("a standby connects");
    let rows = registry(&raw).await;
    assert!(
        rows.iter()
            .any(|(_, version, standby)| version.as_deref() == Some(OLD) && *standby),
        "{rows:?}"
    );
    assert!(age(), "the standing-by process set the ring's age");
    worker.shutdown().await.expect("shutdown");
}

/// A background process's pass decides under the instance's handover lock
/// (shared) and `migrate` claims under it (exclusive): while another session
/// holds it exclusive, neither finishes, and both do once it is released. (A pass that
/// didn't take the lock would finish at once; one that does can't finish
/// while it is held, so the timeout only bounds the wait, never the result.)
#[tokio::test]
async fn the_pass_and_migrate_wait_for_the_handover_lock() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let raw = raw(&db).await;
    let trellis = Trellis::connect(config(&db), TrellisOptions::default())
        .await
        .expect("connect");
    let pool = Pool::new(&config(&db)).expect("pool");
    let key = trellis::handover::handover_lock_key(trellis::config::DEFAULT_SCHEMA);
    raw.execute("select pg_advisory_lock($1)", &[&key])
        .await
        .expect("hold the handover lock");
    let wait = std::time::Duration::from_secs(2);
    assert!(
        tokio::time::timeout(
            wait,
            handover_pass_as(&pool, &config(&db), "probe", GRACE, async || {})
        )
        .await
        .is_err(),
        "the pass waits for the lock"
    );
    assert!(
        tokio::time::timeout(wait, trellis.migrate()).await.is_err(),
        "migrate waits for the lock"
    );
    raw.execute("select pg_advisory_unlock($1)", &[&key])
        .await
        .expect("release it");
    assert!(pass(&db, env!("CARGO_PKG_VERSION"), "probe").await.works);
    trellis.migrate().await.expect("migrate");
    trellis.shutdown().await.expect("shutdown");
}

/// Rule 7 at start: a worker that stands by from its first pass never takes
/// the staging-worker lock, so it installs and seals nothing. The staging
/// setup, which runs before `connect` returns, and the maintenance loop both
/// check; were neither to, the lock would be held when it is read here.
#[tokio::test]
async fn a_worker_standing_by_from_the_start_takes_no_staging_lock() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let raw = raw(&db).await;
    migrate_as(&db, NEW).await;
    let worker = Trellis::connect(
        at(&db, OLD),
        TrellisOptions {
            staging: true,
            drain_threads: 1,
            ..Default::default()
        },
    )
    .await
    .expect("a standby connects without error");
    assert!(!worker.has_live_staging_worker().await.expect("read"));
    let rows = registry(&raw).await;
    assert!(
        rows.iter()
            .any(|(_, version, standby)| version.as_deref() == Some(OLD) && *standby),
        "{rows:?}"
    );
    worker.shutdown().await.expect("shutdown");
}

fn below_the_floor(result: Result<impl std::fmt::Debug, TrellisError>) -> TrellisError {
    let err = result.expect_err("refused below the catalog floor");
    assert_eq!(err.code(), ErrorCode::VersionFloor, "{err}");
    err
}

/// ADR-0024 rule 2 for a handle that only connects: below the catalog floor,
/// a worker connects and stands by without writing anything (no registry
/// row, no staging lock, no capture), every state-changing call of any of
/// this version's handles refuses with `version_floor`, read-only calls and
/// `status` keep working and name the floor, and a version that meets the
/// floor claims and goes on. Once the floor comes down, this version's
/// `migrate` claims back and its calls go through.
#[tokio::test]
async fn a_handle_below_the_catalog_floor_stands_by_and_refuses_until_it_meets_it() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let raw = raw(&db).await;
    raw.batch_execute(
        "create table public.m (id bigint primary key, g bigint not null); \
         create index on public.m (g)",
    )
    .await
    .expect("source");
    let definer = Trellis::connect(config(&db), TrellisOptions::default())
        .await
        .expect("connect a define-only handle");
    definer
        .apply("TRANSFORM m_agg FROM m GROUP BY g SELECT g AS g, COUNT(*) AS n")
        .await
        .expect("define at the floor");
    let floor: String = raw
        .query_one("select version from catalog_floor", &[])
        .await
        .expect("the floor")
        .get(0);
    raw.execute("update catalog_floor set version = '9.9.9'", &[])
        .await
        .expect("a newer release raised the floor");

    let worker = Trellis::connect(
        config(&db),
        TrellisOptions {
            staging: true,
            drain_threads: 1,
            ..Default::default()
        },
    )
    .await
    .expect("a worker below the floor connects without error");
    assert!(
        !worker.has_live_staging_worker().await.expect("read"),
        "it takes no staging lock"
    );
    assert_eq!(registry(&raw).await, [], "it registers nothing");
    let triggers: i64 = raw
        .query_one(
            "select count(*) from pg_trigger where tgrelid = 'public.m'::regclass \
             and not tgisinternal",
            &[],
        )
        .await
        .expect("count triggers")
        .get(0);
    assert_eq!(triggers, 0, "it installs no capture");
    assert!(
        !pass(&db, env!("CARGO_PKG_VERSION"), "probe").await.works,
        "every standby poll checks the floor again"
    );

    for handle in [&definer, &worker] {
        let err = below_the_floor(handle.apply("PAUSE TRANSFORM m_agg").await);
        let text = err.to_string();
        assert!(text.contains("9.9.9"), "{text}");
        assert!(text.contains(env!("CARGO_PKG_VERSION")), "{text}");
        below_the_floor(handle.apply("TRANSFORM m_copy FROM m SELECT g AS g").await);
        below_the_floor(handle.request_backfill("public.m").await);
        below_the_floor(handle.release_key("m_agg", "public.m", "1").await);
        below_the_floor(handle.detect_capture_disruptions().await);
        below_the_floor(
            handle
                .self_check(
                    "m_agg",
                    trellis::SelfCheckMode::Standard,
                    std::time::Duration::from_secs(1),
                )
                .await,
        );
        assert_eq!(handle.definitions().await.expect("listing").len(), 1);
        let status = handle
            .status("m_agg")
            .await
            .expect("status")
            .expect("defined");
        let seen = status.below_catalog_floor.expect("status says why");
        assert_eq!(seen.floor, "9.9.9");
        assert_eq!(seen.this_version, env!("CARGO_PKG_VERSION"));
        assert_eq!(
            status.version_handover, None,
            "{:?}",
            status.version_handover
        );
    }

    // A version at the floor claims and goes on: a process standing by below
    // it holds nothing back.
    let newer = Trellis::connect(
        config(&db).with_binary_version("9.9.9"),
        TrellisOptions::default(),
    )
    .await
    .expect("connect a version at the floor");
    newer
        .migrate()
        .await
        .expect("a version at the floor claims");
    newer
        .apply("PAUSE TRANSFORM m_agg")
        .await
        .expect("a version at the floor changes state");
    assert_eq!(
        newer
            .status("m_agg")
            .await
            .expect("status")
            .expect("defined")
            .below_catalog_floor,
        None
    );
    newer.shutdown().await.expect("shutdown");

    raw.execute("update catalog_floor set version = $1", &[&floor])
        .await
        .expect("the floor comes down");
    let standby = pass(&db, env!("CARGO_PKG_VERSION"), "next-pass").await;
    assert!(
        stands_by(&standby),
        "at the floor again, it stands by for the owner: {standby:?}"
    );
    definer.migrate().await.expect("this version claims back");
    assert!(
        pass(&db, env!("CARGO_PKG_VERSION"), "next-pass")
            .await
            .works,
        "this version's next pass works"
    );
    worker
        .apply("RESUME TRANSFORM m_agg")
        .await
        .expect("calls go through once it meets the floor");
    assert_eq!(
        worker
            .status("m_agg")
            .await
            .expect("status")
            .expect("defined")
            .below_catalog_floor,
        None
    );

    worker.shutdown().await.expect("shutdown");
    definer.shutdown().await.expect("shutdown");
}

/// The version the marker records as the last to run the takeover work.
async fn attached(raw: &Client) -> Option<String> {
    raw.query_one("select attached_version from trellis_instance", &[])
        .await
        .expect("the marker")
        .get(0)
}

/// Defines `t` over `public.s`, then stores text for it that an earlier
/// release accepted and this one refuses, which the takeover work pauses.
async fn define_refused_text(db: &testkit::TestDatabase, raw: &Client) {
    raw.batch_execute("create table public.s (id bigint primary key, a numeric)")
        .await
        .expect("source");
    let definer = Trellis::connect(config(db), TrellisOptions::default())
        .await
        .expect("connect");
    definer
        .apply("TRANSFORM t FROM s SELECT a + 1 AS x")
        .await
        .expect("define");
    definer.shutdown().await.expect("shutdown");
    raw.execute(
        "update transform_definitions set definition_text = 'TRANSFORM t FROM s SELECT a+1AS x'",
        &[],
    )
    .await
    .expect("text this release refuses");
}

/// Whether `t` is paused.
async fn t_paused(raw: &Client) -> bool {
    raw.query_one(
        "select status = 'paused' from transform_definitions where target_table = 'public.t'",
        &[],
    )
    .await
    .expect("t")
    .get(0)
}

/// A schema dump's restore queue with nothing in it; restoring it drops it.
async fn queue_restore(raw: &Client) {
    raw.batch_execute(
        "create table restore_queue (ordinal integer primary key, source_table text not null, \
         target_table text not null, join_table text, definition_text text not null, \
         grammar_version integer not null, floor_version text not null)",
    )
    .await
    .expect("a restore queue");
}

async fn restore_queued(raw: &Client) -> bool {
    raw.query_one("select to_regclass('restore_queue') is not null", &[])
        .await
        .expect("to_regclass")
        .get(0)
}

const WORKS: &str = "this version owns the instance; working";

/// Rule 1: a claim runs the takeover work, and the marker records the owner
/// in the work's own transaction. A kill after the migrations and before the
/// work leaves no owner, so the next pass claims, runs the work (pausing text
/// this release refuses) and works; a restart of the same version claims
/// nothing; a queued restore is claimed for whatever the marker says.
#[tokio::test]
async fn a_pass_runs_the_takeover_work_this_version_has_not_then_takes_over() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let raw = raw(&db).await;
    define_refused_text(&db, &raw).await;
    raw.execute("update trellis_instance set attached_version = null", &[])
        .await
        .expect("killed before the takeover work committed");
    assert!(!t_paused(&raw).await);

    let own = env!("CARGO_PKG_VERSION");
    let claim = pass(&db, own, "probe").await;
    assert!(claim.works && claim.migrated.is_empty(), "{claim:?}");
    assert_eq!(claim.claimed.as_deref(), Some("Unclaimed"));
    let log = claim.log.expect("the claim is logged");
    assert!(log.contains("ran its takeover work"), "{log}");
    assert!(t_paused(&raw).await, "the work paused the refused text");
    assert_eq!(
        attached(&raw).await.as_deref(),
        Some(env!("CARGO_PKG_VERSION"))
    );

    let restart = pass(&db, own, "probe").await;
    assert!(restart.works && restart.claimed.is_none(), "{restart:?}");
    assert_eq!(
        restart.log.as_deref(),
        Some(WORKS),
        "a restart runs no work"
    );

    queue_restore(&raw).await;
    let restore = pass(&db, own, "probe").await;
    assert!(restore.works, "{restore:?}");
    assert_eq!(restore.claimed.as_deref(), Some("Pending"));
    assert!(!restore_queued(&raw).await, "the queue was restored");
}

/// Rule 5 for a release with no new migration: a newer process with nothing
/// pending claims, runs the takeover work and records its version before it
/// works.
#[tokio::test]
async fn a_version_with_no_new_migration_runs_the_takeover_work() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let raw = raw(&db).await;
    define_refused_text(&db, &raw).await;
    let claim = pass(&db, OTHER, "probe").await;
    assert!(claim.works && claim.migrated.is_empty(), "{claim:?}");
    assert_eq!(claim.claimed.as_deref(), Some("Newer"));
    assert!(t_paused(&raw).await);
    assert_eq!(attached(&raw).await.as_deref(), Some(OTHER));
}

/// Rule 8 at the claim (#2324): the claim frees every lease a process of
/// another version holds, a killed one's (no registry row) included, so the
/// owner's processes take the work at once rather than after the reclaim
/// TTL. A lease of a registered process of the claiming version stays.
#[tokio::test]
async fn a_claim_frees_what_other_versions_hold() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let raw = raw(&db).await;
    raw.batch_execute(
        "create table public.m (id bigint primary key, g bigint not null); \
         create index on public.m (g)",
    )
    .await
    .expect("source");
    migrate_as(&db, OLD).await;
    let old = definer(&db, OLD).await;
    old.apply("TRANSFORM m_agg FROM m GROUP BY g SELECT g AS g, COUNT(*) AS n")
        .await
        .expect("define");
    old.shutdown().await.expect("shutdown");

    raw.batch_execute(&format!(
        "insert into worker_registry (worker_id, version, standby) \
           values ('old-1', '{OLD}', false), ('new-1', '{NEW}', false), \
                  ('new-2', '{NEW}', true); \
         insert into segments (seg_seq, ring_slot, state, bucket_count) \
           values (9001, 0, 'draining', 8); \
         insert into seg_claims (seg_seq, bucket, claimed_by) values \
           (9001, 0, 'old-1-app-0'), (9001, 1, 'new-1-app-0'), (9001, 2, 'killed-1-app-0'), \
           (9001, 3, 'new-10-app-0'), (9001, 4, 'new-2-app-0'); \
         insert into drainers (drainer_id) \
           values ('old-1-app-0'), ('new-1-app-0'), ('killed-1-app-0'); \
         insert into self_check_jobs \
           (definition_id, mode, await_timeout_ms, state, claimed_by, claimed_at, \
            after_key, rows_compared) \
           select id, 'standard', 0, 'running', 'old-1-self-check', now(), 'k', 5 \
           from transform_definitions"
    ))
    .await
    .expect("leases of both versions and of a killed process");
    // Build chunks: one an old process holds, one a killed process held
    // across its definition's resume, one the new version's process holds.
    raw.batch_execute(
        "insert into backfill_chunks (definition_id, kind, claimed_by, claimed_at, fuse_rearmed_at) \
         select id, 'plan', h, now(), case when h like 'killed%' then timestamptz '2000-01-01' \
                                           else fuse_rearmed_at end \
         from transform_definitions, \
              unnest(array['old-1-app-1', 'killed-1-app-1', 'new-1-app-1']) h",
    )
    .await
    .expect("chunk claims");

    migrate_as(&db, NEW).await;

    let claims: Vec<(i16, String)> = raw
        .query(
            "select bucket, claimed_by from seg_claims order by bucket",
            &[],
        )
        .await
        .expect("claims")
        .iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect();
    // `new-10` is no registered process, though `new-1` is a prefix of it;
    // a process of the claiming version standing by keeps its lease.
    assert_eq!(
        claims,
        [
            (1, "new-1-app-0".to_string()),
            (4, "new-2-app-0".to_string())
        ]
    );
    let drainers: Vec<String> = raw
        .query("select drainer_id from drainers order by 1", &[])
        .await
        .expect("drainers")
        .iter()
        .map(|row| row.get(0))
        .collect();
    assert_eq!(drainers, ["new-1-app-0"]);
    let chunks: Vec<Option<String>> = raw
        .query(
            "select claimed_by from backfill_chunks order by claimed_by nulls first",
            &[],
        )
        .await
        .expect("chunks")
        .iter()
        .map(|row| row.get(0))
        .collect();
    assert_eq!(
        chunks,
        [None, Some("new-1-app-1".to_string())],
        "the old process's chunk is free and the resumed one's is gone"
    );
    let job = raw
        .query_one(
            "select state, claimed_by, after_key, rows_compared from self_check_jobs",
            &[],
        )
        .await
        .expect("the job");
    assert_eq!(job.get::<_, &str>(0), "queued");
    assert_eq!(job.get::<_, Option<&str>>(1), None);
    assert_eq!(
        job.get::<_, Option<&str>>(2),
        Some("k"),
        "its progress stays"
    );
    assert_eq!(job.get::<_, i64>(3), 5);
}
