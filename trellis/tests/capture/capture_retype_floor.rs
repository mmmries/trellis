//! A retype of a column a definition reads re-validates it over the new
//! types (ADR-0024, "A retype re-stamps or pauses"): a definition the
//! validator still admits stays live with its floor stamped again, up or
//! down; one it refuses pauses, naming the refusal and the remedies, and
//! `RESUME` refuses until one of them holds.
//!
//! The cases are rows of #1640's false-positive study. A test stands in for
//! a later release by injecting the binary version and the release of the
//! identity integer cast (`Config::with_binary_version`,
//! `Config::with_feature_since`), so a re-stamp shows. Every pass is a call;
//! nothing waits for convergence.

use testkit::TestCluster;
use tokio_postgres::Client;
use trellis::defs::TransformStatus;
use trellis::staging::self_check::{CheckPageExt, SelfCheckScope};
use trellis::{Config, SelfCheckMode, SelfCheckOutcome, Trellis, TrellisOptions};

use crate::support::attver;
use crate::support::pipeline;

use pipeline::connect;

/// The remedy a retype pause names: never `ALTER TRANSFORM`, which refuses a
/// paused definition (T0154).
const REMEDY: &str =
    "Change the column back, then RESUME it, or DROP TRANSFORM it and define it again";

/// Records `version` as the instance's owner (ADR-0023). The harness's
/// database is owned by this build's release; a handle pretending to be
/// another release stands by unless it owns the instance.
async fn own(dsn: &str, version: &str) {
    connect(dsn)
        .await
        .execute(
            "update trellis_instance set attached_version = $1",
            &[&version],
        )
        .await
        .expect("record the owner");
}

/// A handle running as 0.3.0, in which the identity integer cast arrived.
async fn later_release(dsn: &str) -> Trellis {
    own(dsn, "0.3.0").await;
    Trellis::connect(
        Config::from_dsn(dsn.to_string())
            .expect("valid dsn")
            .with_binary_version("0.3.0")
            .with_feature_since("TypeRule(Cast(IntegerIdentity))", "0.3.0"),
        TrellisOptions::default(),
    )
    .await
    .expect("connect")
}

/// One staging-worker pass, with the handle's floors.
async fn pass(raw: &mut Client, trellis: &Trellis) {
    pipeline::reconcile_pass(raw, trellis.pool()).await;
}

/// Runs every queued build to completion by hand, so the definitions are
/// live.
async fn build_everything(raw: &mut Client, trellis: &Trellis) {
    pass(raw, trellis).await;
    trellis::intake::harness::start_registered_builds(trellis.pool())
        .await
        .expect("dispatch registered builds");
    trellis::staging::build::settle_builds(trellis.pool()).await;
    pass(raw, trellis).await;
}

/// `target`'s status, stored floor and capture failure, if any.
async fn state(raw: &Client, target: &str) -> (TransformStatus, String, Option<String>) {
    let row = raw
        .query_one(
            "select d.status, d.floor_version, \
                    (select f.error from capture_failures f where f.transform_id = d.id) \
             from transform_definitions d where split_part(d.target_table, '.', 2) = $1",
            &[&target],
        )
        .await
        .expect("read the definition");
    (
        trellis::defs::StoredStatus::from_row(row.get(0))
            .expect("a status this release knows")
            .into(),
        row.get(1),
        row.get(2),
    )
}

/// i2, i18 and i21: a retype the validator still admits leaves the
/// definition live and stamps its floor again over the new type, which
/// moves it up (`CAST(c AS bigint)` over a `bigint` is the identity cast,
/// 0.3.0 here) or down (back over an `integer`, a widening cast again).
#[tokio::test]
async fn a_valid_retype_stays_live_and_restamps_the_floor() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let mut raw = connect(db.dsn()).await;
    raw.batch_execute(
        "create table public.i2 (id int primary key, c int); \
         insert into public.i2 select i, i from generate_series(1, 10) i; \
         create table public.i18 (id int primary key, g int not null, c int); \
         insert into public.i18 select i, i % 3, i from generate_series(1, 10) i; \
         create table public.i21 (id int primary key, c bigint); \
         insert into public.i21 select i, i from generate_series(1, 10) i;",
    )
    .await
    .expect("sources");
    let trellis = later_release(db.dsn()).await;
    for text in [
        "TRANSFORM r_i2 FROM public.i2 SELECT CAST(c AS bigint) AS x",
        "TRANSFORM r_i18 FROM public.i18 GROUP BY g WITHOUT SOURCE INDEX \
         SELECT g AS g, SUM(CAST(c AS bigint)) AS total",
        "TRANSFORM r_i21 FROM public.i21 SELECT CAST(c AS bigint) AS x",
    ] {
        trellis.apply(text).await.expect(text);
    }
    build_everything(&mut raw, &trellis).await;
    for (target, floor) in [("r_i2", "0.2.0"), ("r_i18", "0.2.0"), ("r_i21", "0.3.0")] {
        assert_eq!(
            state(&raw, target).await,
            (TransformStatus::Live, floor.to_string(), None),
            "{target} before"
        );
    }

    raw.batch_execute(
        "alter table public.i2 alter column c type bigint; \
         alter table public.i18 alter column c type bigint; \
         alter table public.i21 alter column c type integer;",
    )
    .await
    .expect("retype");
    pass(&mut raw, &trellis).await;
    pass(&mut raw, &trellis).await;

    for (target, floor) in [("r_i2", "0.3.0"), ("r_i18", "0.3.0")] {
        assert_eq!(
            state(&raw, target).await,
            (TransformStatus::Live, floor.to_string(), None),
            "{target} after the pure widening"
        );
    }
    // `bigint` to `integer` is no pure widening: the reader rebuilds, and
    // its floor comes down.
    let (status, floor, failure) = state(&raw, "r_i21").await;
    assert_eq!((floor.as_str(), failure), ("0.2.0", None));
    assert_ne!(status, TransformStatus::Paused);
}

/// i4 and i7: a pure widening the validator no longer admits (a narrowing
/// `CAST` now, `date + bigint`) pauses the definition, naming the column,
/// both types, the refusal and the remedies; `RESUME` refuses until the
/// column is changed back.
#[tokio::test]
async fn an_invalid_retype_pauses_with_the_refusal_until_fixed() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let mut raw = connect(db.dsn()).await;
    raw.batch_execute(
        "create table public.i4 (id int primary key, c smallint); \
         insert into public.i4 select i, i from generate_series(1, 10) i; \
         create table public.i7 (id int primary key, c int, d date); \
         insert into public.i7 select i, i, date '2024-01-01' from generate_series(1, 10) i;",
    )
    .await
    .expect("sources");
    let trellis = later_release(db.dsn()).await;
    for text in [
        "TRANSFORM r_i4 FROM public.i4 SELECT CAST(c AS integer) AS x",
        "TRANSFORM r_i7 FROM public.i7 SELECT d + c AS x",
    ] {
        trellis.apply(text).await.expect(text);
    }
    build_everything(&mut raw, &trellis).await;

    raw.batch_execute(
        "alter table public.i4 alter column c type bigint; \
         alter table public.i7 alter column c type bigint;",
    )
    .await
    .expect("retype");
    pass(&mut raw, &trellis).await;
    pass(&mut raw, &trellis).await;

    for (target, refusal, from) in [
        ("r_i4", "casts a bigint value to integer", "smallint"),
        (
            "r_i7",
            "date arithmetic takes a smallint or integer",
            "integer",
        ),
    ] {
        let (status, floor, failure) = state(&raw, target).await;
        assert_eq!((status, floor.as_str()), (TransformStatus::Paused, "0.2.0"));
        let failure = failure.expect("a capture failure");
        for part in [
            &format!("column \"c\" of public.{}", &target[2..]),
            &format!("changed type from {from} to bigint"),
            refusal,
            REMEDY,
        ] {
            assert!(failure.contains(part), "{target}: {part:?} in {failure}");
        }
        assert!(!failure.contains("ALTER TRANSFORM"), "{target}: {failure}");
        let resumed = trellis.apply(&format!("RESUME TRANSFORM {target}")).await;
        assert!(resumed.is_err(), "{target}: resume refused while invalid");
    }

    // Changed back, the resume re-validates and rebuilds.
    raw.batch_execute("alter table public.i7 alter column c type integer")
        .await
        .expect("change it back");
    trellis
        .apply("RESUME TRANSFORM r_i7")
        .await
        .expect("resume once valid");
    assert_ne!(state(&raw, "r_i7").await.0, TransformStatus::Paused);
}

/// p5: a 1-1 key widened past what an expression reading it admits pauses
/// with the validator's refusal, not the copy check's promise that a resume
/// rebuilds it (a resume would refuse it).
#[tokio::test]
async fn a_key_retype_the_validator_refuses_names_the_refusal() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let mut raw = connect(db.dsn()).await;
    raw.batch_execute(
        "create table public.p5 (id smallint primary key, d date); \
         insert into public.p5 select i, date '2024-01-01' from generate_series(1, 10) i;",
    )
    .await
    .expect("source");
    let trellis = later_release(db.dsn()).await;
    trellis
        .apply("TRANSFORM r_p5 FROM public.p5 SELECT d + id AS x")
        .await
        .expect("define");
    build_everything(&mut raw, &trellis).await;

    raw.batch_execute("alter table public.p5 alter column id type bigint")
        .await
        .expect("retype the key");
    pass(&mut raw, &trellis).await;
    pass(&mut raw, &trellis).await;

    let (status, _, failure) = state(&raw, "r_p5").await;
    assert_eq!(status, TransformStatus::Paused);
    let failure = failure.expect("a capture failure");
    for part in [
        "column \"id\" of public.p5 changed type from smallint to bigint",
        "date arithmetic takes a smallint or integer",
        REMEDY,
        "refuses until that is fixed",
    ] {
        assert!(failure.contains(part), "{part:?} in {failure}");
    }
    assert!(!failure.contains("ALTER TRANSFORM"), "{failure}");
    assert!(
        !failure.contains("the resume brings Trellis's copies to the new types"),
        "{failure}"
    );
    assert!(trellis.apply("RESUME TRANSFORM r_p5").await.is_err());
}

/// A handle running as 0.3.0 in which `bigint` arrived as a key type (the
/// join-key allowlist's entry, which also admits a primary key).
async fn bigint_key_release(dsn: &str) -> Trellis {
    own(dsn, "0.3.0").await;
    Trellis::connect(
        Config::from_dsn(dsn.to_string())
            .expect("valid dsn")
            .with_binary_version("0.3.0")
            .with_feature_since(r#"JoinKey(Listed("bigint"))"#, "0.3.0"),
        TrellisOptions::default(),
    )
    .await
    .expect("connect")
}

/// A retype of a source's primary-key column re-stamps the floor with the
/// entry that admits the new key type (#1660): an aggregate's source key
/// widened from `integer` to `bigint`, which no copy holds, doesn't pause,
/// and its floor rises to `bigint`'s release. (It rebuilds: the widening
/// rewrites the table, and PostgreSQL's 2026-11 minors re-version `g`, read
/// after `id`; `support/attver.rs`.)
#[tokio::test]
async fn a_primary_key_retype_restamps_the_floor_with_the_new_key_type() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let mut raw = connect(db.dsn()).await;
    raw.batch_execute(
        "create table public.k1 (id int primary key, g int not null, c int); \
         insert into public.k1 select i, i % 3, i from generate_series(1, 10) i;",
    )
    .await
    .expect("source");
    let trellis = bigint_key_release(db.dsn()).await;
    trellis
        .apply(
            "TRANSFORM r_k1 FROM public.k1 GROUP BY g WITHOUT SOURCE INDEX \
             SELECT g AS g, COUNT(*) AS n",
        )
        .await
        .expect("define");
    build_everything(&mut raw, &trellis).await;
    assert_eq!(
        state(&raw, "r_k1").await,
        (TransformStatus::Live, "0.2.0".to_string(), None)
    );

    let retype = "alter table public.k1 alter column id type bigint";
    raw.batch_execute(retype).await.expect("retype the key");
    attver::Attver::probe(&raw).await.after(&raw, retype).await;
    pass(&mut raw, &trellis).await;
    pass(&mut raw, &trellis).await;
    assert_eq!(
        state(&raw, "r_k1").await,
        (TransformStatus::Backfilling, "0.3.0".to_string(), None)
    );
}

/// A retype of a 1-1 source's primary-key column to a type define refuses
/// as a key (`numeric`) pauses the definition through the key check, naming
/// the column and the new type, and leaves its floor as it was: the floor's
/// re-stamp over live key types never runs for it.
#[tokio::test]
async fn a_primary_key_retype_to_a_refused_type_pauses_and_keeps_the_floor() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let mut raw = connect(db.dsn()).await;
    raw.batch_execute(
        "create table public.k2 (id int primary key, v text); \
         insert into public.k2 select i, i::text from generate_series(1, 10) i;",
    )
    .await
    .expect("source");
    let trellis = bigint_key_release(db.dsn()).await;
    trellis
        .apply("TRANSFORM r_k2 FROM public.k2 SELECT v AS v")
        .await
        .expect("define");
    build_everything(&mut raw, &trellis).await;

    raw.batch_execute("alter table public.k2 alter column id type numeric")
        .await
        .expect("retype the key");
    pass(&mut raw, &trellis).await;
    pass(&mut raw, &trellis).await;

    let (status, floor, failure) = state(&raw, "r_k2").await;
    assert_eq!((status, floor.as_str()), (TransformStatus::Paused, "0.2.0"));
    let failure = failure.expect("a capture failure");
    for part in [
        "column \"id\" of public.k2",
        "is now numeric, a type Trellis refuses as such a key at define",
    ] {
        assert!(failure.contains(part), "{part:?} in {failure}");
    }
    assert!(trellis.apply("RESUME TRANSFORM r_k2").await.is_err());
}

/// A retype of a key column to a domain named after a key type Trellis
/// admits (`"integer"` here, over `numeric`) is a retype to a type define
/// refuses as a key, the same as a retype to `numeric` itself: `1.0` and
/// `1.00` are one key to Postgres and two to a match by text. The type is
/// told by its identity, not by its name (ADR-0020), so the pause names the
/// refusal and the domain by its qualified name, for a 1-1 source key and
/// for a `JOIN`'s `ON` key alike, and doesn't offer a resume that refuses.
#[tokio::test]
async fn a_key_retype_to_a_domain_named_like_a_key_type_is_refused() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let mut raw = connect(db.dsn()).await;
    raw.batch_execute(
        "create domain public.\"integer\" as numeric; \
         create table public.d1 (id int primary key, v text); \
         insert into public.d1 select i, i::text from generate_series(1, 3) i; \
         create table public.d2 (id int primary key, d1_id int, w int); \
         insert into public.d2 select i, i, i from generate_series(1, 3) i; \
         create index on public.d2 (d1_id);",
    )
    .await
    .expect("sources");
    let trellis = bigint_key_release(db.dsn()).await;
    for text in [
        "TRANSFORM r_d1 FROM public.d1 SELECT v AS v",
        "TRANSFORM r_d12 FROM public.d1 JOIN public.d2 ON d1.id = d2.d1_id \
         GROUP BY d1.v WITHOUT SOURCE INDEX SELECT d1.v AS v, SUM(d2.w) AS w",
    ] {
        trellis.apply(text).await.expect(text);
    }
    build_everything(&mut raw, &trellis).await;

    raw.batch_execute(
        "alter table public.d1 alter column id type public.\"integer\" using id::numeric",
    )
    .await
    .expect("retype the key to the domain");
    pass(&mut raw, &trellis).await;
    pass(&mut raw, &trellis).await;

    for target in ["r_d1", "r_d12"] {
        let (status, _, failure) = state(&raw, target).await;
        assert_eq!(status, TransformStatus::Paused, "{target}");
        let failure = failure.expect("a capture failure");
        for part in [
            "column \"id\" of public.d1",
            "is now public.\"integer\", a type Trellis refuses as such a key at define",
            "RESUME would refuse",
        ] {
            assert!(failure.contains(part), "{target}: {part:?} in {failure}");
        }
        // Not the reason of a retype a resume repairs, which this isn't, and
        // the domain is never named as the listed type it is named like.
        assert!(
            !failure.contains("Resume the definition")
                && !failure.contains("changed type")
                && !failure.contains("(\"integer\")"),
            "{target}: {failure}"
        );
        assert!(
            trellis
                .apply(&format!("RESUME TRANSFORM {target}"))
                .await
                .is_err(),
            "{target}"
        );
    }
}

/// A column narrowed to `integer` beside an aggregate that doesn't read it
/// (#2313): the images captured before the retype hold the column's old
/// text (`24.00`), which the new type can't take. The definition reading
/// the column pauses; the one that doesn't reads only its own columns of
/// each image, so it applies them and stays exact.
#[tokio::test]
async fn a_narrowing_beside_a_definition_not_reading_the_column_applies_its_images() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let mut raw = connect(db.dsn()).await;
    raw.batch_execute(
        "create table public.n (id int primary key, g int not null, a int, b numeric(14,2)); \
         insert into public.n values (1, 0, 1, 24), (2, 1, 1, 22);",
    )
    .await
    .expect("source");
    let trellis = pipeline::definer(db.dsn()).await;
    for text in [
        "TRANSFORM r_na FROM public.n GROUP BY g WITHOUT SOURCE INDEX \
         SELECT g AS g, SUM(a) AS total, COUNT(*) AS n",
        "TRANSFORM r_nb FROM public.n GROUP BY g WITHOUT SOURCE INDEX \
         SELECT g AS g, SUM(b) AS total, COUNT(*) AS n",
    ] {
        trellis.apply(text).await.expect(text);
    }
    pipeline::bring_live(&mut raw, trellis.pool(), &["r_na", "r_nb"]).await;

    // Captured while `b` is `numeric(14,2)`, applied after it is `integer`.
    raw.batch_execute(
        "insert into public.n values (3, 0, 5, 95); \
         update public.n set a = 2 where id = 2; \
         alter table public.n alter column b type integer;",
    )
    .await
    .expect("write, then narrow");
    pass(&mut raw, &trellis).await;
    pipeline::settle(trellis.pool(), &mut raw).await;
    let settled = self_check(&trellis, "r_na").await;
    assert!(
        matches!(settled, SelfCheckOutcome::Converged),
        "{settled:?}"
    );

    let poisoned = pipeline::rows(&raw, "select p.key from poison p").await;
    assert!(poisoned.is_empty(), "{poisoned:?}");
    assert_eq!(pipeline::status(&raw, "r_na").await, TransformStatus::Live);
    assert_eq!(
        pipeline::status(&raw, "r_nb").await,
        TransformStatus::Paused
    );
    assert_eq!(
        pipeline::rows(&raw, "select g, total, n from public.r_na order by g").await,
        ["(0,6,2)", "(1,2,1)"]
    );
}

/// One self-check page of `target`, which must not fail.
async fn self_check(trellis: &Trellis, target: &str) -> SelfCheckOutcome {
    trellis
        .self_check_page(
            target,
            SelfCheckScope {
                after: None,
                limit: 100,
            },
            SelfCheckMode::Standard,
            std::time::Duration::from_secs(30),
        )
        .await
        .unwrap_or_else(|e| panic!("self-check {target}: {e}"))
        .outcome
}
