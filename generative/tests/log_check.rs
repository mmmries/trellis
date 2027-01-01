//! The log check fails a case on an error planted in either log
//! (`docs/generative-test-suite.md`, "The log check"). Each test runs real
//! sessions against a real server; the tiers' own cases show that what they
//! expect is allowed.

use std::time::{Duration, Instant};

use proptest::test_runner::{Config, TestCaseError, TestError, TestRunner};
use testkit::TestCluster;
use tokio_postgres::{Client, NoTls};

use generative::backend::{
    APP_SESSION, Backend, CaseDatabase, ENGINE_SESSION, ManualBackend, named,
};
use generative::log_check::allowed::{Allowed, Rule, Why};
use generative::log_check::server::SessionKind;
use generative::log_check::{self, LogFailure};

async fn session(dsn: &str) -> Client {
    let (client, connection) = tokio_postgres::connect(dsn, NoTls).await.expect("connect");
    tokio::spawn(async move {
        let _ = connection.await;
    });
    client
}

/// A property whose cases log an error from `n = 7` on shrinks to 7, and the
/// failure quotes the line and the statement behind it. Running the shrunk
/// case again fails the same way.
#[test]
fn a_planted_server_error_fails_and_shrinks_its_case() {
    let cluster = TestCluster::start();
    let runtime = tokio::runtime::Runtime::new().expect("runtime");
    let run = |n: u32| {
        runtime.block_on(log_check::case(&cluster, &[], async {
            let db = cluster.create_isolated_database().await;
            let client = session(db.dsn()).await;
            if n >= 7 {
                client
                    .batch_execute("select 'planted' where 1 / 0 = 1")
                    .await
                    .expect_err("planted");
            }
            Ok::<_, TestCaseError>(())
        }))
    };

    let mut runner = TestRunner::new(Config {
        failure_persistence: None,
        ..Config::default()
    });
    let failure = runner.run(&(0u32..100), run).expect_err("planted");
    let TestError::Fail(reason, n) = failure else {
        panic!("{failure}");
    };
    assert_eq!(n, 7);
    let is_the_plant = |reason: &str| {
        reason.contains("server log (harness session): ")
            && reason.contains("state=22012 ERROR:  division by zero\n")
            && reason.contains("STATEMENT:  select 'planted' where 1 / 0 = 1\n")
    };
    assert!(is_the_plant(reason.message()), "{reason}");

    let Err(TestCaseError::Fail(again)) = run(n) else {
        panic!("the shrunk case passed");
    };
    assert!(is_the_plant(again.message()), "{again}");
}

/// An engine client whose `LISTEN` session an operator ends says so in its
/// log, and carries on: nothing but the log check would notice.
#[tokio::test(flavor = "multi_thread")]
async fn an_engine_warning_fails_the_case_that_caused_it() {
    let the_planted_kill = [Allowed {
        why: Why::Expected("this test ends the session itself"),
        rule: Rule::Server {
            sqlstate: "57P01",
            sessions: &[SessionKind::Engine],
            message: "terminating connection due to administrator command",
            context: "",
            statement: "",
        },
        sample: "",
    }];
    let cluster = TestCluster::start();
    let failure = log_check::case(&cluster, &[&the_planted_kill], async {
        let db = CaseDatabase::provision(&cluster).await;
        let mut engine = ManualBackend::connect_as(db.roles())
            .await
            .expect("connect manual backend");
        engine.scale_out().await.expect("start an engine client");
        let admin = session(db.dsn()).await;
        let first = listener(&admin, 0).await;
        admin
            .execute("select pg_terminate_backend($1)", &[&first])
            .await
            .expect("end the session");
        // The engine has logged the loss by the time it listens again.
        listener(&admin, first).await;
        Ok::<_, LogFailure>(())
    })
    .await
    .expect_err("planted");
    assert!(failure.server.is_empty(), "{failure}");
    let [event] = &failure.engine[..] else {
        panic!("{failure}");
    };
    assert_eq!(event.target, "trellis::client");
    assert!(
        event.message.starts_with("wake listener's LISTEN"),
        "{event}"
    );
}

/// The pid of the engine session that listens for wakes, once it isn't
/// `previous`.
async fn listener(admin: &Client, previous: i32) -> i32 {
    let started = Instant::now();
    while started.elapsed() < Duration::from_secs(60) {
        let row = admin
            .query_opt(
                "select pid from pg_stat_activity where datname = current_database() \
                 and pid <> $1 and state = 'idle' and query ilike 'listen %'",
                &[&previous],
            )
            .await
            .expect("pg_stat_activity");
        if let Some(row) = row {
            return row.get(0);
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("no engine session listens but {previous}");
}

/// Two of the application's sessions may deadlock. The same deadlock with a
/// session of Trellis in it fails the case, whichever of them Postgres picks
/// as the victim.
#[tokio::test(flavor = "multi_thread")]
async fn a_deadlock_fails_its_case_when_trellis_is_in_it() {
    let cluster = TestCluster::start();
    let case =
        |victim, survivor| log_check::case(&cluster, &[], deadlock(&cluster, victim, survivor));
    let passed = case(APP_SESSION, APP_SESSION).await;
    assert!(passed.is_ok(), "{}", passed.unwrap_err());
    for (victim, survivor) in [
        (ENGINE_SESSION, APP_SESSION),
        (APP_SESSION, ENGINE_SESSION),
        (APP_SESSION, "trellis build chunk"),
    ] {
        let failure = case(victim, survivor).await.expect_err("planted");
        let [error] = &failure.server[..] else {
            panic!("{failure}");
        };
        assert_eq!(error.sqlstate, "40P01");
    }
}

/// A deadlock between two sessions of those names, over two rows.
async fn deadlock(cluster: &TestCluster, victim: &str, survivor: &str) -> Result<(), LogFailure> {
    let db = cluster.create_isolated_database().await;
    let admin = session(db.dsn()).await;
    admin
        .batch_execute("create table t (k int primary key); insert into t values (1), (2)")
        .await
        .expect("table");
    // Only the victim looks for a cycle.
    let survivor = session(&quoted(db.dsn(), survivor)).await;
    survivor
        .batch_execute("set deadlock_timeout = '60s'; begin; select from t where k = 1 for update")
        .await
        .expect("survivor locks 1");
    let victim = session(&quoted(db.dsn(), victim)).await;
    victim
        .batch_execute("set deadlock_timeout = '10ms'; begin; select from t where k = 2 for update")
        .await
        .expect("victim locks 2");
    let survives = tokio::spawn(async move {
        survivor
            .batch_execute("select from t where k = 2 for update; commit")
            .await
    });
    // Until the survivor waits, the victim's wait has no cycle to find, and
    // it looks only once.
    while !waits_for_a_lock(&admin).await {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    victim
        .batch_execute("select from t where k = 1 for update")
        .await
        .expect_err("the victim");
    survives.await.expect("join").expect("survivor");
    Ok(())
}

/// [`named`], for a name with spaces.
fn quoted(dsn: &str, app: &str) -> String {
    named(dsn, &format!("'{app}'"))
}

async fn waits_for_a_lock(admin: &Client) -> bool {
    admin
        .query_one(
            "select exists (select from pg_stat_activity where datname = current_database() \
             and wait_event_type = 'Lock')",
            &[],
        )
        .await
        .expect("pg_stat_activity")
        .get(0)
}
