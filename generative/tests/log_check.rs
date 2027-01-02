//! The log check fails a case on an error planted in either log:
//! `docs/generative-test-suite.md#the-log-check`. Each test runs real sessions
//! against a real server; the tiers' own cases show that what they expect is
//! allowed.

use std::time::{Duration, Instant};

use proptest::test_runner::{Config, TestCaseError, TestError, TestRunner};
use testkit::TestCluster;
use tokio_postgres::{Client, NoTls};
use trellis::dev::instance_log::scoped;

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

/// A drain worker that panics takes no case down by itself: its siblings drain
/// what it left, and its task is joined without a look at how it ended.
#[tokio::test(flavor = "multi_thread")]
async fn an_engine_panic_fails_its_case() {
    let cluster = TestCluster::start();
    let failure = log_check::case(&cluster, &[], async {
        let db = cluster.create_isolated_database().await;
        let instance = format!("{}/trellis", db.name()).into();
        let worker = tokio::spawn(scoped(instance, async { panic!("planted") }));
        worker.await.expect_err("planted");
        Ok::<_, LogFailure>(())
    })
    .await
    .expect_err("planted");
    let [event] = &failure.engine[..] else {
        panic!("{failure}");
    };
    assert!(event.message.contains("planted"), "{event}");
    assert!(event.message.contains("log_check.rs"), "{event}");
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

/// The application's sessions may deadlock, two of them or three. The same
/// deadlock with a session of Trellis in it fails the case, whichever of them
/// Postgres picks as the victim.
#[tokio::test(flavor = "multi_thread")]
async fn a_deadlock_fails_its_case_when_trellis_is_in_it() {
    let cluster = TestCluster::start();
    let case = |sessions: &'static [&'static str]| {
        log_check::case(&cluster, &[], deadlock(&cluster, sessions))
    };
    for sessions in [&[APP_SESSION; 2][..], &[APP_SESSION; 3]] {
        let passed = case(sessions).await;
        assert!(passed.is_ok(), "{}", passed.unwrap_err());
    }
    const BUILD: &str = "trellis build chunk";
    for sessions in [
        &[ENGINE_SESSION, APP_SESSION][..],
        &[APP_SESSION, ENGINE_SESSION],
        &[APP_SESSION, BUILD],
        &[APP_SESSION, APP_SESSION, BUILD],
        &[APP_SESSION, ENGINE_SESSION, APP_SESSION],
    ] {
        let failure = case(sessions).await.expect_err("planted");
        let [error] = &failure.server[..] else {
            panic!("{failure}");
        };
        assert_eq!(error.sqlstate, "40P01");
        assert_eq!(error.deadlocked.len(), sessions.len(), "{failure}");
    }
}

/// A deadlock of sessions of those names, each after the row the next one
/// holds. The first is the victim: only it looks for a cycle.
async fn deadlock(cluster: &TestCluster, sessions: &[&str]) -> Result<(), LogFailure> {
    let db = cluster.create_isolated_database().await;
    let admin = session(db.dsn()).await;
    admin
        .batch_execute("create table t (k int primary key); insert into t values (0), (1), (2)")
        .await
        .expect("table");
    let lock = |k: usize| format!("select from t where k = {k} for update");
    let mut clients = Vec::new();
    for (k, name) in sessions.iter().enumerate() {
        let client = session(&quoted(db.dsn(), name)).await;
        let timeout = if k == 0 { "10ms" } else { "60s" };
        client
            .batch_execute(&format!(
                "set deadlock_timeout = '{timeout}'; begin; {}",
                lock(k)
            ))
            .await
            .expect("its own row");
        clients.push(client);
    }
    let victim = clients.remove(0);
    let mut survivors = Vec::new();
    for (i, client) in clients.into_iter().enumerate() {
        let next = format!("{}; commit", lock((i + 2) % sessions.len()));
        survivors.push(tokio::spawn(
            async move { client.batch_execute(&next).await },
        ));
    }
    // Until every survivor waits, the victim's wait has no cycle to find, and
    // it looks only once.
    while waiting_for_a_lock(&admin).await < survivors.len() as i64 {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    victim
        .batch_execute(&lock(1))
        .await
        .expect_err("the victim");
    drop(victim);
    for survivor in survivors {
        survivor.await.expect("join").expect("survivor");
    }
    Ok(())
}

/// [`named`], for a name with spaces.
fn quoted(dsn: &str, app: &str) -> String {
    named(dsn, &format!("'{app}'"))
}

async fn waiting_for_a_lock(admin: &Client) -> i64 {
    admin
        .query_one(
            "select count(*) from pg_stat_activity where datname = current_database() \
             and wait_event_type = 'Lock'",
            &[],
        )
        .await
        .expect("pg_stat_activity")
        .get(0)
}
