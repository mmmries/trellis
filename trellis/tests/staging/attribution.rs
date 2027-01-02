//! Whole-key attribution's width: which definitions isolation charges
//! a record that fails alone to, when the failure appears only when several
//! definitions apply the record together, and when more records fail than
//! isolation has probes for.
//!
//! Each test stages one page of changes, claims and folds it, and calls
//! `isolate_and_evict` (or one `drain_once`) once. Faults are injected into
//! one definition's writes: a division by zero, a check constraint, a trigger
//! that times out on a lock, or a trigger pair that refuses two tables written
//! in one transaction. Nothing polls for convergence.

use crate::support::drain_driver;

use std::sync::{Arc, LazyLock, Mutex};

use drain_driver::{Driver, WAKE};
use tracing::field::{Field, Visit};
use tracing_subscriber::layer::{Context, Layer, SubscriberExt};
use trellis::defs::ValueType;
use trellis::staging::quarantine::{
    DEFAULT_DEATH_THRESHOLD, DEFAULT_TRANSFORM_DEATH_THRESHOLD, IsolationOutcome,
    MAX_CONSECUTIVE_TRANSIENT_PROBES, MAX_ISOLATION_PROBES, isolate_and_evict,
};
use trellis::staging::{BucketFilter, apply, claim, fold};

const WORKER: &str = "attribution_test";

/// `pair_guard(mine, other)`: an after-row trigger that marks `mine` written
/// in this transaction and refuses the write if `other` was too, as a user
/// trigger spanning two tables would. A probe's transaction rolls back, and
/// the marks with it.
const PAIR_GUARD: &str = "create function public.pair_guard() returns trigger \
     language plpgsql as $$ \
     begin \
       perform set_config('pair.' || tg_argv[0], 'on', true); \
       if current_setting('pair.' || tg_argv[1], true) = 'on' then \
         raise exception '% and % written together', tg_argv[0], tg_argv[1] \
           using errcode = 'check_violation'; \
       end if; \
       return null; \
     end $$;";

/// `locked()`: a row trigger that fails as a write waiting out its
/// `lock_timeout` does, without the wait.
const LOCKED: &str = "create function public.locked() returns trigger \
     language plpgsql as $$ \
     begin \
       raise exception 'canceling statement due to lock timeout' \
         using errcode = 'lock_not_available'; \
     end $$;";

/// Refuses `a` and `b` (qualified tables) written in one transaction.
async fn guard_pair(d: &Driver, a: &str, b: &str) {
    for (table, mine, other) in [(a, a, b), (b, b, a)] {
        d.ctl
            .batch_execute(&format!(
                "create trigger pair_guard after insert or update on {table} \
                 for each row execute function public.pair_guard('{mine}', '{other}')"
            ))
            .await
            .expect("guard a pair of tables");
    }
}

/// Seals what the test wrote, claims the whole segment as [`WORKER`] and folds
/// it: the page a drain would hold.
async fn claimed_page(d: &mut Driver) -> (i64, Vec<trellis::staging::FoldedChange>) {
    let seg = d.seal().await;
    let mut conn = d.pool().get().await.expect("pool");
    let txn = conn.transaction().await.expect("txn");
    let buckets = claim::claim(&txn, seg, WORKER, 1).await.expect("claim");
    assert!(!buckets.is_empty(), "the segment has buckets to claim");
    let folded = fold(&txn, seg, BucketFilter::all()).await.expect("fold");
    txn.commit().await.expect("commit the claim");
    (seg, folded)
}

/// One `isolate_and_evict` call over the page, and the probes it ran (from its
/// end-of-call log line).
async fn isolate(d: &mut Driver) -> (IsolationOutcome, usize) {
    let (seg, folded) = claimed_page(d).await;
    assert_eq!(folded.len(), 1, "the page holds the one staged change");
    isolate_page(d, seg, &folded, DEFAULT_DEATH_THRESHOLD).await
}

/// [`isolate`], over a page already claimed.
async fn isolate_page(
    d: &Driver,
    seg: i64,
    folded: &[trellis::staging::FoldedChange],
    threshold: i32,
) -> (IsolationOutcome, usize) {
    let (_guard, logged) = capture_isolation();
    let outcome = isolate_and_evict(d.pool(), seg, WORKER, WAKE, folded, threshold, false)
        .await
        .expect("isolation");
    let probes = logged
        .lock()
        .unwrap()
        .probes
        .expect("isolation logs its end with its probe count");
    (outcome, probes)
}

/// The bare targets `outcome` charged, sorted.
fn charged(outcome: &IsolationOutcome) -> Vec<String> {
    let mut targets: Vec<String> = match outcome {
        IsolationOutcome::ChargedBelowThreshold { charged } => {
            charged.iter().map(|key| key.transform.clone()).collect()
        }
        IsolationOutcome::NothingReproduced { .. } => Vec::new(),
        other => panic!("expected a charge below the threshold, or none, got {other:?}"),
    };
    targets.sort();
    targets
}

/// The bare targets with a `key_deaths` row, sorted.
async fn deaths_for(d: &Driver) -> Vec<String> {
    d.ctl
        .query(
            "select split_part(t.target_table, '.', 2) from key_deaths k \
             join transform_definitions t on t.id = k.transform_id order by 1",
            &[],
        )
        .await
        .expect("read key_deaths")
        .iter()
        .map(|row| row.get(0))
        .collect()
}

// ---------------------------------------------------------------------
// A failure only several direct readers reproduce together
// ---------------------------------------------------------------------

/// `public.t`, read directly by one definition per name in `readers`, each
/// copying `v` into a target of that name.
async fn direct_readers(readers: &[&str]) -> Driver {
    let definitions: Vec<String> = readers
        .iter()
        .map(|name| format!("TRANSFORM {name} FROM public.t SELECT v AS v"))
        .collect();
    let definitions: Vec<&str> = definitions.iter().map(String::as_str).collect();
    let d = Driver::start(
        "create table public.t (id integer primary key, v numeric); \
         insert into public.t values (1, 1);",
        &[("id", ValueType::Numeric), ("v", ValueType::Numeric)],
        &definitions,
        &["public.t"],
    )
    .await;
    d.ctl.batch_execute(PAIR_GUARD).await.expect("pair_guard");
    d
}

async fn change_t_1(d: &Driver) {
    d.ctl
        .batch_execute("update public.t set v = 2 where id = 1")
        .await
        .expect("change t 1");
}

/// Three direct readers, and a failure only `a_t`'s and `b_t`'s writes
/// reproduce together. Each applies the record alone, so leave-one-out
/// finds the ones in the failing pair: leaving `a_t` or `b_t` out applies,
/// leaving `c_t` out still fails.
#[tokio::test]
async fn a_failure_two_of_three_readers_reproduce_together_charges_that_pair() {
    let mut d = direct_readers(&["a_t", "b_t", "c_t"]).await;
    guard_pair(&d, "public.a_t", "public.b_t").await;
    change_t_1(&d).await;

    let (outcome, probes) = isolate(&mut d).await;
    assert_eq!(
        charged(&outcome),
        vec!["a_t".to_string(), "b_t".to_string()],
        "{outcome:?}"
    );
    assert_eq!(
        deaths_for(&d).await,
        vec!["a_t".to_string(), "b_t".to_string()]
    );
    // The record alone, each reader alone, then each left out.
    assert_eq!(probes, 1 + 3 + 3);
}

/// Two direct readers in one failing pair: leaving either out is the other's
/// probe alone, which already applied, so both are charged with no probe
/// past those.
#[tokio::test]
async fn a_failure_two_readers_reproduce_together_charges_both_without_more_probes() {
    let mut d = direct_readers(&["a_t", "b_t"]).await;
    guard_pair(&d, "public.a_t", "public.b_t").await;
    change_t_1(&d).await;

    let (outcome, probes) = isolate(&mut d).await;
    assert_eq!(
        charged(&outcome),
        vec!["a_t".to_string(), "b_t".to_string()],
        "{outcome:?}"
    );
    // The record alone, then each reader alone.
    assert_eq!(probes, 1 + 2);
}

/// Leave-one-out leaves a reader that already holds the key out of every
/// probe. `c_t` refuses the change alone, so the first isolation charges it
/// and, at a threshold of one, holds the key for it. `a_t` and `b_t` refuse it
/// only together, so the second isolation, over the same page, finds them by
/// leaving each of `a_t`, `b_t` and `d_t` out in turn: were `c_t` let back
/// in, every leave-one-out probe would fail on its refusal, and nobody would
/// be charged.
#[tokio::test]
async fn leave_one_out_leaves_a_reader_already_holding_the_key_out() {
    let mut d = direct_readers(&["a_t", "b_t", "c_t", "d_t"]).await;
    guard_pair(&d, "public.a_t", "public.b_t").await;
    d.ctl
        .batch_execute("alter table public.c_t add constraint small check (v < 2)")
        .await
        .expect("make c_t refuse the change alone");
    change_t_1(&d).await;
    let (seg, folded) = claimed_page(&mut d).await;
    let evict = || isolate_and_evict(d.pool(), seg, WORKER, WAKE, &folded, 1, false);

    let first = evict().await.expect("the first isolation");
    assert!(
        matches!(&first, IsolationOutcome::Evicted { evicted: 1, .. }),
        "{first:?}"
    );
    assert_eq!(deaths_for(&d).await, vec!["c_t".to_string()]);

    let second = evict().await.expect("the second isolation");
    assert!(
        matches!(&second, IsolationOutcome::Evicted { evicted: 2, .. }),
        "{second:?}"
    );
    let held: Vec<String> = d
        .ctl
        .query(
            "select split_part(t.target_table, '.', 2) from poison p \
             join transform_definitions t on t.id = p.transform_id order by 1",
            &[],
        )
        .await
        .expect("read poison")
        .iter()
        .map(|row| row.get(0))
        .collect();
    assert_eq!(held, vec!["a_t", "b_t", "c_t"]);
}

/// Two separate failing pairs, `a_t` with `b_t` and `c_t` with `d_t`: leaving
/// any one reader out leaves the other pair failing, so leave-one-out pins
/// nobody. Nobody is charged, and the drain records the page as a holdup.
#[tokio::test]
async fn two_separate_failing_pairs_charge_nobody_and_record_a_drain_holdup() {
    let mut d = direct_readers(&["a_t", "b_t", "c_t", "d_t"]).await;
    guard_pair(&d, "public.a_t", "public.b_t").await;
    guard_pair(&d, "public.c_t", "public.d_t").await;
    change_t_1(&d).await;
    let seg = d.seal().await;

    let (guard, logged) = capture_isolation();
    let err = apply::drain_once(d.pool(), seg, WORKER, 1, WAKE)
        .await
        .expect_err("the page fails while both pairs apply it");
    drop(guard);
    assert!(err.to_string().contains("written together"), "{err}");
    assert!(
        logged.lock().unwrap().separate_combinations,
        "the log says why nobody is charged"
    );

    assert_eq!(deaths_for(&d).await, Vec::<String>::new(), "nobody charged");
    let held: i64 = d
        .ctl
        .query_one("select count(*) from poison", &[])
        .await
        .expect("count poison")
        .get(0);
    assert_eq!(held, 0);
    let holdups: Vec<i64> = d
        .ctl
        .query("select seg_seq from drain_holdups", &[])
        .await
        .expect("read drain_holdups")
        .iter()
        .map(|row| row.get(0))
        .collect();
    assert_eq!(holdups, vec![seg], "the page is a drain holdup");
}

/// `a_t` and `b_t` fail only together, and `b_t` alone waits out a lock: that
/// probe settles nothing, so nobody is charged, and the log doesn't say the
/// key fails in separate combinations.
#[tokio::test]
async fn an_unsettled_probe_is_not_logged_as_separate_combinations() {
    let mut d = direct_readers(&["a_t", "b_t"]).await;
    guard_pair(&d, "public.a_t", "public.b_t").await;
    d.ctl
        .batch_execute(&format!(
            "{LOCKED} create trigger locked before insert or update on public.b_t \
             for each row when (current_setting('pair.public.a_t', true) is distinct from 'on') \
             execute function public.locked()"
        ))
        .await
        .expect("make b_t alone wait on a lock");
    change_t_1(&d).await;
    let (seg, folded) = claimed_page(&mut d).await;

    let (guard, logged) = capture_isolation();
    let outcome = isolate_and_evict(
        d.pool(),
        seg,
        WORKER,
        WAKE,
        &folded,
        DEFAULT_DEATH_THRESHOLD,
        false,
    )
    .await
    .expect("isolation");
    drop(guard);
    assert_eq!(charged(&outcome), Vec::<String>::new());
    let logged = logged.lock().unwrap();
    assert_eq!(logged.probes, Some(1 + 2));
    assert!(!logged.separate_combinations);
}

// ---------------------------------------------------------------------
// More failing keys than the probe limit can find
// ---------------------------------------------------------------------

/// A page whose every key fails in one of its two readers, with more keys
/// than `MAX_ISOLATION_PROBES` can bisect down to (`2n - 2` probes find them
/// all). The search leaves probes to find the reader at fault for the keys it
/// reaches, so they are charged to `sums` alone, `sums` crosses its fuse, and
/// the page commits for `copied`. A search that spent the whole limit would
/// charge nobody, on this drain and on every later one.
#[tokio::test]
async fn a_page_with_more_failing_keys_than_the_probe_limit_charges_the_reader_at_fault() {
    let mut d = Driver::start(
        "create table public.t (id integer primary key, g integer not null, \
           a numeric, b numeric); \
         create index on public.t (g); \
         insert into public.t select i, i % 10, i, 1 from generate_series(1, 300) i;",
        &[
            ("id", ValueType::Numeric),
            ("g", ValueType::Numeric),
            ("a", ValueType::Numeric),
            ("b", ValueType::Numeric),
        ],
        &[
            "TRANSFORM copied FROM public.t SELECT b AS b",
            "TRANSFORM sums FROM public.t GROUP BY g SELECT g AS g, SUM(a / b) AS s",
        ],
        &["public.t"],
    )
    .await;
    d.ctl
        .batch_execute("update public.t set b = 0")
        .await
        .expect("make every row divide by zero");

    let (seg, folded) = claimed_page(&mut d).await;
    assert_eq!(folded.len(), 300, "one page holds every row");
    // A threshold of one evicts what this isolation charges.
    let (outcome, probes) = isolate_page(&d, seg, &folded, 1).await;
    let IsolationOutcome::Evicted { evicted, charged } = &outcome else {
        panic!("the keys it found are charged: {outcome:?}");
    };
    assert!(probes <= MAX_ISOLATION_PROBES, "{probes} probes");
    assert!(*evicted < folded.len(), "the limit stops the search");
    assert!(
        *evicted >= DEFAULT_TRANSFORM_DEATH_THRESHOLD as usize,
        "{outcome:?}"
    );
    assert!(charged.is_empty(), "{outcome:?}");
    assert_eq!(
        d.rows(
            "select split_part(t.target_table, '.', 2), count(*)::text from key_deaths k \
             join transform_definitions t on t.id = k.transform_id group by 1"
        )
        .await,
        vec![format!("(sums,{evicted})")],
        "only the reader that divides by b is charged"
    );

    let drained = apply::drain_once(d.pool(), seg, WORKER, 1, WAKE)
        .await
        .expect("the page commits without sums")
        .expect("the page was still there to drain");
    assert!(drained.batch_drained);
    assert_eq!(
        d.rows(
            "select split_part(target_table, '.', 2), status from transform_definitions order by 1"
        )
        .await,
        vec!["(copied,live)", "(sums,quarantined)"]
    );
    assert_eq!(
        d.rows("select count(*)::text from public.copied where b = 0")
            .await,
        vec!["(300)"]
    );
}

/// Many readers, one of them with a field that divides by zero on every row of
/// the page. The field's own fuse pauses it at its fifth row, so no key is at
/// fault: what the search leaves for attribution must not stop it before then,
/// or the rows it did reach would be held for `ratio` whole.
#[tokio::test]
async fn a_field_failing_on_many_rows_pauses_alone_however_many_readers_the_table_has() {
    let copies: Vec<String> = (1..55)
        .map(|i| format!("TRANSFORM copy_{i} FROM public.t SELECT b AS b"))
        .collect();
    let mut definitions = vec!["TRANSFORM ratio FROM public.t SELECT a / b AS r, a AS a"];
    definitions.extend(copies.iter().map(String::as_str));
    let mut d = Driver::start(
        "create table public.t (id integer primary key, a numeric, b numeric); \
         insert into public.t select i, i, 1 from generate_series(1, 300) i;",
        &[
            ("id", ValueType::Numeric),
            ("a", ValueType::Numeric),
            ("b", ValueType::Numeric),
        ],
        &definitions,
        &["public.t"],
    )
    .await;
    d.ctl
        .batch_execute("update public.t set b = 0")
        .await
        .expect("make every row divide by zero");

    let (seg, folded) = claimed_page(&mut d).await;
    isolate_page(&d, seg, &folded, DEFAULT_DEATH_THRESHOLD).await;
    assert_eq!(
        d.rows("select transform_table, column_name from column_status")
            .await,
        vec!["(ratio,r)"],
        "the field's fuse pauses it"
    );
    assert_eq!(deaths_for(&d).await, Vec::<String>::new(), "no key charged");
}

// ---------------------------------------------------------------------
// Lock waits while finding the reader at fault
// ---------------------------------------------------------------------

/// Every key fails in `a_t`, which each page writes before `b_t`, and `b_t`'s
/// writes time out on a lock. So the search never waits, but attribution's
/// probe of `b_t` waits for each key it found. It stops after
/// `MAX_CONSECUTIVE_TRANSIENT_PROBES` such waits, though `a_t`'s probes fail in
/// between, and charges the keys it got to.
#[tokio::test]
async fn attribution_stops_after_a_few_lock_waits() {
    let mut d = direct_readers(&["a_t", "b_t"]).await;
    d.ctl
        .batch_execute(&format!(
            "insert into public.t select i, 1 from generate_series(2, 20) i; \
             alter table public.a_t add constraint small check (v < 2) not valid; \
             {LOCKED} create trigger locked before insert or update on public.b_t \
               for each row execute function public.locked(); \
             update public.t set v = 2;",
        ))
        .await
        .expect("make a_t refuse every row, and b_t wait on a lock");

    let (seg, folded) = claimed_page(&mut d).await;
    assert_eq!(folded.len(), 20);
    let (outcome, probes) = isolate_page(&d, seg, &folded, DEFAULT_DEATH_THRESHOLD).await;
    // The search's 2n - 2, then a pair of probes for each key until the last
    // wait allowed.
    assert_eq!(
        probes,
        2 * 20 - 2 + 2 * MAX_CONSECUTIVE_TRANSIENT_PROBES,
        "{outcome:?}"
    );
    assert_eq!(
        charged(&outcome),
        vec!["a_t"; MAX_CONSECUTIVE_TRANSIENT_PROBES]
    );
}

// ---------------------------------------------------------------------
// Reading isolation's log lines
// ---------------------------------------------------------------------

/// What isolation logged.
#[derive(Default)]
struct Logged {
    /// The probe count of its last "isolation finished" line.
    probes: Option<usize>,
    /// Whether it said a key fails only in separate combinations.
    separate_combinations: bool,
}

struct ProbesVisitor(Option<String>, Option<usize>);

impl Visit for ProbesVisitor {
    fn record_u64(&mut self, field: &Field, value: u64) {
        if field.name() == "probes" {
            self.1 = Some(value as usize);
        }
    }

    fn record_i64(&mut self, field: &Field, value: i64) {
        if field.name() == "probes" {
            self.1 = Some(value as usize);
        }
    }

    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        match field.name() {
            "message" => self.0 = Some(format!("{value:?}")),
            "probes" => self.1 = format!("{value:?}").parse().ok(),
            _ => {}
        }
    }
}

struct IsolationLayer(Arc<Mutex<Logged>>);

impl<S: tracing::Subscriber> Layer<S> for IsolationLayer {
    fn on_event(&self, event: &tracing::Event<'_>, _ctx: Context<'_, S>) {
        let mut visitor = ProbesVisitor(None, None);
        event.record(&mut visitor);
        let message = visitor.0.unwrap_or_default();
        let mut logged = self.0.lock().unwrap();
        if message.starts_with("isolation finished") {
            logged.probes = visitor.1;
        }
        logged.separate_combinations |= message.contains("separate combinations");
    }
}

/// Installs a thread-local subscriber that keeps what isolation logs
/// ([`Logged`]). A permanently live no-op dispatcher keeps
/// `tracing`'s callsite interest computed over every live dispatcher (see
/// `tracing_instrumentation.rs`'s `install_capture`).
fn capture_isolation() -> (tracing::subscriber::DefaultGuard, Arc<Mutex<Logged>>) {
    static KEEP_INTEREST_GLOBAL: LazyLock<tracing::Dispatch> =
        LazyLock::new(|| tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default()));
    LazyLock::force(&KEEP_INTEREST_GLOBAL);
    let logged = Arc::new(Mutex::new(Logged::default()));
    let subscriber = tracing_subscriber::registry().with(IsolationLayer(logged.clone()));
    (tracing::subscriber::set_default(subscriber), logged)
}
