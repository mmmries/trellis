//! Capture changed outside Trellis while a pass is about to change it too:
//! after the pass checked the triggers, before its install, widen or narrow.
//! The pass must not put its own capture over the change, which would hide
//! the writes the change lost: it pauses the readers
//! (`docs/staging-and-claiming/capture-drift.md#capture-changed-outside-trellis`).
//! Routine work in the same windows pauses nobody and loses nothing.
//!
//! Each case brings a source's readers live, freezes one pass at a
//! [`PausePoint`], runs its SQL there and lets the pass finish.

use std::time::{Duration, Instant};

use testkit::{TestCluster, TestDatabase};
use tokio::task::JoinHandle;
use tokio_postgres::Client;
use trellis::Trellis;
use trellis::capture::reconcile::PassOutcome;
use trellis::staging::build::settle_builds;
use trellis::staging::interleave::{PausePoint, PauseScope, with_scope};

use crate::support::pipeline;

use pipeline::{
    bring_live_all, capture_pass, capture_pass_within, connect, definer, reconcile_pass, settle,
};

const LOCK: i64 = 1_200_466;

/// Leaves enough for an install to take one transaction per table.
const LARGE: usize = trellis::capture::install::SINGLE_TRANSACTION_TABLES;

/// What the source `public.t` is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Source {
    Plain,
    /// Partitioned by list on `g`: this many leaves `t_l<g>`.
    Tree(usize),
}

/// What gives the frozen pass capture to change, beside the case's SQL.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Work {
    None,
    /// A leaf created since the last pass: an install.
    NewLeaf,
    /// A new reader of a column capture doesn't image: a widen.
    NewColumn,
    /// Both: an install that also replaces the functions.
    NewLeafAndColumn,
    /// The only reader of a column dropped: a narrow.
    DroppedReader,
}

/// SQL run while the pass is frozen.
#[derive(Debug, Clone)]
struct Change {
    name: String,
    sql: String,
    /// The triggers are back as Trellis made them, so the install has
    /// nothing to put back: only their `xmin` tells.
    restored: bool,
}

impl Change {
    fn new(name: impl Into<String>, sql: impl Into<String>) -> Change {
        Change {
            name: name.into(),
            sql: sql.into(),
            restored: false,
        }
    }
}

const COLUMNS: &str = "id integer not null, g integer not null, b integer not null, c integer";

/// `t`, 60 rows over `g` 0 to 2.
fn ddl(source: Source) -> String {
    let table = match source {
        Source::Plain => format!("create table public.t ({COLUMNS}, primary key (id));"),
        Source::Tree(leaves) => {
            let root = format!(
                "create table public.t ({COLUMNS}, primary key (g, id)) partition by list (g);"
            );
            (0..leaves).fold(root, |ddl, leaf| ddl + &new_leaf(leaf))
        }
    };
    table + "insert into public.t select i, i % 3, i, i from generate_series(1, 60) i;"
}

fn new_leaf(value: usize) -> String {
    format!("create table public.t_l{value} partition of public.t for values in ({value});")
}

/// Runs `action` (`%I` is the name) on each capture trigger of `rel`.
fn each_trigger(rel: &str, action: &str) -> String {
    format!(
        "do $$ declare r record; begin \
           for r in select tgname from pg_trigger \
                    where tgrelid = 'public.{rel}'::regclass and tgname like 'trellis_capture_%' \
           loop execute format('{action}', r.tgname); end loop; end $$;"
    )
}

/// An insert, an update and a delete of `rel`'s rows with `g = 1`.
fn writes(rel: &str) -> String {
    format!(
        "insert into public.{rel} (id, g, b) values (901, 1, 7); \
         update public.{rel} set b = b + 100 where g = 1 and id < 30; \
         delete from public.{rel} where g = 1 and id > 50 and id < 900;"
    )
}

/// The ways to turn off `rel`'s capture, each with writes it misses.
fn trigger_changes(rel: &str) -> Vec<Change> {
    let disable = each_trigger(rel, &format!("alter table public.{rel} disable trigger %I"));
    let enable = each_trigger(
        rel,
        &format!("alter table public.{rel} enable always trigger %I"),
    );
    let drop = each_trigger(rel, &format!("drop trigger %I on public.{rel}"));
    let writes = writes(rel);
    vec![
        Change::new(
            format!("{rel}'s triggers dropped"),
            format!("{drop}{writes}"),
        ),
        Change::new(
            format!("{rel}'s triggers disabled"),
            format!("{disable}{writes}"),
        ),
        Change::new(
            format!("{rel}: DISABLE TRIGGER ALL, then ENABLE TRIGGER ALL"),
            format!(
                "alter table public.{rel} disable trigger all; {writes} \
                 alter table public.{rel} enable trigger all;"
            ),
        ),
        Change {
            restored: true,
            ..Change::new(
                format!("{rel}'s triggers disabled, then enabled ALWAYS by name"),
                format!("{disable}{writes}{enable}"),
            )
        },
    ]
}

/// `t`'s insert, update and delete functions replaced with ones that stage
/// nothing (their comments stay), and writes.
fn functions_replaced() -> Change {
    Change::new(
        "the functions replaced",
        format!(
            "do $$ declare f text; begin \
               for f in select p.oid::regprocedure::text from pg_proc p \
                        where p.proname ~ '^cap_(insert|update|delete)_t_[0-9a-f]+$' \
               loop execute format('create or replace function %s returns trigger \
                    language plpgsql security definer as $f$ begin return null; end $f$', f); \
               end loop; end $$; {}",
            writes("t")
        ),
    )
}

/// Every change of `rels`' triggers, and of the functions.
fn changes(rels: &[&str]) -> Vec<Change> {
    rels.iter()
        .flat_map(|rel| trigger_changes(rel))
        .chain([functions_replaced()])
        .collect()
}

/// `t` swapped by renames for a copy capture never saw, and writes to it.
fn swaps() -> Vec<Change> {
    let plain = format!("create table public.copy ({COLUMNS}, primary key (g, id));");
    let partitioned = format!(
        "create table public.copy ({COLUMNS}, primary key (g, id)) partition by list (g); \
         create table public.copy_1 partition of public.copy for values in (1); \
         create table public.copy_d partition of public.copy default;"
    );
    [("a plain", plain), ("a partitioned", partitioned)]
        .into_iter()
        .map(|(kind, create)| {
            Change::new(
                format!("t swapped for {kind} copy"),
                format!(
                    "{create} insert into public.copy select id, g, b, c from public.t; \
                     alter table public.t rename to t_away; \
                     alter table public.copy rename to t; {}",
                    writes("t")
                ),
            )
        })
        .collect()
}

async fn run(client: &Client, sql: &str) {
    client
        .batch_execute(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e:?}"));
}

const SUM_B: &str = "TRANSFORM s FROM public.t GROUP BY g WITHOUT SOURCE INDEX \
     SELECT g AS g, SUM(b) AS total";
const COPY_B: &str = "TRANSFORM r FROM public.t SELECT b AS b";
const SUM_C: &str = "TRANSFORM later FROM public.t GROUP BY g WITHOUT SOURCE INDEX \
     SELECT g AS g, SUM(c) AS total";

/// A database with `t` and its readers.
struct Lab {
    db: TestDatabase,
    raw: Client,
    app: Client,
    trellis: Trellis,
    source: Source,
}

impl Lab {
    /// `t`'s readers live: `s`, for a plain table `r`, and for `work` that
    /// drops a reader `later`.
    async fn new(cluster: &TestCluster, source: Source, work: Work) -> Lab {
        let db = cluster.create_isolated_database().await;
        let mut lab = Lab {
            raw: connect(db.dsn()).await,
            app: connect(db.dsn()).await,
            trellis: definer(db.dsn()).await,
            db,
            source,
        };
        run(&lab.raw, &ddl(source)).await;
        lab.apply(SUM_B).await;
        if source == Source::Plain {
            lab.apply(COPY_B).await;
        }
        if work == Work::DroppedReader {
            lab.apply(SUM_C).await;
        }
        bring_live_all(&mut lab.raw, &lab.db.pool).await;
        lab
    }

    async fn apply(&self, text: &str) {
        self.trellis
            .apply(text)
            .await
            .unwrap_or_else(|e| panic!("{text}: {e}"));
    }

    async fn give(&self, work: Work) {
        if matches!(work, Work::NewLeaf | Work::NewLeafAndColumn) {
            let Source::Tree(leaves) = self.source else {
                panic!("a plain table has no leaves");
            };
            run(&self.app, &new_leaf(leaves)).await;
        }
        if matches!(work, Work::NewColumn | Work::NewLeafAndColumn) {
            self.apply(SUM_C).await;
        }
        if work == Work::DroppedReader {
            self.apply("PAUSE TRANSFORM later").await;
            self.apply("DROP TRANSFORM later").await;
        }
    }

    /// Starts a capture pass and returns once it is frozen at `point`, with
    /// the session whose lock release ([`thaw`]) lets it go on.
    async fn freeze(&self, point: PausePoint) -> (Client, JoinHandle<PassOutcome>) {
        let gate = connect(self.db.dsn()).await;
        gate.execute("select pg_advisory_lock($1)", &[&LOCK])
            .await
            .expect("hold the pause");
        let scope = PauseScope::new();
        let reached = scope.arm(point, "public.t", LOCK);
        let (dsn, pool) = (self.db.dsn().to_string(), self.db.pool.clone());
        let pass = tokio::spawn(with_scope(scope, async move {
            let mut client = connect(&dsn).await;
            capture_pass_within(&mut client, &pool, Duration::from_secs(20)).await
        }));
        reached
            .await
            .unwrap_or_else(|_| panic!("the pass never reached {point:?}"));
        (gate, pass)
    }

    /// One capture pass, with `sql` run while it is frozen at `point`.
    async fn pass_frozen_at(&self, point: PausePoint, sql: &str) {
        let (gate, pass) = self.freeze(point).await;
        run(&self.app, sql).await;
        thaw(&gate).await;
        pass.await.expect("the pass");
    }

    async fn statuses(&self) -> String {
        self.raw
            .query_one(
                "select string_agg(split_part(target_table, '.', 2) || ':' || status, ' ' \
                                   order by id) from transform_definitions",
                &[],
            )
            .await
            .expect("statuses")
            .get(0)
    }

    async fn count(&self, sql: &str) -> i64 {
        self.raw
            .query_one(sql, &[])
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e:?}"))
            .get(0)
    }

    /// Every reader of `t` paused, and its capture failure is the disruption.
    async fn paused(&self) -> bool {
        self.count(
            "select count(*) from transform_definitions d \
             where d.status <> 'paused' or not exists ( \
                 select 1 from capture_failures f \
                 where f.transform_id = d.id and f.kind = 'disruption')",
        )
        .await
            == 0
    }

    async fn resume_all(&self) {
        for reader in self.statuses().await.split(' ') {
            let (target, _) = reader.split_once(':').expect("target:status");
            self.apply(&format!("RESUME TRANSFORM {target}")).await;
        }
    }

    /// Three whole passes later: every reader live and equal to its source,
    /// with `t`'s capture current. `Err` says what isn't.
    async fn live_and_exact(&mut self) -> Result<(), String> {
        for _ in 0..3 {
            reconcile_pass(&mut self.raw, &self.db.pool).await;
            settle(&self.db.pool, &mut self.raw).await;
            settle_builds(&self.db.pool).await;
        }
        let statuses = self.statuses().await;
        if statuses.split(' ').any(|reader| !reader.ends_with(":live")) {
            return Err(statuses);
        }
        // A pass that never brings a served table's capture current is stuck.
        let captured = capture_pass(&mut self.raw, &self.db.pool).await.captured;
        if !captured.contains("public.t") {
            return Err("t's capture never gets current".into());
        }
        for reader in statuses.split(' ') {
            let wrong = match reader {
                "s:live" => self.wrong_groups("s", "b").await,
                "later:live" => self.wrong_groups("later", "c").await,
                _ => {
                    self.count(
                        "select count(*) from public.t full join public.r using (id) \
                         where t.b is distinct from r.b",
                    )
                    .await
                }
            };
            if wrong > 0 {
                return Err(format!("{reader}, {wrong} rows wrong"));
            }
        }
        Ok(())
    }

    async fn wrong_groups(&self, target: &str, column: &str) -> i64 {
        self.count(&format!(
            "select count(*) from (select g, sum({column}) as total from public.t group by g) w \
             full join public.{target} h using (g) where w.total is distinct from h.total"
        ))
        .await
    }
}

/// Lets a pass frozen by [`Lab::freeze`] go on.
async fn thaw(gate: &Client) {
    gate.execute("select pg_advisory_unlock($1)", &[&LOCK])
        .await
        .expect("release the pause");
}

/// Each of `changes`, made while a pass is frozen at `point`, pauses every
/// reader: in that pass when `same_pass` says so, in the next otherwise. A
/// `RESUME` right after brings them back live and exact.
async fn each_pauses(
    source: Source,
    work: Work,
    point: PausePoint,
    changes: Vec<Change>,
    same_pass: impl Fn(&Change) -> bool,
) {
    let cluster = TestCluster::start();
    let mut wrong = Vec::new();
    for change in changes {
        let mut lab = Lab::new(&cluster, source, work).await;
        lab.give(work).await;
        lab.pass_frozen_at(point, &change.sql).await;
        let mut at = "the same pass";
        if !same_pass(&change) {
            at = "the next pass";
            capture_pass(&mut lab.raw, &lab.db.pool).await;
        }
        if !lab.paused().await {
            let statuses = lab.statuses().await;
            wrong.push(format!("{}: not paused in {at}: {statuses}", change.name));
            continue;
        }
        lab.resume_all().await;
        if let Err(what) = lab.live_and_exact().await {
            wrong.push(format!("{}, resumed: {what}", change.name));
        }
    }
    assert!(wrong.is_empty(), "{source:?}, {work:?}: {wrong:#?}");
}

/// The pass has nothing else to do, so it installs only what the change took
/// away. Triggers put back by name leave it nothing to install, and the next
/// pass sees their `xmin`.
#[tokio::test]
async fn a_change_right_after_the_check_pauses() {
    let point = PausePoint::AfterTriggerCheck;
    each_pauses(Source::Plain, Work::None, point, changes(&["t"]), |c| {
        !c.restored
    })
    .await;
    let tree = Source::Tree(3);
    each_pauses(tree, Work::None, point, changes(&["t", "t_l1"]), |c| {
        !c.restored
    })
    .await;
}

/// An install on a new leaf would rebuild no reader, so a change it puts
/// back unseen loses writes for good.
#[tokio::test]
async fn a_change_before_a_new_leafs_install_pauses() {
    for (point, work) in [
        (PausePoint::AfterTriggerCheck, Work::NewLeaf),
        (PausePoint::BeforeInstallLock, Work::NewLeaf),
        (PausePoint::BeforeInstallLock, Work::NewLeafAndColumn),
    ] {
        each_pauses(
            Source::Tree(3),
            work,
            point,
            changes(&["t", "t_l1"]),
            |_| true,
        )
        .await;
    }
}

/// A large tree installs one table per transaction, and each compares its
/// own table. A leaf whose triggers are back isn't one of them.
#[tokio::test]
async fn a_change_before_a_large_trees_install_pauses() {
    let leaf_restored = |c: &Change| c.restored && c.name.contains("t_l1");
    each_pauses(
        Source::Tree(LARGE),
        Work::NewLeaf,
        PausePoint::BeforeInstallLock,
        changes(&["t", "t_l1"]),
        |c| !leaf_restored(c),
    )
    .await;
    // With the new column the install isn't for new leaves alone, so the
    // root's transaction lands and the leaf's own finds the change.
    each_pauses(
        Source::Tree(LARGE),
        Work::NewLeafAndColumn,
        PausePoint::BeforeMissingNodesRead,
        trigger_changes("t_l1"),
        |c| !leaf_restored(c),
    )
    .await;
}

/// A widen and a narrow replace the functions and keep the triggers' record,
/// so they compare the functions alone.
#[tokio::test]
async fn a_change_before_a_widen_or_a_narrow_pauses() {
    for work in [Work::NewColumn, Work::DroppedReader] {
        for (source, rel) in [(Source::Plain, "t"), (Source::Tree(3), "t_l1")] {
            each_pauses(
                source,
                work,
                PausePoint::BeforeInstallLock,
                changes(&[rel]),
                |c| c.name == functions_replaced().name,
            )
            .await;
        }
    }
}

/// The table itself replaced in either window.
#[tokio::test]
async fn a_table_swapped_meanwhile_pauses() {
    use PausePoint::{AfterTriggerCheck, BeforeInstallLock};
    let cluster = TestCluster::start();
    let mut wrong = Vec::new();
    for (source, work, point) in [
        (Source::Plain, Work::None, AfterTriggerCheck),
        (Source::Plain, Work::NewColumn, BeforeInstallLock),
        (Source::Tree(3), Work::NewLeaf, AfterTriggerCheck),
        (Source::Tree(3), Work::NewLeaf, BeforeInstallLock),
        (Source::Tree(LARGE), Work::NewLeaf, BeforeInstallLock),
    ] {
        for swap in swaps() {
            let mut lab = Lab::new(&cluster, source, work).await;
            lab.give(work).await;
            lab.pass_frozen_at(point, &swap.sql).await;
            capture_pass(&mut lab.raw, &lab.db.pool).await;
            // A swap may pause them for what the copy is, before its capture
            // is compared.
            let statuses = lab.statuses().await;
            if statuses
                .split(' ')
                .any(|reader| !reader.ends_with(":paused"))
            {
                wrong.push(format!(
                    "{source:?}, {work:?}, {point:?}, {}: {statuses}",
                    swap.name
                ));
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// No window to hit: an application transaction that turns the triggers off,
/// writes and turns them on again is open when the pass checks and plans,
/// and the install waits for it to commit.
#[tokio::test]
async fn a_transaction_the_install_waits_for_pauses() {
    let cluster = TestCluster::start();
    let mut wrong = Vec::new();
    for (source, rel) in [
        (Source::Tree(3), "t_l1"),
        (Source::Tree(3), "t"),
        (Source::Tree(LARGE), "t"),
    ] {
        let mut lab = Lab::new(&cluster, source, Work::NewLeaf).await;
        lab.give(Work::NewLeaf).await;
        run(
            &lab.app,
            &format!(
                "begin; alter table public.{rel} disable trigger all; \
                 update public.{rel} set b = b + 100 where g = 1 and id < 30; \
                 alter table public.{rel} enable trigger all"
            ),
        )
        .await;
        let (gate, pass) = lab.freeze(PausePoint::BeforeInstallLock).await;
        thaw(&gate).await;
        let waiting = Instant::now() + Duration::from_secs(10);
        while lab
            .count("select count(*) from pg_locks where not granted and mode = 'ShareRowExclusiveLock'")
            .await
            == 0
        {
            assert!(Instant::now() < waiting, "the install never waited");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        run(&lab.app, "commit").await;
        pass.await.expect("the pass");
        if !lab.paused().await {
            wrong.push(format!("{source:?}, {rel}: {}", lab.statuses().await));
            continue;
        }
        lab.resume_all().await;
        if let Err(what) = lab.live_and_exact().await {
            wrong.push(format!("{source:?}, {rel}, resumed: {what}"));
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// `migrate` refreshes only an older release's functions: one replaced by
/// hand is left for the next pass to pause on.
#[tokio::test]
async fn a_function_replaced_before_a_migrate_pauses() {
    let cluster = TestCluster::start();
    for source in [Source::Plain, Source::Tree(3)] {
        let mut lab = Lab::new(&cluster, source, Work::None).await;
        run(&lab.app, &functions_replaced().sql).await;
        lab.migrate().await;
        capture_pass(&mut lab.raw, &lab.db.pool).await;
        assert!(lab.paused().await, "{source:?}: {}", lab.statuses().await);
    }
}

/// A `RESUME` keeps the table's trigger record while another reader applies
/// its changes. Forgotten, a change made before the next pass has nothing to
/// be judged by, and is lost for that reader.
#[tokio::test]
async fn a_change_right_after_another_readers_resume_pauses() {
    let cluster = TestCluster::start();
    let mut wrong = Vec::new();
    for (source, rel) in [(Source::Plain, "t"), (Source::Tree(3), "t_l1")] {
        for change in changes(&[rel]) {
            // `later` pauses for the loss of its own column.
            let mut lab = Lab::new(&cluster, source, Work::DroppedReader).await;
            run(&lab.app, "alter table public.t drop column c").await;
            for _ in 0..2 {
                reconcile_pass(&mut lab.raw, &lab.db.pool).await;
                settle(&lab.db.pool, &mut lab.raw).await;
            }
            let statuses = lab.statuses().await;
            assert!(
                statuses.contains("s:live") && statuses.contains("later:paused"),
                "{statuses}"
            );
            run(&lab.app, "alter table public.t add column c integer").await;
            lab.apply("RESUME TRANSFORM later").await;
            run(&lab.app, &change.sql).await;
            capture_pass(&mut lab.raw, &lab.db.pool).await;
            if !lab.paused().await {
                let statuses = lab.statuses().await;
                wrong.push(format!("{source:?}, {}: {statuses}", change.name));
                continue;
            }
            lab.resume_all().await;
            if let Err(what) = lab.live_and_exact().await {
                wrong.push(format!("{source:?}, {}, resumed: {what}", change.name));
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// After a `pg_upgrade` no record applies. Capture that isn't as Trellis left
/// it is installed again and the readers rebuilt. Triggers put back by name
/// can't be told apart
/// (`docs/known-correctness-gaps.md#capture-disrupted-and-restored-between-two-passes`).
#[tokio::test]
async fn a_change_before_the_first_pass_after_a_pg_upgrade_rebuilds() {
    let cluster = TestCluster::start();
    for change in changes(&["t"]).into_iter().filter(|c| !c.restored) {
        let mut lab = Lab::new(&cluster, Source::Plain, Work::None).await;
        lab.age_record().await;
        run(&lab.app, &change.sql).await;
        let after = lab.live_and_exact().await;
        assert_eq!(after, Ok(()), "{}", change.name);
    }
}

impl Lab {
    async fn migrate(&self) {
        let config = trellis::config::Config::from_dsn(self.db.dsn().to_string()).expect("a dsn");
        trellis::migrate::migrate(&config).await.expect("migrate");
    }

    /// Makes the trigger and partition records another cluster's, as
    /// `pg_upgrade` does.
    async fn age_record(&self) {
        run(
            &self.app,
            "update capture_triggers set system_identifier = '1'; \
             update partition_sources set system_identifier = '1'",
        )
        .await;
    }

    /// Gives `t`'s capture functions the text an older release might have
    /// left: another source, which their comments hash.
    async fn age_functions(&self) {
        let functions = self
            .raw
            .query(
                "select p.oid::regprocedure::text, pg_get_functiondef(p.oid), p.prosrc, \
                        obj_description(p.oid, 'pg_proc') \
                 from pg_proc p where p.proname ~ '^cap_[a-z_]+_t_[0-9a-f]+$'",
                &[],
            )
            .await
            .expect("t's capture functions");
        assert_eq!(functions.len(), 5);
        for row in functions {
            let (f, def, source, comment): (String, String, String, String) =
                (row.get(0), row.get(1), row.get(2), row.get(3));
            let old = format!("{source}\n-- an older release\n");
            let hash = trellis::capture::sql::body_hash(&old);
            let (head, _) = comment.rsplit_once(",\"body\":").expect("a body hash");
            run(&self.app, &def.replace(&source, &old)).await;
            run(
                &self.app,
                &format!("comment on function {f} is '{head},\"body\":\"{hash}\"}}'"),
            )
            .await;
        }
    }

    async fn aged_functions(&self) -> i64 {
        self.count("select count(*) from pg_proc where prosrc like '%-- an older release%'")
            .await
    }
}

// What must still install, and pause nobody.

/// Routine work on any table.
fn routine() -> Vec<Change> {
    vec![
        Change::new("nothing", "select 1"),
        Change::new("an index", "create index on public.t (b)"),
        Change::new("a grant", "grant select on public.t to public"),
        Change::new(
            "an unread column",
            "alter table public.t add column extra integer",
        ),
        Change::new(
            "renamed and back",
            "begin; alter table public.t rename to t_away; \
             alter table public.t_away rename to t; commit",
        ),
        Change::new(
            "the application's own trigger",
            "create function public.noop() returns trigger language plpgsql \
               as $f$ begin return null; end $f$; \
             create trigger app after insert on public.t \
               for each statement execute function public.noop(); \
             alter table public.t disable trigger app; \
             alter table public.t enable trigger app",
        ),
        Change::new("writes", writes("t")),
        Change::new("a truncate", "truncate public.t"),
    ]
}

/// Partition maintenance on a tree of `leaves` leaves that just got another.
fn maintenance(leaves: usize) -> Vec<Change> {
    let another = leaves + 1;
    vec![
        Change::new("another new leaf", new_leaf(another)),
        Change::new(
            "a new leaf, written",
            format!(
                "{} insert into public.t values (950, {another}, 1, 1)",
                new_leaf(another)
            ),
        ),
        Change::new(
            "a leaf attached",
            format!(
                "create table public.more (like public.t including all); \
                 insert into public.more values (950, {another}, 1, 1); \
                 alter table public.t attach partition public.more for values in ({another})"
            ),
        ),
        Change::new(
            "a leaf detached",
            "alter table public.t detach partition public.t_l1",
        ),
        Change::new("a leaf dropped", "drop table public.t_l1"),
        Change::new(
            "a leaf detached and attached again",
            "alter table public.t detach partition public.t_l1; \
             update public.t_l1 set b = b + 1; \
             alter table public.t attach partition public.t_l1 for values in (1)",
        ),
        Change::new(
            "a leaf swapped for a rebuilt copy",
            "begin; create table public.copy (like public.t_l1 including all); \
             insert into public.copy select * from public.t_l1; \
             alter table public.t detach partition public.t_l1; \
             alter table public.t_l1 rename to t_l1_old; \
             alter table public.copy rename to t_l1; \
             alter table public.t attach partition public.t_l1 for values in (1); commit",
        ),
        Change::new(
            "the new leaf dropped",
            format!("drop table public.t_l{leaves}"),
        ),
    ]
}

/// Each of `cases`, done while a pass is frozen at `point`, pauses nobody
/// and loses nothing.
async fn each_is_undisturbed(source: Source, work: Work, point: PausePoint, cases: Vec<Change>) {
    let cluster = TestCluster::start();
    let mut wrong = Vec::new();
    for case in cases {
        let mut lab = Lab::new(&cluster, source, work).await;
        lab.give(work).await;
        lab.pass_frozen_at(point, &case.sql).await;
        if let Err(what) = lab.live_and_exact().await {
            wrong.push(format!("{}: {what}", case.name));
        }
    }
    assert!(wrong.is_empty(), "{source:?}, {work:?}: {wrong:#?}");
}

#[tokio::test]
async fn routine_work_before_a_trees_install_pauses_nobody() {
    let point = PausePoint::BeforeInstallLock;
    let any = [routine(), maintenance(3)].concat();
    each_is_undisturbed(Source::Tree(3), Work::NewLeaf, point, any).await;
    for (leaves, work) in [(3, Work::NewLeafAndColumn), (LARGE, Work::NewLeaf)] {
        each_is_undisturbed(Source::Tree(leaves), work, point, maintenance(leaves)).await;
    }
}

#[tokio::test]
async fn routine_work_before_a_widen_or_a_narrow_pauses_nobody() {
    for work in [Work::NewColumn, Work::DroppedReader] {
        each_is_undisturbed(
            Source::Plain,
            work,
            PausePoint::BeforeInstallLock,
            routine(),
        )
        .await;
    }
}

/// An install re-creates the triggers and records them in one transaction.
/// `detect_capture_disruptions` runs beside the worker, so one can land after
/// it read the record and before it reads the triggers.
#[tokio::test]
async fn detecting_disruptions_beside_an_install_pauses_nobody() {
    let cluster = TestCluster::start();
    let mut lab = Lab::new(&cluster, Source::Tree(3), Work::NewLeaf).await;
    lab.give(Work::NewLeaf).await;
    let gate = connect(lab.db.dsn()).await;
    gate.execute("select pg_advisory_lock($1)", &[&LOCK])
        .await
        .expect("hold the pause");
    let scope = PauseScope::new();
    let reached = scope.arm(PausePoint::BeforeLiveTriggerRead, "public.t", LOCK);
    let trellis = definer(lab.db.dsn()).await;
    let detecting = tokio::spawn(with_scope(scope, async move {
        trellis.detect_capture_disruptions().await
    }));
    reached.await.expect("it reads the record, then waits");
    capture_pass(&mut lab.raw, &lab.db.pool).await;
    thaw(&gate).await;
    let found = detecting.await.expect("detecting").expect("detect");
    assert_eq!(found, Vec::<String>::new(), "{}", lab.statuses().await);
    assert_eq!(lab.live_and_exact().await, Ok(()));
}

/// Functions an older release left are its own, beside any work and whether
/// or not a `migrate` refreshes them under the frozen pass.
#[tokio::test]
async fn an_older_releases_functions_pause_nobody() {
    let cluster = TestCluster::start();
    for (source, work) in [
        (Source::Plain, Work::NewColumn),
        (Source::Plain, Work::DroppedReader),
        (Source::Tree(3), Work::NewLeaf),
        (Source::Tree(3), Work::NewLeafAndColumn),
    ] {
        for (migrates, upgraded) in [(false, false), (true, false), (false, true)] {
            let name = format!("{source:?}, {work:?}, migrate {migrates}, pg_upgrade {upgraded}");
            let mut lab = Lab::new(&cluster, source, work).await;
            lab.age_functions().await;
            if upgraded {
                lab.age_record().await;
            }
            lab.give(work).await;
            if migrates {
                let (gate, pass) = lab.freeze(PausePoint::BeforeInstallLock).await;
                lab.migrate().await;
                thaw(&gate).await;
                pass.await.expect("the pass");
            }
            assert_eq!(lab.live_and_exact().await, Ok(()), "{name}");
            assert_eq!(lab.aged_functions().await, 0, "{name}");
        }
    }
}

/// A capture function whose comment records no hash can't be judged. The
/// pass's check passes over it, so the comparison under the lock has to as
/// well, or every pass would roll the same widen back.
#[tokio::test]
async fn functions_with_no_recorded_hash_still_widen_and_narrow() {
    let cluster = TestCluster::start();
    for (source, work) in [
        (Source::Plain, Work::NewColumn),
        (Source::Plain, Work::DroppedReader),
        (Source::Tree(3), Work::NewColumn),
        (Source::Tree(3), Work::NewLeafAndColumn),
    ] {
        let mut lab = Lab::new(&cluster, source, work).await;
        run(
            &lab.app,
            "do $$ declare f record; begin \
             for f in select p.oid::regprocedure::text as name, \
                             obj_description(p.oid, 'pg_proc') as comment \
                      from pg_proc p where p.proname ~ '^cap_[a-z_]+_t_[0-9a-f]+$' loop \
               execute format('comment on function %s is %L', f.name, \
                   regexp_replace(f.comment, ',\"body\":\"[^\"]*\"', '')); \
             end loop; end $$",
        )
        .await;
        lab.give(work).await;
        assert_eq!(lab.live_and_exact().await, Ok(()), "{source:?}, {work:?}");
    }
}
