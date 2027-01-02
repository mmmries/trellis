//! Statements shared by the 1-1 side ledger (`super::one_to_one_ledger`) and
//! the writers around it: the plan settings every entry-keyed statement runs
//! under, the entry lock, ADR-0002 I2's apply predicate, the snapshot an
//! absolute write in a page stores as its basis, the build-start check a page
//! makes, and a truncate's clear and the raise of its floor. The group-basis
//! writers share the last four.

use tokio_postgres::Transaction;
use tokio_postgres::types::PgLsn;

use crate::defs::ledger as schema;
use crate::pool::quote_ident;

/// ADR-0002 I2 as SQL over the ledger entry `l`, the batch row `v` (its
/// `lsn` and `txid`) and the target's truncate floor `fl`: whether an Apply
/// changes the entry.
pub(super) fn apply_predicate() -> String {
    apply_predicate_without(false, false)
}

/// [`apply_predicate`] without its visibility clause (`no_visibility`) or its
/// applied-position clause (`no_position`): the 1-1 `JOIN` plants
/// `join1_lsn_only` and `join1_vis_only`, which each keep only one of ADR-0002's
/// two checks.
pub(super) fn apply_predicate_without(no_visibility: bool, no_position: bool) -> String {
    let basis = quote_ident(schema::BASIS_COLUMN);
    let applied = quote_ident(schema::APPLIED_LSN_COLUMN);
    let visibility = if no_visibility {
        "true".to_string()
    } else {
        format!("(l.{basis} is null or not pg_visible_in_snapshot(v.__txid, l.{basis}))")
    };
    let position = if no_position {
        "true".to_string()
    } else {
        format!("(l.{applied} is null or v.__lsn > l.{applied})")
    };
    format!(
        "{visibility} and {position} \
         and not exists (select 1 from fl where v.__lsn <= fl.floor)"
    )
}

/// `pg_current_snapshot()` with the current transaction's xid, if it has one
/// and the snapshot sees it, added to `xip` (and `xmin` lowered to it if need
/// be): the snapshot as a concurrent reader would take it. The basis of a
/// page's absolute write whose read came before the page's own change to the
/// source.
///
/// Postgres never lists the current xid as in progress, so its own snapshot
/// counts it as seen once a later transaction has completed, and not before,
/// whatever the read saw. `pg_snapshot`'s text form requires `xip` sorted,
/// `xmin <= xip < xmax`.
pub(super) const SNAPSHOT_WITHOUT_OWN_XACT_SQL: &str = "(select case \
       when x is null or not pg_catalog.pg_visible_in_snapshot(x, s) then s \
       else (least(pg_catalog.pg_snapshot_xmin(s), x)::text || ':' \
         || pg_catalog.pg_snapshot_xmax(s)::text || ':' \
         || (select pg_catalog.string_agg(v::text, ',' order by v) \
             from (select pg_catalog.pg_snapshot_xip(s) as v union select x) u) \
         )::pg_catalog.pg_snapshot end \
     from (select pg_catalog.pg_current_snapshot() as s, \
                  pg_catalog.pg_current_xact_id_if_assigned() as x) c)";

/// `pg_current_snapshot()` with the current transaction's xid, if it has one
/// and the snapshot doesn't see it, counted as seen: the basis of a page's
/// absolute write whose read came after the page's own change to the source.
///
/// An xid the snapshot doesn't see is at or past `xmax`, which moves just past
/// it. Every xid from the old `xmax` up to it was assigned earlier and had not
/// completed, so each joins `xip`. `xmax` then no longer says when the
/// snapshot was taken, so a ledger's entries, which a rebuild's sweep orders
/// by it (`super::one_to_one_ledger::stale_entries`), must not store this one.
pub(super) const SNAPSHOT_WITH_OWN_XACT_SQL: &str = "(select case \
       when x is null or pg_catalog.pg_visible_in_snapshot(x, s) then s \
       else (pg_catalog.pg_snapshot_xmin(s)::text || ':' || (x::text::bigint + 1)::text || ':' \
         || coalesce((select pg_catalog.string_agg(v::text, ',' order by v) \
             from (select pg_catalog.pg_snapshot_xip(s)::text::bigint as v \
                   union select pg_catalog.generate_series( \
                       pg_catalog.pg_snapshot_xmax(s)::text::bigint, x::text::bigint - 1)) u), '') \
         )::pg_catalog.pg_snapshot end \
     from (select pg_catalog.pg_current_snapshot() as s, \
                  pg_catalog.pg_current_xact_id_if_assigned() as x) c)";

/// A source `TRUNCATE` as its page applies it: its ring `lsn`, which the
/// target's floor rises to, and its transaction, which decides what the clear
/// removes ([`clear_read_before`]). Ordered by `lsn`. Of two truncates of one
/// table the later stands for both: it waited for the earlier's lock, so a
/// snapshot that sees it sees the earlier too.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct TruncatePoint {
    pub(crate) lsn: PgLsn,
    pub(crate) txid: String,
}

/// Whether other writers may hold rows of the table a truncate's clear works
/// on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ClearLock {
    /// They may: the clear takes the table's `ACCESS EXCLUSIVE` first, so a
    /// build still open commits, and is read, before anything is removed.
    Table,
    /// They can't: the caller holds a `JOIN`'s lock row `FOR UPDATE`. A
    /// reader that waits for that row may hold the table's `ACCESS SHARE`,
    /// so a table lock here would close a cycle with it.
    LockRow,
}

/// ADR-0002 I2 for a truncate: removes from `table` (a ledger or a hidden
/// table, quoted and qualified) every row whose basis doesn't see `at`'s
/// transaction, a row with no basis included. Returns whether any row stays.
///
/// A row whose basis sees the truncate comes from a read of the source after
/// it. `TRUNCATE` holds the source exclusively to its commit, so that read
/// also saw every change before it: the row holds nothing the truncate
/// removed, and may hold what the ring doesn't carry.
pub(crate) async fn clear_read_before(
    txn: &Transaction<'_>,
    table: &str,
    at: &TruncatePoint,
    lock: ClearLock,
) -> Result<bool, tokio_postgres::Error> {
    if lock == ClearLock::Table {
        txn.batch_execute(&format!("lock table {table} in access exclusive mode"))
            .await?;
    }
    let sees = format!(
        "pg_catalog.pg_visible_in_snapshot($1::text::xid8, {})",
        quote_ident(schema::BASIS_COLUMN)
    );
    let stays: bool = txn
        .query_one(
            &format!("select exists (select from {table} where {sees})"),
            &[&at.txid],
        )
        .await?
        .get(0);
    if !stays && lock == ClearLock::Table {
        txn.batch_execute(&format!("truncate {table}")).await?;
    } else {
        txn.execute(
            &format!("delete from {table} where {sees} is not true"),
            &[&at.txid],
        )
        .await?;
    }
    Ok(stays)
}

/// The plan settings of a statement that reads or writes a ledger by its
/// entries' keys: no sequential scan, so the ledger is reached
/// through its key's index, and the statement costs the keys it is given
/// rather than the ledger's size. [`ENTRY_PLAN_RESET`] puts them back after
/// the statement. They pin the entry lock ([`lock_statement`]) and a 1-1
/// page's entry update (`super::one_to_one_ledger::update_entries`). They also
/// pin the keyset reads of a source or target by a batch's keys, and the 1-1
/// apply's pre-locks and single-column delete (`super::keyset`), which a
/// table's lagging statistics price the same way.
///
/// Left to itself, the planner reads the whole ledger for a page's few
/// thousand keys whenever it prices that cheaper, which it does while a
/// fast-growing ledger has no statistics yet, or ones from when it was
/// small: the lock as a sequential scan and a sort, and the entry update as
/// a hash join of the page's records to a sequential scan of the ledger.
///
/// The setting alone isn't enough for a join: with sequential scans off,
/// the planner hashes a scan of the ledger's whole key index instead. So
/// each statement that joins the ledger to its keys also restricts the
/// ledger to them (`l.key = any(<keys>)`), which bounds the ledger's side of
/// whatever join the planner picks. Hash and merge joins stay on: the
/// statements also join their CTEs to each other, where a nested loop would
/// be quadratic in the page. A bitmap scan of the key's index is fine: it
/// reads only the keys too.
pub(super) const ENTRY_PLAN_SETTINGS: &str = "set local enable_seqscan = off";

/// Undoes [`ENTRY_PLAN_SETTINGS`] for the rest of the transaction.
pub(super) const ENTRY_PLAN_RESET: &str = "set local enable_seqscan to default";

/// Runs `sql` under [`ENTRY_PLAN_SETTINGS`], and puts the settings back
/// after it: the one place a page's (and a build chunk's) ledger statements
/// keyed by entry run, and the plan their `explain` tests read. An error
/// leaves the settings on, but it also aborts `txn`, and a `set local` ends
/// with the transaction.
pub(crate) async fn query_by_entry_key(
    txn: &Transaction<'_>,
    sql: &str,
    params: &[&(dyn tokio_postgres::types::ToSql + Sync)],
) -> Result<Vec<tokio_postgres::Row>, tokio_postgres::Error> {
    txn.batch_execute(ENTRY_PLAN_SETTINGS).await?;
    let rows = txn.query(sql, params).await?;
    txn.batch_execute(ENTRY_PLAN_RESET).await?;
    Ok(rows)
}

/// The entry lock's `select … for update` on the ledger `ledger` (quoted,
/// qualified): every entry of the keys `$1` (`text[]`), in key order (I5).
/// One row per entry locked. Shared with the 1-1 ledger
/// (`super::one_to_one_ledger::lock_entries`).
pub(super) fn lock_statement(ledger: &str) -> String {
    let key = quote_ident(schema::KEY_COLUMN);
    format!("select 1 from {ledger} where {key} = any($1::text[]) order by {key} for update")
}

/// Whether a page whose lowest segment is `first_seg` may hold a change
/// committed before `ledger`'s definition's Re-derive build started. Such a
/// page re-derives every key it holds for the target rather than applying
/// their changes (`super::apply`'s `settle_one_to_one_target`).
///
/// It predates iff the start's `build_xid` is not visible in `S_{first-1}`,
/// the fence below the page's oldest batch, or there is no such fence. A
/// start an older release recorded has no `build_xid`; then the page
/// predates iff `first_seg` is at or below its `build_seg`. A definition
/// with neither, or none at all, doesn't predate.
///
/// Order-free: the answer depends only on a committed start and a sealed
/// fence. It relies on every page reading its applying definitions after
/// it claims (`super::apply`'s `drain_segments`).
pub(crate) async fn page_may_predate_build(
    txn: &Transaction<'_>,
    ledger: &super::one_to_one_ledger::LedgerRef,
    first_seg: i64,
) -> Result<bool, tokio_postgres::Error> {
    let params: [&(dyn tokio_postgres::types::ToSql + Sync); 2] =
        [&ledger.owner_target, &first_seg];
    let row = txn.query_opt(&predate_sql("$2::int8 - 1"), &params).await?;
    let predates = row.is_some_and(|row| row.get(0));
    // Planted bugs: the test reads the newest fence instead
    // (`predate_newest_fence`), or no page predates (`predate_never`). See
    // `crate::plant`.
    #[cfg(any(test, feature = "test-util"))]
    if crate::plant::visit(crate::plant::Plant::PredateNewestFence) {
        let newest = "(select seg_seq from segments where fence_snapshot is not null \
                       order by seg_seq desc limit 1)";
        let row = txn.query_opt(&predate_sql(newest), &params).await?;
        let planted = row.is_some_and(|row| row.get(0));
        if crate::plant::fires(crate::plant::Plant::PredateNewestFence, planted != predates) {
            return Ok(planted);
        }
    }
    #[cfg(any(test, feature = "test-util"))]
    if crate::plant::fires(crate::plant::Plant::PredateNever, predates) {
        return Ok(false);
    }
    Ok(predates)
}

/// [`page_may_predate_build`]'s statement, testing the start against the
/// fence of the segment `fence_seg` names: the definition is target `$1`,
/// the page's oldest batch `$2`.
fn predate_sql(fence_seg: &str) -> String {
    format!(
        "select case when d.build_xid is not null \
                     then coalesce(not pg_visible_in_snapshot(d.build_xid, \
                             (select s.fence_snapshot from segments s \
                              where s.seg_seq = {fence_seg})), true) \
                     else coalesce($2::int8 <= d.build_seg, false) end \
         from transform_definitions d where d.target_table = $1"
    )
}

/// Raises the truncate floor `key` names (a `ledger_truncate_floor` key) to
/// `lsn`, if it is below it. A change at or below the floor is refused: the
/// 1-1 ledger's entry writes (`super::one_to_one_ledger`) and a group-basis
/// table's apply of a staged side (`super::group_basis::GroupTargetPlan`)
/// read it. A 1-1 ledger raises its floor through
/// `super::one_to_one_ledger::raise_floor`, a group-basis table directly.
pub(crate) async fn raise_truncate_floor(
    txn: &Transaction<'_>,
    key: &str,
    lsn: PgLsn,
) -> Result<(), tokio_postgres::Error> {
    txn.execute(
        "insert into ledger_truncate_floor (target_table, floor) values ($1, $2) \
         on conflict (target_table) do update \
         set floor = greatest(ledger_truncate_floor.floor, excluded.floor)",
        &[&key, &lsn],
    )
    .await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// ADR-0002 I2 evaluated by Postgres: whether an Apply of a change
    /// (`txid`, `lsn`) changes an entry (`basis`, `applied_lsn`) under the
    /// truncate `floor`.
    async fn applies(
        client: &tokio_postgres::Client,
        basis: Option<&str>,
        applied_lsn: Option<&str>,
        (txid, lsn): (&str, &str),
        floor: Option<&str>,
    ) -> bool {
        client
            .query_one(
                &format!(
                    "with l as (select $1::text::pg_snapshot as \"__basis\", \
                                       $2::text::pg_lsn as \"__applied_lsn\"), \
                          v as (select $3::text::xid8 as __txid, $4::text::pg_lsn as __lsn), \
                          fl as (select $5::text::pg_lsn as floor where $5::text is not null) \
                     select {} from l, v",
                    apply_predicate()
                ),
                &[&basis, &applied_lsn, &txid, &lsn, &floor],
            )
            .await
            .expect("evaluate the apply predicate")
            .get(0)
    }

    #[tokio::test]
    async fn the_apply_predicate_skips_what_the_basis_saw_older_lsns_and_the_truncated() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let (client, connection) = tokio_postgres::connect(db.dsn(), tokio_postgres::NoTls)
            .await
            .expect("connect");
        tokio::spawn(connection);
        let c = &client;
        // A basis taken with 102 in flight: 99 and 103 had committed, 106
        // hadn't started.
        let basis = Some("100:105:102");
        let change = |txid| (txid, "0/200");

        // A never-applied entry (a placeholder) takes any change.
        assert!(applies(c, None, None, change("99"), None).await);
        // Visible in the basis: the read already counted it.
        assert!(!applies(c, basis, None, change("99"), None).await);
        assert!(!applies(c, basis, None, change("103"), None).await);
        // In flight when the basis was taken (`xip`), or after it: applied.
        assert!(applies(c, basis, None, change("102"), None).await);
        assert!(applies(c, basis, None, change("106"), None).await);
        // `applied_lsn`: only a strictly newer change applies.
        assert!(!applies(c, None, Some("0/200"), change("106"), None).await);
        assert!(!applies(c, None, Some("0/300"), change("106"), None).await);
        assert!(applies(c, None, Some("0/100"), change("106"), None).await);
        // The truncate floor: a change at or below it predates the truncate.
        assert!(!applies(c, None, None, change("106"), Some("0/200")).await);
        assert!(applies(c, None, None, change("106"), Some("0/1FF")).await);
    }

    #[test]
    fn the_apply_predicate_is_visibility_then_lsn_then_the_floor() {
        assert_eq!(
            apply_predicate(),
            r#"(l."__basis" is null or not pg_visible_in_snapshot(v.__txid, l."__basis")) and (l."__applied_lsn" is null or v.__lsn > l."__applied_lsn") and not exists (select 1 from fl where v.__lsn <= fl.floor)"#
        );
    }

    /// A truncate's clear keeps the rows whose basis sees the truncate, and
    /// only those: one with no basis, or whose basis was taken while the
    /// truncate was open or before it, goes.
    #[tokio::test]
    async fn a_truncates_clear_keeps_what_was_read_after_it() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let (mut client, connection) = tokio_postgres::connect(db.dsn(), tokio_postgres::NoTls)
            .await
            .expect("connect");
        tokio::spawn(connection);
        let at = TruncatePoint {
            lsn: PgLsn::from(0x200),
            txid: "102".to_string(),
        };
        for lock in [ClearLock::Table, ClearLock::LockRow] {
            let txn = crate::fence::begin(&mut client).await.expect("begin");
            txn.batch_execute(
                "create temp table entries (k text, \"__basis\" pg_snapshot) on commit drop; \
                 insert into entries values \
                     ('no basis', null), ('before', '100:100:'), ('open', '100:105:102'), \
                     ('after', '103:103:'), ('after, others open', '100:105:101')",
            )
            .await
            .expect("entries");
            let left = async || -> Vec<String> {
                txn.query("select k from entries order by k", &[])
                    .await
                    .expect("read the entries")
                    .iter()
                    .map(|row| row.get(0))
                    .collect()
            };
            assert!(
                clear_read_before(&txn, "entries", &at, lock)
                    .await
                    .expect("clear")
            );
            assert_eq!(left().await, ["after", "after, others open"], "{lock:?}");
            let later = TruncatePoint {
                txid: "110".to_string(),
                ..at.clone()
            };
            assert!(
                !clear_read_before(&txn, "entries", &later, lock)
                    .await
                    .expect("clear")
            );
            assert!(left().await.is_empty(), "{lock:?}");
            txn.rollback().await.expect("rollback");
        }
    }

    /// #2193 rule 29: a page predates a build iff its start is not visible in
    /// `S_{first-1}`, the fence below its oldest batch, whatever `build_seg`
    /// says; a page with no such fence predates. Rule 30: a start with no
    /// `build_xid` (an older release's) is judged by `build_seg`.
    #[tokio::test]
    async fn a_page_predates_a_build_its_lower_fence_does_not_show() {
        use crate::staging::one_to_one_ledger::LedgerRef;

        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let (mut client, connection) = tokio_postgres::connect(db.dsn(), tokio_postgres::NoTls)
            .await
            .expect("connect");
        tokio::spawn(connection);
        // Fences around a start `x = 1000`: segment 41's was taken before it
        // committed (in flight), 42's before it began, 43's after its commit.
        client
            .batch_execute(&format!(
                "set search_path to {}, public; \
                 insert into source_table_versions (source_table, version) \
                 values ('public.src', 1); \
                 insert into transform_definitions \
                     (target_table, source_table, source_version, definition_text, \
                      build_seg, build_xid) \
                 values ('public.one', 'public.src', 1, 'n/a', 100, '1000'); \
                 insert into segments (seg_seq, ring_slot, state, fence_snapshot) values \
                     (41, 0, 'drained', '990:1001:1000'), \
                     (42, 1, 'drained', '990:995:'), \
                     (43, 2, 'drained', '1001:1001:')",
                crate::config::DEFAULT_SCHEMA
            ))
            .await
            .expect("a definition with a start, and fences");
        let one = LedgerRef::of_target("public.one");
        let txn = crate::fence::begin(&mut client).await.expect("begin");
        let predates = async |first_seg: i64| {
            page_may_predate_build(&txn, &one, first_seg)
                .await
                .expect("the predate test")
        };
        // `build_seg = 100` would call every one of these a predating page.
        assert!(predates(42).await, "in flight at S_41: predates");
        assert!(predates(43).await, "begun after S_42: predates");
        assert!(!predates(44).await, "committed before S_43: applies");
        assert!(predates(41).await, "no S_40: predates");
        txn.batch_execute("update transform_definitions set build_seg = 43")
            .await
            .expect("an earlier build_seg");
        assert!(!predates(44).await, "build_xid decides, not build_seg");
        txn.batch_execute("update transform_definitions set build_xid = null")
            .await
            .expect("an older release's start");
        assert!(predates(43).await, "at build_seg: predates");
        assert!(!predates(44).await, "above build_seg: applies");
        txn.batch_execute("update transform_definitions set build_seg = null")
            .await
            .expect("never started");
        assert!(!predates(1).await, "no start recorded: applies");
    }

    /// The build-start rule reads the definition's `build_seg` through the
    /// ledger's `owner_target`, whatever the ledger's own ident and floor key
    /// are: a hidden ledger answers for its definition's build.
    #[tokio::test]
    async fn the_build_start_rule_reads_the_owner_targets_build_for_a_hidden_ledger() {
        use crate::defs::join_one_to_one::HiddenTable;
        use crate::staging::one_to_one_ledger::LedgerRef;

        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let (client, connection) = tokio_postgres::connect(db.dsn(), tokio_postgres::NoTls)
            .await
            .expect("connect");
        tokio::spawn(connection);
        client
            .batch_execute(&format!(
                "set search_path to {}, public; \
                 insert into source_table_versions (source_table, version) \
                 values ('public.src', 1); \
                 insert into transform_definitions \
                     (target_table, source_table, source_version, definition_text, build_seg) \
                 values ('public.joined', 'public.src', 1, 'n/a', 5)",
                crate::config::DEFAULT_SCHEMA
            ))
            .await
            .expect("a definition with a build");
        let mut client = client;
        let txn = crate::fence::begin(&mut client).await.expect("begin");
        let hidden = LedgerRef::hidden("trellis", 1, HiddenTable::FromEntries, "public.joined");
        assert!(page_may_predate_build(&txn, &hidden, 5).await.unwrap());
        assert!(!page_may_predate_build(&txn, &hidden, 6).await.unwrap());
        let named_by_its_own_ident = LedgerRef {
            owner_target: hidden.ident.clone(),
            ..hidden
        };
        assert!(
            !page_may_predate_build(&txn, &named_by_its_own_ident, 5)
                .await
                .unwrap(),
            "looked up by a hidden name, no definition is found"
        );
    }

    /// Opens a transaction on `client` and assigns it an xid.
    async fn begin_with_xid(client: &tokio_postgres::Client) -> u64 {
        client.batch_execute("begin").await.expect("begin");
        text(client, "pg_current_xact_id()")
            .await
            .parse()
            .expect("an xid")
    }

    /// `expression`'s value on `client`, as text.
    async fn text(client: &tokio_postgres::Client, expression: &str) -> String {
        client
            .query_one(&format!("select ({expression})::text"), &[])
            .await
            .unwrap_or_else(|e| panic!("{expression}: {e}"))
            .get(0)
    }

    async fn commit(client: &tokio_postgres::Client) {
        client.batch_execute("commit").await.expect("commit");
    }

    /// Postgres's snapshot on `client`, then the one without its own
    /// transaction and the one with it.
    async fn snapshots(client: &tokio_postgres::Client) -> [String; 3] {
        [
            text(client, "pg_current_snapshot()").await,
            text(client, SNAPSHOT_WITHOUT_OWN_XACT_SQL).await,
            text(client, SNAPSHOT_WITH_OWN_XACT_SQL).await,
        ]
    }

    /// Which of `xids` `snapshot` sees.
    async fn sees(client: &tokio_postgres::Client, snapshot: &str, xids: &[u64]) -> Vec<u64> {
        let mut seen = Vec::new();
        for xid in xids {
            let visible =
                format!("pg_visible_in_snapshot('{xid}'::xid8, '{snapshot}'::pg_snapshot)");
            if text(client, &visible).await == "true" {
                seen.push(*xid);
            }
        }
        seen
    }

    /// Postgres never lists the current xid as in progress, so its snapshot
    /// counts it as seen once a later transaction has completed and not
    /// before. Each rewritten snapshot says one thing in both cases, and the
    /// same as Postgres's of every other transaction.
    #[tokio::test]
    async fn a_basis_counts_its_own_transaction_as_asked() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let [before, own, after, later] = [
            db.connect_raw().await,
            db.connect_raw().await,
            db.connect_raw().await,
            db.connect_raw().await,
        ];

        // No xid yet: nothing of its own to count.
        own.batch_execute("begin").await.expect("begin");
        let [raw, without, with] = snapshots(&own).await;
        assert_eq!([&without, &with], [&raw, &raw]);
        commit(&own).await;

        // Nothing else running, and nothing completed since: the own xid is
        // `xmax`.
        let o = begin_with_xid(&own).await;
        let [raw, without, with] = snapshots(&own).await;
        assert_eq!(raw, format!("{o}:{o}:"));
        assert_eq!(without, raw);
        assert_eq!(with, format!("{o}:{}:", o + 1));
        commit(&own).await;

        // The same, with running xids below and above the own one: the one
        // below joins `xip`, the one above stays past `xmax`.
        let b = begin_with_xid(&before).await;
        let o = begin_with_xid(&own).await;
        let a = begin_with_xid(&after).await;
        let [raw, without, with] = snapshots(&own).await;
        assert_eq!(raw, format!("{b}:{b}:"));
        assert_eq!(without, raw);
        assert_eq!(with, format!("{b}:{}:{b}", o + 1));
        assert_eq!(sees(&own, &without, &[b, o, a]).await, [0_u64; 0]);
        assert_eq!(sees(&own, &with, &[b, o, a]).await, [o]);

        // A later one completes: Postgres's now sees the own xid.
        let l = begin_with_xid(&later).await;
        commit(&later).await;
        let [raw, without, with] = snapshots(&own).await;
        assert_eq!(raw, format!("{b}:{}:{b},{a}", l + 1));
        assert_eq!(without, format!("{b}:{}:{b},{o},{a}", l + 1));
        assert_eq!(with, raw);
        assert_eq!(sees(&own, &without, &[b, o, a, l]).await, [l]);
        assert_eq!(sees(&own, &with, &[b, o, a, l]).await, [o, l]);

        // A running xid between `xmax` and the own one, with others listed
        // already: it joins them, in order.
        commit(&own).await;
        let g = begin_with_xid(&later).await;
        let o = begin_with_xid(&own).await;
        let [raw, without, with] = snapshots(&own).await;
        assert_eq!(raw, format!("{b}:{g}:{b},{a}"));
        assert_eq!(without, raw);
        assert_eq!(with, format!("{b}:{}:{b},{a},{g}", o + 1));
        assert_eq!(sees(&own, &with, &[b, a, l, g, o]).await, [l, o]);
        for c in [&before, &own, &after, &later] {
            commit(c).await;
        }

        // Nothing else running, and a later one completed.
        let o = begin_with_xid(&own).await;
        let l = begin_with_xid(&later).await;
        commit(&later).await;
        let [raw, without, with] = snapshots(&own).await;
        assert_eq!(without, format!("{o}:{}:{o}", l + 1));
        assert_eq!(with, raw);
        assert_eq!(sees(&own, &without, &[o, l]).await, [l]);
        assert_eq!(sees(&own, &with, &[o, l]).await, [o, l]);
        commit(&own).await;
    }
}
