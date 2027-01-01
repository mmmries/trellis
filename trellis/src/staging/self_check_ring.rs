//! The ring rows a 1-1, group-basis or `JOIN` target hasn't applied yet, as
//! `self_check` subtracts them. The rule is ADR-0013's
//! `docs/decisions/0013-self-check-production-recompute-audit.md#quiescence-distinguish-diverged-from-not-yet-caught-up`.
//!
//! - [`Ring::weighted_sql`]: the source as *weighted rows*, for a page of
//!   [`super::self_check_groups`] or [`super::self_check_joins`]: every
//!   current row at `+1`, each unapplied change's images at the opposite of
//!   their sign. Their aggregates are what the target has applied.
//! - [`Ring::one_to_one_ctes`]: for a 1-1 page ([`super::self_check`]), the
//!   row before each key's unapplied changes, which is what its target holds.
//! - [`Ring::uncertain_keys_sql`], [`Ring::uncertain_images_sql`] and
//!   [`Ring::global_sql`]: the unapplied rows that can't be subtracted, whose
//!   keys, groups or whole page fall back to the re-check.
//!
//! "Unapplied" is a ring row of the source that
//!
//! - no committed drain has applied ([`super::page::ring_row_pending_sql`],
//!   the drain's own predicate), or
//! - a page parked for a key the audited definition holds (its `poison_held`
//!   row's `origin_lsn` and later: once a key is held, every change to it
//!   parks until its release, which recomputes its groups).
//!
//! Of those, an image is subtracted only where its page would apply it
//! ([`Lands`]): above its hidden table's truncate floor, and not seen by the
//! basis of the group or cell it lands in.
//!
//! A slot is read only for the rows `S_P` doesn't show
//! ([`super::page::ring_pending_range_sql`]), through its `row_txid` index,
//! unless the definition holds keys of the source: their parked rows count
//! wherever they sit.
//!
//! Every image is read as the audited definition's columns of the source
//! ([`super::ImageColumns`]) and evaluated by the audit's own renderer, never
//! by the apply path's staging SQL.

use crate::defs::ddl::{self, PrimaryKeyColumn};
use crate::defs::ledger as ledger_schema;
use crate::pool::{quote_ident, quote_literal};

use super::ImageColumns;
use super::converge::per_ring_table;
use super::page::{
    PendingFence, pending_prefix_sql, phase_gap_row_sql, ring_pending_range_sql,
    ring_row_pending_sql,
};

/// SQL, over `poison_held` row `ph`: true when the ring may no longer hold
/// every row parked for the key, so its parked origin is as good as unknown.
/// That is when its origin is unknown (`NULL`), or when a slot may have
/// truncated a row of a batch at or after its first park (`seg_seq`).
/// Retirement doesn't wait for held keys (a key may be held indefinitely),
/// and the release re-derives the key from `poison_held`, not from those
/// rows. A first park pruned from the registry may have lost its slot too.
/// A build's park ([`super::quarantine::BUILD_PARK_SEG_SEQ`]) has no batch,
/// so no slot to lose.
///
/// A batch's rows are shown by no earlier fence, so each has a `row_txid` at
/// or above `xmin` of the fence before it; a retired lifetime truncated only
/// rows below its `rot_xid` (`retired_rot_xid`). A batch tagged with a slot
/// (an older release's) lost its rows once that slot was freed or reused.
const HELD_ORIGIN_UNKNOWN_SQL: &str = "\
    (ph.origin_lsn is null \
     or ph.seg_seq < (select min(s0.seg_seq) from segments s0) \
     or exists (select 1 from segments s0 join ring_slots k0 on k0.slot = s0.ring_slot \
                where s0.seg_seq >= ph.seg_seq \
                  and (k0.state = 'free' \
                       or exists (select 1 from segments y0 \
                                  where y0.ring_slot = s0.ring_slot \
                                    and y0.seg_seq > s0.seg_seq))) \
     or (ph.seg_seq < 9223372036854775807 \
         and exists (select 1 from ring_slots k1 \
                     where k1.retired_rot_xid > coalesce( \
                         (select pg_snapshot_xmin(s1.fence_snapshot) from segments s1 \
                          where s1.seg_seq < ph.seg_seq and s1.fence_snapshot is not null \
                          order by s1.seg_seq desc limit 1), '0'::xid8))))";
// The literal in `HELD_ORIGIN_UNKNOWN_SQL`'s last arm.
const _: () = assert!(super::quarantine::BUILD_PARK_SEG_SEQ == i64::MAX);

/// The weight column of [`Ring::weighted_sql`]'s rows.
pub(super) const WEIGHT: &str = "__trellis_w";

/// One source table's unapplied ring rows, for one audited definition.
pub(super) struct Ring<'a> {
    /// The source as the ring names it (`src_table`).
    pub(super) src_table: &'a str,
    /// The source, quoted and qualified.
    pub(super) source_row: String,
    /// The source's row identity, which a ring row's `key` encodes.
    pub(super) source_pk: &'a [PrimaryKeyColumn],
    /// The audited definition.
    pub(super) transform_id: i64,
    /// A prefix naming this source's CTEs, unique within the statement.
    pub(super) tag: &'a str,
    /// The source columns the audited definition reads and the source key,
    /// at their current types: what an image is read as, and what the
    /// weighted rows hold ([`super::ImageColumns`]).
    pub(super) columns: ImageColumns,
    /// `S_P`, read ahead of the statement ([`PendingFence`]).
    pub(super) fence: PendingFence,
}

/// Where a side of an unapplied change lands, for the page that would apply
/// it: the `ledger_truncate_floor` key above which it applies, and the
/// [`Basis`] that refuses it, if any.
pub(super) struct Lands<'a> {
    pub(super) floor_key: &'a str,
    pub(super) basis: Option<Basis<'a>>,
    /// More conditions a side must meet to apply, over its image read as
    /// `r` (` and …`, or empty): a joined row with a `NULL` join-key part
    /// applies to nothing.
    pub(super) filter: String,
    /// Whether the basis is probed in [`Ring::weighted_sql`], after the
    /// page's own conditions have kept only the images in its key range,
    /// rather than once per unapplied image in the CTEs. A page whose key
    /// range bounds its weighted rows wants it; one that reads every weighted
    /// row several times over (`JOIN`'s target part) doesn't.
    pub(super) late_probe: bool,
}

/// The hidden table (quoted, qualified) whose row's basis column refuses an
/// unapplied change, and its key columns, which carry the source columns'
/// names.
pub(super) struct Basis<'a> {
    pub(super) hidden: &'a str,
    /// The basis column: `__basis`, or a group's extremes' own `__xbasis`
    /// (`super::group_basis`'s "Extremes").
    pub(super) column: &'a str,
    pub(super) columns: &'a [String],
    /// For each of `columns`, the collation the change's column is read
    /// under to find the hidden row, `None` to read it as it is: a source
    /// column re-collated after define no longer has its hidden copy's
    /// collation, and equality of the two then has none (`recollated_pairs`
    /// in `super::self_check_keyset`). Empty for none.
    pub(super) collations: &'a [Option<String>],
}

impl Ring<'_> {
    /// The jsonb `image` read as the row `alias` of [`Self::columns`].
    pub(super) fn record(&self, image: &str, alias: &str) -> String {
        self.columns.sql(image, alias)
    }

    /// The names of the columns `source` (quoted, qualified) reads of an
    /// image, for [`ImageColumns::read`]: `reads` and the key.
    pub(super) fn image_names<'a>(
        reads: impl IntoIterator<Item = &'a String>,
        source_pk: &'a [PrimaryKeyColumn],
    ) -> Vec<&'a str> {
        reads
            .into_iter()
            .chain(source_pk.iter().map(|c| &c.name))
            .map(String::as_str)
            .collect()
    }

    /// The name of this source's CTE `what`.
    fn cte(&self, what: &str) -> String {
        format!("__{}_{what}", self.tag)
    }

    /// The CTEs this source contributes to a page's statement, each ending
    /// with `, ` so a caller writes them before its own: the unapplied rows,
    /// their signed images, and those images kept by `lands`. Names them by
    /// [`Self::tag`].
    pub(super) fn ctes(&self, lands: &Lands<'_>) -> String {
        format!(
            "{rows} as materialized ({rows_sql}), \
             {sides} as materialized ({sides_sql}), \
             {kept} as materialized ({kept_sql}), ",
            rows = self.cte("rows"),
            rows_sql = self.rows_sql(false),
            sides = self.cte("sides"),
            sides_sql = self.sides_sql(),
            kept = self.cte("kept"),
            kept_sql = self.kept_sql(lands),
        )
    }

    /// Every unapplied ring row of the source (the module doc), as
    /// `(__txid, __lsn, __key, __op, __o, __n, __x, __kind)`. `__kind` is
    /// `side` for a change whose images apply as deltas, `uncertain` for one
    /// that can't be subtracted but names its groups, and `global` for an op
    /// that touches every group. With `phase_gap`, also `__gap`: whether the
    /// row is a phase-gap row ([`phase_gap_row_sql`]).
    fn rows_sql(&self, phase_gap: bool) -> String {
        let src = quote_literal(self.src_table);
        let id = self.transform_id;
        let held_keys = format!(
            "exists (select 1 from poison_held hk \
                     where hk.transform_id = {id} and hk.src_table = {src})"
        );
        let arms = per_ring_table(" union all ", |slot, table| {
            let gap = if phase_gap {
                format!("{} as __gap, ", phase_gap_row_sql(slot, "r"))
            } else {
                String::new()
            };
            format!(
                "select r.row_txid as __txid, r.lsn as __lsn, r.key as __key, r.op as __op, \
                        r.old_image as __o, r.new_image as __n, r.transition_images as __x, {gap}\
                        case when r.op not in ('insert', 'update', 'delete', 'recompute') \
                                  then 'global' \
                             when r.op = 'recompute' or h.unknown then 'uncertain' \
                             when jsonb_typeof(r.transition_images) = 'object' then 'side' \
                             when (r.op = 'insert' or jsonb_typeof(r.old_image) = 'object') \
                              and (r.op = 'delete' or jsonb_typeof(r.new_image) = 'object') \
                                  then 'side' \
                             else 'uncertain' end as __kind \
                 from {table} r cross join pfx \
                 left join lateral ( \
                     select {unknown} as unknown, \
                            ph.origin_lsn is not null and r.origin_lsn >= ph.origin_lsn as parked \
                     from poison_held ph \
                     where ph.transform_id = {id} and ph.src_table = r.src_table \
                       and ph.key = r.key) h on true \
                 where r.src_table = {src} \
                   and {range} \
                   and (coalesce(h.unknown or h.parked, false) or {pending})",
                range = ring_pending_range_sql(slot, Some(&held_keys), &self.fence),
                pending = ring_row_pending_sql(slot, None),
                unknown = HELD_ORIGIN_UNKNOWN_SQL,
            )
        });
        let prefix = pending_prefix_sql();
        format!("with pfx as materialized ({prefix}) {arms}")
    }

    /// The CTEs a 1-1 page needs of this source (ending `, `): the unapplied
    /// rows, and `{tag}_pend`, `(__k, __i)`: for each key whose unapplied
    /// changes can all be subtracted, the row before them (JSON `null` for
    /// none). A 1-1 target holds that row, since it has applied every change
    /// of the key before them and none of them.
    /// A key with an unapplied row that can't be subtracted
    /// ([`Self::uncertain_keys_sql`]) isn't in it, and is compared against
    /// its live source row.
    ///
    /// The row before them is not always the earliest change's old image: a
    /// nested write (an application `AFTER` trigger rewriting the row its
    /// statement wrote) is captured before the statement, with the
    /// statement's never-committed value as its old image. So it is read off
    /// the changes' transition rows, which telescope (capture's "Every
    /// transition row counts once") within a transaction and across the
    /// key's transactions: the one old side no new side cancels is the row
    /// before them. When every side cancels, the key ended where it began,
    /// at its last change's live new image.
    ///
    /// A change the page that applies it would refuse (ADR-0002's I2, against
    /// the key's entry on `ledger`) never reaches the target, so it is no unapplied
    /// change here: one at or below the entry's `applied_lsn` (a later batch
    /// of the key drained first), one its `basis` saw (a Re-derive read the
    /// live row after it), and one at or below the target's truncate floor.
    /// The changes I2 refuses are always a prefix of a key's in `lsn` order,
    /// so the rest are the changes the target hasn't applied.
    ///
    /// That telescoping holds only while a transaction's rows of the key are
    /// applied together. An older release's two-phase seal can split one
    /// transaction across two batches (ADR-0002, "The seal fence under
    /// application writers"): with its first batch applied, its rows still
    /// unapplied no longer telescope to the row the target holds. Its rows in
    /// the later batch are phase-gap rows, so `__split` marks a key with an
    /// unapplied phase-gap row. The applied half can't be the test: retire
    /// may have truncated its slot.
    ///
    /// `__unledgered` says the key has no entry on `ledger` at all. Both
    /// flags are read by [`Self::uncertain_keys_sql`].
    pub(super) fn one_to_one_ctes(&self, ledger: &super::one_to_one_ledger::LedgerRef) -> String {
        let rows = self.cte("rows");
        let pend = self.cte("pend");
        let q = |c: &str| quote_ident(c);
        format!(
            "{rows} as materialized ({rows_sql}), \
             {pend} as materialized ( \
                 with s as ( \
                 select d.__key, d.__lsn, d.__gap, \
                        {old} as __old, {new} as __new, {live} as __live, \
                        l.{key_col} is null as __unledgered \
                 from {rows} d \
                 left join {ledger} l on l.{key_col} = d.__key \
                 where d.__kind = 'side' \
                   and d.__key not in (select __key from {rows} where __kind <> 'side') \
                   and d.__key not in (select ph.key from poison_held ph \
                                       where ph.transform_id = {id} and ph.src_table = {src} \
                                         and {unknown}) \
                   and (l.{basis} is null or not pg_visible_in_snapshot(d.__txid, l.{basis})) \
                   and (l.{applied} is null or d.__lsn > l.{applied}) \
                   and d.__lsn > coalesce( \
                       (select floor from ledger_truncate_floor where target_table = {floor}), \
                       '0/0'::pg_lsn)) \
                 select distinct on (__k) __k, __i, __unledgered, \
                        __k in (select __key from s where __gap) as __split from ( \
                     select __key as __k, __i, bool_or(__unledgered) as __unledgered, \
                            0 as __last, min(__lsn) filter (where __sgn < 0) as __at \
                     from (select __key, __lsn, __unledgered, -1 as __sgn, __old as __i from s \
                           union all \
                           select __key, __lsn, __unledgered, 1, __new from s) g \
                     group by __key, __i having sum(__sgn) < 0 \
                     union all \
                     (select distinct on (__key) __key, __live, __unledgered, 1, null::pg_lsn \
                      from s order by __key, __lsn desc)) f \
                 order by __k, __last, __at), ",
            old = image_or_null(
                "case when jsonb_typeof(d.__x) = 'object' then d.__x -> 'old' else d.__o end"
            ),
            new = image_or_null(
                "case when jsonb_typeof(d.__x) = 'object' then d.__x -> 'new' else d.__n end"
            ),
            live = image_or_null("d.__n"),
            rows_sql = self.rows_sql(true),
            id = self.transform_id,
            src = quote_literal(self.src_table),
            ledger = ledger.ident,
            key_col = q(ledger_schema::KEY_COLUMN),
            basis = q(ledger_schema::BASIS_COLUMN),
            applied = q(ledger_schema::APPLIED_LSN_COLUMN),
            floor = quote_literal(&ledger.floor_key),
            unknown = HELD_ORIGIN_UNKNOWN_SQL,
        )
    }

    /// The name of the CTE [`Self::one_to_one_ctes`] defines of the row
    /// before each key's unapplied changes.
    pub(super) fn pend_cte(&self) -> String {
        self.cte("pend")
    }

    /// The keys (`(__k)`) of a 1-1 page the comparison can't vouch for: those
    /// with an unapplied row that isn't subtractable, held keys whose parked
    /// origin is unknown, keys with an unapplied phase-gap row, whose
    /// transaction a seal may have split across two batches
    /// ([`Self::one_to_one_ctes`]'s `__split`), and keys with no ledger entry
    /// that had a row before their unapplied changes. Applying a change
    /// always leaves an entry (a delete its tombstone), so only a build makes
    /// the last kind: it read the source past a change still in the ring, and
    /// wrote no entry for a row that change had already changed or deleted.
    /// Until the change drains, that row is not what the target holds. In a
    /// statement with [`Self::one_to_one_ctes`]'s CTEs.
    pub(super) fn uncertain_keys_sql(&self) -> String {
        self.uncertain_keys_sql_where(None)
    }

    /// [`Self::uncertain_keys_sql`] for a 1-1 definition with a `WHERE`,
    /// `member` being its membership test over the source's bare column
    /// names. A failing row has no ledger entry either, and holds no target
    /// row: a key with no entry whose row before its unapplied changes is no
    /// member is one the target agrees with, so only a member row makes the
    /// key uncertain.
    pub(super) fn uncertain_keys_sql_where(&self, member: Option<&str>) -> String {
        let member = member
            .map(|member| {
                format!(
                    " and exists (select 1 from {} where {member})",
                    self.record("__i", "__m")
                )
            })
            .unwrap_or_default();
        format!(
            "select __key as __k from {rows} where __kind = 'uncertain' \
             union select ph.key from poison_held ph \
             where ph.transform_id = {id} and ph.src_table = {src} and {unknown} \
             union select __k from {pend} \
             where __unledgered and jsonb_typeof(__i) = 'object'{member} \
             union select __k from {pend} where __split",
            rows = self.cte("rows"),
            pend = self.cte("pend"),
            id = self.transform_id,
            src = quote_literal(self.src_table),
            unknown = HELD_ORIGIN_UNKNOWN_SQL,
        )
    }

    /// The signed images of the `side` rows: `(__txid, __lsn, __sgn, __i)`,
    /// a change's old image at `-1` and its new image at `+1` (or its
    /// transition images), as its page stages them.
    fn sides_sql(&self) -> String {
        let rows = self.cte("rows");
        format!(
            "select __txid, __lsn, __sgn, __i from ( \
                 select __txid, __lsn, -1 as __sgn, \
                        case when jsonb_typeof(__x) = 'object' then __x -> 'old' else __o end as __i \
                 from {rows} where __kind = 'side' \
                 union all \
                 select __txid, __lsn, 1, \
                        case when jsonb_typeof(__x) = 'object' then __x -> 'new' else __n end \
                 from {rows} where __kind = 'side') s \
             where jsonb_typeof(__i) = 'object'"
        )
    }

    /// The signed images above the truncate floor (`lands`): `(__txid,
    /// __sgn, __i)`. Unless [`Lands::late_probe`], also only those the page
    /// that applies them would apply: [`Lands::filter`] and the basis.
    fn kept_sql(&self, lands: &Lands<'_>) -> String {
        let floor = format!(
            "d.__lsn > coalesce( \
                 (select floor from ledger_truncate_floor where target_table = {}), \
                 '0/0'::pg_lsn)",
            quote_literal(lands.floor_key),
        );
        let sides = self.cte("sides");
        if lands.late_probe {
            return format!("select d.__txid, d.__sgn, d.__i from {sides} d where {floor}");
        }
        format!(
            "select d.__txid, d.__sgn, d.__i from {sides} d \
             cross join lateral {image} \
             where {floor}{basis}{filter}",
            image = self.record("d.__i", "r"),
            basis = unseen_by_basis(lands, "d", "r"),
            filter = lands.filter,
        )
    }

    /// The source's rows as the target has applied them: every current row
    /// at weight `+1` ([`WEIGHT`]) and each kept image at the opposite of its
    /// sign, as a derived table's body, its columns [`Self::columns`] after
    /// the weight. `lands` is what [`Self::ctes`] was given: under
    /// [`Lands::late_probe`], its filter and basis apply here, after any
    /// condition the page puts on these rows.
    pub(super) fn weighted_sql(&self, lands: &Lands<'_>) -> String {
        let late = if lands.late_probe {
            format!("{}{}", unseen_by_basis(lands, "k", "r"), lands.filter)
        } else {
            String::new()
        };
        format!(
            "(select 1 as {WEIGHT}, {s} from {src} s \
              union all \
              select -k.__sgn, {r} from {kept} k \
              cross join lateral {image} \
              where true{late})",
            s = self.columns.select("s"),
            r = self.columns.select("r"),
            src = self.source_row,
            image = self.record("k.__i", "r"),
            kept = self.cte("kept"),
        )
    }

    /// The images naming every group an unapplied row that can't be
    /// subtracted may touch (`(__i)`, each an object over the source's
    /// columns): its own images, the current row of its key, and the parked
    /// image and groups of a held key whose parked origin is unknown. Empty
    /// when there is no such row, without reading the source. The row is
    /// `s.*`: a bare `s` would be the source's column of that name, if it has
    /// one.
    pub(super) fn uncertain_images_sql(&self) -> String {
        let rows = self.cte("rows");
        let src = quote_literal(self.src_table);
        let id = self.transform_id;
        let held = format!(
            "poison_held ph \
             left join lateral unnest(ph.agg_groups) as g on true \
             where ph.transform_id = {id} and ph.src_table = {src} and {unknown}",
            unknown = HELD_ORIGIN_UNKNOWN_SQL,
        );
        format!(
            "select i as __i from {rows} \
             cross join lateral (values (__o), (__n), (__x -> 'old'), (__x -> 'new')) v(i) \
             where __kind = 'uncertain' and jsonb_typeof(i) = 'object' \
             union all \
             select ph.old_image from {held} and jsonb_typeof(ph.old_image) = 'object' \
             union all \
             select g::jsonb from {held} and g is not null \
             union all \
             select to_jsonb(s.*) from {source} s \
             where (exists (select 1 from {rows} where __kind = 'uncertain') \
                    or exists (select 1 from {held})) \
               and {key} in (select __key from {rows} where __kind = 'uncertain' \
                             union all select ph.key from {held})",
            source = self.source_row,
            key = ddl::pk_key_sql_expr(self.source_pk, Some("s")),
        )
    }

    /// True when the ring holds an unapplied op of the source that touches
    /// every group (the module doc).
    pub(super) fn global_sql(&self) -> String {
        format!(
            "exists (select 1 from {} where __kind = 'global')",
            self.cte("rows")
        )
    }

    /// True when the ring holds any unapplied row of the source, whether or
    /// not it can be subtracted, in a statement that has [`Self::one_to_one_ctes`]'s
    /// CTEs. For a check that cannot subtract (a transient state of a hand-off
    /// between two rows of the source) and so re-checks whenever the source
    /// has lag.
    pub(super) fn unapplied_sql(&self) -> String {
        format!("exists (select 1 from {})", self.cte("rows"))
    }

    /// True when any unapplied row can't be subtracted: [`Self::global_sql`],
    /// or any row of [`Self::uncertain_images_sql`]'s.
    pub(super) fn any_uncertain_sql(&self) -> String {
        format!(
            "exists (select 1 from {rows} where __kind <> 'side') \
             or exists (select 1 from poison_held ph where ph.transform_id = {id} \
                        and ph.src_table = {src} and {unknown})",
            rows = self.cte("rows"),
            id = self.transform_id,
            src = quote_literal(self.src_table),
            unknown = HELD_ORIGIN_UNKNOWN_SQL,
        )
    }
}

/// The jsonb `image`, or JSON `null` where it is no object (no row), so that
/// every "no row" side compares equal.
fn image_or_null(image: &str) -> String {
    format!("(case when jsonb_typeof({image}) = 'object' then {image} else 'null'::jsonb end)")
}

/// ` and …`: the change of the image `image` (a row of a CTE carrying its
/// `__txid`), read as `alias`, is unseen by the basis of the row
/// it lands in (`lands`), or empty when `lands` has no basis.
fn unseen_by_basis(lands: &Lands<'_>, image: &str, alias: &str) -> String {
    match &lands.basis {
        Some(basis) => format!(
            " and not coalesce(pg_visible_in_snapshot({image}.__txid, {}), false)",
            basis_probe(basis, alias)
        ),
        None => String::new(),
    }
}

/// The basis ([`Basis::column`]) of the row of `basis`'s hidden table whose key columns
/// equal `alias`'s, `NULL` matching `NULL`, or `NULL` when there is none.
/// Plain equality first, which the hidden table's key index serves (a
/// re-collated column of `alias` is read under its hidden copy's collation,
/// [`Basis::collations`]); only a key with a `NULL` part takes the second
/// lookup, which no index serves.
fn basis_probe(basis: &Basis<'_>, alias: &str) -> String {
    let Basis {
        hidden,
        column,
        columns,
        ..
    } = basis;
    if columns.is_empty() {
        return format!("(select x.{column} from {hidden} x limit 1)");
    }
    let read = |i: usize, c: &str| match basis.collations.get(i).and_then(Option::as_deref) {
        Some(collation) => format!("{alias}.{c} collate {collation}"),
        None => format!("{alias}.{c}"),
    };
    let equal: Vec<String> = columns
        .iter()
        .enumerate()
        .map(|(i, c)| {
            let c = quote_ident(c);
            format!("x.{c} = {}", read(i, &c))
        })
        .collect();
    let has_null: Vec<String> = columns
        .iter()
        .map(|c| format!("{alias}.{} is null", quote_ident(c)))
        .collect();
    let same: Vec<String> = columns
        .iter()
        .enumerate()
        .map(|(i, c)| {
            let c = quote_ident(c);
            format!("x.{c} is not distinct from {}", read(i, &c))
        })
        .collect();
    format!(
        "coalesce((select x.{column} from {hidden} x where {}), \
                  (select x.{column} from {hidden} x where ({}) and {}))",
        equal.join(" and "),
        has_null.join(" or "),
        same.join(" and "),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::DEFAULT_SCHEMA;
    use crate::staging::ImageColumns;

    /// A key the audited definition holds has its parked rows read wherever
    /// they sit, rows `S_P` shows included, where the pending range would
    /// otherwise cut them; another key's applied row there is not read.
    #[tokio::test]
    async fn a_held_keys_parked_rows_are_read_below_the_drained_prefix() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let conn = db.pool.get().await.expect("connection");
        conn.batch_execute(&format!(
            "set search_path to {DEFAULT_SCHEMA}, public; \
             set session_replication_role = replica; \
             delete from segments; \
             insert into segments (seg_seq, ring_slot, state, fence_snapshot) values \
                 (1, 0, 'drained', '1010:1010:'), (2, 1, 'active', null); \
             insert into seg_0 (src_table, key, op, hop_gen, row_txid, origin_lsn) values \
                 ('orders', 'held', 'recompute', 0, '1005', '0/10'), \
                 ('orders', 'other', 'recompute', 0, '1006', '0/10'); \
             insert into poison_held (transform_id, src_table, key, seg_seq, origin_lsn) \
                 values (7, 'orders', 'held', 1, '0/5')"
        ))
        .await
        .expect("a held key's parked row in a drained batch");
        let ring = Ring {
            src_table: "orders",
            source_row: String::new(),
            source_pk: &[],
            transform_id: 7,
            tag: "t",
            columns: ImageColumns(Vec::new()),
            fence: PendingFence::read(&**conn).await.expect("read S_P"),
        };
        let keys: Vec<String> = conn
            .query(
                &format!("select __key from ({}) x order by 1", ring.rows_sql(false)),
                &[],
            )
            .await
            .expect("the unapplied rows")
            .iter()
            .map(|row| row.get(0))
            .collect();
        assert_eq!(keys, ["held"]);
    }
}
