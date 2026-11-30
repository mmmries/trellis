//! What a captured table's read columns looked like when Trellis last
//! looked, and the capture pass's response to a change no capture trigger
//! saw.
//!
//! Capture knows a column by its name, and three kinds of DDL change what a
//! column holds without firing a DML trigger or changing its name:
//!
//! - **The column's identity or type.** A column dropped and re-added under
//!   the same name has a new `attnum`, and every row holds its new default. A
//!   retype (`ALTER COLUMN ... TYPE`) can change every value's text: a
//!   `numeric` scale change re-renders `1.50` as `1.5000` or rounds it, a
//!   narrower `varchar` drops trailing spaces, `integer` to `double
//!   precision` changes what a definition can do with it. A pure widening
//!   ([`key_types::pure_widening`]: a wider integer, a longer string bound,
//!   more `numeric` precision at the same scale or none, a wider temporal or
//!   `interval` precision) keeps every value's text, so it rebuilds nothing,
//!   but its readers are re-validated like any other retype's: the new type
//!   can make define refuse one (`date + c` after `integer` to `bigint`), and
//!   changes which type rules admit the rest, so their floors are stamped
//!   again (ADR-0024).
//!   A copy Trellis made that it outgrows is `pause_readers_of_retyped`'s.
//! - **A same-type value rewrite.** `ALTER COLUMN b TYPE integer USING
//!   b * 10` on an `integer` column rewrites the table with no DML trigger,
//!   and leaves the column's name, `attnum`, type and modifier as they were.
//!   It does move two things: the `xmin` of the column's `pg_attribute`
//!   row, and the table's file node. Each moves alone in routine work
//!   (`SET DEFAULT`, `SET NOT NULL` and `SET STATISTICS` move the row;
//!   `VACUUM FULL`, `CLUSTER`, pg_repack and a volatile `ADD COLUMN` move the
//!   file node), and both together when a metadata `ALTER` and a rewrite
//!   land in the same pass window, as framework migrations often do. So the
//!   rewrite check also requires the rest of the row, with the column's default
//!   expression, to be unchanged ([`Column::hash`]): a rewrite that changed
//!   nothing else about the column. The row's attribute version, which
//!   PostgreSQL 15.20, 16.16, 17.12 and 18.7 move on every `ALTER COLUMN ...
//!   TYPE` (`pg_attver` in `attoptions`), is left out of the hash. A catalog
//!   freeze doesn't change the `xmin` a query reads.
//! - **A stored generated column's expression replaced.** `ALTER COLUMN g
//!   SET EXPRESSION AS (...)` (PostgreSQL 17 and later) rewrites the table
//!   with every value of `g` computed by the new expression, with no DML
//!   trigger, and changes the column's `pg_attrdef` expression, so its row's
//!   hash changed and the rewrite check doesn't see it. It is acted on when the column is
//!   stored generated before and after, the file node moved, and the
//!   expression's own hash ([`Column::expr_hash`]) changed. The hash leaves
//!   out the expression's `:location` fields, and the expression refers to the
//!   columns it reads by number, so a rename of one of them or a restatement
//!   that parses the same changes nothing. A major-version `pg_upgrade`
//!   stores every expression anew (PostgreSQL 18 adds a field to every column
//!   reference) but keeps every file node. A `SET EXPRESSION` that restates
//!   the column's expression leaves the hash as it was, and is the rewrite check's.
//!
//! # The baseline
//!
//! `capture_baselines` keeps one row per column each node images: the table
//! itself, or each leaf of a partitioned root, which has no storage of its
//! own (a `USING` on the root rewrites every leaf). An install, widen or
//! narrow records it in its own transaction ([`record`]): rows for the
//! columns and leaves its spec newly covers, and none for the columns it no
//! longer images. A column it already covered keeps its row, so a change
//! made before the install landed is still compared by the next pass. A
//! table captured with no baseline at all (its capture restored from a
//! dump; the baseline is runtime state a dump leaves out) gets one from the
//! next pass.
//!
//! # The pass's check
//!
//! Before it regenerates a table's functions, the capture pass compares the
//! live catalog with the baseline ([`check`]), and writes what it read back,
//! in the transaction of its response, for every row that differs: so a row
//! or a file node that moved alone becomes the next pass's baseline, and a
//! response that fails is tried again. A node or a column gone since is
//! forgotten (a column renamed or dropped is
//! `staging::schema_change::pause_readers_of_missing`'s), except a row of a
//! node still in the table whose column a reader still reads (a key column
//! counts as read by every reader), or any row of a table gone from its
//! name while a reader still reads the table. The
//! earlier checks read the catalog before it changed, so nothing has acted
//! on it: the row is kept and the table held for the next pass, which
//! pauses the readers or compares the column again. A row recorded
//! before the baseline kept a column's expression is written back without
//! acting on it, as a newly recorded row is.
//!
//! The response follows the definition's validity:
//!
//! - **A same-type rewrite, a stored generated column's expression replaced, and
//!   an identity or type change where every definition reading the column is
//!   still valid as written:** only data was missed. The pass rebuilds every
//!   applying reader of the table, exactly what `Trellis::request_backfill(table)`
//!   does (`intake::catch_up::park_table_catch_ups`), and pauses nobody. It
//!   logs a `WARN` naming the table, the cause and the readers it rebuilt,
//!   and counts `capture_auto_rebuilds_total{source_table, cause}`
//!   ([`CaptureRebuildCause`]).
//! - **An identity or type change where a definition reading the column may no
//!   longer be valid:**
//!   define would now refuse it (`defs::catalog::revalidate`: `date + c`
//!   over a `bigint`, a narrowing `CAST`), a column Trellis created for
//!   it from the column was outgrown by an integer or float width (a copy
//!   has no type modifier, ADR-0020, so no modifier change outgrows one), or
//!   the value type it evaluates the column as changed (`integer` to
//!   `double precision`). The pass pauses that definition with a
//!   `capture_failure` naming the change and, for a refusal, the validator's
//!   reason and the remedies (change the column back, then `RESUME`, or
//!   `DROP TRANSFORM` and define it again); `RESUME`
//!   re-validates, re-types and rebuilds. A pure widening that left every
//!   reader valid changed no value: nothing rebuilds.
//!
//! Every reader of a retyped column that stays valid has its floor stamped
//! again over the new types, in the transaction that writes the baseline
//! back ([`crate::defs::floor::stamp`]). The floor can go up or down. The
//! trigger is the column's `(atttypid, atttypmod)` against the baseline, and
//! the pass runs it after the logical-restore check, so a restored
//! database's OIDs are never compared with the original's.
//!
//! A definition that uses the column as a key (its row key, a `GROUP BY` or
//! `JOIN` column) is `pause_readers_of_retyped`'s to pause, which runs first.
//! One it leaves unpaused rebuilds unless the change is a pure widening: a
//! `USING` can change the key's values, and a narrowing that kept them looks
//! the same. A key column dropped and re-added is the identity check's.
//!
//! # A type renamed
//!
//! A type renamed or moved to another schema keeps its oid and its values,
//! so it is none of the above: [`follow_renamed_types`] finds it by the OID
//! each definition recorded beside the type's name, re-records the name once
//! per pass before any table is checked, and nothing pauses or rebuilds.
//!
//! # What it misses, and what it rebuilds for nothing
//!
//! A metadata `ALTER` (`SET DEFAULT`, `SET STATISTICS`) on the same column,
//! in the same pass window as a `USING` rewrite of it, changes the row the
//! hash covers, so the rewrite check misses the rewrite. So does the first rewrite of a
//! column added with a constant default: its row keeps that default for the
//! rows that predate it (`atthasmissing`) until the table is rewritten, and
//! any rewrite clears it, `VACUUM FULL` included, which is why the hash
//! can't leave it out. An identity rewrite (`USING b + 0`), or an identical
//! `SET DEFAULT` re-applied in the same window as a rewrite, rebuilds the
//! readers for nothing, as does a column retyped and back between two passes
//! (two rewrites that leave the row as it was). So does a `SET EXPRESSION`
//! to an expression that parses differently and computes the same values
//! (`2 * img` for `img * 2`), or to the expression the column already has,
//! and a rewrite of the table (`VACUUM FULL`) between a major-version
//! `pg_upgrade` and the first pass after it, which finds every read stored
//! generated column's expression stored anew under a moved file node. On a
//! server that keeps attribute versions, so does an `ALTER COLUMN ... TYPE`
//! that rebuilds nothing itself (of an unread column, a pure widening, or
//! one that pauses every reader of the column) with a rewrite of the table,
//! its own or another in the same window: it moves the row of every column
//! after it.
//!
//! A pure widening with a `USING` that changes values (`integer` to `bigint
//! USING b * 10`) is never an identity or type change, and its row
//! changed, so it isn't a same-type rewrite either: only a column Trellis
//! created that it outgrows pauses its readers. These are in
//! `docs/known-correctness-gaps.md`.

use std::collections::{BTreeMap, BTreeSet};

use tokio_postgres::types::Type;
use tokio_postgres::{Client, GenericClient};

use super::CaptureError;
use super::columns::{CaptureCatalog, readers_of};
use crate::defs::ast::ValueType;
use crate::defs::catalog::CatalogError;
use crate::defs::key_types::{self, ColumnType};
use crate::metrics::CaptureRebuildCause;

/// One column of one node, as the catalog has it, or as the baseline
/// recorded it.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Column {
    /// The node's `pg_relation_filenode`.
    filenode: Option<u32>,
    attnum: i16,
    type_oid: u32,
    ty: ColumnType,
    /// `format_type`'s rendering, for messages. Not compared.
    display: String,
    /// The `xmin` of the column's `pg_attribute` row, as text: compared
    /// for equality only.
    xmin: String,
    /// A hash of the column's whole `pg_attribute` row, its attribute
    /// version left out (`attribute_row!`), and its default expression.
    /// The expression's `:location` fields (parse offsets into
    /// the statement that set it) are left out: PostgreSQL 16 and earlier
    /// store a column's default again on every `ALTER COLUMN ... TYPE`, with
    /// each location reset to -1, so the same expression would otherwise
    /// read as a changed one and a same-type rewrite of a column with a
    /// default would never be acted on.
    hash: String,
    /// Whether the column is a stored generated column (`attgenerated =
    /// 's'`). `None` in a row recorded before the baseline kept it.
    generated_stored: Option<bool>,
    /// A hash of the column's default or generation expression alone, its
    /// `:location` fields left out as in [`Column::hash`]: `None` for a
    /// column with neither, and in a row recorded before the baseline kept it.
    expr_hash: Option<String>,
}

impl Column {
    fn retyped(&self, now: &Column) -> bool {
        (self.type_oid, self.ty.typmod) != (now.type_oid, now.ty.typmod)
    }
}

/// Columns by node oid and name.
type Columns = BTreeMap<(u32, String), Column>;

/// The `pg_attribute` row `a` as `jsonb` text, without its attribute
/// version, with `$opts` standing in for its `attoptions`. The version is
/// the `pg_attver=<LSN in decimal>` entry PostgreSQL's 2026-11 minors
/// (15.20, 16.16, 17.12, 18.7) keep in `attoptions`, or the `attversion`
/// field PostgreSQL 20 gives the row. It moves on every `ALTER COLUMN ... TYPE` of the
/// column or one before it, so a row hashed with it would never read as
/// unchanged after a rewrite. A row with no version renders exactly as
/// `to_jsonb(a)` does.
macro_rules! attribute_row {
    ($opts:literal) => {
        concat!(
            "pg_catalog.jsonb_set(pg_catalog.to_jsonb(a) - 'attversion', '{attoptions}', \
             coalesce(pg_catalog.to_jsonb(case \
               when exists (select from pg_catalog.unnest(",
            $opts,
            ") o where pg_catalog.starts_with(o, 'pg_attver=')) \
               then nullif(array(select o from pg_catalog.unnest(",
            $opts,
            ") with ordinality u(o, i) \
                 where not pg_catalog.starts_with(o, 'pg_attver=') order by i), '{}') \
               else ",
            $opts,
            " end), 'null'::jsonb))::text"
        )
    };
}

/// The nodes of the captured table `$1` (an unquoted `schema.table`), as
/// `tree(relid, relkind)`: the table, and every node under a partitioned
/// root, walked through `pg_inherits` (not `pg_partition_tree`, which locks
/// every node).
macro_rules! tree {
    () => {
        "with recursive tree(relid, relkind) as ( \
            select c.oid, c.relkind from pg_catalog.pg_class c \
            where c.oid = pg_catalog.to_regclass($1) \
            union all \
            select i.inhrelid, c.relkind from tree t \
            join pg_catalog.pg_inherits i on i.inhparent = t.relid and not i.inhdetachpending \
            join pg_catalog.pg_class c on c.oid = i.inhrelid \
            where t.relkind = 'p')"
    };
}

/// The live state of `columns` on every node of the captured table `$1`
/// (an unquoted `schema.table`): the table itself, or every leaf under a
/// partitioned root, walked through `pg_inherits` (not `pg_partition_tree`,
/// which locks every node).
const LIVE_COLUMNS: &str = concat!(
    tree!(),
    " select t.relid, pg_catalog.pg_relation_filenode(t.relid), a.attname::text, a.attnum, \
           a.atttypid, n.nspname::text || '.' || ty.typname::text, a.atttypmod, \
           pg_catalog.format_type(a.atttypid, a.atttypmod), a.xmin::text, \
           pg_catalog.encode(pg_catalog.sha256(pg_catalog.convert_to( ",
    attribute_row!("a.attoptions"),
    " || coalesce(pg_catalog.regexp_replace( \
                   d.adbin::text, ' :location -?[0-9]+', '', 'g'), ''), 'UTF8')), 'hex'), \
           a.attgenerated = 's', \
           pg_catalog.encode(pg_catalog.sha256(pg_catalog.convert_to(pg_catalog.regexp_replace( \
               d.adbin::text, ' :location -?[0-9]+', '', 'g'), 'UTF8')), 'hex') \
    from tree t \
    join pg_catalog.pg_attribute a \
      on a.attrelid = t.relid and a.attnum > 0 and not a.attisdropped \
     and a.attname = any($2) \
    join pg_catalog.pg_type ty on ty.oid = a.atttypid \
    join pg_catalog.pg_namespace n on n.oid = ty.typnamespace \
    left join pg_catalog.pg_attrdef d on d.adrelid = a.attrelid and d.adnum = a.attnum \
    where t.relkind <> 'p'"
);

async fn live(
    client: &impl GenericClient,
    table: &str,
    columns: &[String],
) -> Result<Columns, tokio_postgres::Error> {
    Ok(client
        .query_typed(
            LIVE_COLUMNS,
            &[
                (&crate::defs::ddl::regclass_arg(table), Type::TEXT),
                (&columns, Type::TEXT_ARRAY),
            ],
        )
        .await?
        .into_iter()
        .map(|row| {
            (
                (row.get(0), row.get(2)),
                Column {
                    filenode: row.get(1),
                    attnum: row.get(3),
                    type_oid: row.get(4),
                    ty: ColumnType {
                        type_oid: row.get(4),
                        type_name: row.get(5),
                        typmod: row.get(6),
                    },
                    display: row.get(7),
                    xmin: row.get(8),
                    hash: row.get(9),
                    generated_stored: Some(row.get(10)),
                    expr_hash: row.get(11),
                },
            )
        })
        .collect())
}

async fn recorded(client: &impl GenericClient, table: &str) -> Result<Columns, CaptureError> {
    Ok(client
        .query_typed(
            "select node, column_name, filenode, attnum, type_oid, type_name, typmod, \
                    coalesce(pg_catalog.format_type(type_oid, typmod), type_name), \
                    attr_xmin, attr_hash, generated_stored, expr_hash \
             from capture_baselines where table_name = $1",
            &[(&table, Type::TEXT)],
        )
        .await?
        .into_iter()
        .map(|row| {
            (
                (row.get(0), row.get(1)),
                Column {
                    filenode: row.get(2),
                    attnum: row.get(3),
                    type_oid: row.get(4),
                    ty: ColumnType {
                        type_oid: row.get(4),
                        type_name: row.get(5),
                        typmod: row.get(6),
                    },
                    display: row.get(7),
                    xmin: row.get(8),
                    hash: row.get(9),
                    generated_stored: row.get(10),
                    expr_hash: row.get(11),
                },
            )
        })
        .collect())
}

/// Writes `rows` as `table`'s baseline rows, replacing any for the same node
/// and column.
async fn write(
    client: &impl GenericClient,
    table: &str,
    rows: &Columns,
) -> Result<(), tokio_postgres::Error> {
    if rows.is_empty() {
        return Ok(());
    }
    let mut nodes: Vec<u32> = Vec::with_capacity(rows.len());
    let mut names: Vec<&str> = Vec::with_capacity(rows.len());
    let mut filenodes: Vec<Option<u32>> = Vec::with_capacity(rows.len());
    let mut attnums: Vec<i16> = Vec::with_capacity(rows.len());
    let mut type_oids: Vec<u32> = Vec::with_capacity(rows.len());
    let mut type_names: Vec<&str> = Vec::with_capacity(rows.len());
    let mut typmods: Vec<i32> = Vec::with_capacity(rows.len());
    let mut xmins: Vec<&str> = Vec::with_capacity(rows.len());
    let mut hashes: Vec<&str> = Vec::with_capacity(rows.len());
    let mut generated: Vec<Option<bool>> = Vec::with_capacity(rows.len());
    let mut expr_hashes: Vec<Option<&str>> = Vec::with_capacity(rows.len());
    for ((node, name), column) in rows {
        nodes.push(*node);
        names.push(name);
        filenodes.push(column.filenode);
        attnums.push(column.attnum);
        type_oids.push(column.type_oid);
        type_names.push(&column.ty.type_name);
        typmods.push(column.ty.typmod);
        xmins.push(&column.xmin);
        hashes.push(&column.hash);
        generated.push(column.generated_stored);
        expr_hashes.push(column.expr_hash.as_deref());
    }
    client
        .execute_typed(
            "insert into capture_baselines as b \
                 (table_name, node, column_name, filenode, attnum, type_oid, type_name, typmod, \
                  attr_xmin, attr_hash, generated_stored, expr_hash) \
             select $1, r.* from unnest($2::oid[], $3::text[], $4::oid[], $5::int2[], \
                 $6::oid[], $7::text[], $8::int4[], $9::text[], $10::text[], $11::bool[], \
                 $12::text[]) as r \
             on conflict (table_name, node, column_name) do update set \
                 filenode = excluded.filenode, attnum = excluded.attnum, \
                 type_oid = excluded.type_oid, type_name = excluded.type_name, \
                 typmod = excluded.typmod, attr_xmin = excluded.attr_xmin, \
                 attr_hash = excluded.attr_hash, generated_stored = excluded.generated_stored, \
                 expr_hash = excluded.expr_hash",
            &[
                (&table, Type::TEXT),
                (&nodes, Type::OID_ARRAY),
                (&names, Type::TEXT_ARRAY),
                (&filenodes, Type::OID_ARRAY),
                (&attnums, Type::INT2_ARRAY),
                (&type_oids, Type::OID_ARRAY),
                (&type_names, Type::TEXT_ARRAY),
                (&typmods, Type::INT4_ARRAY),
                (&xmins, Type::TEXT_ARRAY),
                (&hashes, Type::TEXT_ARRAY),
                (&generated, Type::BOOL_ARRAY),
                (&expr_hashes, Type::TEXT_ARRAY),
            ],
        )
        .await?;
    Ok(())
}

/// Deletes `table`'s baseline rows for each of `gone`.
async fn delete(
    client: &impl GenericClient,
    table: &str,
    gone: &[(u32, String)],
) -> Result<(), tokio_postgres::Error> {
    if gone.is_empty() {
        return Ok(());
    }
    let (nodes, names): (Vec<u32>, Vec<&str>) = gone
        .iter()
        .map(|(node, name)| (*node, name.as_str()))
        .unzip();
    client
        .execute_typed(
            "delete from capture_baselines b \
             using unnest($2::oid[], $3::text[]) as g(node, column_name) \
             where b.table_name = $1 and b.node = g.node and b.column_name = g.column_name",
            &[
                (&table, Type::TEXT),
                (&nodes, Type::OID_ARRAY),
                (&names, Type::TEXT_ARRAY),
            ],
        )
        .await?;
    Ok(())
}

/// Records `table`'s baseline for the `columns` its capture images, in the
/// transaction of the install, widen or narrow that installs them (see "The
/// baseline"): a row for each node and column it has none for, and none for
/// a column it no longer images or a node gone. A row it already has is
/// kept, for the next pass to compare.
pub(crate) async fn record(
    client: &impl GenericClient,
    table: &str,
    columns: &[String],
) -> Result<(), tokio_postgres::Error> {
    let live = live(client, table, columns).await?;
    let nodes: Vec<u32> = live.keys().map(|(node, _)| *node).collect();
    client
        .execute_typed(
            "delete from capture_baselines \
             where table_name = $1 and (column_name <> all($2) or node <> all($3))",
            &[
                (&table, Type::TEXT),
                (&columns, Type::TEXT_ARRAY),
                (&nodes, Type::OID_ARRAY),
            ],
        )
        .await?;
    let kept: BTreeSet<(u32, String)> = client
        .query_typed(
            "select node, column_name from capture_baselines where table_name = $1",
            &[(&table, Type::TEXT)],
        )
        .await?
        .into_iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect();
    let new: Columns = live
        .into_iter()
        .filter(|(key, _)| !kept.contains(key))
        .collect();
    write(client, table, &new).await
}

/// Forgets `table`'s baseline: its capture is uninstalled.
pub(crate) async fn forget(
    client: &impl GenericClient,
    table: &str,
) -> Result<(), tokio_postgres::Error> {
    client
        .execute_typed(
            "delete from capture_baselines where table_name = $1",
            &[(&table, Type::TEXT)],
        )
        .await?;
    Ok(())
}

/// Forgets the baseline of every table but `keep`.
pub(crate) async fn forget_except(
    client: &impl GenericClient,
    keep: &[&str],
) -> Result<(), tokio_postgres::Error> {
    client
        .execute_typed(
            "delete from capture_baselines where table_name <> all($1)",
            &[(&keep, Type::TEXT_ARRAY)],
        )
        .await?;
    Ok(())
}

/// Re-records the name of every type renamed or moved to another schema
/// (`ALTER TYPE ... RENAME TO`, `... SET SCHEMA`) since a definition recorded
/// it, in place. Each definition records the OID of every
/// user-defined type it names beside the name (`definition_types`,
/// [`crate::defs::key_types::record_types`]), and this compares that record
/// with `pg_type` by OID: the same OID under another qualified name is a
/// rename. The type's values are what they were, so nothing pauses, rebuilds
/// or reinstalls; Trellis only has to cast by the name the type has now. An
/// OID that no longer names the type a column has is a re-type, which
/// [`check`] and `pause_readers_of_retyped` respond to; a type that no longer
/// exists is left as recorded, for the same reason.
///
/// The comparison is against the definition's own record, so a rename is
/// followed whenever it happens: before the pass that first installs a
/// source's capture, and for a definition whose source no capture baseline
/// covers (a chained reader of a paused upstream's target).
///
/// A definition paused for a logical restore is left out: its record holds
/// the original database's OIDs, which may name any type here. Its `RESUME`
/// records the new ones. `pg_upgrade` keeps every OID and name, so nothing
/// is re-recorded.
///
/// A type's name is persisted in each definition's `source_columns` and
/// `join_columns` (as `enum:schema.typname`), in `definition_key_types`,
/// beside its OID in `definition_types`, and in the capture baselines. For
/// each renamed type, they are rewritten in one transaction, for every
/// definition whose record names it, under those definitions' row locks taken
/// in id order, the locks a pass takes for any re-record. A token is
/// rewritten only for a column whose type is still the renamed one: a column
/// of a new type created at the old name keeps it. Each definition also asks
/// for the release of its keys held for `42704`, the failure of a cast by the
/// name the type no longer has (`retype_releases`, released by
/// `staging::quarantine::release_retyped_keys` after the pass).
///
/// Runs once per pass, after the restore check and before any table's
/// checks, so `pause_readers_of_retyped` finds the names current. The pass
/// goes on when it fails (a definition's row locked past the pass's
/// `lock_timeout`): no check compares a type's name, so a rename followed by
/// a later pass pauses nothing meanwhile, and only the drains' casts by the
/// old name fail, holding their keys until the release this asks for.
pub(crate) async fn follow_renamed_types(client: &mut Client) -> Result<(), CaptureError> {
    // Each recorded type whose OID names it under another name now, with the
    // definitions that record it.
    let renamed: Vec<(u32, String, String, Vec<i64>)> = client
        .query_typed(
            "select r.type_oid, r.type_name, \
                    n.nspname::text || '.' || t.typname::text, \
                    array_agg(r.transform_id order by r.transform_id) \
             from definition_types r \
             join pg_catalog.pg_type t on t.oid = r.type_oid \
             join pg_catalog.pg_namespace n on n.oid = t.typnamespace \
             where r.type_name <> n.nspname::text || '.' || t.typname::text \
               and not exists (select 1 from capture_failures f \
                               where f.transform_id = r.transform_id and f.restored) \
             group by 1, 2, 3 \
             order by 1, 2",
            &[],
        )
        .await?
        .into_iter()
        .map(|row| (row.get(0), row.get(1), row.get(2), row.get(3)))
        .collect();
    if renamed.is_empty() {
        return Ok(());
    }
    // Whether column `{column}` of `{table}` (an unquoted `schema.table`)
    // still has the renamed type `{oid}`: a column of a new type created at
    // the old name keeps that name.
    const ITS_COLUMN: &str = "exists (select 1 from pg_catalog.pg_attribute a \
         join pg_catalog.pg_class c on c.oid = a.attrelid \
         join pg_catalog.pg_namespace n on n.oid = c.relnamespace \
         where n.nspname::text || '.' || c.relname::text = {table} \
           and a.attname::text = {column} and a.attnum > 0 and not a.attisdropped \
           and a.atttypid = {oid})";
    let its_column = |table: &str, column: &str, oid: &str| {
        ITS_COLUMN
            .replace("{table}", table)
            .replace("{column}", column)
            .replace("{oid}", oid)
    };
    let txn = crate::fence::begin(client).await?;
    // Every owner locked at once, in id order, before any is written: two
    // renamed types' owners taken type by type would interleave the order.
    // One dropped meanwhile is left out.
    let all: Vec<i64> = renamed
        .iter()
        .flat_map(|(_, _, _, candidates)| candidates.iter().copied())
        .collect::<BTreeSet<i64>>()
        .into_iter()
        .collect();
    let locked: BTreeSet<i64> = txn
        .query(
            "select id from transform_definitions where id = any($1) order by id for update",
            &[&all],
        )
        .await?
        .into_iter()
        .map(|row| row.get(0))
        .collect();
    for (oid, old, new, candidates) in &renamed {
        let (old_token, new_token) = (format!("enum:{old}"), format!("enum:{new}"));
        let owners: Vec<i64> = candidates
            .iter()
            .copied()
            .filter(|id| locked.contains(id))
            .collect();
        if !owners.is_empty() {
            let rename = |table: &str, entries: &str| {
                format!(
                    "(select coalesce(jsonb_object_agg(e.key, \
                         case when e.value = to_jsonb($2::text) and {} \
                              then to_jsonb($3::text) else e.value end), '{{}}'::jsonb) \
                      from jsonb_each({entries}) e)",
                    its_column(table, "e.key", "$4"),
                )
            };
            txn.execute(
                &format!(
                    "update transform_definitions d set \
                         source_columns = {}, \
                         join_columns = case when d.join_columns is null then null else {} end \
                     where d.id = any($1)",
                    rename("d.source_table", "d.source_columns"),
                    rename("d.join_table", "d.join_columns"),
                ),
                &[&owners, &old_token, &new_token, oid],
            )
            .await?;
            txn.execute(
                &format!(
                    "update definition_join_tables j set columns = {} \
                     where j.transform_id = any($1)",
                    rename("j.table_name", "j.columns"),
                ),
                &[&owners, &old_token, &new_token, oid],
            )
            .await?;
            txn.execute(
                "update definition_key_types set type_name = $2 \
                 where transform_id = any($1) and type_oid = $3",
                &[&owners, new, oid],
            )
            .await?;
            txn.execute(
                "update definition_types set type_name = $2 \
                 where transform_id = any($1) and type_oid = $3",
                &[&owners, new, oid],
            )
            .await?;
            txn.execute(
                "insert into retype_releases (transform_id, sqlstate) \
                 select id, '42704' from unnest($1::int8[]) as id \
                 on conflict (transform_id, sqlstate) do update set requested_at = now()",
                &[&owners],
            )
            .await?;
        }
        txn.execute(
            "update capture_baselines set type_name = $2 where type_oid = $1",
            &[oid, new],
        )
        .await?;
        crate::instance_log::info!(
            from = %old,
            to = %new,
            definitions = owners.len(),
            "a type was renamed; recorded its new name"
        );
    }
    txn.commit().await?;
    Ok(())
}

/// What changed about one column since the baseline, on any of its nodes.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Change {
    /// Rewrite: its values were rewritten in place.
    Rewritten,
    /// A stored generated column's values were rewritten under a new
    /// expression (`SET EXPRESSION`).
    ExpressionChanged,
    /// Identity or type: a pure widening ([`key_types::pure_widening`]): every value keeps
    /// its text, so nothing rebuilds, but a reader may no longer be valid (a
    /// `date + c` over an integer widened to `bigint`), and the type rules
    /// that admit it may
    /// have changed, which only its re-validation tells.
    Widened { from: String, to: String },
    /// Identity or type: its type or modifier changed, not by a pure widening, from the
    /// first rendering to the second.
    Retyped { from: String, to: String },
    /// Identity or type: it was dropped and re-added, with its type before and now.
    Readded { from: String, to: String },
}

impl Change {
    /// Whether the column's type changed.
    fn retyped(&self) -> bool {
        match self {
            Change::Rewritten | Change::ExpressionChanged => false,
            Change::Widened { .. } | Change::Retyped { .. } => true,
            Change::Readded { from, to } => from != to,
        }
    }

    /// The stronger of two changes seen on different nodes.
    fn rank(&self) -> u8 {
        match self {
            Change::Rewritten => 0,
            Change::ExpressionChanged => 1,
            Change::Widened { .. } => 2,
            Change::Retyped { .. } => 3,
            Change::Readded { .. } => 4,
        }
    }
}

/// How a baseline row compares with the live column, by the module doc's
/// rules: `None` when nothing a reader depends on changed.
fn compare(was: &Column, now: &Column) -> Option<Change> {
    if was.attnum != now.attnum {
        return Some(Change::Readded {
            from: was.display.clone(),
            to: now.display.clone(),
        });
    }
    if was.retyped(now) {
        if key_types::pure_widening(&was.ty, &now.ty) {
            return Some(Change::Widened {
                from: was.display.clone(),
                to: now.display.clone(),
            });
        }
        return Some(Change::Retyped {
            from: was.display.clone(),
            to: now.display.clone(),
        });
    }
    if expression_changed(was, now) {
        return Some(Change::ExpressionChanged);
    }
    (was.xmin != now.xmin && was.filenode != now.filenode && was.hash == now.hash)
        .then_some(Change::Rewritten)
}

/// Whether a stored generated column of the same identity was rewritten
/// under a new expression: stored generated before and after, the file node
/// moved, and a recorded expression hash changed. Without the file node, a
/// major-version `pg_upgrade` (which keeps file nodes and serialises every
/// expression anew) would read as a change to every one.
fn expression_changed(was: &Column, now: &Column) -> bool {
    was.generated_stored == Some(true)
        && now.generated_stored == Some(true)
        && was.filenode != now.filenode
        && was.expr_hash.is_some()
        && was.expr_hash != now.expr_hash
}

/// What [`compare_all`] found: each changed column's change, the rows to
/// write back and the rows to forget.
#[derive(Debug, Default)]
struct Found {
    changes: BTreeMap<String, Change>,
    rewrite: Columns,
    gone: Vec<(u32, String)>,
}

fn compare_all(baseline: &Columns, live: &Columns) -> Found {
    let mut found = Found::default();
    for (key, was) in baseline {
        let Some(now) = live.get(key) else {
            found.gone.push(key.clone());
            continue;
        };
        if was == now {
            continue;
        }
        found.rewrite.insert(key.clone(), now.clone());
        if let Some(change) = compare(was, now) {
            let entry = found.changes.entry(key.1.clone()).or_insert(change.clone());
            if change.rank() > entry.rank() {
                *entry = change;
            }
        }
    }
    found
}

/// What one reader of a changed column needs (see the module doc).
enum Response {
    Rebuild,
    /// Still valid after a pure widening, which changed no value: only its
    /// floor is stamped again.
    Restamp,
    Pause(String),
}

/// The capture pass's check of `table`'s read columns against their
/// baseline (see the module doc). Returns whether it paused any definition
/// or kept a gone row, in which case the caller leaves the table
/// for the next pass, whose catalog no longer counts a paused one. A
/// rebuild alone doesn't: the pass goes on to
/// bring the table's capture current.
///
/// Costs two catalog reads for a table whose columns didn't change.
pub(crate) async fn check(
    client: &mut Client,
    schema: &str,
    floors: &crate::defs::floor::Floors,
    catalog: &CaptureCatalog,
    table: &str,
) -> Result<bool, CaptureError> {
    let baseline = recorded(&*client, table).await?;
    if baseline.is_empty() {
        // Capture installed with no baseline (restored from a dump, whose
        // functions and triggers come back as they were): record one now,
        // for the next pass to compare.
        if let super::install::Installed::Complete { spec, .. } =
            super::install::installed(&*client, schema, table).await?
        {
            record(&*client, table, spec.columns()).await?;
        }
        return Ok(false);
    }
    let columns: Vec<String> = baseline
        .keys()
        .map(|(_, name)| name.clone())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    let live = live(&*client, table, &columns).await?;
    let mut found = compare_all(&baseline, &live);
    // A gone row a reader still needs changed after this pass's earlier
    // checks read the catalog: it is kept, and the table left for the next
    // pass. The nodes are read after `live`, so a column added again in
    // between is kept too. A node gone alone is forgotten.
    let held = if found.gone.is_empty() {
        BTreeSet::new()
    } else {
        let nodes: BTreeSet<u32> = client
            .query_typed(
                concat!(tree!(), " select relid from tree"),
                &[(&crate::defs::ddl::regclass_arg(table), Type::TEXT)],
            )
            .await?
            .into_iter()
            .map(|row| row.get(0))
            .collect();
        let key = match crate::capture::columns::declared_key(catalog, table) {
            Some(declared) => declared,
            None => match super::install::installed(&*client, schema, table).await? {
                super::install::Installed::Complete { spec, .. } => spec.key().to_vec(),
                _ => Vec::new(),
            },
        };
        gone_but_read(catalog, table, &found.gone, &nodes, &key)
    };
    found.gone.retain(|row| !held.contains(row));
    if found.rewrite.is_empty() && found.gone.is_empty() {
        return Ok(!held.is_empty());
    }

    let txn = crate::fence::begin(client).await?;
    let mut pauses: BTreeMap<i64, Vec<(String, String)>> = BTreeMap::new();
    let mut causes: BTreeSet<CaptureRebuildCause> = BTreeSet::new();
    // The readers whose read column changed type and that stay valid, whose
    // floor is stamped again over the new types (ADR-0024).
    let mut restamp: BTreeMap<i64, &crate::defs::ast::TransformDef> = BTreeMap::new();
    // The table's applying readers now, which a rebuild below takes.
    let mut candidates: Vec<i64> = Vec::new();
    if !found.changes.is_empty() {
        // Every definition row this transaction locks, first and in one
        // sorted statement (ADR-0028 I5): the readers in `catalog`, which a
        // pause or a restamp takes, and the rebuild's candidates. The
        // catalog is the pass's snapshot, so a reader registered since
        // (with an id lower than one the catalog holds, when two defines
        // commit out of id order) is a candidate it doesn't name.
        candidates = crate::staging::build::rebuild_candidates(&*txn, &[table.to_string()]).await?;
        let mut held: Vec<i64> = readers_of(catalog, table, &BTreeSet::new(), true);
        held.extend(&candidates);
        held.sort_unstable();
        held.dedup();
        if !held.is_empty() {
            txn.execute(
                "select 1 from transform_definitions where id = any($1) order by id for update",
                &[&held],
            )
            .await?;
        }
        // The key capture keys the table by: a declared `KEY (...)`, else
        // its primary key. A key column re-added or retyped is read by
        // every reader.
        let key = if found
            .changes
            .values()
            .any(|change| change.retyped() || matches!(change, Change::Readded { .. }))
        {
            match crate::capture::columns::declared_key(catalog, table) {
                Some(declared) => declared,
                None => crate::capture::columns::live_columns(&*txn, table).await?.1,
            }
        } else {
            Vec::new()
        };
        for (column, change) in &found.changes {
            let cause = match change {
                Change::Rewritten => Some(CaptureRebuildCause::ValueRewrite),
                Change::ExpressionChanged => Some(CaptureRebuildCause::GeneratedExpression),
                _ => None,
            };
            if let Some(cause) = cause {
                causes.insert(cause);
                continue;
            }
            // A key column is read by every reader of the table, which its
            // fields may not name: a 1-1 or `JOIN` side's own row key.
            let in_key = key.iter().any(|k| k == column);
            let read_by = readers_of(catalog, table, &BTreeSet::from([column.clone()]), in_key);
            for reader in catalog
                .definitions
                .iter()
                .filter(|r| !r.capture_failed && read_by.contains(&r.id))
            {
                match respond(&txn, schema, floors, reader, table, &key, column, change).await? {
                    Some(Response::Rebuild) => {
                        causes.insert(CaptureRebuildCause::ColumnChanged);
                        if change.retyped() {
                            restamp.insert(reader.id, &reader.def);
                        }
                    }
                    Some(Response::Restamp) => {
                        restamp.insert(reader.id, &reader.def);
                    }
                    Some(Response::Pause(error)) => {
                        pauses
                            .entry(reader.id)
                            .or_default()
                            .push((column.clone(), error));
                    }
                    None => {}
                }
            }
        }
    }

    for (&id, reasons) in &pauses {
        let columns: Vec<String> = reasons.iter().map(|(c, _)| c.clone()).collect();
        let reasons: Vec<&str> = reasons.iter().map(|(_, r)| r.as_str()).collect();
        let error = format!(
            "{}. A resume re-validates the definition as define would, and refuses while define \
             would; otherwise it brings the columns Trellis created to the new types and \
             rebuilds it. Or drop the definition and define it again",
            reasons.join("; ")
        );
        let reason = crate::staging::pause_message::PauseReason::capture_of(table, columns, error);
        if crate::defs::lifecycle::pause(&txn, id, &reason).await? {
            crate::instance_log::warn!(transform_id = id, table = %table, "definition paused: {reason}");
        }
    }
    for (&id, def) in &restamp {
        if !pauses.contains_key(&id) {
            crate::defs::floor::stamp(&*txn, floors, id, def).await?;
        }
    }
    let mut rebuilt_targets: Vec<String> = Vec::new();
    if !causes.is_empty() {
        // `park_table_catch_ups` over the candidates read before the
        // lock: a fresh read could name a row the lock statement didn't.
        rebuilt_targets = txn
            .query(
                &format!(
                    "select target_table from transform_definitions \
                     where id = any($1) and {} order by id",
                    crate::defs::model::APPLYING_SQL
                ),
                &[&candidates],
            )
            .await?
            .into_iter()
            .map(|row| row.get(0))
            .collect();
        let rebuilt = crate::intake::catch_up::rebuild(&*txn, candidates).await?;
        rebuilt.stamp(&*txn).await?;
    }
    write(&*txn, table, &found.rewrite).await?;
    delete(&*txn, table, &found.gone).await?;
    txn.commit().await?;

    for cause in &causes {
        crate::metrics::increment_capture_auto_rebuilds(table, *cause);
    }
    if !causes.is_empty() {
        let changed: Vec<&str> = found.changes.keys().map(String::as_str).collect();
        let causes: Vec<&str> = causes.iter().map(|c| c.label()).collect();
        crate::instance_log::warn!(
            table = %table,
            cause = %causes.join(","),
            columns = ?changed,
            readers = ?rebuilt_targets,
            "a DDL changed what a read column holds without firing a capture trigger; \
             rebuilding the table's readers"
        );
    }
    Ok(!pauses.is_empty() || !held.is_empty())
}

/// The rows of `gone` to keep: each whose node is still one of `table`'s
/// (`nodes`, read after `gone`) and whose column a reader in `catalog`
/// still reads, a column of `key` counting as read by every reader. A table
/// gone from its name (no `nodes`) has no key to read, so each of its rows
/// counts as read by every reader. Each was dropped, renamed away or
/// added again since the pass's missing-column check, so the next pass
/// pauses its readers or compares the column again. A row of a node gone
/// alone (a leaf dropped or detached) is forgotten.
fn gone_but_read(
    catalog: &CaptureCatalog,
    table: &str,
    gone: &[(u32, String)],
    nodes: &BTreeSet<u32>,
    key: &[String],
) -> BTreeSet<(u32, String)> {
    gone.iter()
        .filter(|(node, _)| nodes.is_empty() || nodes.contains(node))
        .filter(|(_, name)| {
            let in_key = nodes.is_empty() || key.iter().any(|k| k == name);
            let read_by = readers_of(catalog, table, &BTreeSet::from([name.clone()]), in_key);
            catalog
                .definitions
                .iter()
                .any(|r| !r.capture_failed && read_by.contains(&r.id))
        })
        .cloned()
        .collect()
}

/// What `reader` needs for `change` to `column` of `table` (an identity or type change), by the
/// validity rule: `None` when its key use of the column leaves a pure
/// widening to `pause_readers_of_retyped`.
#[allow(clippy::too_many_arguments)]
async fn respond(
    txn: &tokio_postgres::Transaction<'_>,
    schema: &str,
    floors: &crate::defs::floor::Floors,
    reader: &super::columns::CaptureReader,
    table: &str,
    key: &[String],
    column: &str,
    change: &Change,
) -> Result<Option<Response>, CaptureError> {
    let (from, to, readded) = match change {
        Change::Rewritten | Change::ExpressionChanged => return Ok(Some(Response::Rebuild)),
        Change::Widened { from, to } | Change::Retyped { from, to } => (from, to, false),
        Change::Readded { from, to } => (from, to, true),
    };
    if !change.retyped() {
        return Ok(Some(Response::Rebuild));
    }
    let key_use = key_types::key_uses(&reader.def, &reader.source, table, key)
        .into_iter()
        .any(|(c, _)| c == column);
    if key_use {
        // A key column's type is `pause_readers_of_retyped`'s, which ran
        // first and pauses where the key may no longer be valid. One it
        // left unpaused is re-read unless a pure widening kept every value
        // (`USING` can change them, and a narrowing can't be told from one
        // that kept them).
        return Ok((!matches!(change, Change::Widened { .. })).then_some(Response::Rebuild));
    }
    let what = if readded {
        format!(
            "column {column:?} of {table}, which this definition reads, was dropped and re-added \
             as {to} (it was {from})"
        )
    } else {
        format!(
            "column {column:?} of {table}, which this definition reads, changed type from {from} to {to}"
        )
    };

    let Some(definition) =
        crate::defs::catalog::definition_by_id_in(txn, floors, reader.id).await?
    else {
        return Ok(None);
    };
    let revalidated = match crate::defs::catalog::revalidate(txn, schema, floors, &definition).await
    {
        Ok(revalidated) => revalidated,
        Err(err @ (CatalogError::Db(_) | CatalogError::Pool(_))) => return Err(err.into()),
        Err(reason) => {
            return Ok(Some(Response::Pause(format!(
                "{what}, and define would now refuse it: {reason}. {}",
                crate::staging::schema_change::RETYPE_REMEDY
            ))));
        }
    };
    // An integer narrowed (`bigint` to `integer`) evaluates as it did: every
    // value still fits the width recorded.
    let evaluated_as = |ty: Option<&ValueType>| match ty {
        Some(ValueType::Integer(_)) => None,
        other => Some(other.cloned()),
    };
    // A `JOIN` evaluates its joined table's columns as their types
    // were recorded for it too.
    let (was, now) = if reader.source == table {
        (
            definition.source_columns.get(column).cloned(),
            revalidated.source_columns.get(column).cloned(),
        )
    } else if let Some((index, side)) = revalidated.join.as_ref().and_then(|sides| {
        sides
            .joined
            .iter()
            .enumerate()
            .find(|(_, side)| side.table == table)
    }) {
        let recorded = crate::defs::catalog::join_sides_of(txn, reader.id)
            .await?
            .into_iter()
            .nth(index)
            .and_then(|(_, columns)| columns.get(column).cloned());
        (
            recorded,
            side.columns.get(column).map(|info| info.value_type),
        )
    } else {
        (None, None)
    };
    if evaluated_as(was.as_ref()) != evaluated_as(now.as_ref()) {
        return Ok(Some(Response::Pause(format!(
            "{what}, which changes the type this definition evaluates it as"
        ))));
    }
    let copies: Vec<crate::defs::copies::TypedCopy> =
        crate::defs::copies::typed_copies(txn, schema, &reader.def, &reader.source, &reader.target)
            .await?
            .into_iter()
            .filter(|c| c.columns_of(table).any(|c| c == column))
            .collect();
    // A copy has no type modifier (ADR-0020), so it holds every value of
    // the source column's type whatever its modifier; one an integer or
    // float width outgrew is `pause_readers_of_retyped`'s, which ran first.
    let drifted: Vec<String> = crate::defs::copies::inspect(txn, copies)
        .await?
        .into_iter()
        .filter(|s| s.drifted() && s.outgrown())
        .map(|s| {
            format!(
                "{} ({} now, {} for the new type)",
                s.copy.label(),
                s.copy_type.display,
                s.live_type.display
            )
        })
        .collect();
    if !drifted.is_empty() {
        return Ok(Some(Response::Pause(format!(
            "{what}, so columns Trellis created from it must be re-typed: {}",
            drifted.join(", ")
        ))));
    }
    // A pure widening changed no value.
    if matches!(change, Change::Widened { .. }) {
        return Ok(Some(Response::Restamp));
    }
    Ok(Some(Response::Rebuild))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A column's hashed row ignores an attribute version in `attoptions`
    /// on any server minor, keeps every other option, and renders a row
    /// with no version exactly as `to_jsonb(a)` did, so baselines recorded
    /// before the version was left out still match.
    #[tokio::test]
    async fn the_hashed_row_leaves_out_only_the_attribute_version() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_empty_database().await;
        let (client, connection) = tokio_postgres::connect(db.dsn(), tokio_postgres::NoTls)
            .await
            .expect("connect");
        tokio::spawn(async move {
            let _ = connection.await;
        });
        client
            .batch_execute(
                "create table t (plain integer, tuned integer); \
                 alter table t alter column tuned set (n_distinct = 100, n_distinct_inherited = 5)",
            )
            .await
            .expect("table");

        // Per column: the hashed row with `opts` standing in for its
        // options, the hashed live row, `to_jsonb(a)`, the live options, and
        // `to_jsonb(a)` with its options replaced by the live ones minus
        // any version (built without the macro under test).
        let row = |column: &'static str, opts: Option<&'static [&'static str]>| {
            let client = &client;
            async move {
                let opts: Option<Vec<String>> =
                    opts.map(|o| o.iter().map(|s| s.to_string()).collect());
                let sql = concat!(
                    "select ",
                    attribute_row!("$2::text[]"),
                    ", ",
                    attribute_row!("a.attoptions"),
                    ", pg_catalog.to_jsonb(a)::text, a.attoptions, \
                     pg_catalog.jsonb_set(pg_catalog.to_jsonb(a), '{attoptions}', \
                       coalesce(pg_catalog.to_jsonb(nullif(array(select o \
                         from pg_catalog.unnest(a.attoptions) with ordinality u(o, i) \
                         where o not like 'pg\\_attver=%' order by i), '{}')), \
                         'null'::jsonb))::text \
                     from pg_catalog.pg_attribute a \
                     where a.attrelid = 't'::regclass and a.attname = $1"
                );
                let r = client.query_one(sql, &[&column, &opts]).await.expect("row");
                let (with, live, raw, live_opts, unversioned): (
                    String,
                    String,
                    String,
                    Option<Vec<String>>,
                    String,
                ) = (r.get(0), r.get(1), r.get(2), r.get(3), r.get(4));
                (with, live, raw, live_opts, unversioned)
            }
        };

        // The live rows leave out a version and nothing else. A server that
        // stamps one (the 2026-11 minors do, at CREATE TABLE and ADD COLUMN)
        // is told by the entry itself, not by its version number.
        let check_live = || async {
            let mut stamped = false;
            for (column, options) in [
                ("plain", None),
                (
                    "tuned",
                    Some(&["n_distinct=100", "n_distinct_inherited=5"][..]),
                ),
            ] {
                let (_, live, raw, live_opts, unversioned) = row(column, None).await;
                let live_opts = live_opts.unwrap_or_default();
                let (versions, others): (Vec<_>, Vec<_>) = live_opts
                    .iter()
                    .cloned()
                    .partition(|o| o.starts_with("pg_attver="));
                stamped |= !versions.is_empty();
                assert_eq!(live, unversioned, "{column}");
                assert_eq!(
                    others,
                    options
                        .unwrap_or_default()
                        .iter()
                        .map(|o| o.to_string())
                        .collect::<Vec<_>>(),
                    "{column}"
                );
                if versions.is_empty() {
                    // A row with no version renders as `to_jsonb(a)` did, so
                    // baselines recorded before the version was left out
                    // still match.
                    assert_eq!(live, raw, "{column}");
                } else {
                    assert_ne!(live, raw, "{column}");
                }
            }
            stamped
        };
        let natural = check_live().await;

        // Stamp both columns the way a versioned server does, on a server
        // that does not, and the same rows hold.
        if !natural {
            client
                .batch_execute(
                    "update pg_catalog.pg_attribute \
                     set attoptions = pg_catalog.array_append(coalesce(attoptions, '{}'), \
                       'pg_attver=' || (pg_catalog.pg_current_wal_insert_lsn() - '0/0')::text) \
                     where attrelid = 't'::regclass and attname in ('plain', 'tuned')",
                )
                .await
                .expect("stamp");
            assert!(check_live().await, "the stamp took");
        }
        let (_, plain, _, _, _) = row("plain", None).await;
        let (_, tuned, _, _, _) = row("tuned", None).await;

        // Strip the versions, as on a row from before the server stamped
        // any: the rows hold, and they hash as the stamped ones did.
        client
            .batch_execute(
                "update pg_catalog.pg_attribute \
                 set attoptions = nullif(array(select o \
                   from pg_catalog.unnest(attoptions) with ordinality u(o, i) \
                   where not pg_catalog.starts_with(o, 'pg_attver=') order by i), '{}') \
                 where attrelid = 't'::regclass and attname in ('plain', 'tuned')",
            )
            .await
            .expect("strip");
        assert!(!check_live().await, "the strip took");
        assert_eq!(row("plain", None).await.1, plain);
        assert_eq!(row("tuned", None).await.1, tuned);

        // A version alone reads as no options at all.
        assert_eq!(row("plain", Some(&["pg_attver=24379568"])).await.0, plain);
        assert_eq!(row("plain", Some(&["pg_attver=123"])).await.0, plain);
        // A version beside real options, wherever it sits, reads as those
        // options alone.
        for opts in [
            &["n_distinct=100", "n_distinct_inherited=5", "pg_attver=123"][..],
            &[
                "pg_attver=23803712",
                "n_distinct=100",
                "n_distinct_inherited=5",
            ][..],
            &["n_distinct=100", "pg_attver=1", "n_distinct_inherited=5"][..],
        ] {
            assert_eq!(row("tuned", Some(opts)).await.0, tuned, "{opts:?}");
        }
        // Every other option still counts.
        assert_ne!(row("plain", Some(&["n_distinct=100"])).await.0, plain);
        assert_ne!(
            row("tuned", Some(&["n_distinct=50", "pg_attver=123"]))
                .await
                .0,
            tuned
        );
        assert_ne!(row("tuned", Some(&["n_distinct=100"])).await.0, tuned);

        // A version kept in its own `attversion` field (PostgreSQL 20 and
        // later), stood in for here by a row with that field added.
        let versioned: String = client
            .query_one(
                concat!(
                    "select ",
                    attribute_row!("a.attoptions"),
                    " from pg_catalog.pg_attribute p, \
                     lateral (select p.*, 24379568::bigint as attversion) a \
                     where p.attrelid = 't'::regclass and p.attname = 'tuned'"
                ),
                &[],
            )
            .await
            .expect("versioned row")
            .get(0);
        assert_eq!(versioned, tuned);
    }

    fn column(attnum: i16, ty: &str, typmod: i32, xmin: &str, filenode: u32, hash: &str) -> Column {
        let type_oid = match ty {
            "int4" => 23,
            "int8" => 20,
            "numeric" => 1700,
            _ => 0,
        };
        Column {
            filenode: Some(filenode),
            attnum,
            type_oid,
            ty: ColumnType {
                type_oid,
                type_name: format!("pg_catalog.{ty}"),
                typmod,
            },
            display: ty.to_string(),
            xmin: xmin.to_string(),
            hash: hash.to_string(),
            generated_stored: Some(false),
            expr_hash: None,
        }
    }

    /// A stored generated `int4` column whose expression hashes to `expr`.
    fn generated(xmin: &str, filenode: u32, hash: &str, expr: &str) -> Column {
        Column {
            generated_stored: Some(true),
            expr_hash: Some(expr.to_string()),
            ..column(3, "int4", -1, xmin, filenode, hash)
        }
    }

    /// The false-positive study's rows on issue #1540, by number: the live
    /// column after each operation against `g int generated always as (img *
    /// 2) stored`, recorded as `was`.
    #[test]
    fn a_stored_generated_column_rewritten_under_a_new_expression_rebuilds() {
        let was = generated("100", 16384, "h", "e");
        // 1: `SET EXPRESSION AS (img * 3)`, which moves the row, its hash, the
        // expression and the file node.
        assert_eq!(
            compare(&was, &generated("200", 16390, "h2", "e3")),
            Some(Change::ExpressionChanged)
        );
        // 4: `SET EXPRESSION AS (2 * img)`: equal values, another parse tree.
        // It rebuilds for nothing, accepted.
        assert_eq!(
            compare(&was, &generated("200", 16390, "h4", "e4")),
            Some(Change::ExpressionChanged)
        );
        // 10: with `SET STATISTICS` on the same column in the window, which
        // changes the row's hash too: the same.
        assert_eq!(
            compare(&was, &generated("300", 16390, "h10", "e3")),
            Some(Change::ExpressionChanged)
        );
        // 17: a function the expression calls replaced, then an identical
        // `SET EXPRESSION`: only the rewrite check sees it.
        assert_eq!(
            compare(&was, &generated("200", 16390, "h", "e")),
            Some(Change::Rewritten)
        );
        // 23 and 24: a column the expression reads renamed (the expression
        // refers to it by number), alone and with `VACUUM FULL`.
        assert_eq!(compare(&was, &generated("100", 16384, "h", "e")), None);
        assert_eq!(compare(&was, &generated("100", 16390, "h", "e")), None);
        // 28: a same-type `ALTER COLUMN g TYPE integer` and `VACUUM FULL` in
        // one window: the rewrite check's rebuild for nothing, no new cause.
        assert_eq!(
            compare(&was, &generated("200", 16390, "h", "e")),
            Some(Change::Rewritten)
        );
        // 45: `pg_upgrade` to a major version that serialises every
        // expression anew, keeping the file node.
        assert_eq!(compare(&was, &generated("200", 16384, "h45", "e45")), None);
        // A column that is no longer stored generated (`DROP EXPRESSION`
        // rewrites nothing) or never was.
        let dropped = Column {
            generated_stored: Some(false),
            expr_hash: None,
            ..generated("200", 16390, "h18", "e")
        };
        assert_eq!(compare(&was, &dropped), None);
        let plain = column(3, "int4", -1, "100", 16384, "h");
        let defaulted = Column {
            expr_hash: Some("d2".to_string()),
            ..column(3, "int4", -1, "200", 16390, "h2")
        };
        assert_eq!(
            compare(
                &Column {
                    expr_hash: Some("d".to_string()),
                    ..plain
                },
                &defaulted
            ),
            None
        );
        // Each half of "stored generated before" counts on its own: a row
        // that wasn't stored generated, and one that was but has no recorded
        // expression, act on nothing.
        let live = generated("200", 16390, "h2", "e3");
        for was in [
            Column {
                generated_stored: Some(false),
                ..generated("100", 16384, "h", "e")
            },
            Column {
                expr_hash: None,
                ..generated("100", 16384, "h", "e")
            },
        ] {
            assert_eq!(compare(&was, &live), None, "{was:?}");
        }
    }

    /// A row recorded before the baseline kept a column's expression is
    /// written back, and nothing acts on it in that window.
    #[test]
    fn a_row_recorded_without_the_expression_is_written_back_without_acting() {
        let old = Column {
            generated_stored: None,
            expr_hash: None,
            ..generated("100", 16384, "h", "e")
        };
        let key = (1, "g".to_string());
        let live = generated("200", 16390, "h2", "e3");
        let found = compare_all(
            &[(key.clone(), old.clone())].into(),
            &[(key.clone(), live.clone())].into(),
        );
        assert!(found.changes.is_empty(), "{:?}", found.changes);
        assert_eq!(found.rewrite, [(key.clone(), live)].into());
        // Nothing else changed: the row is written back all the same.
        let found = compare_all(
            &[(key.clone(), old)].into(),
            &[(key.clone(), generated("100", 16384, "h", "e"))].into(),
        );
        assert!(found.changes.is_empty());
        assert_eq!(found.rewrite.len(), 1);
    }

    #[test]
    fn a_same_type_rewrite_needs_the_row_and_the_file_node_to_move_and_nothing_else() {
        let was = column(3, "int4", -1, "100", 16384, "h");
        // The `USING` rewrite.
        assert_eq!(
            compare(&was, &column(3, "int4", -1, "200", 16390, "h")),
            Some(Change::Rewritten)
        );
        // `SET DEFAULT` alone, `VACUUM FULL` alone.
        assert_eq!(
            compare(&was, &column(3, "int4", -1, "200", 16384, "h2")),
            None
        );
        assert_eq!(
            compare(&was, &column(3, "int4", -1, "100", 16390, "h")),
            None
        );
        // `SET DEFAULT` and a rewrite of the table in one window.
        assert_eq!(
            compare(&was, &column(3, "int4", -1, "200", 16390, "h2")),
            None
        );
    }

    #[test]
    fn a_column_s_identity_changes_and_a_pure_widening_is_told_apart() {
        let was = column(3, "int4", -1, "100", 16384, "h");
        assert!(matches!(
            compare(&was, &column(9, "int4", -1, "200", 16384, "h2")),
            Some(Change::Readded { .. })
        ));
        // A pure widening rebuilds nothing, but its readers are re-validated
        // and re-stamped.
        assert!(matches!(
            compare(&was, &column(3, "int8", -1, "200", 16390, "h2")),
            Some(Change::Widened { .. })
        ));
        assert!(matches!(
            compare(&was, &column(3, "numeric", -1, "200", 16390, "h2")),
            Some(Change::Retyped { .. })
        ));
    }

    #[test]
    fn a_node_or_column_gone_is_forgotten_and_the_strongest_change_wins() {
        let baseline: Columns = [
            ((1, "a".to_string()), column(3, "int4", -1, "1", 10, "h")),
            ((2, "a".to_string()), column(3, "int4", -1, "1", 20, "h")),
            ((3, "a".to_string()), column(3, "int4", -1, "1", 30, "h")),
        ]
        .into();
        let live: Columns = [
            ((1, "a".to_string()), column(3, "int4", -1, "2", 11, "h")),
            ((2, "a".to_string()), column(4, "int4", -1, "2", 20, "h2")),
        ]
        .into();
        let found = compare_all(&baseline, &live);
        assert!(matches!(found.changes["a"], Change::Readded { .. }));
        assert_eq!(found.gone, vec![(3, "a".to_string())]);
        assert_eq!(found.rewrite.len(), 2);
    }

    /// The drift check takes every definition row it locks in one sorted
    /// statement, first (ADR-0028 I5, #2023): a reader of the table its
    /// catalog snapshot doesn't name, registered since with a lower id, is
    /// locked with the readers it does, not in a later statement. Frozen with
    /// that reader's row held by another transaction, which then takes the
    /// named reader's row, as a sorted taker of both would: had the check
    /// locked the named reader first, the two would deadlock.
    #[tokio::test]
    async fn the_drift_check_locks_a_reader_its_snapshot_misses_with_the_rest() {
        use std::collections::HashMap;

        use crate::defs::ast::ValueType;

        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let config = crate::config::Config::from_dsn(db.dsn().to_string()).expect("config");
        let pool = crate::pool::Pool::new(&config).expect("pool");
        let connect = || async {
            let (client, connection) = tokio_postgres::connect(db.dsn(), tokio_postgres::NoTls)
                .await
                .expect("connect");
            tokio::spawn(async move {
                let _ = connection.await;
            });
            client
                .batch_execute(&format!(
                    "set search_path to {}, public",
                    crate::config::DEFAULT_SCHEMA
                ))
                .await
                .expect("search path");
            client
        };
        let mut checker = connect().await;
        checker
            .batch_execute("create table public.s (id bigint primary key, x numeric)")
            .await
            .expect("source");
        let columns: HashMap<String, ValueType> = ["id", "x"]
            .iter()
            .map(|name| (name.to_string(), ValueType::Numeric))
            .collect();
        let mut ids = Vec::new();
        for text in [
            "TRANSFORM unseen FROM public.s SELECT x AS v",
            "TRANSFORM seen FROM public.s SELECT x AS v",
        ] {
            let def = crate::defs::catalog::create_definition(&pool, text, &columns)
                .await
                .expect(text);
            ids.push(def.id);
        }
        let (unseen, seen) = (ids[0], ids[1]);
        assert!(unseen < seen);
        checker
            .execute(
                "update transform_definitions set status = 'live' where id = any($1)",
                &[&ids],
            )
            .await
            .expect("live");
        record(&checker, "public.s", &["x".to_string()])
            .await
            .expect("baseline");
        // The pass's snapshot, taken before `unseen` was registered.
        let mut catalog = crate::capture::columns::load_catalog(&checker)
            .await
            .expect("catalog");
        catalog.definitions.retain(|r| r.id != unseen);
        checker
            .batch_execute("alter table public.s alter column x type numeric using x + 1")
            .await
            .expect("a same-type rewrite");

        let mut taker = connect().await;
        let other = crate::fence::begin(&mut taker).await.expect("txn");
        other
            .execute(
                "select 1 from transform_definitions where id = $1 for update",
                &[&unseen],
            )
            .await
            .expect("lock unseen");
        let other_pid: i32 = other
            .query_one("select pg_backend_pid()", &[])
            .await
            .expect("pid")
            .get(0);
        let checker_pid: i32 = checker
            .query_one("select pg_backend_pid()", &[])
            .await
            .expect("pid")
            .get(0);
        let floors = crate::defs::floor::Floors::of_this_binary();
        let check = tokio::spawn(async move {
            let paused = check(
                &mut checker,
                crate::config::DEFAULT_SCHEMA,
                &floors,
                &catalog,
                "public.s",
            )
            .await;
            (checker, paused)
        });
        // Wait for the check to queue behind `unseen`'s row: a lock state,
        // which it reaches once, not a convergence.
        let watcher = connect().await;
        loop {
            let blocked: bool = watcher
                .query_one(
                    "select $2 = any(pg_blocking_pids($1))",
                    &[&checker_pid, &other_pid],
                )
                .await
                .expect("blocking pids")
                .get(0);
            if blocked {
                break;
            }
            assert!(
                !check.is_finished(),
                "the check finished without queuing behind the unseen reader's row"
            );
            tokio::task::yield_now().await;
        }
        other
            .execute(
                "select 1 from transform_definitions where id = $1 for update",
                &[&seen],
            )
            .await
            .expect("the check holds no row past the one it waits on");
        other.commit().await.expect("commit");
        let (checker, paused) = check.await.expect("check task");
        assert!(!paused.expect("check"), "a rewrite pauses nobody");
        let statuses: Vec<String> = checker
            .query(
                "select status from transform_definitions where id = any($1) order by id",
                &[&ids],
            )
            .await
            .expect("statuses")
            .into_iter()
            .map(|row| row.get(0))
            .collect();
        assert_eq!(statuses, ["backfilling", "backfilling"], "both rebuilt");
    }

    /// The status of the one reader `text` of `public.s` (created by
    /// `source`, its columns `numeric`) after a capture pass's baseline
    /// check runs between `inside` and `after`, and the next pass's after
    /// both: two statements a pass falls between (#2312).
    async fn status_after_a_change_inside_a_pass(
        source: &str,
        text: &str,
        inside: &str,
        after: &str,
    ) -> String {
        use std::collections::HashMap;

        use crate::defs::ast::ValueType;

        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let config = crate::config::Config::from_dsn(db.dsn().to_string()).expect("config");
        let pool = crate::pool::Pool::new(&config).expect("pool");
        let (mut checker, connection) = tokio_postgres::connect(db.dsn(), tokio_postgres::NoTls)
            .await
            .expect("connect");
        tokio::spawn(async move {
            let _ = connection.await;
        });
        checker
            .batch_execute(&format!(
                "set search_path to {}, public; {source}",
                crate::config::DEFAULT_SCHEMA
            ))
            .await
            .expect("source");
        let columns: HashMap<String, ValueType> = ["id", "x", "g"]
            .iter()
            .map(|name| (name.to_string(), ValueType::Numeric))
            .collect();
        let def = crate::defs::catalog::create_definition(&pool, text, &columns)
            .await
            .expect(text);
        let floors = crate::defs::floor::Floors::of_this_binary();
        let catalog = crate::capture::columns::load_catalog(&checker)
            .await
            .expect("catalog");
        // The install records the baseline.
        let spec = crate::capture::columns::capture_spec(&checker, &catalog, "public.s")
            .await
            .expect("spec");
        let installed = crate::capture::install::install(
            &mut checker,
            crate::config::DEFAULT_SCHEMA,
            &spec,
            None,
        )
        .await
        .expect("install");
        assert!(
            matches!(installed, crate::capture::install::Progress::Done(true)),
            "installed"
        );
        // As if its build had finished.
        checker
            .execute(
                "update transform_definitions set status = 'live' where id = $1",
                &[&def.id],
            )
            .await
            .expect("live");

        // The pass's earlier checks saw the table as it was; `inside`
        // commits before its baseline check reads the live catalog.
        checker.batch_execute(inside).await.expect(inside);
        check(
            &mut checker,
            crate::config::DEFAULT_SCHEMA,
            &floors,
            &catalog,
            "public.s",
        )
        .await
        .expect("the check inside the change");
        checker.batch_execute(after).await.expect(after);

        let catalog = crate::capture::columns::load_catalog(&checker)
            .await
            .expect("catalog");
        let paused = check(
            &mut checker,
            crate::config::DEFAULT_SCHEMA,
            &floors,
            &catalog,
            "public.s",
        )
        .await
        .expect("the next pass's check");
        assert!(!paused, "a column back under its name pauses nobody");
        checker
            .query_one(
                "select status from transform_definitions where id = $1",
                &[&def.id],
            )
            .await
            .expect("status")
            .get(0)
    }

    /// #2312: a read column dropped after the pass's missing-column check
    /// read the catalog, and added again before the next pass. The check
    /// that finds it gone keeps its row, so the next pass's check finds the
    /// new `attnum` and rebuilds the reader; forgetting the row left the
    /// reader live over the old values.
    #[tokio::test]
    async fn a_read_column_dropped_inside_a_pass_and_added_again_rebuilds_its_reader() {
        let status = status_after_a_change_inside_a_pass(
            "create table public.s (id bigint primary key, x numeric); \
             insert into public.s values (1, 5)",
            "TRANSFORM r FROM public.s SELECT x AS v",
            "alter table public.s drop column x",
            "alter table public.s add column x numeric",
        )
        .await;
        assert_eq!(
            status, "backfilling",
            "the re-added column rebuilds its reader"
        );
    }

    /// A key column no field names is read by every reader: dropped inside
    /// a pass and added again as the key, every row's key is new.
    #[tokio::test]
    async fn a_key_column_dropped_inside_a_pass_and_added_again_rebuilds_its_reader() {
        let status = status_after_a_change_inside_a_pass(
            "create table public.s (id bigint primary key, x numeric); \
             insert into public.s values (7, 5)",
            "TRANSFORM r FROM public.s SELECT x AS v",
            "alter table public.s drop column id",
            "alter table public.s add column id bigserial primary key",
        )
        .await;
        assert_eq!(
            status, "backfilling",
            "the re-added key rebuilds its reader"
        );
    }

    /// A table renamed away inside a pass and back before the next keeps
    /// its baseline: a column dropped and added again meanwhile is seen.
    #[tokio::test]
    async fn a_table_renamed_away_inside_a_pass_keeps_its_baseline() {
        let status = status_after_a_change_inside_a_pass(
            "create table public.s (id bigint primary key, x numeric); \
             insert into public.s values (1, 5)",
            "TRANSFORM r FROM public.s SELECT x AS v",
            "alter table public.s rename to s_away",
            "alter table public.s_away rename to s; \
             alter table public.s drop column x; \
             alter table public.s add column x numeric",
        )
        .await;
        assert_eq!(
            status, "backfilling",
            "the re-added column rebuilds its reader"
        );
    }

    /// A table renamed away inside a pass keeps its key column's row too,
    /// though no reader names it and the key can't be read at a name that
    /// is gone: back under its name with the key dropped and added again,
    /// every row's key is new.
    #[tokio::test]
    async fn a_table_renamed_away_inside_a_pass_keeps_its_key_column_baseline() {
        let status = status_after_a_change_inside_a_pass(
            "create table public.s (id bigint primary key, x numeric); \
             insert into public.s values (7, 5)",
            "TRANSFORM r FROM public.s SELECT x AS v",
            "alter table public.s rename to s_away",
            "alter table public.s_away rename to s; \
             alter table public.s drop column id; \
             alter table public.s add column id bigserial primary key",
        )
        .await;
        assert_eq!(
            status, "backfilling",
            "the re-added key rebuilds its reader"
        );
    }

    /// A key column no field names, dropped and added again as the key
    /// between two passes, rebuilds its readers: every row's key is new.
    #[tokio::test]
    async fn a_key_column_dropped_and_added_again_between_passes_rebuilds_its_reader() {
        let status = status_after_a_change_inside_a_pass(
            "create table public.s (id bigint primary key, x numeric); \
             insert into public.s values (7, 5)",
            "TRANSFORM r FROM public.s SELECT x AS v",
            "select 1",
            "alter table public.s drop column id; \
             alter table public.s add column id bigserial primary key",
        )
        .await;
        assert_eq!(
            status, "backfilling",
            "the re-added key rebuilds its reader"
        );
    }

    /// A read column dropped inside a pass and never added again holds the
    /// table for one pass: the next pass's missing-column check pauses its
    /// reader, a reader paused already included, and the check after that
    /// forgets the row and holds nothing.
    #[tokio::test]
    async fn a_read_column_dropped_inside_a_pass_is_held_until_its_reader_pauses() {
        for status in ["live", "paused"] {
            let cluster = testkit::TestCluster::start();
            let db = cluster.create_isolated_database().await;
            let config = crate::config::Config::from_dsn(db.dsn().to_string()).expect("config");
            let pool = crate::pool::Pool::new(&config).expect("pool");
            let (mut checker, connection) =
                tokio_postgres::connect(db.dsn(), tokio_postgres::NoTls)
                    .await
                    .expect("connect");
            tokio::spawn(async move {
                let _ = connection.await;
            });
            let schema = crate::config::DEFAULT_SCHEMA;
            checker
                .batch_execute(&format!(
                    "set search_path to {schema}, public; \
                     create table public.s (id bigint primary key, x numeric)"
                ))
                .await
                .expect("source");
            let columns: std::collections::HashMap<String, crate::defs::ast::ValueType> =
                ["id", "x"]
                    .iter()
                    .map(|name| (name.to_string(), crate::defs::ast::ValueType::Numeric))
                    .collect();
            let text = "TRANSFORM r FROM public.s SELECT x AS v";
            let def = crate::defs::catalog::create_definition(&pool, text, &columns)
                .await
                .expect(text);
            let floors = crate::defs::floor::Floors::of_this_binary();
            let load = async |checker: &Client| {
                crate::capture::columns::load_catalog(checker)
                    .await
                    .expect("catalog")
            };
            let catalog = load(&checker).await;
            let spec = crate::capture::columns::capture_spec(&checker, &catalog, "public.s")
                .await
                .expect("spec");
            let installed = crate::capture::install::install(&mut checker, schema, &spec, None)
                .await
                .expect("install");
            assert!(
                matches!(installed, crate::capture::install::Progress::Done(true)),
                "installed"
            );
            checker
                .execute(
                    "update transform_definitions set status = $2 where id = $1",
                    &[&def.id, &status],
                )
                .await
                .expect("status");
            let catalog = load(&checker).await;

            checker
                .batch_execute("alter table public.s drop column x")
                .await
                .expect("drop x");
            let check = async |checker: &mut Client, catalog: &CaptureCatalog| {
                check(checker, schema, &floors, catalog, "public.s")
                    .await
                    .expect("check")
            };
            assert!(check(&mut checker, &catalog).await, "{status}: held");
            let rows = recorded(&checker, "public.s").await.expect("rows");
            assert!(rows.keys().any(|(_, c)| c == "x"), "{status}: x kept");

            let catalog = load(&checker).await;
            assert!(
                crate::staging::schema_change::pause_readers_of_missing(
                    &mut checker,
                    schema,
                    &catalog,
                    "public.s"
                )
                .await
                .expect("missing"),
                "{status}: the next pass pauses the reader"
            );
            let catalog = load(&checker).await;
            assert!(
                catalog.definitions.iter().all(|r| r.capture_failed),
                "{status}: the reader is paused for the column"
            );
            assert!(
                !check(&mut checker, &catalog).await,
                "{status}: nothing held"
            );
            let rows = recorded(&checker, "public.s").await.expect("rows");
            assert!(!rows.keys().any(|(_, c)| c == "x"), "{status}: x forgotten");
        }
    }

    /// A table left with no columns at all is not a silent stall: a pass
    /// pauses its readers for the missing columns, as for any other dropped
    /// read column, instead of holding the table for a check that never
    /// pauses them.
    #[tokio::test]
    async fn a_table_with_every_column_dropped_pauses_its_readers() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let config = crate::config::Config::from_dsn(db.dsn().to_string()).expect("config");
        let pool = crate::pool::Pool::new(&config).expect("pool");
        let (mut checker, connection) = tokio_postgres::connect(db.dsn(), tokio_postgres::NoTls)
            .await
            .expect("connect");
        tokio::spawn(async move {
            let _ = connection.await;
        });
        let schema = crate::config::DEFAULT_SCHEMA;
        checker
            .batch_execute(&format!(
                "set search_path to {schema}, public; \
                 create table public.s (id bigint primary key, x numeric)"
            ))
            .await
            .expect("source");
        let columns: std::collections::HashMap<String, crate::defs::ast::ValueType> = ["id", "x"]
            .iter()
            .map(|name| (name.to_string(), crate::defs::ast::ValueType::Numeric))
            .collect();
        let text = "TRANSFORM r FROM public.s SELECT x AS v";
        let def = crate::defs::catalog::create_definition(&pool, text, &columns)
            .await
            .expect(text);
        let desired = ["public.s".to_string()];
        let pass = async |checker: &mut Client| {
            crate::capture::reconcile::reconcile(
                checker,
                schema,
                &desired,
                std::time::Instant::now() + std::time::Duration::from_secs(30),
            )
            .await
            .expect("pass")
        };
        let outcome = pass(&mut checker).await;
        assert!(outcome.captured.contains("public.s"), "{outcome:?}");
        checker
            .execute(
                "update transform_definitions set status = 'live' where id = $1",
                &[&def.id],
            )
            .await
            .expect("live");

        checker
            .batch_execute("alter table public.s drop column x, drop column id")
            .await
            .expect("drop every column");
        for _ in 0..3 {
            let _ = pass(&mut checker).await;
        }
        let catalog = crate::capture::columns::load_catalog(&checker)
            .await
            .expect("catalog");
        assert!(
            catalog.definitions.iter().all(|r| r.capture_failed),
            "the reader is paused for its missing columns"
        );
    }
}
