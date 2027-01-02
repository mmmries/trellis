//! Target-table DDL for a 1-1 [`TransformDef`].
//!
//! Also the key contract: how a table's key is read ([`source_primary_key`],
//! [`identity_key_columns`]) and how one row's key renders as text
//! ([`pk_key_sql_expr`]/[`join_pk_key`], decoded by [`split_pk_key`]). Every
//! producer and consumer of key text goes through those, at any arity.
//!
//! The target table is named `def.target` and lives in the target schema
//! (`Config::target_schema`), never on the source table
//! (`docs/data-flow.md#capture-by-triggers`). SQL names it through
//! [`qualified_target_table`]: no Trellis session has the target schema on
//! its `search_path` (ADR-0011).
//!
//! A 1-1 target mirrors its source's key ([`pk_columns_ddl`]): a `primary
//! key`, or `unique nulls not distinct` when a key column is nullable. Which
//! key a table is keyed by is ADR-0026
//! (`docs/transforms.md#the-key-a-transform-keys-each-table-by`). Every key
//! column's type must be
//! [text-stable](super::join_key_types::is_text_stable_join_key_type), the
//! allowlist a `JOIN` key is held to, since every consumer compares the key
//! as `::text`.
//!
//! A calculated field's column takes its inferred [`super::ast::ValueType`]
//! ([`super::validate::infer_field_types`]); a passthrough takes its source
//! column's copy type ([`field_column_pg_types`], ADR-0020).

use std::borrow::Cow;
use std::collections::HashMap;
use std::fmt;

use tokio_postgres::GenericClient;
use tokio_postgres::types::Type;

use crate::error_code::{self, ErrorCode, ErrorId, SharedCondition};
use crate::pool::{Pool, quote_ident};

use super::ast::{FieldDef, KeySpace, TransformDef, ValueType};
use super::validate::ValidationError;

/// The Postgres column type for a calculated field or grouping column of a
/// given [`ValueType`]: the crate's one type-name table (target DDL, the
/// ledger's DDL, the backfill's casts).
///
/// A [`Cow`] because [`PgType::Enum`] renders the name of its own enum type
/// ([`PgType::sql_type_name`]); every other family is a fixed keyword.
pub(crate) fn pg_type_name(value_type: ValueType) -> Cow<'static, str> {
    match value_type {
        ValueType::Numeric => Cow::Borrowed("numeric"),
        // A derived integer or float column is declared with the width
        // Postgres gives the same expression, not `numeric`.
        ValueType::Integer(width) => Cow::Borrowed(width.pg_name()),
        ValueType::Float(width) => Cow::Borrowed(width.pg_name()),
        ValueType::Text => Cow::Borrowed("text"),
        ValueType::Boolean => Cow::Borrowed("boolean"),
        ValueType::Uuid => Cow::Borrowed("uuid"),
        // `sql_type_name`, not `PgType::name` (the persisted token):
        // `Unrecognized` has no Postgres type keyword and renders as `text`.
        ValueType::Other(pg_type) => pg_type.sql_type_name(),
    }
}

/// The source column a bare passthrough/rename field reads, if `field`'s
/// expression is exactly a reference to one source column (`SELECT author AS
/// author` or `SELECT author AS foo`): the only shape whose target column
/// takes the source column's concrete type. `None` for any other expression,
/// which takes [`pg_type_name`] of its inferred [`ValueType`].
///
/// Resolves as [`super::validate`] does: a reference to another calculated
/// field that shares a source column's name is that field, not a passthrough.
pub(crate) fn passthrough_source_column<'a>(
    field: &'a FieldDef,
    def: &TransformDef,
    source_columns: &HashMap<String, ValueType>,
) -> Option<&'a str> {
    field
        .passthrough_column(&def.fields)
        .filter(|name| source_columns.contains_key(*name))
}

/// The source table's primary key, as introspected from `pg_catalog`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PrimaryKeyColumn {
    pub name: String,
    /// The column's Postgres type as a copy declares it, rendered by
    /// `defs::copy_type::type_sql`: no modifier, and schema-qualified unless
    /// it is a `pg_catalog` type. Catalog text, safe to interpolate into DDL.
    pub data_type: String,
    /// Whether this key column is **encoded**: a `NULL` renders as
    /// `chr(1)` and a real `chr(1)` is doubled ([`encode_key_part`]). Every
    /// reader treats an encoded column as one that can hold `NULL`.
    ///
    /// It is the table's recorded encoding (`definition_keys.encoded_columns`,
    /// [`super::recorded_keys`]), never the live catalog's nullability, so a
    /// `SET NOT NULL` or `DROP NOT NULL` doesn't change how a staged or
    /// stored key decodes (#2147). A record encodes every key column when
    /// the key's index is `UNIQUE … NULLS NOT DISTINCT`, and none otherwise:
    /// so `false` for every `PRIMARY KEY` column and for a plain `UNIQUE`
    /// index over `NOT NULL` columns, and `true` for a user table's `KEY
    /// (...)` on a `NULLS NOT DISTINCT` index (ADR-0026), the grouping
    /// columns [`create_aggregate_target_table`] puts on an aggregate
    /// target, and the same columns of a 1-1 target over either
    /// ([`target_table_ddl`]). A table with no record takes the same rule
    /// from its index.
    pub nullable: bool,
    /// The collation the key's index orders this column by, as a quoted,
    /// qualified name ready to interpolate after `collate`
    /// (`pg_catalog."default"`, `pg_catalog."C"`), or `None` for a type
    /// with no collation (`integer`, `uuid`).
    ///
    /// Every `(lo, hi]` range a build compares this column against names it
    /// explicitly ([`PrimaryKeyColumn::ordered`]). A build plans
    /// its ranges in one transaction and reads them in later ones, and an
    /// `alter column … type text collate …` between the two reorders the
    /// column under the ranges, so a build records the collations it
    /// planned under (`backfill_chunks.key_collations`) and every later read
    /// of its ranges compares under those ([`pin_key_collations`]). Naming
    /// the index's own collation, not `"C"`, keeps the index range scan: a
    /// comparison under any other collation can't use the index.
    pub collation: Option<String>,
}

impl PrimaryKeyColumn {
    /// `expr`, a reference to this column, as an ordering operand: under
    /// [`collation`](Self::collation) when the column has one.
    pub(crate) fn ordered(&self, expr: &str) -> String {
        match &self.collation {
            Some(collation) => format!("{expr} collate {collation}"),
            None => expr.to_string(),
        }
    }
}

/// `pk`'s collations, in key order, as a build records them with its ranges
/// ([`PrimaryKeyColumn::collation`]).
pub(crate) fn key_collations(pk: &[PrimaryKeyColumn]) -> Vec<Option<String>> {
    pk.iter().map(|c| c.collation.clone()).collect()
}

/// Pins `pk`, the source's key as read now, to `recorded`, the collations
/// its build planned its ranges under ([`PrimaryKeyColumn::collation`]),
/// so a range planned before an `alter column … collate …`
/// still selects exactly the keys it did. A column only takes a recorded
/// collation when it has one now as well: a column whose type changed to or
/// from a collatable one orders by its type, which a collation can't pin.
/// `None` (a build with nothing recorded) and a key of another arity, which
/// can't decode the build's bounds anyway, leave `pk` as it is.
pub(crate) fn pin_key_collations(pk: &mut [PrimaryKeyColumn], recorded: Option<&[Option<String>]>) {
    let Some(recorded) = recorded else {
        return;
    };
    if recorded.len() != pk.len() {
        return;
    }
    for (column, collation) in pk.iter_mut().zip(recorded) {
        if column.collation.is_some() && collation.is_some() {
            column.collation.clone_from(collation);
        }
    }
}

/// Why target-table DDL could not be generated or executed.
#[derive(Debug)]
#[non_exhaustive]
pub enum DdlError {
    /// The source table has no primary key, and the definition names no
    /// `KEY (...)` for it (ADR-0026).
    NoPrimaryKey { source_table: String },
    /// The table's primary key is deferrable (`DEFERRABLE`, initially
    /// immediate or deferred), and the definition names no `KEY (...)` for
    /// it: a deferrable key can hold duplicates inside a transaction, so
    /// Trellis doesn't key a table by one (ADR-0026).
    DeferrablePrimaryKey {
        table: String,
        /// The primary key's constraint name.
        constraint: String,
        /// Its key columns, in key order.
        key: Vec<String>,
    },
    /// A definition names a `KEY (...)` for another transform's target,
    /// which is keyed by the key Trellis gave it (ADR-0026).
    KeyOnTrellisTarget { table: String, key: Vec<String> },
    /// No unique index backs a definition's `KEY (...)` for `table`: none
    /// is a valid, immediate, non-partial unique index over exactly those
    /// columns and no expression, each under its type's default operator
    /// class and its own collation, with every column `NOT NULL` or the index
    /// `NULLS NOT DISTINCT` (ADR-0026).
    KeyNotBacked {
        table: String,
        key: Vec<String>,
        /// Each unique index the table has, as for
        /// [`DdlError::RecordedKeyMissing`].
        indexes: Vec<String>,
        /// Whether `table` is partitioned, whose unique indexes must hold
        /// the partition key.
        partitioned: bool,
    },
    /// A table is keyed one way for every transform that reads it, and
    /// another definition (`reader`, its target) keys `table` by `theirs`,
    /// not `written` (ADR-0026).
    KeyDiffersFromReaders {
        table: String,
        written: super::source_key::KeyForm,
        theirs: super::source_key::KeyForm,
        reader: String,
    },
    /// `table` has no valid primary key or qualifying unique index over the
    /// key columns Trellis recorded for it (`definition_keys`,
    /// `defs::recorded_keys`): the index was dropped, or a restore never
    /// created it. Trellis doesn't key the table by another index instead.
    RecordedKeyMissing {
        table: String,
        /// The recorded key columns, in key order.
        recorded: Vec<String>,
        /// Each unique index the table has now, as `name (columns)` with
        /// what keeps it from serving (`invalid`, `partial`, ...).
        indexes: Vec<String>,
        /// Whether `table` is a Trellis target, whose key comes from its
        /// definition: only its index coming back repairs it. A user table's
        /// readers can instead take its primary key now on `RESUME`.
        trellis_target: bool,
    },
    /// A resume found `table`'s key changed since Trellis recorded it
    /// (`recorded`): its primary key was redefined or the table created
    /// again. A re-recorded key is the table's primary key, and it has none:
    /// Trellis doesn't take another unique index as its key.
    NoPrimaryKeyToRecord {
        table: String,
        /// The key columns recorded before the change, in key order.
        recorded: Vec<String>,
        /// Each unique index the table has now, as for
        /// [`DdlError::RecordedKeyMissing`].
        indexes: Vec<String>,
    },
    /// A composite key's text (U+001F-joined) split into a different number
    /// of parts than the source table's key has columns: stale staged data
    /// from before a key shape change, or a bug in whatever produced the
    /// string.
    MalformedCompositeKey {
        source_table: String,
        key: String,
        expected_arity: usize,
        actual_arity: usize,
    },
    /// A key column of the source table has a type off the key-type
    /// allowlist. Trellis compares keys as `::text`, so a type whose equal
    /// values render two ways (`numeric`: `1.0` vs `1.00`; `interval`:
    /// `'1 day'` vs `'24 hours'`) would miss or duplicate target rows. The
    /// same rule as [`ValidationError::JoinUnsupportedKeyType`]'s for `JOIN`
    /// keys.
    UnsupportedPrimaryKeyType {
        source_table: String,
        column: String,
        pg_type: String,
    },
    /// `def`'s calculated fields failed type inference: it reached DDL
    /// generation without passing validation against the same source
    /// columns.
    InvalidDefinition(ValidationError),
    /// Substituting an aggregate definition's references to its other
    /// fields failed: a cyclic alias chain or an oversized expansion.
    /// Validation refuses a cycle first, so a validated definition doesn't
    /// reach this. Boxed because `BackfillError` holds a [`DdlError`] in
    /// turn.
    AliasSubstitution(Box<super::backfill::BackfillError>),
    /// An aggregate definition the group basis doesn't route reached target
    /// DDL. Define refuses every such aggregate by family before it gets
    /// here, so this is a definition that skipped validation.
    UnroutedAggregate { target: String },
    /// `columns` of `table`, key columns Postgres reads as `NOT NULL` and
    /// the table's recorded key renders raw, hold a `NULL`: a `NOT NULL`
    /// that doesn't hold (Postgres 18 can validate one over a `NOT VALID`,
    /// `NULL`-holding partition) (#2217).
    NullInNotNullKey { table: String, columns: Vec<String> },
    /// `columns` of `table` can hold `NULL` now, and the key Trellis
    /// recorded for it renders them raw: a `DROP NOT NULL` on a key recorded
    /// before its encoding was recorded (#2147, #2217).
    RawKeyNowNullable { table: String, columns: Vec<String> },
    /// A direct Postgres protocol/query error.
    Db(tokio_postgres::Error),
    /// Acquiring a connection from the pool failed.
    Pool(crate::error::Error),
}

impl DdlError {
    /// This error's stable, coarse [`ErrorCode`] category (ADR-0008). A
    /// variant that wraps another error reports that error's category.
    pub fn code(&self) -> ErrorCode {
        match self {
            // The source table's key can't identify its rows: a rejected
            // definition.
            DdlError::NoPrimaryKey { .. }
            | DdlError::DeferrablePrimaryKey { .. }
            | DdlError::KeyOnTrellisTarget { .. }
            | DdlError::KeyNotBacked { .. }
            | DdlError::KeyDiffersFromReaders { .. }
            | DdlError::UnsupportedPrimaryKeyType { .. }
            | DdlError::RecordedKeyMissing { .. }
            | DdlError::NoPrimaryKeyToRecord { .. }
            | DdlError::NullInNotNullKey { .. }
            | DdlError::RawKeyNowNullable { .. } => ErrorCode::Validation,
            // Staged-data corruption or a provenance bug, not a rejection of
            // the current call's input.
            DdlError::MalformedCompositeKey { .. } | DdlError::UnroutedAggregate { .. } => {
                ErrorCode::Internal
            }
            DdlError::InvalidDefinition(err) => err.code(),
            DdlError::AliasSubstitution(err) => err.code(),
            DdlError::Db(err) => error_code::classify_pg_error(err),
            DdlError::Pool(err) => err.code(),
        }
    }

    /// This error's stable per-error code, the one its message starts with
    /// ([`ErrorId`]). A variant that wraps another error reports that
    /// error's code.
    pub fn error_id(&self) -> ErrorId {
        match self {
            DdlError::NoPrimaryKey { .. } => SharedCondition::NoPrimaryKey.error_id(),
            DdlError::DeferrablePrimaryKey { .. } => ErrorId(114),
            DdlError::KeyOnTrellisTarget { .. } => ErrorId(115),
            DdlError::KeyNotBacked { .. } => ErrorId(116),
            DdlError::KeyDiffersFromReaders { .. } => ErrorId(117),
            DdlError::RecordedKeyMissing { .. } => ErrorId(118),
            DdlError::NoPrimaryKeyToRecord { .. } => ErrorId(119),
            DdlError::MalformedCompositeKey { .. } => ErrorId(120),
            DdlError::UnsupportedPrimaryKeyType { .. } => ErrorId(121),
            DdlError::InvalidDefinition(err) => err.error_id(),
            DdlError::AliasSubstitution(err) => err.error_id(),
            DdlError::UnroutedAggregate { .. } => ErrorId(122),
            DdlError::NullInNotNullKey { .. } => SharedCondition::NullInNotNullKey.error_id(),
            DdlError::RawKeyNowNullable { .. } => SharedCondition::RawKeyNowNullable.error_id(),
            DdlError::Db(..) => ErrorId(123),
            DdlError::Pool(err) => err.error_id(),
        }
    }
}

/// "its unique indexes are ...", or that it has none, for a key refusal.
fn found_indexes(indexes: &[String]) -> String {
    if indexes.is_empty() {
        "it has no unique index".to_string()
    } else {
        format!("its unique indexes are {}", indexes.join(", "))
    }
}

/// The remedy for `table`'s deferrable primary key (`constraint`, over
/// `key`): recreate it not deferrable, in one statement, or key the table by
/// a `KEY (...)` over a non-deferrable unique index. Postgres can't alter a
/// primary key's deferrability in place (`ALTER CONSTRAINT` refuses one).
fn deferrable_key_remedy(table: &str, constraint: &str, key: &[String]) -> String {
    format!(
        "Recreate it not deferrable, in one statement (ALTER TABLE {table} DROP CONSTRAINT \
         {constraint}, ADD PRIMARY KEY ({})), or key the table by KEY (column, ...) over a \
         unique index that isn't deferrable",
        key.join(", ")
    )
}

/// `columns` as a quoted list: `"a", "b"`.
fn quoted_columns(columns: &[String]) -> String {
    columns
        .iter()
        .map(|c| format!("{c:?}"))
        .collect::<Vec<_>>()
        .join(", ")
}

/// The cause of [`SharedCondition::NullInNotNullKey`] and the source fix,
/// without a code or the step after it: every report of it (a refusal, a
/// pause, a `self_check`) says the same.
pub(crate) fn null_in_not_null_key(table: &str, columns: &[String]) -> String {
    format!(
        "key column {} of {table} holds NULL although Postgres reads it as NOT NULL (on \
         Postgres 18, SET NOT NULL on a partitioned table can validate over a NOT VALID \
         partition holding NULL), and Trellis renders that column raw, so the NULL can't be \
         keyed. Remove the NULLs, or fix the partition (DETACH it, or VALIDATE CONSTRAINT \
         its NOT NULL)",
        quoted_columns(columns)
    )
}

/// The cause of [`SharedCondition::RawKeyNowNullable`], without a code or
/// a remedy.
pub(crate) fn raw_key_now_nullable(table: &str, columns: &[String]) -> String {
    format!(
        "key column {} of {table} can hold NULL now (DROP NOT NULL), and the key Trellis \
         recorded for {table} renders it raw, so a NULL in it can't be keyed",
        quoted_columns(columns)
    )
}

crate::error_code::coded_display!(DdlError);

impl crate::error_code::Message for DdlError {
    fn fmt_message(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            DdlError::NoPrimaryKey { source_table } => write!(
                f,
                "source table '{source_table}' has no primary key. Name the key Trellis keys \
                 it by with KEY (column, ...) directly after the table, backed by a unique \
                 index over exactly those columns, or add one (ALTER TABLE ... ADD PRIMARY \
                 KEY, or ADD PRIMARY KEY USING INDEX over an existing unique index)"
            ),
            DdlError::DeferrablePrimaryKey {
                table,
                constraint,
                key,
            } => write!(
                f,
                "the primary key of '{table}' ({}) is deferrable, and Trellis doesn't key a \
                 table by a deferrable key: one can hold duplicate keys inside a transaction. \
                 {}",
                key.join(", "),
                deferrable_key_remedy(table, constraint, key)
            ),
            DdlError::KeyOnTrellisTarget { table, key } => write!(
                f,
                "KEY ({}) names a key for '{table}', which is another transform's target: \
                 Trellis keys a target by the key it gave it (its group key, or a 1-1 \
                 target's primary key); remove the KEY",
                key.join(", ")
            ),
            DdlError::KeyNotBacked {
                table,
                key,
                indexes,
                partitioned,
            } => {
                write!(
                    f,
                    "no unique index backs KEY ({}) on '{table}': it needs a valid, \
                     immediate (not deferrable), non-partial unique index over exactly those \
                     columns and no expression, each under its type's default operator class \
                     and its own collation, with every column NOT NULL or the index \
                     NULLS NOT DISTINCT; {}. Create one (create unique index concurrently \
                     ... on {table} ({}))",
                    key.join(", "),
                    found_indexes(indexes),
                    key.join(", ")
                )?;
                if *partitioned {
                    write!(
                        f,
                        ". A partitioned table's unique index must hold its partition key, \
                         so the KEY must name the partition key's columns too"
                    )?;
                }
                Ok(())
            }
            DdlError::KeyDiffersFromReaders {
                table,
                written,
                theirs,
                reader,
            } => write!(
                f,
                "'{table}' is keyed by {theirs} for its other transforms ({reader}), and a \
                 table is keyed one way for every transform that reads it: write {} after \
                 it here, not {written}",
                match theirs {
                    super::source_key::KeyForm::PrimaryKey => "no KEY".to_string(),
                    other => other.to_string(),
                }
            ),
            DdlError::RecordedKeyMissing {
                table,
                recorded,
                indexes,
                trellis_target,
            } => {
                write!(
                    f,
                    "table '{table}' has no valid primary key or unique index over the key \
                     Trellis recorded for it ({}), and Trellis doesn't key its rows by \
                     another one; {}. ",
                    recorded.join(", "),
                    found_indexes(indexes)
                )?;
                if *trellis_target {
                    write!(
                        f,
                        "It is a Trellis target, keyed by its definition: create a unique \
                         index over exactly those columns again (`unique nulls not distinct` \
                         if one can be NULL), or drop the transform and define it again"
                    )
                } else {
                    write!(
                        f,
                        "RESUME an aggregate or JOIN transform reading it to take the table's \
                         primary key as its key now, or create a primary key or unique index \
                         over exactly those columns again (a table its transforms key by \
                         KEY (...) needs a unique index over that key again)"
                    )
                }
            }
            DdlError::NoPrimaryKeyToRecord {
                table,
                recorded,
                indexes,
            } => write!(
                f,
                "the key of table '{table}' changed since Trellis recorded it ({}): its \
                 primary key was redefined or the table created again. A resume takes the \
                 table's primary key as its key now, and it has none; Trellis doesn't take \
                 another unique index as a key ({}). Add a primary key and resume again, or \
                 drop the transform and define it again",
                recorded.join(", "),
                found_indexes(indexes)
            ),
            DdlError::MalformedCompositeKey {
                source_table,
                key,
                expected_arity,
                actual_arity,
            } => write!(
                f,
                "source table '{source_table}' has a {expected_arity}-column primary key, but \
                 staged key '{key}' decodes to {actual_arity} part(s)"
            ),
            DdlError::UnsupportedPrimaryKeyType {
                source_table,
                column,
                pg_type,
            } => write!(
                f,
                "source table '{source_table}' has primary key {column} ({pg_type}), a type \
                 whose equality isn't text-stable, so the apply/backfill paths (which \
                 compare primary keys as text) would silently diverge from the Postgres \
                 oracle's typed equality; supported primary key types are {} and enum types \
                 (see docs/type-support.md)",
                super::join_key_types::supported_join_key_types()
            ),
            DdlError::UnroutedAggregate { target } => write!(
                f,
                "cannot generate target-table DDL: aggregate '{target}' is not one the group \
                 basis keeps"
            ),
            DdlError::InvalidDefinition(err) => {
                write!(f, "cannot generate target-table DDL: {}", err.message())
            }
            DdlError::AliasSubstitution(err) => write!(
                f,
                "cannot generate target-table DDL: calculated-field alias substitution \
                 error: {}",
                err.message()
            ),
            DdlError::Db(err) => {
                write!(f, "target-table DDL database error: ")?;
                crate::error::write_pg_error(f, err)
            }
            // `err` already says what failed (a pool checkout reads
            // "failed to acquire a connection: ...").
            DdlError::Pool(err) => err.fmt_message(f),
            DdlError::NullInNotNullKey { table, columns } => {
                f.write_str(&null_in_not_null_key(table, columns))?;
                f.write_str(", then define it again")
            }
            DdlError::RawKeyNowNullable { table, columns } => {
                f.write_str(&raw_key_now_nullable(table, columns))?;
                f.write_str(
                    ". PAUSE TRANSFORM and RESUME a transform that reads it (RESUME one paused \
                     already), which records the key again so that it encodes NULL, then define \
                     this again",
                )
            }
        }
    }
}

impl std::error::Error for DdlError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            DdlError::NoPrimaryKey { .. }
            | DdlError::DeferrablePrimaryKey { .. }
            | DdlError::KeyOnTrellisTarget { .. }
            | DdlError::KeyNotBacked { .. }
            | DdlError::KeyDiffersFromReaders { .. }
            | DdlError::RecordedKeyMissing { .. }
            | DdlError::NoPrimaryKeyToRecord { .. }
            | DdlError::UnsupportedPrimaryKeyType { .. }
            | DdlError::MalformedCompositeKey { .. }
            | DdlError::UnroutedAggregate { .. }
            | DdlError::NullInNotNullKey { .. }
            | DdlError::RawKeyNowNullable { .. } => None,
            DdlError::InvalidDefinition(err) => Some(err),
            DdlError::AliasSubstitution(err) => Some(err),
            DdlError::Db(err) => Some(err),
            DdlError::Pool(err) => Some(err),
        }
    }
}

impl From<tokio_postgres::Error> for DdlError {
    fn from(err: tokio_postgres::Error) -> Self {
        DdlError::Db(err)
    }
}

impl From<crate::error::Error> for DdlError {
    fn from(err: crate::error::Error) -> Self {
        DdlError::Pool(err)
    }
}

impl From<ValidationError> for DdlError {
    fn from(err: ValidationError) -> Self {
        DdlError::InvalidDefinition(err)
    }
}

impl From<super::backfill::BackfillError> for DdlError {
    fn from(err: super::backfill::BackfillError) -> Self {
        DdlError::AliasSubstitution(Box::new(err))
    }
}

/// SQL text, for the `pg_attribute` row aliased `$a`: whether the column
/// can't hold `NULL`. `attnotnull` alone doesn't say it: on Postgres 18 a
/// `NOT NULL … NOT VALID` constraint sets it while existing rows may still
/// hold `NULL` (its `pg_constraint` row, `contype = 'n'`, is
/// `convalidated = false`). Every key read takes nullability from this, so
/// such a column is nullable until `VALIDATE CONSTRAINT` runs. Before 18 no
/// `contype = 'n'` row exists and this is `attnotnull`.
macro_rules! not_null_sql {
    ($a:literal) => {
        concat!(
            "(",
            $a,
            ".attnotnull and not exists (select 1 from pg_catalog.pg_constraint nn \
             where nn.conrelid = ",
            $a,
            ".attrelid and nn.contype = 'n' and not nn.convalidated and ",
            $a,
            ".attnum = any(nn.conkey)))"
        )
    };
}
pub(crate) use not_null_sql;

/// The key `source_table` (an unquoted `schema.table`, [`regclass_arg`]) is
/// keyed by: its `identity_key_columns`, in key order, each column's type
/// admitted by the key-type allowlist ([`DdlError::UnsupportedPrimaryKeyType`]
/// otherwise), since every caller compares the key as `::text`. Refuses a
/// table with no key ([`DdlError::NoPrimaryKey`]). Define decides which key
/// that is (`source_key::admitted_key`, ADR-0026); this reads it.
pub async fn source_primary_key(
    pool: &Pool,
    source_table: &str,
) -> Result<Vec<PrimaryKeyColumn>, DdlError> {
    let client = pool.get().await?;
    source_primary_key_in_txn(&**client, source_table).await
}

/// [`source_primary_key`] on the caller's client, for a caller inside an open
/// transaction. Taking a second pooled connection mid-transaction can
/// deadlock the pool (N concurrent defines on N connections each waiting for
/// one more), and this read must see what the transaction sees (its locks
/// and its own writes).
pub(crate) async fn source_primary_key_in_txn(
    client: &impl GenericClient,
    source_table: &str,
) -> Result<Vec<PrimaryKeyColumn>, DdlError> {
    Ok(admitted_primary_key(client, source_table).await?.0)
}

/// [`source_primary_key`], or `None` when a read finds no relation at
/// `source_table`: the drain's key read ([`crate::staging::apply`]), for
/// which a table gone from its name is a drop, not a key it can't use.
/// Each of [`admitted_primary_key_at_name`]'s reads can see the table gone,
/// one after another resolved it (a rename between two of them), and
/// whichever sees it decides.
pub(crate) async fn source_primary_key_at_name(
    pool: &Pool,
    source_table: &str,
) -> Result<Option<Vec<PrimaryKeyColumn>>, DdlError> {
    let client = pool.get().await?;
    Ok(admitted_primary_key_at_name(&**client, source_table)
        .await?
        .map(|(columns, _)| columns))
}

/// [`source_primary_key_in_txn`] and, for each key column, the allowlist
/// entry that admitted its type ([`super::join_key_types::JoinKey`]), in the
/// key's column order. This is where the key type is admitted, and it runs
/// across awaits, outside [`super::floor::collect`]'s synchronous collector,
/// so it returns the entries for the definition's floor
/// ([`super::floor::of_live`]) instead of recording them. The columns can
/// only be admitted by an entry, so a type can't join the allowlist without
/// declaring the release it arrived in. A table gone from its name has no
/// key ([`DdlError::NoPrimaryKey`]).
pub(crate) async fn admitted_primary_key(
    client: &impl GenericClient,
    source_table: &str,
) -> Result<(Vec<PrimaryKeyColumn>, Vec<super::join_key_types::JoinKey>), DdlError> {
    admitted_primary_key_at_name(client, source_table)
        .await?
        .ok_or_else(|| DdlError::NoPrimaryKey {
            source_table: source_table.to_string(),
        })
}

/// [`admitted_primary_key`], or `None` when a read finds no relation at
/// `source_table`.
async fn admitted_primary_key_at_name(
    client: &impl GenericClient,
    source_table: &str,
) -> Result<Option<(Vec<PrimaryKeyColumn>, Vec<super::join_key_types::JoinKey>)>, DdlError> {
    let columns = identity_key_columns(client, source_table).await?;
    if columns.is_empty() {
        // No key read and no table read look alike: tell them apart
        // before reporting the table keyless.
        let gone: bool = client
            .query_one(
                "select pg_catalog.to_regclass($1) is null",
                &[&regclass_arg(source_table)],
            )
            .await?
            .get(0);
        if gone {
            return Ok(None);
        }
        if let Some(missing) = super::recorded_keys::missing(client, source_table).await? {
            return Err(missing);
        }
        // A deferrable primary key is no key ([`identity_key_columns`]).
        if let Some(deferrable) =
            super::source_key::deferrable_primary_key(client, source_table).await?
        {
            return Err(deferrable);
        }
        return Err(DdlError::NoPrimaryKey {
            source_table: source_table.to_string(),
        });
    }
    #[cfg(any(test, feature = "test-util"))]
    test_hooks::between_key_reads(client, source_table).await;
    let Some(admitted_by) = admit_key_types_at_name(client, source_table, &columns).await? else {
        return Ok(None);
    };
    Ok(Some((columns, admitted_by)))
}

/// The allowlist entry that admits each of `columns`' types as a key of
/// `source_table`, in order ([`super::join_key_types::key_entry`] over
/// one [`super::live_table::LiveTable::read`]); refuses the first type it
/// doesn't admit ([`DdlError::UnsupportedPrimaryKeyType`]). Every key
/// Trellis keys a table by passes it: a primary key's and a declared `KEY`'s
/// (`super::source_key::admitted_key`). A table gone from its name has no
/// key ([`DdlError::NoPrimaryKey`]).
pub(crate) async fn admit_key_types(
    client: &impl GenericClient,
    source_table: &str,
    columns: &[PrimaryKeyColumn],
) -> Result<Vec<super::join_key_types::JoinKey>, DdlError> {
    admit_key_types_at_name(client, source_table, columns)
        .await?
        .ok_or_else(|| DdlError::NoPrimaryKey {
            source_table: source_table.to_string(),
        })
}

/// [`admit_key_types`], or `None` when the read finds no relation at
/// `source_table`: a table holding a key has a column, so a read of none is
/// a table gone, not a key column of a type off the allowlist.
async fn admit_key_types_at_name(
    client: &impl GenericClient,
    source_table: &str,
    columns: &[PrimaryKeyColumn],
) -> Result<Option<Vec<super::join_key_types::JoinKey>>, DdlError> {
    let live = super::live_table::LiveTable::read(client, source_table).await?;
    if live.columns.is_empty() {
        return Ok(None);
    }
    columns
        .iter()
        .map(|column| {
            let live = live.columns.get(&column.name);
            live.and_then(|live| {
                super::join_key_types::key_entry(live.info.type_oid, live.info.is_enum)
            })
            .ok_or_else(|| DdlError::UnsupportedPrimaryKeyType {
                source_table: source_table.to_string(),
                column: column.name.clone(),
                // A user type by its qualified name: a domain named
                // `"integer"` is not `integer`.
                pg_type: live
                    .map_or(column.data_type.as_str(), |live| live.qualified_display())
                    .to_string(),
            })
        })
        .collect::<Result<Vec<_>, _>>()
        .map(Some)
}

/// Test hooks into the key read ([`source_primary_key_at_name`]).
#[cfg(any(test, feature = "test-util"))]
pub mod test_hooks {
    use std::collections::HashMap;
    use std::sync::{Mutex, OnceLock};

    use tokio_postgres::GenericClient;

    fn hooks() -> &'static Mutex<HashMap<String, String>> {
        static HOOKS: OnceLock<Mutex<HashMap<String, String>>> = OnceLock::new();
        HOOKS.get_or_init(Default::default)
    }

    /// Runs `sql` once, on the reading connection, the next time a key read
    /// of `table` (an unquoted `schema.table`) has read its key columns and
    /// not yet their types: a rename between the two reads, deterministically.
    #[cfg_attr(not(feature = "internals"), allow(dead_code))]
    pub fn once_between_key_reads(table: &str, sql: &str) {
        hooks()
            .lock()
            .unwrap()
            .insert(table.to_string(), sql.to_string());
    }

    /// Like [`once_between_key_reads`], for a statement that fails: the
    /// transaction is left aborted, and the key read's next statement fails.
    #[cfg(test)]
    pub(crate) fn once_failing_between_key_reads(table: &str, sql: &str) {
        hooks()
            .lock()
            .unwrap()
            .insert(format!("failing:{table}"), sql.to_string());
    }

    pub(super) async fn between_key_reads(client: &impl GenericClient, table: &str) {
        let failing = hooks().lock().unwrap().remove(&format!("failing:{table}"));
        if let Some(sql) = failing {
            let _ = client.batch_execute(&sql).await;
        }
        let sql = hooks().lock().unwrap().remove(table);
        if let Some(sql) = sql {
            client
                .batch_execute(&sql)
                .await
                .expect("the between-key-reads hook's statement");
        }
    }
}

/// The catalog half of [`source_primary_key_in_txn`], with none of its
/// definition-time policy: `table`'s row-identity key columns, in key order,
/// each with its nullability. `table` is an unquoted `schema.table` identity
/// ([`regclass_arg`]). Empty when `table` has no such index; no key-type
/// gate.
///
/// The key is the one Trellis recorded for `table` (`definition_keys`,
/// [`super::recorded_keys`]): the valid primary key or qualifying unique
/// index whose key columns are exactly the recorded ones, whatever other
/// unique indexes the table has and in whatever order their OIDs fall. With
/// a record and no such index, it is empty: Trellis doesn't key a table by a
/// guess, and a build refuses, naming the indexes, while a resume re-records
/// or refuses ([`super::recorded_keys::decide`]). The index's key columns
/// match the record in any order, and the key is the record's order: a
/// declared `KEY (...)` is keyed in the order written, whichever equivalent
/// index backs it (ADR-0026). A record taken from a table since dropped is
/// no record of the table at the name now. A table with no record is keyed
/// by its `PRIMARY KEY`, else its oldest qualifying `UNIQUE` index (an
/// aggregate target's `UNIQUE NULLS NOT DISTINCT` grouping columns): define
/// records every table it keys by and refuses a user table with neither a
/// primary key nor a `KEY`, so only a Trellis target falls back.
///
/// A deferrable primary key or unique index, a partial unique index, and
/// one over an expression, is never the key: define refuses a table whose
/// primary key is deferrable ([`DdlError::DeferrablePrimaryKey`]). The key's columns are the index's key columns only: its
/// `INCLUDE` columns aren't part of it.
///
/// The record is read in the same statement as the index, so a caller pays
/// no extra round trip for it.
///
/// `intake::harness::enumerate_and_append` reads keys through this, ungated,
/// to enumerate every table under the key [`pk_key_sql_expr`] renders.
pub(crate) async fn identity_key_columns(
    client: &impl GenericClient,
    table: &str,
) -> Result<Vec<PrimaryKeyColumn>, tokio_postgres::Error> {
    identity_key_columns_over(client, table, None).await
}

/// [`identity_key_columns`] keyed by `over` instead of `table`'s record when
/// it is `Some`: the valid primary key or qualifying unique index whose key
/// columns are exactly those, or empty when `table` has none. A resume asks
/// it whether a record taken from a table at the same name still has its
/// index ([`super::recorded_keys::decide`]).
pub(crate) async fn identity_key_columns_over(
    client: &impl GenericClient,
    table: &str,
    over: Option<&[String]>,
) -> Result<Vec<PrimaryKeyColumn>, tokio_postgres::Error> {
    let over: Option<Vec<String>> = over.map(<[String]>::to_vec);
    let rows = client
        .query_typed(
            &format!(
                "with record as (
                 select k.key_columns, k.encoded_columns
                 from definition_keys k
                 where k.table_name = $2 and {}
             ),
             recorded as (
                 select coalesce($3::text[], (select key_columns from record)) as key_columns,
                        -- A record's encoding is the key's when the key is the
                        -- record's (#2147); a key read over other columns
                        -- (`over`) takes the encoding a record of it would.
                        case when $3::text[] is null
                             then (select encoded_columns from record) end as encoded_columns
             ),
             candidate as (
                 select i.indexrelid, i.indisprimary, i.indisvalid,
                        array(select a.attname::text
                              from unnest(i.indkey::int2[]) with ordinality k(attnum, ord)
                              join pg_attribute a
                                on a.attrelid = i.indrelid and a.attnum = k.attnum
                              where k.ord <= i.indnkeyatts
                              order by k.ord) as key_columns
                 from pg_index i
                 where i.indrelid = pg_catalog.to_regclass($1)
                   -- A deferrable key, primary or not, can hold duplicates
                   -- inside a transaction: it is never the key (ADR-0026).
                   and i.indimmediate
                   and (
                     i.indisprimary
                     or (
                       i.indisunique and i.indpred is null
                       -- An expression's values are no column a key can
                       -- name: an index over one is no row identity, even
                       -- when it also covers plain columns.
                       and i.indexprs is null
                       -- A plain (nulls-distinct) UNIQUE index doesn't reject
                       -- duplicate NULLs, so it isn't a true identity unless
                       -- either NULLS NOT DISTINCT (like create_aggregate_target_table's
                       -- grouping-column constraint) or every key column is
                       -- NOT NULL, in which case no NULL can ever occur. An
                       -- INCLUDE column is no key column, so its NULLs don't
                       -- matter.
                       and (
                         i.indnullsnotdistinct
                         or not exists (
                           select 1
                           from unnest(i.indkey::int2[]) with ordinality k(attnum, ord)
                           join pg_attribute a
                             on a.attrelid = i.indrelid and a.attnum = k.attnum
                           where k.ord <= i.indnkeyatts
                             and not {not_null}
                         )
                       )
                     )
                   )
             ),
             chosen_index as (
                 select c.indexrelid
                 from candidate c
                 cross join recorded r
                 where r.key_columns is null
                    or (c.indisvalid
                        and (select pg_catalog.array_agg(x order by x collate \"C\")
                             from unnest(c.key_columns) x)
                            = (select pg_catalog.array_agg(x order by x collate \"C\")
                               from unnest(r.key_columns) x))
                 order by c.indisprimary desc, c.indexrelid asc
                 limit 1
             )
             select a.attname::text,
                    {},
                    coalesce(a.attname::text = any(r.encoded_columns), i.indnullsnotdistinct),
                    (select pg_catalog.format('%I.%I', n.nspname, co.collname)
                     from pg_catalog.pg_collation co
                     join pg_catalog.pg_namespace n on n.oid = co.collnamespace
                     -- `indcollation` is a vector subscripted from 0, and
                     -- covers the key columns only.
                     where co.oid = i.indcollation[k.ord - 1])
             from pg_index i
             join chosen_index c on c.indexrelid = i.indexrelid
             cross join recorded r
             cross join unnest(i.indkey::int2[]) with ordinality k(attnum, ord)
             join pg_attribute a
               on a.attrelid = i.indrelid and a.attnum = k.attnum
             where k.ord <= i.indnkeyatts
             -- A recorded key is in its own order, whatever the order of
             -- the index over it (a declared KEY's, ADR-0026).
             order by coalesce(pg_catalog.array_position(r.key_columns, a.attname::text),
                               k.ord)",
                super::recorded_keys::tied_to("$1"),
                super::copy_type::type_sql("a.atttypid"),
                not_null = not_null_sql!("a"),
            ),
            &[
                (&regclass_arg(table), Type::TEXT),
                (&table, Type::TEXT),
                (&over, Type::TEXT_ARRAY),
            ],
        )
        .await?;
    Ok(rows
        .into_iter()
        .map(|row| PrimaryKeyColumn {
            name: row.get(0),
            data_type: row.get(1),
            nullable: row.get(2),
            collation: row.get(3),
        })
        .collect())
}

/// The separator a composite key's text joins its column values on, the one
/// the capture trigger's key expression (`capture::sql`) uses too: every
/// producer and consumer agrees on one shape. A `text` value can hold
/// U+001F, so a multi-column key escapes a real one ([`KEY_PART_ESCAPE`]); a
/// single-column key gets no escape ([`push_escaped_composite_key_part`]).
///
/// # How this composes with [`NULL_KEY_SENTINEL`]
///
/// The two escapes are two nested layers, decided independently:
///
/// 1. **Inner, per column**: a nullable column
///    ([`PrimaryKeyColumn::nullable`]) goes through
///    [`encode_key_part`]/[`null_key_escape_sql`], which only substitutes or
///    doubles U+0001.
/// 2. **Outer, per key**: at arity ≥ 2 every part, nullable or not, goes
///    through [`push_escaped_composite_key_part`]/
///    [`composite_key_escape_sql`], which only reads and inserts
///    U+001E/U+001F.
///
/// The layers touch disjoint characters, so [`split_composite_key`] recovers
/// layer 1's output byte-for-byte before [`decode_key_part`] reads it. A
/// not-null arity-1 key gets neither: the raw `col::text` the write path
/// binds as a primary-key value.
pub(crate) const COMPOSITE_KEY_SEPARATOR: char = '\u{1f}';

/// The escape (U+001E) [`join_pk_key`]/[`pk_key_sql_expr`] prefix onto a
/// real [`COMPOSITE_KEY_SEPARATOR`], or a real U+001E, inside a value of a
/// multi-column key, so [`split_pk_key`] can tell a field boundary from a
/// value that contains U+001F. A bare separator in encoded text is always a
/// boundary, and every U+001E starts a two-character escape pair.
///
/// # Why not simply double a real [`COMPOSITE_KEY_SEPARATOR`] occurrence
///
/// Doubling the delimiter itself is ambiguous: `"x\u{1f}"` joined to `"y"`
/// and `"x"` joined to `"\u{1f}y"` would both render
/// `"x\u{1f}\u{1f}\u{1f}y"`. ([`NULL_KEY_SENTINEL`] can double because its
/// sentinel is not the delimiter.)
const KEY_PART_ESCAPE: char = '\u{1e}';

/// Appends `part` to `out`, prefixing a real [`COMPOSITE_KEY_SEPARATOR`] or
/// [`KEY_PART_ESCAPE`] with [`KEY_PART_ESCAPE`]: the outer escape layer
/// ([`COMPOSITE_KEY_SEPARATOR`]), which [`join_pk_key`] runs for a
/// multi-part key only. `part` is already null-encoded where its column is
/// nullable: null-encode, then escape; unescape, then null-decode.
///
/// # Why arity 1 is exempt
///
/// An arity-1 key's text doubles as a primary-key value:
/// `staging::apply::apply_target` binds the staged key into a 1-1 target's
/// key column and its delete filters on it, while `defs::backfill` and a
/// 1-1 build chunk write the source's key column raw. Escaping at arity 1
/// would make those disagree for a value holding U+001F: two rows for one
/// source row, and a delete that matches neither.
///
/// It is also unnecessary: an arity-1 key has no delimiter, and
/// [`split_pk_key`] takes a single-column key whole.
///
/// The [`NULL_KEY_SENTINEL`] layer has no arity exemption: a nullable
/// arity-1 key (a single-column `GROUP BY`) is still encoded, and a 1-1
/// target keyed by one stores the decoded value, `NULL` included
/// ([`split_pk_key`]).
fn push_escaped_composite_key_part(out: &mut String, part: &str) {
    for ch in part.chars() {
        if ch == COMPOSITE_KEY_SEPARATOR || ch == KEY_PART_ESCAPE {
            out.push(KEY_PART_ESCAPE);
        }
        out.push(ch);
    }
}

/// [`push_escaped_composite_key_part`]'s SQL twin, wrapping one column-text
/// expression of a multi-column key, outside [`null_key_escape_sql`] where
/// that applies. It doubles a real `chr(30)` first, then prefixes a real
/// `chr(31)` with `chr(30)`: the other order would re-escape the `chr(30)`s
/// the prefixing inserted. Neither `replace()` touches `chr(1)`, and the
/// inner `coalesce` has already made a `NULL` a `chr(1)` string, so this
/// never sees the `NULL` that `array_to_string` would drop.
pub(crate) fn composite_key_escape_sql(col_text: &str) -> String {
    format!(
        "replace(replace({col_text}, chr(30), chr(30) || chr(30)), chr(31), chr(30) || chr(31))"
    )
}

/// The text a `NULL` key component renders as. It can't stay SQL `NULL`
/// (`array_to_string` drops it) or render as `''` (a real value): a
/// `NULL`-keyed group would read back from a chained definition's live
/// re-fetch (`staging::apply::live_rows_query`) as "no row", a delete.
///
/// A `text` column can hold U+0001, so [`encode_key_part`] doubles a real
/// one: an encoded non-`NULL` part never equals this lone sentinel.
///
/// Not U+0000: Postgres's `chr()` refuses `chr(0)` (`null character not
/// permitted`), so the SQL side ([`null_key_escape_sql`]) couldn't render
/// it.
///
/// Every producer routes every component of a **nullable** key column,
/// `NULL` or not, through [`encode_key_part`] or [`null_key_escape_sql`]
/// (inside [`pk_key_sql_expr`]), and every consumer decodes through
/// [`decode_key_part`] ([`split_pk_key`]): a producer that skipped the
/// encode for a non-`NULL` part would render other text for a value holding
/// U+0001. A `NOT NULL` column keeps its raw `col::text`
/// ([`encode_key_part`]). [`PrimaryKeyColumn::nullable`] decides per column,
/// never the key's arity.
pub(crate) const NULL_KEY_SENTINEL: &str = "\u{1}";

/// What [`encode_key_part`] rewrites a genuine, in-value U+0001 to: the
/// sentinel doubled. See [`NULL_KEY_SENTINEL`] and [`encode_key_part`].
const NULL_KEY_SENTINEL_ESCAPED: &str = "\u{1}\u{1}";

/// [`encode_key_part`]'s SQL twin, wrapping one column-text expression
/// (`<col>::text`). The `replace` doubles a real `chr(1)` and the outer
/// `coalesce` substitutes the sentinel, in that order: `replace(NULL, ...)`
/// is `NULL`, so the `coalesce` still sees a `NULL`, and a real value is
/// escaped before it could be confused with the substitute.
pub(crate) fn null_key_escape_sql(col_text: &str) -> String {
    format!("coalesce(replace({col_text}, chr(1), chr(1) || chr(1)), chr(1))")
}

/// The Rust-side counterpart of [`null_key_escape_sql`]: one possibly-`NULL`
/// key component as the text a producer feeds into [`join_pk_key`].
///
/// - `None` (a SQL `NULL`) renders as [`NULL_KEY_SENTINEL`], a single
///   U+0001.
/// - `Some(v)` renders `v` with every U+0001 doubled
///   ([`NULL_KEY_SENTINEL_ESCAPED`]).
///
/// The two are disjoint: every U+0001 run in an encoded `Some` has even
/// length, and the encoded `None` is a run of one. So a group whose key
/// holds a lone U+0001 never shares a key with the `NULL` group, and
/// [`decode_key_part`] recovers `v` exactly.
///
/// # [`PrimaryKeyColumn::nullable`] selects the encoding
///
/// A key component is encoded **if and only if its key column is nullable**
/// ([`PrimaryKeyColumn::nullable`]): an aggregate target's `UNIQUE NULLS NOT
/// DISTINCT` `GROUP BY` columns ([`create_aggregate_target_table`]), a user
/// table's `KEY (...)` column on such an index (ADR-0026; capture encodes
/// it the same way, `capture::sql`), and a 1-1 target's over them
/// ([`target_table_ddl`]). A `NOT NULL` key column keeps its raw
/// `col::text`.
///
/// That is a correctness requirement, and not an arity-1 exemption. A
/// not-null key's text is a stored value: `staging::apply::apply_target`
/// binds the staged key as a 1-1 target's key column, while
/// `defs::backfill`, a 1-1 build chunk's key join and the tests' oracle use
/// the source's raw value. An encoding that rewrote a real value would
/// duplicate or orphan its target row
/// (`trellis/tests/one_to_one/one_to_one_control_char_pk.rs`).
pub(crate) fn encode_key_part(value: Option<&str>) -> Cow<'_, str> {
    match value {
        None => Cow::Borrowed(NULL_KEY_SENTINEL),
        Some(v) if v.contains(NULL_KEY_SENTINEL) => {
            Cow::Owned(v.replace(NULL_KEY_SENTINEL, NULL_KEY_SENTINEL_ESCAPED))
        }
        Some(v) => Cow::Borrowed(v),
    }
}

/// [`encode_key_part`]'s exact inverse: `None` when the part is exactly
/// [`NULL_KEY_SENTINEL`], otherwise the part with each doubled U+0001
/// collapsed back to one.
pub(crate) fn decode_key_part(part: &str) -> Option<Cow<'_, str>> {
    if part == NULL_KEY_SENTINEL {
        None
    } else if part.contains(NULL_KEY_SENTINEL) {
        Some(Cow::Owned(
            part.replace(NULL_KEY_SENTINEL_ESCAPED, NULL_KEY_SENTINEL),
        ))
    } else {
        Some(Cow::Borrowed(part))
    }
}

/// The SQL expression for one row's key text, from `pk`'s columns in the
/// key's declared order. A single-column key renders with no separator and
/// no [`composite_key_escape_sql`] ([`push_escaped_composite_key_part`]): a
/// not-null one is the bare `{pk}::text` the write path binds as a key
/// value, and a nullable one keeps its [`null_key_escape_sql`] layer. A
/// multi-column key renders
/// `array_to_string(array[<escaped col0>, <escaped col1>, ...], chr(31))`.
///
/// # A composite key's text is `"C"`
///
/// A multi-arity key's text is wrapped `(... collate "C")`, whatever its
/// parts' collations, and the rendering never reads
/// [`PrimaryKeyColumn::collation`]. The joined text of parts of two
/// collations other than the default has no collation Postgres can choose,
/// and callers render one table's key over another table's rows (a 1-1
/// definition renders the source's key over the target's): once a source key
/// part is re-collated after define, the two tables' parts disagree. One
/// fixed collation keeps every such statement resolvable. Key collations are
/// deterministic (a nondeterministic one is refused and pauses), so two key
/// texts are equal under `"C"` exactly when they are equal under any of
/// them: `=`, `= any`, joins, hashing and the ledger's `"C"` key probe match
/// the same rows. Only the order of composite key text is `"C"`'s, byte
/// order, the order Rust sorts the same strings in; no statement depends on
/// another (paging and chunking compare the typed key columns, and
/// composite key text is never indexed). A single column keeps its own
/// text and collation: its text is the target's key value.
///
/// `alias`, when given, qualifies every column reference (`{alias}."{col}"`).
/// It is interpolated unquoted: callers pass a fixed alias literal, never
/// user input.
///
/// # The declared-order convention
///
/// A key's parts are in the order of the `pk` slice [`source_primary_key`]
/// returns: the order the key lists its columns in (`pg_index.indkey`, or a
/// recorded `KEY (...)`'s), not the table's column order (`attnum`), which
/// can differ:
///
/// ```sql
/// create table t (tag text, post int, primary key (post, tag));
/// -- declared key order: (post, tag); physical order: (tag, post)
/// ```
///
/// A key encoded in one order and decoded in another looks up the wrong row.
/// Every producer ([`pk_key_sql_expr`], [`join_pk_key`], the capture
/// trigger's key expression in `capture::sql`) and consumer
/// ([`split_pk_key`]) follows this one order.
pub(crate) fn pk_key_sql_expr(pk: &[PrimaryKeyColumn], alias: Option<&str>) -> String {
    // The outer escape layer, by arity; each column's nullability decides
    // the inner one (`COMPOSITE_KEY_SEPARATOR`).
    let composite = pk.len() > 1;
    let parts: Vec<String> = pk
        .iter()
        .map(|c| {
            let ident = quote_ident(&c.name);
            let col_text = match alias {
                Some(a) => format!("{a}.{ident}::text"),
                None => format!("{ident}::text"),
            };
            // A NOT NULL key column renders raw: its text is a stored key
            // value (`encode_key_part`, "selects the encoding").
            if !c.nullable {
                return if composite {
                    composite_key_escape_sql(&col_text)
                } else {
                    col_text
                };
            }
            // The NULL layer (`NULL_KEY_SENTINEL`), then the separator
            // escape around it, never inside: `split_pk_key` undoes them in
            // the mirror order.
            let encoded = null_key_escape_sql(&col_text);
            if composite {
                composite_key_escape_sql(&encoded)
            } else {
                encoded
            }
        })
        .collect();
    match parts.len() {
        // Arity 1: no separator. A not-null column's is the bare
        // `{pk}::text`, which must equal the column's own text exactly.
        1 => parts.into_iter().next().unwrap(),
        _ => format!(
            "(array_to_string(array[{}], chr(31)) collate \"C\")",
            parts.join(", ")
        ),
    }
}

/// The Rust-side counterpart of [`pk_key_sql_expr`] and the exact inverse of
/// [`split_pk_key`]: joins per-column text into one key text, in the key's
/// declared order (the caller's responsibility). A single part renders
/// verbatim ([`push_escaped_composite_key_part`], "why arity 1 is exempt").
///
/// The caller has already run a nullable column's part through
/// [`encode_key_part`]: only it knows each column's nullability. This adds
/// the separator escape on top, as [`pk_key_sql_expr`] does in SQL.
///
/// Every producer of key text goes through this or [`pk_key_sql_expr`]
/// (the capture trigger through [`composite_key_escape_sql`]), never a
/// hand-rolled `join`.
pub(crate) fn join_pk_key<S: AsRef<str>>(parts: impl IntoIterator<Item = S>) -> String {
    let parts: Vec<S> = parts.into_iter().collect();
    // Arity 1: verbatim, no escape.
    if parts.len() == 1 {
        return parts[0].as_ref().to_string();
    }
    let mut out = String::new();
    for (i, part) in parts.iter().enumerate() {
        if i > 0 {
            out.push(COMPOSITE_KEY_SEPARATOR);
        }
        push_escaped_composite_key_part(&mut out, part.as_ref());
    }
    out
}

/// One row's key text from its decoded parts, `None` for a `NULL` part: the
/// exact inverse of [`split_pk_key`], and the text [`pk_key_sql_expr`]
/// renders for the same row. A nullable column's part goes through
/// [`encode_key_part`], a `NOT NULL` column's is its own text (a `None`
/// there can't come from [`split_pk_key`]; it renders as the empty string),
/// and the parts are joined by [`join_pk_key`].
pub(crate) fn encode_pk_key<S: AsRef<str>>(pk: &[PrimaryKeyColumn], parts: &[Option<S>]) -> String {
    join_pk_key(pk.iter().zip(parts).map(|(column, part)| {
        let part = part.as_ref().map(AsRef::as_ref);
        if column.nullable {
            encode_key_part(part)
        } else {
            Cow::Borrowed(part.unwrap_or_default())
        }
    }))
}

/// Splits `key` on its bare [`COMPOSITE_KEY_SEPARATOR`]s and un-escapes each
/// field: the inverse of [`push_escaped_composite_key_part`] across the
/// joined string. Each field is still [`encode_key_part`]-encoded for a
/// nullable column; [`split_pk_key`] decodes it.
///
/// Fast path: a `key` with no [`KEY_PART_ESCAPE`] came from parts holding
/// neither reserved character, so every separator is a field boundary and a
/// plain `str::split` borrows from `key`.
fn split_composite_key(key: &str) -> Vec<Cow<'_, str>> {
    if !key.contains(KEY_PART_ESCAPE) {
        return key
            .split(COMPOSITE_KEY_SEPARATOR)
            .map(Cow::Borrowed)
            .collect();
    }
    let mut parts = Vec::new();
    let mut current = String::new();
    let mut chars = key.chars();
    while let Some(ch) = chars.next() {
        match ch {
            KEY_PART_ESCAPE => {
                // An escape is always followed by the character it escaped.
                // A lone trailing one can't come from a key this crate
                // produced; it is dropped, not a panic on staged data.
                if let Some(escaped) = chars.next() {
                    current.push(escaped);
                }
            }
            COMPOSITE_KEY_SEPARATOR => parts.push(Cow::Owned(std::mem::take(&mut current))),
            other => current.push(other),
        }
    }
    parts.push(Cow::Owned(current));
    parts
}

/// Splits a key's text (built by [`pk_key_sql_expr`]/[`join_pk_key`], or by
/// a capture trigger) back into its per-column parts, in the key's declared
/// order ([`pk_key_sql_expr`]), `None` for a `NULL` part, so a caller
/// binding them against the live columns
/// (`staging::apply::live_rows_query`) binds a real SQL `NULL`.
/// [`DdlError::MalformedCompositeKey`] if `key` doesn't split into exactly
/// `pk.len()` parts. A separator inside a value is never a boundary:
/// - **arity 1**: `key` is the column's own text, taken whole;
/// - **arity ≥ 2**: [`split_composite_key`] splits only on a bare
///   separator.
///
/// A nullable column's part then goes through [`decode_key_part`], the
/// inner layer ([`COMPOSITE_KEY_SEPARATOR`]).
pub(crate) fn split_pk_key<'a>(
    pk: &[PrimaryKeyColumn],
    source_table: &str,
    key: &'a str,
) -> Result<Vec<Option<Cow<'a, str>>>, DdlError> {
    // Arity 1: the whole key is the column's text; splitting it would
    // misread a separator the value contains.
    let parts: Vec<Cow<'a, str>> = if pk.len() == 1 {
        vec![Cow::Borrowed(key)]
    } else {
        let parts = split_composite_key(key);
        if parts.len() != pk.len() {
            return Err(DdlError::MalformedCompositeKey {
                source_table: source_table.to_string(),
                key: key.to_string(),
                expected_arity: pk.len(),
                actual_arity: parts.len(),
            });
        }
        parts
    };
    // A nullable column's part is decoded; a NOT NULL column's is its raw
    // text (`encode_key_part`).
    Ok(parts
        .into_iter()
        .zip(pk)
        .map(|(part, column)| {
            if !column.nullable {
                return Some(part);
            }
            match part {
                Cow::Borrowed(s) => decode_key_part(s),
                Cow::Owned(s) => decode_key_part(&s).map(|d| Cow::Owned(d.into_owned())),
            }
        })
        .collect())
}

/// The Postgres type each of `fields` is created with on a 1-1 target table,
/// keyed by field name: the one rule `DEFINE TRANSFORM` ([`target_table_ddl`])
/// and `ALTER TRANSFORM ... ADD` share. A bare source-column passthrough takes
/// the source column's concrete type with no modifier (its copy type,
/// [`super::copy_type::type_sql`]), so a passthrough of an `integer` stays
/// `integer` and a key column rather than widening to `numeric`; every
/// other field takes its inferred [`ValueType`]'s keyword ([`pg_type_name`]).
/// `def` is the definition the fields belong to (its field list decides
/// whether a reference names a source column or a sibling field), and
/// `field_types` its inferred types. The source table's column types are read
/// only when some field is a passthrough.
pub(crate) async fn field_column_pg_types(
    client: &impl GenericClient,
    def: &TransformDef,
    fields: &[FieldDef],
    source_columns: &HashMap<String, ValueType>,
    field_types: &HashMap<String, ValueType>,
    source_table: &str,
) -> Result<HashMap<String, String>, DdlError> {
    let passthroughs: HashMap<&str, &str> = fields
        .iter()
        .filter_map(|f| {
            passthrough_source_column(f, def, source_columns).map(|col| (f.name.as_str(), col))
        })
        .collect();
    let source_columns_live = if passthroughs.is_empty() {
        super::live_table::LiveTable::default()
    } else {
        super::live_table::LiveTable::read(client, source_table).await?
    };
    Ok(fields
        .iter()
        .map(|field| {
            let pg_type = match passthroughs
                .get(field.name.as_str())
                .and_then(|col| source_columns_live.info(col))
                .map(|info| &info.copy_type)
            {
                Some(concrete) => concrete.clone(),
                None => pg_type_name(
                    field_types
                        .get(&field.name)
                        .copied()
                        .unwrap_or(ValueType::Numeric),
                )
                .to_string(),
            };
            (field.name.clone(), pg_type)
        })
        .collect())
}

/// The target table's name for `def`: `def.target`, always the bare table
/// name, even when the `TRANSFORM` clause wrote `schema.table`
/// ([`super::ast::TransformDef`]). It is not the persisted identity:
/// `transform_definitions.target_table` holds the qualified `schema.table`
/// (`intake::qualify`), which callers read from the catalog, never rebuild
/// from this. SQL that names the table uses [`qualified_target_table`].
pub fn neighbor_table_name(def: &TransformDef) -> &str {
    &def.target
}

/// `def`'s target table under `target_schema`, for interpolation into SQL:
/// `"{target_schema}"."{def.target}"`, each component quoted
/// ([`quote_ident`]). Not the persisted identity
/// (`transform_definitions.target_table` is the unquoted `schema.table`):
/// don't compare or persist it as one.
pub fn qualified_target_table(target_schema: &str, def: &TransformDef) -> String {
    format!(
        "{}.{}",
        quote_ident(target_schema),
        quote_ident(neighbor_table_name(def))
    )
}

/// An already-qualified `schema.table` source identity
/// ([`super::model::Definition::source_table`]) quoted for interpolation
/// into SQL ([`quote_qualified_ident`]). Every SQL builder that reads a
/// source table uses this, never a bare `quote_ident(&def.source)`, which
/// would resolve against the session's `search_path`: Trellis's own schema
/// alone (ADR-0011).
pub(crate) fn qualified_source_table(qualified: &str) -> String {
    quote_qualified_ident(qualified)
}

/// [`qualified_source_table`] for a definition's target identity
/// ([`super::model::Definition::target_table`]). A `TRANSFORM` clause can
/// name another target schema, so a write path quotes the persisted
/// identity through this, never the bare `def.target`.
pub(crate) fn qualified_target_table_ident(qualified: &str) -> String {
    quote_qualified_ident(qualified)
}

/// The text to bind as `pg_catalog.to_regclass($1)`'s argument for `table`,
/// a table's unquoted `schema.table` identity.
///
/// The unquoted identity ([`crate::intake::qualify`]) is the one name every
/// catalog lookup takes. `to_regclass` parses its argument as a SQL name,
/// folding unquoted identifiers to lower case, so binding the identity
/// as-is would never find `"Shop"."Orders"`. Every lookup helper quotes its
/// argument here, and no caller passes one already quoted: quoted twice, it
/// finds nothing.
///
/// A bare name with no `.` (tests) is quoted whole and resolves through
/// `search_path`.
pub(crate) fn regclass_arg(table: &str) -> String {
    quote_qualified_ident(table)
}

/// Splits a qualified `schema.table` string on its first `.` and quotes
/// each component. `intake::qualify` refuses a `.` inside a component, so
/// the first `.` is the separator. A name with no `.` (tests) is quoted
/// whole.
fn quote_qualified_ident(qualified: &str) -> String {
    match qualified.split_once('.') {
        Some((schema, table)) => format!("{}.{}", quote_ident(schema), quote_ident(table)),
        None => quote_ident(qualified),
    }
}

/// Creates `def`'s target table, keyed by `pk` ([`pk_columns_ddl`]) with one
/// column per calculated field, and its ledger; fails if a relation of that
/// name exists. For tests: it runs [`target_table_ddl`]'s statement on its
/// own connection, where `catalog::install_definition` runs it inside the
/// transaction that records the definition.
///
/// `source_columns` is the map `def` was validated against, and
/// `source_table` its source's qualified `schema.table` identity (ADR-0011).
#[cfg(any(test, feature = "test-util"))]
pub async fn create_target_table(
    pool: &Pool,
    def: &TransformDef,
    target_schema: &str,
    pk: &[PrimaryKeyColumn],
    source_columns: &HashMap<String, ValueType>,
    source_table: &str,
) -> Result<(), DdlError> {
    let mut sql =
        target_table_ddl(pool, def, target_schema, pk, source_columns, source_table).await?;
    sql.push_str(&one_to_one_ledger_ddl(target_schema, def));
    pool.get().await?.batch_execute(&sql).await?;
    Ok(())
}

/// The key columns of a 1-1 target mirroring its source key `pk`, and the
/// table constraint that keys them. The columns keep the source key's
/// collation and nullability: a key with a nullable column (an aggregate or
/// `JOIN` target's `GROUP BY` columns) is `unique nulls not distinct`, any
/// other a `primary key`. A table-level constraint works uniformly for one
/// column or several.
pub(crate) fn pk_columns_ddl(pk: &[PrimaryKeyColumn]) -> (Vec<String>, String) {
    let nullable_key = pk.iter().any(|c| c.nullable);
    let columns: Vec<String> = pk
        .iter()
        .map(|c| {
            let collate = c
                .collation
                .as_ref()
                .map(|collation| format!(" collate {collation}"))
                .unwrap_or_default();
            let not_null = if nullable_key && !c.nullable {
                " not null"
            } else {
                ""
            };
            format!(
                "{} {}{collate}{not_null}",
                quote_ident(&c.name),
                c.data_type
            )
        })
        .collect();
    let pk_names: Vec<String> = pk.iter().map(|c| quote_ident(&c.name)).collect();
    let constraint = if nullable_key {
        "unique nulls not distinct"
    } else {
        "primary key"
    };
    (columns, format!("{constraint} ({})", pk_names.join(", ")))
}

/// Renders [`create_target_table`]'s `create table` statement without
/// running it. Reads `pg_catalog` (a passthrough field's concrete source
/// column type) through `pool`.
pub(crate) async fn target_table_ddl(
    pool: &Pool,
    def: &TransformDef,
    target_schema: &str,
    pk: &[PrimaryKeyColumn],
    source_columns: &HashMap<String, ValueType>,
    source_table: &str,
) -> Result<String, DdlError> {
    let field_types = super::validate::infer_field_types(def, source_columns)?;

    // Staging (`staging::apply`) casts every value through its `ValueType`
    // cast (`::text::numeric`) and relies on Postgres's assignment cast to
    // land it in a passthrough's narrower concrete column. That is safe only
    // because a passthrough's value comes from the identically-typed source
    // column.
    let client = pool.get().await?;
    let field_pg_types = field_column_pg_types(
        &**client,
        def,
        &def.fields,
        source_columns,
        &field_types,
        source_table,
    )
    .await?;

    let mut sql = format!(
        "create table {} (",
        qualified_target_table(target_schema, def),
    );
    // The key columns keep the source key's collation and nullability
    // (`pk_columns_ddl`), so the target's own key text (`pk_key_sql_expr`,
    // when a definition reads it in turn) is the source's. A build chunk's
    // `(lo, hi]` range names the source key's collation explicitly
    // (`staging::build::one_to_one::chunk_pick`), so it selects the same
    // keys on both sides whatever the target's collation.
    let (mut pk_cols, constraint) = pk_columns_ddl(pk);
    for field in &def.fields {
        let pg_type = &field_pg_types[&field.name];
        pk_cols.push(format!("{} {}", quote_ident(&field.name), pg_type));
    }
    pk_cols.push(constraint);
    sql.push_str(&pk_cols.join(", "));
    sql.push(')');
    Ok(sql)
}

/// A 1-1 target's ledger statements, each led by `;`, created with the
/// target ([`target_table_ddl`]).
pub(crate) fn one_to_one_ledger_ddl(target_schema: &str, def: &TransformDef) -> String {
    super::ledger::one_to_one_ledger_ddl(&super::ledger::qualified_ledger_table(
        target_schema,
        &def.target,
    ))
}

/// Creates an [`super::ast::KeySpace::Aggregate`] definition's target table
/// ([`aggregate_target_table_ddl`]), keyed by its grouping columns; fails
/// if the relation exists. For tests, as [`create_target_table`].
///
/// The key is `UNIQUE NULLS NOT DISTINCT` (Postgres 15+), not a `PRIMARY
/// KEY`: a grouping column can be `NULL`, Postgres's `GROUP BY` folds its
/// `NULL`s into one group, and a `PRIMARY KEY` couldn't hold that group's
/// row. `ON CONFLICT (group columns)` infers this constraint as it would a
/// primary key, and a definition chained off the target keys it by this
/// index ([`identity_key_columns`]).
///
/// # Panics
///
/// If `def.key_space` is not [`KeySpace::Aggregate`].
#[cfg(any(test, feature = "test-util"))]
pub async fn create_aggregate_target_table(
    pool: &Pool,
    def: &TransformDef,
    target_schema: &str,
    source_columns: &HashMap<String, ValueType>,
) -> Result<(), DdlError> {
    let sql = aggregate_target_table_ddl(def, target_schema, source_columns)?;
    pool.get().await?.batch_execute(&sql).await?;
    Ok(())
}

/// Renders [`create_aggregate_target_table`]'s `create table` statement
/// without running it (see [`target_table_ddl`]).
///
/// # Panics
///
/// If `def.key_space` is not [`KeySpace::Aggregate`].
pub(crate) fn aggregate_target_table_ddl(
    def: &TransformDef,
    target_schema: &str,
    source_columns: &HashMap<String, ValueType>,
) -> Result<String, DdlError> {
    assert!(
        matches!(def.key_space, KeySpace::Aggregate { .. }),
        "aggregate_target_table_ddl called on a non-aggregate definition"
    );
    // The target is a plain table of its declared columns; its partials
    // live in a hidden table define creates once the definition has an id.
    let shape = crate::staging::group_basis::route(def, source_columns).ok_or_else(|| {
        DdlError::UnroutedAggregate {
            target: def.target.clone(),
        }
    })?;
    Ok(crate::staging::group_basis::target_table_ddl(
        &qualified_target_table(target_schema, def),
        &shape,
    ))
}

/// For a test: how many columns each `create table` statement in `sql`
/// declares, by the table's name as written. A table constraint
/// (`unique ...`, `primary key (...)`) is no column. Names and column lists
/// here hold no parenthesis or comma outside a type or constraint.
#[cfg(test)]
pub(crate) fn declared_column_counts(sql: &str) -> Vec<(String, usize)> {
    sql.split("create table ")
        .skip(1)
        .map(|statement| {
            let (name, rest) = statement.split_once(" (").expect("a column list");
            let mut depth = 0usize;
            let mut entries = vec![String::new()];
            for c in rest.chars() {
                match c {
                    '(' => depth += 1,
                    ')' if depth == 0 => break,
                    ')' => depth -= 1,
                    ',' if depth == 0 => {
                        entries.push(String::new());
                        continue;
                    }
                    _ => {}
                }
                entries.last_mut().expect("an entry").push(c);
            }
            let columns = entries
                .iter()
                .map(|entry| entry.trim())
                .filter(|entry| !entry.starts_with("unique ") && !entry.starts_with("primary key"))
                .count();
            (name.to_string(), columns)
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::defs::ast::{FieldDef, KeySpace, Operator, Predicate};

    #[test]
    fn declared_column_counts_counts_columns_and_not_constraints() {
        let sql = "create table \"s\".\"t\" (a numeric(10,2), b text, \
                   unique nulls not distinct (a, b)); create index on t (a);\n\
                   create table u (id boolean primary key default true check (id), \
                   primary key (id));";
        assert_eq!(
            declared_column_counts(sql),
            [("\"s\".\"t\"".to_string(), 2), ("u".to_string(), 1)]
        );
    }

    fn def() -> TransformDef {
        TransformDef {
            target: "order_totals".to_string(),
            source: "orders".to_string(),
            key_space: KeySpace::OneToOne,
            fields: vec![FieldDef {
                name: "total".to_string(),
                expr: crate::defs::ast::Expr::BinaryOp {
                    op: Operator::Add,
                    lhs: Box::new(crate::defs::ast::Expr::Column("price".to_string())),
                    rhs: Box::new(crate::defs::ast::Expr::Column("tax".to_string())),
                },
            }],
            predicate: Predicate::True,
            without_source_index: false,
            adopt_target: false,
            source_key: None,
            explicit_source_schema: None,
            explicit_target_schema: None,
        }
    }

    /// The unsupported-key message lists the allowlist the gate actually
    /// uses, not a hand-kept copy that could drift from it (including `oid`
    /// and the temporal families).
    #[test]
    fn unsupported_primary_key_message_lists_the_live_allowlist() {
        let message = DdlError::UnsupportedPrimaryKeyType {
            source_table: "public.orders".to_string(),
            column: "id".to_string(),
            pg_type: "numeric".to_string(),
        }
        .to_string();
        let allowlist = super::super::join_key_types::supported_join_key_types();
        assert!(message.contains(&allowlist), "{message}");
        for type_name in ["oid", "date", "bytea", "enum types"] {
            assert!(
                message.contains(type_name),
                "{type_name:?} missing: {message}"
            );
        }
    }

    #[test]
    fn neighbor_table_name_is_the_definitions_target() {
        assert_eq!(neighbor_table_name(&def()), "order_totals");
    }

    /// A **nullable** key — the aggregate-target (`UNIQUE NULLS NOT
    /// DISTINCT`) shape every `NULL`-encoding test here is about. Use
    /// [`not_null_pk`] for a real `PRIMARY KEY`.
    fn pk(columns: &[&str]) -> Vec<PrimaryKeyColumn> {
        columns
            .iter()
            .map(|name| PrimaryKeyColumn {
                name: (*name).to_string(),
                data_type: "text".to_string(),
                nullable: true,
                collation: None,
            })
            .collect()
    }

    /// A real `PRIMARY KEY`'s columns: `NOT NULL`, and therefore rendered
    /// and decoded raw — see [`encode_key_part`]'s
    /// "[`PrimaryKeyColumn::nullable`] selects the encoding" section.
    fn not_null_pk(columns: &[&str]) -> Vec<PrimaryKeyColumn> {
        pk(columns)
            .into_iter()
            .map(|c| PrimaryKeyColumn {
                nullable: false,
                ..c
            })
            .collect()
    }

    /// A nullable column renders through [`null_key_escape_sql`], not a bare
    /// `<col>::text`: the SQL twin of [`encode_key_part`], at any arity.
    /// This is string rendering only; the
    /// `defs_aggregate_chained_*_group_key.rs` tests run the expression
    /// against Postgres.
    #[test]
    fn pk_key_sql_expr_coalesces_a_null_component_to_the_sentinel() {
        assert_eq!(
            pk_key_sql_expr(&pk(&["warehouse"]), Some("t")),
            "coalesce(replace(t.\"warehouse\"::text, chr(1), chr(1) || chr(1)), chr(1))"
        );
        // At arity ≥ 2, the separator escape wraps *around* that —
        // see `pk_key_sql_expr_nests_the_null_and_separator_escapes_per_column`.
        assert_eq!(
            pk_key_sql_expr(&pk(&["warehouse", "sku"]), Some("t")),
            format!(
                "(array_to_string(array[{}, {}], chr(31)) collate \"C\")",
                composite_key_escape_sql(&null_key_escape_sql("t.\"warehouse\"::text")),
                composite_key_escape_sql(&null_key_escape_sql("t.\"sku\"::text")),
            )
        );
    }

    /// Every composite key renders its text under `"C"`, whatever its parts'
    /// collations: the rendering never reads them, so one table's key renders
    /// alike over another table's rows of other collations (#1522, #1537). A
    /// single column renders as its own text, of its own collation.
    #[test]
    fn every_composite_key_renders_under_c() {
        let collated = |parts: &[(&str, Option<&str>)]| -> Vec<PrimaryKeyColumn> {
            parts
                .iter()
                .map(|(name, collation)| PrimaryKeyColumn {
                    collation: collation.map(str::to_string),
                    ..not_null_pk(&[name]).remove(0)
                })
                .collect()
        };
        let icu = Some("pg_catalog.\"und-x-icu\"");
        let posix = Some("pg_catalog.\"POSIX\"");
        let c = Some("pg_catalog.\"C\"");
        let default = Some("pg_catalog.\"default\"");
        let under_c = format!(
            "(array_to_string(array[{}, {}], chr(31)) collate \"C\")",
            composite_key_escape_sql("t.\"a\"::text"),
            composite_key_escape_sql("t.\"b\"::text"),
        );
        for (a, b) in [
            (icu, posix),
            (c, posix),
            (posix, c),
            (icu, c),
            (icu, icu),
            (icu, default),
            (default, posix),
            (icu, None),
            (default, default),
            (None, None),
        ] {
            assert_eq!(
                pk_key_sql_expr(&collated(&[("a", a), ("b", b)]), Some("t")),
                under_c,
                "{a:?} and {b:?}"
            );
        }
        for a in [icu, posix, default, None] {
            assert_eq!(
                pk_key_sql_expr(&collated(&[("a", a)]), Some("t")),
                "t.\"a\"::text"
            );
        }
    }

    /// The statements that meet a key rendered from one table's key columns
    /// over another table's rows, whose parts carry other collations (a
    /// source key re-collated after define, #1537): a composite key's text
    /// compares (`=`, `= any`, a join), hashes (`group by`, `distinct`),
    /// orders, and probes a `"C"` ledger key, for every pairing of the
    /// collations a part moves between, rendered from either table's key.
    #[tokio::test]
    async fn a_key_rendered_over_rows_of_other_collations_compares_hashes_and_orders() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let (client, connection) = tokio_postgres::connect(db.dsn(), tokio_postgres::NoTls)
            .await
            .expect("connect");
        tokio::spawn(async move {
            let _ = connection.await;
        });
        client
            .batch_execute(crate::defs::recorded_keys::TEST_TABLE_DDL)
            .await
            .expect("definition_keys");
        let collations = ["default", "C", "POSIX", "und-x-icu"];
        let mut ddl = String::from(
            "create table public.transform_definitions (target_table text); \
             create table public.l (__from_key text collate \"C\" primary key); \
             insert into public.l values ('a' || chr(31) || 'x'), ('B' || chr(31) || 'y'); ",
        );
        for (i, a) in collations.iter().enumerate() {
            for (j, b) in collations.iter().enumerate() {
                ddl.push_str(&format!(
                    "create table public.k{i}{j} (id1 text collate \"{a}\", \
                         id2 text collate \"{b}\", primary key (id1, id2)); \
                     insert into public.k{i}{j} values ('a', 'x'), ('B', 'y'), ('c', 'X'); "
                ));
            }
        }
        client.batch_execute(&ddl).await.expect("the tables");
        let n = collations.len();
        let tables: Vec<String> = (0..n)
            .flat_map(|i| (0..n).map(move |j| format!("public.k{i}{j}")))
            .collect();
        for rendered_from in &tables {
            let key = source_primary_key_in_txn(&client, rendered_from)
                .await
                .expect("the key");
            for over in &tables {
                for other in &tables {
                    let other_key = source_primary_key_in_txn(&client, other)
                        .await
                        .expect("the key");
                    let k = pk_key_sql_expr(&key, Some("t"));
                    let ko = pk_key_sql_expr(&other_key, Some("o"));
                    let case = format!("{rendered_from}'s key over {over}, against {other}");
                    let row = client
                        .query_one(
                            &format!(
                                "with w as (select {k} as __k from {over} t) \
                                     select (select count(*) from w join {other} o \
                                                 on w.__k = {ko}), \
                                            (select count(*) from {over} t \
                                                 where {k} = any($1::text[])), \
                                            (select count(*) from (select __k from w \
                                                 union select {ko} from {other} o) u), \
                                            (select count(distinct __k) from w), \
                                            (select count(*) from w where exists \
                                                 (select 1 from public.l l \
                                                  where l.__from_key = w.__k)), \
                                            array(select __k from w order by __k)"
                            ),
                            &[&vec!["a\u{1f}x".to_string(), "a".to_string()]],
                        )
                        .await
                        .unwrap_or_else(|e| panic!("{case}: {e}"));
                    let (joined, any, union, distinct, probed): (i64, i64, i64, i64, i64) =
                        (row.get(0), row.get(1), row.get(2), row.get(3), row.get(4));
                    assert_eq!((joined, any, union, distinct), (3, 1, 3, 3), "{case}");
                    assert_eq!(probed, 2, "{case}");
                    let ordered: Vec<String> = row.get(5);
                    assert_eq!(
                        ordered,
                        ["B\u{1f}y", "a\u{1f}x", "c\u{1f}X"],
                        "{case}: by bytes"
                    );
                }
            }
        }
    }

    /// A **not-null** key column renders as its bare `<col>::text`, with no
    /// `coalesce` and no `replace`, at either arity: its text is a stored
    /// key value ([`encode_key_part`]). Not an arity-1 exemption: the
    /// arity-1 nullable case above keeps the full encoding.
    #[test]
    fn pk_key_sql_expr_renders_a_not_null_key_column_raw() {
        assert_eq!(
            pk_key_sql_expr(&not_null_pk(&["warehouse"]), Some("t")),
            "t.\"warehouse\"::text"
        );
        assert_eq!(
            pk_key_sql_expr(&not_null_pk(&["warehouse", "sku"]), Some("t")),
            format!(
                "(array_to_string(array[{}, {}], chr(31)) collate \"C\")",
                composite_key_escape_sql("t.\"warehouse\"::text"),
                composite_key_escape_sql("t.\"sku\"::text"),
            ),
            "no `coalesce`/`chr(1)` anywhere — only the separator \
             escape, which a composite key of any nullability gets"
        );
        assert_eq!(pk_key_sql_expr(&not_null_pk(&["id"]), None), "\"id\"::text");
    }

    /// The Rust-side producer's twin of the test above: nothing encodes a
    /// not-null key's parts, so a genuine U+0001 inside a primary-key value
    /// survives [`join_pk_key`]/[`split_pk_key`] verbatim rather than being
    /// doubled — and the lone-sentinel text is *not* decoded back to `None`
    /// for such a column, since a not-null column never had a `NULL` to
    /// encode.
    #[test]
    fn split_pk_key_leaves_a_not_null_columns_part_verbatim() {
        let key = join_pk_key(["a\u{1}b", "\u{1}"]);
        assert_eq!(key, "a\u{1}b\u{1f}\u{1}");
        assert_eq!(
            split_pk_key(&not_null_pk(&["warehouse", "sku"]), "t", &key)
                .expect("decodes")
                .iter()
                .map(Option::as_deref)
                .collect::<Vec<_>>(),
            vec![Some("a\u{1}b"), Some("\u{1}")]
        );
    }

    /// Nullability is decided per *column*, not per key: a mixed key (a
    /// not-null column alongside a nullable one) encodes each half its own
    /// way, and each decodes back exactly.
    #[test]
    fn a_mixed_nullability_key_encodes_each_column_its_own_way() {
        let mixed = vec![
            PrimaryKeyColumn {
                name: "warehouse".to_string(),
                data_type: "text".to_string(),
                nullable: false,
                collation: None,
            },
            PrimaryKeyColumn {
                name: "sku".to_string(),
                data_type: "text".to_string(),
                nullable: true,
                collation: None,
            },
        ];
        assert_eq!(
            pk_key_sql_expr(&mixed, Some("t")),
            format!(
                "(array_to_string(array[{}, {}], chr(31)) collate \"C\")",
                composite_key_escape_sql("t.\"warehouse\"::text"),
                composite_key_escape_sql(&null_key_escape_sql("t.\"sku\"::text")),
            )
        );
        let key = join_pk_key(["a\u{1}b", NULL_KEY_SENTINEL]);
        assert_eq!(
            split_pk_key(&mixed, "t", &key)
                .expect("decodes")
                .iter()
                .map(Option::as_deref)
                .collect::<Vec<_>>(),
            vec![Some("a\u{1}b"), None]
        );
    }

    /// [`join_pk_key`] and [`split_pk_key`] are exact inverses, and an
    /// arity-1 key carries no separator at all — a property the aggregate
    /// path leans on (a group key of either arity is
    /// byte-identical to what [`pk_key_sql_expr`] renders for the aggregate
    /// target's own grouping-column identity, so a chained definition's live
    /// re-fetch decodes it as an ordinary source primary key).
    #[test]
    fn join_pk_key_round_trips_through_split_pk_key() {
        assert_eq!(join_pk_key(["w1"]), "w1");
        assert_eq!(join_pk_key(["w1", "a"]), "w1\u{1f}a");
        assert_eq!(
            split_pk_key(&pk(&["warehouse", "sku"]), "t", &join_pk_key(["w1", "a"]))
                .unwrap()
                .iter()
                .map(Option::as_deref)
                .collect::<Vec<_>>(),
            vec![Some("w1"), Some("a")]
        );
        // A genuine empty-string component still occupies its own part, so
        // the arity check can't be fooled by it — and it must
        // decode as `Some("")`, distinct from a real `NULL` component below.
        assert_eq!(
            split_pk_key(&pk(&["warehouse", "sku"]), "t", &join_pk_key(["", "a"]))
                .unwrap()
                .iter()
                .map(Option::as_deref)
                .collect::<Vec<_>>(),
            vec![Some(""), Some("a")]
        );
    }

    /// A `NULL` key component, encoded via [`encode_key_part`], round-trips
    /// back to `None`, distinct from the empty string
    /// [`join_pk_key_round_trips_through_split_pk_key`] pins above.
    #[test]
    fn a_null_component_round_trips_distinct_from_an_empty_string() {
        let key = join_pk_key([encode_key_part(None), encode_key_part(Some("a"))]);
        assert_eq!(key, "\u{1}\u{1f}a");
        assert_eq!(
            split_pk_key(&pk(&["warehouse", "sku"]), "t", &key)
                .unwrap()
                .iter()
                .map(Option::as_deref)
                .collect::<Vec<_>>(),
            vec![None, Some("a")]
        );

        // The single-column case (no separator at all) round-trips the same
        // way: the bare sentinel text decodes back to `None`.
        let single = join_pk_key([encode_key_part(None)]);
        assert_eq!(single, "\u{1}");
        assert_eq!(
            split_pk_key(&pk(&["warehouse"]), "t", &single)
                .unwrap()
                .iter()
                .map(Option::as_deref)
                .collect::<Vec<_>>(),
            vec![None]
        );

        // A NULL component and an empty-string component encode to
        // different text and therefore never collide.
        assert_ne!(encode_key_part(None), encode_key_part(Some("")));
    }

    /// [`NULL_KEY_SENTINEL`] is an ordinary
    /// control character a `text` column can genuinely hold, so a value that
    /// *was* a lone U+0001 must not be readable back as a `NULL` component —
    /// that would fold two distinct groups onto one encoded key (silently,
    /// and data-dependently). The
    /// doubling escape makes the two cases provably disjoint: an encoded
    /// non-`NULL` part's U+0001 runs are always even-length, and the `NULL`
    /// part is a run of one.
    #[test]
    fn a_real_sentinel_valued_component_never_decodes_as_null() {
        let one_col = pk(&["sku"]);
        let round_trip = |v: Option<&str>| {
            let key = join_pk_key([encode_key_part(v)]);
            let parts = split_pk_key(&one_col, "t", &key).unwrap();
            let back = parts[0].as_deref().map(str::to_string);
            (key, back)
        };

        let (null_key, null_back) = round_trip(None);
        assert_eq!(null_key, NULL_KEY_SENTINEL);
        assert_eq!(null_back, None);

        for value in ["\u{1}", "\u{1}\u{1}", "a\u{1}b", "\u{1}\u{1}\u{1}", ""] {
            let (key, back) = round_trip(Some(value));
            assert_ne!(
                key, null_key,
                "a genuine {value:?} must not encode to the NULL sentinel"
            );
            assert_eq!(
                back.as_deref(),
                Some(value),
                "and must round-trip back to itself"
            );
        }

        // The same holds inside a composite key, where the escape has to
        // survive the separator join/split too.
        let two_col = pk(&["warehouse", "sku"]);
        let key = join_pk_key([encode_key_part(Some("\u{1}")), encode_key_part(None)]);
        assert_eq!(
            split_pk_key(&two_col, "t", &key)
                .unwrap()
                .iter()
                .map(Option::as_deref)
                .collect::<Vec<_>>(),
            vec![Some("\u{1}"), None]
        );
    }

    /// The SQL-side twin of the test above: [`pk_key_sql_expr`] must render
    /// the *escape* as well as the `NULL` substitution, or the two producers
    /// disagree for any value holding a real U+0001.
    #[test]
    fn pk_key_sql_expr_escapes_a_real_sentinel_in_the_value() {
        assert_eq!(
            null_key_escape_sql("t.\"sku\"::text"),
            "coalesce(replace(t.\"sku\"::text, chr(1), chr(1) || chr(1)), chr(1))"
        );
        assert_eq!(
            pk_key_sql_expr(&pk(&["sku"]), Some("t")),
            null_key_escape_sql("t.\"sku\"::text")
        );
    }

    /// A length-prefixed encoding of a composite key is rejected: one part
    /// where two were expected.
    #[test]
    fn split_pk_key_rejects_a_length_prefixed_encoding() {
        match split_pk_key(&pk(&["warehouse", "sku"]), "stock_totals", "2:w11:a") {
            Err(DdlError::MalformedCompositeKey {
                source_table,
                key,
                expected_arity,
                actual_arity,
            }) => {
                assert_eq!(source_table, "stock_totals");
                assert_eq!(key, "2:w11:a");
                assert_eq!(expected_arity, 2);
                assert_eq!(actual_arity, 1);
            }
            other => panic!("expected MalformedCompositeKey, got {other:?}"),
        }
    }

    /// [`split_pk_key`] against a fixed table name, unwrapped — every test
    /// below is about the encoding round-tripping, not about the
    /// [`DdlError::MalformedCompositeKey`] path
    /// `split_pk_key_rejects_a_length_prefixed_encoding` covers.
    fn split_ok<'a>(pk: &[PrimaryKeyColumn], key: &'a str) -> Vec<Option<Cow<'a, str>>> {
        split_pk_key(pk, "t", key).expect("decodes")
    }

    /// A real [`COMPOSITE_KEY_SEPARATOR`] inside one key component's value
    /// round-trips through [`join_pk_key`]/[`split_pk_key`] instead of being
    /// misread as a field boundary, at any arity.
    #[test]
    fn a_real_separator_valued_component_survives_the_round_trip() {
        // Arity 1: `split_pk_key` must not split on
        // `COMPOSITE_KEY_SEPARATOR` regardless of the target arity, or a
        // single-column key whose own value was `"a\u{1f}b"` would split into
        // two parts against an arity-1 `pk` and fail loudly
        // (`MalformedCompositeKey { expected_arity: 1, actual_arity: 2 }`)
        // even though there is no real composite key involved at all.
        let one_col = not_null_pk(&["sku"]);
        for value in ["a\u{1f}b", "\u{1f}", "\u{1f}\u{1f}", "\u{1f}a\u{1f}"] {
            let key = join_pk_key([value]);
            assert_eq!(
                key, value,
                "an arity-1 key must stay the column's own raw text, escape-free — it \
                 doubles as a real PK value on the write side (see \
                 `push_escaped_composite_key_part`'s \"why arity 1 is exempt\")"
            );
            assert_eq!(
                split_ok(&one_col, &key)
                    .iter()
                    .map(Option::as_deref)
                    .collect::<Vec<_>>(),
                vec![Some(value)],
                "{value:?} must still decode at arity 1"
            );
        }

        // Arity 2, separator embedded in either component, alongside a
        // genuinely separator-free neighbor — and then in both at once.
        let two_col = not_null_pk(&["warehouse", "sku"]);
        for (a, b) in [
            ("a\u{1f}b", "c"),
            ("c", "a\u{1f}b"),
            ("x\u{1f}y", "\u{1f}z"),
        ] {
            let key = join_pk_key([a, b]);
            assert_eq!(
                split_ok(&two_col, &key)
                    .iter()
                    .map(Option::as_deref)
                    .collect::<Vec<_>>(),
                vec![Some(a), Some(b)],
                "{a:?}/{b:?} must decode at arity 2"
            );
        }
    }

    /// A real [`KEY_PART_ESCAPE`] character in a value round-trips too: it
    /// can appear in ordinary column text.
    #[test]
    fn a_real_escape_valued_component_survives_the_round_trip() {
        let one_col = not_null_pk(&["sku"]);
        for value in ["\u{1e}", "\u{1e}\u{1e}", "a\u{1e}b", "\u{1e}\u{1f}\u{1e}"] {
            let key = join_pk_key([value]);
            assert_eq!(
                key, value,
                "arity 1 is verbatim, escape characters included"
            );
            assert_eq!(
                split_ok(&one_col, &key)
                    .iter()
                    .map(Option::as_deref)
                    .collect::<Vec<_>>(),
                vec![Some(value)]
            );
        }

        // Arity 2 is where the escape actually runs: every adversarial
        // shape — runs of both characters, adjacent to each other and to
        // the real field boundary, and a component that is *nothing but*
        // escape/separator characters — must survive.
        let two_col = not_null_pk(&["warehouse", "sku"]);
        for (a, b) in [
            ("\u{1e}", "\u{1f}"),
            ("\u{1e}\u{1f}", "\u{1f}\u{1e}"),
            ("\u{1e}\u{1e}\u{1f}\u{1f}\u{1e}", "\u{1f}\u{1f}\u{1e}\u{1e}"),
            ("a\u{1e}\u{1e}b", "\u{1e}\u{1f}\u{1e}\u{1f}"),
            ("", "\u{1e}"),
            ("\u{1f}", ""),
        ] {
            let key = join_pk_key([a, b]);
            assert_eq!(
                split_ok(&two_col, &key)
                    .iter()
                    .map(Option::as_deref)
                    .collect::<Vec<_>>(),
                vec![Some(a), Some(b)],
                "adversarial escape/separator run {a:?}/{b:?} must round-trip"
            );
        }
    }

    /// The precise ambiguity [`KEY_PART_ESCAPE`]'s doc comment argues naive
    /// doubling of [`COMPOSITE_KEY_SEPARATOR`] itself would create: joining
    /// `["x\u{1f}", "y"]` and joining `["x", "\u{1f}y"]` both place a
    /// trailing/leading real separator adjacent to the real field-boundary
    /// separator, producing a run of consecutive U+001F either way. A
    /// decoder that can't tell them apart would parse one of these two,
    /// distinct two-part keys wrong. This crate's two-escape-character
    /// scheme must keep them distinct and each internally correct.
    #[test]
    fn adjacent_separator_runs_do_not_collide() {
        let two_col = not_null_pk(&["warehouse", "sku"]);

        let trailing = join_pk_key(["x\u{1f}", "y"]);
        let leading = join_pk_key(["x", "\u{1f}y"]);
        assert_ne!(
            trailing, leading,
            "a trailing separator on the first component and a leading \
             separator on the second must not encode to the same text"
        );

        for (key, expected) in [
            (&trailing, vec![Some("x\u{1f}"), Some("y")]),
            (&leading, vec![Some("x"), Some("\u{1f}y")]),
        ] {
            assert_eq!(
                split_ok(&two_col, key)
                    .iter()
                    .map(Option::as_deref)
                    .collect::<Vec<_>>(),
                expected
            );
        }

        // And the case where *both* sides of the join carry a real
        // separator right at the boundary.
        let both = join_pk_key(["x\u{1f}", "\u{1f}y"]);
        assert_eq!(
            split_ok(&two_col, &both)
                .iter()
                .map(Option::as_deref)
                .collect::<Vec<_>>(),
            vec![Some("x\u{1f}"), Some("\u{1f}y")]
        );
    }

    /// [`composite_key_escape_sql`] must render the exact SQL twin of
    /// [`push_escaped_composite_key_part`]'s Rust-side escape — same
    /// ordering rationale (escape `KEY_PART_ESCAPE` first, then
    /// `COMPOSITE_KEY_SEPARATOR`) — and [`pk_key_sql_expr`] must route every
    /// column of a *multi-column* key through it, while leaving an arity-1
    /// not-null key as the bare `{pk}::text` the write path binds as a real
    /// PK value (see [`push_escaped_composite_key_part`]'s "why arity 1 is
    /// exempt").
    #[test]
    fn pk_key_sql_expr_escapes_a_real_separator_in_the_value() {
        assert_eq!(
            composite_key_escape_sql("t.\"sku\"::text"),
            "replace(replace(t.\"sku\"::text, chr(30), chr(30) || chr(30)), chr(31), \
             chr(30) || chr(31))"
        );
        assert_eq!(
            pk_key_sql_expr(&not_null_pk(&["sku"]), Some("t")),
            "t.\"sku\"::text",
            "an arity-1 not-null key renders the bare column text, unescaped"
        );
        assert_eq!(
            pk_key_sql_expr(&not_null_pk(&["warehouse", "sku"]), Some("t")),
            format!(
                "(array_to_string(array[{}, {}], chr(31)) collate \"C\")",
                composite_key_escape_sql("t.\"warehouse\"::text"),
                composite_key_escape_sql("t.\"sku\"::text"),
            )
        );
    }

    /// The two escape layers are two independent, per-concern decisions —
    /// "can this column be `NULL`?" (per column, from the
    /// catalog) and "does this key have a delimiter to protect?"
    /// (per key, from its arity) — nested, never merged. This pins all
    /// four combinations on the SQL side: [`null_key_escape_sql`] is always
    /// the *inner* layer and [`composite_key_escape_sql`] always the outer
    /// one, so the `coalesce` still sees SQL `NULL` as `NULL` and the outer
    /// `replace`s only ever see a non-`NULL` string.
    #[test]
    fn pk_key_sql_expr_nests_the_null_and_separator_escapes_per_column() {
        // Arity 1: neither key gets the separator escape; only the nullable
        // one gets the NULL layer.
        assert_eq!(
            pk_key_sql_expr(&not_null_pk(&["id"]), Some("t")),
            "t.\"id\"::text"
        );
        assert_eq!(
            pk_key_sql_expr(&pk(&["sku"]), Some("t")),
            null_key_escape_sql("t.\"sku\"::text")
        );

        // Arity 2, one column of each nullability: the not-null column gets
        // only the separator escape, the nullable one gets it wrapped
        // around its NULL escape.
        let mixed = vec![
            PrimaryKeyColumn {
                name: "warehouse".to_string(),
                data_type: "text".to_string(),
                nullable: false,
                collation: None,
            },
            PrimaryKeyColumn {
                name: "sku".to_string(),
                data_type: "text".to_string(),
                nullable: true,
                collation: None,
            },
        ];
        assert_eq!(
            pk_key_sql_expr(&mixed, Some("t")),
            format!(
                "(array_to_string(array[{}, {}], chr(31)) collate \"C\")",
                composite_key_escape_sql("t.\"warehouse\"::text"),
                composite_key_escape_sql(&null_key_escape_sql("t.\"sku\"::text")),
            )
        );
    }

    /// The Rust-side twin of the test above, end to end: one composite key
    /// holding *both* concerns at once — a nullable column carrying a real
    /// `NULL` (and, separately, a real [`NULL_KEY_SENTINEL`] value) next to
    /// a not-null column carrying a real [`COMPOSITE_KEY_SEPARATOR`] and
    /// [`KEY_PART_ESCAPE`]. Every combination must round-trip exactly, which
    /// is what "the two layers touch disjoint characters" actually buys.
    #[test]
    fn both_escape_layers_compose_in_one_composite_key() {
        let mixed = vec![
            PrimaryKeyColumn {
                name: "warehouse".to_string(),
                data_type: "text".to_string(),
                nullable: false,
                collation: None,
            },
            PrimaryKeyColumn {
                name: "sku".to_string(),
                data_type: "text".to_string(),
                nullable: true,
                collation: None,
            },
        ];

        // A NULL nullable component beside a not-null component whose value
        // genuinely contains the separator and the escape character.
        let not_null_value = "w\u{1f}1\u{1e}x";
        let key = join_pk_key([Cow::Borrowed(not_null_value), encode_key_part(None)]);
        assert_eq!(
            split_ok(&mixed, &key)
                .iter()
                .map(Option::as_deref)
                .collect::<Vec<_>>(),
            vec![Some(not_null_value), None]
        );

        // And the fully adversarial shape: every reserved character of
        // either scheme in both components, with the nullable one holding a
        // real (non-NULL) U+0001 that must not be read back as the NULL
        // sentinel.
        for nullable_value in [
            "\u{1}",
            "\u{1}\u{1}",
            "\u{1}\u{1f}\u{1e}\u{1}",
            "",
            "\u{1e}\u{1}\u{1f}",
        ] {
            let key = join_pk_key([
                Cow::Borrowed(not_null_value),
                encode_key_part(Some(nullable_value)),
            ]);
            assert_eq!(
                split_ok(&mixed, &key)
                    .iter()
                    .map(Option::as_deref)
                    .collect::<Vec<_>>(),
                vec![Some(not_null_value), Some(nullable_value)],
                "{nullable_value:?} beside a separator-valued not-null column \
                 must survive both escape layers"
            );
            assert_ne!(
                key,
                join_pk_key([Cow::Borrowed(not_null_value), encode_key_part(None)]),
                "a genuine {nullable_value:?} must never encode to the NULL key"
            );
        }

        // Arity 1 for the nullable column on its own: the NULL layer still
        // applies (it has no arity exemption) while the separator
        // layer still does not (arity 1 is exempt), so a value
        // carrying both a real sentinel and a real separator round-trips.
        let one_nullable = pk(&["sku"]);
        for value in ["\u{1}\u{1f}\u{1e}", "\u{1f}", "\u{1}"] {
            let key = join_pk_key([encode_key_part(Some(value))]);
            assert_eq!(
                split_ok(&one_nullable, &key)
                    .iter()
                    .map(Option::as_deref)
                    .collect::<Vec<_>>(),
                vec![Some(value)]
            );
        }
        assert_eq!(
            split_ok(&one_nullable, &join_pk_key([encode_key_part(None)]))
                .iter()
                .map(Option::as_deref)
                .collect::<Vec<_>>(),
            vec![None]
        );
    }

    #[test]
    fn qualified_target_table_combines_target_schema_and_name() {
        assert_eq!(
            qualified_target_table("public", &def()),
            "\"public\".\"order_totals\""
        );
        assert_eq!(
            qualified_target_table("analytics", &def()),
            "\"analytics\".\"order_totals\""
        );
    }

    fn keyed(collations: &[Option<&str>]) -> Vec<PrimaryKeyColumn> {
        collations
            .iter()
            .enumerate()
            .map(|(i, collation)| PrimaryKeyColumn {
                name: format!("k{i}"),
                data_type: if collation.is_some() {
                    "text"
                } else {
                    "integer"
                }
                .to_string(),
                nullable: false,
                collation: collation.map(str::to_string),
            })
            .collect()
    }

    /// A build's key range compares under the collations its
    /// ranges were planned under, and only where the column has one now.
    #[test]
    fn pinning_takes_the_recorded_collation_of_each_collatable_column() {
        let c = Some(r#"pg_catalog."C""#.to_string());
        let mut pk = keyed(&[Some(r#"pg_catalog."default""#), None]);
        pin_key_collations(&mut pk, Some(&[c.clone(), c.clone()]));
        assert_eq!(key_collations(&pk), vec![c.clone(), None]);
        assert_eq!(pk[0].ordered("s.k0"), r#"s.k0 collate pg_catalog."C""#);
        assert_eq!(pk[1].ordered("s.k1"), "s.k1");
    }

    #[test]
    fn pinning_leaves_a_key_with_nothing_recorded_or_another_arity_as_it_is() {
        let now = keyed(&[
            Some(r#"pg_catalog."default""#),
            Some(r#"pg_catalog."default""#),
        ]);
        let c = Some(r#"pg_catalog."C""#.to_string());
        for recorded in [None, Some(vec![c.clone()]), Some(vec![None, None])] {
            let mut pk = now.clone();
            pin_key_collations(&mut pk, recorded.as_deref());
            assert_eq!(pk, now, "{recorded:?}");
        }
    }

    /// A key index's `INCLUDE` columns are not key columns (#1722): a
    /// primary key's, and those of the unique index a table without one is
    /// keyed by. A nullable `INCLUDE` column doesn't keep a unique index over
    /// `NOT NULL` key columns from qualifying.
    #[tokio::test]
    async fn an_include_column_is_never_part_of_the_key() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let (client, connection) = tokio_postgres::connect(db.dsn(), tokio_postgres::NoTls)
            .await
            .expect("connect");
        tokio::spawn(async move {
            let _ = connection.await;
        });
        client
            .batch_execute(crate::defs::recorded_keys::TEST_TABLE_DDL)
            .await
            .expect("definition_keys");
        client
            .batch_execute(
                "create table public.p (id integer, x integer, y integer, \
                     primary key (id) include (x)); \
                 create table public.u (a integer not null, b integer not null, x integer, \
                     unique (b, a) include (x)); \
                 create table public.n (a integer not null, x integer, \
                     unique (a) include (x));",
            )
            .await
            .expect("the tables");
        for (table, expected) in [
            ("public.p", vec!["id"]),
            ("public.u", vec!["b", "a"]),
            ("public.n", vec!["a"]),
        ] {
            let key = identity_key_columns(&client, table).await.expect("the key");
            let names: Vec<&str> = key.iter().map(|c| c.name.as_str()).collect();
            assert_eq!(names, expected, "{table}");
        }
    }

    /// A unique index over an expression is no row identity, whether it
    /// covers only the expression or plain columns beside it: the key is the
    /// table's next qualifying index (#1719).
    #[tokio::test]
    async fn a_unique_index_over_an_expression_is_never_the_key() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let (client, connection) = tokio_postgres::connect(db.dsn(), tokio_postgres::NoTls)
            .await
            .expect("connect");
        tokio::spawn(async move {
            let _ = connection.await;
        });
        client
            .batch_execute(crate::defs::recorded_keys::TEST_TABLE_DDL)
            .await
            .expect("definition_keys");
        client
            .batch_execute(
                "create table public.t (r text, a integer not null, n integer); \
                 create unique index t_expr on public.t ((lower(r))); \
                 create unique index t_mixed on public.t (a, (lower(r))); \
                 alter table public.t add unique nulls not distinct (r); \
                 create table public.e (r text not null); \
                 create unique index e_expr on public.e ((lower(r)));",
            )
            .await
            .expect("the tables");
        let key = identity_key_columns(&client, "public.t")
            .await
            .expect("the key");
        let names: Vec<&str> = key.iter().map(|c| c.name.as_str()).collect();
        assert_eq!(names, ["r"]);
        assert!(
            identity_key_columns(&client, "public.e")
                .await
                .expect("the key")
                .is_empty(),
            "an expression index alone keys nothing"
        );
    }

    /// A deferrable primary key, initially immediate or deferred, is never
    /// the key (#1742): the identity reads none, with or without a record
    /// over its columns, and a source's key refuses it by name rather than
    /// fall back to another unique index.
    #[tokio::test]
    async fn a_deferrable_primary_key_is_never_the_key() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let (client, connection) = tokio_postgres::connect(db.dsn(), tokio_postgres::NoTls)
            .await
            .expect("connect");
        tokio::spawn(async move {
            let _ = connection.await;
        });
        client
            .batch_execute(crate::defs::recorded_keys::TEST_TABLE_DDL)
            .await
            .expect("definition_keys");
        client
            .batch_execute(
                "create table public.transform_definitions (target_table text); \
                 create table public.di (id integer primary key deferrable initially immediate); \
                 create table public.dd (id integer, \
                     constraint dd_key primary key (id) deferrable initially deferred); \
                 create table public.dr (id integer primary key deferrable); \
                 insert into public.definition_keys \
                     values ('public.dr', '{id}', 'public.dr'::regclass, \
                             'public.definition_keys'::regclass); \
                 create table public.dk (id integer primary key deferrable, \
                     k integer not null unique);",
            )
            .await
            .expect("the tables");
        for table in ["public.di", "public.dd", "public.dr"] {
            assert!(
                identity_key_columns(&client, table)
                    .await
                    .expect("the key")
                    .is_empty(),
                "{table}"
            );
        }
        for (table, constraint) in [
            ("public.di", "di_pkey"),
            ("public.dd", "dd_key"),
            ("public.dr", "dr_pkey"),
            ("public.dk", "dk_pkey"),
        ] {
            let err = super::super::source_key::admitted_key(&client, table, None)
                .await
                .expect_err(table);
            assert!(
                matches!(
                    &err,
                    DdlError::DeferrablePrimaryKey { table: t, constraint: c, key }
                        if t == table && c == constraint && key == &["id"]
                ),
                "{table}: {err:?}"
            );
        }
        // A KEY over the unique index beside it is the key.
        let key = super::super::source_key::admitted_key(&client, "public.dk", Some(&["k".into()]))
            .await
            .expect("KEY (k) is backed")
            .0;
        assert_eq!(key[0].name, "k");
    }
}
