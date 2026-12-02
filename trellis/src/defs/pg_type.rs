//! The PG-OID → [`ValueType`] registry. A column is classified by its
//! `pg_attribute.atttypid`, never by `format_type`'s rendered text
//! (ADR-0020): `numeric(10,2)` and `numeric` share one OID.
//!
//! [`value_type_for_oid`] is the entry point. [`PgType`] names the families
//! with no first-class [`ValueType`] variant. Classifying a family here
//! gives it no role: `docs/type-support.md#matrix` says which roles each
//! one holds.
//!
//! The OIDs are Postgres's fixed `pg_type.oid` catalog constants
//! (`src/include/catalog/pg_type.dat` upstream), identical across every
//! supported server version.

use std::collections::HashSet;
use std::fmt;
use std::sync::{Mutex, OnceLock};

use tokio_postgres::GenericClient;

use super::ast::ValueType;
use crate::float::FloatWidth;
use crate::integer::IntWidth;

/// A recognized Postgres type family with no first-class [`ValueType`]
/// variant. Carried inside [`ValueType::Other`] so a column keeps its real
/// type instead of collapsing into `Text`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PgType {
    /// `oid`: an *unsigned* 32-bit row/object identifier.
    ///
    /// Not a [`ValueType::Integer`] (see [`crate::integer`]): Postgres gives
    /// `oid` no arithmetic operators (`pg_operator` carries only its
    /// comparisons; there is no `oidpl`) and its range is unsigned.
    ///
    /// Its text rendering is canonical unsigned decimal, so it is a `JOIN`
    /// and primary key (`join_key_types::TEXT_STABLE_JOIN_KEY_TYPES`), a
    /// `GROUP BY` key and a typed literal (`typed_literal::TYPED_LITERALS`).
    Oid,
    Bytea,
    Date,
    Time,
    TimeTz,
    Timestamp,
    TimestampTz,
    Interval,
    Json,
    Jsonb,
    Inet,
    Cidr,
    MacAddr,
    MacAddr8,
    Bit,
    VarBit,
    Money,
    Xml,
    TsVector,
    TsQuery,
    /// `text[]`: the result type of `ARRAY_AGG` over a `text` argument.
    /// Never read off a source column (introspection classifies an array
    /// column as [`PgType::Unrecognized`]); only an aggregate target's
    /// declared type.
    TextArray,
    /// A user-defined enum type (`CREATE TYPE ... AS ENUM (...)`). The one
    /// variant that is not a single builtin type: a database holds many enum
    /// types with dynamically assigned OIDs, and two of them are no more
    /// comparable than a `bytea` column and a `uuid` one, so the variant
    /// carries which type it is.
    ///
    /// The payload is the interned ([`intern_enum_token`]) persisted token
    /// `"enum:<schema>.<typname>"`, [`Self::name`]'s return value, not the
    /// OID. The token is the rendering Trellis casts the column's values by,
    /// and what a definition, which has no connection, carries for the type.
    /// The type's identity is its OID (ADR-0020): each definition records it
    /// beside the token (`definition_types`,
    /// `defs::key_types::record_types`), and the staging worker's capture
    /// pass follows a rename by that OID, rewriting the token in place
    /// (`capture::baseline::follow_renamed_types`).
    ///
    /// Interning keeps [`PgType`] and [`ValueType`] `Copy`, at the cost of
    /// leaking one small string per distinct enum type this process
    /// classifies.
    Enum(&'static str),
    /// Any OID the registry doesn't recognize: arrays, ranges, composite
    /// types, geometric types, domains and extension types such as `citext`
    /// (`docs/type-support.md#unreferenceable-types`).
    Unrecognized,
}

/// The persisted-token prefix of [`PgType::Enum`], within the token space
/// [`PgType::name`] shares with [`ValueType`]'s own tokens
/// (`catalog::encode_value_type`/`decode_value_type`). No other token
/// contains a `:`. [`PgType::from_name`] checks the prefix explicitly, so a
/// corrupt or newer-version token still decodes to `None` (a named
/// `CatalogError::UnknownValueType`) instead of being misparsed as an enum.
const ENUM_TOKEN_PREFIX: &str = "enum:";

/// Interns `qualified_name` (`"schema.typname"`, see `intake::qualify`) as
/// this process's one `&'static str` persisted token for that enum type, so
/// the process leaks at most one string per distinct enum type it sees.
fn intern_enum_token(qualified_name: &str) -> &'static str {
    static INTERNED: OnceLock<Mutex<HashSet<&'static str>>> = OnceLock::new();
    let token = format!("{ENUM_TOKEN_PREFIX}{qualified_name}");
    let set = INTERNED.get_or_init(|| Mutex::new(HashSet::new()));
    let mut guard = set.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    if let Some(existing) = guard.get(token.as_str()) {
        return existing;
    }
    let leaked: &'static str = Box::leak(token.into_boxed_str());
    guard.insert(leaked);
    leaked
}

impl PgType {
    /// The stable token this family serializes to in
    /// `transform_definitions.source_columns` (`catalog::encode_value_type`)
    /// — a persistence/diagnostic identity only. Every token below is
    /// unambiguous against [`ValueType`]'s own `numeric`/`text`/`boolean`/
    /// `uuid` tokens, so the two namespaces can share one column.
    ///
    /// **Not** the token to emit into generated SQL: [`Self::Unrecognized`]'s
    /// `"unrecognized"` is a deliberate non-type, so use
    /// [`Self::sql_type_name`] for DDL and `::` casts.
    pub const fn name(self) -> &'static str {
        match self {
            PgType::Oid => "oid",
            PgType::Bytea => "bytea",
            PgType::Date => "date",
            PgType::Time => "time",
            PgType::TimeTz => "timetz",
            PgType::Timestamp => "timestamp",
            PgType::TimestampTz => "timestamptz",
            PgType::Interval => "interval",
            PgType::Json => "json",
            PgType::Jsonb => "jsonb",
            PgType::Inet => "inet",
            PgType::Cidr => "cidr",
            PgType::MacAddr => "macaddr",
            PgType::MacAddr8 => "macaddr8",
            PgType::Bit => "bit",
            PgType::VarBit => "varbit",
            PgType::Money => "money",
            PgType::Xml => "xml",
            PgType::TsVector => "tsvector",
            PgType::TsQuery => "tsquery",
            PgType::TextArray => "text[]",
            // Already the persisted token.
            PgType::Enum(token) => token,
            PgType::Unrecognized => "unrecognized",
        }
    }

    /// The schema-qualified name this enum type was introspected under
    /// (`"public.status_enum"`, no `enum:` prefix); `None` for every other
    /// variant.
    pub fn enum_qualified_name(self) -> Option<&'static str> {
        match self {
            PgType::Enum(token) => Some(&token[ENUM_TOKEN_PREFIX.len()..]),
            _ => None,
        }
    }

    /// Builds a [`PgType::Enum`] for the schema-qualified enum type name
    /// `qualified_name` (`"schema.typname"`, as returned by
    /// [`lookup_enum_qualified_name`]). The sole constructor for that
    /// variant, so every [`PgType::Enum`] holds an interned token.
    pub(crate) fn for_enum(qualified_name: &str) -> PgType {
        PgType::Enum(intern_enum_token(qualified_name))
    }

    /// The Postgres type name this family renders as in generated SQL: a
    /// target column's declared type (`super::ddl::pg_type_name`) and the
    /// cast that turns a staged text value back into its native type
    /// (`staging::apply`'s `field_pg_types`, `$n::text::<name>`).
    ///
    /// [`Self::name`] for every family but three. [`Self::Unrecognized`]
    /// renders as `text`: `"unrecognized"` is not a Postgres type, and
    /// interpolating it fails with SQLSTATE 42704. [`Self::Enum`] renders
    /// its schema and type name quoted (`crate::pool::quote_ident`), because
    /// a `CREATE TYPE` name can hold any characters; it is the only arm that
    /// allocates. [`Self::Bit`] is explained below.
    pub fn sql_type_name(self) -> std::borrow::Cow<'static, str> {
        match self {
            PgType::Unrecognized => std::borrow::Cow::Borrowed("text"),
            PgType::Enum(_) => {
                let qualified = self
                    .enum_qualified_name()
                    .expect("PgType::Enum always has a qualified name");
                let (schema, typname) = qualified
                    .split_once('.')
                    .expect("interned enum tokens are always schema.typname-shaped");
                std::borrow::Cow::Owned(format!(
                    "{}.{}",
                    crate::pool::quote_ident(schema),
                    crate::pool::quote_ident(typname)
                ))
            }
            // Unquoted, `bit` is `bit(1)`, which holds one bit and fails (or
            // truncates a cast to) every wider value. The quoted name is the
            // type with no length ([`super::copy_type::UNLIMITED_BIT`]).
            PgType::Bit => std::borrow::Cow::Borrowed(super::copy_type::UNLIMITED_BIT),
            other => std::borrow::Cow::Borrowed(other.name()),
        }
    }

    /// The inverse of [`Self::name`], for decoding a persisted
    /// `source_columns` entry. `None` for a token this build doesn't
    /// recognize, so a newer writer's token reaching an older reader is a
    /// named [`super::catalog::CatalogError::UnknownValueType`], not a
    /// silent misparse. A token carrying [`ENUM_TOKEN_PREFIX`] decodes to
    /// [`PgType::Enum`].
    pub fn from_name(text: &str) -> Option<PgType> {
        if let Some(qualified) = text.strip_prefix(ENUM_TOKEN_PREFIX) {
            return Some(PgType::Enum(intern_enum_token(qualified)));
        }
        Some(match text {
            "oid" => PgType::Oid,
            "bytea" => PgType::Bytea,
            "date" => PgType::Date,
            "time" => PgType::Time,
            "timetz" => PgType::TimeTz,
            "timestamp" => PgType::Timestamp,
            "timestamptz" => PgType::TimestampTz,
            "interval" => PgType::Interval,
            "json" => PgType::Json,
            "jsonb" => PgType::Jsonb,
            "inet" => PgType::Inet,
            "cidr" => PgType::Cidr,
            "macaddr" => PgType::MacAddr,
            "macaddr8" => PgType::MacAddr8,
            "bit" => PgType::Bit,
            "varbit" => PgType::VarBit,
            "money" => PgType::Money,
            "xml" => PgType::Xml,
            "tsvector" => PgType::TsVector,
            "tsquery" => PgType::TsQuery,
            "text[]" => PgType::TextArray,
            "unrecognized" => PgType::Unrecognized,
            _ => return None,
        })
    }
}

/// The type as a user names it in a message: an enum by its schema-qualified
/// name (`public.status`), every other type by [`Self::name`]. Never persisted
/// or parsed back; [`Self::name`] is the persisted token.
impl fmt::Display for PgType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.enum_qualified_name().unwrap_or(self.name()))
    }
}

/// Whether `type_oid` is `text` or `varchar`: one family to Postgres, which
/// compares both as `text` and checks a `varchar(n)`'s length only on
/// assignment (ADR-0020, the string family of a `JOIN` `ON` pair).
pub(crate) fn is_string_oid(type_oid: u32) -> bool {
    matches!(type_oid, oid::TEXT | oid::VARCHAR)
}

/// Whether two columns pair in a `JOIN`'s `ON` (ADR-0020): the same type OID,
/// or both in the string family, and the same collation. A type modifier
/// never counts.
pub(crate) fn columns_pair(
    (left_oid, left_collation): (u32, u32),
    (right_oid, right_collation): (u32, u32),
) -> bool {
    left_collation == right_collation
        && (left_oid == right_oid || (is_string_oid(left_oid) && is_string_oid(right_oid)))
}

// Builtin `pg_type.oid` values this registry classifies: fixed Postgres
// catalog constants (`src/include/catalog/pg_type.dat` upstream).
pub(crate) mod oid {
    pub const BOOL: u32 = 16;
    pub const BYTEA: u32 = 17;
    pub const NAME: u32 = 19;
    pub const INT8: u32 = 20;
    pub const INT2: u32 = 21;
    pub const INT4: u32 = 23;
    pub const TEXT: u32 = 25;
    pub const OID: u32 = 26;
    pub const JSON: u32 = 114;
    pub const XML: u32 = 142;
    pub const CIDR: u32 = 650;
    pub const FLOAT4: u32 = 700;
    pub const FLOAT8: u32 = 701;
    pub const MACADDR8: u32 = 774;
    pub const MONEY: u32 = 790;
    pub const MACADDR: u32 = 829;
    pub const INET: u32 = 869;
    pub const BPCHAR: u32 = 1042;
    pub const VARCHAR: u32 = 1043;
    pub const DATE: u32 = 1082;
    pub const TIME: u32 = 1083;
    pub const TIMESTAMP: u32 = 1114;
    pub const TIMESTAMPTZ: u32 = 1184;
    pub const INTERVAL: u32 = 1186;
    pub const TIMETZ: u32 = 1266;
    pub const BIT: u32 = 1560;
    pub const VARBIT: u32 = 1562;
    pub const NUMERIC: u32 = 1700;
    pub const UUID: u32 = 2950;
    pub const TSVECTOR: u32 = 3614;
    pub const TSQUERY: u32 = 3615;
    pub const JSONB: u32 = 3802;
}

/// Classifies a column's `pg_attribute.atttypid` into a [`ValueType`] for
/// every fixed builtin family, without a query.
///
/// Anything else (an array, range, composite or geometric type, an enum, a
/// domain, an extension type like `citext`) is
/// `ValueType::Other(PgType::Unrecognized)`, never `Text`.
/// [`value_type_for_oid`] also recognizes enum types.
fn value_type_for_builtin_oid(type_oid: u32) -> ValueType {
    match type_oid {
        oid::BOOL => ValueType::Boolean,
        oid::UUID => ValueType::Uuid,
        oid::INT2 => ValueType::Integer(IntWidth::Int2),
        oid::INT4 => ValueType::Integer(IntWidth::Int4),
        oid::INT8 => ValueType::Integer(IntWidth::Int8),
        oid::FLOAT4 => ValueType::Float(FloatWidth::Float4),
        oid::FLOAT8 => ValueType::Float(FloatWidth::Float8),
        oid::NUMERIC => ValueType::Numeric,
        oid::TEXT | oid::VARCHAR | oid::BPCHAR | oid::NAME => ValueType::Text,
        oid::OID => ValueType::Other(PgType::Oid),
        oid::BYTEA => ValueType::Other(PgType::Bytea),
        oid::DATE => ValueType::Other(PgType::Date),
        oid::TIME => ValueType::Other(PgType::Time),
        oid::TIMETZ => ValueType::Other(PgType::TimeTz),
        oid::TIMESTAMP => ValueType::Other(PgType::Timestamp),
        oid::TIMESTAMPTZ => ValueType::Other(PgType::TimestampTz),
        oid::INTERVAL => ValueType::Other(PgType::Interval),
        oid::JSON => ValueType::Other(PgType::Json),
        oid::JSONB => ValueType::Other(PgType::Jsonb),
        oid::INET => ValueType::Other(PgType::Inet),
        oid::CIDR => ValueType::Other(PgType::Cidr),
        oid::MACADDR => ValueType::Other(PgType::MacAddr),
        oid::MACADDR8 => ValueType::Other(PgType::MacAddr8),
        oid::BIT => ValueType::Other(PgType::Bit),
        oid::VARBIT => ValueType::Other(PgType::VarBit),
        oid::MONEY => ValueType::Other(PgType::Money),
        oid::XML => ValueType::Other(PgType::Xml),
        oid::TSVECTOR => ValueType::Other(PgType::TsVector),
        oid::TSQUERY => ValueType::Other(PgType::TsQuery),
        _ => ValueType::Other(PgType::Unrecognized),
    }
}

/// Classifies a column's `pg_attribute.atttypid` into a [`ValueType`]:
/// [`value_type_for_builtin_oid`], plus user-defined enum types.
///
/// A fixed builtin OID resolves with no query. Any other OID asks
/// `pg_catalog` whether it names a live enum type (`pg_type.typtype = 'e'`)
/// and for its schema-qualified name, which [`PgType::for_enum`] interns. A
/// dropped type's OID, or any type the registry doesn't place, is
/// [`PgType::Unrecognized`] (`docs/type-support.md#enums`).
///
/// Generic over [`GenericClient`] so the `ALTER TRANSFORM` type-change
/// recheck can classify on its own row-locking transaction: taking a second
/// pooled connection mid-transaction risks a pool-exhaustion deadlock (see
/// `ddl::source_primary_key_in_txn`). Other callers pass a pooled client.
pub async fn value_type_for_oid(
    client: &impl GenericClient,
    type_oid: u32,
) -> Result<ValueType, tokio_postgres::Error> {
    let builtin = value_type_for_builtin_oid(type_oid);
    if builtin != ValueType::Other(PgType::Unrecognized) {
        return Ok(builtin);
    }
    Ok(match lookup_enum_qualified_name(client, type_oid).await? {
        Some(qualified) => ValueType::Other(PgType::for_enum(&qualified)),
        None => ValueType::Other(PgType::Unrecognized),
    })
}

/// [`value_type_for_oid`] over a type whose catalog row is already read
/// (`super::live_table`): `enum_name` is the type's `(nspname, typname)`
/// when it is a live enum (`typtype = 'e'`), `None` otherwise. Classifies
/// exactly as [`value_type_for_oid`] does, without a query.
pub(crate) fn value_type_for_read_type(
    type_oid: u32,
    enum_name: Option<(&str, &str)>,
) -> ValueType {
    let builtin = value_type_for_builtin_oid(type_oid);
    if builtin != ValueType::Other(PgType::Unrecognized) {
        return builtin;
    }
    match enum_name.and_then(|(schema, typname)| crate::intake::qualify(schema, typname).ok()) {
        Some(qualified) => ValueType::Other(PgType::for_enum(&qualified)),
        None => ValueType::Other(PgType::Unrecognized),
    }
}

/// Returns the schema-qualified name of `type_oid` (`"schema.typname"`,
/// joined by `intake::qualify`) iff it names a live enum type
/// (`pg_type.typtype = 'e'`); `None` for a non-enum type or an OID naming
/// nothing live.
///
/// `intake::qualify` refuses a `.` inside either component, so a dotted
/// schema or type name degrades to [`PgType::Unrecognized`] instead of
/// mis-joining.
async fn lookup_enum_qualified_name(
    client: &impl GenericClient,
    type_oid: u32,
) -> Result<Option<String>, tokio_postgres::Error> {
    let row = client
        .query_opt(
            "select n.nspname::text, t.typname::text \
             from pg_catalog.pg_type t \
             join pg_catalog.pg_namespace n on n.oid = t.typnamespace \
             where t.oid = $1 and t.typtype = 'e'",
            &[&type_oid],
        )
        .await?;
    Ok(row.and_then(|row| {
        let schema: String = row.get(0);
        let typname: String = row.get(1);
        crate::intake::qualify(&schema, &typname).ok()
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn well_known_builtins_classify_as_expected() {
        assert_eq!(value_type_for_builtin_oid(oid::BOOL), ValueType::Boolean);
        assert_eq!(value_type_for_builtin_oid(oid::UUID), ValueType::Uuid);
        assert_eq!(value_type_for_builtin_oid(oid::TEXT), ValueType::Text);
        assert_eq!(value_type_for_builtin_oid(oid::VARCHAR), ValueType::Text);
        assert_eq!(
            value_type_for_builtin_oid(oid::INT2),
            ValueType::Integer(IntWidth::Int2)
        );
        assert_eq!(
            value_type_for_builtin_oid(oid::INT4),
            ValueType::Integer(IntWidth::Int4)
        );
        assert_eq!(
            value_type_for_builtin_oid(oid::INT8),
            ValueType::Integer(IntWidth::Int8)
        );
        assert_eq!(value_type_for_builtin_oid(oid::NUMERIC), ValueType::Numeric);
        assert_eq!(
            value_type_for_builtin_oid(oid::FLOAT4),
            ValueType::Float(FloatWidth::Float4)
        );
        assert_eq!(
            value_type_for_builtin_oid(oid::FLOAT8),
            ValueType::Float(FloatWidth::Float8)
        );
        assert_eq!(
            value_type_for_builtin_oid(oid::BYTEA),
            ValueType::Other(PgType::Bytea)
        );
        assert_eq!(
            value_type_for_builtin_oid(oid::JSONB),
            ValueType::Other(PgType::Jsonb)
        );
        assert_eq!(
            value_type_for_builtin_oid(oid::TIMESTAMPTZ),
            ValueType::Other(PgType::TimestampTz)
        );
    }

    #[test]
    fn unrecognized_oid_is_tagged_not_silently_text() {
        // A made-up OID with no builtin meaning (e.g. an enum's dynamically
        // assigned type) must not collapse into `Text`.
        assert_eq!(
            value_type_for_builtin_oid(999_999),
            ValueType::Other(PgType::Unrecognized)
        );
    }

    /// A representative [`PgType::Enum`], for the tests below that need one
    /// — a plain string literal (`&'static str`) is a perfectly valid
    /// interned-token payload, no call into [`intern_enum_token`] required.
    const DEMO_ENUM: PgType = PgType::Enum("enum:public.demo_enum");

    /// Every [`PgType`] variant, so the tests below stay exhaustive by
    /// construction.
    const ALL: [PgType; 23] = [
        PgType::Oid,
        PgType::Bytea,
        PgType::Date,
        PgType::Time,
        PgType::TimeTz,
        PgType::Timestamp,
        PgType::TimestampTz,
        PgType::Interval,
        PgType::Json,
        PgType::Jsonb,
        PgType::Inet,
        PgType::Cidr,
        PgType::MacAddr,
        PgType::MacAddr8,
        PgType::Bit,
        PgType::VarBit,
        PgType::Money,
        PgType::Xml,
        PgType::TsVector,
        PgType::TsQuery,
        PgType::TextArray,
        DEMO_ENUM,
        PgType::Unrecognized,
    ];

    #[test]
    fn every_pg_type_name_round_trips() {
        for pg_type in ALL {
            assert_eq!(PgType::from_name(pg_type.name()), Some(pg_type));
        }
    }

    #[test]
    fn sql_type_name_is_never_the_unrecognized_non_type() {
        for pg_type in ALL {
            let sql = pg_type.sql_type_name();
            assert_ne!(
                sql, "unrecognized",
                "{pg_type} must not render a fake pg type into SQL"
            );
            match pg_type {
                PgType::Unrecognized => assert_eq!(sql, "text"),
                // The one family whose SQL rendering isn't its
                // persisted token verbatim — it's quoted-and-qualified,
                // since an enum type's name is chosen by whoever ran
                // `CREATE TYPE`, not by this crate. See `PgType::sql_type_name`'s
                // own doc comment.
                PgType::Enum(_) => assert_eq!(sql, "\"public\".\"demo_enum\""),
                PgType::Bit => assert_eq!(sql, "\"bit\""),
                _ => assert_eq!(
                    sql,
                    pg_type.name(),
                    "a recognized family's SQL keyword is its persisted token"
                ),
            }
        }
    }

    #[test]
    fn unknown_persisted_token_does_not_parse() {
        assert_eq!(PgType::from_name("frobnicate"), None);
    }

    #[test]
    fn enum_qualified_name_strips_the_persisted_prefix() {
        assert_eq!(DEMO_ENUM.enum_qualified_name(), Some("public.demo_enum"));
        assert_eq!(PgType::Bytea.enum_qualified_name(), None);
    }

    #[test]
    fn display_names_an_enum_without_the_persisted_prefix() {
        assert_eq!(DEMO_ENUM.to_string(), "public.demo_enum");
        assert_eq!(DEMO_ENUM.name(), "enum:public.demo_enum");
        assert_eq!(PgType::Bytea.to_string(), "bytea");
    }

    #[test]
    fn two_distinct_enum_types_are_not_the_same_pgtype() {
        // The risk: "enum-ness" alone must not be
        // conflated across distinct `CREATE TYPE`s.
        let status = PgType::for_enum("public.status_enum");
        let priority = PgType::for_enum("public.priority_enum");
        assert_ne!(status, priority);
        assert_ne!(ValueType::Other(status), ValueType::Other(priority));
    }

    #[test]
    fn for_enum_interns_so_repeat_classifications_share_one_token() {
        let a = PgType::for_enum("public.status_enum");
        let b = PgType::for_enum("public.status_enum");
        assert_eq!(a, b);
        let (PgType::Enum(ta), PgType::Enum(tb)) = (a, b) else {
            unreachable!("for_enum always returns PgType::Enum");
        };
        // Same *pointer*, not just equal contents — the whole point of
        // interning.
        assert!(std::ptr::eq(ta, tb));
    }
}
