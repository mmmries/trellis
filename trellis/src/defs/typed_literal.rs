//! Typed-literal grammar for calculated fields: `DATE '2024-01-01'` and the
//! equivalent `CAST('2024-01-01' AS date)`, the only way to spell a constant
//! of a type with no bare literal syntax. Both parse to the same
//! [`super::ast::Expr::TypedLiteral`], as Postgres folds both to
//! `'2024-01-01'::date`.
//!
//! [`TYPED_LITERALS`] is the allowlist ([`PgType`] families and the floats),
//! each keyword with the checker [`super::validate`] runs on its text;
//! [`render_sql`] is the one renderer. The rule is
//! `docs/decisions/0004-transform-definition-grammar.md#typed-literals-spell-constants-in-canonical-postgres-form`;
//! the per-type summary is `docs/type-support.md#typed-literals-and-casts`.
//!
//! What the checkers rely on:
//!
//! * "Canonical" means Postgres's output under the GUCs
//!   [`crate::pool::DETERMINISTIC_TEXT_OUTPUT_GUCS`] pins (`DateStyle`,
//!   `bytea_output`).
//! * `date_in` and `timestamp_in` are `STABLE`, not `IMMUTABLE`: they accept
//!   relative spellings (`DATE 'today'`, `TIMESTAMP 'now'`). Admitting only
//!   an absolute ISO-8601 spelling removes that surface, and a
//!   leading-4-digit-year ISO spelling parses to the same value under every
//!   `DateStyle`.
//! * The check is pure and runs on every path that types an expression,
//!   run-time re-inference and hand-built ASTs included, so a literal
//!   Postgres would reject never reaches the renderer. It does not depend on
//!   the Postgres version and needs no floor feature: older canonical output
//!   stays valid input.
//! * `<expr>::<type>` is not accepted: [`super::lexer`] rejects a `:` with a
//!   message naming the two accepted spellings. A `CAST` over a non-literal
//!   admits only the pairs in [`super::registry::cast_result_type`].

use super::ast::ValueType;
use super::pg_type::PgType;
use crate::float::{self, FloatWidth};

/// One type keyword the typed-literal grammar accepts, and the check its
/// literal text must pass.
#[derive(Clone, Copy)]
pub struct TypedLiteralSpec {
    /// The canonical, uppercased type keyword (`DATE`, `TIMESTAMP`, ...).
    /// [`super::parser`] matches it against an already-uppercased
    /// identifier, and rejoins the one two-word keyword, `DOUBLE PRECISION`,
    /// before looking it up.
    ///
    /// Always the uppercase of [`super::ddl::pg_type_name`] for
    /// [`Self::value_type`], so the spelling a user writes is the spelling
    /// the oracle renders back.
    pub keyword: &'static str,
    /// The type this literal produces: the field's inferred [`ValueType`]
    /// and hence its target column's Postgres type.
    ///
    /// A full [`ValueType`], not a [`PgType`], because `real`/`double
    /// precision` are [`ValueType::Float`] and have no bare literal syntax
    /// (`pg_typeof(1.5)` is `numeric`).
    pub value_type: ValueType,
    /// Checks the literal's text is in this family's canonical Postgres
    /// output spelling, returning a description of the expected shape on
    /// failure.
    pub canonical: fn(&str) -> Result<(), &'static str>,
    /// The release this literal arrived in, which raises the floor of a
    /// definition using it (ADR-0024, [`super::floor`]).
    pub since: super::floor::Release,
}

/// The type keywords a typed literal may name. A family earns a row only
/// when its text I/O is immutable over the admitted spellings and a checker
/// can decide canonical form offline. A row does not make a family a key or
/// an aggregate.
///
/// Held back:
///
/// * **`timestamptz`**: no canonical-form checker exists. Its rendering is
///   deterministic (`TimeZone` is pinned,
///   [`crate::pool::DETERMINISTIC_TEXT_OUTPUT_GUCS`]); `canonical_timetz`
///   is the template (require a fully-numeric offset).
/// * **`interval`**: `interval_in` reads `IntervalStyle`, so the same text
///   parses to different values on different servers: `'-1 2:03:04'` is
///   `-1 days +02:03:04` under `postgres` and `-1 day -2:03:04` under
///   `sql_standard`. Trellis pins `IntervalStyle` for its own output only;
///   a definition installed against one server must stay correct when read
///   on another.
/// * **`bit`** (fixed-length): a bare `bit` is `bit(1)` and [`render_sql`]
///   emits the bare type name, so `'101'::bit` truncates to `'1'`. A bare
///   `bit varying` is unconstrained.
/// * **`smallint`, `integer`, `bigint`**: a bare `5` is already `integer`
///   and a bare `3000000000` `bigint`, so a keyword would be a second
///   spelling. `smallint` has no bare spelling in Postgres either; adding
///   it is one row plus a checker.
/// * **`money`, `json`, `xml`, `tsvector`, `tsquery`**: locale-dependent
///   text I/O, or no useful immutable equality
///   (`docs/type-support.md#immutability`).
/// * **[`PgType::Unrecognized`]**: not a Postgres type keyword (it renders
///   as `text`).
///
/// `real`/`double precision` need their rows: a float has no bare spelling
/// (`pg_typeof(1.5e0)` is `numeric`). `jsonb` needs only a checker, not a
/// reimplementation of `jsonb_out`: [`crate::jsonb::canonical_jsonb`]
/// rejects a non-canonical spelling instead of normalizing it.
pub const TYPED_LITERALS: &[TypedLiteralSpec] = &[
    TypedLiteralSpec {
        keyword: "DATE",
        value_type: ValueType::Other(PgType::Date),
        canonical: canonical_date,
        since: super::floor::BASELINE,
    },
    TypedLiteralSpec {
        keyword: "TIMESTAMP",
        value_type: ValueType::Other(PgType::Timestamp),
        canonical: canonical_timestamp,
        since: super::floor::BASELINE,
    },
    TypedLiteralSpec {
        keyword: "BYTEA",
        value_type: ValueType::Other(PgType::Bytea),
        canonical: canonical_bytea,
        since: super::floor::BASELINE,
    },
    // `time_out` and `timetz_out` are `IMMUTABLE` and read no GUC (the
    // other temporal output functions are `STABLE`). `time_in`/`timetz_in`
    // are `STABLE` (`TIME 'now'`, and `timetz`'s zone abbreviations resolve
    // against the session's timezone set); the checkers remove that surface
    // by admitting only a fully-numeric offset.
    TypedLiteralSpec {
        keyword: "TIME",
        value_type: ValueType::Other(PgType::Time),
        canonical: canonical_time,
        since: super::floor::BASELINE,
    },
    TypedLiteralSpec {
        keyword: "TIMETZ",
        value_type: ValueType::Other(PgType::TimeTz),
        canonical: canonical_timetz,
        since: super::floor::BASELINE,
    },
    // `oidin`/`oidout` are `IMMUTABLE`, and `oid_out`'s canonical form is
    // plain unsigned decimal.
    TypedLiteralSpec {
        keyword: "OID",
        value_type: ValueType::Other(PgType::Oid),
        canonical: canonical_oid,
        since: super::floor::BASELINE,
    },
    // `float4in`/`float8in` and `float4out`/`float8out` are `IMMUTABLE`.
    // `crate::float::render` reproduces the output functions exactly, so the
    // checkers are `crate::float::parse`.
    TypedLiteralSpec {
        keyword: "REAL",
        value_type: ValueType::Float(FloatWidth::Float4),
        canonical: canonical_float4,
        since: super::floor::BASELINE,
    },
    TypedLiteralSpec {
        keyword: "DOUBLE PRECISION",
        value_type: ValueType::Float(FloatWidth::Float8),
        canonical: canonical_float8,
        since: super::floor::BASELINE,
    },
    // Canonical form is `network_show`'s (`<col>::text`'s)
    // always-explicit-netmask spelling, not `inet_out`'s host-elided one:
    // see `crate::netaddr`.
    TypedLiteralSpec {
        keyword: "INET",
        value_type: ValueType::Other(PgType::Inet),
        canonical: crate::netaddr::canonical_inet,
        since: super::floor::BASELINE,
    },
    // `cidr_out` and `network_show` agree (neither elides the netmask); the
    // extra bar over `INET` is `cidr_in`'s host-bits-must-be-zero rule.
    TypedLiteralSpec {
        keyword: "CIDR",
        value_type: ValueType::Other(PgType::Cidr),
        canonical: crate::netaddr::canonical_cidr,
        since: super::floor::BASELINE,
    },
    TypedLiteralSpec {
        keyword: "MACADDR",
        value_type: ValueType::Other(PgType::MacAddr),
        canonical: crate::netaddr::canonical_macaddr,
        since: super::floor::BASELINE,
    },
    TypedLiteralSpec {
        keyword: "MACADDR8",
        value_type: ValueType::Other(PgType::MacAddr8),
        canonical: crate::netaddr::canonical_macaddr8,
        since: super::floor::BASELINE,
    },
    // `varbit_in`/`varbit_out` are `IMMUTABLE` and read no GUC, and a bare
    // `bit varying` is unconstrained (unlike `bit`, see the doc comment
    // above). Canonical form is the bit string's own `0`/`1` characters.
    TypedLiteralSpec {
        keyword: "VARBIT",
        value_type: ValueType::Other(PgType::VarBit),
        canonical: canonical_varbit,
        since: super::floor::BASELINE,
    },
    TypedLiteralSpec {
        keyword: "JSONB",
        value_type: ValueType::Other(PgType::Jsonb),
        canonical: crate::jsonb::canonical_jsonb,
        since: super::floor::BASELINE,
    },
];

/// Looks up a typed-literal type keyword by its canonical uppercased name.
pub fn lookup_typed_literal(keyword: &str) -> Option<&'static TypedLiteralSpec> {
    TYPED_LITERALS.iter().find(|spec| spec.keyword == keyword)
}

/// Renders a typed literal back to Postgres SQL. The one renderer for the
/// oracle ([`super::oracle::render_expr_sql`] and
/// [`super::oracle::render_qualified_expr_sql`]), the 1-1 build and
/// `staging::self_check`'s recompute leg, so they can't drift.
///
/// Emits `'<text>'::<type>`, not `<type> '<text>'`: Postgres prints that
/// form for both spellings, every other literal arm emits `::`, and a
/// trailing cast is unambiguous wherever an operand can appear.
///
/// Quotes are doubled. Backslashes need no escaping:
/// `crate::pool::DETERMINISTIC_TEXT_OUTPUT_GUCS` pins
/// `standard_conforming_strings` to `on`, so `'\x0102'` is six literal
/// characters, as a canonical `bytea` literal has to be.
pub fn render_sql(value_type: ValueType, text: &str) -> String {
    format!(
        "'{}'::{}",
        text.replace('\'', "''"),
        super::ddl::pg_type_name(value_type)
    )
}

/// `real`'s canonical `float4out` rendering: whatever [`crate::float::parse`]
/// accepts, which is exactly what [`crate::float::render`] emits.
fn canonical_float4(text: &str) -> Result<(), &'static str> {
    canonical_float(text, FloatWidth::Float4)
}

/// `double precision`'s canonical `float8out` rendering — see
/// [`canonical_float4`].
fn canonical_float8(text: &str) -> Result<(), &'static str> {
    canonical_float(text, FloatWidth::Float8)
}

fn canonical_float(text: &str, width: FloatWidth) -> Result<(), &'static str> {
    const SHAPE: &str = "a value in the shortest round-tripping decimal form \
         `float4out`/`float8out` emits for this width (no `+` sign, no \
         trailing zeros, no `E`, exponent written as e.g. `1e+30`), or one \
         of `NaN`, `Infinity`, `-Infinity`";
    float::parse(text, width).map(|_| ()).map_err(|_| SHAPE)
}

/// Plain unsigned decimal in `0 ..= 4294967295`, the spelling `oid_out`
/// emits: no sign, no padding, no leading zero. `-1` is rejected even though
/// `oidin` accepts it (wrapping to `4294967295`): its text differs from what
/// the value renders back as.
fn canonical_oid(text: &str) -> Result<(), &'static str> {
    const SHAPE: &str = "an unsigned decimal in 0..=4294967295, with no sign and no leading zeros";
    if text.is_empty() || !text.bytes().all(|b| b.is_ascii_digit()) {
        return Err(SHAPE);
    }
    if text.len() > 1 && text.starts_with('0') {
        return Err(SHAPE);
    }
    match text.parse::<u32>() {
        Ok(_) => Ok(()),
        Err(_) => Err(SHAPE),
    }
}

/// `YYYY-MM-DD`, the spelling `date_out` emits under the ISO `DateStyle`.
///
/// Rejects every relative/special spelling `date_in` also accepts
/// (`today`, `yesterday`, `tomorrow`, `now`, `epoch`, `infinity`,
/// `-infinity`) — the reason `date_in` is `STABLE` — as well as the
/// zero-padding-optional and `DateStyle`-ambiguous forms (`2024-1-5`,
/// `01/02/2024`) that would round-trip to different text than they were
/// written as, or to a different *date* under a different `DateStyle`.
fn canonical_date(text: &str) -> Result<(), &'static str> {
    let bytes = text.as_bytes();
    if bytes.len() != 10 || bytes[4] != b'-' || bytes[7] != b'-' {
        return Err(DATE_SHAPE);
    }
    let year = parse_fixed(&text[0..4]).ok_or(DATE_SHAPE)?;
    let month = parse_fixed(&text[5..7]).ok_or(DATE_SHAPE)?;
    let day = parse_fixed(&text[8..10]).ok_or(DATE_SHAPE)?;
    check_ymd(year, month, day)
}

/// `YYYY-MM-DD HH:MM:SS[.F[FFFFF]]`, the spelling `timestamp_out` emits
/// under the ISO `DateStyle`.
///
/// The fractional-seconds part is optional and, when present, must have no
/// trailing zero: Postgres renders `12:00:00.100` back as `12:00:00.1`, so
/// the padded form is not canonical. Six digits is
/// `timestamp`'s full microsecond resolution — a seventh is silently rounded
/// away by `timestamp_in`, so it can't round-trip either.
///
/// Seconds are capped at 59 rather than 60 for the same reason: Postgres
/// accepts `:60` and normalizes it into the next minute.
fn canonical_timestamp(text: &str) -> Result<(), &'static str> {
    let (date_part, time_part) = text.split_once(' ').ok_or(TIMESTAMP_SHAPE)?;
    canonical_date(date_part).map_err(|_| TIMESTAMP_SHAPE)?;

    let (hms, fraction) = match time_part.split_once('.') {
        Some((hms, fraction)) => (hms, Some(fraction)),
        None => (time_part, None),
    };
    let bytes = hms.as_bytes();
    if bytes.len() != 8 || bytes[2] != b':' || bytes[5] != b':' {
        return Err(TIMESTAMP_SHAPE);
    }
    let hour = parse_fixed(&hms[0..2]).ok_or(TIMESTAMP_SHAPE)?;
    let minute = parse_fixed(&hms[3..5]).ok_or(TIMESTAMP_SHAPE)?;
    let second = parse_fixed(&hms[6..8]).ok_or(TIMESTAMP_SHAPE)?;
    if hour > 23 || minute > 59 || second > 59 {
        return Err(TIMESTAMP_SHAPE);
    }

    if let Some(fraction) = fraction {
        if fraction.is_empty() || fraction.len() > 6 {
            return Err(TIMESTAMP_SHAPE);
        }
        if !fraction.bytes().all(|b| b.is_ascii_digit()) {
            return Err(TIMESTAMP_SHAPE);
        }
        if fraction.ends_with('0') {
            return Err(TIMESTAMP_SHAPE);
        }
    }
    Ok(())
}

/// `\x` followed by an even number of lowercase hex digits — the spelling
/// `byteaout` emits under the default `bytea_output = 'hex'`.
///
/// The empty value `\x` is valid (an empty `bytea`). Postgres's older
/// `escape` input format (`'\\000'`) is rejected: `byteaout` never *emits*
/// it under the default GUC, so it isn't canonical, and its backslash
/// doubling is a second, ambiguous spelling of values the hex form already
/// covers. Uppercase hex is rejected for the same round-trip reason as an
/// unpadded date — `byteaout` emits lowercase.
fn canonical_bytea(text: &str) -> Result<(), &'static str> {
    let Some(hex) = text.strip_prefix("\\x") else {
        return Err(BYTEA_SHAPE);
    };
    if !hex.len().is_multiple_of(2) {
        return Err(BYTEA_SHAPE);
    }
    if !hex
        .bytes()
        .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return Err(BYTEA_SHAPE);
    }
    Ok(())
}

/// A run of only `'0'`/`'1'` characters (any length, including empty), the
/// spelling `varbit_out` emits. Every such string `varbit_in` accepts
/// renders back unchanged, so there is no non-canonical spelling to reject.
fn canonical_varbit(text: &str) -> Result<(), &'static str> {
    const SHAPE: &str = "expected a canonical bit-varying literal: a run of only `0`/`1` characters \
         (e.g. '101', or '' for a zero-length value), the spelling `varbit_out` emits";
    if text.bytes().all(|b| b == b'0' || b == b'1') {
        Ok(())
    } else {
        Err(SHAPE)
    }
}

const DATE_SHAPE: &str = "expected a canonical ISO-8601 date literal, `YYYY-MM-DD` \
     (e.g. '2024-01-01'). Relative spellings Postgres also accepts ('today', 'now', \
     'infinity') are rejected: they are what makes `date_in` STABLE rather than \
     IMMUTABLE, and ADR-0004 admits only immutable constructs. Unpadded or \
     DateStyle-dependent spellings ('2024-1-5', '01/02/2024') are rejected because \
     they do not round-trip to the text they were written as";

const TIMESTAMP_SHAPE: &str = "expected a canonical ISO-8601 timestamp literal, \
     `YYYY-MM-DD HH:MM:SS` with optional `.` plus 1-6 fractional-second digits and no \
     trailing zero (e.g. '2024-01-01 12:00:00' or '2024-01-01 12:00:00.5'). Relative \
     spellings ('now', 'epoch', 'infinity') are rejected as non-immutable, and \
     non-canonical ones because they do not round-trip to the text they were written as";

/// `HH:MM:SS[.F[FFFFF]]`, the spelling `time_out` emits — under every
/// `DateStyle`, since `time_out` is `IMMUTABLE` and reads no GUC.
///
/// Same fractional-second rules as [`canonical_timestamp`] (1-6 digits, no
/// trailing zero, since `time_out` trims). `24:00:00` is accepted and is a
/// genuinely distinct value from `00:00:00` — Postgres's legal end-of-day
/// `time` — but `24:00:01` and `24:00:00.5` are rejected, because
/// `time_in` rejects them too (`time` is capped at exactly 24 hours).
///
/// Relative spellings `time_in` also accepts (`now`, `allballs`) are
/// rejected: `'now'::time` is a different value every call, which is what
/// makes `time_in` `STABLE`, and `'allballs'::time` renders back as
/// `00:00:00`, so it would not round-trip to the text it was written as.
fn canonical_time(text: &str) -> Result<(), &'static str> {
    canonical_time_of_day(text).ok_or(TIME_SHAPE)
}

/// [`canonical_time`] plus `timetz_out`'s mandatory numeric UTC offset,
/// `±HH[:MM[:SS]]`.
///
/// The offset's minute and second fields are **omitted when zero** by
/// `timetz_out` (`'12:00:00-00:00'::timetz` renders `12:00:00+00`, and
/// `'+05:30:00'` renders `+05:30`), so a padded spelling is rejected for
/// the same round-trip reason an unpadded date is. Postgres's range is
/// `-15:59:59 .. +15:59:59` — `'12:00:00+16'::timetz` errors — so the hour
/// field is capped at 15.
///
/// Zone *abbreviations* and names (`'12:00:00 EST'`, `'12:00:00
/// America/New_York'`) are rejected, and this is the load-bearing half of
/// why a `timetz` literal can be treated as immutable at all: resolving an
/// abbreviation is a lookup against the server's timezone set, which is
/// exactly what makes `timetz_in` `STABLE`. A numeric offset needs no
/// lookup — and is what `timetz_out` emits anyway.
fn canonical_timetz(text: &str) -> Result<(), &'static str> {
    let sign_at = text.rfind(['+', '-']).ok_or(TIMETZ_SHAPE)?;
    let (time_part, zone) = text.split_at(sign_at);
    canonical_time_of_day(time_part).ok_or(TIMETZ_SHAPE)?;

    let mut fields = zone[1..].split(':');
    let hours = fields
        .next()
        .filter(|field| field.len() == 2)
        .and_then(parse_fixed)
        .ok_or(TIMETZ_SHAPE)?;
    if hours > 15 {
        return Err(TIMETZ_SHAPE);
    }
    // `timetz_out` emits the shortest offset that names the value, dropping
    // a trailing all-zero tail and only a trailing one. From a live server:
    //
    //   +05:00:00 -> +05        +05:30:00 -> +05:30
    //   +05:00:30 -> +05:00:30  +00:00:30 -> +00:00:30
    //
    // So the rule is about the tail, not each field: seconds may appear only
    // if non-zero, and minutes only if minutes or seconds is.
    let minutes = match fields.next() {
        Some(field) => Some(zone_field(field)?),
        None => None,
    };
    let seconds = match fields.next() {
        Some(field) => Some(zone_field(field)?),
        None => None,
    };
    if fields.next().is_some() {
        return Err(TIMETZ_SHAPE);
    }
    if seconds == Some(0) {
        return Err(TIMETZ_SHAPE);
    }
    if minutes == Some(0) && seconds.is_none() {
        return Err(TIMETZ_SHAPE);
    }
    Ok(())
}

/// One two-digit `00..=59` field of a `timetz` UTC offset.
fn zone_field(field: &str) -> Result<u32, &'static str> {
    match Some(field)
        .filter(|field| field.len() == 2)
        .and_then(parse_fixed)
    {
        Some(value) if value <= 59 => Ok(value),
        _ => Err(TIMETZ_SHAPE),
    }
}

/// The shared `HH:MM:SS[.F[FFFFF]]` clock reading of [`canonical_time`] and
/// [`canonical_timetz`], returning `None` rather than a message so each
/// caller can blame its own type.
fn canonical_time_of_day(text: &str) -> Option<()> {
    let (hms, fraction) = match text.split_once('.') {
        Some((hms, fraction)) => (hms, Some(fraction)),
        None => (text, None),
    };
    let bytes = hms.as_bytes();
    if bytes.len() != 8 || bytes[2] != b':' || bytes[5] != b':' {
        return None;
    }
    let hour = parse_fixed(&hms[0..2])?;
    let minute = parse_fixed(&hms[3..5])?;
    let second = parse_fixed(&hms[6..8])?;
    if hour > 24 || minute > 59 || second > 59 {
        return None;
    }
    // `time`'s upper bound is exactly 24:00:00, not 24:59:59.
    if hour == 24 && (minute != 0 || second != 0 || fraction.is_some()) {
        return None;
    }
    if let Some(fraction) = fraction
        && (fraction.is_empty()
            || fraction.len() > 6
            || !fraction.bytes().all(|b| b.is_ascii_digit())
            || fraction.ends_with('0'))
    {
        return None;
    }
    Some(())
}

const TIME_SHAPE: &str = "expected a canonical time literal, `HH:MM:SS` with optional `.` \
     plus 1-6 fractional-second digits and no trailing zero (e.g. '13:45:00' or \
     '13:45:00.5'). `24:00:00` is Postgres's legal end-of-day value and is accepted; \
     anything past it is not. Relative spellings ('now', 'allballs') are rejected as \
     non-immutable, and non-canonical ones because they do not round-trip to the text \
     they were written as";

const TIMETZ_SHAPE: &str = "expected a canonical timetz literal, a `HH:MM:SS[.F…]` time \
     followed by a numeric UTC offset `+HH`, `+HH:MM` or `+HH:MM:SS` in -15:59:59..+15:59:59, \
     with zero minute/second offset fields omitted (e.g. '13:45:00+00' or \
     '13:45:00.5-05:30'). A zone abbreviation or name ('EST', 'America/New_York') is \
     rejected: resolving one is a lookup against the server's timezone set, which is what \
     makes `timetz_in` STABLE rather than IMMUTABLE";

const BYTEA_SHAPE: &str = "expected a canonical hex bytea literal, `\\x` followed by an \
     even number of lowercase hex digits (e.g. '\\x0102ff', or '\\x' for an empty value). \
     The legacy `escape` input format and uppercase hex are rejected because \
     `bytea_output = 'hex'` — Postgres's default — never emits them, so they do not \
     round-trip to the text they were written as";

/// Parses a fixed-width, fully zero-padded run of ASCII digits. `None` for
/// anything else, including a `+`/`-` sign or an embedded space, both of
/// which `str::parse::<u32>` would otherwise be lenient about in ways that
/// break the fixed-width canonical spellings above.
fn parse_fixed(text: &str) -> Option<u32> {
    if !text.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    text.parse().ok()
}

/// Rejects a syntactically well-formed but non-existent calendar date
/// (`2024-02-30`, `2023-02-29`, `2024-13-01`). Postgres rejects these too,
/// but at *apply* time on the target's `::date` cast — long after the
/// definition installed — so catching them here keeps a bad literal a
/// definition-time error like every other grammar rejection.
///
/// Year 0 is rejected: Postgres has no year zero (1 BC is followed by 1 AD),
/// and `date_in` errors on `0000-01-01`.
fn check_ymd(year: u32, month: u32, day: u32) -> Result<(), &'static str> {
    if year == 0 || !(1..=12).contains(&month) || day == 0 {
        return Err(DATE_SHAPE);
    }
    let max_day = match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        // Proleptic Gregorian, which is what Postgres uses for `date`.
        _ if year.is_multiple_of(4) && (!year.is_multiple_of(100) || year.is_multiple_of(400)) => {
            29
        }
        _ => 28,
    };
    if day > max_day {
        return Err(DATE_SHAPE);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Every allowlisted keyword must be the uppercase of the Postgres type
    /// keyword the oracle renders back (`ddl::pg_type_name`), or a
    /// definition would parse under one spelling and render under another.
    #[test]
    fn type_keyword_matches_value_type() {
        for spec in TYPED_LITERALS {
            assert_eq!(
                spec.keyword,
                super::super::ddl::pg_type_name(spec.value_type).to_ascii_uppercase(),
                "{} must be spelled as its own pg type keyword",
                spec.keyword
            );
        }
    }

    /// The allowlist may only hold types that genuinely have no bare
    /// literal syntax of their own in this grammar — every passthrough
    /// [`ValueType::Other`] family plus the two floats
    /// (whose bare spelling `1.5` is `numeric` in Postgres). A type
    /// with a bare spelling (`Numeric`, `Text`, `Integer`) must never gain a
    /// row, or one constant would have two syntaxes.
    #[test]
    fn every_allowlisted_type_lacks_a_bare_literal_syntax() {
        for spec in TYPED_LITERALS {
            assert!(
                matches!(spec.value_type, ValueType::Other(_) | ValueType::Float(_)),
                "{} has a bare literal syntax and must not be allowlisted",
                spec.keyword
            );
        }
    }

    /// `docs/type-support.md` excludes these from the whole epic, so no
    /// future edit may quietly add one.
    #[test]
    fn epic_excluded_families_are_absent() {
        for excluded in [
            PgType::Money,
            PgType::Json,
            PgType::Xml,
            PgType::TsVector,
            PgType::TsQuery,
            PgType::Unrecognized,
        ] {
            assert!(
                !TYPED_LITERALS
                    .iter()
                    .any(|spec| spec.value_type == ValueType::Other(excluded)),
                "{excluded} is excluded by docs/type-support.md and must not be spellable"
            );
        }
    }

    #[test]
    fn lookup_is_by_canonical_uppercase_keyword() {
        assert_eq!(
            lookup_typed_literal("DATE").map(|spec| spec.value_type),
            Some(ValueType::Other(PgType::Date))
        );
        assert!(lookup_typed_literal("date").is_none());
        assert!(lookup_typed_literal("TIMESTAMPTZ").is_none());
    }

    #[test]
    fn canonical_dates_are_accepted() {
        for text in ["2024-01-01", "0001-01-01", "9999-12-31", "2024-02-29"] {
            assert!(canonical_date(text).is_ok(), "{text} should be canonical");
        }
    }

    #[test]
    fn non_canonical_or_non_immutable_dates_are_rejected() {
        for text in [
            // The reason `date_in` is STABLE.
            "today",
            "yesterday",
            "tomorrow",
            "now",
            "epoch",
            "infinity",
            "-infinity",
            // Parses in Postgres, but doesn't round-trip to itself.
            "2024-1-5",
            "01/02/2024",
            "20240101",
            "2024-01-01 00:00:00",
            // Not a real calendar date.
            "2023-02-29",
            "2024-02-30",
            "2024-13-01",
            "2024-00-01",
            "2024-01-00",
            "0000-01-01",
            // Signs/whitespace `str::parse` would otherwise be lenient about.
            "+024-01-01",
            "2024- 1-01",
            "",
        ] {
            assert!(
                canonical_date(text).is_err(),
                "{text:?} must not be accepted as a date literal"
            );
        }
    }

    #[test]
    fn canonical_timestamps_are_accepted() {
        for text in [
            "2024-01-01 12:00:00",
            "2024-01-01 00:00:00",
            "2024-01-01 23:59:59",
            "2024-01-01 12:00:00.5",
            "2024-01-01 12:00:00.123456",
        ] {
            assert!(
                canonical_timestamp(text).is_ok(),
                "{text} should be canonical"
            );
        }
    }

    #[test]
    fn non_canonical_or_non_immutable_timestamps_are_rejected() {
        for text in [
            "now",
            "epoch",
            "infinity",
            // No time part: `timestamp '2024-01-01'` is legal Postgres but
            // renders back as `2024-01-01 00:00:00`.
            "2024-01-01",
            // `T` separator: legal input, renders back with a space.
            "2024-01-01T12:00:00",
            // Trailing zero: renders back as `.1`.
            "2024-01-01 12:00:00.10",
            "2024-01-01 12:00:00.0",
            // Beyond microsecond resolution: silently rounded.
            "2024-01-01 12:00:00.1234567",
            // Empty fraction.
            "2024-01-01 12:00:00.",
            // Normalized into the next minute by Postgres.
            "2024-01-01 12:00:60",
            "2024-01-01 24:00:00",
            "2024-01-01 12:60:00",
            // A timezone offset makes it a `timestamptz` spelling, which
            // `timestamp_in` silently discards.
            "2024-01-01 12:00:00+02",
            "2024-02-30 12:00:00",
            "",
        ] {
            assert!(
                canonical_timestamp(text).is_err(),
                "{text:?} must not be accepted as a timestamp literal"
            );
        }
    }

    #[test]
    fn canonical_byteas_are_accepted() {
        for text in ["\\x", "\\x00", "\\x0102ff", "\\xdeadbeef"] {
            assert!(canonical_bytea(text).is_ok(), "{text} should be canonical");
        }
    }

    #[test]
    fn non_canonical_byteas_are_rejected() {
        for text in [
            // Legacy `escape` input format.
            "\\000",
            "abc",
            // `byteaout` emits lowercase.
            "\\xDEADBEEF",
            "\\xAb",
            // Odd digit count / non-hex.
            "\\x0",
            "\\x0g",
            "\\x 01",
            "",
            "\\",
            "x0102",
        ] {
            assert!(
                canonical_bytea(text).is_err(),
                "{text:?} must not be accepted as a bytea literal"
            );
        }
    }

    #[test]
    fn canonical_varbits_are_accepted() {
        for text in ["", "0", "1", "101", "00000000", "10100101"] {
            assert!(
                canonical_varbit(text).is_ok(),
                "{text:?} should be canonical"
            );
        }
    }

    #[test]
    fn non_canonical_varbits_are_rejected() {
        for text in ["2", "01x", "0 1", "b101", "0b101", "-1", "true"] {
            assert!(
                canonical_varbit(text).is_err(),
                "{text:?} must not be accepted as a varbit literal"
            );
        }
    }

    #[test]
    fn varbit_is_looked_up_by_its_canonical_uppercase_keyword() {
        assert_eq!(
            lookup_typed_literal("VARBIT").map(|spec| spec.value_type),
            Some(ValueType::Other(PgType::VarBit))
        );
        assert!(lookup_typed_literal("varbit").is_none());
        assert!(lookup_typed_literal("BIT").is_none());
    }
}
