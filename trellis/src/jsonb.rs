//! Postgres's `jsonb` type: the typed-literal canonical-form checker
//! ([`canonical_jsonb`]). The roles `jsonb` holds and is refused are in
//! `docs/type-support.md#jsonb`.
//!
//! There is no `ValueType::Jsonb` for the same reason as
//! [`crate::temporal`]: every role is a function of the family alone, so it
//! stays `ValueType::Other(PgType::Jsonb)`.
//!
//! `jsonb` has no `pg_cast` row to `text`, so `::text` is `jsonb_out`, and
//! `jsonb_in`/`jsonb_out` are both `IMMUTABLE`.
//!
//! # Why `jsonb` is not a key
//!
//! `jsonb_out` canonicalizes key order but not number scale: a JSON number
//! is stored and re-emitted through `numeric`'s scale-preserving rendering
//! (`1.50` stays `1.50`; `1e2` becomes `100`; `-0` becomes `0`), so
//! `'{"a":1}'::jsonb = '{"a":1.0}'::jsonb` is true while the two render
//! differently. That is why `jsonb` is not in
//! `join_key_types::TEXT_STABLE_JOIN_KEY_TYPES` and is refused by
//! `validate::reject_unsupported_group_by_key_type`.
//!
//! # What the checker enforces
//!
//! [`canonical_jsonb`] validates and never normalizes: the text must
//! already be what `jsonb_out` would print. Because it only rejects, it
//! needs no `numeric` arithmetic: it refuses exponents and negative zero,
//! and every other number JSON's grammar accepts is already canonical.
//!
//! * **Whitespace**: exactly one space after `:` and after `,`; none
//!   anywhere else, including around the literal.
//! * **Object keys**: sorted by `(byte length, bytes)` ascending on their
//!   decoded content (`"e"` before `"é"`: 1 UTF-8 byte against 2), no
//!   duplicates (`jsonb_in` keeps the last occurrence).
//! * **Numbers**: no exponent, no negative zero.
//! * **Strings**: the short escapes are `\"`, `\\`, `\n`, `\t`, `\r`, `\b`,
//!   `\f`; every other control character (below 0x20) must be `\u00xx` in
//!   lowercase hex; anything at or above 0x20, `/` and non-ASCII included,
//!   must be its own UTF-8 bytes. A raw control byte is invalid JSON.
//!
//! # `JSONB_AGG`
//!
//! Refused at define (`ValidationError::DeferredAggregate`), with
//! `array_agg`/`string_agg`: a deleted row's contribution cannot be
//! subtracted from a folded array the way it can from a running sum, so the
//! group basis keeps no partial for it.

const SHAPE: &str = "expected a canonical jsonb literal: the exact text `jsonb_out` would \
     print for itself — object keys sorted by (byte length, then bytes) with no duplicates, \
     `\", \"`/`\": \"` as the only whitespace, no exponent or negative-zero numbers, and no \
     string escape `jsonb_out` itself would not use (e.g. `\\/` for `/`, or `\\u00e9` for a \
     literal non-ASCII character)";

/// Checks `text` is already in `jsonb_out`'s exact canonical spelling (the
/// rule set is in this module's doc comment). A validator, never a
/// normalizer: a non-canonical but valid JSON spelling is rejected, like
/// [`super::defs::typed_literal`]'s other checkers.
pub fn canonical_jsonb(text: &str) -> Result<(), &'static str> {
    let parser = Parser {
        bytes: text.as_bytes(),
    };
    let mut pos = 0;
    parser.parse_value(&mut pos)?;
    if pos != parser.bytes.len() {
        return Err(SHAPE);
    }
    Ok(())
}

struct Parser<'a> {
    bytes: &'a [u8],
}

impl Parser<'_> {
    fn peek(&self, pos: usize) -> Option<u8> {
        self.bytes.get(pos).copied()
    }

    fn expect(&self, pos: &mut usize, byte: u8) -> Result<(), &'static str> {
        if self.peek(*pos) == Some(byte) {
            *pos += 1;
            Ok(())
        } else {
            Err(SHAPE)
        }
    }

    fn expect_literal(&self, pos: &mut usize, literal: &str) -> Result<(), &'static str> {
        let bytes = literal.as_bytes();
        if self.bytes[*pos..].starts_with(bytes) {
            *pos += bytes.len();
            Ok(())
        } else {
            Err(SHAPE)
        }
    }

    fn parse_value(&self, pos: &mut usize) -> Result<(), &'static str> {
        match self.peek(*pos) {
            Some(b'{') => self.parse_object(pos),
            Some(b'[') => self.parse_array(pos),
            Some(b'"') => self.parse_string(pos).map(|_| ()),
            Some(b't') => self.expect_literal(pos, "true"),
            Some(b'f') => self.expect_literal(pos, "false"),
            Some(b'n') => self.expect_literal(pos, "null"),
            Some(b'-' | b'0'..=b'9') => self.parse_number(pos),
            _ => Err(SHAPE),
        }
    }

    fn parse_object(&self, pos: &mut usize) -> Result<(), &'static str> {
        self.expect(pos, b'{')?;
        if self.peek(*pos) == Some(b'}') {
            *pos += 1;
            return Ok(());
        }
        let mut prev_key: Option<Vec<u8>> = None;
        loop {
            let key = self.parse_string(pos)?;
            if let Some(prev) = &prev_key
                && key_order(prev, &key) != std::cmp::Ordering::Less
            {
                // Out of order, or a duplicate (`Ordering::Equal`).
                return Err(SHAPE);
            }
            prev_key = Some(key);
            self.expect(pos, b':')?;
            self.expect(pos, b' ')?;
            self.parse_value(pos)?;
            match self.peek(*pos) {
                Some(b',') => {
                    *pos += 1;
                    self.expect(pos, b' ')?;
                }
                Some(b'}') => {
                    *pos += 1;
                    return Ok(());
                }
                _ => return Err(SHAPE),
            }
        }
    }

    fn parse_array(&self, pos: &mut usize) -> Result<(), &'static str> {
        self.expect(pos, b'[')?;
        if self.peek(*pos) == Some(b']') {
            *pos += 1;
            return Ok(());
        }
        loop {
            self.parse_value(pos)?;
            match self.peek(*pos) {
                Some(b',') => {
                    *pos += 1;
                    self.expect(pos, b' ')?;
                }
                Some(b']') => {
                    *pos += 1;
                    return Ok(());
                }
                _ => return Err(SHAPE),
            }
        }
    }

    /// Parses a JSON string starting at `*pos`, returning its *decoded*
    /// content bytes (escapes resolved): `jsonb_out` sorts object keys on
    /// the decoded string, not its literal spelling.
    fn parse_string(&self, pos: &mut usize) -> Result<Vec<u8>, &'static str> {
        self.expect(pos, b'"')?;
        let mut out = Vec::new();
        loop {
            match self.peek(*pos) {
                None => return Err(SHAPE),
                Some(b'"') => {
                    *pos += 1;
                    return Ok(out);
                }
                Some(b'\\') => {
                    *pos += 1;
                    match self.peek(*pos) {
                        Some(b'"') => {
                            out.push(b'"');
                            *pos += 1;
                        }
                        Some(b'\\') => {
                            out.push(b'\\');
                            *pos += 1;
                        }
                        Some(b'n') => {
                            out.push(b'\n');
                            *pos += 1;
                        }
                        Some(b't') => {
                            out.push(b'\t');
                            *pos += 1;
                        }
                        Some(b'r') => {
                            out.push(b'\r');
                            *pos += 1;
                        }
                        Some(b'b') => {
                            out.push(0x08);
                            *pos += 1;
                        }
                        Some(b'f') => {
                            out.push(0x0c);
                            *pos += 1;
                        }
                        Some(b'u') => {
                            *pos += 1;
                            let cp = self.parse_hex4(pos)?;
                            // Canonical only for a control character with no
                            // short escape of its own (0x08/0x09/0x0a/0x0c/
                            // 0x0d must use `\b`/`\t`/`\n`/`\f`/`\r`).
                            if cp >= 0x20 || matches!(cp, 0x08 | 0x09 | 0x0a | 0x0c | 0x0d) {
                                return Err(SHAPE);
                            }
                            out.push(cp as u8);
                        }
                        // `\/` and any other escape are not canonical —
                        // `jsonb_out` never emits an escaped solidus, and
                        // no other backslash escape exists in JSON.
                        _ => return Err(SHAPE),
                    }
                }
                // A raw control byte is invalid JSON: `jsonb_in` rejects it
                // too.
                Some(b) if b < 0x20 => return Err(SHAPE),
                Some(b) => {
                    out.push(b);
                    *pos += 1;
                }
            }
        }
    }

    /// Exactly four lowercase hex digits (`jsonb_out` never emits uppercase
    /// hex in a `\u00xx` escape), returning the parsed code point.
    fn parse_hex4(&self, pos: &mut usize) -> Result<u32, &'static str> {
        let bytes = self.bytes.get(*pos..*pos + 4).ok_or(SHAPE)?;
        if !bytes
            .iter()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(b))
        {
            return Err(SHAPE);
        }
        let text = std::str::from_utf8(bytes).map_err(|_| SHAPE)?;
        let value = u32::from_str_radix(text, 16).map_err(|_| SHAPE)?;
        *pos += 4;
        Ok(value)
    }

    /// A JSON number with no exponent (`jsonb_out` never emits one) and no
    /// negative-zero spelling (`-0`/`-0.0`/..., which `jsonb`'s `numeric`
    /// storage normalizes to positive). Every other spelling JSON's number
    /// grammar accepts is already canonical, since `jsonb` preserves a
    /// number's input scale (`1.50` stays `1.50`).
    fn parse_number(&self, pos: &mut usize) -> Result<(), &'static str> {
        let start = *pos;
        if self.peek(*pos) == Some(b'-') {
            *pos += 1;
        }
        let digits_start = *pos;
        match self.peek(*pos) {
            Some(b'0') => *pos += 1,
            Some(b'1'..=b'9') => {
                while matches!(self.peek(*pos), Some(b'0'..=b'9')) {
                    *pos += 1;
                }
            }
            _ => return Err(SHAPE),
        }
        if self.peek(*pos) == Some(b'.') {
            *pos += 1;
            let frac_start = *pos;
            while matches!(self.peek(*pos), Some(b'0'..=b'9')) {
                *pos += 1;
            }
            if *pos == frac_start {
                return Err(SHAPE);
            }
        }
        if matches!(self.peek(*pos), Some(b'e' | b'E')) {
            return Err(SHAPE);
        }
        let negative = self.bytes[start] == b'-';
        let all_zero = self.bytes[digits_start..*pos]
            .iter()
            .all(|&b| b == b'0' || b == b'.');
        if negative && all_zero {
            return Err(SHAPE);
        }
        Ok(())
    }
}

/// `jsonb_out`'s object-key sort order: ascending by decoded byte length,
/// then bytewise (`"e"` sorts before `"é"`: 1 UTF-8 byte against 2).
/// `Ordering::Equal` means a duplicate key, which
/// [`Parser::parse_object`] also rejects via this same comparison.
fn key_order(a: &[u8], b: &[u8]) -> std::cmp::Ordering {
    a.len().cmp(&b.len()).then_with(|| a.cmp(b))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn canonical_literals_are_accepted() {
        for text in [
            "null",
            "true",
            "false",
            "0",
            "-1",
            "1.50",
            "1.500",
            "0.000000001",
            "-1.50",
            "100000000000000000000",
            "\"\"",
            "\"hi\"",
            "\"a/b\"",
            "\"caf\u{e9}\"",
            "\"\\n\\t\\r\\b\\f\\\"\\\\\"",
            "\"\\u0001\\u001f\"",
            "{}",
            "[]",
            "[1, 2, 3]",
            "{\"a\": 1, \"b\": 2}",
            "{\"a\": 2, \"c\": 3, \"ab\": 4, \"bb\": 1}",
            "{\"a\": 1, \"b\": [1, 2], \"c\": {\"x\": 1}}",
        ] {
            assert!(
                canonical_jsonb(text).is_ok(),
                "{text:?} should be canonical"
            );
        }
    }

    #[test]
    fn non_canonical_literals_are_rejected() {
        for text in [
            "",
            " ",
            "1 ",
            " 1",
            "01",
            "1.",
            ".1",
            "1e2",
            "1E2",
            "1.5e10",
            "-0",
            "-0.0",
            "-0.00",
            "{ \"a\": 1}",
            "{\"a\" : 1}",
            "{\"a\":1}",
            "{\"a\": 1,\"b\": 2}",
            "[1,2]",
            "[1, 2,3]",
            // out of order / duplicate keys
            "{\"b\": 1, \"a\": 2}",
            "{\"bb\": 1, \"a\": 2}",
            "{\"a\": 1, \"a\": 2}",
            // non-canonical string escapes
            "\"\\/\"",
            "\"\\u00e9\"",
            "\"\\u0008\"",
            "\"\\u0009\"",
            "\"\\u000a\"",
            "\"\\u000A\"",
            "\"\\u001F\"",
            // trailing garbage
            "1x",
            "{}x",
            "nul",
            "truee",
        ] {
            assert!(
                canonical_jsonb(text).is_err(),
                "{text:?} must not be accepted as a jsonb literal"
            );
        }
    }

    #[test]
    fn key_order_matches_live_postgres_byte_length_then_bytewise_rule() {
        assert_eq!(
            key_order(b"e", "\u{e9}".as_bytes()),
            std::cmp::Ordering::Less
        );
        assert_eq!(key_order(b"a", b"z"), std::cmp::Ordering::Less);
        assert_eq!(key_order(b"a", b"a"), std::cmp::Ordering::Equal);
        assert_eq!(key_order(b"bb", b"ab"), std::cmp::Ordering::Greater);
    }
}
