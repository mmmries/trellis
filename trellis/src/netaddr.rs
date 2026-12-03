//! Postgres's network-address types (`inet`, `cidr`, `macaddr`,
//! `macaddr8`): the typed-literal canonical-form checkers
//! ([`canonical_inet`], [`canonical_cidr`], [`canonical_macaddr`],
//! [`canonical_macaddr8`]). Which key roles each family holds is in
//! `docs/type-support.md#network-addresses`.
//!
//! There is no `ValueType::NetAddr` for the same reason as
//! [`crate::temporal`]: every role is a function of the family alone, so
//! they stay `ValueType::Other(PgType::X)`.
//!
//! `inet` has two renderers (`docs/type-support.md#text-rendering`):
//! `inet_out` (capture images, staged keys) omits the `/prefixlen` of a bare
//! host address, and `network_show` (the `pg_cast` function behind
//! `<col>::text`, shared with `cidr`) always prints it. `cidr_out` never
//! omits it, and `macaddr`/`macaddr8` have no `pg_cast` row to `text`, so
//! those three have one spelling.
//!

use std::fmt;
use std::net::IpAddr;

/// A failure to parse Postgres's canonical `inet` text (either renderer:
/// `inet_out`'s host-elided form or `network_show`'s always-explicit one;
/// [`parse`] accepts both).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NetAddrParseError;

impl fmt::Display for NetAddrParseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("not a canonical Postgres `inet` rendering")
    }
}

impl std::error::Error for NetAddrParseError {}

/// An `inet` value's address bits, family, and netmask length. `bits` is
/// left-aligned in a 128-bit word (an IPv4 address occupies the top 32
/// bits, the rest zero) so a v4 and a v6 value share one representation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Addr {
    /// Postgres's own `family(inet)` output (`4` or `6`), which is also
    /// `network_cmp`'s cross-family order (`'1.2.3.4'::inet < '::'::inet`).
    family: u8,
    bits: u128,
    masklen: u8,
}

/// Parses `text`, in either of `inet`'s two renderings (`192.168.1.5` or
/// `192.168.1.5/32`), into an [`Addr`]. A missing `/prefixlen` defaults to
/// the family's full width, as in `inet_in`.
///
/// Round-trips the address part through [`IpAddr`]'s own `Display` and
/// requires it match `text` verbatim. Rust's IPv6 `Display` and Postgres
/// agree except on the deprecated IPv4-compatible form (`::192.168.1.1`,
/// distinct from the IPv4-*mapped* `::ffff:192.168.1.1`, which does agree):
/// Postgres keeps it dotted and Rust renders pure hex (`::c0a8:101`). The
/// round-trip rejects that one form rather than mis-canonicalize it.
fn parse(text: &str) -> Result<Addr, NetAddrParseError> {
    let (addr_part, mask_part) = match text.split_once('/') {
        Some((a, m)) => (a, Some(m)),
        None => (text, None),
    };
    let ip: IpAddr = addr_part.parse().map_err(|_| NetAddrParseError)?;
    if ip.to_string() != addr_part {
        return Err(NetAddrParseError);
    }
    let (family, bits, maxbits): (u8, u128, u8) = match ip {
        IpAddr::V4(v4) => (4, (u32::from(v4) as u128) << 96, 32),
        IpAddr::V6(v6) => (6, u128::from(v6), 128),
    };
    let masklen = match mask_part {
        Some(m) => {
            let n: u8 = m.parse().map_err(|_| NetAddrParseError)?;
            // `m.parse::<u8>()` forbids a sign, but `"05"` would still parse
            // to `5`; reject it so `canonical_inet` enforces a single
            // spelling per value.
            if n > maxbits || m != n.to_string() {
                return Err(NetAddrParseError);
            }
            n
        }
        None => maxbits,
    };
    Ok(Addr {
        family,
        bits,
        masklen,
    })
}

/// Masks `bits` down to its top `prefix_len` bits, zeroing the rest.
fn mask_prefix(bits: u128, prefix_len: u8) -> u128 {
    if prefix_len == 0 {
        0
    } else {
        bits & (u128::MAX << (128 - u32::from(prefix_len)))
    }
}

const INET_SHAPE: &str = "an address in Rust's canonical std::net form followed by a mandatory \
    /prefixlen, e.g. `192.168.1.5/32` or `2001:db8::1/128` — the form `<col>::text` renders \
    (`network_show`), not `inet_out`'s host-address-elided form";

/// `defs::typed_literal`'s canonical-form checker for an `INET` literal.
///
/// The bar is `network_show`'s spelling (mandatory explicit `/prefixlen`),
/// not `inet_out`'s: canonical means the renderer the engine's own
/// round-trip (`<col>::text`) uses.
pub fn canonical_inet(text: &str) -> Result<(), &'static str> {
    // `parse` accepts both renderings; the canonical form is only the one
    // `network_show` emits, which always carries the suffix.
    if !text.contains('/') {
        return Err(INET_SHAPE);
    }
    parse(text).map(|_| ()).map_err(|_| INET_SHAPE)
}

const CIDR_SHAPE: &str = "an address in Rust's canonical std::net form followed by a mandatory \
    /prefixlen, with every host bit zero, e.g. `192.168.1.0/24` or `2001:db8::/32`";

/// `defs::typed_literal`'s canonical-form checker for a `CIDR` literal:
/// [`canonical_inet`]'s shape plus `cidr_in`'s own requirement that every
/// bit outside the netmask is zero (`cidr_in` raises `invalid cidr value:
/// ... has bits set to right of mask` otherwise).
pub fn canonical_cidr(text: &str) -> Result<(), &'static str> {
    // Without the explicit-`/` check, a bare host address would default to
    // the full-width mask (`parse`'s rule), which trivially has zero host
    // bits and would slip through the check below.
    if !text.contains('/') {
        return Err(CIDR_SHAPE);
    }
    let addr = parse(text).map_err(|_| CIDR_SHAPE)?;
    if mask_prefix(addr.bits, addr.masklen) != addr.bits {
        return Err(CIDR_SHAPE);
    }
    Ok(())
}

/// `defs::typed_literal`'s canonical-form checker for a `MACADDR` literal:
/// six lowercase hex octet pairs, colon-separated, the one spelling
/// `macaddr_out` emits whichever of `macaddr_in`'s input shapes (colon-,
/// hyphen-, dot-grouped, or bare hex) a value was written in.
pub fn canonical_macaddr(text: &str) -> Result<(), &'static str> {
    const SHAPE: &str =
        "six lowercase hex octet pairs separated by colons, e.g. `08:00:2b:01:02:03`";
    canonical_mac_groups(text, 6).ok_or(SHAPE)
}

/// [`canonical_macaddr`]'s `MACADDR8` twin — eight octet pairs instead of
/// six, `macaddr8_out`'s one spelling.
pub fn canonical_macaddr8(text: &str) -> Result<(), &'static str> {
    const SHAPE: &str =
        "eight lowercase hex octet pairs separated by colons, e.g. `08:00:2b:01:02:03:04:05`";
    canonical_mac_groups(text, 8).ok_or(SHAPE)
}

fn canonical_mac_groups(text: &str, groups: usize) -> Option<()> {
    let parts: Vec<&str> = text.split(':').collect();
    if parts.len() != groups {
        return None;
    }
    for part in &parts {
        let bytes = part.as_bytes();
        if bytes.len() != 2 {
            return None;
        }
        if !bytes
            .iter()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(b))
        {
            return None;
        }
    }
    Some(())
}

#[cfg(test)]
mod tests {
    use super::*;

    // ---------------------------------------------------------------
    // parse / compare
    // ---------------------------------------------------------------

    #[test]
    fn parse_accepts_both_live_renderers_of_a_bare_host_address() {
        let elided = parse("192.168.1.5").unwrap();
        let explicit = parse("192.168.1.5/32").unwrap();
        assert_eq!(elided, explicit);
    }

    #[test]
    fn parse_rejects_leading_zero_prefix_and_out_of_range_prefix() {
        assert!(parse("192.168.1.5/032").is_err());
        assert!(parse("192.168.1.5/33").is_err());
        assert!(parse("::1/129").is_err());
    }

    #[test]
    fn parse_rejects_the_deprecated_ipv4_compatible_form() {
        // Rust's `Ipv6Addr` Display renders `::192.168.1.1` as `::c0a8:101`;
        // the round-trip check must catch the mismatch.
        assert!(parse("::192.168.1.1/128").is_err());
    }

    // ---------------------------------------------------------------
    // typed-literal canonical checkers
    // ---------------------------------------------------------------

    #[test]
    fn canonical_inet_requires_the_explicit_netmask_form() {
        assert!(canonical_inet("192.168.1.5/32").is_ok());
        assert!(canonical_inet("2001:db8::1/128").is_ok());
        // `inet_out`'s elided form is not `network_show`'s canonical text.
        assert!(canonical_inet("192.168.1.5").is_err());
    }

    #[test]
    fn canonical_cidr_requires_zero_host_bits() {
        assert!(canonical_cidr("192.168.1.0/24").is_ok());
        assert!(canonical_cidr("192.168.1.5/24").is_err());
        assert!(canonical_cidr("2001:db8::/32").is_ok());
    }

    #[test]
    fn canonical_macaddr_requires_six_lowercase_colon_groups() {
        assert!(canonical_macaddr("08:00:2b:01:02:03").is_ok());
        assert!(canonical_macaddr("08:00:2B:01:02:03").is_err());
        assert!(canonical_macaddr("08-00-2b-01-02-03").is_err());
        assert!(canonical_macaddr("08:00:2b:01:02:03:04").is_err());
    }

    #[test]
    fn canonical_macaddr8_requires_eight_lowercase_colon_groups() {
        assert!(canonical_macaddr8("08:00:2b:01:02:03:04:05").is_ok());
        assert!(canonical_macaddr8("08:00:2b:01:02:03").is_err());
    }
}
