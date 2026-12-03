//! A batch of keys matched through the key's index: one arm per pattern of
//! `NULL` key parts, each binding one `text[]` per non-`NULL` column, so the
//! bind count doesn't grow with the batch. [`Keyset`] splits the keys and
//! [`ArmSql`] spells an arm's relation and match; each statement keeps its
//! own join form, settings and lock order.
//!
//! # One arm per `NULL` pattern
//!
//! Within an arm a `NULL` part is matched with `col is null` and the others
//! with `=`, so every arm probes the key's index. `is not distinct from`
//! over a whole batch is correct but can't use the index: on a 500k-group
//! aggregate target, a 500-key batch with one `NULL` group took 8.5 s
//! against 0.4 ms.
//!
//! # The single-column bound
//!
//! A single-column key's non-`NULL` arm also restricts the column to its own
//! array (`t.<col> = any(<array>)`, [`ArmSql::bounded_matches`]), which the
//! match already implies. It caps the table's side of the join at the batch:
//! a table analyzed while small and grown since is otherwise read in full
//! (5,000 keys, analyzed at 100 rows, 1.15M now: 100 ms unbounded). The
//! bound alone is not enough on PostgreSQL 16, which prices an index scan
//! for thousands of `= any` values far above 17's estimate and still scans
//! sequentially (28 ms). So each statement that takes the bound also runs
//! under `super::ledger::ENTRY_PLAN_SETTINGS` (no sequential scan): 15–19 ms
//! on PostgreSQL 16, 10–15 ms on 17. The settings alone scan the key's whole
//! index (31 ms).
//!
//! # A composite key is never bounded
//!
//! The planner multiplies one bound per column's selectivities as if they
//! were independent, but each column of a composite key is nearly as
//! selective as the whole key. It expects a row or two, then compares every
//! bounded row with every key, quadratic in the batch, fresh statistics or
//! not: 5,000 keys of a four-column key at 1M rows took 2.3 s to lock (25 ms
//! unbounded). A leading-column bound alone reads a whole tenant when that
//! column has few values.
//!
//! Unbounded, a composite key is probed once per key while its statistics
//! are fresh; while they lag, the join hashes the keys against a sequential
//! scan unless the statement runs under the settings (133–167 ms against
//! 12–16 ms). A composite key is always the full key of a primary key or
//! unique index (`ddl::identity_key_columns`), so the settings always have
//! an index to probe. The 1-1 apply's composite delete runs without them:
//! its `exists` probes the index once per key even on lagging statistics
//! (PostgreSQL 16, 17 and 18).

use std::collections::BTreeMap;

use tokio_postgres::types::ToSql;

use crate::defs::ddl::PrimaryKeyColumn;
use crate::pool::quote_ident;

/// A batch of keys by `NULL` pattern (`pattern[i]`: part `i` is `NULL`), in
/// pattern order, so the keys with no `NULL` part come first.
pub(super) struct Keyset<K, P> {
    pub(super) arms: BTreeMap<Vec<bool>, Arm<K, P>>,
}

/// The keys of one `NULL` pattern.
pub(super) struct Arm<K, P> {
    pub(super) keys: Vec<K>,
    /// One array per column that isn't `NULL` in the pattern, in key order.
    pub(super) parts: Vec<Vec<P>>,
}

impl<K, P, I: IntoIterator<Item = Option<P>>> FromIterator<(K, I)> for Keyset<K, P> {
    fn from_iter<T: IntoIterator<Item = (K, I)>>(keys: T) -> Self {
        let mut arms: BTreeMap<Vec<bool>, Arm<K, P>> = BTreeMap::new();
        for (key, parts) in keys {
            let parts: Vec<Option<P>> = parts.into_iter().collect();
            let arm = arms
                .entry(parts.iter().map(Option::is_none).collect())
                .or_insert_with_key(|pattern| Arm {
                    keys: Vec::new(),
                    parts: pattern
                        .iter()
                        .filter(|null| !**null)
                        .map(|_| Vec::new())
                        .collect(),
                });
            arm.keys.push(key);
            for (column, part) in arm.parts.iter_mut().zip(parts.into_iter().flatten()) {
                column.push(part);
            }
        }
        Self { arms }
    }
}

impl<'a> Keyset<(), &'a str> {
    /// Decoded keys (`super::apply::decode_target_pk_parts`), a `NULL` part
    /// a `None`.
    pub(super) fn of_parts(keys: impl IntoIterator<Item = &'a Vec<Option<String>>>) -> Self {
        keys.into_iter()
            .map(|key| ((), key.iter().map(Option::as_deref)))
            .collect()
    }
}

impl<K, P: ToSql + Sync> Arm<K, P> {
    /// The parts' arrays, as the arm's [`ArmSql`] numbers them.
    pub(super) fn params(&self) -> impl Iterator<Item = &(dyn ToSql + Sync)> {
        self.parts.iter().map(|part| part as _)
    }
}

/// One arm as SQL: its relation `unnest(<arrays>) as <alias>(<columns>)` and
/// the match of a row to it.
pub(super) struct ArmSql {
    alias: &'static str,
    arrays: Vec<String>,
    columns: Vec<String>,
    /// Each key column's quoted name and its relation column, `None` where
    /// the pattern is `NULL`.
    matched: Vec<(String, Option<String>)>,
}

impl ArmSql {
    /// Key column `i` named `c<i>`, the arrays bound from `$start`.
    pub(super) fn new(
        pk: &[PrimaryKeyColumn],
        pattern: &[bool],
        alias: &'static str,
        start: usize,
    ) -> Self {
        Self::named(pk, pattern, alias, start, |i, _| format!("c{i}"))
    }

    /// Key column `i`, the `n`th non-`NULL` one, named `name(i, n)`.
    pub(super) fn named(
        pk: &[PrimaryKeyColumn],
        pattern: &[bool],
        alias: &'static str,
        start: usize,
        name: impl Fn(usize, usize) -> String,
    ) -> Self {
        let (mut arrays, mut columns) = (Vec::new(), Vec::new());
        let matched = pk
            .iter()
            .zip(pattern)
            .enumerate()
            .map(|(i, (column, &null))| {
                let part = (!null).then(|| {
                    let part = name(i, columns.len());
                    let param = start + arrays.len();
                    arrays.push(format!("${param}::text[]::{}[]", column.data_type));
                    columns.push(part.clone());
                    part
                });
                (quote_ident(&column.name), part)
            })
            .collect();
        Self {
            alias,
            arrays,
            columns,
            matched,
        }
    }

    /// Leads the relation with the keys' own `text[]` at `$param`, as its
    /// column `key`.
    pub(super) fn with_keys(mut self, param: usize) -> Self {
        self.arrays.insert(0, format!("${param}::text[]"));
        self.columns.insert(0, "key".to_string());
        self
    }

    /// The relation, `None` when it binds nothing (every part `NULL`).
    pub(super) fn relation(&self) -> Option<String> {
        (!self.arrays.is_empty()).then(|| {
            format!(
                "unnest({}) as {}({})",
                self.arrays.join(", "),
                self.alias,
                self.columns.join(", ")
            )
        })
    }

    /// `<row>.<col> is null` for a `NULL` part and `<row>.<col> =
    /// <alias>.<part>` for the others, and-ed in key order.
    pub(super) fn matches(&self, row: &str) -> String {
        self.matched
            .iter()
            .map(|(ident, part)| match part {
                Some(part) => format!("{row}.{ident} = {}.{part}", self.alias),
                None => format!("{row}.{ident} is null"),
            })
            .collect::<Vec<_>>()
            .join(" and ")
    }

    /// [`Self::matches`], and on a single-column key's non-`NULL` arm also
    /// the bound (the module doc's "The single-column bound").
    pub(super) fn bounded_matches(&self, row: &str) -> String {
        match (self.matched.as_slice(), self.arrays.last()) {
            // The part's array is the last, after any keys' array.
            ([(ident, Some(_))], Some(array)) => {
                format!("{} and {row}.{ident} = any({array})", self.matches(row))
            }
            _ => self.matches(row),
        }
    }
}
