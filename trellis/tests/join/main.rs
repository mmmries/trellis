//! `JOIN ... GROUP BY` transforms (ADR-0019).
//!
//! Run one module with `cargo test -p trellis --test join <module>::`.

// Test code begins its own transactions: the write fence (`trellis::fence`)
// is for the engine's, and `clippy.toml` disallows the rest there.
#![allow(clippy::disallowed_methods)]

#[path = "../support/mod.rs"]
#[allow(dead_code, unused_imports)]
mod support;

mod join_interleavings;
mod join_over_targets;
mod join_schema_changes;
mod join_self_check;
mod join_status;
mod join_swapped_table;
mod join_where;
mod truncate_barrier;
