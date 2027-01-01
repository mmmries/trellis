//! The staging ring and drain: apply, seal, quarantine, retire, holdups and latency.
//!
//! Run one module with `cargo test -p trellis --test staging <module>::`.

// Test code begins its own transactions: the write fence (`trellis::fence`)
// is for the engine's, and `clippy.toml` disallows the rest there.
#![allow(clippy::disallowed_methods)]

#[path = "../support/mod.rs"]
#[allow(dead_code, unused_imports)]
mod support;

mod aggregate_release_rehold;
mod apply;
mod apply_entrypoint;
mod attribution;
mod build_ring_read;
mod build_step_probe;
mod chained_live_hops;
mod column_quarantine;
mod drain_holdups;
mod drain_paging;
mod end_to_end_latency;
mod end_to_end_latency_aggregate;
mod held_key_retry;
mod intermediate_hop_cdc;
mod origin_propagation;
mod pause_and_drop;
mod pipeline_helpers;
mod quarantine;
mod quarantine_recompute_null_group_key;
mod rebuild_over_truncate;
mod rederive_build;
mod release_held_key;
mod retire;
mod retire_writers;
mod ring_decoupling;
mod ring_index;
mod ring_stall_interleavings;
mod rotation_kill_points;
mod sealing;
mod staging_ring;
mod table_catch_ups;
mod target_mutation_seam;
mod tracing_instrumentation;
mod truncate_sentinel_key;
mod upgrade_from_one_batch_per_slot;
mod wide_rows;
mod work_wake_edges;
