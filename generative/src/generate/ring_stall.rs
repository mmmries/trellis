//! The ring-stall shape (#2200, epic #2192 step 8): a cooling-key case
//! ([`super::cooling_key_case`]) whose bursts run under stalls on the ring
//! ([`with_ring_stalls`]), so writes, seals, drains and retires go on while
//! something holds the ring back.
//!
//! Each burst draws:
//!
//! - two held pages ([`RingStall::HeldPage`]): one early, so a later batch
//!   of a cooling key drains before an older one (I2, and the tombstone GC's
//!   contiguous prefix), and one as the lanes end, so the burst's quiesce
//!   asks await while a batch below a drained one is still undrained;
//! - one session stall, [`RingStall::ShareLockRing`] or
//!   [`RingStall::LongSnapshot`], held across the burst's writes, and a
//!   [`RingStall::ShareLockRing`] taken as the lanes end, which holds into
//!   the quiesce: the ring fills, no seal fences the last writes, and await
//!   must see them in its tail;
//! - [`HELD_WRITERS`] held writers: one-op transactions that stay open
//!   across seals ([`TxnWrap::linger`]), so a later batch reads their rows
//!   through its predecessor's in-progress list.
//!
//! One burst of each case also draws #2426 rule 4's stall: an unrelated
//! transaction ([`RingStall::UnrelatedXid`] or
//! [`RingStall::UnrelatedPrepared`]) held from the burst's start while it
//! forces rotations, and a captured writer that takes its xid early and
//! writes late ([`TxnWrap::early_xid`]), its wait inside that hold.
//!
//! Every draw comes from one seed, as [`super::txn_shapes`]'s do from the
//! program's digest, so the cooling-key case under it is the one that tier
//! draws. A stall is an oracle identity ([`RingStall`]), and a held writer
//! wraps one of its lane's own ops, so the oracle is unchanged.

use std::collections::HashSet;
use std::time::Duration;

use crate::model::{ConcurrentPlan, Isolation, Op, Program, RingStall, TimedStall, TxnWrap};

/// Held writers drawn per burst.
pub const HELD_WRITERS: usize = 2;

/// The range a held writer's linger and a session stall's hold are drawn
/// from: past several seals at the cooling-key cadence (5 to 20 ms) and
/// the engine's maintenance tick.
pub const SESSION_HOLD_MS: std::ops::RangeInclusive<u64> = 300..=1_500;

/// The range a held page's hold is drawn from: long enough for the
/// batches above it to drain, and for the burst's quiesce to start under
/// the one held as the lanes end.
pub const PAGE_HOLD_MS: std::ops::RangeInclusive<u64> = 1_000..=3_000;

/// The range an unrelated-transaction stall's hold is drawn from: many
/// forced rotations long.
pub const UNRELATED_HOLD_MS: std::ops::RangeInclusive<u64> = 2_000..=4_000;

/// The range an early-xid writer's wait is drawn from: inside the shortest
/// unrelated hold, so rotations come between its xid and its write.
pub const EARLY_XID_WAIT_MS: std::ops::RangeInclusive<u64> = 1_000..=1_800;

/// One step of SplitMix64.
fn mix(mut z: u64) -> u64 {
    z = z.wrapping_add(0x9e37_79b9_7f4a_7c15);
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

fn in_range(draw: u64, range: &std::ops::RangeInclusive<u64>) -> u64 {
    range.start() + draw % (range.end() - range.start() + 1)
}

/// Whether `op` can run in a held writer: what a drawn transaction can
/// wrap (no `TRUNCATE`, no partition maintenance).
fn holdable(op: &Op) -> bool {
    !matches!(op, Op::Truncate { .. } | Op::Partition { .. })
}

/// `plan` with each burst's stalls and held writers drawn from `seed` (see
/// the module doc). Ops that a drawn transaction already wraps are left
/// alone.
pub fn with_ring_stalls(mut plan: ConcurrentPlan, program: &Program, seed: u64) -> ConcurrentPlan {
    let mut wrapped: HashSet<usize> = plan.txns.iter().flat_map(|t| t.ops.clone()).collect();
    let mut draw = mix(seed ^ 0x2200);
    let mut next = || {
        draw = mix(draw);
        draw
    };
    let bursts: Vec<usize> = (0..plan.bursts.len())
        .filter(|&b| !plan.bursts[b].ops().is_empty())
        .collect();
    let unrelated_burst = if bursts.is_empty() {
        usize::MAX
    } else {
        bursts[(next() % bursts.len() as u64) as usize]
    };
    for (burst, b) in plan.bursts.iter().enumerate() {
        let ops = b.ops().len();
        if ops == 0 {
            continue;
        }
        let half = ops / 2 + 1;
        plan.stalls.push(TimedStall {
            burst,
            after: (next() % half as u64) as usize,
            stall: RingStall::HeldPage,
            hold: Duration::from_millis(in_range(next(), &PAGE_HOLD_MS)),
        });
        plan.stalls.push(TimedStall {
            burst,
            after: ops,
            stall: RingStall::HeldPage,
            hold: Duration::from_millis(in_range(next(), &PAGE_HOLD_MS)),
        });
        let session = if next().is_multiple_of(2) {
            RingStall::ShareLockRing
        } else {
            RingStall::LongSnapshot
        };
        plan.stalls.push(TimedStall {
            burst,
            after: (next() % half as u64) as usize,
            stall: session,
            hold: Duration::from_millis(in_range(next(), &SESSION_HOLD_MS)),
        });
        plan.stalls.push(TimedStall {
            burst,
            after: ops,
            stall: RingStall::ShareLockRing,
            hold: Duration::from_millis(in_range(next(), &SESSION_HOLD_MS)),
        });
        let lanes: Vec<&Vec<usize>> = b.lanes.iter().filter(|l| !l.is_empty()).collect();
        let mut writers = vec![false; HELD_WRITERS];
        if burst == unrelated_burst {
            plan.stalls.push(TimedStall {
                burst,
                after: 0,
                stall: if next().is_multiple_of(2) {
                    RingStall::UnrelatedXid
                } else {
                    RingStall::UnrelatedPrepared
                },
                hold: Duration::from_millis(in_range(next(), &UNRELATED_HOLD_MS)),
            });
            writers.push(true);
        }
        for early_xid in writers {
            if lanes.is_empty() {
                break;
            }
            let lane = lanes[(next() % lanes.len() as u64) as usize];
            let start = (next() % lane.len() as u64) as usize;
            let Some(&op) = lane[start..]
                .iter()
                .find(|&&i| !wrapped.contains(&i) && holdable(&program.ops[i]))
            else {
                continue;
            };
            wrapped.insert(op);
            let (think, linger) = if early_xid {
                let wait = Duration::from_millis(in_range(next(), &EARLY_XID_WAIT_MS));
                (wait, Duration::ZERO)
            } else {
                let linger = Duration::from_millis(in_range(next(), &SESSION_HOLD_MS));
                (Duration::ZERO, linger)
            };
            plan.txns.push(TxnWrap {
                ops: vec![op],
                isolation: Isolation::ReadCommitted,
                read_first: false,
                think,
                linger,
                early_xid,
                rehearse: false,
                savepoint: None,
                prepare: None,
            });
        }
    }
    plan
}

#[cfg(feature = "proptest")]
pub use strategy::ring_stall_case;

#[cfg(feature = "proptest")]
mod strategy {
    use proptest::prelude::*;

    use super::super::{ConcurrentCase, cooling_key_case};
    use super::with_ring_stalls;

    /// The concurrent tier's `ring_stall` case: a cooling-key case under
    /// [`with_ring_stalls`].
    pub fn ring_stall_case() -> impl Strategy<Value = ConcurrentCase> {
        (cooling_key_case(), any::<u64>()).prop_map(|(mut case, seed)| {
            case.plan = with_ring_stalls(case.plan, &case.program, seed);
            case
        })
    }
}

#[cfg(all(test, feature = "proptest"))]
mod tests {
    use std::collections::HashSet;

    use crate::model::RingStall;
    use crate::plant_sweep::seeded_cases;
    use proptest::strategy::Strategy;

    /// Every burst draws both held pages and two session stalls, inside its
    /// ops, and each case one unrelated stall; the cases draw each stall,
    /// and held and early-xid writers that wrap one holdable op of a lane no
    /// other transaction wraps.
    #[test]
    fn drawn_cases_hold_every_stall_inside_their_bursts() {
        let cases = seeded_cases(&super::ring_stall_case().boxed(), 1, 8);
        let mut kinds = HashSet::new();
        let mut held_writers = 0;
        let mut early_writers = 0;
        for case in &cases {
            let plan = &case.plan;
            for (index, burst) in plan.bursts.iter().enumerate() {
                let stalls: Vec<_> = plan.stalls.iter().filter(|s| s.burst == index).collect();
                assert_eq!(
                    stalls
                        .iter()
                        .filter(|s| s.stall == RingStall::HeldPage)
                        .count(),
                    2
                );
                let unrelated = stalls
                    .iter()
                    .filter(|s| s.stall.holds_until_settled())
                    .count();
                assert!(unrelated <= 1);
                assert_eq!(stalls.len(), 4 + unrelated);
                assert!(stalls.iter().all(|s| s.after <= burst.ops().len()));
            }
            kinds.extend(plan.stalls.iter().map(|s| s.stall));
            let mut seen = HashSet::new();
            for txn in &plan.txns {
                assert!(
                    txn.ops.iter().all(|op| seen.insert(*op)),
                    "ops wrapped twice"
                );
                if txn.early_xid {
                    early_writers += 1;
                    assert!(txn.linger.is_zero() && !txn.think.is_zero());
                    assert_eq!(txn.ops.len(), 1);
                }
                if !txn.linger.is_zero() {
                    held_writers += 1;
                    assert_eq!(txn.ops.len(), 1);
                    assert!(super::holdable(&case.program.ops[txn.ops[0]]));
                }
            }
        }
        assert_eq!(kinds.len(), RingStall::ALL.len(), "{kinds:?}");
        assert!(held_writers > 0);
        assert!(early_writers > 0);
        for case in &cases {
            let unrelated = case
                .plan
                .stalls
                .iter()
                .filter(|s| s.stall.holds_until_settled())
                .count();
            assert_eq!(unrelated, 1, "one unrelated stall per case");
        }
    }
}
