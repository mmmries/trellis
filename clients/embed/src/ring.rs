//! The staging ring's status crosses as [`PlainRingStatus`]: its size, the
//! age of its oldest undrained change as whole milliseconds (the unit every
//! duration a binding returns uses), the bound checked and its warning. The
//! warning is a word from [`RING_WARNING_KINDS`] plus the lists only some
//! kinds carry; the field meanings are in `docs/status-reference.md#ring`.

use trellis::{RingStatus, RingWarning};

/// The words a [`PlainRingWarning`]'s `kind` takes. A host turns one into an
/// atom or symbol from this set, allocated at load.
pub const RING_WARNING_KINDS: [&str; 4] =
    ["drain_behind", "reclaim_waiting", "over_bound", "unknown"];

/// A [`RingStatus`] flattened to plain data.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlainRingStatus {
    /// The ring's size on disk, in bytes.
    pub bytes: u64,
    /// The age of the oldest change still to drain in whole milliseconds,
    /// saturating at `u64::MAX`; `None` when nothing is waiting.
    pub oldest_undrained_age_ms: Option<u64>,
    /// Pending 1-1 JOIN fan-out markers, all transforms; `0` when none.
    pub pending_fan_out: u64,
    /// The age of the earliest source change they hold back in whole
    /// milliseconds, saturating at `u64::MAX`; `None` when none is pending
    /// or none knows its source change's time.
    pub oldest_fan_out_age_ms: Option<u64>,
    /// The bound `bytes` is checked against; `0` checks none.
    pub warn_bytes: u64,
    /// Set when the ring is large or old; see [`RingStatus::warning`].
    pub warning: Option<PlainRingWarning>,
}

/// A [`RingWarning`] flattened to plain data: its kind as a word, and the
/// lists only some kinds carry, which are empty for the others.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlainRingWarning {
    /// One of [`RING_WARNING_KINDS`]; `unknown` for a warning added since
    /// this binding was built.
    pub kind: &'static str,
    /// For `drain_behind`, the source tables of the oldest pending changes.
    pub tables: Vec<String>,
    /// For `reclaim_waiting`, the ring writers holding the slot.
    pub writers: Vec<String>,
    /// For `reclaim_waiting`, the other sessions locking or queued on it.
    pub lockers: Vec<String>,
}

impl From<&RingStatus> for PlainRingStatus {
    fn from(ring: &RingStatus) -> Self {
        PlainRingStatus {
            bytes: ring.bytes,
            oldest_undrained_age_ms: ring
                .oldest_undrained_age
                .map(|age| u64::try_from(age.as_millis()).unwrap_or(u64::MAX)),
            pending_fan_out: ring.pending_fan_out.as_ref().map_or(0, |p| p.count),
            oldest_fan_out_age_ms: ring
                .pending_fan_out
                .as_ref()
                .and_then(|p| p.oldest_age)
                .map(|age| u64::try_from(age.as_millis()).unwrap_or(u64::MAX)),
            warn_bytes: ring.warn_bytes,
            warning: ring.warning.as_ref().map(PlainRingWarning::from),
        }
    }
}

impl From<&RingWarning> for PlainRingWarning {
    fn from(warning: &RingWarning) -> Self {
        let empty = PlainRingWarning {
            kind: "over_bound",
            tables: Vec::new(),
            writers: Vec::new(),
            lockers: Vec::new(),
        };
        match warning {
            RingWarning::DrainBehind { tables } => PlainRingWarning {
                kind: "drain_behind",
                tables: tables.clone(),
                ..empty
            },
            RingWarning::ReclaimWaiting { writers, lockers } => PlainRingWarning {
                kind: "reclaim_waiting",
                writers: writers.clone(),
                lockers: lockers.clone(),
                ..empty
            },
            RingWarning::OverBound => empty,
            _ => PlainRingWarning {
                kind: "unknown",
                ..empty
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    fn ring(age: Option<Duration>, warning: Option<RingWarning>) -> RingStatus {
        trellis::fixture!(RingStatus {
            bytes: 3 << 30,
            oldest_undrained_age: age,
            warn_bytes: 1 << 30,
            warning,
        })
    }

    #[test]
    fn a_ring_crosses_with_its_age_in_whole_milliseconds() {
        let plain = PlainRingStatus::from(&ring(Some(Duration::from_micros(2_500_999)), None));
        assert_eq!(plain.bytes, 3 << 30);
        assert_eq!(plain.oldest_undrained_age_ms, Some(2_500));
        assert_eq!(plain.warn_bytes, 1 << 30);
        assert_eq!(plain.warning, None);
        let idle = PlainRingStatus::from(&ring(None, None));
        assert_eq!(idle.oldest_undrained_age_ms, None);
        let ancient = PlainRingStatus::from(&ring(Some(Duration::MAX), None));
        assert_eq!(ancient.oldest_undrained_age_ms, Some(u64::MAX));
        assert_eq!(
            (idle.pending_fan_out, idle.oldest_fan_out_age_ms),
            (0, None)
        );
    }

    #[test]
    fn pending_fan_out_crosses_as_a_count_and_whole_milliseconds() {
        let mut status = ring(None, None);
        status.pending_fan_out = Some(trellis::fixture!(PendingFanOut {
            count: 18_156,
            oldest_age: Some(Duration::from_micros(2_500_999)),
        }));
        let plain = PlainRingStatus::from(&status);
        assert_eq!(plain.pending_fan_out, 18_156);
        assert_eq!(plain.oldest_fan_out_age_ms, Some(2_500));
    }

    #[test]
    fn each_warning_carries_only_its_own_lists() {
        let behind = PlainRingWarning::from(&RingWarning::DrainBehind {
            tables: vec!["public.orders".to_string()],
        });
        assert_eq!(behind.kind, "drain_behind");
        assert_eq!(behind.tables, vec!["public.orders".to_string()]);
        assert!(behind.writers.is_empty() && behind.lockers.is_empty());

        let waiting = PlainRingWarning::from(&RingWarning::ReclaimWaiting {
            writers: vec!["pid 7".to_string()],
            lockers: vec!["pid 9".to_string()],
        });
        assert_eq!(waiting.kind, "reclaim_waiting");
        assert!(waiting.tables.is_empty());
        assert_eq!(waiting.writers, vec!["pid 7".to_string()]);
        assert_eq!(waiting.lockers, vec!["pid 9".to_string()]);

        let over = PlainRingWarning::from(&RingWarning::OverBound);
        assert_eq!(over.kind, "over_bound");
        assert!(over.tables.is_empty() && over.writers.is_empty() && over.lockers.is_empty());
    }

    #[test]
    fn every_kind_the_conversion_produces_is_in_the_word_set() {
        for warning in [
            RingWarning::DrainBehind { tables: vec![] },
            RingWarning::ReclaimWaiting {
                writers: vec![],
                lockers: vec![],
            },
            RingWarning::OverBound,
        ] {
            assert!(RING_WARNING_KINDS.contains(&PlainRingWarning::from(&warning).kind));
        }
    }
}
