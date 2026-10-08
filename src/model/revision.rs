//! Owner-local identity for a reusable observation, never a permission to act.

use std::num::NonZeroU64;

/// Exhaustion disables observation reuse permanently; wrapping would revive an
/// old receipt. Zero is the disabled representation, so the owner costs one word.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct StateRevision(u64);

impl Default for StateRevision {
    fn default() -> Self {
        Self(1)
    }
}

impl StateRevision {
    pub(crate) fn advance(&mut self) {
        if self.0 != 0 {
            self.0 = self.0.checked_add(1).unwrap_or(0);
        }
    }

    pub(crate) fn receipt(self) -> Option<NonZeroU64> {
        NonZeroU64::new(self.0)
    }

    #[cfg(test)]
    pub(crate) fn exhaust_on_next_change(&mut self) {
        self.0 = u64::MAX;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exhausted_revision_never_revives_an_old_receipt() {
        let mut revision = StateRevision::default();
        let initial = revision.receipt().unwrap();
        revision.advance();
        assert_ne!(revision.receipt(), Some(initial));
        revision.exhaust_on_next_change();
        assert!(revision.receipt().is_some());
        revision.advance();
        assert_eq!(revision.receipt(), None);
        revision.advance();
        assert_eq!(revision.receipt(), None);
    }
}
