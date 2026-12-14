//! Direction-local datagram replay protection.
//!
//! Datagram IDs are monotonic within one sender direction. A bounded sliding
//! history retains the largest admitted IDs, with a permanent retired prefix.
//! Sparse forward jumps do not themselves retire unseen lower IDs. Evicted IDs
//! cannot be delivered again after their payload identities are forgotten.

use std::collections::BTreeMap;
use std::collections::hash_map::RandomState;
use std::hash::BuildHasher;
use std::sync::OnceLock;

fn payload_identity_hashers() -> &'static (RandomState, RandomState) {
    static HASHERS: OnceLock<(RandomState, RandomState)> = OnceLock::new();
    HASHERS.get_or_init(|| (RandomState::new(), RandomState::new()))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct DatagramPayloadIdentity {
    len: usize,
    hash_lo: u64,
    hash_hi: u64,
}

impl DatagramPayloadIdentity {
    pub(crate) fn new(payload: &[u8]) -> Self {
        let (lo, hi) = payload_identity_hashers();
        Self {
            len: payload.len(),
            hash_lo: lo.hash_one(payload),
            hash_hi: hi.hash_one(payload),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DatagramAdmission {
    Fresh,
    /// The exact retained payload identity proves an earlier admission.
    Duplicate,
    /// Below the replay floor: drop, but do not assert an earlier admission.
    Retired,
}

#[derive(Debug)]
pub(crate) struct DatagramReceiveWindow {
    max_entries: usize,
    retired_through: Option<u64>,
    retained: BTreeMap<u64, DatagramPayloadIdentity>,
}

impl DatagramReceiveWindow {
    pub(crate) fn new(max_entries: usize) -> Self {
        Self {
            max_entries: max_entries.max(1),
            retired_through: None,
            retained: BTreeMap::new(),
        }
    }

    #[cfg(test)]
    pub(crate) fn admit(
        &mut self,
        datagram_id: u64,
        payload: DatagramPayloadIdentity,
    ) -> Result<DatagramAdmission, ()> {
        let admission = self.classify(datagram_id, payload)?;
        if admission == DatagramAdmission::Fresh {
            self.record_fresh(datagram_id, payload);
        }
        Ok(admission)
    }

    pub(crate) fn classify(
        &self,
        datagram_id: u64,
        payload: DatagramPayloadIdentity,
    ) -> Result<DatagramAdmission, ()> {
        if self
            .retired_through
            .is_some_and(|retired| datagram_id <= retired)
        {
            return Ok(DatagramAdmission::Retired);
        }
        if let Some(retained) = self.retained.get(&datagram_id) {
            return if *retained == payload {
                Ok(DatagramAdmission::Duplicate)
            } else {
                Err(())
            };
        }

        Ok(DatagramAdmission::Fresh)
    }

    pub(crate) fn record_fresh(&mut self, datagram_id: u64, payload: DatagramPayloadIdentity) {
        debug_assert_eq!(
            self.classify(datagram_id, payload),
            Ok(DatagramAdmission::Fresh)
        );
        if self.retained.len() == self.max_entries {
            let (&oldest, _) = self.retained.first_key_value().expect("history is full");
            let retired = if datagram_id < oldest {
                datagram_id
            } else {
                self.retained.pop_first().expect("history is full").0
            };
            // Classification never admits an ID at or below this watermark.
            // An inclusive watermark needs no successor arithmetic at u64::MAX.
            debug_assert!(
                self.retired_through
                    .is_none_or(|previous| previous < retired)
            );
            self.retired_through = Some(retired);
            if retired == datagram_id {
                // This fresh admission itself falls outside the K largest
                // identities. Exclude its replay without allocating an entry.
                return;
            }
        }
        self.retained.insert(datagram_id, payload);
    }
}

#[cfg(test)]
#[path = "tests_datagram.rs"]
mod tests;
