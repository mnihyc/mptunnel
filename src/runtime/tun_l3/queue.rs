//! Direction-local, byte-bounded admission for complete IP packets.
//!
//! A permit follows one packet until its final local carrier or packet-device
//! queue accepts it. Attachment count therefore cannot multiply the configured
//! packet envelope, and a newer packet cannot displace an older accepted one.

use crate::runtime::error::RuntimeError;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

// IPv4 permits a 576-byte path MTU. Charging smaller packets at that floor
// bounds queue-record overhead without changing the configured byte envelope.
const MINIMUM_IP_PACKET_CHARGE: usize = 576;

#[derive(Debug, Clone)]
pub(in crate::runtime) struct IpPacketQueueBudget {
    available: Arc<AtomicUsize>,
    minimum_charge: usize,
}

pub(in crate::runtime) struct IpPacketQueuePermit {
    available: Arc<AtomicUsize>,
    charge: usize,
}

impl Drop for IpPacketQueuePermit {
    fn drop(&mut self) {
        self.available.fetch_add(self.charge, Ordering::Release);
    }
}

impl std::fmt::Debug for IpPacketQueuePermit {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("IpPacketQueuePermit")
            .finish_non_exhaustive()
    }
}

impl IpPacketQueueBudget {
    pub(in crate::runtime) fn new(max_bytes: usize) -> Self {
        let max_bytes = max_bytes.max(1);
        Self {
            available: Arc::new(AtomicUsize::new(max_bytes)),
            minimum_charge: MINIMUM_IP_PACKET_CHARGE.min(max_bytes),
        }
    }

    pub(in crate::runtime) fn try_reserve(
        &self,
        packet_bytes: usize,
    ) -> Result<IpPacketQueuePermit, RuntimeError> {
        let charge = packet_bytes.max(self.minimum_charge);
        let mut current = self.available.load(Ordering::Acquire);
        loop {
            if current < charge {
                return Err(RuntimeError::SenderServiceBlocked);
            }
            match self.available.compare_exchange_weak(
                current,
                current - charge,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => {
                    return Ok(IpPacketQueuePermit {
                        available: self.available.clone(),
                        charge,
                    });
                }
                Err(observed) => current = observed,
            }
        }
    }

    #[cfg(test)]
    pub(in crate::runtime) fn available_bytes(&self) -> usize {
        self.available.load(Ordering::Acquire)
    }
}

#[cfg(test)]
#[path = "tests_queue.rs"]
mod tests;
