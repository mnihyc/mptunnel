//! Outstanding establishment and rotation transactions owned by one path service.

use crate::model::path::CarrierPathInstanceId;
use std::collections::HashMap;
use std::future::Future;
use std::time::Duration;
use tokio::task::{Id, JoinSet};

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub(in crate::runtime) enum CarrierMaintenanceSlot {
    TcpMember(usize),
    TcpGroupRotation(usize),
    QuicOwner(usize),
}

pub(in crate::runtime) struct FailedTcpRotation {
    pub(in crate::runtime) member: usize,
    pub(in crate::runtime) generation: u64,
    pub(in crate::runtime) predecessor: CarrierPathInstanceId,
    pub(in crate::runtime) retry_after: Duration,
}

/// One pending establishment per configured slot and one planned rotation
/// per TCP group. A slow physical operation cannot own the discovery loop.
/// Dropping the service aborts its pending jobs through the JoinSet.
#[derive(Default)]
pub(in crate::runtime) struct CarrierMaintenance {
    slots: HashMap<CarrierMaintenanceSlot, Id>,
    tasks: JoinSet<Option<FailedTcpRotation>>,
}

impl CarrierMaintenance {
    pub(in crate::runtime) fn pending(&self, slot: CarrierMaintenanceSlot) -> bool {
        self.slots.contains_key(&slot)
    }

    pub(in crate::runtime) fn has_pending(&self) -> bool {
        !self.tasks.is_empty()
    }

    pub(in crate::runtime) fn start(
        &mut self,
        slot: CarrierMaintenanceSlot,
        operation: impl Future<Output = Option<FailedTcpRotation>> + Send + 'static,
    ) {
        if let std::collections::hash_map::Entry::Vacant(entry) = self.slots.entry(slot) {
            entry.insert(self.tasks.spawn(operation).id());
        }
    }

    pub(in crate::runtime) async fn finish_one(
        &mut self,
    ) -> Option<(CarrierMaintenanceSlot, Option<FailedTcpRotation>)> {
        let result = self.tasks.join_next_with_id().await?;
        let id = match &result {
            Ok((id, _)) => *id,
            Err(error) => error.id(),
        };
        let slot = self
            .slots
            .iter()
            .find_map(|(&slot, job)| (*job == id).then_some(slot))
            .expect("one carrier maintenance slot per job");
        self.slots.remove(&slot);
        let failure = match result {
            Ok((_, failure)) => failure,
            Err(error) => {
                match slot {
                    CarrierMaintenanceSlot::TcpMember(_) => crate::observability::process_event!(
                        Warn,
                        "tcp",
                        "pool_reconciliation_task_failed",
                        "TCP carrier-pool establishment task failed: {error}"
                    ),
                    CarrierMaintenanceSlot::TcpGroupRotation(_) => {
                        crate::observability::process_event!(
                            Warn,
                            "tcp",
                            "port_replacement_task_failed",
                            "planned TCP carrier replacement task failed: {error}"
                        )
                    }
                    CarrierMaintenanceSlot::QuicOwner(_) => crate::observability::process_event!(
                        Warn,
                        "quic",
                        "owner_reconciliation_task_failed",
                        "QUIC carrier-owner reconciliation task failed: {error}"
                    ),
                }
                None
            }
        };
        Some((slot, failure))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::sync::oneshot;

    #[tokio::test]
    async fn carrier_maintenance_bounds_duplicate_work_and_cancels_with_its_owner() {
        let held = CarrierMaintenanceSlot::TcpMember(0);
        let healthy = CarrierMaintenanceSlot::QuicOwner(0);
        let (release, gate) = oneshot::channel::<()>();
        let (running, started) = oneshot::channel();
        let mut jobs = CarrierMaintenance::default();
        jobs.start(held, async move {
            let _ = running.send(());
            let _ = gate.await;
            None
        });
        started.await.expect("held operation is running");
        jobs.start(held, async { panic!("duplicate carrier transaction") });
        jobs.start(healthy, async { None });
        assert!(matches!(jobs.finish_one().await, Some((slot, None)) if slot == healthy));
        assert!(jobs.pending(held));
        assert!(!jobs.pending(healthy));
        drop(jobs);
        let mut release = release;
        release.closed().await;
    }
}
