//! Test-only trigger of the actual proto path-reset producer. This does not
//! model real network migration and never calls the capacity publisher/Notify.
use super::*;

impl Connection {
    pub(crate) fn test_reset_path_for_capacity_witness(&self) {
        let mut state = self.0.state.lock("test_reset_path_for_capacity_witness");
        assert!(state.error.is_none());
        let now = state.runtime.now();
        state.inner.path_changed(now);
        // The actual driver must observe/publish the resulting capability.
        state.wake();
    }
}
