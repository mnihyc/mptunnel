//! Frozen pre-charge timed atomic native admission; names/visibility only.
use super::*;

impl Datagrams<'_> {
    pub(crate) fn cost_reference_try_send_batch_until(
        &mut self,
        data: Vec<Bytes>,
        expires_at: crate::Instant,
        now: crate::Instant,
    ) -> Result<(), SendDatagramBatchError> {
        if expires_at <= now {
            return Err(SendDatagramBatchError::Expired);
        }
        self.cost_reference_try_send_batch_inner(data, Some(expires_at))
    }

    fn cost_reference_try_send_batch_inner(
        &mut self,
        data: Vec<Bytes>,
        expires_at: Option<crate::Instant>,
    ) -> Result<(), SendDatagramBatchError> {
        if self.conn.config.datagram_receive_buffer_size.is_none() {
            return Err(SendDatagramBatchError::Disabled);
        }
        let max = self
            .max_size()
            .ok_or(SendDatagramBatchError::UnsupportedByPeer)?;
        let send_buffer_size = self.conn.config.datagram_send_buffer_size;
        let mut required = 0usize;
        for datagram in &data {
            if datagram.len() > max {
                return Err(SendDatagramBatchError::TooLarge);
            }
            required = required
                .checked_add(OutgoingDatagrams::entry_overhead(expires_at.is_some()))
                .and_then(|used| used.checked_add(datagram.len()))
                .ok_or(SendDatagramBatchError::BufferTooSmall)?;
        }
        if required > send_buffer_size {
            return Err(SendDatagramBatchError::BufferTooSmall);
        }
        let after = self
            .conn
            .datagrams
            .outgoing
            .memory_used()
            .checked_add(required)
            .ok_or(SendDatagramBatchError::Blocked)?;
        if after > send_buffer_size {
            return Err(SendDatagramBatchError::Blocked);
        }
        // Reserve before appending so no allocation is needed midway through the commit.
        // As elsewhere in this queue, allocation failure is not a recoverable send error.
        self.conn
            .datagrams
            .outgoing
            .reserve(data.len(), expires_at.is_some());
        for data in data {
            self.conn
                .datagrams
                .outgoing
                .push_back(Datagram { data }, expires_at);
        }
        self.conn.refresh_datagram_expiry_timer();
        Ok(())
    }
}
