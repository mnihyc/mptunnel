use super::*;

#[test]
fn handshake_ack_preserves_the_pending_data_deadline() {
    let now = Instant::now();
    let mut timers = TimerTable::default();
    let mut data = PacketSpace::new(now);
    let at = now + Duration::from_millis(25);
    data.dedup.insert(0);
    data.pending_acks.insert_one(0, now);
    assert!(data.pending_acks.packet_received(now, 0, true, &data.dedup));
    timers.set(Timer::MaxAckDelay, at);
    for id in [SpaceId::Initial, SpaceId::Handshake] {
        let mut other = PacketSpace::new(now);
        other.pending_acks.insert_one(0, now);
        other.pending_acks.set_immediate_ack_required();
        assert!(other.pending_acks.can_send());
        finish_ack(&mut other, id, &mut timers);
        assert!(!other.pending_acks.can_send());
        assert_eq!(timers.get(Timer::MaxAckDelay), Some(at));
    }
    assert!(timers.is_expired(Timer::MaxAckDelay, at));
    data.pending_acks.on_max_ack_delay_timeout();
    assert!(data.pending_acks.can_send());
    finish_ack(&mut data, SpaceId::Data, &mut timers);
    assert_eq!(timers.get(Timer::MaxAckDelay), None);
}
