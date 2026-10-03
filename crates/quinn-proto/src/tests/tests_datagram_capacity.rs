//! In-memory native capability producers; no fabricated revision or queue.
use super::*;

#[test]
fn datagram_capacity_peer_negotiation_changes_capability_without_datagram_release() {
    assert!(std::env::var_os("SSLKEYLOGFILE").is_none(), "in-memory fixture only");
    let mut pair = Pair::default();
    let client = pair.begin_connect(client_config());
    let before = pair.client_datagrams(client).observe_capacity();
    assert_eq!(before.max_datagram_size(), None);
    assert!(!pair.drive_bounded(), "finite native handshake");
    let after = pair.client_datagrams(client).observe_capacity();
    assert!(after.max_datagram_size().is_some());
    assert!(!before.same_capability(&after));
    assert!(!pair.client_datagrams(client).capacity_capability_matches(&before));
    assert_eq!(pair.client_conn_mut(client).stats().frame_tx.datagram, 0);
}

#[test]
fn datagram_capacity_real_path_reset_changes_capability_without_queue_release() {
    assert!(std::env::var_os("SSLKEYLOGFILE").is_none(), "in-memory fixture only");
    let mut pair = Pair::default();
    let client = pair.begin_connect(client_config());
    assert!(!pair.drive_bounded(), "finite native MTU discovery");
    let discovered = pair.client_conn_mut(client).current_mtu();
    assert!(discovered > 1200, "fixture must first discover larger actual path MTU");
    let before = pair.client_datagrams(client).observe_capacity();
    let now = pair.time;
    pair.client_conn_mut(client).path_changed(now);
    assert_eq!(pair.client_conn_mut(client).current_mtu(), 1200);
    let after = pair.client_datagrams(client).observe_capacity();
    assert!(!before.same_capability(&after));
    assert!(after.max_datagram_size().unwrap() < before.max_datagram_size().unwrap());
    assert!(!pair.client_datagrams(client).capacity_matches(&before));
    assert_eq!(pair.client_conn_mut(client).stats().frame_tx.datagram, 0);
}
