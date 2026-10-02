use super::*;

fn identity(payload: &'static [u8]) -> DatagramPayloadIdentity {
    DatagramPayloadIdentity::new(payload)
}

#[test]
fn accepts_reordering_within_the_window_once() {
    let mut window = DatagramReceiveWindow::new(4);

    assert_eq!(
        window.admit(3, identity(b"three")),
        Ok(DatagramAdmission::Fresh)
    );
    assert_eq!(
        window.admit(1, identity(b"one")),
        Ok(DatagramAdmission::Fresh)
    );
    assert_eq!(
        window.admit(1, identity(b"one")),
        Ok(DatagramAdmission::Duplicate)
    );
}

#[test]
fn rejects_payload_changes_while_an_id_is_retained() {
    let mut window = DatagramReceiveWindow::new(4);
    assert_eq!(
        window.admit(2, identity(b"original")),
        Ok(DatagramAdmission::Fresh)
    );
    assert_eq!(window.admit(2, identity(b"changed")), Err(()));
}

#[test]
fn suppresses_ids_retired_by_a_newer_window() {
    let mut window = DatagramReceiveWindow::new(2);
    assert_eq!(
        window.admit(1, identity(b"one")),
        Ok(DatagramAdmission::Fresh)
    );
    assert_eq!(
        window.admit(3, identity(b"three")),
        Ok(DatagramAdmission::Fresh)
    );
    assert_eq!(
        window.admit(1, identity(b"different after retirement")),
        Ok(DatagramAdmission::Retired)
    );
}

#[test]
fn one_slot_window_tracks_only_the_newest_id() {
    let mut window = DatagramReceiveWindow::new(1);
    assert_eq!(
        window.admit(7, identity(b"seven")),
        Ok(DatagramAdmission::Fresh)
    );
    assert_eq!(
        window.admit(8, identity(b"eight")),
        Ok(DatagramAdmission::Fresh)
    );
    assert_eq!(
        window.admit(7, identity(b"seven")),
        Ok(DatagramAdmission::Retired)
    );
}

#[test]
fn replay_floor_distinguishes_retired_ids_from_retained_admission() {
    let mut window = DatagramReceiveWindow::new(4);
    assert_eq!(
        window.admit(0, identity(b"evicted")),
        Ok(DatagramAdmission::Fresh)
    );
    assert_eq!(
        window.admit(5, identity(b"newest")),
        Ok(DatagramAdmission::Fresh)
    );
    // A width of four at ID 5 has floor 2. ID 1 was never admitted; ID 0 was.
    assert_eq!(
        window.admit(1, identity(b"unseen below floor")),
        Ok(DatagramAdmission::Retired)
    );
    assert_eq!(
        window.admit(0, identity(b"evicted")),
        Ok(DatagramAdmission::Retired)
    );
    assert_eq!(
        window.admit(2, identity(b"at floor")),
        Ok(DatagramAdmission::Fresh)
    );
    assert_eq!(
        window.admit(2, identity(b"at floor")),
        Ok(DatagramAdmission::Duplicate)
    );
    assert_eq!(window.admit(2, identity(b"conflict at floor")), Err(()));
    assert_eq!(
        window.admit(5, identity(b"newest")),
        Ok(DatagramAdmission::Duplicate)
    );
}

#[test]
fn unseen_id_below_replay_floor_is_not_positive_admission_evidence() {
    let width = crate::mux::MuxLimits::default().max_ack_ranges;
    let mut window = DatagramReceiveWindow::new(width);
    let newest = width as u64;
    assert_eq!(
        window.admit(newest, identity(b"newest")),
        Ok(DatagramAdmission::Fresh)
    );
    assert_ne!(
        window.admit(0, identity(b"first late arrival")),
        Ok(DatagramAdmission::Duplicate),
        "the floor cannot prove an unseen identity was admitted",
    );
    assert_eq!(
        window.admit(newest, identity(b"newest")),
        Ok(DatagramAdmission::Duplicate)
    );
    assert_eq!(window.admit(newest, identity(b"conflict")), Err(()));
    assert_eq!(
        window.admit(newest - 1, identity(b"inside")),
        Ok(DatagramAdmission::Fresh)
    );
}
