use super::*;

#[test]
fn quic_wire_reservations_rotate_skip_live_labels_and_recover_from_exhaustion() {
    let owner = ClientUdpCarrierReconciliation::new();
    let first = owner.reserve_path_id().expect("first reservation");
    assert_eq!(first.path_id, PathId(0));
    owner.wire_paths.lock().expect("wire IDs").next = u16::MAX;
    let last = owner.reserve_path_id().expect("last label");
    assert_eq!(last.path_id, PathId(u16::MAX));
    let wrapped = owner.reserve_path_id().expect("wrap skips live zero");
    assert_eq!(wrapped.path_id, PathId(1));
    drop(wrapped);
    owner.wire_paths.lock().expect("wire IDs").next = 1;
    let reused = owner
        .reserve_path_id()
        .expect("released label can be reused");
    assert_eq!(reused.path_id, PathId(1));
    drop((first, last, reused));
    assert!(
        owner
            .wire_paths
            .lock()
            .expect("wire IDs")
            .occupied
            .is_empty()
    );

    // Exhaustion is namespace capacity, not permission to steal a live label
    // or a permanent terminal condition for a session.
    owner.wire_paths.lock().expect("wire IDs").occupied = (0..=u16::MAX).collect();
    assert!(owner.reserve_path_id().is_none());
    owner
        .wire_paths
        .lock()
        .expect("wire IDs")
        .occupied
        .remove(&47);
    let available = owner.reserve_path_id().expect("released capacity");
    assert_eq!(available.path_id, PathId(47));
}

#[tokio::test]
async fn quic_replacement_admits_while_predecessor_server_registration_survives() {
    let fixture = ClientOpenRaceFixture::new().await;
    let predecessor = fixture.establish_current().await;
    let old = current_client_carrier(&fixture.session)
        .await
        .expect("current predecessor");
    assert!(
        fixture
            .session
            .retire_failed_connection_instance(old.path_instance_id)
            .await
    );
    assert!(old.connection.is_closed());

    // The peer owns its own lifetime. Keep its authenticated registration
    // through the real replacement handshake instead of retiring it first.
    let accepting = fixture.spawn_server_accept();
    let client_result = fixture
        .session
        .ensure_connection(tokio::time::Instant::now() + Duration::from_secs(5))
        .await;
    let server_result = tokio::time::timeout(Duration::from_secs(5), accepting)
        .await
        .expect("replacement server handshake timeout")
        .expect("replacement server handshake join");
    let replacement = match server_result {
        Ok(replacement) => replacement,
        Err(error) => panic!("retained predecessor must not block another wire label: {error}"),
    };
    let current = client_result.expect("replacement client readiness");
    assert_ne!(
        predecessor.registration.path_id(),
        replacement.registration.path_id()
    );
    assert_eq!(
        predecessor.registration.configured_slot(),
        replacement.registration.configured_slot(),
        "wire replacement must preserve the authenticated configured member"
    );
    assert_ne!(old.path_instance_id, current.path_instance_id);
    let wire_id = replacement.registration.path_id();
    assert_eq!(current.path_id, wire_id);
    assert_eq!(
        fixture.context.health().lock().expect("health").udp[0].wire_path_id(),
        Some(wire_id)
    );
    assert_eq!(
        fixture.session.runtime.peer_status.live_path_active_port(
            fixture.context.session_id,
            UnderlayProtocol::Udp,
            wire_id,
        ),
        Some(
            fixture
                .server_endpoint
                .local_addr()
                .expect("server address")
                .port()
        )
    );

    assert!(
        !fixture
            .session
            .retire_failed_connection_instance(old.path_instance_id)
            .await,
        "late predecessor callbacks have no authority over the successor"
    );
    drop(predecessor);
    assert!(!current.connection.is_closed());
    let stream_id = StreamId(2801);
    let connection = replacement.connection.clone();
    let limits = fixture.server_context.codec_limits;
    let accepting = tokio::spawn(async move {
        let (mut send, mut recv) = read_test_stream_open(&connection, stream_id, limits).await?;
        udp_path_write_frame(
            &mut send,
            &Frame::PathStatus {
                path_id: wire_id,
                sequence: 1,
                usage: PathUsage::Available,
            },
            limits,
        )
        .await?;
        udp_path_write_frame(
            &mut send,
            &Frame::StreamMaxData {
                stream_id,
                max_offset: 65_536,
            },
            limits,
        )
        .await?;
        udp_path_write_frame(
            &mut send,
            &Frame::PathProofData {
                path_id: wire_id,
                proof_id: 17,
                payload: bytes::Bytes::from_static(b"successor"),
            },
            limits,
        )
        .await?;
        let ack = udp_path_read_frame(&mut recv, limits).await?;
        assert!(
            matches!(ack, Frame::PathProofAck {path_id, proof_id: 17, payload_bytes: 9} if path_id == wire_id),
            "{ack:?}"
        );
        Ok::<_, RuntimeError>((send, recv))
    });
    let opened = tokio::time::timeout(
        Duration::from_secs(5),
        spawn_test_open(&fixture.session, stream_id),
    )
    .await
    .expect("successor Product open timeout")
    .expect("successor Product open join")
    .expect("successor Product open");
    assert_eq!(opened.path_instance_id, current.path_instance_id);
    assert_eq!(opened.startup.id, wire_id);
    let _accepted_stream = tokio::time::timeout(Duration::from_secs(5), accepting)
        .await
        .expect("successor proof response timeout")
        .expect("successor server stream join")
        .expect("successor server stream accepted");
    let datagram = fixture
        .session
        .open_datagram_stream(tokio::time::Instant::now() + Duration::from_secs(5))
        .await
        .expect("successor datagram stream");
    assert_eq!(datagram.path_id, wire_id);
    assert_eq!(datagram.path_instance_id, current.path_instance_id);
}

#[tokio::test]
async fn quic_replacement_keeps_server_limits_and_releases_failed_reservation() {
    let fixture = ClientOpenRaceFixture::new_with_limits(
        Arc::new(SystemCarrierNetworkProvider),
        ResourceLimits {
            max_paths: 1,
            ..ResourceLimits::default()
        },
    )
    .await;
    let predecessor = fixture.establish_current().await;
    let old = current_client_carrier(&fixture.session)
        .await
        .expect("predecessor");
    fixture
        .session
        .retire_failed_connection_instance(old.path_instance_id)
        .await;
    let accepting = fixture.spawn_server_accept();
    assert!(
        fixture
            .session
            .ensure_connection(tokio::time::Instant::now() + Duration::from_secs(5))
            .await
            .is_err()
    );
    let error = match accepting.await.expect("rejected handshake join") {
        Ok(_) => panic!("a fresh label cannot bypass the server limit"),
        Err(error) => error,
    };
    assert!(
        matches!(
            error,
            RuntimeError::Protocol("server session carrier path limit reached")
        ),
        "{error}"
    );
    assert!(
        fixture
            .session
            .runtime
            .reconciliation
            .wire_paths
            .lock()
            .expect("wire IDs")
            .occupied
            .is_empty()
    );
    drop(predecessor);
    let _replacement = fixture.establish_current().await;
    assert_eq!(
        fixture
            .session
            .runtime
            .reconciliation
            .wire_paths
            .lock()
            .expect("wire IDs")
            .occupied
            .len(),
        1
    );
}
