use super::*;
use std::sync::atomic::AtomicUsize;
use std::time::Duration;

fn routes() -> OwnedDatagramRoutes {
    let security = crate::config::ClientSecurityConfig::for_test(
        crate::config::SharedSecret::new(b"0123456789abcdef0123456789abcdef".to_vec()).unwrap(),
    );
    let context = ClientPathContext::new(
        vec![
            "tcp://127.0.0.1:16192?max-tcp-carriers=1&initial-srtt-s=0.02&initial-rate-mbps=100"
                .parse()
                .unwrap(),
            "quic://127.0.0.1:16193?initial-srtt-s=0.02&initial-rate-mbps=100"
                .parse()
                .unwrap(),
        ],
        security,
        crate::performance::ResourceLimits::default(),
    )
    .unwrap();
    let lease = context.reserve_session_product_flow().unwrap();
    OwnedDatagramRoutes::new(
        context,
        DatagramFlowId(10),
        TargetAddr::Ip("203.0.113.9:53".parse().unwrap()),
        lease,
    )
    .unwrap()
}

fn token(routes: &OwnedDatagramRoutes, key: RelayPathKey) -> OwnedRouteToken {
    OwnedRouteToken {
        owner: routes.owner.clone(),
        slot: Arc::new(AtomicBool::new(false)),
        key,
    }
}

fn row(routes: &OwnedDatagramRoutes, token: OwnedRouteToken) -> RouteRow {
    RouteRow {
        ready: routes.ready.insert((
            if token.key.underlay == UnderlayProtocol::Tcp {
                0
            } else {
                1
            },
            token.key.index,
        )),
        token,
        opening: None,
        settling: None,
        source: None,
        reader: None,
        writing: None,
        writer: None,
        write_custody: None,
        write_kind: None,
        lease: None,
        failed: false,
        settlement_started: false,
        prefer_write: false,
    }
}

struct CountedOpening {
    polls: Arc<AtomicUsize>,
    drops: Arc<AtomicUsize>,
    release: tokio::sync::oneshot::Receiver<()>,
}
impl Future for CountedOpening {
    type Output = Result<OpenedRoute, RuntimeError>;
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.polls.fetch_add(1, Ordering::AcqRel);
        match Pin::new(&mut self.release).poll(cx) {
            Poll::Ready(_) => Poll::Ready(Err(RuntimeError::PathOpenTimedOut)),
            Poll::Pending => Poll::Pending,
        }
    }
}
impl Drop for CountedOpening {
    fn drop(&mut self) {
        self.drops.fetch_add(1, Ordering::AcqRel);
    }
}

#[tokio::test]
async fn route_waiter_cancellation_retains_open_and_real_next_poll_waker() {
    let mut routes = routes();
    let key = RelayPathKey {
        underlay: UnderlayProtocol::Udp,
        index: 0,
    };
    let original = token(&routes, key);
    let polls = Arc::new(AtomicUsize::new(0));
    let drops = Arc::new(AtomicUsize::new(0));
    let (release, released) = tokio::sync::oneshot::channel();
    let mut opening = row(&routes, original.clone());
    opening.opening = Some(Box::pin(CountedOpening {
        polls: polls.clone(),
        drops: drops.clone(),
        release: released,
    }));
    routes.rows.insert((1, 0), opening);
    // The cancelled receipt waiter never owned CountedOpening.
    let mut receipt = Box::pin(routes.next_event());
    assert!(futures::poll!(&mut receipt).is_pending());
    drop(receipt);
    assert_eq!(drops.load(Ordering::Acquire), 0);
    let inherited = routes
        .ensure_open(key, Instant::now() + Duration::from_secs(30), 1)
        .unwrap();
    assert!(Arc::ptr_eq(&inherited.slot, &original.slot));
    assert_eq!(routes.rows.len(), 1);
    let mut receipt = Box::pin(routes.next_event());
    assert!(futures::poll!(&mut receipt).is_pending());
    release.send(()).unwrap();
    match receipt.await {
        OwnedRouteEvent::OpenFailed {
            token,
            error: RuntimeError::PathOpenTimedOut,
        } => assert!(Arc::ptr_eq(&token.slot, &original.slot)),
        _ => panic!("same original operation settles after waiter replacement"),
    }
    assert_eq!(drops.load(Ordering::Acquire), 1);
    assert!(polls.load(Ordering::Acquire) >= 2);
}

#[tokio::test]
async fn route_input_progresses_with_cold_sibling_and_held_writer() {
    let mut routes = routes();
    let a = token(
        &routes,
        RelayPathKey {
            underlay: UnderlayProtocol::Tcp,
            index: 0,
        },
    );
    let b = token(
        &routes,
        RelayPathKey {
            underlay: UnderlayProtocol::Udp,
            index: 0,
        },
    );
    let (input, frames) = tokio::sync::mpsc::channel(1);
    let (write_release, write_released) = tokio::sync::oneshot::channel();
    let writer_drops = Arc::new(AtomicUsize::new(0));
    let mut ready = row(&routes, a.clone());
    ready.reader = Some(NativeReader::Test(frames));
    ready.writer = Some(NativeWriter {
        native: NativeWriterKind::Test {
            release: Some(write_released),
            dropped: writer_drops.clone(),
            custody_at_drop: None,
        },
        opened_flow: true,
        evidence: None,
    });
    ready.source = Some(OwnedRouteSource {
        token: a.clone(),
        instance: CarrierPathInstanceId::from_raw(11),
        tcp_attachment_id: Some(12),
        quic_owner: None,
        evidence: None,
    });
    routes.rows.insert((0, 0), ready);
    let (_open_release, opening_release) = tokio::sync::oneshot::channel();
    let mut opening = row(&routes, b.clone());
    opening.opening = Some(Box::pin(CountedOpening {
        polls: Arc::new(AtomicUsize::new(0)),
        drops: Arc::new(AtomicUsize::new(0)),
        release: opening_release,
    }));
    routes.rows.insert((1, 0), opening);
    assert!(
        routes
            .start_write(
                &a,
                OwnedRouteWrite::Control {
                    frame: Frame::Pong { nonce: 44 },
                    deadline: Instant::now() + Duration::from_secs(1)
                }
            )
            .is_ok()
    );
    let mut waiting = Box::pin(routes.next_event());
    assert!(futures::poll!(&mut waiting).is_pending());
    drop(waiting);
    input.send(Ok(Frame::Pong { nonce: 45 })).await.unwrap();
    assert!(matches!(
        routes.next_event().await,
        OwnedRouteEvent::Frame {
            frame: Ok(ReceivedPathFrame::Frame(Frame::Pong { nonce: 45 })),
            ..
        }
    ));
    assert!(
        routes.rows[&(0, 0)].writing.is_some(),
        "receive cannot cancel retained writer"
    );
    assert!(
        routes.rows[&(1, 0)].opening.is_some(),
        "receive cannot restart sibling establishment"
    );
    write_release.send(()).unwrap();
    assert!(matches!(
        routes.next_event().await,
        OwnedRouteEvent::WriteFinished { result: Ok(()), .. }
    ));
    assert_eq!(writer_drops.load(Ordering::Acquire), 0);
    routes.retire_all();
    assert_eq!(writer_drops.load(Ordering::Acquire), 1);
}

#[tokio::test]
async fn old_slot_token_cannot_retire_or_write_same_key_replacement() {
    let mut routes = routes();
    let key = RelayPathKey {
        underlay: UnderlayProtocol::Tcp,
        index: 0,
    };
    let old = token(&routes, key);
    routes.rows.insert((0, 0), row(&routes, old.clone()));
    assert!(routes.retire(&old));
    let replacement = token(&routes, key);
    routes
        .rows
        .insert((0, 0), row(&routes, replacement.clone()));
    assert!(!routes.is_current(&old));
    assert!(!routes.retire(&old));
    assert!(routes.is_current(&replacement));
    let work = OwnedRouteWrite::Control {
        frame: Frame::Pong { nonce: 46 },
        deadline: Instant::now() + Duration::from_secs(1),
    };
    assert!(matches!(
        routes.start_write(&old, work),
        Err(StartOwnedRouteWriteError::Retired(_))
    ));
    assert!(routes.is_current(&replacement));
    routes.retire_all();
    assert!(old.is_retired() && replacement.is_retired());
    assert!(routes.rows.is_empty());
}

#[tokio::test]
async fn one_unconstrained_noop_poll_visits_each_open_at_most_once() {
    let mut routes = routes();
    let polls = Arc::new(AtomicUsize::new(0));
    let drops = Arc::new(AtomicUsize::new(0));
    let mut releases = Vec::new();
    for (position, key) in [
        (
            (0, 0),
            RelayPathKey {
                underlay: UnderlayProtocol::Tcp,
                index: 0,
            },
        ),
        (
            (1, 0),
            RelayPathKey {
                underlay: UnderlayProtocol::Udp,
                index: 0,
            },
        ),
    ] {
        let (release, released) = tokio::sync::oneshot::channel();
        releases.push(release);
        let mut opening = row(&routes, token(&routes, key));
        opening.opening = Some(Box::pin(CountedOpening {
            polls: polls.clone(),
            drops: drops.clone(),
            release: released,
        }));
        routes.rows.insert(position, opening);
    }
    let mut cx = Context::from_waker(futures::task::noop_waker_ref());
    let domain = routes.context.execution_domain();
    assert!(
        domain
            .with_exclusive(|| routes.poll_event_owned(&mut cx))
            .is_pending()
    );
    assert_eq!(polls.load(Ordering::Acquire), 2);
    assert_eq!(drops.load(Ordering::Acquire), 0);
    routes.retire_all();
    assert_eq!(
        drops.load(Ordering::Acquire),
        2,
        "logical retirement synchronously destroys exact openings"
    );
    drop(releases);
}

#[tokio::test]
async fn retired_started_job_drops_native_owner_before_product_payload_charge() {
    let mut routes = routes();
    let a = token(
        &routes,
        RelayPathKey {
            underlay: UnderlayProtocol::Tcp,
            index: 0,
        },
    );
    let budget = super::super::owned_payload::DatagramPayloadBudget::new(crate::mux::MuxLimits {
        max_datagram_queue_bytes: 64,
        max_streams: 1,
        ..crate::mux::MuxLimits::default()
    });
    let custody = budget
        .try_acquire(DatagramFlowId(10), crate::protocol::DatagramId(11), 64)
        .unwrap();
    let observed = Arc::new(AtomicBool::new(false));
    let dropped = Arc::new(AtomicUsize::new(0));
    let (_release, released) = tokio::sync::oneshot::channel();
    let mut ready = row(&routes, a.clone());
    ready.source = Some(OwnedRouteSource {
        token: a.clone(),
        instance: CarrierPathInstanceId::from_raw(13),
        tcp_attachment_id: Some(14),
        quic_owner: None,
        evidence: None,
    });
    ready.writer = Some(NativeWriter {
        native: NativeWriterKind::Test {
            release: Some(released),
            dropped: dropped.clone(),
            custody_at_drop: Some((Arc::downgrade(&custody), observed.clone())),
        },
        opened_flow: true,
        evidence: None,
    });
    routes.rows.insert((0, 0), ready);
    let deadline = Instant::now() + Duration::from_secs(1);
    let send = DatagramPathSend {
        target: routes.target.clone(),
        flow_id: DatagramFlowId(10),
        datagram_id: crate::protocol::DatagramId(11),
        payload: bytes::Bytes::from(vec![0; 64]),
        setup_deadline: deadline,
        product_deadline: deadline,
        has_unattempted_alternative: false,
        allow_rtt_sample: true,
    };
    assert!(
        routes
            .start_write(
                &a,
                OwnedRouteWrite::Payload {
                    send,
                    custody: custody.clone()
                }
            )
            .is_ok()
    );
    let mut waiting = Box::pin(routes.next_event());
    assert!(futures::poll!(&mut waiting).is_pending());
    drop(waiting);
    drop(custody); // Product expiry/ACK removes the map holder while native waits.
    assert!(
        budget
            .try_acquire(DatagramFlowId(10), crate::protocol::DatagramId(12), 1)
            .is_none()
    );
    assert!(routes.retire(&a));
    assert_eq!(dropped.load(Ordering::Acquire), 1);
    assert!(
        observed.load(Ordering::Acquire),
        "native writer destructor precedes Product charge refund"
    );
    assert!(
        budget
            .try_acquire(DatagramFlowId(10), crate::protocol::DatagramId(12), 64)
            .is_some()
    );
}

#[tokio::test]
async fn owned_route_zero_budget_does_not_poll_pending_native_child_and_rearms_real_wake() {
    let mut routes = routes();
    let key = RelayPathKey {
        underlay: UnderlayProtocol::Tcp,
        index: 0,
    };
    let polls = Arc::new(AtomicUsize::new(0));
    let (_release, released) = tokio::sync::oneshot::channel();
    let mut opening = row(&routes, token(&routes, key));
    opening.opening = Some(Box::pin(CountedOpening {
        polls: polls.clone(),
        drops: Arc::new(AtomicUsize::new(0)),
        release: released,
    }));
    routes.rows.insert((0, 0), opening);
    let mut exhausted_turn = false;
    std::future::poll_fn(|cx| {
        if !exhausted_turn {
            while let Poll::Ready(budget) = tokio::task::coop::poll_proceed(cx) {
                budget.made_progress();
            }
            let domain = routes.context.execution_domain();
            assert!(
                domain
                    .with_exclusive(|| routes.poll_event_owned(cx))
                    .is_pending()
            );
            assert_eq!(
                polls.load(Ordering::Acquire),
                0,
                "zero budget must not enter arbitrary native future"
            );
            exhausted_turn = true;
            return Poll::Pending;
        }
        let domain = routes.context.execution_domain();
        assert!(
            domain
                .with_exclusive(|| routes.poll_event_owned(cx))
                .is_pending()
        );
        assert_eq!(
            polls.load(Ordering::Acquire),
            1,
            "actual task wake resumes the retained child"
        );
        Poll::Ready(())
    })
    .await;
}

#[tokio::test]
async fn pending_open_polls_spend_coop_and_resume_after_previous_row() {
    let mut routes = routes();
    let mut counts = Vec::new();
    let mut releases = Vec::new();
    for (position, key) in [
        (
            (0, 0),
            RelayPathKey {
                underlay: UnderlayProtocol::Tcp,
                index: 0,
            },
        ),
        (
            (1, 0),
            RelayPathKey {
                underlay: UnderlayProtocol::Udp,
                index: 0,
            },
        ),
    ] {
        let polls = Arc::new(AtomicUsize::new(0));
        let (release, released) = tokio::sync::oneshot::channel();
        releases.push(release);
        let mut opening = row(&routes, token(&routes, key));
        opening.opening = Some(Box::pin(CountedOpening {
            polls: polls.clone(),
            drops: Arc::new(AtomicUsize::new(0)),
            release: released,
        }));
        routes.rows.insert(position, opening);
        counts.push(polls);
    }
    let mut first = true;
    std::future::poll_fn(|cx| {
        if first {
            // Leave exactly one available cooperative unit without assuming
            // Tokio's implementation-specific initial numeric budget.
            loop {
                let guard = match tokio::task::coop::poll_proceed(cx) {
                    Poll::Ready(guard) => guard,
                    Poll::Pending => panic!("prior iteration leaves the last unit"),
                };
                if !tokio::task::coop::has_budget_remaining() {
                    drop(guard);
                    break;
                }
                guard.made_progress();
            }
            let domain = routes.context.execution_domain();
            assert!(
                domain
                    .with_exclusive(|| routes.poll_event_owned(cx))
                    .is_pending()
            );
            assert_eq!(
                counts[0].load(Ordering::Acquire),
                0,
                "metadata selection consumes the final unit before entering a native child"
            );
            assert_eq!(counts[1].load(Ordering::Acquire), 0);
            assert_eq!(routes.cursor, Some((0, 0)));
            first = false;
            return Poll::Pending;
        }
        let domain = routes.context.execution_domain();
        assert!(
            domain
                .with_exclusive(|| routes.poll_event_owned(cx))
                .is_pending()
        );
        assert_eq!(
            counts[1].load(Ordering::Acquire),
            1,
            "the blocked suffix gets first service on next turn"
        );
        Poll::Ready(())
    })
    .await;
    drop(releases);
}

#[tokio::test]
async fn failed_protected_writer_settlement_destroys_native_before_refund_and_never_reuses_slot() {
    let mut routes = routes();
    let a = token(
        &routes,
        RelayPathKey {
            underlay: UnderlayProtocol::Tcp,
            index: 0,
        },
    );
    let budget = super::super::owned_payload::DatagramPayloadBudget::new(crate::mux::MuxLimits {
        max_datagram_queue_bytes: 64,
        max_streams: 1,
        ..crate::mux::MuxLimits::default()
    });
    let custody = budget
        .try_acquire(DatagramFlowId(10), crate::protocol::DatagramId(11), 64)
        .unwrap();
    let observed = Arc::new(AtomicBool::new(false));
    let dropped = Arc::new(AtomicUsize::new(0));
    let mut pending = row(&routes, a.clone());
    pending.source = Some(OwnedRouteSource {
        token: a.clone(),
        instance: CarrierPathInstanceId::from_raw(81),
        tcp_attachment_id: Some(82),
        quic_owner: None,
        evidence: None,
    });
    let writer = NativeWriter {
        native: NativeWriterKind::Test {
            release: None,
            dropped: dropped.clone(),
            custody_at_drop: Some((Arc::downgrade(&custody), observed.clone())),
        },
        opened_flow: false,
        evidence: None,
    };
    pending.write_custody = Some(custody);
    pending.write_kind = Some(OwnedWriteKind::Payload(crate::protocol::DatagramId(11)));
    // The real QUIC adapter marks reuse false before its protected OPEN/control
    // await. This controlled result isolates owner settlement/drop ordering.
    pending.writing = Some(PendingRouteWrite::Future(Box::pin(async move {
        (writer, Err(DatagramPathSendError::Timeout), false)
    })));
    routes.rows.insert((0, 0), pending);
    assert!(matches!(
        routes.next_event().await,
        OwnedRouteEvent::WriteFinished {
            writer_retired: true,
            result: Err(DatagramPathSendError::Timeout),
            ..
        }
    ));
    assert_eq!(dropped.load(Ordering::Acquire), 1);
    assert!(observed.load(Ordering::Acquire));
    assert!(
        budget
            .try_acquire(DatagramFlowId(10), crate::protocol::DatagramId(12), 64)
            .is_some()
    );
    assert!(routes.rows[&(0, 0)].writer.is_none());
    assert!(matches!(
        routes.start_write(
            &a,
            OwnedRouteWrite::Control {
                frame: Frame::Pong { nonce: 1 },
                deadline: Instant::now() + Duration::from_secs(1)
            }
        ),
        Err(StartOwnedRouteWriteError::Retired(_))
    ));
    assert!(
        routes.retire(&a),
        "exact source remains available for parent settlement before row retirement"
    );
}

struct ForwardWake {
    parent: std::task::Waker,
    wakes: Arc<AtomicUsize>,
}
impl std::task::Wake for ForwardWake {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }
    fn wake_by_ref(self: &Arc<Self>) {
        self.wakes.fetch_add(1, Ordering::Relaxed);
        self.parent.wake_by_ref();
    }
}

#[tokio::test]
async fn thousand_idle_routes_settlement_writer_and_reader_reach_quiescence() {
    let mut routes = routes();
    let settlements = Arc::new(AtomicUsize::new(0));
    let writers = Arc::new(AtomicUsize::new(0));
    let readers = Arc::new(AtomicUsize::new(0));
    // Synthetic rows exercise the owner scheduler at 1024 configured positions;
    // they do not claim 1024 live native carrier handshakes.
    for index in 0..1024 {
        let key = RelayPathKey {
            underlay: UnderlayProtocol::Tcp,
            index,
        };
        let mut entry = row(&routes, token(&routes, key));
        let count = settlements.clone();
        entry.settling = Some(Box::pin(std::future::poll_fn(move |_| {
            count.fetch_add(1, Ordering::Relaxed);
            Poll::Pending
        })));
        let count = writers.clone();
        entry.writing = Some(PendingRouteWrite::Future(Box::pin(std::future::poll_fn(
            move |_| {
                count.fetch_add(1, Ordering::Relaxed);
                Poll::Pending
            },
        ))));
        entry.reader = Some(NativeReader::TestIdle(readers.clone()));
        routes.rows.insert((0, index), entry);
    }
    let outer = Arc::new(AtomicUsize::new(0));
    let observed = outer.clone();
    let (quiet, quiescent) = tokio::sync::oneshot::channel();
    let worker = tokio::spawn(async move {
        let mut quiet = Some(quiet);
        std::future::poll_fn(|cx| {
            outer.fetch_add(1, Ordering::Relaxed);
            let wakes = Arc::new(AtomicUsize::new(0));
            let waker = std::task::Waker::from(Arc::new(ForwardWake {
                parent: cx.waker().clone(),
                wakes: wakes.clone(),
            }));
            let mut child = Context::from_waker(&waker);
            assert!(routes.poll_event_owned(&mut child).is_pending());
            if routes.scan.is_none() && routes.ready.len() == 0 {
                assert!(settlements.load(Ordering::Relaxed) >= 1024);
                assert!(writers.load(Ordering::Relaxed) >= 1024);
                assert!(readers.load(Ordering::Relaxed) >= 1024);
                assert_eq!(
                    wakes.load(Ordering::Relaxed),
                    0,
                    "final idle poll cannot self-schedule another inventory pass"
                );
                if let Some(quiet) = quiet.take() {
                    let _ = quiet.send(());
                }
            }
            Poll::<()>::Pending
        })
        .await;
    });
    tokio::time::timeout(Duration::from_secs(1), quiescent)
        .await
        .unwrap()
        .unwrap();
    // Drain a possible already scheduled cooperative wake, then prove this
    // task stays asleep while the runtime itself continues making progress.
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
    let at_rest = observed.load(Ordering::Relaxed);
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
    assert_eq!(observed.load(Ordering::Relaxed), at_rest);
    worker.abort();
    let _ = worker.await;
}

#[tokio::test]
async fn earlier_route_wake_during_unfinished_pass_is_retained() {
    let mut routes = routes();
    let first_ready = Arc::new(AtomicBool::new(false));
    let saved = Arc::new(std::sync::Mutex::new(None::<std::task::Waker>));
    for index in 0..1024 {
        let key = RelayPathKey {
            underlay: UnderlayProtocol::Tcp,
            index,
        };
        let mut entry = row(&routes, token(&routes, key));
        let ready = first_ready.clone();
        let saved = saved.clone();
        entry.opening = Some(Box::pin(std::future::poll_fn(move |cx| {
            if index == 0 {
                if ready.load(Ordering::Acquire) {
                    return Poll::Ready(Err(RuntimeError::PathOpenTimedOut));
                }
                *saved.lock().unwrap() = Some(cx.waker().clone());
            } else if index == 500 && !ready.swap(true, Ordering::AcqRel) {
                saved.lock().unwrap().as_ref().unwrap().wake_by_ref();
            }
            Poll::Pending
        })));
        routes.rows.insert((0, index), entry);
    }
    let event = tokio::time::timeout(Duration::from_secs(1), routes.next_event())
        .await
        .unwrap();
    assert!(matches!(event,OwnedRouteEvent::OpenFailed {token,..} if token.key.index==0));
}

#[tokio::test]
async fn route_wake_during_poll_is_coalesced_and_retired_waker_is_inert() {
    let mut routes = routes();
    let key = RelayPathKey {
        underlay: UnderlayProtocol::Tcp,
        index: 0,
    };
    let old = token(&routes, key);
    let saved = Arc::new(std::sync::Mutex::new(None::<std::task::Waker>));
    let keep = saved.clone();
    let mut first = true;
    let mut entry = row(&routes, old.clone());
    entry.opening = Some(Box::pin(std::future::poll_fn(move |cx| {
        *keep.lock().unwrap() = Some(cx.waker().clone());
        if first {
            first = false;
            cx.waker().wake_by_ref();
            cx.waker().wake_by_ref();
            Poll::Pending
        } else {
            Poll::Ready(Err(RuntimeError::PathOpenTimedOut))
        }
    })));
    routes.rows.insert((0, 0), entry);
    assert!(matches!(
        routes.next_event().await,
        OwnedRouteEvent::OpenFailed { .. }
    ));
    assert!(routes.ready.len() <= 1);
    assert!(routes.retire(&old));
    let stale = saved.lock().unwrap().take().unwrap();
    for _ in 0..1024 {
        stale.wake_by_ref();
    }
    assert!(
        routes.ready.len() == 0,
        "stale callback cannot recreate queue custody after synchronous retirement"
    );
    let replacement = token(&routes, key);
    let mut entry = row(&routes, replacement.clone());
    entry.reader = Some(NativeReader::TestIdle(Arc::new(AtomicUsize::new(0))));
    routes.rows.insert((0, 0), entry);
    stale.wake_by_ref();
    assert_eq!(routes.ready.len(), 1);
    assert!(routes.ready.contains(&routes.rows[&(0, 0)].ready));
}

#[tokio::test]
async fn reader_unpause_visits_original_suffix_when_new_rows_arrive_ahead_of_cursor() {
    use std::collections::BTreeSet;
    let mut routes = routes();
    routes.set_reply_slot_busy(true);
    let mut senders = Vec::new();
    // Synthetic configured positions isolate ordered membership mutation. Each
    // native reader owns an actual bounded mailbox with already-decoded input;
    // its busy writer is a retained Pending operation, never polled inline.
    let insert =
        |routes: &mut OwnedDatagramRoutes,
         index: usize,
         senders: &mut Vec<tokio::sync::mpsc::Sender<Result<Frame, RuntimeError>>>| {
            let key = RelayPathKey {
                underlay: UnderlayProtocol::Tcp,
                index,
            };
            let token = token(routes, key);
            let (tx, rx) = tokio::sync::mpsc::channel(1);
            tx.try_send(Ok(Frame::Pong {
                nonce: index as u64,
            }))
            .unwrap();
            let mut entry = row(routes, token.clone());
            entry.source = Some(OwnedRouteSource {
                token,
                instance: CarrierPathInstanceId::from_raw(index as u64 + 800),
                tcp_attachment_id: Some(index as u64 + 800),
                quic_owner: None,
                evidence: None,
            });
            entry.reader = Some(NativeReader::Test(rx));
            entry.writing = Some(PendingRouteWrite::Future(Box::pin(std::future::pending())));
            routes.reset_scan();
            routes.rows.insert((0, index), entry);
            senders.push(tx);
        };
    for index in [0, 3, 4] {
        insert(&mut routes, index, &mut senders);
    }
    tokio::task::unconstrained(std::future::poll_fn(|cx| {
        assert!(routes.poll_event_owned(cx).is_pending());
        assert_eq!(routes.ready.len(), 0);
        Poll::Ready(())
    }))
    .await;
    routes.set_reply_slot_busy(false);
    let mut first = true;
    let mut observed = BTreeSet::new();
    std::future::poll_fn(|cx| {
        if first {
            // Exactly one unit starts the unpause walk at old row0; native
            // polling is continued on a fresh runtime turn.
            loop {
                let budget = match tokio::task::coop::poll_proceed(cx) {
                    Poll::Ready(b) => b,
                    Poll::Pending => panic!("preserved final unit"),
                };
                if !tokio::task::coop::has_budget_remaining() {
                    drop(budget);
                    break;
                }
                budget.made_progress();
            }
            assert!(routes.poll_event_owned(cx).is_pending());
            assert!(routes.resume_readers.is_some());
            // Like independent demand during a cancelled borrowing next_event:
            // these new members self-enqueue, but must not consume the original
            // paused suffix's only unpause visit.
            insert(&mut routes, 1, &mut senders);
            insert(&mut routes, 2, &mut senders);
            first = false;
            return Poll::Pending;
        }
        loop {
            match routes.poll_event_owned(cx) {
                Poll::Ready(OwnedRouteEvent::Frame {
                    frame: Ok(ReceivedPathFrame::Frame(Frame::Pong { nonce })),
                    ..
                }) => {
                    observed.insert(nonce);
                }
                Poll::Ready(_) => panic!("only retained mailbox PONG fixtures"),
                Poll::Pending => break,
            }
        }
        assert_eq!(
            observed,
            BTreeSet::from([0, 1, 2, 3, 4]),
            "initial-length walk cannot strand original paused readers3/4 behind inserted1/2"
        );
        Poll::Ready(())
    })
    .await;
}
