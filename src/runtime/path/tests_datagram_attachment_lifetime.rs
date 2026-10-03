use super::*;
use crate::runtime::ready_queue::{ReadyKey, ReadyQueue};
use std::sync::atomic::AtomicUsize;
use std::task::{Wake, Waker};

#[test]
fn attachment_retirement_registration_is_exact_and_single_owner() {
    let owner = owner();
    let registration = registration(&owner, UnderlayProtocol::Tcp, 1);
    let flow = flow(&owner, &registration);
    let (route, attachment, _incoming) = route(&owner, &registration, &flow);
    let queue = Arc::new(ReadyQueue::default());
    let member = queue.insert(7_u64);
    let other = queue.insert(8_u64);
    assert_eq!(route.register_retirement(&member), Ok(()));
    assert_eq!(
        route.register_retirement(&member),
        Err(ServerDatagramRetirementRegistrationError::AlreadyRegistered)
    );
    assert_eq!(
        route.register_retirement(&other),
        Err(ServerDatagramRetirementRegistrationError::AlreadyRegistered)
    );
    assert_eq!(
        Arc::strong_count(&attachment),
        1,
        "registration retains no strong marker"
    );
    assert!(!route.attachment_retired());
    assert!(member.matches(&queue.pop().unwrap()));
    assert!(other.matches(&queue.pop().unwrap()));
    drop(attachment);
    assert!(route.attachment_retired());
    assert!(
        member.matches(&queue.pop().unwrap()),
        "second registration did not replace owner"
    );
    assert!(queue.pop().is_none());
    assert_eq!(
        route.register_retirement(&other),
        Err(ServerDatagramRetirementRegistrationError::Retired)
    );
}

#[test]
fn attachment_ended_before_registration_cannot_install_a_wake() {
    let owner = owner();
    let registration = registration(&owner, UnderlayProtocol::Tcp, 1);
    let flow = flow(&owner, &registration);
    let (route, attachment, _incoming) = route(&owner, &registration, &flow);
    let queue = Arc::new(ReadyQueue::default());
    let member = queue.insert(1_u64);
    assert!(member.matches(&queue.pop().unwrap()));
    drop(attachment);
    assert_eq!(
        route.register_retirement(&member),
        Err(ServerDatagramRetirementRegistrationError::Retired)
    );
    assert!(route.attachment_retired());
    assert!(queue.pop().is_none());
}

#[test]
fn retirement_before_first_poll_coalesces_and_selected_initial_key_republishes() {
    for select_initial in [false, true] {
        let owner = owner();
        let registration = registration(&owner, UnderlayProtocol::Tcp, 1);
        let flow = flow(&owner, &registration);
        let (route, attachment, _incoming) = route(&owner, &registration, &flow);
        let queue = Arc::new(ReadyQueue::default());
        let member = queue.insert(7_u64);
        route.register_retirement(&member).unwrap();
        let selected = select_initial.then(|| queue.pop().unwrap());
        drop(attachment); // No parent waker/poll was registered.
        assert!(route.attachment_retired());
        let terminal = queue
            .pop()
            .expect("terminal metadata survives first owner poll");
        assert!(member.matches(&terminal));
        if let Some(selected) = selected {
            assert!(
                Arc::ptr_eq(&selected, &terminal),
                "same exact key republishes after selection"
            );
        }
        assert!(
            queue.pop().is_none(),
            "initial/terminal publications coalesce while queued"
        );
    }
}

#[test]
fn cancelled_membership_and_stale_numeric_key_cannot_wake_replacement() {
    let owner = owner();
    let registration = registration(&owner, UnderlayProtocol::Tcp, 1);
    let flow = flow(&owner, &registration);
    let (route, attachment, _incoming) = route(&owner, &registration, &flow);
    let queue = Arc::new(ReadyQueue::default());
    let old = queue.insert(7_u64);
    route.register_retirement(&old).unwrap();
    let selected = queue.pop().unwrap();
    let stale = Waker::from(old.handle().clone());
    drop(old);
    let replacement = queue.insert(7_u64);
    assert!(!replacement.matches(&selected));
    assert!(replacement.matches(&queue.pop().unwrap()));
    drop(attachment);
    stale.wake_by_ref();
    selected.schedule();
    assert!(route.attachment_retired());
    assert!(
        queue.pop().is_none(),
        "terminal old key cannot recreate or wake replacement membership"
    );
    replacement.schedule();
    assert!(replacement.matches(&queue.pop().unwrap()));
}

#[test]
fn same_carrier_aliases_publish_independent_last_strong_retirements() {
    let owner = owner();
    let registration = registration(&owner, UnderlayProtocol::Tcp, 1);
    let flow = flow(&owner, &registration);
    let (a, attachment_a, _incoming_a) = route(&owner, &registration, &flow);
    let (b, attachment_b, _incoming_b) = route(&owner, &registration, &flow);
    assert_eq!(a.identity(), b.identity());
    assert_ne!(a.attachment_key(), b.attachment_key());
    let queue = Arc::new(ReadyQueue::default());
    let member_a = queue.insert(1_u64);
    let member_b = queue.insert(2_u64);
    a.register_retirement(&member_a).unwrap();
    b.register_retirement(&member_b).unwrap();
    queue.pop().unwrap();
    queue.pop().unwrap();
    let last_a = attachment_a.clone();
    drop(attachment_a);
    assert!(!a.attachment_retired());
    assert!(
        queue.pop().is_none(),
        "only the last strong owner is terminal"
    );
    drop(last_a);
    assert!(a.attachment_retired());
    assert!(!b.attachment_retired());
    assert!(member_a.matches(&queue.pop().unwrap()));
    assert!(queue.pop().is_none());
    drop(attachment_b);
    assert!(member_b.matches(&queue.pop().unwrap()));
}

struct ObserveTerminal {
    attachment: Weak<ServerDatagramAttachmentLifetime>,
    queue: Weak<ReadyQueue<u64>>,
    expected: Weak<ReadyKey<u64>>,
    wakes: AtomicUsize,
}

impl Wake for ObserveTerminal {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }
    fn wake_by_ref(self: &Arc<Self>) {
        assert!(
            self.attachment.upgrade().is_none(),
            "wake follows exact strong-zero state"
        );
        // Reentering metadata pop proves the parent callback is outside the
        // ReadyQueue mutex. It deliberately never reenters a carrier/apply lock.
        let queue = self.queue.upgrade().unwrap();
        let selected = queue
            .pop()
            .expect("retirement already queued before parent wake");
        assert!(Arc::ptr_eq(&selected, &self.expected.upgrade().unwrap()));
        self.wakes.fetch_add(1, Ordering::Relaxed);
    }
}

#[test]
fn actual_commit_temporary_upgrade_publishes_after_last_strong_under_apply_fence() {
    let owner = owner();
    let registration = registration(&owner, UnderlayProtocol::Tcp, 1);
    let flow = flow(&owner, &registration);
    let (route, attachment, mut incoming) = route(&owner, &registration, &flow);
    let queue = Arc::new(ReadyQueue::default());
    let member = queue.insert(1_u64);
    route.register_retirement(&member).unwrap();
    queue.pop().unwrap();
    let observer = Arc::new(ObserveTerminal {
        attachment: Arc::downgrade(&attachment),
        queue: Arc::downgrade(&queue),
        expected: Arc::downgrade(member.handle()),
        wakes: AtomicUsize::new(0),
    });
    queue.register(&Waker::from(observer.clone()));
    let deadline = Instant::now() + Duration::from_secs(1);
    let reservation = route
        .observe()
        .unwrap()
        .try_reserve_response(
            DatagramId(9),
            Bytes::from_static(b"committed-before-retirement"),
            deadline,
        )
        .unwrap();
    let mut receipt = None;
    let result = reservation
        .commit_with(&flow, || {
            drop(attachment);
            assert!(
                !route.attachment_retired(),
                "actual publication fence holds the last strong owner"
            );
            assert_eq!(observer.wakes.load(Ordering::Relaxed), 0);
            let (guard, exact_receipt) =
                ServerDatagramWriteGuard::new(Arc::new(tokio::sync::Notify::new()));
            receipt = Some(exact_receipt);
            Ok::<_, ()>(guard)
        })
        .unwrap();
    assert_eq!(result, Ok(()));
    assert!(route.attachment_retired());
    assert_eq!(observer.wakes.load(Ordering::Relaxed), 1);
    assert!(
        queue.pop().is_none(),
        "observer consumed the sole terminal publication"
    );
    assert!(matches!(
        route.observe(),
        Err(ServerDatagramRouteRefusal::Retired)
    ));
    let command = try_recv_reliable_path_command(&mut incoming)
        .expect("already-fenced command remains committed");
    let pending = reliable_path_command_pending_bytes(&command);
    drop(receipt); // Explicit cache cancellation of the still-queued writer.
    drop(command);
    incoming.release_pending_command_bytes(pending);
}

#[tokio::test]
async fn lifetime_and_stale_waker_retain_no_command_registration_or_native_parent() {
    struct NativeParent {
        _socket: std::net::UdpSocket,
    }
    #[allow(
        clippy::manual_noop_waker,
        reason = "the waker must retain a real native owner so its weak lifetime can be tested"
    )]
    impl Wake for NativeParent {
        fn wake(self: Arc<Self>) {}
    }
    let owner = owner();
    let registration = registration(&owner, UnderlayProtocol::Tcp, 1);
    let registration_weak = Arc::downgrade(&registration.inner);
    let flow = flow(&owner, &registration);
    let (route, attachment, mut incoming) = route(&owner, &registration, &flow);
    let queue = Arc::new(ReadyQueue::default());
    let queue_weak = Arc::downgrade(&queue);
    let member = queue.insert(1_u64);
    route.register_retirement(&member).unwrap();
    let stale = Waker::from(member.handle().clone());
    let native = Arc::new(NativeParent {
        _socket: std::net::UdpSocket::bind("127.0.0.1:0").unwrap(),
    });
    let native_weak = Arc::downgrade(&native);
    queue.register(&Waker::from(native.clone()));
    drop(native);
    assert!(
        native_weak.upgrade().is_some(),
        "positive control: parent waker owns the actual socket"
    );
    queue.close();
    drop(member);
    drop(queue);
    assert!(
        queue_weak.upgrade().is_none(),
        "marker/old waker own only a weak queue reference"
    );
    assert!(
        native_weak.upgrade().is_none(),
        "the actual parent socket was not retained by stale metadata"
    );
    drop(route);
    drop(flow);
    drop(registration);
    drop(owner);
    assert!(
        registration_weak.upgrade().is_none(),
        "live marker does not retain physical registration"
    );
    assert!(
        tokio::time::timeout(
            Duration::from_secs(1),
            crate::runtime::path::commands::recv_reliable_path_command(&mut incoming)
        )
        .await
        .unwrap()
        .is_none(),
        "live marker does not retain command senders"
    );
    drop(attachment);
    stale.wake_by_ref(); // Already-closed weak metadata is inert after resource release.
    assert!(queue_weak.upgrade().is_none());
    assert!(native_weak.upgrade().is_none());
}
