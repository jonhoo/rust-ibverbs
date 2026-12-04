//! Integration tests for the RDMA data path.
//!
//! Most tests self-loop a single queue pair (connected to its own endpoint), so they need only one
//! host and no peer, which makes the data path testable with Soft-RoCE (rxe).
//!
//! The tests require a real RDMA device, so they are `#[ignore]`d: plain `cargo test` skips them
//! (but still compile-checks them); `cargo test -- --ignored` runs them. They use the first
//! available device, or `IBVERBS_TEST_DEVICE` (e.g. `rxe0`) if set.

mod common;

use std::time::{Duration, Instant};

use common::{mr, open_test_device, poll_until, test_device};
use ibverbs::transport::{Connected, RawPacket, Rc, Uc, Ud};
use ibverbs::{
    AccessFlags, AddressHandleAttribute, CompletionQueue, Context, Error, EthMatch, FlowRule, Grh,
    InlineSlice, Ipv4Match, LinkLayer, MrAdvice, MrAdviseFlags, Payload, PortMatch, PortState,
    ProtectionDomain, QueuePair, QueuePairAttribute, QueuePairAttributeMask, QueuePairBuilder,
    QueuePairEndpoint, QueuePairState, RecvRequest, RnrTimer, SendOps, SendRequest, TransportType,
    WcFields,
};

/// A queue pair connected to itself, with the resources it uses.
struct Loopback<T: Connected> {
    qp: QueuePair<T>,
    cq: CompletionQueue,
    pd: ProtectionDomain,
}

/// Soft-RoCE's vendor ID (the kernel's `RXE_VENDOR_ID`).
const SOFT_ROCE_VENDOR_ID: u32 = 0xff_ffff;

/// The outcome of using an optional device feature (`what`). Soft-RoCE, the device CI runs on,
/// implements none of the optional features the tests use, so there the refusal is asserted and
/// `None` returned; any other device under test must support the feature. Either way, a test never
/// skips silently.
fn optional_feature<T>(ctx: &Context, what: &str, result: Result<T, Error>) -> Option<T> {
    let soft_roce = ctx
        .query_device()
        .expect("failed to query device")
        .vendor_id
        == SOFT_ROCE_VENDOR_ID;
    match (soft_roce, result) {
        (true, Err(Error::Unsupported { .. })) => None,
        (true, Ok(_)) => {
            panic!("Soft-RoCE now supports {what}; drop it from the expected refusals")
        }
        (false, Ok(value)) => Some(value),
        (_, Err(e)) => panic!("{what} failed: {e}"),
    }
}

/// The GID index the tests route from on port 1: the device's routable entry (its IPv4 RoCE v2
/// one on Soft-RoCE).
fn gid_index(ctx: &Context) -> u32 {
    ctx.routable_gid(1)
        .expect("failed to read the GID table")
        .expect("no GID on port 1")
        .gid_index
}

/// Configures generous queue/SGE limits, so the tests can post batches and multi-SGE lists, and
/// grants `access`.
fn generous<T: Connected>(access: AccessFlags) -> impl FnOnce(&mut QueuePairBuilder<T>) {
    move |builder| {
        builder
            .set_max_send_wr(16)
            .set_max_recv_wr(16)
            .set_max_send_sge(4)
            .set_max_recv_sge(4)
            .set_access_flags(access);
    }
}

/// Build a queue pair of the connected transport `T` on `pd` and `cq`, routed from `gid_index` and
/// otherwise configured by `configure`, and connect it to its own endpoint.
fn connect_self<T: Connected>(
    pd: &ProtectionDomain,
    cq: &CompletionQueue,
    gid_index: u32,
    configure: impl FnOnce(&mut QueuePairBuilder<T>),
) -> QueuePair<T> {
    let mut builder = pd.create_qp::<T>(cq, cq, 1);
    configure(builder.set_gid_index(gid_index));
    let prepared = builder.build().expect("failed to build queue pair");
    let endpoint = prepared.endpoint().expect("failed to read local endpoint");
    prepared
        .handshake(endpoint)
        .expect("failed to transition queue pair to RTS")
}

/// Build a UD queue pair on `pd` and `cq`, routed from `gid_index`, and activate it with `qkey`.
/// Returns it with its own endpoint, to address datagrams back to it.
fn activate_self(
    pd: &ProtectionDomain,
    cq: &CompletionQueue,
    gid_index: u32,
    qkey: u32,
) -> (QueuePair<Ud>, QueuePairEndpoint) {
    let prepared = pd
        .create_qp::<Ud>(cq, cq, 1)
        .set_gid_index(gid_index)
        .build()
        .expect("failed to build UD QP");
    let endpoint = prepared.endpoint().expect("failed to read endpoint");
    let qp = prepared.activate(qkey).expect("failed to activate UD QP");
    (qp, endpoint)
}

/// A self-connected queue pair of the connected transport `T` on fresh resources, with
/// [`generous`] limits and the given access grants.
fn loopback_of<T: Connected>(access: AccessFlags) -> Loopback<T> {
    let ctx = open_test_device();
    let cq = ctx
        .create_cq(64)
        .build()
        .expect("failed to create completion queue");
    let pd = ctx
        .alloc_pd()
        .expect("failed to allocate protection domain");
    let qp = connect_self(&pd, &cq, gid_index(&ctx), generous(access));
    Loopback { qp, cq, pd }
}

/// A reliable-connected self-loopback queue pair (the common case). Besides remote read/write, it
/// grants remote-atomic access, which the atomic loopback additionally requires (RC only).
fn loopback() -> Loopback<Rc> {
    loopback_of::<Rc>(AccessFlags::PERMISSIVE | AccessFlags::REMOTE_ATOMIC)
}

/// An owned snapshot of the completion fields the tests inspect (the borrowed `WorkCompletion`
/// cannot escape the poll, so `drain` copies out what it needs).
struct Completed {
    wr_id: u64,
    len: usize,
    imm_data: Option<u32>,
}

impl Completed {
    fn wr_id(&self) -> u64 {
        self.wr_id
    }
    fn len(&self) -> usize {
        self.len
    }
    fn imm_data(&self) -> Option<u32> {
        self.imm_data
    }
}

/// Poll until `n` completions arrive (asserting each succeeded) and return them. Panics after a few
/// seconds if they don't (loopback completes in microseconds).
fn drain(cq: &CompletionQueue, n: usize) -> Vec<Completed> {
    let mut observed = Vec::with_capacity(n);
    let arrived = poll_until(cq, |wc| {
        observed.push(Completed {
            wr_id: wc.wr_id(),
            len: wc.len(),
            imm_data: wc.imm_data(),
        });
        observed.len() >= n
    });
    assert!(
        arrived,
        "timed out waiting for completions: got {} of {n}",
        observed.len()
    );
    observed
}

/// Like [`drain`], but through the standard `ibv_poll_cq` batch path ([`CompletionQueue::poll_into`])
/// instead of the extended lazy-read path, so the tests cover both interfaces.
fn drain_into(cq: &CompletionQueue, n: usize) -> Vec<Completed> {
    let mut observed = Vec::with_capacity(n);
    let mut wc = vec![ibverbs::Completion::default(); n];
    let deadline = Instant::now() + Duration::from_secs(5);

    loop {
        for completion in cq.poll_into(&mut wc).expect("failed to poll CQ") {
            if let Err(e) = completion.ok() {
                panic!("work request {} failed: {e}", completion.wr_id());
            }
            observed.push(Completed {
                wr_id: completion.wr_id(),
                len: completion.len(),
                imm_data: completion.imm_data(),
            });
        }
        if observed.len() >= n {
            return observed;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for completions: got {} of {n}",
            observed.len()
        );
    }
}

/// The message a caught panic carries.
fn panic_message(payload: &Box<dyn std::any::Any + Send>) -> &str {
    payload
        .downcast_ref::<String>()
        .map(String::as_str)
        .or_else(|| payload.downcast_ref::<&str>().copied())
        .unwrap_or("")
}

/// Read the first 8 bytes of a buffer as a host-order `u64`.
fn first_u64(bytes: &[u8]) -> u64 {
    u64::from_ne_bytes(bytes[..8].try_into().unwrap())
}

/// Reading the GID table of the device exercises the control path.
#[test]
#[ignore = "requires an RDMA device; run with `cargo test -- --ignored`"]
fn gid_table() {
    let ctx = open_test_device();
    let gids = ctx.gid_table().expect("failed to read GID table");
    assert!(!gids.is_empty(), "expected at least one GID entry");
}

/// Two-sided SEND / RECV: a posted receive catches a send to the same queue pair.
#[test]
#[ignore = "requires an RDMA device; run with `cargo test -- --ignored`"]
fn send_recv() {
    let mut lb = loopback();

    let mut recv = mr(&lb.pd, 64);
    let mut send = mr(&lb.pd, 64);
    send.bytes_mut()[..5].copy_from_slice(b"hello");

    unsafe { lb.qp.post_recv([RecvRequest::new(1, &[recv.slice(..5)])]) }
        .expect("post_recv failed");
    let mut batch = unsafe { lb.qp.start_send() };
    batch.op().signaled().send(2, &[send.slice(..5)]);
    batch.submit().expect("send failed");

    let comps = drain(&lb.cq, 2);
    assert!(
        comps.iter().any(|wc| wc.wr_id() == 1),
        "missing recv completion"
    );
    assert!(
        comps.iter().any(|wc| wc.wr_id() == 2),
        "missing send completion"
    );
    assert_eq!(&recv.bytes_mut()[..5], b"hello");
}

/// Zero-byte SEND, RECV, and RDMA WRITE with empty slices (`&[]`) pass null pointers to the
/// provider and complete with zero transferred bytes.
#[test]
#[ignore = "requires an RDMA device; run with `cargo test -- --ignored`"]
fn zero_length_ops_with_empty_slices() {
    let mut lb = loopback();

    let remote_mr = lb
        .pd
        .allocate(64, AccessFlags::PERMISSIVE)
        .expect("failed to register remote MR");
    let remote = remote_mr.remote();

    let empty_sges: &[ibverbs::LocalMemorySlice] = &[];
    let empty_iov: &[std::io::IoSlice<'_>] = &[];
    unsafe {
        lb.qp.post_recv([
            RecvRequest::new(1, empty_sges),
            RecvRequest::new(2, empty_sges),
            RecvRequest::new(3, empty_sges),
        ])
    }
    .expect("post_recv with empty slice failed");

    let mut batch = unsafe { lb.qp.start_send() };
    batch.op().signaled().write(10, empty_sges, remote);
    batch.op().signaled().send(11, empty_sges);
    batch.op().signaled().send(12, Payload::Inline(&[]));
    batch
        .op()
        .signaled()
        .send(13, Payload::InlineList(empty_iov));
    batch.submit().expect("submit with empty payloads failed");

    let comps = drain(&lb.cq, 7);
    for id in [1, 2, 3] {
        let wc = comps
            .iter()
            .find(|c| c.wr_id() == id)
            .expect("missing recv completion");
        assert_eq!(wc.len(), 0);
    }
    for id in [10, 11, 12, 13] {
        assert!(
            comps.iter().any(|c| c.wr_id() == id),
            "missing send completion {id}"
        );
    }
}

/// The standard `ibv_poll_cq` batch path drains the same SEND / RECV completions as the extended
/// interface, reporting matching `wr_id`s and byte lengths.
#[test]
#[ignore = "requires an RDMA device; run with `cargo test -- --ignored`"]
fn send_recv_poll_into() {
    let mut lb = loopback();

    let mut recv = mr(&lb.pd, 64);
    let mut send = mr(&lb.pd, 64);
    send.bytes_mut()[..5].copy_from_slice(b"hello");

    unsafe { lb.qp.post_recv([RecvRequest::new(1, &[recv.slice(..5)])]) }
        .expect("post_recv failed");
    let mut batch = unsafe { lb.qp.start_send() };
    batch.op().signaled().send(2, &[send.slice(..5)]);
    batch.submit().expect("send failed");

    let comps = drain_into(&lb.cq, 2);
    assert!(
        comps.iter().any(|wc| wc.wr_id() == 1),
        "missing recv completion"
    );
    assert!(
        comps.iter().any(|wc| wc.wr_id() == 2),
        "missing send completion"
    );
    let recv_wc = comps
        .iter()
        .find(|wc| wc.wr_id() == 1)
        .expect("missing recv completion");
    assert_eq!(recv_wc.len(), 5, "received byte length mismatch");
    assert_eq!(&recv.bytes_mut()[..5], b"hello");
}

/// Polling into an empty completion queue returns an empty slice rather than blocking or erroring.
#[test]
#[ignore = "requires an RDMA device; run with `cargo test -- --ignored`"]
fn poll_into_empty_is_empty() {
    let lb = loopback();
    let mut wc = [ibverbs::Completion::default(); 8];
    let ready = lb.cq.poll_into(&mut wc).expect("failed to poll CQ");
    assert!(ready.is_empty(), "no completions were posted");
}

/// A larger transfer that spans multiple MTU-sized packets reports the right received byte length.
#[test]
#[ignore = "requires an RDMA device; run with `cargo test -- --ignored`"]
fn send_recv_large() {
    let mut lb = loopback();

    const LEN: usize = 4096;
    let recv = mr(&lb.pd, LEN);
    let mut send = mr(&lb.pd, LEN);
    for (i, b) in send.bytes_mut().iter_mut().enumerate() {
        *b = (i % 251) as u8;
    }

    unsafe { lb.qp.post_recv([RecvRequest::new(1, &[recv.slice(..)])]) }.expect("post_recv failed");
    let mut batch = unsafe { lb.qp.start_send() };
    batch.op().signaled().send(2, &[send.slice(..)]);
    batch.submit().expect("send failed");

    let comps = drain(&lb.cq, 2);
    let recv_wc = comps
        .iter()
        .find(|wc| wc.wr_id() == 1)
        .expect("missing recv completion");
    assert_eq!(recv_wc.len(), LEN, "received byte length mismatch");
    assert_eq!(recv.bytes(), send.bytes());
}

/// Scatter-gather: a send gathers two non-contiguous source slices of different lengths, and the
/// receive scatters the resulting contiguous message into two non-contiguous destination slices
/// split at a different point. Unequal lengths matter: a provider that sizes the message from the
/// first entry alone (Soft-RoCE before rdma-core 63.1) only gets equal ones right.
#[test]
#[ignore = "requires an RDMA device; run with `cargo test -- --ignored`"]
fn scatter_gather() {
    let mut lb = loopback();

    let mut send = mr(&lb.pd, 64);
    let mut recv = mr(&lb.pd, 64);
    send.bytes_mut()[0..3].copy_from_slice(b"AAA");
    send.bytes_mut()[16..21].copy_from_slice(b"BBBBB");

    unsafe {
        lb.qp
            .post_recv([RecvRequest::new(1, &[recv.slice(0..5), recv.slice(32..35)])])
    }
    .expect("post_recv failed");
    let mut batch = unsafe { lb.qp.start_send() };
    batch
        .op()
        .signaled()
        .send(2, &[send.slice(0..3), send.slice(16..21)]);
    batch.submit().expect("send failed");

    let comps = drain(&lb.cq, 2);
    let recv_wc = comps
        .iter()
        .find(|wc| wc.wr_id() == 1)
        .expect("missing recv completion");
    assert_eq!(recv_wc.len(), 8, "scattered byte length mismatch");
    // The 8-byte gathered message "AAABBBBB" is scattered into the two receive slices in order.
    assert_eq!(&recv.bytes_mut()[0..5], b"AAABB");
    assert_eq!(&recv.bytes_mut()[32..35], b"BBB");
}

/// One-sided RDMA WRITE: the initiator writes directly into a remote memory region.
#[test]
#[ignore = "requires an RDMA device; run with `cargo test -- --ignored`"]
fn rdma_write() {
    let mut lb = loopback();

    let mut src = mr(&lb.pd, 64);
    let mut dst = mr(&lb.pd, 64);
    src.bytes_mut()[..6].copy_from_slice(b"verbs!");

    let remote = dst.remote().slice(..6);
    let mut batch = unsafe { lb.qp.start_send() };
    batch.op().signaled().write(1, &[src.slice(..6)], remote);
    batch.submit().expect("write failed");

    let comps = drain(&lb.cq, 1);
    assert_eq!(comps[0].wr_id(), 1);
    assert_eq!(&dst.bytes_mut()[..6], b"verbs!");
}

/// RDMA WRITE with immediate: the write lands in remote memory and also consumes a receive work
/// request, whose completion carries the immediate value.
#[test]
#[ignore = "requires an RDMA device; run with `cargo test -- --ignored`"]
fn rdma_write_with_imm() {
    let mut lb = loopback();

    let mut src = mr(&lb.pd, 64);
    let mut dst = mr(&lb.pd, 64);
    let dummy = mr(&lb.pd, 64);
    src.bytes_mut()[..4].copy_from_slice(&[1, 2, 3, 4]);

    // A write-with-immediate consumes a receive work request on the target queue pair.
    unsafe { lb.qp.post_recv([RecvRequest::new(10, &[dummy.slice(..1)])]) }
        .expect("post_recv failed");

    let imm = 0xdead_beef_u32;
    let remote = dst.remote().slice(..4);
    let mut batch = unsafe { lb.qp.start_send() };
    batch
        .op()
        .signaled()
        .imm(imm)
        .write(11, &[src.slice(..4)], remote);
    batch.submit().expect("write failed");

    let comps = drain(&lb.cq, 2);
    assert_eq!(&dst.bytes_mut()[..4], &[1, 2, 3, 4]);
    let recv = comps
        .iter()
        .find(|wc| wc.wr_id() == 10)
        .expect("missing recv completion for write-with-imm");
    assert_eq!(recv.imm_data(), Some(imm), "immediate value not delivered");
}

/// One-sided RDMA READ: the initiator reads directly from a remote memory region.
#[test]
#[ignore = "requires an RDMA device; run with `cargo test -- --ignored`"]
fn rdma_read() {
    let mut lb = loopback();

    let mut remote_mr = mr(&lb.pd, 64);
    let mut local = mr(&lb.pd, 64);
    remote_mr.bytes_mut()[..8].copy_from_slice(&[9, 8, 7, 6, 5, 4, 3, 2]);

    let remote = remote_mr.remote().slice(..8);
    let mut batch = unsafe { lb.qp.start_send() };
    batch.op().signaled().read(1, &[local.slice(..8)], remote);
    batch.submit().expect("read failed");

    let comps = drain(&lb.cq, 1);
    assert_eq!(comps[0].wr_id(), 1);
    assert_eq!(&local.bytes_mut()[..8], &[9, 8, 7, 6, 5, 4, 3, 2]);
}

/// Batched posting: a single `post` call chains an (unsignaled) RDMA write followed by a signaled
/// send. Only the send is signaled, so the send queue yields exactly one completion.
#[test]
#[ignore = "requires an RDMA device; run with `cargo test -- --ignored`"]
fn batched_post() {
    let mut lb = loopback();

    let mut payload = mr(&lb.pd, 64);
    let mut dst = mr(&lb.pd, 64);
    let mut note = mr(&lb.pd, 64);
    let mut recv = mr(&lb.pd, 64);
    payload.bytes_mut()[..3].copy_from_slice(&[42, 43, 44]);
    note.bytes_mut()[..2].copy_from_slice(&[1, 2]);

    unsafe { lb.qp.post_recv([RecvRequest::new(100, &[recv.slice(..2)])]) }
        .expect("post_recv failed");

    let payload_sge = [payload.slice(..3)];
    let note_sge = [note.slice(..2)];
    let remote = dst.remote().slice(..3);
    {
        let mut batch = unsafe { lb.qp.start_send() };
        batch.op().write(101, &payload_sge, remote);
        batch.op().signaled().send(102, &note_sge);
        batch.submit()
    }
    .expect("batched post failed");

    // The receive completion for the send plus the single signaled send completion, and nothing
    // for the unsignaled write.
    let comps = drain(&lb.cq, 2);
    let mut rest = lb.cq.poll().expect("failed to poll the completion queue");
    assert!(
        rest.next().is_none(),
        "the unsignaled write produced a completion"
    );
    drop(rest);
    assert!(
        comps.iter().any(|wc| wc.wr_id() == 100),
        "missing recv completion"
    );
    assert!(
        comps.iter().any(|wc| wc.wr_id() == 102),
        "missing send completion"
    );
    assert_eq!(&dst.bytes_mut()[..3], &[42, 43, 44]);
    assert_eq!(&recv.bytes_mut()[..2], &[1, 2]);
}

/// Many outstanding work requests complete: post a batch of receives and sends, then confirm every
/// one produces a completion.
#[test]
#[ignore = "requires an RDMA device; run with `cargo test -- --ignored`"]
fn multiple_outstanding() {
    let mut lb = loopback();

    const N: u64 = 8;
    // Keep the memory regions alive until their work requests complete.
    let mut recv_mrs = Vec::new();
    for i in 0..N {
        let mr = mr(&lb.pd, 8);
        unsafe {
            lb.qp
                .post_recv([RecvRequest::new(1000 + i, &[mr.slice(..8)])])
        }
        .expect("post_recv failed");
        recv_mrs.push(mr);
    }
    let mut send_mrs = Vec::new();
    for i in 0..N {
        let mut mr = mr(&lb.pd, 8);
        mr.bytes_mut()[0] = i as u8;
        let mut batch = unsafe { lb.qp.start_send() };
        batch.op().signaled().send(i, &[mr.slice(..8)]);
        batch.submit().expect("send failed");
        send_mrs.push(mr);
    }

    let comps = drain(&lb.cq, (2 * N) as usize);
    for i in 0..N {
        assert!(
            comps.iter().any(|wc| wc.wr_id() == i),
            "missing send completion {i}"
        );
        assert!(
            comps.iter().any(|wc| wc.wr_id() == 1000 + i),
            "missing recv completion {i}"
        );
    }
}

/// Blocking on a completion channel (`CompletionChannel::wait_event`) delivers completions without
/// busy-polling: arm the queue, drain it, and only then block on the channel.
#[test]
#[ignore = "requires an RDMA device; run with `cargo test -- --ignored`"]
fn wait_for_completion() {
    const CQ_CONTEXT: u64 = 7;

    let ctx = open_test_device();
    let channel = ctx
        .create_comp_channel()
        .expect("failed to create completion channel");
    let cq = ctx
        .create_cq(64)
        .set_comp_channel(&channel)
        .set_user_data(CQ_CONTEXT)
        .build()
        .expect("failed to create completion queue");
    let pd = ctx
        .alloc_pd()
        .expect("failed to allocate protection domain");
    let mut qp = connect_self::<Rc>(&pd, &cq, gid_index(&ctx), generous(AccessFlags::PERMISSIVE));

    let mut recv = mr(&pd, 16);
    let mut send = mr(&pd, 16);
    send.bytes_mut()[..4].copy_from_slice(b"wait");

    unsafe { qp.post_recv([RecvRequest::new(1, &[recv.slice(..4)])]) }.expect("post_recv failed");
    let mut batch = unsafe { qp.start_send() };
    batch.op().signaled().send(2, &[send.slice(..4)]);
    batch.submit().expect("send failed");

    let mut ids = Vec::new();
    while ids.len() < 2 {
        // Arm first, then drain: polling after arming closes the race where a completion lands
        // between the drain and the arm (its notification then just wakes the wait immediately).
        cq.req_notify(false).expect("failed to arm");
        let drained = ids.len();
        let mut completions = cq.poll().expect("poll failed");
        while let Some(wc) = completions.next() {
            assert!(wc.ok().is_ok(), "work request {} failed", wc.wr_id());
            ids.push(wc.wr_id());
        }
        // Release the poll before blocking: a live `Completions` holds the queue's poll lock.
        drop(completions);
        if ids.len() > drained {
            continue;
        }
        match channel
            .wait_event(Some(Duration::from_secs(5)))
            .expect("wait failed")
        {
            Some(context) => assert_eq!(context, CQ_CONTEXT),
            None => panic!("timed out waiting for completions: {ids:?}"),
        }
    }
    assert!(
        ids.contains(&1) && ids.contains(&2),
        "missing completions: {ids:?}"
    );
    assert_eq!(&recv.bytes_mut()[..4], b"wait");
}

/// An unreliable-connected (UC) queue pair carries SEND/RECV traffic to itself.
#[test]
#[ignore = "requires an RDMA device; run with `cargo test -- --ignored`"]
fn unreliable_connection() {
    let mut lb = loopback_of::<Uc>(AccessFlags::PERMISSIVE);

    let mut recv = mr(&lb.pd, 64);
    let mut send = mr(&lb.pd, 64);
    send.bytes_mut()[..3].copy_from_slice(b"ucq");

    unsafe { lb.qp.post_recv([RecvRequest::new(1, &[recv.slice(..3)])]) }
        .expect("post_recv failed");
    let mut batch = unsafe { lb.qp.start_send() };
    batch.op().signaled().send(2, &[send.slice(..3)]);
    batch.submit().expect("send failed");

    let comps = drain(&lb.cq, 2);
    assert!(
        comps.iter().any(|wc| wc.wr_id() == 1),
        "missing recv completion"
    );
    assert!(
        comps.iter().any(|wc| wc.wr_id() == 2),
        "missing send completion"
    );
    assert_eq!(&recv.bytes_mut()[..3], b"ucq");
}

/// Shared receive queue: the queue pair draws its receive buffers from an SRQ rather than its own
/// receive queue.
#[test]
#[ignore = "requires an RDMA device; run with `cargo test -- --ignored`"]
fn shared_receive_queue() {
    let ctx = open_test_device();

    let cq = ctx.create_cq(16).build().expect("failed to create CQ");
    let pd = ctx.alloc_pd().expect("failed to allocate PD");
    let srq = pd.create_srq(16, 1).expect("failed to create SRQ");

    let mut qp = connect_self::<Rc>(&pd, &cq, gid_index(&ctx), |builder| {
        builder.set_srq(&srq);
    });

    let mut recv = mr(&pd, 64);
    let mut send = mr(&pd, 64);
    send.bytes_mut()[..4].copy_from_slice(b"srq!");

    // Receives go to the SRQ, not the queue pair's own receive queue.
    unsafe { srq.post_recv([RecvRequest::new(1, &[recv.slice(..4)])]) }
        .expect("SRQ post_recv failed");
    let mut batch = unsafe { qp.start_send() };
    batch.op().signaled().send(2, &[send.slice(..4)]);
    batch.submit().expect("send failed");

    let comps = drain(&cq, 2);
    assert!(
        comps.iter().any(|wc| wc.wr_id() == 1),
        "missing SRQ recv completion"
    );
    assert!(
        comps.iter().any(|wc| wc.wr_id() == 2),
        "missing send completion"
    );
    assert_eq!(&recv.bytes_mut()[..4], b"srq!");
}

/// Asynchronous device events on a quiet context: the descriptor is exposed, the non-blocking
/// poll reports nothing pending, and the bounded wait times out instead of hanging.
#[test]
#[ignore = "requires an RDMA device; run with `cargo test -- --ignored`"]
fn async_events_quiet_context() {
    use std::os::fd::AsRawFd;

    let ctx = open_test_device();
    assert!(
        ctx.async_fd().as_raw_fd() >= 0,
        "the context exposes its asynchronous-event descriptor"
    );
    assert!(
        ctx.poll_async_event()
            .expect("failed to poll for an async event")
            .is_none(),
        "a quiet context has no pending async event"
    );
    let before = Instant::now();
    assert!(
        ctx.wait_async_event(Some(Duration::from_millis(50)))
            .expect("failed to wait for an async event")
            .is_none(),
        "waiting on a quiet context times out with None"
    );
    assert!(before.elapsed() >= Duration::from_millis(50));
}

/// The SRQ low-watermark event arrives as an asynchronous event: an SRQ armed with a limit raises
/// `SrqLimitReached` once sends consume its posted receives down below the limit.
#[test]
#[ignore = "requires an RDMA device; run with `cargo test -- --ignored`"]
fn srq_limit_reached_async_event() {
    let ctx = open_test_device();

    let cq = ctx.create_cq(16).build().expect("failed to create CQ");
    let pd = ctx.alloc_pd().expect("failed to allocate PD");
    // Arm the low watermark after creation: dropping below 2 posted receives raises the event.
    let srq = pd.create_srq(16, 1).expect("failed to create SRQ");
    srq.set_limit(2).expect("failed to arm the SRQ limit");
    let attrs = srq.query().expect("failed to query the SRQ");
    assert!(attrs.max_wr >= 16, "{attrs:?}");
    assert!(attrs.max_sge >= 1, "{attrs:?}");
    assert!(srq.capacity() >= 16 && srq.capacity() <= attrs.max_wr);
    assert!(srq.max_sge() >= 1);
    assert_eq!(attrs.limit, 2, "{attrs:?}");
    // Resizing is provider-dependent; where it works, the queue reports the larger capacity.
    match srq.set_max_wr(32) {
        Ok(()) => {
            let grown = srq.query().expect("failed to query the SRQ");
            assert!(grown.max_wr >= 32, "{grown:?}");
        }
        Err(e) => eprintln!("SRQ resize not available here: {e}"),
    }

    let mut qp = connect_self::<Rc>(&pd, &cq, gid_index(&ctx), |builder| {
        builder.set_srq(&srq).set_max_send_wr(8);
    });

    let recv = mr(&pd, 64);
    let mut send = mr(&pd, 64);
    send.bytes_mut()[..4].copy_from_slice(b"srq!");

    // Post three receives, then consume all of them: the count crosses below the limit of 2.
    unsafe {
        srq.post_recv([
            RecvRequest::new(1, &[recv.slice(..4)]),
            RecvRequest::new(2, &[recv.slice(..4)]),
            RecvRequest::new(3, &[recv.slice(..4)]),
        ])
    }
    .expect("SRQ post_recv failed");
    let mut batch = unsafe { qp.start_send() };
    batch.op().signaled().send(4, &[send.slice(..4)]);
    batch.op().signaled().send(5, &[send.slice(..4)]);
    batch.op().signaled().send(6, &[send.slice(..4)]);
    batch.submit().expect("send failed");
    drain(&cq, 6);

    // The event may share the queue with unrelated ones (port changes and the like); wait until
    // the SRQ limit event shows up, dropping (acknowledging) everything else.
    let deadline = Instant::now() + Duration::from_secs(2);
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        match ctx
            .wait_async_event(Some(remaining))
            .expect("failed to wait for an async event")
        {
            Some(event) if event.event_type() == ibverbs::AsyncEventType::SrqLimitReached => {
                assert_eq!(event.port_num(), None, "an SRQ event is not port-scoped");
                assert_eq!(event.srq(), Some(srq.as_raw()), "the event names its queue");
                break;
            }
            Some(_other) => continue,
            None => panic!("no SrqLimitReached event within the deadline"),
        }
    }
}

/// A queue-pair-scoped asynchronous event carries the queue pair's `qp_num`: `SqDrained` on
/// providers that support `RTS -> SQD` (such as Soft-RoCE), or `QpLastWqeReached` when moving an
/// SRQ-attached queue pair to `ERR` on hardware providers (such as `mlx5`) that reject `SQD`.
#[test]
#[ignore = "requires an RDMA device; run with `cargo test -- --ignored`"]
fn qp_async_event() {
    let ctx = open_test_device();
    let soft_roce = ctx
        .query_device()
        .expect("failed to query device")
        .vendor_id
        == SOFT_ROCE_VENDOR_ID;
    let cq = ctx.create_cq(16).build().expect("failed to create CQ");
    let pd = ctx.alloc_pd().expect("failed to allocate PD");
    let srq = pd.create_srq(16, 1).expect("failed to create SRQ");
    let mut qp = connect_self::<Rc>(&pd, &cq, gid_index(&ctx), |builder| {
        builder.set_srq(&srq);
    });

    let sqd_raw = ibverbs::ffi::ibv_qp_attr {
        qp_state: ibverbs::ffi::ibv_qp_state::IBV_QPS_SQD,
        en_sqd_async_notify: 1,
        ..Default::default()
    };
    let sqd_attr = QueuePairAttribute::from_raw(
        sqd_raw,
        ibverbs::ffi::ibv_qp_attr_mask::IBV_QP_STATE
            | ibverbs::ffi::ibv_qp_attr_mask::IBV_QP_EN_SQD_ASYNC_NOTIFY,
    );
    let expected_event = match qp.modify(&sqd_attr) {
        Ok(()) => ibverbs::AsyncEventType::SqDrained,
        Err(err)
            if !soft_roce
                && (matches!(err, Error::Unsupported { .. })
                    || matches!(
                        &err,
                        Error::ModifyQueuePair(e) if e.kind() == std::io::ErrorKind::InvalidInput
                    )) =>
        {
            let mut err_attr = QueuePairAttribute::new();
            err_attr.set_state(QueuePairState::Error);
            qp.modify(&err_attr)
                .expect("failed to transition queue pair to ERR state");
            ibverbs::AsyncEventType::QpLastWqeReached
        }
        Err(e) => panic!("RTS -> SQD failed: {e}"),
    };

    let deadline = Instant::now() + Duration::from_secs(2);
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        match ctx
            .wait_async_event(Some(remaining))
            .expect("failed to wait for an async event")
        {
            Some(event) if event.event_type() == expected_event => {
                assert_eq!(
                    event.qp_num(),
                    Some(qp.qp_num()),
                    "{expected_event:?} event must identify the queue pair"
                );
                assert_eq!(
                    event.port_num(),
                    None,
                    "a queue-pair event is not port-scoped"
                );
                break;
            }
            Some(_other) => continue,
            None => panic!("no {expected_event:?} event within the deadline"),
        }
    }
}

/// Objects from two contexts on one device: the kernel numbers each context's objects
/// independently, so mixing them must be refused instead of binding the queue pair to whatever the
/// other context's number names.
#[test]
#[ignore = "requires an RDMA device; run with `cargo test -- --ignored`"]
fn objects_from_another_context_are_refused() {
    let a = open_test_device();
    let b = open_test_device();
    let pd = a.alloc_pd().expect("failed to allocate PD");
    let cq = a.create_cq(16).build().expect("failed to create CQ");
    let foreign_cq = b.create_cq(16).build().expect("failed to create CQ");
    let foreign_srq = b
        .alloc_pd()
        .expect("failed to allocate PD")
        .create_srq(16, 1)
        .expect("failed to create SRQ");
    let refused = |result: ibverbs::Result<_>| {
        matches!(
            result.err(),
            Some(Error::CreateQueuePair(e)) if e.kind() == std::io::ErrorKind::InvalidInput
        )
    };

    for (send, recv) in [(&foreign_cq, &cq), (&cq, &foreign_cq)] {
        let builder = pd.create_qp::<Rc>(send, recv, 1);
        assert!(
            refused(builder.build()),
            "a foreign completion queue is refused"
        );
    }
    let mut builder = pd.create_qp::<Rc>(&cq, &cq, 1);
    builder.set_srq(&foreign_srq);
    assert!(
        refused(builder.build()),
        "a foreign shared receive queue is refused"
    );
    // So is one from another protection domain of the same context, whose receives rxe would
    // check against the queue pair's protection domain and fail.
    let other_pd_srq = a
        .alloc_pd()
        .expect("failed to allocate PD")
        .create_srq(16, 1)
        .expect("failed to create SRQ");
    builder.set_srq(&other_pd_srq);
    assert!(
        refused(builder.build()),
        "a shared receive queue from another protection domain is refused"
    );

    // The same objects from the protection domain's own context build.
    let _prepared = pd
        .create_qp::<Rc>(&cq, &cq, 1)
        .build()
        .expect("same-context objects build");
}

/// An address handle from another context is refused when a datagram is addressed with it.
#[test]
#[ignore = "requires an RDMA device; run with `cargo test -- --ignored`"]
#[should_panic(expected = "the address handle must come from the queue pair's protection domain")]
fn address_handle_from_another_context_is_refused() {
    let ctx = open_test_device();
    let other = open_test_device();
    let cq = ctx.create_cq(16).build().expect("failed to create CQ");
    let pd = ctx.alloc_pd().expect("failed to allocate PD");
    let gid_index = gid_index(&ctx);
    let (mut qp, endpoint) = activate_self(&pd, &cq, gid_index, 0x1234_5678);

    let mut ah_attr = AddressHandleAttribute::new(1);
    ah_attr.set_grh(
        endpoint.gid.expect("RoCE requires a GID"),
        gid_index as u8,
        64,
        0,
    );
    let foreign_ah = other
        .alloc_pd()
        .expect("failed to allocate PD")
        .create_address_handle(&ah_attr)
        .expect("failed to create address handle");

    let mut batch = unsafe { qp.start_send() };
    let _ = batch.to(&foreign_ah, endpoint.qp_num, 0x1234_5678);
}

/// So is one from another protection domain of the same context, which rxe would fail the send
/// with (`rxe_get_av`).
#[test]
#[ignore = "requires an RDMA device; run with `cargo test -- --ignored`"]
#[should_panic(expected = "the address handle must come from the queue pair's protection domain")]
fn address_handle_from_another_protection_domain_is_refused() {
    let ctx = open_test_device();
    let cq = ctx.create_cq(16).build().expect("failed to create CQ");
    let pd = ctx.alloc_pd().expect("failed to allocate PD");
    let gid_index = gid_index(&ctx);
    let (mut qp, endpoint) = activate_self(&pd, &cq, gid_index, 0x1234_5678);

    let mut ah_attr = AddressHandleAttribute::new(1);
    ah_attr.set_grh(
        endpoint.gid.expect("RoCE requires a GID"),
        gid_index as u8,
        64,
        0,
    );
    let other_pd_ah = ctx
        .alloc_pd()
        .expect("failed to allocate PD")
        .create_address_handle(&ah_attr)
        .expect("failed to create address handle");

    let mut batch = unsafe { qp.start_send() };
    let _ = batch.to(&other_pd_ah, endpoint.qp_num, 0x1234_5678);
}

/// Unreliable datagram (UD): a connectionless queue pair sends a datagram to itself via an address
/// handle pointing at its own GID. UD prepends a 40-byte GRH to received messages.
#[test]
#[ignore = "requires an RDMA device; run with `cargo test -- --ignored`"]
fn unreliable_datagram() {
    let ctx = open_test_device();
    let cq = ctx.create_cq(16).build().expect("failed to create CQ");
    let pd = ctx.alloc_pd().expect("failed to allocate PD");

    let gid_index = gid_index(&ctx);
    const QKEY: u32 = 0x1234_5678;
    let (mut qp, endpoint) = activate_self(&pd, &cq, gid_index, QKEY);

    // Address handle pointing at our own GID, so the datagram loops back to us.
    let my_gid = endpoint.gid.expect("RoCE requires a GID");
    let mut ah_attr = AddressHandleAttribute::new(1);
    ah_attr.set_grh(my_gid, gid_index as u8, 64, 0);
    let ah = pd
        .create_address_handle(&ah_attr)
        .expect("failed to create address handle");

    let payload = b"datagram";
    // UD receives prepend a 40-byte GRH, so the receive buffer must allow for it.
    let mut recv = mr(&pd, 40 + 64);
    let mut send = mr(&pd, 64);
    send.bytes_mut()[..payload.len()].copy_from_slice(payload);

    unsafe { qp.post_recv([RecvRequest::new(1, &[recv.slice(..40 + payload.len())])]) }
        .expect("post_recv failed");
    let mut batch = unsafe { qp.start_send() };
    batch
        .to(&ah, endpoint.qp_num, QKEY)
        .signaled()
        .send(2, &[send.slice(..payload.len())]);
    batch.submit().expect("UD send failed");

    let comps = drain(&cq, 2);
    let recv_wc = comps
        .iter()
        .find(|wc| wc.wr_id() == 1)
        .expect("missing recv completion");
    assert_eq!(
        recv_wc.len(),
        40 + payload.len(),
        "UD receive length should include the 40-byte GRH"
    );
    assert!(
        comps.iter().any(|wc| wc.wr_id() == 2),
        "missing send completion"
    );
    // The payload starts after the 40-byte GRH.
    assert_eq!(&recv.bytes_mut()[40..40 + payload.len()], payload);
}

/// Atomic compare-and-swap and fetch-and-add against a remote 8-byte value on an RC queue pair.
///
/// RDMA atomics operate on 8-byte, 8-byte-aligned operands whose in-memory byte order is
/// implementation defined, so the value assertions accept either endianness.
#[test]
#[ignore = "requires an RDMA device; run with `cargo test -- --ignored`"]
fn atomic_operations() {
    let mut lb = loopback();

    let mut target = lb
        .pd
        .allocate(8, AccessFlags::PERMISSIVE | AccessFlags::REMOTE_ATOMIC)
        .expect("failed to register target MR");
    let mut local = mr(&lb.pd, 8);

    // The compare matches the zeroed target, so the swap takes effect and the original value (0) is
    // returned into `local`.
    let swapped = 0x0102_0304_0506_0708_u64;
    {
        let remote = target.remote().slice(..);
        {
            let mut batch = unsafe { lb.qp.start_send() };
            batch
                .op()
                .signaled()
                .atomic_cmp_swap(1, local.slice(..), remote, 0, swapped);
            batch.submit()
        }
        .expect("post atomic_cmp_swap failed");
    }
    assert_eq!(drain(&lb.cq, 1)[0].wr_id(), 1);
    assert_eq!(first_u64(local.bytes_mut()), 0, "CAS returns the old value");
    let stored = first_u64(target.bytes_mut());
    assert!(
        stored == swapped || stored == swapped.swap_bytes(),
        "CAS should have stored the swap value"
    );

    // A non-matching compare leaves the target untouched and returns the current value.
    {
        let remote = target.remote().slice(..);
        {
            let mut batch = unsafe { lb.qp.start_send() };
            batch
                .op()
                .signaled()
                .atomic_cmp_swap(2, local.slice(..), remote, 0, 0);
            batch.submit()
        }
        .expect("post atomic_cmp_swap failed");
    }
    assert_eq!(drain(&lb.cq, 1)[0].wr_id(), 2);
    assert_eq!(
        first_u64(target.bytes_mut()),
        stored,
        "CAS must not modify the target on a compare mismatch"
    );
    assert_eq!(
        first_u64(local.bytes_mut()),
        stored,
        "CAS returns the current value on a mismatch"
    );

    // Fetch-and-add on a fresh zeroed counter returns the old value and adds in place.
    let mut counter = lb
        .pd
        .allocate(8, AccessFlags::PERMISSIVE | AccessFlags::REMOTE_ATOMIC)
        .expect("failed to register counter MR");
    {
        let remote = counter.remote().slice(..);
        {
            let mut batch = unsafe { lb.qp.start_send() };
            batch
                .op()
                .signaled()
                .atomic_fetch_add(3, local.slice(..), remote, 5);
            batch.submit()
        }
        .expect("post atomic_fetch_add failed");
    }
    assert_eq!(drain(&lb.cq, 1)[0].wr_id(), 3);
    assert_eq!(
        first_u64(local.bytes_mut()),
        0,
        "fetch-add returns the old value"
    );
    let sum = first_u64(counter.bytes_mut());
    assert!(
        sum == 5 || sum == 5u64.swap_bytes(),
        "fetch-add should add 5"
    );
}

/// An atomic whose local buffer is not the 8 bytes it writes the original value to panics before
/// it is posted (rxe would apply it remotely and then fail it locally).
#[test]
#[ignore = "requires an RDMA device; run with `cargo test -- --ignored`"]
#[should_panic(expected = "an atomic writes 8 bytes to its local buffer, which is 4 bytes long")]
fn atomic_local_buffer_must_be_8_bytes() {
    let mut lb = loopback();
    let local = lb
        .pd
        .allocate(8, AccessFlags::PERMISSIVE)
        .expect("failed to register local MR");
    let counter = lb
        .pd
        .allocate(8, AccessFlags::PERMISSIVE | AccessFlags::REMOTE_ATOMIC)
        .expect("failed to register counter MR");
    let mut batch = unsafe { lb.qp.start_send() };
    batch
        .op()
        .signaled()
        .atomic_fetch_add(1, local.slice(..4), counter.remote().slice(..), 5);
}

/// `ibv_advise_mr` against a registered memory region. Prefetch advice is meant for on-demand-paging
/// MRs, which Soft-RoCE does not support, so the device may report the verb as unsupported; the
/// point of the test is that the dispatch path works and returns a result rather than crashing.
#[test]
#[ignore = "requires an RDMA device; run with `cargo test -- --ignored`"]
fn advise_mr() {
    let lb = loopback();
    let mr = mr(&lb.pd, 4096);
    let sg = [mr.slice(..)];

    match lb
        .pd
        .advise_mr(MrAdvice::Prefetch, MrAdviseFlags::empty(), &sg)
    {
        // Either the device prefetched, or it does not implement advise_mr / on-demand paging.
        Ok(()) => {}
        Err(ibverbs::Error::Unsupported { .. }) => {}
        Err(e) => panic!("advise_mr returned an unexpected error: {e}"),
    }
}

/// A device that cannot register DMA-BUFs (Soft-RoCE among them) refuses it naming the verb that
/// was called, `ibv_reg_dmabuf_mr`, not `ibv_reg_mr`.
#[test]
#[ignore = "requires an RDMA device; run with `cargo test -- --ignored`"]
fn dmabuf_registration_names_its_verb() {
    use std::os::fd::AsFd;

    let ctx = open_test_device();
    let soft_roce = ctx
        .query_device()
        .expect("failed to query device")
        .vendor_id
        == SOFT_ROCE_VENDOR_ID;
    let pd = ctx
        .alloc_pd()
        .expect("failed to allocate protection domain");
    let not_dmabuf = std::fs::File::open("/dev/null").expect("failed to open /dev/null");
    match pd.register_dmabuf(not_dmabuf.as_fd(), 0, 4096, 0, AccessFlags::LOCAL_WRITE) {
        Err(Error::Unsupported {
            operation, errno, ..
        }) => {
            assert_eq!(*operation, "ibv_reg_dmabuf_mr");
            assert_eq!(errno, nix::libc::EOPNOTSUPP);
        }
        // A device that registers DMA-BUFs refuses a descriptor that is not one.
        Err(Error::RegisterMemoryRegion(_)) if !soft_roce => {}
        other => panic!(
            "expected ibv_reg_dmabuf_mr to be refused, got {:?}",
            other.err()
        ),
    }
}

/// Registering externally managed memory through the unsafe raw entry point, then using it for a
/// loopback transfer. The caller owns the buffers and keeps them alive past the regions.
#[test]
#[ignore = "requires an RDMA device; run with `cargo test -- --ignored`"]
fn register_from_raw() {
    let mut lb = loopback();

    let mut send_buf = vec![0u8; 16];
    let mut recv_buf = vec![0u8; 16];
    send_buf[..6].copy_from_slice(b"extern");

    // SAFETY: both buffers outlive their regions (they are declared first, so dropped last) and are
    // never moved or resized while registered.
    let access = AccessFlags::PERMISSIVE;
    let send_mr = unsafe {
        lb.pd
            .register_from_raw(send_buf.as_mut_ptr(), send_buf.len(), access)
    }
    .expect("register_from_raw send failed");
    let recv_mr = unsafe {
        lb.pd
            .register_from_raw(recv_buf.as_mut_ptr(), recv_buf.len(), access)
    }
    .expect("register_from_raw recv failed");

    unsafe {
        lb.qp
            .post_recv([RecvRequest::new(1, &[recv_mr.slice(..6)])])
    }
    .expect("post_recv failed");
    let mut batch = unsafe { lb.qp.start_send() };
    batch.op().signaled().send(2, &[send_mr.slice(..6)]);
    batch.submit().expect("send failed");

    let comps = drain(&lb.cq, 2);
    assert!(comps.iter().any(|wc| wc.wr_id() == 1), "missing recv");
    assert!(comps.iter().any(|wc| wc.wr_id() == 2), "missing send");
    assert_eq!(&recv_buf[..6], b"extern");
}

/// A split queue pair: one thread posts the receives and another sends into them.
#[test]
#[ignore = "requires an RDMA device; run with `cargo test -- --ignored`"]
fn split_queue_pair_across_threads() {
    const N: u64 = 8;
    let mut lb = loopback();
    let recv = mr(&lb.pd, N as usize * 8);
    let mut send = mr(&lb.pd, N as usize * 8);
    for (i, chunk) in send.bytes_mut().chunks_mut(8).enumerate() {
        chunk.copy_from_slice(&(i as u64).to_le_bytes());
    }

    let (mut sends, recvs) = lb.qp.split();
    let posted = std::sync::Barrier::new(2);
    std::thread::scope(|s| {
        s.spawn(|| {
            for i in 0..N {
                let range = i as usize * 8..(i as usize + 1) * 8;
                unsafe { recvs.post_recv([RecvRequest::new(i, &[recv.slice(range)])]) }
                    .expect("post_recv failed");
            }
            posted.wait();
        });
        s.spawn(|| {
            // RC delivers in order, so send once every receive is in place.
            posted.wait();
            for i in 0..N {
                let range = i as usize * 8..(i as usize + 1) * 8;
                let mut batch = unsafe { sends.start_send() };
                batch.op().signaled().send(100 + i, &[send.slice(range)]);
                batch.submit().expect("send failed");
            }
        });
    });

    let comps = drain(&lb.cq, 2 * N as usize);
    for i in 0..N {
        assert!(comps.iter().any(|c| c.wr_id() == i), "missing recv {i}");
        assert!(
            comps.iter().any(|c| c.wr_id() == 100 + i),
            "missing send {i}"
        );
    }
    assert_eq!(recv.bytes(), send.bytes());
}

/// A receive batch longer than the queue's room fails at the first request that does not fit, and
/// the error counts the ones posted ahead of it, on a queue pair's receive queue and on a shared
/// receive queue alike.
#[test]
#[ignore = "requires an RDMA device; run with `cargo test -- --ignored`"]
fn post_recv_reports_how_many_were_posted() {
    let mut lb = loopback();
    let srq = lb.pd.create_srq(4, 1).expect("failed to create SRQ");
    let recv = mr(&lb.pd, 8);
    let sges = [recv.slice(..8)];
    let overflow = |room: u32| -> Vec<RecvRequest<'_>> {
        (0..u64::from(room) + 3)
            .map(|i| RecvRequest::new(i, &sges))
            .collect()
    };
    let expect_room = |result: Result<(), Error>, room: u32| match result {
        Err(Error::PostReceive { posted, source, .. }) => {
            assert_eq!(posted, room, "{source}");
            assert_eq!(source.raw_os_error(), Some(nix::libc::ENOMEM), "{source}");
        }
        other => panic!("expected the batch to overflow the queue, got {other:?}"),
    };

    let (_, caps) = lb
        .qp
        .query(QueuePairAttributeMask::empty())
        .expect("failed to query queue pair");
    let room = caps.max_recv_wr;
    expect_room(unsafe { lb.qp.post_recv(overflow(room)) }, room);
    // The granted capacity, not `query().max_wr`: mlx5 reports its whole ring there, about half
    // of which it keeps for receives parked on a page fault.
    let room = srq.capacity();
    expect_room(unsafe { srq.post_recv(overflow(room)) }, room);

    // Destroy the queues, discarding the posted receives, before the buffer they point at.
    drop((lb, srq));
}

/// Batched receive: two receives posted in one `post_recv` (caller-owned array) catch two sends, in
/// order, on the same RC queue pair.
#[test]
#[ignore = "requires an RDMA device; run with `cargo test -- --ignored`"]
fn batched_recv() {
    let mut lb = loopback();

    let recv_a = mr(&lb.pd, 64);
    let recv_b = mr(&lb.pd, 64);
    let mut send_a = mr(&lb.pd, 64);
    let mut send_b = mr(&lb.pd, 64);
    send_a.bytes_mut()[..3].copy_from_slice(b"one");
    send_b.bytes_mut()[..3].copy_from_slice(b"two");

    // Post both receives in a single `ibv_post_recv` from a stack array (no allocation).
    let sg_a = [recv_a.slice(..3)];
    let sg_b = [recv_b.slice(..3)];
    unsafe {
        lb.qp
            .post_recv([RecvRequest::new(1, &sg_a), RecvRequest::new(2, &sg_b)])
    }
    .expect("post_recv failed");

    // RC is in order, so the first send fills the first receive and so on.
    let mut batch = unsafe { lb.qp.start_send() };
    batch.op().signaled().send(11, &[send_a.slice(..3)]);
    batch.submit().expect("send a failed");
    let mut batch = unsafe { lb.qp.start_send() };
    batch.op().signaled().send(12, &[send_b.slice(..3)]);
    batch.submit().expect("send b failed");

    let comps = drain(&lb.cq, 4);
    for id in [1, 2, 11, 12] {
        assert!(
            comps.iter().any(|c| c.wr_id() == id),
            "missing completion {id}"
        );
    }
    assert_eq!(&recv_a.bytes()[..3], b"one");
    assert_eq!(&recv_b.bytes()[..3], b"two");
}

/// Sends carrying the fence and solicited send flags complete successfully.
#[test]
#[ignore = "requires an RDMA device; run with `cargo test -- --ignored`"]
fn send_flags() {
    let mut lb = loopback();

    let recv = mr(&lb.pd, 64);
    let mut send = mr(&lb.pd, 64);
    send.bytes_mut()[..4].copy_from_slice(b"flag");

    let sg = [recv.slice(..4)];
    unsafe {
        lb.qp
            .post_recv([RecvRequest::new(1, &sg), RecvRequest::new(2, &sg)])
    }
    .expect("post_recv failed");

    let mut batch = unsafe { lb.qp.start_send() };
    // Fenced: ordered after any prior reads/atomics on this queue pair.
    batch.op().signaled().fenced().send(10, &[send.slice(..4)]);
    // Solicited: raises a solicited event on the receiver.
    batch
        .op()
        .signaled()
        .solicited()
        .send(11, &[send.slice(..4)]);
    batch.submit().expect("submit failed");

    let comps = drain(&lb.cq, 4);
    for id in [1, 2, 10, 11] {
        assert!(
            comps.iter().any(|c| c.wr_id() == id),
            "missing completion {id}"
        );
    }
    assert_eq!(&recv.bytes()[..4], b"flag");
}

/// `query_device` and `query_port` return sane device-wide and per-port attributes.
#[test]
#[ignore = "requires an RDMA device; run with `cargo test -- --ignored`"]
fn query_device_and_port() {
    let ctx = open_test_device();

    let dev = ctx.query_device().expect("query_device failed");
    assert!(dev.max_qp > 0, "device should support queue pairs");
    assert!(
        dev.max_cqe > 0,
        "device should support completion queue entries"
    );
    assert!(
        dev.phys_port_cnt >= 1,
        "device should have at least one port"
    );

    // The device GUID is set via the typed accessor, and `Deref` still exposes the raw fields.
    assert!(
        !dev.node_guid().is_reserved(),
        "device should report a GUID"
    );

    let port = ctx.query_port(1).expect("query_port failed");
    assert!(
        port.gid_tbl_len > 0,
        "a RoCE port should expose a GID table"
    );
    // The data-path tests need an active port 1, so the typed state reflects that, and the
    // remaining typed accessors decode without panicking.
    assert!(matches!(port.state(), PortState::Active | PortState::Armed));
    let _ = port.active_mtu();
    let _ = port.active_speed();
    let _ = port.active_width();
    let _ = port.link_layer();
    let _ = port.phys_state();
}

/// The `ibv_create_qp_ex` shim creates a queue pair whose attributes go no further than a
/// protection domain through the legacy `ibv_create_qp`, as the C inline does.
#[test]
#[ignore = "requires an RDMA device; run with `cargo test -- --ignored`"]
fn create_qp_ex_with_only_a_protection_domain() {
    use ibverbs::ffi;

    let ctx = open_test_device();
    let cq = ctx.create_cq(16).build().expect("failed to create CQ");
    let pd = ctx.alloc_pd().expect("failed to allocate PD");
    let mut attr = ffi::ibv_qp_init_attr_ex {
        send_cq: cq.as_raw(),
        recv_cq: cq.as_raw(),
        cap: ffi::ibv_qp_cap {
            max_send_wr: 1,
            max_recv_wr: 1,
            max_send_sge: 1,
            max_recv_sge: 1,
            max_inline_data: 0,
        },
        qp_type: ffi::ibv_qp_type::IBV_QPT_RC,
        comp_mask: ffi::ibv_qp_init_attr_mask::IBV_QP_INIT_ATTR_PD.0,
        pd: pd.as_raw(),
        ..Default::default()
    };
    let qp = unsafe { ffi::ibv_create_qp_ex(ctx.as_raw(), &mut attr) };
    assert!(
        !qp.is_null(),
        "ibv_create_qp_ex: {}",
        std::io::Error::last_os_error()
    );
    // Soft-RoCE's extended create marks every queue pair it makes as extended and its legacy
    // create none, so there a queue pair without the extended view is one `ibv_create_qp` made.
    if ctx
        .query_device()
        .expect("failed to query device")
        .vendor_id
        == SOFT_ROCE_VENDOR_ID
    {
        assert!(
            unsafe { ffi::ibv_qp_to_qp_ex(qp) }.is_null(),
            "the queue pair was made by the extended create, not by ibv_create_qp"
        );
    }
    unsafe {
        assert_eq!((*qp).pd, pd.as_raw());
        assert_eq!(ffi::ibv_destroy_qp(qp), 0);
    }
}

/// `build_legacy` creates RC and UD queue pairs without the extended view, and they come up like
/// any other: handshake or activate, and query.
#[test]
#[ignore = "requires an RDMA device; run with `cargo test -- --ignored`"]
fn legacy_queue_pair_bring_up() {
    let ctx = open_test_device();
    let cq = ctx.create_cq(16).build().expect("failed to create CQ");
    let pd = ctx.alloc_pd().expect("failed to allocate PD");
    let gid_index = gid_index(&ctx);

    let prepared = pd
        .create_qp::<Rc>(&cq, &cq, 1)
        .set_gid_index(gid_index)
        .build_legacy()
        .expect("failed to build legacy RC queue pair");
    let endpoint = prepared.endpoint().expect("failed to read local endpoint");
    let mut qp = prepared
        .handshake(endpoint)
        .expect("failed to transition legacy queue pair to RTS");
    assert!(!qp.as_raw().is_null());
    assert!(qp.as_raw_ex().is_null());
    let (attr, _) = qp
        .query(QueuePairAttributeMask::STATE)
        .expect("failed to query legacy queue pair");
    assert_eq!(attr.state(), QueuePairState::ReadyToSend);

    let prepared = pd
        .create_qp::<Ud>(&cq, &cq, 1)
        .set_gid_index(gid_index)
        .build_legacy()
        .expect("failed to build legacy UD queue pair");
    let ud = prepared
        .activate(0x1234_5678)
        .expect("failed to activate legacy UD queue pair");
    assert!(ud.as_raw_ex().is_null());
}

/// A queue pair from `build_legacy` draws its receives from a shared receive queue like any other:
/// a `post_send` lands in a buffer posted to the queue.
#[test]
#[ignore = "requires an RDMA device; run with `cargo test -- --ignored`"]
fn legacy_shared_receive_queue() {
    let ctx = open_test_device();
    let cq = ctx.create_cq(16).build().expect("failed to create CQ");
    let pd = ctx.alloc_pd().expect("failed to allocate PD");
    let srq = pd.create_srq(16, 1).expect("failed to create SRQ");

    let prepared = pd
        .create_qp::<Rc>(&cq, &cq, 1)
        .set_gid_index(gid_index(&ctx))
        .set_srq(&srq)
        .build_legacy()
        .expect("failed to build legacy RC queue pair");
    let endpoint = prepared.endpoint().expect("failed to read local endpoint");
    let mut qp = prepared
        .handshake(endpoint)
        .expect("failed to transition legacy queue pair to RTS");

    let mut recv = mr(&pd, 64);
    let mut send = mr(&pd, 64);
    send.bytes_mut()[..4].copy_from_slice(b"srq!");
    unsafe { srq.post_recv([RecvRequest::new(1, &[recv.slice(..4)])]) }
        .expect("SRQ post_recv failed");
    unsafe { qp.post_send([SendRequest::send(2, &[send.slice(..4)]).signaled()]) }
        .expect("legacy post_send failed");
    let comps = drain(&cq, 2);
    for id in [1, 2] {
        assert!(
            comps.iter().any(|wc| wc.wr_id() == id),
            "missing completion {id}"
        );
    }
    assert_eq!(&recv.bytes_mut()[..4], b"srq!");
}

/// A send batch needs the extended view, which a queue pair from `build_legacy` lacks.
#[test]
#[ignore = "requires an RDMA device; run with `cargo test -- --ignored`"]
#[should_panic(expected = "created by build_legacy and has no extended work-request interface")]
fn start_send_on_legacy_queue_pair_panics() {
    let ctx = open_test_device();
    let cq = ctx.create_cq(16).build().expect("failed to create CQ");
    let pd = ctx.alloc_pd().expect("failed to allocate PD");
    let prepared = pd
        .create_qp::<Rc>(&cq, &cq, 1)
        .set_gid_index(gid_index(&ctx))
        .build_legacy()
        .expect("failed to build legacy RC queue pair");
    let endpoint = prepared.endpoint().expect("failed to read local endpoint");
    let mut qp = prepared
        .handshake(endpoint)
        .expect("failed to transition legacy queue pair to RTS");
    let _batch = unsafe { qp.start_send() };
}

/// A reliable-connected self-loopback queue pair from `build_legacy`, with [`generous`] limits,
/// remote-atomic access and `inline` bytes of inline capacity. It runs on every device the suite
/// runs on, not only on providers that lack the extended verbs.
fn legacy_loopback(inline: u32) -> Loopback<Rc> {
    let ctx = open_test_device();
    let cq = ctx
        .create_cq(64)
        .build()
        .expect("failed to create completion queue");
    let pd = ctx
        .alloc_pd()
        .expect("failed to allocate protection domain");
    let mut builder = pd.create_qp::<Rc>(&cq, &cq, 1);
    generous::<Rc>(AccessFlags::PERMISSIVE | AccessFlags::REMOTE_ATOMIC)(&mut builder);
    let prepared = builder
        .set_gid_index(gid_index(&ctx))
        .set_max_inline_data(inline)
        .build_legacy()
        .expect("failed to build legacy queue pair");
    let endpoint = prepared.endpoint().expect("failed to read local endpoint");
    let qp = prepared
        .handshake(endpoint)
        .expect("failed to transition queue pair to RTS");
    assert!(
        qp.as_raw_ex().is_null(),
        "a legacy queue pair has no extended view"
    );
    Loopback { qp, cq, pd }
}

/// Two-sided SEND / RECV and one-sided WRITE and READ through `post_send`, in one call.
#[test]
#[ignore = "requires an RDMA device; run with `cargo test -- --ignored`"]
fn legacy_send_recv_write_read() {
    let mut lb = legacy_loopback(0);

    let mut recv = mr(&lb.pd, 64);
    let mut send = mr(&lb.pd, 64);
    let mut src = mr(&lb.pd, 64);
    let mut dst = mr(&lb.pd, 64);
    let mut local = mr(&lb.pd, 64);
    send.bytes_mut()[..5].copy_from_slice(b"hello");
    src.bytes_mut()[..6].copy_from_slice(b"verbs!");

    unsafe { lb.qp.post_recv([RecvRequest::new(1, &[recv.slice(..5)])]) }
        .expect("post_recv failed");

    let (send_sges, src_sges, local_sges) =
        ([send.slice(..5)], [src.slice(..6)], [local.slice(..6)]);
    let remote = dst.remote().slice(..6);
    let chain = [
        SendRequest::send(2, &send_sges).signaled(),
        SendRequest::write(3, &src_sges, remote).signaled(),
        SendRequest::read(4, &local_sges, remote)
            .signaled()
            .fenced(),
    ];
    unsafe { lb.qp.post_send(chain) }.expect("post_send failed");

    let comps = drain(&lb.cq, 4);
    for id in [1, 2, 3, 4] {
        assert!(
            comps.iter().any(|wc| wc.wr_id() == id),
            "missing completion {id}"
        );
    }
    assert_eq!(&recv.bytes_mut()[..5], b"hello");
    assert_eq!(&dst.bytes_mut()[..6], b"verbs!");
    assert_eq!(&local.bytes_mut()[..6], b"verbs!");
}

/// Inline payloads through `post_send`: the bytes are copied during the call, so the caller's
/// buffers may go away right after it, and a write with an immediate consumes a receive.
#[test]
#[ignore = "requires an RDMA device; run with `cargo test -- --ignored`"]
fn legacy_inline_and_imm() {
    let mut lb = legacy_loopback(64);

    let mut recv = mr(&lb.pd, 64);
    let mut dst = mr(&lb.pd, 64);
    let dummy = mr(&lb.pd, 64);

    unsafe {
        lb.qp.post_recv([
            RecvRequest::new(1, &[recv.slice(..5)]),
            RecvRequest::new(2, &[dummy.slice(..1)]),
        ])
    }
    .expect("post_recv failed");

    let remote = dst.remote().slice(..4);
    {
        let (message, w, y) = (*b"inrun", *b"wx", *b"yz");
        let one = [InlineSlice::new(&message)];
        let two = [InlineSlice::new(&w), InlineSlice::new(&y)];
        let chain = [
            SendRequest::send_inline(10, &one).signaled(),
            SendRequest::write_inline(11, &two, remote)
                .signaled()
                .imm(0xdead_beef),
        ];
        unsafe { lb.qp.post_send(chain) }.expect("inline post_send failed");
        // The inline bytes end here; the device already holds its own copy.
    }

    let comps = drain(&lb.cq, 4);
    assert_eq!(&recv.bytes_mut()[..5], b"inrun");
    assert_eq!(&dst.bytes_mut()[..4], b"wxyz");
    let consumed = comps
        .iter()
        .find(|wc| wc.wr_id() == 2)
        .expect("missing recv completion for write-with-imm");
    assert_eq!(consumed.imm_data(), Some(0xdead_beef));
}

/// Atomics through `post_send`: fetch-and-add and compare-and-swap land, and return the previous
/// value. As in `atomic_operations`, the byte order of the 8-byte operand in memory is
/// implementation defined, so the value assertions accept either endianness.
#[test]
#[ignore = "requires an RDMA device; run with `cargo test -- --ignored`"]
fn legacy_atomics() {
    let mut lb = legacy_loopback(0);

    // The target needs remote-atomic access, which `AccessFlags::PERMISSIVE` leaves out. It starts
    // zeroed, which reads the same in either byte order.
    let mut counter = lb
        .pd
        .allocate(64, AccessFlags::PERMISSIVE | AccessFlags::REMOTE_ATOMIC)
        .expect("failed to register the atomic target");
    let mut old = mr(&lb.pd, 64);

    let remote = counter.remote().slice(..8);
    let first = old.slice(..8);
    let request = SendRequest::atomic_fetch_add(1, &first, remote, 10).signaled();
    unsafe { lb.qp.post_send([request]) }.expect("fetch-and-add failed");
    let comps = drain(&lb.cq, 1);
    assert_eq!(comps[0].wr_id(), 1);
    assert_eq!(
        first_u64(old.bytes_mut()),
        0,
        "fetch-and-add returns the old value"
    );
    let sum = first_u64(counter.bytes_mut());
    assert!(
        sum == 10 || sum == 10u64.swap_bytes(),
        "fetch-and-add should add 10"
    );

    // The compare matches the 10 the device just stored, in whichever byte order it keeps it, so
    // the swap takes effect and the old value comes back as the bytes the target held.
    let second = old.slice(8..16);
    let request = SendRequest::atomic_cmp_swap(2, &second, remote, 10, 99).signaled();
    unsafe { lb.qp.post_send([request]) }.expect("compare-and-swap failed");
    let comps = drain(&lb.cq, 1);
    assert_eq!(comps[0].wr_id(), 2);
    assert_eq!(
        first_u64(&old.bytes_mut()[8..]),
        sum,
        "compare-and-swap returns the old value"
    );
    let swapped = first_u64(counter.bytes_mut());
    assert!(
        swapped == 99 || swapped == 99u64.swap_bytes(),
        "compare-and-swap should store 99"
    );
}

/// Zero-length operations through `post_send` pass null scatter lists and complete with zero
/// bytes.
#[test]
#[ignore = "requires an RDMA device; run with `cargo test -- --ignored`"]
fn legacy_zero_length_ops() {
    let mut lb = legacy_loopback(16);

    let remote_mr = lb
        .pd
        .allocate(64, AccessFlags::PERMISSIVE)
        .expect("failed to register remote MR");
    let remote = remote_mr.remote();
    let empty_sges: &[ibverbs::LocalMemorySlice] = &[];
    let empty_inline: &[InlineSlice<'_>] = &[];
    let one_empty_inline = [InlineSlice::new(&[])];
    unsafe {
        lb.qp.post_recv([
            RecvRequest::new(1, empty_sges),
            RecvRequest::new(2, empty_sges),
        ])
    }
    .expect("post_recv failed");

    let chain = [
        SendRequest::write(10, empty_sges, remote).signaled(),
        SendRequest::send(11, empty_sges).signaled(),
        SendRequest::send_inline(12, empty_inline).signaled(),
        SendRequest::write_inline(13, &one_empty_inline, remote).signaled(),
    ];
    unsafe { lb.qp.post_send(chain) }.expect("post_send with empty payloads failed");

    let comps = drain(&lb.cq, 6);
    for id in [1, 2] {
        let wc = comps
            .iter()
            .find(|c| c.wr_id() == id)
            .expect("missing recv completion");
        assert_eq!(wc.len(), 0);
    }
    for id in [10, 11, 12, 13] {
        assert!(
            comps.iter().any(|c| c.wr_id() == id),
            "missing send completion {id}"
        );
    }
}

/// Over-filling the send queue through `post_send` reports how many requests were posted before
/// the one that did not fit, and exactly those complete.
#[test]
#[ignore = "requires an RDMA device; run with `cargo test -- --ignored`"]
fn legacy_partial_post_reports_posted_count() {
    let ctx = open_test_device();
    let cq = ctx.create_cq(64).build().expect("failed to create CQ");
    let pd = ctx.alloc_pd().expect("failed to allocate PD");
    // Room for two requests; post four.
    let prepared = pd
        .create_qp::<Rc>(&cq, &cq, 1)
        .set_gid_index(gid_index(&ctx))
        .set_max_send_wr(2)
        .set_access_flags(AccessFlags::PERMISSIVE)
        .build_legacy()
        .expect("failed to build legacy queue pair");
    let endpoint = prepared.endpoint().expect("failed to read local endpoint");
    let mut qp = prepared
        .handshake(endpoint)
        .expect("failed to transition queue pair to RTS");
    let dst = mr(&pd, 64);
    let src = mr(&pd, 64);
    let remote = dst.remote().slice(..1);
    let sges = [src.slice(..1)];
    let chain: Vec<_> = (1..=4)
        .map(|id| SendRequest::write(id, &sges, remote).signaled())
        .collect();
    match unsafe { qp.post_send(chain) } {
        Err(Error::PostSendBatch { posted, .. }) => {
            // The provider may have granted a deeper queue than asked; whatever it took is
            // reported, and at least the two it promised fit.
            assert!((2..4).contains(&posted), "posted {posted} of 4");
            let comps = drain(&cq, posted as usize);
            assert!(comps.iter().all(|wc| wc.wr_id() <= u64::from(posted)));
        }
        Ok(()) => {
            // A provider that rounds the queue up to four or more posts the whole chain.
            drain(&cq, 4);
        }
        Err(e) => panic!("unexpected error {e}"),
    }
}

/// `post_send` and a send batch take turns on one queue pair from `build`: rdma-core allows
/// `ibv_post_send` outside an open batch.
#[test]
#[ignore = "requires an RDMA device; run with `cargo test -- --ignored`"]
fn post_send_on_extended_qp() {
    let mut lb = loopback();
    assert!(!lb.qp.as_raw_ex().is_null());
    let recv = mr(&lb.pd, 64);
    let mut send = mr(&lb.pd, 64);
    send.bytes_mut()[..3].copy_from_slice(b"abc");

    unsafe {
        lb.qp.post_recv([
            RecvRequest::new(1, &[recv.slice(..1)]),
            RecvRequest::new(2, &[recv.slice(1..2)]),
            RecvRequest::new(3, &[recv.slice(2..3)]),
        ])
    }
    .expect("post_recv failed");

    let mut batch = unsafe { lb.qp.start_send() };
    batch.op().signaled().send(10, &[send.slice(..1)]);
    batch.submit().expect("batch failed");
    let middle = [send.slice(1..2)];
    unsafe { lb.qp.post_send([SendRequest::send(11, &middle).signaled()]) }
        .expect("post_send failed");
    let mut batch = unsafe { lb.qp.start_send() };
    batch.op().signaled().send(12, &[send.slice(2..3)]);
    batch.submit().expect("batch failed");

    let comps = drain(&lb.cq, 6);
    for id in [1, 2, 3, 10, 11, 12] {
        assert!(
            comps.iter().any(|wc| wc.wr_id() == id),
            "missing completion {id}"
        );
    }
    assert_eq!(recv.bytes()[..3], *b"abc");
}

/// A split legacy queue pair: one thread posts the receives and another sends into them with
/// `SendQueue::post_send`.
#[test]
#[ignore = "requires an RDMA device; run with `cargo test -- --ignored`"]
fn legacy_split_queue_pair_across_threads() {
    const N: u64 = 8;
    let mut lb = legacy_loopback(0);
    let recv = mr(&lb.pd, N as usize * 8);
    let mut send = mr(&lb.pd, N as usize * 8);
    for (i, chunk) in send.bytes_mut().chunks_mut(8).enumerate() {
        chunk.copy_from_slice(&(i as u64).to_le_bytes());
    }

    let (mut sends, recvs) = lb.qp.split();
    let posted = std::sync::Barrier::new(2);
    std::thread::scope(|s| {
        s.spawn(|| {
            for i in 0..N {
                let range = i as usize * 8..(i as usize + 1) * 8;
                unsafe { recvs.post_recv([RecvRequest::new(i, &[recv.slice(range)])]) }
                    .expect("post_recv failed");
            }
            posted.wait();
        });
        s.spawn(|| {
            // RC delivers in order, so send once every receive is in place.
            posted.wait();
            for i in 0..N {
                let range = i as usize * 8..(i as usize + 1) * 8;
                let sges = [send.slice(range)];
                unsafe { sends.post_send([SendRequest::send(100 + i, &sges).signaled()]) }
                    .expect("send failed");
            }
        });
    });

    let comps = drain(&lb.cq, 2 * N as usize);
    for i in 0..N {
        assert!(comps.iter().any(|c| c.wr_id() == i), "missing recv {i}");
        assert!(
            comps.iter().any(|c| c.wr_id() == 100 + i),
            "missing send {i}"
        );
    }
    assert_eq!(recv.bytes(), send.bytes());
}

/// UD through `post_send`: a legacy UD queue pair sends a datagram to itself through an address
/// handle, and the receive carries the 40-byte GRH in front of the payload.
#[test]
#[ignore = "requires an RDMA device; run with `cargo test -- --ignored`"]
fn legacy_ud_send_to() {
    const QKEY: u32 = 0x1234_5678;
    let ctx = open_test_device();
    let cq = ctx.create_cq(16).build().expect("failed to create CQ");
    let pd = ctx.alloc_pd().expect("failed to allocate PD");
    let gid_index = gid_index(&ctx);
    let prepared = pd
        .create_qp::<Ud>(&cq, &cq, 1)
        .set_gid_index(gid_index)
        .build_legacy()
        .expect("failed to build legacy UD queue pair");
    let endpoint = prepared.endpoint().expect("failed to read endpoint");
    let mut qp = prepared.activate(QKEY).expect("failed to activate UD QP");

    let mut ah_attr = AddressHandleAttribute::new(1);
    ah_attr.set_grh(
        endpoint.gid.expect("RoCE requires a GID"),
        gid_index as u8,
        64,
        0,
    );
    let ah = pd
        .create_address_handle(&ah_attr)
        .expect("failed to create address handle");

    let payload = b"datagram";
    let mut recv = mr(&pd, 40 + 64);
    let mut send = mr(&pd, 64);
    send.bytes_mut()[..payload.len()].copy_from_slice(payload);
    unsafe { qp.post_recv([RecvRequest::new(1, &[recv.slice(..40 + payload.len())])]) }
        .expect("post_recv failed");
    let sges = [send.slice(..payload.len())];
    let request = SendRequest::send_to(&ah, endpoint.qp_num, QKEY, 2, &sges).signaled();
    unsafe { qp.post_send([request]) }.expect("UD post_send failed");

    let comps = drain(&cq, 2);
    let recv_wc = comps
        .iter()
        .find(|wc| wc.wr_id() == 1)
        .expect("missing recv completion");
    assert_eq!(recv_wc.len(), 40 + payload.len());
    assert!(
        comps.iter().any(|wc| wc.wr_id() == 2),
        "missing send completion"
    );
    assert_eq!(&recv.bytes_mut()[40..40 + payload.len()], payload);
}

/// `post_send` refuses a UD request whose address handle is from another protection domain, as
/// `SendBatch::to` does.
#[test]
#[ignore = "requires an RDMA device; run with `cargo test -- --ignored`"]
#[should_panic(expected = "the address handle must come from the queue pair's protection domain")]
fn legacy_post_send_refuses_address_handle_from_another_protection_domain() {
    let ctx = open_test_device();
    let cq = ctx.create_cq(16).build().expect("failed to create CQ");
    let pd = ctx.alloc_pd().expect("failed to allocate PD");
    let gid_index = gid_index(&ctx);
    let prepared = pd
        .create_qp::<Ud>(&cq, &cq, 1)
        .set_gid_index(gid_index)
        .build_legacy()
        .expect("failed to build legacy UD queue pair");
    let endpoint = prepared.endpoint().expect("failed to read endpoint");
    let mut qp = prepared
        .activate(0x1234_5678)
        .expect("failed to activate UD QP");

    let mut ah_attr = AddressHandleAttribute::new(1);
    ah_attr.set_grh(
        endpoint.gid.expect("RoCE requires a GID"),
        gid_index as u8,
        64,
        0,
    );
    let other_pd_ah = ctx
        .alloc_pd()
        .expect("failed to allocate PD")
        .create_address_handle(&ah_attr)
        .expect("failed to create address handle");

    let none: &[ibverbs::LocalMemorySlice] = &[];
    let request = SendRequest::send_to(&other_pd_ah, endpoint.qp_num, 0x1234_5678, 1, none);
    unsafe { qp.post_send([request]) }.expect("post_send must panic before it posts");
}

/// The raw-handle escape hatches return the live, non-null FFI pointers for each resource.
#[test]
#[ignore = "requires an RDMA device; run with `cargo test -- --ignored`"]
fn raw_handles() {
    let devices = ibverbs::devices().expect("failed to list RDMA devices");
    assert!(!test_device(&devices).as_raw().is_null());

    let ctx = open_test_device();
    assert!(!ctx.as_raw().is_null());

    // The context handle is cheaply cloneable and debug-printable.
    let ctx2 = ctx.clone();
    assert_eq!(ctx.as_raw(), ctx2.as_raw());
    assert!(format!("{ctx:?}").starts_with("Context("), "{ctx:?}");

    assert!(ctx.num_comp_vectors() > 0, "device has completion vectors");

    let pd = ctx.alloc_pd().expect("failed to allocate PD");
    assert!(!pd.as_raw().is_null());

    let cq = ctx.create_cq(16).build().expect("failed to create CQ");
    assert!(!cq.as_raw().is_null());
    assert!(!cq.as_raw_ex().is_null());
    // The plain and extended views are the same underlying completion queue.
    assert_eq!(cq.as_raw() as *const (), cq.as_raw_ex() as *const ());

    let mr = mr(&pd, 64);
    assert!(!mr.as_raw().is_null());
    assert_eq!(mr.lkey(), mr.slice(..).lkey());

    let srq = pd.create_srq(16, 1).expect("failed to create SRQ");
    assert!(!srq.as_raw().is_null());

    // Clones of a handle are equal and hash alike; another object of the same kind is neither.
    assert!(ctx == ctx2 && cq == cq.clone() && srq == srq.clone());
    let other_pd = ctx.alloc_pd().expect("failed to allocate PD");
    assert!(pd == pd.clone() && pd != other_pd);
    let distinct: std::collections::HashSet<_> =
        [pd.clone(), pd.clone(), other_pd].into_iter().collect();
    assert_eq!(distinct.len(), 2);

    // A UD queue pair plus an address handle to our own GID exercise the QP and AH accessors.
    let gid_index = gid_index(&ctx);
    let (qp, endpoint) = activate_self(&pd, &cq, gid_index, 0x1234_5678);
    assert!(!qp.as_raw().is_null());
    assert!(!qp.as_raw_ex().is_null());

    let mut ah_attr = AddressHandleAttribute::new(1);
    ah_attr.set_grh(
        endpoint.gid.expect("RoCE requires a GID"),
        gid_index as u8,
        64,
        0,
    );
    let ah = pd
        .create_address_handle(&ah_attr)
        .expect("failed to create address handle");
    assert!(!ah.as_raw().is_null());
}

/// Inline SEND and inline RDMA WRITE deliver their payloads without a registered source region.
#[test]
#[ignore = "requires an RDMA device; run with `cargo test -- --ignored`"]
fn inline_send() {
    let ctx = open_test_device();
    let cq = ctx.create_cq(16).build().expect("failed to create CQ");
    let pd = ctx.alloc_pd().expect("failed to allocate PD");

    let mut qp = connect_self::<Rc>(&pd, &cq, gid_index(&ctx), |builder| {
        builder
            .set_max_inline_data(64)
            .set_access_flags(AccessFlags::PERMISSIVE);
    });

    // Inline SEND: the payload lives only in this stack array, never in a registered MR.
    let recv = mr(&pd, 64);
    unsafe { qp.post_recv([RecvRequest::new(1, &[recv.slice(..5)])]) }.expect("post_recv failed");
    let mut batch = unsafe { qp.start_send() };
    batch.op().signaled().send(2, Payload::Inline(b"inrun"));
    batch.submit().expect("inline send submit failed");
    let comps = drain(&cq, 2);
    assert!(comps.iter().any(|c| c.wr_id() == 1), "missing recv");
    assert!(comps.iter().any(|c| c.wr_id() == 2), "missing send");
    assert_eq!(&recv.bytes()[..5], b"inrun");

    // Inline RDMA WRITE into a remote region.
    let dst = mr(&pd, 64);
    let remote = dst.remote().slice(..4);
    let mut batch = unsafe { qp.start_send() };
    batch
        .op()
        .signaled()
        .write(3, Payload::Inline(b"wxyz"), remote);
    batch.submit().expect("inline write submit failed");
    let comps = drain(&cq, 1);
    assert_eq!(comps[0].wr_id(), 3);
    assert_eq!(&dst.bytes()[..4], b"wxyz");
}

/// An inline payload longer than the inline capacity the queue pair was built for panics before
/// the provider copies it, for one buffer and for a list whose buffers each fit but whose total
/// does not. The panic aborts the open batch, so the queue pair still posts afterwards.
#[test]
#[ignore = "requires an RDMA device; run with `cargo test -- --ignored`"]
fn inline_capacity_is_enforced() {
    use std::io::IoSlice;
    use std::panic::{AssertUnwindSafe, catch_unwind};

    let ctx = open_test_device();
    let cq = ctx.create_cq(16).build().expect("failed to create CQ");
    let pd = ctx.alloc_pd().expect("failed to allocate PD");
    // With four entries, Soft-RoCE grants 64 bytes of inline room (the larger of 16 bytes per entry
    // and the inline data asked for), so the checks below hold payloads to the request, not the grant.
    let mut qp = connect_self::<Rc>(&pd, &cq, gid_index(&ctx), |builder| {
        builder
            .set_max_inline_data(16)
            .set_max_send_sge(4)
            .set_access_flags(AccessFlags::PERMISSIVE);
    });
    let (_, init) = qp
        .query(QueuePairAttributeMask::STATE)
        .expect("failed to query the queue pair");
    assert!(
        init.max_inline_data >= 16,
        "granted inline capacity {} is below the requested 16",
        init.max_inline_data
    );
    // The send path holds payloads to the requested capacity, whatever the device granted.
    let cap = 16;

    let too_long = vec![0u8; cap + 1];
    let half = vec![0u8; cap / 2 + 1];
    let halves = [IoSlice::new(&half), IoSlice::new(&half)];
    for payload in [Payload::Inline(&too_long), Payload::InlineList(&halves)] {
        let posted = catch_unwind(AssertUnwindSafe(|| {
            let mut batch = unsafe { qp.start_send() };
            batch.op().signaled().send(1, payload);
        }));
        let message = posted.expect_err("an inline payload over the capacity was posted");
        assert!(
            panic_message(&message).contains("inline capacity of 16 bytes"),
            "{}",
            panic_message(&message)
        );
    }

    let recv = mr(&pd, cap);
    unsafe { qp.post_recv([RecvRequest::new(2, &[recv.slice(..)])]) }.expect("post_recv failed");
    let fits = vec![7u8; cap];
    let mut batch = unsafe { qp.start_send() };
    batch.op().signaled().send(3, Payload::Inline(&fits));
    batch.submit().expect("inline send submit failed");
    let mut ids: Vec<u64> = drain(&cq, 2).iter().map(Completed::wr_id).collect();
    ids.sort_unstable();
    assert_eq!(ids, [2, 3], "only the send that fits completed");
    assert_eq!(&recv.bytes()[..cap], &fits[..]);
}

/// A scatter/gather list with more entries than the queue pair was built for panics before the
/// provider writes it, including a single entry on a queue pair built for none (which mlx5's
/// single-entry setter would write past the work request).
#[test]
#[ignore = "requires an RDMA device; run with `cargo test -- --ignored`"]
fn send_sge_capacity_is_enforced() {
    use std::panic::{AssertUnwindSafe, catch_unwind};

    let ctx = open_test_device();
    let cq = ctx.create_cq(16).build().expect("failed to create CQ");
    let pd = ctx.alloc_pd().expect("failed to allocate PD");
    let mr = pd
        .allocate(16, AccessFlags::PERMISSIVE)
        .expect("failed to register MR");
    let one = [mr.slice(..8)];
    let two = [mr.slice(..8), mr.slice(8..)];
    // The last case asks for 64 bytes of inline data as well, for which Soft-RoCE grants four
    // entries: the list is still held to the one entry asked for.
    for (max_send_sge, sges, max_inline_data) in
        [(0, &one[..], 0), (1, &two[..], 0), (1, &two[..], 64)]
    {
        let mut qp = connect_self::<Rc>(&pd, &cq, gid_index(&ctx), |builder| {
            builder
                .set_max_send_sge(max_send_sge)
                .set_max_inline_data(max_inline_data);
        });
        let posted = catch_unwind(AssertUnwindSafe(|| {
            let mut batch = unsafe { qp.start_send() };
            batch.op().signaled().send(1, sges);
        }));
        let Err(message) = posted else {
            panic!(
                "{} entries were posted to a queue pair built for {max_send_sge}",
                sges.len()
            );
        };
        assert!(
            panic_message(&message)
                .contains(&format!("capacity of {max_send_sge} per send work request")),
            "{}",
            panic_message(&message)
        );
    }
}

/// A queue pair created on an explicitly chosen port (port 1) connects and transfers data. The test
/// device has a single port, so this exercises the port-threading path rather than a second port.
#[test]
#[ignore = "requires an RDMA device; run with `cargo test -- --ignored`"]
fn queue_pair_on_explicit_port() {
    let ctx = open_test_device();
    let cq = ctx.create_cq(16).build().expect("failed to create CQ");
    let pd = ctx.alloc_pd().expect("failed to allocate PD");

    let mut qp = connect_self::<Rc>(&pd, &cq, gid_index(&ctx), |builder| {
        builder.set_access_flags(AccessFlags::PERMISSIVE);
    });

    let recv = mr(&pd, 64);
    let mut send = mr(&pd, 64);
    send.bytes_mut()[..4].copy_from_slice(b"port");

    unsafe { qp.post_recv([RecvRequest::new(1, &[recv.slice(..4)])]) }.expect("post_recv failed");
    let mut batch = unsafe { qp.start_send() };
    batch.op().signaled().send(2, &[send.slice(..4)]);
    batch.submit().expect("send failed");

    let comps = drain(&cq, 2);
    assert!(comps.iter().any(|c| c.wr_id() == 1), "missing recv");
    assert!(comps.iter().any(|c| c.wr_id() == 2), "missing send");
    assert_eq!(&recv.bytes()[..4], b"port");
}

/// The device clock and per-completion hardware timestamps.
///
/// Both are optional device features: Soft-RoCE implements neither, so there the test asserts the
/// refusal, and any other device under test must provide them (see `optional_feature`).
#[test]
#[ignore = "requires an RDMA device; run with `cargo test -- --ignored`"]
fn completion_timestamps() {
    let ctx = open_test_device();

    if let Some(clock) = optional_feature(&ctx, "the device clock", ctx.query_rt_values_ex()) {
        let _ticks: u64 = clock.ticks();
    }

    let Some(cq) = optional_feature(
        &ctx,
        "completion timestamps",
        ctx.create_cq(16)
            .set_wc_fields(WcFields::COMPLETION_TIMESTAMP)
            .build(),
    ) else {
        return;
    };
    let pd = ctx.alloc_pd().expect("failed to allocate PD");
    let mut qp = connect_self::<Rc>(&pd, &cq, gid_index(&ctx), |builder| {
        builder.set_access_flags(AccessFlags::PERMISSIVE);
    });

    let recv = mr(&pd, 64);
    let mut send = mr(&pd, 64);
    send.bytes_mut()[..4].copy_from_slice(b"time");
    unsafe { qp.post_recv([RecvRequest::new(1, &[recv.slice(..4)])]) }.expect("post_recv failed");
    let mut batch = unsafe { qp.start_send() };
    batch.op().signaled().send(2, &[send.slice(..4)]);
    batch.submit().expect("send failed");

    // Each completion carries a hardware timestamp; reading it must succeed (not panic).
    let mut stamps = Vec::new();
    let arrived = poll_until(&cq, |wc| {
        stamps.push(wc.completion_timestamp());
        stamps.len() == 2
    });
    assert!(arrived, "timed out waiting for completions");
    // Timestamps are raw HCA-clock readings; their difference is a tick count.
    let earliest = *stamps.iter().min().expect("have completions");
    let latest = *stamps.iter().max().expect("have completions");
    let _delta: u64 = latest - earliest;
}

/// The extended work-completion accessors: the always-available GRH flag, the source LID, service
/// level, and DLID path bits requested through the completion-queue builder, and the optional
/// packet-classification fields.
#[test]
#[ignore = "requires an RDMA device; run with `cargo test -- --ignored`"]
fn extended_wc_fields() {
    let ctx = open_test_device();

    let cq = ctx
        .create_cq(16)
        .set_wc_fields(WcFields::SLID | WcFields::SL | WcFields::DLID_PATH_BITS)
        .build()
        .expect("failed to create a CQ with the addressing fields");

    let pd = ctx.alloc_pd().expect("failed to allocate PD");
    let mut qp = connect_self::<Rc>(&pd, &cq, gid_index(&ctx), |builder| {
        builder.set_access_flags(AccessFlags::PERMISSIVE);
    });

    let recv = mr(&pd, 64);
    let mut send = mr(&pd, 64);
    send.bytes_mut()[..4].copy_from_slice(b"wcfl");
    unsafe { qp.post_recv([RecvRequest::new(1, &[recv.slice(..4)])]) }.expect("post_recv failed");
    let mut batch = unsafe { qp.start_send() };
    batch.op().signaled().send(2, &[send.slice(..4)]);
    batch.submit().expect("send failed");

    // Exercise the accessors on each completion. The addressing values are device-defined (and zero
    // on RoCE), so just ensure the reads succeed; an RC completion never carries a GRH.
    let mut seen = 0;
    let arrived = poll_until(&cq, |wc| {
        let _ = wc.wc_flags();
        let _ = wc.has_grh();
        let _ = wc.slid();
        let _ = wc.sl();
        let _ = wc.dlid_path_bits();
        assert_eq!(
            wc.invalidated_rkey(),
            None,
            "a plain send invalidates nothing"
        );
        let raw = wc.as_raw();
        assert!(!raw.is_null());
        assert_eq!(unsafe { (*raw).wr_id }, wc.wr_id());
        seen += 1;
        seen == 2
    });
    assert!(arrived, "timed out waiting for completions");
    assert!(
        cq.capacity() >= 16,
        "the device grants at least what was asked"
    );

    // The packet-classification fields exist only on hardware that classifies packets (not on
    // Soft-RoCE, see `optional_feature`).
    if let Some(cq) = optional_feature(
        &ctx,
        "packet-classification completion fields",
        ctx.create_cq(16)
            .set_wc_fields(WcFields::CVLAN | WcFields::FLOW_TAG)
            .build(),
    ) {
        let mut qp =
            connect_self::<Rc>(&pd, &cq, gid_index(&ctx), generous(AccessFlags::PERMISSIVE));
        unsafe { qp.post_recv([RecvRequest::new(1, &[recv.slice(..4)])]) }
            .expect("post_recv failed");
        let mut batch = unsafe { qp.start_send() };
        batch.op().signaled().send(2, &[send.slice(..4)]);
        batch.submit().expect("send failed");
        let mut seen = 0;
        let arrived = poll_until(&cq, |wc| {
            let _ = wc.cvlan();
            let _ = wc.flow_tag();
            seen += 1;
            seen == 2
        });
        assert!(arrived, "timed out waiting for completions");
    }
}

/// The source LID is requested like the other optional fields: reading it from a queue that did not
/// request it panics, naming the field, instead of reading zero.
#[test]
#[ignore = "requires an RDMA device; run with `cargo test -- --ignored`"]
#[should_panic(expected = "completion queue did not request the source LID")]
fn unrequested_source_lid_panics() {
    let mut lb = loopback();
    let recv = mr(&lb.pd, 16);
    let mut send = mr(&lb.pd, 16);
    send.bytes_mut()[..4].copy_from_slice(b"slid");
    unsafe { lb.qp.post_recv([RecvRequest::new(1, &[recv.slice(..4)])]) }
        .expect("post_recv failed");
    let mut batch = unsafe { lb.qp.start_send() };
    batch.op().signaled().send(2, &[send.slice(..4)]);
    batch.submit().expect("send failed");
    let arrived = poll_until(&lb.cq, |wc| {
        let _ = wc.slid();
        true
    });
    assert!(arrived, "timed out waiting for a completion");
}

/// The completion channel exposes a descriptor and arm/consume hooks for event-driven polling.
#[test]
#[ignore = "requires an RDMA device; run with `cargo test -- --ignored`"]
fn event_driven_completion() {
    use std::os::fd::AsRawFd;

    let ctx = open_test_device();
    let channel = ctx
        .create_comp_channel()
        .expect("failed to create completion channel");
    // The completion channel is backed by a real (non-blocking) descriptor an event loop can wait on.
    assert!(
        channel.as_raw_fd() >= 0,
        "completion channel should expose an fd"
    );

    let cq = ctx
        .create_cq(64)
        .set_comp_channel(&channel)
        .build()
        .expect("failed to create completion queue");
    assert_eq!(
        cq.comp_channel().expect("built with a channel").as_raw_fd(),
        channel.as_raw_fd()
    );
    let pd = ctx
        .alloc_pd()
        .expect("failed to allocate protection domain");
    let mut qp = connect_self::<Rc>(&pd, &cq, gid_index(&ctx), generous(AccessFlags::PERMISSIVE));

    let mut recv = mr(&pd, 64);
    let mut send = mr(&pd, 64);
    send.bytes_mut()[..5].copy_from_slice(b"hello");

    // Arm the queue before posting so the completions raise a notification on the descriptor.
    cq.req_notify(false)
        .expect("failed to arm the completion queue");
    unsafe { qp.post_recv([RecvRequest::new(1, &[recv.slice(..5)])]) }.expect("post_recv failed");
    let mut batch = unsafe { qp.start_send() };
    batch.op().signaled().send(2, &[send.slice(..5)]);
    batch.submit().expect("send failed");

    // A real event loop would await readability of the descriptor; here we consume the notification
    // as soon as it arrives. `poll_event` reads the (non-blocking) channel and acknowledges for us.
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut notified = false;
    while Instant::now() < deadline {
        if channel.poll_event().expect("poll_event failed").is_some() {
            notified = true;
            break;
        }
        std::thread::yield_now();
    }
    assert!(
        notified,
        "expected a completion notification on the channel"
    );

    // The completions themselves are drained through the normal poll path.
    let comps = drain(&cq, 2);
    assert!(
        comps.iter().any(|wc| wc.wr_id() == 1),
        "missing recv completion"
    );
    assert!(
        comps.iter().any(|wc| wc.wr_id() == 2),
        "missing send completion"
    );
    assert_eq!(&recv.bytes_mut()[..5], b"hello");
}

/// Device transport type, single-GID query, and GID net-device names are all reported.
#[test]
#[ignore = "requires an RDMA device; run with `cargo test -- --ignored`"]
fn gid_and_device_introspection() {
    // Select the same device `open_test_device` would, so we can read its transport type first.
    let devices = ibverbs::devices().expect("failed to list RDMA devices");
    let device = test_device(&devices);
    // RoCE (including Soft-RoCE) presents the InfiniBand transport.
    assert_eq!(device.transport_type(), TransportType::Ib);

    let ctx = device.open().expect("failed to open the RDMA device");

    // A single GID query returns the same GID as the matching full-table entry.
    let table = ctx.gid_table().expect("failed to read GID table");
    let entry = table.first().expect("expected at least one GID entry");
    let gid = ctx
        .query_gid(entry.port_num, entry.gid_index)
        .expect("query_gid failed");
    assert_eq!(gid, entry.gid);

    // Every GID bound to a net device resolves to that device's name.
    for entry in &table {
        if entry.ndev_ifindex != 0 {
            assert!(
                entry.netdev_name().is_some(),
                "expected a net-device name for ifindex {}",
                entry.ndev_ifindex
            );
        }
    }
}

/// An empty slot of the GID table is refused with `ENODATA`, as `ibv_query_gid_ex` reports it,
/// rather than returned as the all-zero GID `ibv_query_gid` fills in.
#[test]
#[ignore = "requires an RDMA device; run with `cargo test -- --ignored`"]
fn empty_gid_slot_is_refused() {
    let ctx = open_test_device();
    let len = ctx.query_port(1).expect("failed to query port").gid_tbl_len;
    let table = ctx.gid_table().expect("failed to read GID table");
    let used = |index: u32| {
        table
            .iter()
            .any(|e| e.port_num == 1 && e.gid_index == index)
    };
    // Soft-RoCE's table has 1024 slots, of which an interface's addresses use a few.
    let Some(empty) = (0..len.max(0) as u32).find(|&index| !used(index)) else {
        eprintln!("every GID slot of port 1 is in use; nothing to check");
        return;
    };
    match ctx.query_gid(1, empty) {
        Err(Error::QueryGid { source, .. }) => {
            assert_eq!(source.raw_os_error(), Some(nix::libc::ENODATA), "{source}");
        }
        other => panic!("expected ENODATA for empty GID slot {empty}, got {other:?}"),
    }
}

/// `query` and `modify` inspect and change a queue pair's attributes after `handshake`.
#[test]
#[ignore = "requires an RDMA device; run with `cargo test -- --ignored`"]
fn modify_and_query_queue_pair() {
    // `loopback()` builds an RC queue pair and drives it to RTS via `handshake`. The general
    // `query`/`modify` API then lets us inspect and change it afterwards.
    let mut lb = loopback();

    // Query the attributes the handshake negotiated. Because the queue pair is connected to its own
    // endpoint, its destination QP number is its own.
    let mask = QueuePairAttributeMask::STATE
        | QueuePairAttributeMask::CUR_STATE
        | QueuePairAttributeMask::DEST_QPN
        | QueuePairAttributeMask::SQ_PSN;
    let (attr, init) = lb.qp.query(mask).expect("failed to query the queue pair");
    assert_eq!(attr.state(), QueuePairState::ReadyToSend);
    assert_eq!(attr.dest_qp_num(), lb.qp.qp_num());
    assert!(init.max_send_wr >= 16);

    // An illegal transition (RTS -> INIT) is reported precisely.
    let mut to_init = QueuePairAttribute::new();
    to_init.set_state(QueuePairState::Init);
    match lb.qp.modify(&to_init) {
        Err(Error::InvalidQueuePairTransition { current, next, .. }) => {
            assert_eq!(current, QueuePairState::ReadyToSend);
            assert_eq!(next, QueuePairState::Init);
        }
        other => panic!("expected InvalidQueuePairTransition, got {other:?}"),
    }

    // A legal transition (any state -> ERR) succeeds, and the change is visible to a later query.
    let mut to_err = QueuePairAttribute::new();
    to_err.set_state(QueuePairState::Error);
    lb.qp
        .modify(&to_err)
        .expect("failed to move the queue pair to ERR");
    let (attr, _) = lb
        .qp
        .query(QueuePairAttributeMask::STATE)
        .expect("failed to re-query the queue pair");
    assert_eq!(attr.state(), QueuePairState::Error);
}

/// `into_queue_pair` plus `modify` lets you drive a queue pair through its states by hand, the
/// raw path that the datagram transports' `activate` wraps.
#[test]
#[ignore = "requires an RDMA device; run with `cargo test -- --ignored`"]
fn manual_bringup_via_modify() {
    let ctx = open_test_device();
    let cq = ctx.create_cq(16).build().expect("failed to create CQ");
    let pd = ctx.alloc_pd().expect("failed to allocate PD");

    // Build a UD queue pair but do not activate it; take the still-RESET queue pair to drive by hand.
    let prepared = pd
        .create_qp::<Ud>(&cq, &cq, 1)
        .build()
        .expect("failed to build QP");
    let mut qp = prepared.into_queue_pair();

    const QKEY: u32 = 0x1111_1111;

    // RESET -> INIT: associate the port, partition key, and Q_Key.
    let mut init = QueuePairAttribute::new();
    init.set_state(QueuePairState::Init)
        .set_pkey_index(0)
        .set_port(1)
        .set_qkey(QKEY);
    qp.modify(&init).expect("RESET -> INIT failed");

    // INIT -> RTR.
    let mut rtr = QueuePairAttribute::new();
    rtr.set_state(QueuePairState::ReadyToReceive);
    qp.modify(&rtr).expect("INIT -> RTR failed");

    // RTR -> RTS.
    let mut rts = QueuePairAttribute::new();
    rts.set_state(QueuePairState::ReadyToSend).set_sq_psn(0);
    qp.modify(&rts).expect("RTR -> RTS failed");

    // The hand-driven queue pair reached RTS with the Q_Key we set.
    let (attr, _) = qp
        .query(QueuePairAttributeMask::STATE | QueuePairAttributeMask::QKEY)
        .expect("query failed");
    assert_eq!(attr.state(), QueuePairState::ReadyToSend);
    assert_eq!(attr.qkey(), QKEY);
}

/// Gathered inline SEND and inline RDMA WRITE assemble their payloads from several buffers, with no
/// registered source region.
#[test]
#[ignore = "requires an RDMA device; run with `cargo test -- --ignored`"]
fn inline_send_list() {
    use std::io::IoSlice;

    let ctx = open_test_device();
    let cq = ctx.create_cq(16).build().expect("failed to create CQ");
    let pd = ctx.alloc_pd().expect("failed to allocate PD");

    let mut qp = connect_self::<Rc>(&pd, &cq, gid_index(&ctx), |builder| {
        builder
            .set_max_inline_data(64)
            .set_access_flags(AccessFlags::PERMISSIVE);
    });

    // Gathered inline SEND: the payload is assembled from three separate stack buffers.
    let recv = mr(&pd, 64);
    unsafe { qp.post_recv([RecvRequest::new(1, &[recv.slice(..9)])]) }.expect("post_recv failed");
    let bufs = [
        IoSlice::new(b"ab"),
        IoSlice::new(b"cde"),
        IoSlice::new(b"fghi"),
    ];
    let mut batch = unsafe { qp.start_send() };
    batch.op().signaled().send(2, Payload::InlineList(&bufs));
    batch.submit().expect("inline send-list submit failed");
    let comps = drain(&cq, 2);
    let recv_len = comps
        .iter()
        .find(|c| c.wr_id() == 1)
        .expect("missing recv")
        .len();
    assert!(comps.iter().any(|c| c.wr_id() == 2), "missing send");
    // Soft-RoCE before rdma-core 63.1 never accumulated the gathered length in
    // `wr_set_inline_data_list`, and so sent an empty message.
    assert_eq!(
        recv_len, 9,
        "gathered inline send delivered a partial payload"
    );
    assert_eq!(&recv.bytes()[..9], b"abcdefghi");

    // Gathered inline RDMA WRITE into a remote region.
    let dst = mr(&pd, 64);
    let remote = dst.remote().slice(..6);
    let parts = [IoSlice::new(b"uvw"), IoSlice::new(b"xyz")];
    let mut batch = unsafe { qp.start_send() };
    batch
        .op()
        .signaled()
        .write(3, Payload::InlineList(&parts), remote);
    batch.submit().expect("inline write-list submit failed");
    let comps = drain(&cq, 1);
    assert_eq!(comps[0].wr_id(), 3);
    assert_eq!(&dst.bytes()[..6], b"uvwxyz");
}

/// The extended device query returns at least the base attributes, and its typed accessors decode
/// without failing even on a provider (such as Soft-RoCE) that lacks the extended verb.
#[test]
#[ignore = "requires an RDMA device; run with `cargo test -- --ignored`"]
fn query_device_extended() {
    let ctx = open_test_device();

    let basic = ctx.query_device().expect("query_device failed");
    let ex = ctx.query_device_ex().expect("query_device_ex failed");

    // The base attributes carried by `orig()` match the plain query.
    assert_eq!(ex.orig().node_guid(), basic.node_guid());
    assert_eq!(ex.orig().max_qp, basic.max_qp);

    // The extended accessors decode without panicking; they read back zero on a provider that does
    // not implement the extended verb (the C inline's legacy fallback fills only the base fields).
    let _ = ex.completion_timestamp_mask();
    let _ = ex.hca_core_clock_khz();
    let _ = ex.pci_atomic_caps();
    let _ = ex.packet_pacing_caps();
    let _ = ex.raw_packet_caps();
    let _ = ex.max_device_memory();

    // The Debug impl renders the wrapper and its nested base attributes.
    let dbg = format!("{ex:?}");
    assert!(
        dbg.contains("DeviceAttrEx") && dbg.contains("DeviceAttr {"),
        "{dbg}"
    );
}

/// The `Debug` impls on `Device`, `DeviceAttr`, and `PortAttr` render the device's real attributes,
/// and `fw_ver` decodes the firmware string without the caller touching raw pointers.
#[test]
#[ignore = "requires an RDMA device; run with `cargo test -- --ignored`"]
fn debug_formatting() {
    let devices = ibverbs::devices().expect("failed to list RDMA devices");
    let device = test_device(&devices);
    assert!(format!("{device:?}").contains("Device"), "{device:?}");

    let ctx = device.open().expect("failed to open the RDMA device");
    let attr = ctx.query_device().expect("query_device failed");
    let attr_dbg = format!("{attr:?}");
    assert!(
        attr_dbg.contains("DeviceAttr") && attr_dbg.contains("fw_ver"),
        "{attr_dbg}"
    );
    let _ = attr.fw_ver();

    let port = ctx.query_port(1).expect("query_port failed");
    assert!(format!("{port:?}").contains("PortAttr"), "{port:?}");
}

/// Two completion queues share one completion channel, so a single file descriptor carries
/// notifications for both. Drive them through the channel and demultiplex by the user-data value each
/// queue was built with.
#[test]
#[ignore = "requires an RDMA device; run with `cargo test -- --ignored`"]
fn shared_completion_channel() {
    use std::collections::HashSet;
    use std::os::fd::AsRawFd;

    let ctx = open_test_device();
    let channel = ctx
        .create_comp_channel()
        .expect("failed to create completion channel");

    // Distinct user-data values let `CompletionChannel::poll_event` say which queue a notification is
    // for.
    const CTX_A: u64 = 1;
    const CTX_B: u64 = 2;
    let cq_a = ctx
        .create_cq(16)
        .set_comp_channel(&channel)
        .set_user_data(CTX_A)
        .build()
        .expect("failed to build first completion queue");
    let cq_b = ctx
        .create_cq(16)
        .set_comp_channel(&channel)
        .set_user_data(CTX_B)
        .build()
        .expect("failed to build second completion queue");

    // The point of sharing: both queues and the channel expose the very same descriptor.
    assert_eq!(
        cq_a.comp_channel().expect("has a channel").as_raw_fd(),
        channel.as_raw_fd()
    );
    assert_eq!(
        cq_b.comp_channel().expect("has a channel").as_raw_fd(),
        channel.as_raw_fd()
    );

    let pd = ctx.alloc_pd().expect("failed to allocate pd");
    let mut qp_a = connect_self::<Rc>(
        &pd,
        &cq_a,
        gid_index(&ctx),
        generous(AccessFlags::PERMISSIVE),
    );
    let mut qp_b = connect_self::<Rc>(
        &pd,
        &cq_b,
        gid_index(&ctx),
        generous(AccessFlags::PERMISSIVE),
    );

    let mut recv_a = mr(&pd, 16);
    let mut recv_b = mr(&pd, 16);
    let mut send_a = mr(&pd, 16);
    let mut send_b = mr(&pd, 16);
    send_a.bytes_mut()[..4].copy_from_slice(b"aaaa");
    send_b.bytes_mut()[..4].copy_from_slice(b"bbbb");

    unsafe { qp_a.post_recv([RecvRequest::new(10, &[recv_a.slice(..4)])]) }.expect("post_recv a");
    unsafe { qp_b.post_recv([RecvRequest::new(20, &[recv_b.slice(..4)])]) }.expect("post_recv b");

    // Arm both queues before posting, so the completions raise notifications on the shared channel.
    cq_a.req_notify(false).expect("arm a");
    cq_b.req_notify(false).expect("arm b");

    let mut batch = unsafe { qp_a.start_send() };
    batch.op().signaled().send(11, &[send_a.slice(..4)]);
    batch.submit().expect("send a");
    let mut batch = unsafe { qp_b.start_send() };
    batch.op().signaled().send(21, &[send_b.slice(..4)]);
    batch.submit().expect("send b");

    // Drive completions off the one channel, demultiplexing by context.
    let mut a = HashSet::new();
    let mut b = HashSet::new();
    let mut contexts_seen = HashSet::new();
    let deadline = Instant::now() + Duration::from_secs(5);
    while a.len() < 2 || b.len() < 2 {
        assert!(Instant::now() < deadline, "timed out: a={a:?} b={b:?}");
        match channel
            .wait_event(Some(Duration::from_millis(100)))
            .expect("channel wait")
        {
            None => continue,
            Some(context) => {
                contexts_seen.insert(context);
                let (cq, ids) = match context {
                    CTX_A => (&cq_a, &mut a),
                    CTX_B => (&cq_b, &mut b),
                    other => panic!("unexpected completion-queue context {other}"),
                };
                // Re-arm before draining so a completion racing in is not missed.
                cq.req_notify(false).expect("re-arm");
                let mut completions = cq.poll().expect("poll");
                while let Some(wc) = completions.next() {
                    assert!(wc.ok().is_ok(), "work request {} failed", wc.wr_id());
                    ids.insert(wc.wr_id());
                }
            }
        }
    }

    assert!(
        contexts_seen.contains(&CTX_A) && contexts_seen.contains(&CTX_B),
        "both queues should have notified on the shared channel: {contexts_seen:?}"
    );
    assert_eq!(a, HashSet::from([10, 11]), "first queue's completions");
    assert_eq!(b, HashSet::from([20, 21]), "second queue's completions");
    assert_eq!(&recv_a.bytes_mut()[..4], b"aaaa");
    assert_eq!(&recv_b.bytes_mut()[..4], b"bbbb");

    // A queue built without a channel has none to reach.
    let bare = ctx
        .create_cq(16)
        .build()
        .expect("failed to build channel-less completion queue");
    assert!(
        bare.comp_channel().is_none(),
        "a queue without set_comp_channel has no channel"
    );
}

/// Handshaking toward a remote GID that nobody answers fails with the RoCE routing diagnostic
/// (the provider resolves the route during the RTR transition, and a bare "connection timed out"
/// points debugging at the wrong layer).
#[test]
#[ignore = "requires an RDMA device; run with `cargo test -- --ignored`"]
fn roce_route_failure_diagnostic() {
    let ctx = open_test_device();
    let cq = ctx.create_cq(16).build().expect("failed to create CQ");
    let pd = ctx.alloc_pd().expect("failed to allocate PD");
    let prepared = pd
        .create_qp::<Rc>(&cq, &cq, 1)
        .set_gid_index(gid_index(&ctx))
        .build()
        .expect("failed to build QP");

    // A link-local address derived from nothing on this network: neighbor discovery cannot
    // resolve it, so the RTR transition fails.
    let mut endpoint = prepared.endpoint().expect("failed to read endpoint");
    endpoint.gid = Some(ibverbs::Gid::from([
        0xfe, 0x80, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0xde, 0xad, 0xbe, 0xef,
    ]));

    match prepared.handshake(endpoint) {
        Err(Error::ModifyQueuePair(e)) if e.raw_os_error().is_none() => {
            // The wrapped diagnostic: points at RoCE routing and names the local GID index.
            assert!(e.to_string().contains("RoCE"), "{e}");
            assert!(e.to_string().contains("index 1"), "{e}");
        }
        Err(Error::ModifyQueuePair(e)) => {
            // Some providers report a different errno for an unresolvable neighbor; the
            // diagnostic only wraps timeouts and unreachable-network errors.
            eprintln!("provider reported {e} instead of a route timeout");
        }
        Err(other) => panic!("unexpected error kind: {other:?}"),
        Ok(_) => panic!("handshake to an unanswerable GID unexpectedly succeeded"),
    }
}

/// `routable_gid` names an entry of the port's GID table, and reports a port without entries.
#[test]
#[ignore = "requires an RDMA device; run with `cargo test -- --ignored`"]
fn routable_gid() {
    let ctx = open_test_device();
    let entry = ctx
        .routable_gid(1)
        .expect("failed to read the GID table")
        .expect("port 1 has a GID");
    assert_eq!(entry.port_num, 1);
    let table = ctx.gid_table().expect("failed to read the GID table");
    assert!(
        table
            .iter()
            .any(|e| e.port_num == 1 && e.gid_index == entry.gid_index && e.gid == entry.gid),
        "the routable entry comes from the table: {entry:?}"
    );
    assert!(
        ctx.routable_gid(250)
            .expect("failed to read the GID table")
            .is_none()
    );
}

/// A reliable connection defaults to as many outstanding RDMA reads and atomics as the device
/// supports, and the peer's handshake caps its initiator side to the advertised responder resources.
#[test]
#[ignore = "requires an RDMA device; run with `cargo test -- --ignored`"]
fn rd_atomic_defaults_follow_the_device() {
    let ctx = open_test_device();
    let dev = ctx.query_device().expect("failed to query device");
    let responder = dev.max_qp_rd_atom.min(255);
    let initiator = dev.max_qp_init_rd_atom.min(255);
    let mut lb = loopback();
    let (attr, _) = lb
        .qp
        .query(
            QueuePairAttributeMask::MAX_QP_RD_ATOMIC | QueuePairAttributeMask::MAX_DEST_RD_ATOMIC,
        )
        .expect("query");
    // Providers may round the limits up (Soft-RoCE to a power of two), never down.
    assert!(i32::from(attr.max_dest_rd_atomic()) >= responder);
    // Self-connected, so the initiator side is capped to this same device's responder resources.
    assert!(i32::from(attr.max_rd_atomic()) >= initiator.min(responder));

    // The endpoint advertises the responder resources, and the peer's handshake caps its initiator
    // side to them.
    let mut builder = lb.pd.create_qp::<Rc>(&lb.cq, &lb.cq, 1);
    builder.set_gid_index(gid_index(&ctx));
    let prepared = builder.build().expect("failed to build QP");
    let mut remote = prepared.endpoint().expect("failed to read endpoint");
    assert_eq!(i32::from(remote.max_dest_rd_atomic), responder);
    remote.max_dest_rd_atomic = 1;
    assert_eq!(prepared.rts_attributes(&remote).max_rd_atomic(), 1);
}

/// RoCE routes every packet by GID, so a handshake with an endpoint that carries none is refused
/// with a typed error rather than the kernel's bare `EINVAL`. (InfiniBand routes by LID, so there
/// is nothing to check on an InfiniBand port.)
#[test]
#[ignore = "requires an RDMA device; run with `cargo test -- --ignored`"]
fn roce_handshake_needs_a_gid() {
    let ctx = open_test_device();
    let port = ctx.query_port(1).expect("failed to query port");
    if port.link_layer() != LinkLayer::Ethernet {
        return;
    }
    let cq = ctx.create_cq(16).build().expect("failed to create CQ");
    let pd = ctx.alloc_pd().expect("failed to allocate PD");
    // No GID index, so the endpoint carries no GID.
    let prepared = pd
        .create_qp::<Rc>(&cq, &cq, 1)
        .build()
        .expect("failed to build QP");
    let endpoint = prepared.endpoint().expect("failed to read endpoint");
    assert!(endpoint.gid.is_none());
    match prepared.handshake(endpoint) {
        Err(Error::GidRequired) => {}
        other => panic!("expected GidRequired, got {:?}", other.err()),
    }
}

/// An address vector holds the source GID index in 8 bits, so routing from a higher index
/// (Soft-RoCE's GID table has 1024 entries) is refused rather than truncated to another entry.
#[test]
#[ignore = "requires an RDMA device; run with `cargo test -- --ignored`"]
fn gid_index_above_255_is_refused() {
    let ctx = open_test_device();
    let cq = ctx.create_cq(16).build().expect("failed to create CQ");
    let pd = ctx.alloc_pd().expect("failed to allocate PD");
    let remote = pd
        .create_qp::<Rc>(&cq, &cq, 1)
        .set_gid_index(gid_index(&ctx))
        .build()
        .expect("failed to build QP")
        .endpoint()
        .expect("failed to read endpoint");
    let prepared = pd
        .create_qp::<Rc>(&cq, &cq, 1)
        .set_gid_index(256 + gid_index(&ctx))
        .build()
        .expect("failed to build QP");
    match prepared.rtr_attributes(&remote) {
        Err(Error::ModifyQueuePair(e)) if e.kind() == std::io::ErrorKind::InvalidInput => {
            assert!(e.to_string().contains("above 255"), "{e}");
        }
        other => panic!(
            "expected an InvalidInput ModifyQueuePair, got {:?}",
            other.err()
        ),
    }
}

/// The attributes `handshake` applies are exposed, so a manual bring-up can start from them,
/// adjust one, and still reach a working queue pair.
#[test]
#[ignore = "requires an RDMA device; run with `cargo test -- --ignored`"]
fn manual_bringup_from_handshake_attributes() {
    let ctx = open_test_device();
    let cq = ctx.create_cq(16).build().expect("failed to create CQ");
    let pd = ctx.alloc_pd().expect("failed to allocate PD");
    let mut builder = pd.create_qp::<Rc>(&cq, &cq, 1);
    builder
        .set_gid_index(gid_index(&ctx))
        .set_access_flags(AccessFlags::LOCAL_WRITE | AccessFlags::REMOTE_WRITE);
    let prepared = builder.build().expect("failed to build QP");
    let endpoint = prepared.endpoint().expect("failed to read endpoint");

    let init = prepared.init_attributes();
    assert_eq!(init.state(), QueuePairState::Init);
    assert!(init.mask().contains(QueuePairAttributeMask::ACCESS_FLAGS));
    let mut rtr = prepared.rtr_attributes(&endpoint).expect("rtr attributes");
    assert_eq!(rtr.dest_qp_num(), endpoint.qp_num);
    assert_eq!(rtr.rq_psn(), endpoint.psn);
    // Adjust one attribute on the way: a shorter RNR timer than the builder's default.
    rtr.set_min_rnr_timer(RnrTimer::at_least(Duration::from_micros(10)));
    let mut rts = prepared.rts_attributes(&endpoint);
    assert_eq!(rts.sq_psn(), endpoint.psn);
    rts.set_retry_count(3);

    let mut qp = prepared.into_queue_pair();
    for attr in [&init, &rtr, &rts] {
        qp.modify(attr).expect("manual transition");
    }
    let (attr, _) = qp
        .query(
            QueuePairAttributeMask::STATE
                | QueuePairAttributeMask::RETRY_CNT
                | QueuePairAttributeMask::MIN_RNR_TIMER,
        )
        .expect("query");
    assert_eq!(attr.state(), QueuePairState::ReadyToSend);
    assert_eq!(attr.retry_count(), 3);
    assert_eq!(attr.min_rnr_timer().duration(), Duration::from_micros(10));

    // And the result moves data.
    let recv = mr(&pd, 16);
    let mut send = mr(&pd, 16);
    send.bytes_mut()[..4].copy_from_slice(b"attr");
    unsafe { qp.post_recv([RecvRequest::new(1, &[recv.slice(..4)])]) }.expect("post_recv");
    let mut batch = unsafe { qp.start_send() };
    batch.op().signaled().send(2, &[send.slice(..4)]);
    batch.submit().expect("send");
    drain(&cq, 2);
    assert_eq!(&recv.bytes()[..4], b"attr");
}

/// A queue pair created with only SEND requested (no RDMA or atomics) still moves two-sided
/// traffic, and the builder reports the effective set of operations.
#[test]
#[ignore = "requires an RDMA device; run with `cargo test -- --ignored`"]
fn send_ops_subset() {
    let ctx = open_test_device();
    let cq = ctx.create_cq(16).build().expect("failed to create CQ");
    let pd = ctx.alloc_pd().expect("failed to allocate PD");
    let mut qp = connect_self::<Rc>(&pd, &cq, gid_index(&ctx), |builder| {
        let default = builder.send_ops().expect("failed to read the default");
        assert!(
            default.contains(SendOps::SEND | SendOps::RDMA_READ | SendOps::ATOMIC_FETCH_AND_ADD),
            "an RC queue pair requests the full set by default: {default:?}"
        );
        builder.set_send_ops(SendOps::SEND);
        assert_eq!(builder.send_ops().ok(), Some(SendOps::SEND));
    });

    let recv = mr(&pd, 16);
    let mut send = mr(&pd, 16);
    send.bytes_mut()[..4].copy_from_slice(b"only");
    unsafe { qp.post_recv([RecvRequest::new(1, &[recv.slice(..4)])]) }.expect("post_recv failed");
    let mut batch = unsafe { qp.start_send() };
    batch.op().signaled().send(2, &[send.slice(..4)]);
    batch.submit().expect("send failed");
    drain(&cq, 2);
    assert_eq!(&recv.bytes()[..4], b"only");
}

/// A UD queue pair answers a datagram through the route derived from the receive completion and
/// its GRH, in both completion forms: the classic `ibv_wc` from `poll_into`, and the lazily read
/// `WorkCompletion` from `poll`. Only on InfiniBand does the queue request the source LID and
/// service level, which RoCE does not route by.
#[test]
#[ignore = "requires an RDMA device; run with `cargo test -- --ignored`"]
fn reply_through_address_handle_from_wc() {
    let ctx = open_test_device();
    let port = ctx.query_port(1).expect("failed to query port");
    let addressing = if port.link_layer() == LinkLayer::Ethernet {
        WcFields::empty()
    } else {
        WcFields::SLID | WcFields::SL
    };
    let cq = ctx
        .create_cq(16)
        .set_wc_fields(addressing)
        .build()
        .expect("failed to create CQ");
    let pd = ctx.alloc_pd().expect("failed to allocate PD");
    let gid_index = gid_index(&ctx);
    const QKEY: u32 = 0x1234_5678;
    let (mut qp, endpoint) = activate_self(&pd, &cq, gid_index, QKEY);

    // The "request" goes to our own GID through an explicitly built address handle.
    let my_gid = endpoint.gid.expect("RoCE requires a GID");
    let mut request_attr = AddressHandleAttribute::new(1);
    request_attr.set_grh(my_gid, gid_index as u8, 64, 0);
    let request_ah = pd
        .create_address_handle(&request_attr)
        .expect("failed to create the request's address handle");

    let recv = mr(&pd, 2 * (Grh::LEN + 16));
    let mut send = mr(&pd, 32);
    send.bytes_mut()[..4].copy_from_slice(b"ask?");
    send.bytes_mut()[16..20].copy_from_slice(b"yes!");
    let (first, second) = (Grh::LEN + 16, 2 * (Grh::LEN + 16));

    // Round 1: request in, its completion read the classic way, reply out through the derived
    // route.
    unsafe { qp.post_recv([RecvRequest::new(1, &[recv.slice(..first)])]) }.expect("post_recv");
    let mut batch = unsafe { qp.start_send() };
    batch
        .to(&request_ah, endpoint.qp_num, QKEY)
        .signaled()
        .send(2, &[send.slice(..4)]);
    batch.submit().expect("UD send failed");
    let mut wcs = [ibverbs::Completion::default(); 4];
    let mut request_wc = None;
    let deadline = Instant::now() + Duration::from_secs(5);
    while request_wc.is_none() {
        for wc in cq.poll_into(&mut wcs).expect("poll_into failed") {
            assert!(wc.ok().is_ok(), "work request {} failed", wc.wr_id());
            if wc.wr_id() == 1 {
                request_wc = Some(*wc);
            }
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for the request"
        );
    }
    let request_wc = request_wc.unwrap();
    assert_eq!(&recv.bytes()[Grh::LEN..Grh::LEN + 4], b"ask?");
    let grh = Grh::from_bytes(recv.bytes()[..Grh::LEN].try_into().unwrap());
    assert_eq!(grh.dgid(), my_gid, "the datagram was addressed to our GID");
    assert_eq!(grh.sgid(), my_gid, "and sent from it too (loopback)");
    let reply_attr = AddressHandleAttribute::from_wc(&ctx, 1, &request_wc, Some(&grh))
        .expect("failed to derive the reply route");
    let reply_ah = pd
        .create_address_handle(&reply_attr)
        .expect("failed to create the reply's address handle");

    // Round 2: the reply arrives through that route; derive the next route from the lazily read
    // completion this time.
    unsafe { qp.post_recv([RecvRequest::new(3, &[recv.slice(first..second)])]) }
        .expect("post_recv");
    let mut batch = unsafe { qp.start_send() };
    batch
        .to(&reply_ah, request_wc.src_qp(), QKEY)
        .signaled()
        .send(4, &[send.slice(16..20)]);
    batch.submit().expect("UD reply failed");
    let mut next_attr = None;
    let deadline = Instant::now() + Duration::from_secs(5);
    while next_attr.is_none() {
        let mut completions = cq.poll().expect("poll failed");
        while let Some(wc) = completions.next() {
            wc.ok().expect("work request failed");
            if wc.wr_id() == 3 {
                assert!(wc.has_grh(), "a UD receive on RoCE carries a GRH");
                let grh =
                    Grh::from_bytes(recv.bytes()[first..first + Grh::LEN].try_into().unwrap());
                next_attr = Some(
                    AddressHandleAttribute::from_completion(&ctx, 1, &wc, Some(&grh))
                        .expect("failed to derive a route from the lazy completion"),
                );
            }
        }
        assert!(Instant::now() < deadline, "timed out waiting for the reply");
    }
    assert_eq!(
        &recv.bytes()[first + Grh::LEN..first + Grh::LEN + 4],
        b"yes!"
    );
    let _next_ah = pd
        .create_address_handle(&next_attr.unwrap())
        .expect("the derived route makes a valid address handle");
}

/// A completion without a GRH (a LID-routed InfiniBand datagram) still yields a route: libibverbs
/// reads the header before checking whether the completion reports one, so the crate must hand it
/// a header either way rather than a null pointer.
#[test]
#[ignore = "requires an RDMA device; run with `cargo test -- --ignored`"]
fn address_handle_from_completion_without_grh() {
    let ctx = open_test_device();
    // A default completion reports no flags, so no GRH.
    let wc = ibverbs::Completion::from(ibverbs::ffi::ibv_wc {
        slid: 7,
        sl: 3,
        ..Default::default()
    });
    assert_eq!((wc.slid(), wc.sl(), wc.has_grh()), (7, 3, false));
    AddressHandleAttribute::from_wc(&ctx, 1, &wc, None)
        .expect("a completion without a GRH derives a local route");
    let unread = Grh::from_bytes(&[0; Grh::LEN]);
    AddressHandleAttribute::from_wc(&ctx, 1, &wc, Some(&unread))
        .expect("a header given alongside a GRH-less completion is left unread");
}

/// `handshake_with` and `activate_with` run their hook while the queue pair is in `INIT`, so the
/// receives posted from it are in place before the queue pair can receive.
#[test]
#[ignore = "requires an RDMA device; run with `cargo test -- --ignored`"]
fn bring_up_hooks_post_the_first_receives() {
    let ctx = open_test_device();
    let cq = ctx.create_cq(16).build().expect("failed to create CQ");
    let pd = ctx.alloc_pd().expect("failed to allocate PD");
    let gid_index = gid_index(&ctx);
    let payload = b"early";
    let mut send = mr(&pd, 64);
    send.bytes_mut()[..payload.len()].copy_from_slice(payload);
    let completed = |n| {
        let mut wr_ids: Vec<u64> = drain(&cq, n).iter().map(Completed::wr_id).collect();
        wr_ids.sort_unstable();
        wr_ids
    };

    // A reliable connection to itself.
    let reliable = || {
        let prepared = pd
            .create_qp::<Rc>(&cq, &cq, 1)
            .set_gid_index(gid_index)
            .build()
            .expect("failed to build queue pair");
        let endpoint = prepared.endpoint().expect("failed to read local endpoint");
        (prepared, endpoint)
    };
    let mut recv = mr(&pd, 64);
    let (prepared, endpoint) = reliable();
    let mut qp = prepared
        .handshake_with(endpoint, |qp| unsafe {
            qp.post_recv([RecvRequest::new(1, &[recv.slice(..payload.len())])])
        })
        .expect("handshake_with failed");
    let mut batch = unsafe { qp.start_send() };
    batch
        .op()
        .signaled()
        .send(2, &[send.slice(..payload.len())]);
    batch.submit().expect("send failed");
    assert_eq!(completed(2), [1, 2]);
    assert_eq!(&recv.bytes_mut()[..payload.len()], payload);

    // A hook that fails abandons the bring-up with its error.
    let (prepared, endpoint) = reliable();
    assert!(matches!(
        prepared.handshake_with(endpoint, |_| Err(Error::GidMismatch)),
        Err(Error::GidMismatch)
    ));

    // A datagram queue pair, addressed through its own GID.
    const QKEY: u32 = 0x1234_5678;
    let prepared = pd
        .create_qp::<Ud>(&cq, &cq, 1)
        .set_gid_index(gid_index)
        .build()
        .expect("failed to build UD QP");
    let endpoint = prepared.endpoint().expect("failed to read endpoint");
    // UD receives prepend a 40-byte GRH.
    let mut recv = mr(&pd, 40 + 64);
    let mut qp = prepared
        .activate_with(QKEY, |qp| unsafe {
            qp.post_recv([RecvRequest::new(3, &[recv.slice(..40 + payload.len())])])
        })
        .expect("activate_with failed");
    let mut ah_attr = AddressHandleAttribute::new(1);
    ah_attr.set_grh(
        endpoint.gid.expect("RoCE requires a GID"),
        gid_index as u8,
        64,
        0,
    );
    let ah = pd
        .create_address_handle(&ah_attr)
        .expect("failed to create address handle");
    let mut batch = unsafe { qp.start_send() };
    batch
        .to(&ah, endpoint.qp_num, QKEY)
        .signaled()
        .send(4, &[send.slice(..payload.len())]);
    batch.submit().expect("UD send failed");
    assert_eq!(completed(2), [3, 4]);
    assert_eq!(&recv.bytes_mut()[40..40 + payload.len()], payload);
}

/// A raw packet queue pair comes up without a peer, takes flow rules and gives them back, and
/// sends a frame. Soft-RoCE has no raw packet queue pairs and says so; on a device that has
/// them, the test needs `CAP_NET_RAW` (run it as root).
#[test]
#[ignore = "requires an RDMA device; run with `cargo test -- --ignored`"]
fn raw_packet_queue_pair() {
    // A locally administered address that names no station, and the EtherType for local
    // experiments: the rules take no traffic from the host, and the frame goes nowhere.
    const NOBODY: [u8; 6] = [0x02, 0, 0, 0, 0, 0x01];
    const ETHER_TYPE: u16 = 0x88b5;

    let ctx = open_test_device();
    let cq = ctx.create_cq(16).build().expect("failed to create CQ");
    let pd = ctx
        .alloc_pd()
        .expect("failed to allocate protection domain");
    let built = pd.create_qp::<RawPacket>(&cq, &cq, 1).build();
    if let Err(Error::CreateQueuePair(e)) = &built {
        assert_ne!(
            e.raw_os_error(),
            Some(nix::libc::EPERM),
            "a raw packet queue pair needs CAP_NET_RAW: run this test as root"
        );
    }
    let Some(prepared) = optional_feature(&ctx, "a raw packet queue pair", built) else {
        return;
    };
    let mut qp = prepared
        .activate()
        .expect("failed to activate the raw packet QP");

    // Rules are detached by their handle, and the ones left over with the queue pair.
    let mut by_type = FlowRule::new();
    by_type.eth(EthMatch::new().dst_mac(NOBODY).ether_type(ETHER_TYPE));
    let first = qp
        .attach_flow(&by_type)
        .expect("failed to attach a flow rule");
    let mut by_port = FlowRule::new();
    by_port
        .set_priority(1)
        .eth(EthMatch::new().dst_mac(NOBODY))
        .ipv4(Ipv4Match::new().dst(std::net::Ipv4Addr::new(192, 0, 2, 1)))
        .udp(PortMatch::new().dst(4000));
    let second = qp
        .attach_flow(&by_port)
        .expect("failed to attach a second flow rule");
    assert_ne!(first, second);
    qp.detach_flow(first).expect("failed to detach a flow rule");

    // A frame is sent as posted, from its destination address on.
    let mut frame = mr(&pd, 60);
    let bytes = frame.bytes_mut();
    bytes[..6].copy_from_slice(&NOBODY);
    bytes[6..12].copy_from_slice(&NOBODY);
    bytes[12..14].copy_from_slice(&ETHER_TYPE.to_be_bytes());
    let mut batch = unsafe { qp.start_send() };
    batch.op().signaled().send(1, &[frame.slice(..)]);
    batch.submit().expect("failed to send a frame");
    assert!(
        poll_until(&cq, |wc| wc.wr_id() == 1),
        "missing send completion"
    );
}
