//! The transports a queue pair can have, as marker types: [`Rc`], [`Uc`], [`Ud`], [`RawPacket`],
//! and (behind the `efa` feature) `Srd`.
//!
//! The queue-pair family is generic over one of them (`QueuePair<transport::Rc>`), and the traits
//! here say which operations a transport has. Import the module rather than its items
//! (`use ibverbs::transport;`), so that [`Rc`] does not shadow [`std::rc::Rc`].

use crate::qp::{PreparedQueuePair, QueuePairBuilder, SendOps};

#[cfg(feature = "efa")]
pub use crate::efa::Srd;

#[cfg(doc)]
use crate::{
    AddressHandle, FlowRule, ProtectionDomain, QueuePair, SendBatch, SendOp, SendRequest, WcFlags,
    WorkCompletion,
};

/// Seals the transport traits: only the markers defined by this crate implement them.
pub(crate) mod sealed {
    use super::{PreparedQueuePair, QueuePairBuilder, Transport};
    use crate::error::Result;
    use crate::qp::default_send_ops;

    /// Implemented by every transport marker.
    pub trait Sealed {
        /// The queue-pair type (`IBV_QPT_*`) the marker stands for.
        const TYPE: ffi::ibv_qp_type;

        /// The send operations a queue pair of this transport on `ctx` is created with unless
        /// the builder says otherwise: SEND on every transport (with an immediate too, except
        /// on raw packet), RDMA WRITE on the connected ones, and RDMA READ and the atomics on RC,
        /// the atomics only if the device executes them (`atomics`). SRD asks the device (see
        /// `efa.rs`).
        fn default_send_ops(_ctx: &crate::Context, atomics: bool) -> super::SendOps {
            default_send_ops(Self::TYPE, atomics)
        }

        /// Creates the queue pair `builder` describes, with `ibv_create_qp_ex` unless the
        /// transport's queue pairs come from a provider's own verb (SRD's, in `efa.rs`).
        fn create(builder: &QueuePairBuilder<Self>) -> Result<PreparedQueuePair<Self>>
        where
            Self: Transport + Sized,
        {
            builder.create_qp_ex()
        }
    }

    /// Implemented by the transports `ibv_create_qp` creates (every one but SRD), which have
    /// [`build_legacy`](QueuePairBuilder::build_legacy).
    pub trait Legacy: Sealed {}

    /// Implemented by the transports whose work requests name no destination: the connected
    /// ones, whose queue pair has a single peer, and raw packet, whose frames carry their own
    /// addresses. They begin a request with `SendBatch::op` or `SendRequest::send`.
    pub trait Unaddressed: Sealed {}
}

/// A queue-pair transport marker: types the queue-pair family ([`QueuePairBuilder`],
/// [`PreparedQueuePair`], [`QueuePair`], [`SendOp`]) so that transport-specific operations only
/// exist on the transports that support them. Sealed; implemented by [`Rc`], [`Uc`], [`Ud`],
/// [`RawPacket`], and `Srd` (behind the `efa` feature).
///
/// # Compile-time enforcement
///
/// Using a transport-specific operation on the wrong transport is a compile error, not a silent
/// no-op or a runtime provider error:
///
/// ```compile_fail,E0599
/// // An unreliable datagram has no ACK timeout: `set_ack_timeout` requires `T: Reliable`.
/// fn f(builder: &mut ibverbs::QueuePairBuilder<ibverbs::transport::Ud>) {
///     builder.set_ack_timeout(ibverbs::AckTimeout::INFINITE);
/// }
/// ```
///
/// ```compile_fail,E0599
/// // A connected transport addresses no individual sends: `to` requires `T: Datagram`.
/// fn f(qp: &mut ibverbs::QueuePair, ah: &ibverbs::AddressHandle) {
///     let mut batch = unsafe { qp.start_send() };
///     batch.to(ah, 1, 2);
/// }
/// ```
///
/// ```compile_fail,E0599
/// // A datagram work request is always addressed: its batch starts at `to`, and `op` exists
/// // only on the connected transports and raw packet.
/// fn f(qp: &mut ibverbs::QueuePair<ibverbs::transport::Ud>) {
///     let mut batch = unsafe { qp.start_send() };
///     batch.op();
/// }
/// ```
///
/// ```compile_fail,E0599
/// // Only RC has reads and atomics for a fence to wait for: `fenced` requires `T: Reliable`.
/// fn f(qp: &mut ibverbs::QueuePair<ibverbs::transport::Uc>) {
///     let mut batch = unsafe { qp.start_send() };
///     let _ = batch.op().fenced();
/// }
/// ```
///
/// ```compile_fail,E0599
/// // A datagram queue pair has no remote endpoint to handshake with: use `activate`.
/// fn f(pqp: ibverbs::PreparedQueuePair<ibverbs::transport::Ud>, remote: ibverbs::QueuePairEndpoint) {
///     let _ = pqp.handshake(remote);
/// }
/// ```
pub trait Transport: sealed::Sealed {}

/// Implemented by the transports that carry messages from one queue pair to another: RC, UC, UD,
/// and SRD, every one but [`RawPacket`]. Their queue pairs have an address on the fabric
/// ([`PreparedQueuePair::endpoint`], which the builder's GID index and packet sequence number go
/// into), and their sends can carry an immediate ([`SendOp::imm`]).
pub trait Messaging: Transport {}

/// Implemented by the connected transports RC and UC, which are brought up against a single
/// remote endpoint with [`PreparedQueuePair::handshake`].
pub trait Connected: Transport + Messaging + sealed::Unaddressed {}

/// Implemented by the reliable connected transport RC, the only connected transport with
/// acknowledgements and retries and RDMA reads, and the only transport with atomics (EFA's SRD,
/// behind the `efa` feature, is reliable and has RDMA reads too, but is a datagram transport).
pub trait Reliable: Connected {}

/// Implemented by the datagram transports UD and SRD, which address each send individually with
/// an [`AddressHandle`] ([`SendBatch::to`]).
pub trait Datagram: Transport + Messaging {}

/// The reliable-connection (RC) transport: connected to exactly one peer, in-order and reliable;
/// supports sends, RDMA read/write, and atomics.
#[derive(Debug, Clone, Copy)]
pub struct Rc;

/// The unreliable-connection (UC) transport: connected to exactly one peer, in order but without
/// delivery guarantees; supports sends and RDMA writes.
#[derive(Debug, Clone, Copy)]
pub struct Uc;

/// The unreliable-datagram (UD) transport: connectionless, each message fits in one MTU, and each
/// send is addressed individually with an [`AddressHandle`].
///
/// On EFA, mark every UD send [`signaled`](SendOp::signaled) and none
/// [`solicited`](SendOp::solicited): EFA refuses unsignaled and solicited work requests,
/// and the batch then fails at [`submit`](SendBatch::submit).
#[derive(Debug, Clone, Copy)]
pub struct Ud;

/// The raw packet transport: the queue pair sends and receives whole Ethernet frames, with no
/// transport protocol of its own. A send posts a frame as it goes on the wire, from the
/// destination MAC address on (the device adds the frame check sequence), and a receive takes one
/// frame as it arrived, with no header in front of it; [`WorkCompletion::len`] is the frame's
/// length.
///
/// Begin with [`ProtectionDomain::create_qp`]`::<RawPacket>`, create the queue pair with
/// [`build`](QueuePairBuilder::build) (or [`build_legacy`](QueuePairBuilder::build_legacy) on a
/// provider without the extended send interface, such as mlx4), and bring it up with
/// [`activate`](PreparedQueuePair::activate): there is no peer to exchange endpoints with. The
/// queue pair receives nothing until a flow rule steers packets to it
/// ([`QueuePair::attach_flow`], with a [`FlowRule`]); sending needs none.
///
/// Few devices have raw packet queue pairs (mlx5 and mlx4 do, Soft-RoCE does not), and creating
/// one takes the `CAP_NET_RAW` capability, as attaching a flow rule does.
///
/// What it does not share with the other transports:
///
///  - A frame is the only thing to send: [`SendBatch::op`] and [`SendRequest::send`] have SEND
///    alone, without an immediate. [`checksummed`](SendOp::checksummed) has the device fill in the
///    frame's IPv4 and TCP or UDP checksums, and [`WcFlags::IP_CSUM_OK`] reports the ones it
///    verified on a received frame.
///  - On mlx5 devices that take the first 18 bytes of every frame inside the work request,
///    libmlx5 copies them with the CPU as the request is posted, from the address of its first
///    scatter/gather entries (and refuses a frame shorter than that). A frame whose payload lies
///    in a DMA-BUF region ([`register_dmabuf`](ProtectionDomain::register_dmabuf)) must therefore
///    start with an entry of at least 18 bytes of ordinary memory, which is where its headers
///    are built anyway.
///  - The builder has no GID index, service level, traffic class, or packet sequence number to
///    set, and the queue pair no endpoint: a frame carries its own addresses.
///
/// ```compile_fail,E0599
/// // A raw packet queue pair has no peer to handshake with: use `activate`.
/// fn f(
///     pqp: ibverbs::PreparedQueuePair<ibverbs::transport::RawPacket>,
///     remote: ibverbs::QueuePairEndpoint,
/// ) {
///     let _ = pqp.handshake(remote);
/// }
/// ```
///
/// ```compile_fail,E0599
/// // A frame carries no immediate: `imm` requires `T: Messaging`.
/// fn f(qp: &mut ibverbs::QueuePair<ibverbs::transport::RawPacket>) {
///     let mut batch = unsafe { qp.start_send() };
///     let _ = batch.op().imm(1);
/// }
/// ```
///
/// ```compile_fail,E0599
/// // Flow rules steer packets to raw packet queue pairs only.
/// fn f(qp: &mut ibverbs::QueuePair, rule: &ibverbs::FlowRule) {
///     let _ = qp.attach_flow(rule);
/// }
/// ```
#[derive(Debug, Clone, Copy)]
pub struct RawPacket;

impl sealed::Sealed for Rc {
    const TYPE: ffi::ibv_qp_type = ffi::ibv_qp_type::IBV_QPT_RC;
}
impl Transport for Rc {}
impl Messaging for Rc {}
impl Connected for Rc {}
impl Reliable for Rc {}
impl sealed::Legacy for Rc {}
impl sealed::Unaddressed for Rc {}

impl sealed::Sealed for Uc {
    const TYPE: ffi::ibv_qp_type = ffi::ibv_qp_type::IBV_QPT_UC;
}
impl Transport for Uc {}
impl Messaging for Uc {}
impl Connected for Uc {}
impl sealed::Legacy for Uc {}
impl sealed::Unaddressed for Uc {}

impl sealed::Sealed for Ud {
    const TYPE: ffi::ibv_qp_type = ffi::ibv_qp_type::IBV_QPT_UD;
}
impl Transport for Ud {}
impl Messaging for Ud {}
impl Datagram for Ud {}
impl sealed::Legacy for Ud {}

impl sealed::Sealed for RawPacket {
    const TYPE: ffi::ibv_qp_type = ffi::ibv_qp_type::IBV_QPT_RAW_PACKET;
}
impl Transport for RawPacket {}
impl sealed::Legacy for RawPacket {}
impl sealed::Unaddressed for RawPacket {}
