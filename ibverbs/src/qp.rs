use std::io;
use std::os::raw::c_void;
use std::ptr;
use std::time::Duration;

use crate::address::Gid;
use crate::address::{AddressHandle, AddressHandleAttribute};
use crate::completion::CompletionQueue;
use crate::context::{Mtu, PortState, RcLimits};
use crate::error::{Error, Result, destroyed, keep, nonnull};
use crate::flow::Flows;
use crate::mr::{AccessFlags, LocalMemorySlice, RemoteMemorySlice};
use crate::pd::ProtectionDomain;
use crate::srq::SharedReceiveQueue;
use crate::transport::{
    Connected, Datagram, Messaging, RawPacket, Rc, Reliable, Transport, Ud, sealed,
};

/// The state of a queue pair's state machine.
///
/// Set through [`QueuePairAttribute::set_state`] + [`QueuePair::modify`] and read back by
/// [`QueuePair::query`]. [`PreparedQueuePair::handshake`] and friends drive the
/// `Reset -> Init -> ReadyToReceive -> ReadyToSend` bring-up for you.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum QueuePairState {
    /// The newly created queue pair: posting work requests is an error.
    Reset,
    /// Initialized: receives can be posted, but nothing is processed yet.
    Init,
    /// Ready to receive ("RTR"): incoming messages are processed.
    ReadyToReceive,
    /// Ready to send ("RTS"): the fully operational state.
    ReadyToSend,
    /// The send queue is draining ("SQD"): posted sends finish, new ones wait.
    SendQueueDrain,
    /// The send queue errored ("SQE"): receives still work, sends are flushed (UD and UC only;
    /// RC moves straight to [`Error`](Self::Error)).
    SendQueueError,
    /// The error state: outstanding and new work requests are flushed with
    /// [`WcStatus::WorkRequestFlushed`](crate::WcStatus::WorkRequestFlushed).
    Error,
    /// The state cannot be determined.
    Unknown,
}

impl From<ffi::ibv_qp_state> for QueuePairState {
    fn from(state: ffi::ibv_qp_state) -> Self {
        use ffi::ibv_qp_state as S;
        match state {
            S::IBV_QPS_RESET => QueuePairState::Reset,
            S::IBV_QPS_INIT => QueuePairState::Init,
            S::IBV_QPS_RTR => QueuePairState::ReadyToReceive,
            S::IBV_QPS_RTS => QueuePairState::ReadyToSend,
            S::IBV_QPS_SQD => QueuePairState::SendQueueDrain,
            S::IBV_QPS_SQE => QueuePairState::SendQueueError,
            S::IBV_QPS_ERR => QueuePairState::Error,
            _ => QueuePairState::Unknown,
        }
    }
}

impl From<QueuePairState> for ffi::ibv_qp_state {
    fn from(state: QueuePairState) -> Self {
        use ffi::ibv_qp_state as S;
        match state {
            QueuePairState::Reset => S::IBV_QPS_RESET,
            QueuePairState::Init => S::IBV_QPS_INIT,
            QueuePairState::ReadyToReceive => S::IBV_QPS_RTR,
            QueuePairState::ReadyToSend => S::IBV_QPS_RTS,
            QueuePairState::SendQueueDrain => S::IBV_QPS_SQD,
            QueuePairState::SendQueueError => S::IBV_QPS_SQE,
            QueuePairState::Error => S::IBV_QPS_ERR,
            QueuePairState::Unknown => S::IBV_QPS_UNKNOWN,
        }
    }
}

impl std::fmt::Display for QueuePairState {
    /// Formats the state as it is named in the InfiniBand specification (and the C headers), for
    /// example `RTS` for [`ReadyToSend`](Self::ReadyToSend).
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let name = match self {
            QueuePairState::Reset => "RESET",
            QueuePairState::Init => "INIT",
            QueuePairState::ReadyToReceive => "RTR",
            QueuePairState::ReadyToSend => "RTS",
            QueuePairState::SendQueueDrain => "SQD",
            QueuePairState::SendQueueError => "SQE",
            QueuePairState::Error => "ERR",
            QueuePairState::Unknown => "UNKNOWN",
        };
        f.write_str(name)
    }
}

flags_newtype! {
    /// The set of queue-pair attributes present in a [`QueuePairAttribute`] (the `IBV_QP_*` mask
    /// bits): what to apply in a [`QueuePair::modify`] or read in a [`QueuePair::query`].
    ///
    /// Each `set_*` method on [`QueuePairAttribute`] records its bit automatically; the mask is
    /// spelled out explicitly only for [`QueuePair::query`] and in the
    /// [`InvalidQueuePairAttributeMask`](crate::Error::InvalidQueuePairAttributeMask) error.
    pub struct QueuePairAttributeMask(ffi::ibv_qp_attr_mask) {
        /// The queue-pair state ([`QueuePairAttribute::set_state`]).
        STATE = IBV_QP_STATE;
        /// The assumed current state ([`QueuePairAttribute::set_current_state`]).
        CUR_STATE = IBV_QP_CUR_STATE;
        /// Asynchronous notification when a send-queue drain completes.
        EN_SQD_ASYNC_NOTIFY = IBV_QP_EN_SQD_ASYNC_NOTIFY;
        /// The remote-access flags ([`QueuePairAttribute::set_access_flags`]).
        ACCESS_FLAGS = IBV_QP_ACCESS_FLAGS;
        /// The partition-key index ([`QueuePairAttribute::set_pkey_index`]).
        PKEY_INDEX = IBV_QP_PKEY_INDEX;
        /// The physical port ([`QueuePairAttribute::set_port`]).
        PORT = IBV_QP_PORT;
        /// The Q_Key ([`QueuePairAttribute::set_qkey`]).
        QKEY = IBV_QP_QKEY;
        /// The primary path's address vector ([`QueuePairAttribute::set_address_vector`]).
        AV = IBV_QP_AV;
        /// The path MTU ([`QueuePairAttribute::set_path_mtu`]).
        PATH_MTU = IBV_QP_PATH_MTU;
        /// The ACK timeout ([`QueuePairAttribute::set_ack_timeout`]).
        TIMEOUT = IBV_QP_TIMEOUT;
        /// The retry count ([`QueuePairAttribute::set_retry_count`]).
        RETRY_CNT = IBV_QP_RETRY_CNT;
        /// The RNR retry count ([`QueuePairAttribute::set_rnr_retry`]).
        RNR_RETRY = IBV_QP_RNR_RETRY;
        /// The receive-queue packet sequence number ([`QueuePairAttribute::set_rq_psn`]).
        RQ_PSN = IBV_QP_RQ_PSN;
        /// The number of outstanding RDMA reads/atomics as the initiator
        /// ([`QueuePairAttribute::set_max_rd_atomic`]).
        MAX_QP_RD_ATOMIC = IBV_QP_MAX_QP_RD_ATOMIC;
        /// The alternate path.
        ALT_PATH = IBV_QP_ALT_PATH;
        /// The minimum RNR-NAK timer ([`QueuePairAttribute::set_min_rnr_timer`]).
        MIN_RNR_TIMER = IBV_QP_MIN_RNR_TIMER;
        /// The send-queue packet sequence number ([`QueuePairAttribute::set_sq_psn`]).
        SQ_PSN = IBV_QP_SQ_PSN;
        /// The number of outstanding RDMA reads/atomics as the destination
        /// ([`QueuePairAttribute::set_max_dest_rd_atomic`]).
        MAX_DEST_RD_ATOMIC = IBV_QP_MAX_DEST_RD_ATOMIC;
        /// The path migration state.
        PATH_MIG_STATE = IBV_QP_PATH_MIG_STATE;
        /// The queue-pair capacities.
        CAP = IBV_QP_CAP;
        /// The destination queue-pair number ([`QueuePairAttribute::set_dest_qp_num`]).
        DEST_QPN = IBV_QP_DEST_QPN;
        /// The rate limit, in kbps (raw-packet queue pairs).
        RATE_LIMIT = IBV_QP_RATE_LIMIT;
    }
}

/// The ACK timeout of a reliable-connection queue pair: how long the sender waits for an ACK/NACK
/// from the remote queue pair before retransmitting. Set with [`QueuePairBuilder::set_ack_timeout`].
///
/// The wire encoding is a 5-bit exponent: the device supports exactly the timeouts
/// `4.096 µs × 2^n` for `n` in `1..=31` — from 8.192 µs up to about 2.4 hours — plus
/// [`INFINITE`](Self::INFINITE) (never time out). Construct a timeout from a [`Duration`] with
/// [`at_least`](Self::at_least), which rounds up to the next representable step, or from a raw
/// encoding with [`from_exponent`](Self::from_exponent).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct AckTimeout(u8);

impl AckTimeout {
    /// Wait forever for the ACK/NACK (the encoding `0`).
    ///
    /// Useful for debugging: if a packet is lost and no ACK or NACK arrives, no retry ever
    /// occurs and the queue pair just stops sending data.
    pub const INFINITE: AckTimeout = AckTimeout(0);

    /// The smallest exponent of a finite timeout (`4.096 µs × 2^1`).
    const MIN_EXPONENT: u8 = 1;
    /// The largest representable exponent (`4.096 µs × 2^31`).
    const MAX_EXPONENT: u8 = 31;

    /// The effective timeout of exponent `n`: `4.096 µs × 2^n`.
    fn step(n: u8) -> Duration {
        // 4.096 µs = 4096 ns; shifted by at most 31, this stays far below u64::MAX nanoseconds.
        Duration::from_nanos(4096u64 << n)
    }

    /// The smallest representable timeout that is at least `d`.
    ///
    /// Rounds `d` up to the next step `4.096 µs × 2^n` (`n` in `1..=31`): a duration below the
    /// smallest step becomes the smallest step (8.192 µs), and one beyond the largest step clamps
    /// to it (`n = 31`, about 2.4 hours). This never returns [`INFINITE`](Self::INFINITE).
    pub fn at_least(d: Duration) -> AckTimeout {
        for n in Self::MIN_EXPONENT..=Self::MAX_EXPONENT {
            if Self::step(n) >= d {
                return AckTimeout(n);
            }
        }
        AckTimeout(Self::MAX_EXPONENT)
    }

    /// The timeout with the raw 5-bit wire encoding `n` (the exponent in `4.096 µs × 2^n`), for
    /// code ported from C. The encoding `0` is [`INFINITE`](Self::INFINITE).
    ///
    /// # Panics
    ///
    /// Panics if `n > 31` (the encoding is 5 bits).
    pub fn from_exponent(n: u8) -> AckTimeout {
        assert!(
            n <= Self::MAX_EXPONENT,
            "an ACK timeout encoding is 5 bits (0..=31), got {n}"
        );
        AckTimeout(n)
    }

    /// The effective timeout, or `None` for [`INFINITE`](Self::INFINITE).
    pub fn duration(&self) -> Option<Duration> {
        (self.0 != 0).then(|| Self::step(self.0))
    }

    /// The raw 5-bit wire encoding (the exponent in `4.096 µs × 2^n`; `0` is infinite).
    pub fn exponent(&self) -> u8 {
        self.0
    }
}

impl std::fmt::Display for AckTimeout {
    /// Formats the effective timeout (for example `65.536µs`), or `infinite`.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.duration() {
            None => f.write_str("infinite"),
            Some(d) => write!(f, "{d:?}"),
        }
    }
}

/// The minimum RNR NAK delay of a reliable-connection queue pair: the wait the queue pair demands
/// of its peer, in each receiver-not-ready NAK it sends, before the peer retries a send that found
/// no receive posted. Set with [`QueuePairBuilder::set_min_rnr_timer`].
///
/// The wire encoding is 5 bits naming one of 32 discrete delays from 0.01 ms to 655.36 ms, and it
/// is *not* monotonic: the encoding `0` names the largest delay (655.36 ms), while `1..=31` run in
/// increasing order from 0.01 ms to 491.52 ms. Construct a delay from a [`Duration`] with
/// [`at_least`](Self::at_least), which rounds up to the next representable delay, or from a raw
/// encoding with [`from_encoding`](Self::from_encoding).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct RnrTimer(u8);

impl RnrTimer {
    /// The discrete delays the wire encoding can express, in microseconds, sorted ascending, each
    /// with its encoding. The encoding is non-monotonic: `0` names the *largest* delay.
    #[rustfmt::skip]
    const DELAYS: [(u64, u8); 32] = [
        (10, 1), (20, 2), (30, 3), (40, 4),
        (60, 5), (80, 6), (120, 7), (160, 8),
        (240, 9), (320, 10), (480, 11), (640, 12),
        (960, 13), (1_280, 14), (1_920, 15), (2_560, 16),
        (3_840, 17), (5_120, 18), (7_680, 19), (10_240, 20),
        (15_360, 21), (20_480, 22), (30_720, 23), (40_960, 24),
        (61_440, 25), (81_920, 26), (122_880, 27), (163_840, 28),
        (245_760, 29), (327_680, 30), (491_520, 31), (655_360, 0),
    ];

    /// The smallest representable delay that is at least `d`.
    ///
    /// Rounds `d` up to the next of the discrete delays: a duration below the smallest becomes
    /// the smallest (0.01 ms), and one beyond the largest clamps to it (655.36 ms).
    pub fn at_least(d: Duration) -> RnrTimer {
        for (micros, encoding) in Self::DELAYS {
            if Duration::from_micros(micros) >= d {
                return RnrTimer(encoding);
            }
        }
        // Beyond the largest delay: clamp to it (655.36 ms, the encoding 0).
        RnrTimer(0)
    }

    /// The delay with the raw 5-bit wire encoding `v`, for code ported from C. Note that the
    /// encoding `0` names the *largest* delay (655.36 ms), not the smallest.
    ///
    /// # Panics
    ///
    /// Panics if `v > 31` (the encoding is 5 bits).
    pub fn from_encoding(v: u8) -> RnrTimer {
        assert!(
            v <= 31,
            "an RNR NAK timer encoding is 5 bits (0..=31), got {v}"
        );
        RnrTimer(v)
    }

    /// The effective delay.
    pub fn duration(&self) -> Duration {
        let (micros, _) = Self::DELAYS
            .iter()
            .find(|&&(_, encoding)| encoding == self.0)
            .expect("every 5-bit encoding names a delay");
        Duration::from_micros(*micros)
    }

    /// The raw 5-bit wire encoding.
    pub fn encoding(&self) -> u8 {
        self.0
    }
}

impl std::fmt::Display for RnrTimer {
    /// Formats the effective delay (for example `2.56ms`).
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:?}", self.duration())
    }
}

flags_newtype! {
    /// The send operations a queue pair is created with (`ibv_qp_create_send_ops_flags`): the
    /// doorbell opcodes its send queue will accept. Set with [`QueuePairBuilder::set_send_ops`];
    /// the builder's default depends on the transport (see [`QueuePairBuilder::send_ops`]).
    pub struct SendOps(ffi::ibv_qp_create_send_ops_flags) {
        /// RDMA WRITE.
        RDMA_WRITE = IBV_QP_EX_WITH_RDMA_WRITE;
        /// RDMA WRITE with an immediate.
        RDMA_WRITE_WITH_IMM = IBV_QP_EX_WITH_RDMA_WRITE_WITH_IMM;
        /// SEND.
        SEND = IBV_QP_EX_WITH_SEND;
        /// SEND with an immediate.
        SEND_WITH_IMM = IBV_QP_EX_WITH_SEND_WITH_IMM;
        /// RDMA READ.
        RDMA_READ = IBV_QP_EX_WITH_RDMA_READ;
        /// Atomic compare-and-swap.
        ATOMIC_CMP_AND_SWP = IBV_QP_EX_WITH_ATOMIC_CMP_AND_SWP;
        /// Atomic fetch-and-add.
        ATOMIC_FETCH_AND_ADD = IBV_QP_EX_WITH_ATOMIC_FETCH_AND_ADD;
        /// Local invalidation of a memory key.
        LOCAL_INV = IBV_QP_EX_WITH_LOCAL_INV;
        /// Memory-window bind.
        BIND_MW = IBV_QP_EX_WITH_BIND_MW;
        /// SEND with invalidate.
        SEND_WITH_INV = IBV_QP_EX_WITH_SEND_WITH_INV;
        /// TCP segmentation offload (raw-packet queue pairs).
        TSO = IBV_QP_EX_WITH_TSO;
        /// Flush.
        FLUSH = IBV_QP_EX_WITH_FLUSH;
        /// Atomic write.
        ATOMIC_WRITE = IBV_QP_EX_WITH_ATOMIC_WRITE;
    }
}

/// The send operations a queue pair of `qp_type` is created with unless the builder says
/// otherwise, on the transports this crate knows the set of: SEND on every transport (alone on
/// raw packet, where mlx5 refuses every other operation but TSO, and with an immediate too on the
/// others), RDMA WRITE on the connected transports, and RDMA READ and the atomics on RC only, the
/// atomics only when the device executes them (`atomics`): mlx5 refuses to create a queue pair
/// that requests atomics on a device without. SRD asks its device instead (see `efa.rs`).
pub(crate) fn default_send_ops(qp_type: ffi::ibv_qp_type, atomics: bool) -> SendOps {
    use ffi::ibv_qp_type as T;
    if qp_type == T::IBV_QPT_RAW_PACKET {
        return SendOps::SEND;
    }
    let mut ops = SendOps::SEND | SendOps::SEND_WITH_IMM;
    if matches!(qp_type, T::IBV_QPT_RC | T::IBV_QPT_UC) {
        ops |= SendOps::RDMA_WRITE | SendOps::RDMA_WRITE_WITH_IMM;
    }
    if qp_type == T::IBV_QPT_RC {
        ops |= SendOps::RDMA_READ;
        if atomics {
            ops |= SendOps::ATOMIC_CMP_AND_SWP | SendOps::ATOMIC_FETCH_AND_ADD;
        }
    }
    ops
}

/// An unconfigured `QueuePair`. Created by [`ProtectionDomain::create_qp`].
///
/// A `QueuePairBuilder` is used to configure a `QueuePair` before it is allocated and initialized.
/// The setters that only make sense on some transports only exist for those transports (see
/// [`Transport`]). See also [RDMAmojo] for many more details.
///
/// [RDMAmojo]: http://www.rdmamojo.com/2013/01/12/ibv_modify_qp/
#[must_use = "a queue-pair builder creates nothing until `build` is called"]
pub struct QueuePairBuilder<T: Transport> {
    ctx: u64,
    pub(crate) pd: ProtectionDomain,
    /// the device port this queue pair is associated with (numbered from 1)
    port_num: u8,

    send: CompletionQueue,
    max_send_wr: u32,
    recv: CompletionQueue,
    max_recv_wr: u32,

    gid_index: Option<u32>,
    max_send_sge: u32,
    max_recv_sge: u32,
    max_inline_data: u32,
    /// the send operations to request at creation, or the transport's default set
    send_ops: Option<SendOps>,

    // carried along to handshake phase
    /// traffic class set in Global Routing Headers, only used if `gid_index` is set.
    traffic_class: u8,
    /// service level (0-15). Higher value means higher priority.
    service_level: u8,
    /// the transport's bring-up attributes, with the setters' values written into them
    bring_up: BringUp,
    /// shared receive queue
    srq: Option<SharedReceiveQueue>,
    /// whether to create the queue pair through `mlx5dv_create_qp`, without scatter to CQE
    #[cfg(feature = "mlx5")]
    pub(crate) mlx5_no_scatter_to_cqe: bool,
    _transport: std::marker::PhantomData<T>,
}

impl<T: Transport> QueuePairBuilder<T> {
    /// Prepare a new `QueuePair` builder on port `port_num`, with the defaults the setters
    /// document. The defaults that come from the port or the device are filled in when the queue
    /// pair is built ([`resolve`](Self::resolve)).
    pub(crate) fn new(
        pd: ProtectionDomain,
        port_num: u8,
        send: CompletionQueue,
        recv: CompletionQueue,
    ) -> QueuePairBuilder<T> {
        QueuePairBuilder {
            ctx: 0,
            pd,
            port_num,

            gid_index: None,
            traffic_class: 0,
            send,
            max_send_wr: 1,
            recv,
            max_recv_wr: 1,

            max_send_sge: 1,
            max_recv_sge: 1,
            max_inline_data: 0,
            send_ops: None,

            service_level: 0,
            bring_up: BringUp::defaults(T::TYPE, port_num),
            srq: None,
            #[cfg(feature = "mlx5")]
            mlx5_no_scatter_to_cqe: false,
            _transport: std::marker::PhantomData,
        }
    }
}

impl<T: Messaging> QueuePairBuilder<T> {
    /// Set the service level of the new `QueuePair`.
    ///
    /// The service level (0–15) selects the virtual lane on InfiniBand, through the subnet
    /// manager's SL-to-VL mapping; on RoCE, its low 3 bits become the packets' 802.1p priority.
    ///
    /// Defaults to 0.
    ///
    /// # Panics
    ///
    /// Panics if `service_level` is above 15: the field is 4 bits wide, and providers would
    /// silently drop the extra bits.
    pub fn set_service_level(&mut self, service_level: u8) -> &mut Self {
        assert!(service_level <= 15, "the service level is a 4-bit value");
        self.service_level = service_level;
        self
    }

    /// Sets the GID table index that should be used for the new `QueuePair`.
    /// The entry corresponds to the index in [`Context::gid_table`](crate::Context::gid_table).
    /// [`PreparedQueuePair::endpoint`] embeds the GID at this index in the local endpoint, and
    /// [`handshake`](PreparedQueuePair::handshake) routes with it when the remote endpoint
    /// carries a `gid`. Only indexes up to 255 can route (an address vector holds the source GID
    /// index in 8 bits), so the handshake refuses a larger one.
    ///
    /// Defaults to unset.
    pub fn set_gid_index(&mut self, gid_index: u32) -> &mut Self {
        self.gid_index = Some(gid_index);
        self
    }

    /// Sets the traffic class of the Global Routing Headers (GRH).
    ///
    /// This value is only used if a `gid_index` was specified. Using this value, the originator
    /// of the packets specifies the required delivery priority for handling them by the routers.
    ///
    /// Defaults to 0.
    pub fn set_traffic_class(&mut self, traffic_class: u8) -> &mut Self {
        self.traffic_class = traffic_class;
        self
    }

    /// Set the packet sequence number (PSN) the send queue starts at.
    ///
    /// The peer's receive queue must expect the same number. [`endpoint`] carries it, and
    /// [`handshake`] sets the local receive-queue PSN from the remote endpoint, so the two sides
    /// agree without further configuration (the datagram transports' `activate` also starts the
    /// send queue here). Applications that reuse queue pairs typically pick a random starting PSN
    /// per connection so stale packets from an earlier connection are not mistaken for new ones;
    /// a PSN is 24 bits, so take a random `u32` modulo `1 << 24`.
    ///
    /// Defaults to 0.
    ///
    /// # Panics
    ///
    /// Panics if `psn > 0xFF_FFFF` (the field is 24 bits).
    ///
    /// [`endpoint`]: PreparedQueuePair::endpoint
    /// [`handshake`]: PreparedQueuePair::handshake
    pub fn set_sq_psn(&mut self, psn: u32) -> &mut Self {
        self.bring_up.rts.set_sq_psn(psn);
        self
    }
}

impl<T: Transport> QueuePairBuilder<T> {
    /// Set the Shared Receive Queue (SRQ) associated with this QP.
    ///
    /// The shared receive queue must come from the builder's protection domain, or
    /// [`build`](Self::build) fails: rxe checks the buffers of the receives it takes from the
    /// queue against the queue pair's protection domain, so with another one every receive fails.
    pub fn set_srq(&mut self, srq: &SharedReceiveQueue) -> &mut Self {
        self.srq = Some(srq.clone());
        self
    }

    /// Set the opaque user-data value for the new `QueuePair` (its `qp_context`), an integer like
    /// the one [`CompletionQueueBuilder::set_user_data`](crate::CompletionQueueBuilder::set_user_data)
    /// takes.
    ///
    /// Defaults to 0.
    pub fn set_user_data(&mut self, ctx: u64) -> &mut Self {
        self.ctx = ctx;
        self
    }

    /// Set the maximum number of send requests in the work queue.
    ///
    /// Defaults to 1.
    ///
    /// # Panics
    ///
    /// Panics if `max_send_wr` is 0. mlx5 then creates the send queue without room for a single
    /// request, and the first one posted to it writes through a null pointer.
    pub fn set_max_send_wr(&mut self, max_send_wr: u32) -> &mut Self {
        assert!(max_send_wr > 0, "the send queue needs room for one request");
        self.max_send_wr = max_send_wr;
        self
    }

    /// The maximum number of scatter/gather elements in any Work Request
    /// that can be posted to the Send Queue in that Queue Pair.
    ///
    /// Value can be `[0..dev_cap.max_sge]`. Some devices support fewer
    /// scatter/gather elements for specific transport types than the
    /// maximum reported value. Posting a work request with more entries than requested here
    /// panics, even where the device granted more. With 0, a send batch sends only inline or empty
    /// payloads; [`QueuePair::post_send`] counts each [`InlineSlice`] as an entry, as
    /// `ibv_post_send` does.
    ///
    /// Defaults to 1.
    pub fn set_max_send_sge(&mut self, max_send_sge: u32) -> &mut Self {
        self.max_send_sge = max_send_sge;
        self
    }

    /// Set the maximum number of receive requests in the work queue.
    ///
    /// Defaults to 1.
    pub fn set_max_recv_wr(&mut self, max_recv_wr: u32) -> &mut Self {
        self.max_recv_wr = max_recv_wr;
        self
    }

    /// The maximum number of scatter/gather elements in any Work Request
    /// that can be posted to the Receive Queue in that Queue Pair.
    ///
    /// Value can be `[1..dev_cap.max_sge]` (0 is requested as 1: mlx5 rounds it up to 1 anyway,
    /// and EFA divides by it). Some devices support fewer scatter/gather elements for specific
    /// transport types than the maximum reported value. This value is ignored if the Queue Pair
    /// is associated with an SRQ.
    ///
    /// Defaults to 1.
    pub fn set_max_recv_sge(&mut self, max_recv_sge: u32) -> &mut Self {
        self.max_recv_sge = max_recv_sge;
        self
    }

    /// Set the maximum size, in bytes, of inline data that may be posted on the send queue.
    ///
    /// Inline sends (see [`Payload::Inline`] and [`InlineSlice`]) copy their payload directly into
    /// the work request rather than referencing a registered memory region, which lowers latency
    /// for small messages. A send queue must reserve this capacity up front. The device may grant
    /// more than requested (reported by [`QueuePair::query`], see
    /// [`QueuePairInitAttribute::max_inline_data`]), but posting more inline bytes than requested
    /// here panics. hns instead grants at most its device's limit without failing, and the send
    /// path then holds payloads to that.
    ///
    /// Defaults to 0 (inline sends disabled).
    pub fn set_max_inline_data(&mut self, max_inline_data: u32) -> &mut Self {
        self.max_inline_data = max_inline_data;
        self
    }

    /// Set the send operations the queue pair is created with, replacing the transport's default
    /// set (see [`send_ops`](Self::send_ops)).
    ///
    /// The device must support every operation requested, or [`build`](Self::build) fails with
    /// [`Unsupported`](Error::Unsupported): mlx5, for example, refuses the atomics on a device
    /// that reports no atomic capability. Conversely, do not call an opcode method
    /// whose operation was not requested: what happens depends on the provider (rxe and EFA
    /// install only the requested operations, so the method panics; mlx5 posts it anyway).
    /// Operations beyond the ones this crate posts (`LOCAL_INV`, `BIND_MW`, `SEND_WITH_INV`, `TSO`,
    /// `FLUSH`, `ATOMIC_WRITE`) are reachable through [`as_raw_ex`](QueuePair::as_raw_ex).
    ///
    /// [`build_legacy`](Self::build_legacy) ignores this set: `ibv_create_qp` takes no send
    /// operations, and the provider accepts or refuses each opcode when it is posted.
    pub fn set_send_ops(&mut self, ops: SendOps) -> &mut Self {
        self.send_ops = Some(ops);
        self
    }

    /// The send operations the queue pair will be created with: the set given to
    /// [`set_send_ops`](Self::set_send_ops), or else the transport's default — SEND everywhere
    /// (with and without an immediate, except on raw packet, which has none), plus RDMA WRITE on
    /// RC and UC, RDMA READ on RC, and the atomics on RC where the device executes them (its
    /// `atomic_cap` is not `IBV_ATOMIC_NONE`). On SRD, RDMA WRITE and RDMA READ are part of the
    /// default exactly when the EFA device has them. Start from it to add an operation:
    /// `let ops = builder.send_ops()? | SendOps::SEND_WITH_INV;`.
    ///
    /// # Errors
    ///
    ///  - [`QueryDevice`](Error::QueryDevice): no set was given, and asking the device whether it
    ///    executes atomics, for a reliable connection's default, failed (`ibv_query_device`).
    pub fn send_ops(&self) -> Result<SendOps> {
        match self.send_ops {
            Some(ops) => Ok(ops),
            None => Ok(T::default_send_ops(
                self.pd.context(),
                self.rc_limits()?.is_some_and(|limits| limits.atomics),
            )),
        }
    }

    /// What a reliable connection's defaults take from the device (its RDMA read and atomic
    /// depths, and whether it executes atomics); `None` for the other transports.
    fn rc_limits(&self) -> Result<Option<RcLimits>> {
        if T::TYPE == ffi::ibv_qp_type::IBV_QPT_RC {
            self.pd.context().rc_limits().map(Some)
        } else {
            Ok(None)
        }
    }

    /// Reads what the queue pair takes from its port and device, as of now: the port's LID and
    /// link layer, and the defaults for whatever the setters left open (the path MTU, a reliable
    /// connection's RDMA read and atomic depths, the send operations). Port attributes change
    /// (the subnet manager reassigns LIDs, for one), so they are read when each queue pair is
    /// built; `PreparedQueuePair::endpoint` documents the stale-LID case.
    pub(crate) fn resolve(&self) -> Result<Resolved> {
        let port_attr = self.pd.context().query_port(self.port_num)?;
        // From http://www.rdmamojo.com/2012/08/02/ibv_query_gid/:
        //
        //   The content of the GID table is valid only when the port_attr.state is either
        //   IBV_PORT_ARMED or IBV_PORT_ACTIVE. For other states of the port, the value of the GID
        //   table is indeterminate.
        //
        // A raw packet queue pair reads no GID and routes nothing, so it is built on a port in
        // any state, and carries traffic once the link is up.
        let raw_packet = T::TYPE == ffi::ibv_qp_type::IBV_QPT_RAW_PACKET;
        if !raw_packet && !matches!(port_attr.state(), PortState::Active | PortState::Armed) {
            return Err(Error::PortNotActive(self.port_num));
        }
        let rc_limits = self.rc_limits()?;
        let mut bring_up = self.bring_up.clone();
        let set = |attr: &QueuePairAttribute, bit| attr.mask().contains(bit);
        let connected = matches!(
            T::TYPE,
            ffi::ibv_qp_type::IBV_QPT_RC | ffi::ibv_qp_type::IBV_QPT_UC
        );
        if connected && !set(&bring_up.rtr, QueuePairAttributeMask::PATH_MTU) {
            bring_up.rtr.set_path_mtu(port_attr.active_mtu.into());
        }
        if let Some(RcLimits {
            rd_atomic: (initiator, responder),
            ..
        }) = rc_limits
        {
            if !set(&bring_up.rtr, QueuePairAttributeMask::MAX_DEST_RD_ATOMIC) {
                bring_up.rtr.set_max_dest_rd_atomic(responder);
            }
            if !set(&bring_up.rts, QueuePairAttributeMask::MAX_QP_RD_ATOMIC) {
                bring_up.rts.set_max_rd_atomic(initiator);
            }
        }
        Ok(Resolved {
            lid: port_attr.lid,
            roce: port_attr.link_layer == ffi::IBV_LINK_LAYER_ETHERNET.0 as u8,
            send_ops: self.send_ops.unwrap_or_else(|| {
                T::default_send_ops(
                    self.pd.context(),
                    rc_limits.is_some_and(|limits| limits.atomics),
                )
            }),
            bring_up,
        })
    }

    /// Refuses completion queues from another device context than the protection domain's, and a
    /// shared receive queue from another protection domain. libibverbs hands the kernel only their
    /// handle numbers, which each context numbers independently and the kernel looks up in the
    /// protection domain's context: a foreign object either fails to resolve or silently names a
    /// different object there, while the provider keeps operating on the foreign one (misrouted
    /// completions, and type confusion across providers). A shared receive queue from another
    /// protection domain of the same context is accepted by the kernel, but rxe then checks every
    /// receive it takes from it against the queue pair's protection domain and fails it.
    pub(crate) fn check_same_context(&self) -> Result<()> {
        let ctx = self.pd.context().as_raw();
        // One protection domain implies one device context.
        let foreign = unsafe {
            (*self.send.as_raw()).context != ctx
                || (*self.recv.as_raw()).context != ctx
                || self
                    .srq
                    .as_ref()
                    .is_some_and(|s| (*s.as_raw()).pd != self.pd.as_raw())
        };
        if foreign {
            return Err(Error::CreateQueuePair(io::Error::new(
                io::ErrorKind::InvalidInput,
                "the completion queues must come from the protection domain's device context, and \
                 the shared receive queue from the protection domain",
            )));
        }
        Ok(())
    }

    /// The creation attributes both `ibv_create_qp_ex` and `efadv_create_qp_ex` take: the
    /// builder's user-data value, completion queues, capacities, and send operations, in its
    /// protection domain. The shared receive queue is left to the caller.
    pub(crate) fn init_attr_ex(&self, send_ops: SendOps) -> ffi::ibv_qp_init_attr_ex {
        ffi::ibv_qp_init_attr_ex {
            // The cookie is a plain integer to the caller; the C ABI carries it as a pointer.
            qp_context: self.ctx as usize as *mut c_void,
            send_cq: self.send.as_raw(),
            recv_cq: self.recv.as_raw(),
            cap: ffi::ibv_qp_cap {
                max_send_wr: self.max_send_wr,
                max_recv_wr: self.max_recv_wr,
                max_send_sge: self.max_send_sge,
                // libefa divides its receive-queue depth by this before checking it, so 0 kills
                // the process with SIGFPE (`efa_check_qp_limits`); mlx5 rounds 0 up to 1 anyway.
                max_recv_sge: self.max_recv_sge.max(1),
                max_inline_data: self.max_inline_data,
            },
            qp_type: T::TYPE,
            comp_mask: ffi::ibv_qp_init_attr_mask::IBV_QP_INIT_ATTR_PD.0
                | ffi::ibv_qp_init_attr_mask::IBV_QP_INIT_ATTR_SEND_OPS_FLAGS.0,
            pd: self.pd.as_raw(),
            // The extended send operations driven through the doorbell post API: the transport's
            // default set, or whatever the builder was told to request instead.
            send_ops_flags: send_ops.0 as u64,
            ..Default::default()
        }
    }

    /// Create a new [`PreparedQueuePair`] from this builder template (`ibv_create_qp_ex`, or
    /// `efadv_create_qp_ex` for SRD).
    ///
    /// The returned `PreparedQueuePair` is associated with the builder's `ProtectionDomain`.
    ///
    /// This method will fail if an unreliable-connection (UC) queue pair is associated with an
    /// SRQ (devices support SRQs on RC and UD queue pairs).
    ///
    /// # Errors
    ///
    ///  - [`QueryPort`](Error::QueryPort): querying the builder's port failed (`ibv_query_port`).
    ///  - [`PortNotActive`](Error::PortNotActive): the port is not in the `ACTIVE` or `ARMED`
    ///    state, so its GID table and routing are unusable. A raw packet queue pair uses neither,
    ///    and is built on a port in any state.
    ///  - [`QueryDevice`](Error::QueryDevice): querying the device's RDMA read and atomic limits,
    ///    which a reliable connection defaults to, failed (`ibv_query_device`).
    ///  - [`CreateQueuePair`](Error::CreateQueuePair): a completion queue belongs to another
    ///    device context than the protection domain, or the shared receive queue to another
    ///    protection domain, or the creation failed (`EINVAL` for an invalid `ProtectionDomain`
    ///    or `CompletionQueue`, or an invalid value in `max_send_wr`, `max_recv_wr`, or
    ///    `max_inline_data`; `ENOMEM` when out of resources; `ENOSYS` when the device does not
    ///    support this Transport Service Type; `EPERM` without enough permissions to create a QP
    ///    with this Transport Service Type, as for a raw packet one without `CAP_NET_RAW`).
    ///  - [`Unsupported`](Error::Unsupported): the provider declined the transport or the
    ///    requested send operations (`EOPNOTSUPP`; on EFA, RDMA READ or WRITE on a device without
    ///    them), or created the queue pair without the extended work-request interface this crate
    ///    posts through (`ibv_qp_to_qp_ex` returned no handle).
    pub fn build(&self) -> Result<PreparedQueuePair<T>> {
        T::create(self)
    }

    /// The `ibv_create_qp_ex` creation of every transport but SRD.
    pub(crate) fn create_qp_ex(&self) -> Result<PreparedQueuePair<T>> {
        self.check_same_context()?;
        let resolved = self.resolve()?;
        let mut attr = ffi::ibv_qp_init_attr_ex {
            srq: self.srq.as_ref().map_or(ptr::null_mut(), |s| s.as_raw()),
            ..self.init_attr_ex(resolved.send_ops)
        };
        #[cfg(feature = "mlx5")]
        if self.mlx5_no_scatter_to_cqe {
            let mut mlx5_attr = ffi::mlx5dv_qp_init_attr {
                comp_mask: ffi::mlx5dv_qp_init_attr_mask::MLX5DV_QP_INIT_ATTR_MASK_QP_CREATE_FLAGS.0
                    as u64,
                create_flags: ffi::mlx5dv_qp_create_flags::MLX5DV_QP_CREATE_DISABLE_SCATTER_TO_CQE
                    .0,
                ..Default::default()
            };
            let qp = unsafe {
                ffi::mlx5dv_create_qp(self.pd.context().as_raw(), &mut attr, &mut mlx5_attr)
            };
            let qp = nonnull(qp, Error::CreateQueuePair)
                .map_err(|e| e.for_operation(&"mlx5dv_create_qp"))?;
            return self.prepared(qp, &attr, resolved);
        }
        let qp = nonnull(
            unsafe { ffi::ibv_create_qp_ex(self.pd.context().as_raw(), &mut attr) },
            Error::CreateQueuePair,
        )?;
        self.prepared(qp, &attr, resolved)
    }

    /// Wraps `qp`, just created from `attr`, as the prepared queue pair this builder describes:
    /// the end of every transport's `build`. Creation wrote the granted capacities back into
    /// `attr`, and the queue pair holds the shared receive queue `attr` attached it to, if any.
    pub(crate) fn prepared(
        &self,
        qp: *mut ffi::ibv_qp,
        attr: &ffi::ibv_qp_init_attr_ex,
        resolved: Resolved,
    ) -> Result<PreparedQueuePair<T>> {
        let qp_ex = unsafe { ffi::ibv_qp_to_qp_ex(qp) };
        let prepared = self.wrap(qp, attr, qp_ex, resolved);
        // `ibv_qp_to_qp_ex` hands out the extended view only when the provider installed the
        // work-request table; one that accepted the send-operations mask without doing so has
        // made a queue pair this crate could never post to. Dropping `prepared` destroys it.
        if qp_ex.is_null() {
            return Err(Error::Unsupported {
                operation: &"ibv_qp_to_qp_ex",
                errno: nix::libc::EOPNOTSUPP,
            });
        }
        Ok(prepared)
    }

    /// Wraps `qp`, created from `attr`, with `qp_ex` as its extended view: null for a queue pair
    /// from `build_legacy`, which has none.
    fn wrap(
        &self,
        qp: *mut ffi::ibv_qp,
        attr: &ffi::ibv_qp_init_attr_ex,
        qp_ex: *mut ffi::ibv_qp_ex,
        resolved: Resolved,
    ) -> PreparedQueuePair<T> {
        PreparedQueuePair {
            lid: resolved.lid,
            roce: resolved.roce,
            qp: QueuePair {
                pd: self.pd.clone(),
                _srq: if attr.srq.is_null() {
                    None
                } else {
                    self.srq.clone()
                },
                _send_cq: self.send.clone(),
                _recv_cq: self.recv.clone(),
                qp,
                qp_ex,
                // At most what was asked for: mlx5 writes back a capacity that went negative when
                // the work request has no room left for an inline segment (`max_send_sge` 0).
                max_inline_data: self.max_inline_data.min(attr.cap.max_inline_data),
                max_send_sge: self.max_send_sge,
                port_num: self.port_num,
                flows: Flows::default(),
                _transport: std::marker::PhantomData,
            },
            gid_index: self.gid_index,
            traffic_class: self.traffic_class,
            service_level: self.service_level,
            bring_up: resolved.bring_up,
        }
    }
}

/// What a queue pair takes from its port and device at the time it is built
/// ([`QueuePairBuilder::resolve`]).
pub(crate) struct Resolved {
    /// port local identifier
    lid: u16,
    /// whether the port's link layer is Ethernet (RoCE), which routes every packet by GID
    roce: bool,
    /// the send operations to create the queue pair with
    pub(crate) send_ops: SendOps,
    /// the builder's bring-up attributes, with the defaults the port and device decide
    bring_up: BringUp,
}

impl<T: Connected> QueuePairBuilder<T> {
    /// Set the access flags for the new `QueuePair`.
    ///
    /// Defaults to [`AccessFlags::LOCAL_WRITE`].
    pub fn set_access_flags(&mut self, access: AccessFlags) -> &mut Self {
        self.bring_up.init.set_access_flags(access);
        self
    }

    /// Set the path MTU.
    ///
    /// Defaults to the port's active MTU.
    pub fn set_path_mtu(&mut self, path_mtu: Mtu) -> &mut Self {
        self.bring_up.rtr.set_path_mtu(path_mtu);
        self
    }
}

impl<T: Transport + sealed::Legacy> QueuePairBuilder<T> {
    /// Create a new [`PreparedQueuePair`] from this builder template with the legacy
    /// `ibv_create_qp`, for providers without the extended queue-pair verbs (`irdma`, and `mlx4`
    /// for raw packet).
    ///
    /// Send on it with [`post_send`](QueuePair::post_send). It has no extended work-request
    /// interface: [`as_raw_ex`](QueuePair::as_raw_ex) returns null and
    /// [`start_send`](QueuePair::start_send) panics. The send operations of
    /// [`set_send_ops`](Self::set_send_ops) are ignored. It exists on RC, UC, UD, and raw packet;
    /// an SRD queue pair comes only from EFA's own verb.
    ///
    /// # Errors
    ///
    ///  - [`QueryPort`](Error::QueryPort), [`PortNotActive`](Error::PortNotActive),
    ///    [`QueryDevice`](Error::QueryDevice): as for [`build`](Self::build).
    ///  - [`CreateQueuePair`](Error::CreateQueuePair): a completion queue belongs to another
    ///    device context than the protection domain, or the shared receive queue to another
    ///    protection domain, or `ibv_create_qp` failed (`EINVAL` for an invalid value in the queue
    ///    pair attributes, `ENOMEM` when out of resources).
    ///  - [`Unsupported`](Error::Unsupported): the provider does not create this transport
    ///    (`EOPNOTSUPP`; irdma refuses UC).
    ///
    /// # Examples
    ///
    /// `build` never falls back to this on its own. To run on providers with and without the
    /// extended verbs, fall back explicitly; [`post_send`](QueuePair::post_send) sends on either
    /// result:
    ///
    /// ```no_run
    /// # use ibverbs::{Error, PreparedQueuePair, QueuePairBuilder, Result};
    /// # use ibverbs::transport::{Rc};
    /// # fn f(builder: &QueuePairBuilder<Rc>) -> Result<PreparedQueuePair<Rc>> {
    /// match builder.build() {
    ///     Err(Error::Unsupported { .. }) => builder.build_legacy(),
    ///     built => built,
    /// }
    /// # }
    /// ```
    pub fn build_legacy(&self) -> Result<PreparedQueuePair<T>> {
        // Asking for nothing beyond the protection domain makes the `ibv_create_qp_ex` shim
        // create the queue pair with `ibv_create_qp`, as the C inline does.
        self.check_same_context()?;
        let resolved = self.resolve()?;
        let mut attr = ffi::ibv_qp_init_attr_ex {
            srq: self.srq.as_ref().map_or(ptr::null_mut(), |s| s.as_raw()),
            comp_mask: ffi::ibv_qp_init_attr_mask::IBV_QP_INIT_ATTR_PD.0,
            ..self.init_attr_ex(SendOps::empty())
        };
        let qp = nonnull(
            unsafe { ffi::ibv_create_qp_ex(self.pd.context().as_raw(), &mut attr) },
            Error::CreateQueuePair,
        )
        .map_err(|e| e.for_operation(&"ibv_create_qp"))?;
        // No `ibv_qp_to_qp_ex` here: it reads the `verbs_qp` fields that follow the `ibv_qp`, and
        // a provider without the extended verbs (irdma) allocates its own fields there instead.
        Ok(self.wrap(qp, &attr, ptr::null_mut(), resolved))
    }
}

impl<T: Reliable> QueuePairBuilder<T> {
    /// Sets the minimum RNR NAK timer for the new `QueuePair`: the wait it demands of its peer,
    /// in each receiver-not-ready NAK, before the peer retries a send that arrived while no
    /// receive was posted. It does not affect RNR NAKs sent for other reasons.
    ///
    /// The device supports 32 discrete delays between 0.01 ms and 655.36 ms;
    /// [`RnrTimer::at_least`] rounds a [`Duration`] up to the next one.
    ///
    /// Defaults to a 2.56 ms delay.
    pub fn set_min_rnr_timer(&mut self, timer: RnrTimer) -> &mut Self {
        self.bring_up.rtr.set_min_rnr_timer(timer);
        self
    }

    /// Sets the minimum time the new `QueuePair` waits for an ACK/NACK from the remote QP before
    /// retransmitting the packet.
    ///
    /// The device supports exactly the timeouts `4.096 µs × 2^n` for `n` in `1..=31` (8.192 µs up
    /// to about 2.4 hours); [`AckTimeout::at_least`] rounds a [`Duration`] up to the next one.
    /// [`AckTimeout::INFINITE`] waits forever (useful for debugging): if a packet is lost and no
    /// ACK or NACK arrives, no retry ever occurs and the QP just stops sending data.
    ///
    /// A device waits between one and four times the timeout before each retransmission, so the
    /// timeout and the [retry count](Self::set_retry_count) together bound how long a peer may
    /// stay silent before the request fails with
    /// [`RetryExceeded`](crate::WcStatus::RetryExceeded) and the queue pair enters the error
    /// state. A network that pauses traffic (priority flow control on RoCE, a failover) is silent
    /// for milliseconds, which timeouts in the microseconds do not survive.
    ///
    /// Defaults to 67.1 ms (`n` = 14), which with the default retry count gives a peer between
    /// half a second and two seconds.
    pub fn set_ack_timeout(&mut self, timeout: AckTimeout) -> &mut Self {
        self.bring_up.rts.set_ack_timeout(timeout);
        self
    }

    /// Sets the total number of times that the new `QueuePair` will try to resend the packets
    /// before reporting an error because the remote side doesn't answer in the primary path.
    ///
    /// This 3-bit value defaults to 7.
    ///
    /// # Panics
    ///
    /// Panics if a count higher than 7 is given.
    pub fn set_retry_count(&mut self, count: u8) -> &mut Self {
        self.bring_up.rts.set_retry_count(count);
        self
    }

    /// Sets the total number of times that the new `QueuePair` will try to resend the packets when
    /// an RNR NACK was sent by the remote QP before reporting an error.
    ///
    /// This 3-bit value defaults to 7, which is special: it retries indefinitely while the remote
    /// side answers with an RNR NAK, so a send to a peer that never posts a receive never
    /// completes. With a lower value, a peer that is late with its receives by a few
    /// [RNR timers](Self::set_min_rnr_timer) fails the request with
    /// [`RnrRetryExceeded`](crate::WcStatus::RnrRetryExceeded) and the queue pair enters the error
    /// state.
    ///
    /// # Panics
    ///
    /// Panics if a limit higher than 7 is given.
    pub fn set_rnr_retry(&mut self, n: u8) -> &mut Self {
        self.bring_up.rts.set_rnr_retry(n);
        self
    }

    /// Set how many RDMA reads and atomic operations this queue pair may have outstanding as the
    /// initiator. [`handshake`](PreparedQueuePair::handshake) lowers it to the responder resources
    /// the peer advertises in its endpoint
    /// ([`max_dest_rd_atomic`](QueuePairEndpoint::max_dest_rd_atomic)), since exceeding them is a
    /// protocol error.
    ///
    /// Defaults to the device's limit (`max_qp_init_rd_atom` in
    /// [`Context::query_device`](crate::Context::query_device)), as librdmacm does: with a single
    /// outstanding operation, every read and atomic waits for the previous one's response.
    pub fn set_max_rd_atomic(&mut self, max_rd_atomic: u8) -> &mut Self {
        self.bring_up.rts.set_max_rd_atomic(max_rd_atomic);
        self
    }

    /// Set how many incoming RDMA reads and atomic operations this queue pair can service at once
    /// as the responder. [`PreparedQueuePair::endpoint`] advertises it, and the peer's handshake
    /// caps its own [`max_rd_atomic`](Self::set_max_rd_atomic) to it.
    ///
    /// Defaults to the device's limit (`max_qp_rd_atom` in
    /// [`Context::query_device`](crate::Context::query_device)).
    pub fn set_max_dest_rd_atomic(&mut self, max_dest_rd_atomic: u8) -> &mut Self {
        self.bring_up.rtr.set_max_dest_rd_atomic(max_dest_rd_atomic);
        self
    }
}

/// An allocated but uninitialized `QueuePair`. Created by [`QueuePairBuilder::build`].
///
/// Specifically, this `QueuePair` has been allocated (with `ibv_create_qp_ex`, `ibv_create_qp`, or
/// `efadv_create_qp_ex` for SRD), but has not yet been initialized with calls to `ibv_modify_qp`.
///
/// To complete the construction of the `QueuePair`, you will need to obtain the
/// [`QueuePairEndpoint`] of the remote end (by using [`endpoint`](Self::endpoint)), and then call
/// [`handshake`](Self::handshake) on both sides with the other side's endpoint:
///
/// ```text
/// // on host 1, which connects
/// let pqp: PreparedQueuePair = ...;
/// host2.send(pqp.endpoint()?);
/// let host2end = host2.recv();
/// let qp = pqp.handshake(host2end)?;
/// // host 2 is ready by now: send
///
/// // on host 2, which answers
/// let pqp: PreparedQueuePair = ...;
/// let host1end = host1.recv();
/// let host2end = pqp.endpoint()?;
/// let qp = pqp.handshake(host1end)?;
/// host1.send(host2end);
/// // host 1 may still be in its handshake: let it send first
/// ```
///
/// The answering side finishes its `handshake` before it replies, so it is ready for whatever the
/// connecting side sends once that side's own `handshake` returns. A queue pair drops what
/// arrives before its `handshake` is done, and the sender retransmits only after its
/// [ACK timeout](QueuePairBuilder::set_ack_timeout): a message in the other direction, sent while the
/// connecting side is still in its `handshake`, arrives late by at least that long.
///
/// For a runnable version of this exchange (self-connected, so it fits one process), see
/// `examples/loopback.rs`; `examples/rdmacm_connect.rs` shows the same bring-up driven by the
/// connection manager instead. Datagram transports (UD and SRD) and raw packet are connectionless
/// and are brought up with `activate` instead of `handshake`.
#[must_use = "a prepared queue pair is destroyed when dropped; connect it with `handshake` or `activate`"]
pub struct PreparedQueuePair<T: Transport> {
    qp: QueuePair<T>,
    /// port local identifier
    lid: u16,
    /// whether the port's link layer is Ethernet (RoCE), which routes every packet by GID
    roce: bool,
    // carried from builder
    gid_index: Option<u32>,
    /// traffic class set in Global Routing Headers, only used if `gid_index` is set.
    traffic_class: u8,
    /// service level (0-15). Higher value means higher priority.
    service_level: u8,
    bring_up: BringUp,
}

/// The `INIT`, `RTR`, and `RTS` attributes of a queue pair's bring-up as the builder configured
/// them: seeded with the transport's defaults, each setter writes into the transition that applies
/// its value. The `*_attributes` methods add only what depends on the peer or the call: a
/// connected transport's route, remote queue pair number, and receive-queue PSN at `RTR` (and the
/// cap of its RDMA read and atomic depth at `RTS`), or a datagram transport's Q_Key at `INIT`.
#[derive(Clone)]
struct BringUp {
    init: QueuePairAttribute,
    rtr: QueuePairAttribute,
    rts: QueuePairAttribute,
}

impl BringUp {
    /// The attributes a queue pair of `qp_type` on port `port_num` starts from, before any
    /// setter. A raw packet queue pair takes its port and nothing else: it has no partition key,
    /// packet sequence number, or access flags, and the kernel refuses a transition that names
    /// one.
    fn defaults(qp_type: ffi::ibv_qp_type, port_num: u8) -> BringUp {
        use ffi::ibv_qp_type as T;
        let reliable = qp_type == T::IBV_QPT_RC;
        let connected = reliable || qp_type == T::IBV_QPT_UC;
        let mut init = QueuePairAttribute::new();
        init.set_state(QueuePairState::Init).set_port(port_num);
        let mut rtr = QueuePairAttribute::new();
        rtr.set_state(QueuePairState::ReadyToReceive);
        let mut rts = QueuePairAttribute::new();
        rts.set_state(QueuePairState::ReadyToSend);
        if qp_type != T::IBV_QPT_RAW_PACKET {
            init.set_pkey_index(0);
            rts.set_sq_psn(0);
        }
        if connected {
            init.set_access_flags(AccessFlags::LOCAL_WRITE);
        }
        if reliable {
            rtr.set_min_rnr_timer(RnrTimer::from_encoding(16));
            // The values of rdma-core's examples (`rc_pingpong`), and the retry counts of a
            // connection made through the connection manager.
            rts.set_ack_timeout(AckTimeout::from_exponent(14))
                .set_retry_count(7)
                .set_rnr_retry(7);
        }
        BringUp { init, rtr, rts }
    }
}

/// The largest queue pair number and packet sequence number: both are 24-bit fields, and the
/// setters refuse wider values rather than leave the excess bits to the provider, which ionic,
/// EFA, irdma, and mana pass on to the device with the PSNs.
pub(crate) const MAX_24_BITS: u32 = 0xFF_FFFF;

/// An identifier for the network endpoint of a `QueuePair`. Returned by
/// [`PreparedQueuePair::endpoint`], to exchange with the peer through
/// [`to_bytes`](Self::to_bytes)/[`from_bytes`](Self::from_bytes) — small enough to ride in an
/// rdmacm connection request's `private_data`.
///
/// Internally, this contains the `QueuePair`'s `qp_num`, its port's `lid` and `gid`, the
/// packet sequence number the queue pair's send queue starts at, and how many RDMA reads and
/// atomics it services at once.
#[derive(Copy, Clone, PartialEq, Eq, Hash, Debug)]
pub struct QueuePairEndpoint {
    /// the `QueuePair`'s `qp_num` (24 bits)
    pub qp_num: u32,
    /// the port's `lid`
    pub lid: u16,
    /// the port's `gid` at the configured index, used for global routing
    pub gid: Option<Gid>,
    /// the packet sequence number (24 bits) this queue pair's send queue starts at, which the
    /// peer's receive queue must expect (see [`QueuePairBuilder::set_sq_psn`])
    pub psn: u32,
    /// how many incoming RDMA reads and atomics this queue pair services at once (its responder
    /// resources, see [`QueuePairBuilder::set_max_dest_rd_atomic`]); the peer issues at most this
    /// many at a time. Zero for a transport without RDMA reads.
    pub max_dest_rd_atomic: u8,
}

impl QueuePairEndpoint {
    /// The length of the wire encoding produced by [`to_bytes`](Self::to_bytes).
    pub const WIRE_LEN: usize = 28;

    /// Encodes this endpoint in the crate's stable wire format, for exchanging with the peer over
    /// any transport (it also fits an rdmacm connection request's 56-byte `private_data`).
    ///
    /// The layout, in network byte order: one flags byte (bit 0: a GID is present; all other bits
    /// zero), the queue pair number (4 bytes), the LID (2 bytes), the raw GID (16 bytes, zeroed
    /// when absent), the starting PSN (4 bytes), and the responder resources (1 byte). Adding fields to the format means a new,
    /// longer encoding — this one stays decodable.
    pub fn to_bytes(&self) -> [u8; Self::WIRE_LEN] {
        let mut out = [0u8; Self::WIRE_LEN];
        out[0] = self.gid.is_some() as u8;
        out[1..5].copy_from_slice(&self.qp_num.to_be_bytes());
        out[5..7].copy_from_slice(&self.lid.to_be_bytes());
        if let Some(gid) = self.gid {
            out[7..23].copy_from_slice(&<[u8; 16]>::from(gid));
        }
        out[23..27].copy_from_slice(&self.psn.to_be_bytes());
        out[27] = self.max_dest_rd_atomic;
        out
    }

    /// Decodes an endpoint from the wire format produced by [`to_bytes`](Self::to_bytes).
    ///
    /// # Errors
    ///
    ///  - [`MalformedWireFormat`](Error::MalformedWireFormat): the flags byte carries bits this
    ///    version does not know, the GID bytes are not zero although no GID is flagged, or the
    ///    queue pair number or PSN is wider than its 24 bits.
    pub fn from_bytes(bytes: &[u8; Self::WIRE_LEN]) -> Result<Self> {
        let gid = match bytes[0] {
            // Zero when absent, so that a later version can give those bytes a meaning.
            0 if bytes[7..23] == [0; 16] => None,
            1 => {
                let raw: [u8; 16] = bytes[7..23].try_into().expect("slice length is fixed");
                Some(Gid::from(raw))
            }
            _ => return Err(Error::MalformedWireFormat),
        };
        let qp_num = u32::from_be_bytes(bytes[1..5].try_into().expect("slice length is fixed"));
        let psn = u32::from_be_bytes(bytes[23..27].try_into().expect("slice length is fixed"));
        if qp_num > MAX_24_BITS || psn > MAX_24_BITS {
            return Err(Error::MalformedWireFormat);
        }
        Ok(QueuePairEndpoint {
            qp_num,
            lid: u16::from_be_bytes(bytes[5..7].try_into().expect("slice length is fixed")),
            gid,
            psn,
            max_dest_rd_atomic: bytes[27],
        })
    }
}

impl<T: Transport> PreparedQueuePair<T> {
    /// Extracts the still-uninitialized (`RESET`) queue pair without transitioning it, so you can
    /// drive the state machine yourself with [`QueuePair::modify`] instead of using `handshake` /
    /// `activate`.
    ///
    /// This is an escape hatch for fully manual bring-up (custom partition keys, packet sequence
    /// numbers, alternate paths, and so on). The returned queue pair is in `RESET` and cannot send
    /// or receive until you transition it through `INIT`, `RTR`, and `RTS`; most users should prefer
    /// `handshake`/`activate`. The RDMA connection manager (the `rdmacm` module, behind the
    /// feature of the same name) uses this to drive the transitions itself.
    pub fn into_queue_pair(self) -> QueuePair<T> {
        self.qp
    }
}

impl<T: Messaging> PreparedQueuePair<T> {
    /// Get the network endpoint for this `QueuePair`.
    ///
    /// This endpoint will need to be communicated to the `QueuePair` on the remote end. On RoCE,
    /// set a GID index on the builder ([`QueuePairBuilder::set_gid_index`]) first: the endpoint
    /// carries a GID only then, and the peer cannot route to one without it.
    ///
    /// The GID is queried on every call, but the LID is the port's when the builder was created
    /// ([`ProtectionDomain::create_qp`](crate::ProtectionDomain::create_qp)): on InfiniBand it is
    /// stale once the subnet manager changes the port's LID
    /// ([`AsyncEventType::LidChange`](crate::AsyncEventType::LidChange)).
    ///
    /// # Errors
    ///
    ///  - [`QueryGid`](Error::QueryGid): querying the GID at the configured index failed
    ///    (`ibv_query_gid`), or that entry of the GID table is empty (`ENODATA`).
    pub fn endpoint(&self) -> Result<QueuePairEndpoint> {
        let gid = if let Some(gid_index) = self.gid_index {
            Some(
                self.qp
                    .pd
                    .context()
                    .query_gid(self.qp.port_num, gid_index)?,
            )
        } else {
            None
        };
        Ok(QueuePairEndpoint {
            qp_num: self.qp.qp_num(),
            lid: self.lid,
            gid,
            psn: self.bring_up.rts.sq_psn(),
            // Unset, so zero, on the transports without RDMA reads.
            max_dest_rd_atomic: self.bring_up.rtr.max_dest_rd_atomic(),
        })
    }
}

impl<T: Datagram> PreparedQueuePair<T> {
    /// The attributes [`activate`](PreparedQueuePair::activate) applies, in order: `INIT` on the
    /// queue pair's port with `qkey` (a datagram queue pair has no access flags), `RTR` (no path
    /// or destination: datagrams are addressed per send), and `RTS` starting the send queue at
    /// the builder's PSN.
    ///
    /// Exposed so a manual bring-up ([`into_queue_pair`](Self::into_queue_pair) plus
    /// [`QueuePair::modify`]) can start from what `activate` would do and adjust it.
    pub fn activate_attributes(&self, qkey: u32) -> [QueuePairAttribute; 3] {
        let BringUp { mut init, rtr, rts } = self.bring_up.clone();
        init.set_qkey(qkey);
        [init, rtr, rts]
    }

    /// Activate this datagram queue pair (UD, or SRD behind the `efa` feature).
    ///
    /// Unlike a connected transport's handshake, a datagram transport is connectionless: there is
    /// no remote endpoint to exchange, so the queue pair is transitioned `INIT -> RTR -> RTS` with
    /// the given `qkey` ([`activate_attributes`](Self::activate_attributes)). Incoming datagrams
    /// whose Q_Key does not match `qkey` are discarded (a sender whose work request sets the
    /// Q_Key's most significant bit transmits with its own QP's Q_Key instead). A `qkey` with that
    /// bit set is a privileged one: since Linux 6.4, using it needs `CAP_NET_RAW` (or, since 6.7,
    /// `rdma system set privileged-qkey on`).
    ///
    /// Each datagram is addressed individually at send time with an [`AddressHandle`]; see
    /// [`SendBatch::to`].
    ///
    /// # Errors
    ///
    ///  - [`ModifyQueuePair`](Error::ModifyQueuePair): a state transition failed (`EINVAL` for an
    ///    invalid value in `attr` or `attr_mask`, `ENOMEM` when out of resources, `EPERM` for a
    ///    privileged `qkey` without the privilege).
    pub fn activate(self, qkey: u32) -> Result<QueuePair<T>> {
        self.activate_with(qkey, |_| Ok(()))
    }

    /// As [`activate`](Self::activate), running `prepare` on the queue pair while it is in
    /// `INIT`, before it can receive: the place to post the first receives, so that no datagram
    /// arrives before them (one that does is dropped).
    ///
    /// # Errors
    ///
    /// Those of [`activate`](Self::activate), plus whatever `prepare` returns, which abandons the
    /// bring-up (the queue pair is destroyed, discarding what was posted to it).
    pub fn activate_with(
        self,
        qkey: u32,
        prepare: impl FnOnce(&QueuePair<T>) -> Result<()>,
    ) -> Result<QueuePair<T>> {
        let [init, rtr, rts] = self.activate_attributes(qkey);
        let mut qp = self.qp;
        qp.modify(&init)?;
        prepare(&qp)?;
        qp.modify(&rtr)?;
        qp.modify(&rts)?;
        Ok(qp)
    }
}

impl PreparedQueuePair<RawPacket> {
    /// Activate this raw packet queue pair: it has no peer and no key, so it is transitioned
    /// `INIT -> RTR -> RTS` on its port with nothing else to configure.
    ///
    /// The queue pair can send from then on. It receives once receives are posted
    /// ([`QueuePair::post_recv`]) and a flow rule steers packets to it
    /// ([`QueuePair::attach_flow`]); a packet that matches a rule while no receive is posted is
    /// dropped, so post the receives first.
    ///
    /// # Errors
    ///
    ///  - The errors of [`QueuePair::modify`], when a state transition fails.
    pub fn activate(self) -> Result<QueuePair<RawPacket>> {
        let BringUp { init, rtr, rts } = self.bring_up;
        let mut qp = self.qp;
        qp.modify(&init)?;
        qp.modify(&rtr)?;
        qp.modify(&rts)?;
        Ok(qp)
    }
}

impl<T: Connected> PreparedQueuePair<T> {
    /// The attributes [`handshake`](Self::handshake) applies to reach `INIT`: the queue pair's
    /// port, partition-key index 0, and the builder's access flags.
    ///
    /// The three `*_attributes` methods are exposed so a manual bring-up
    /// ([`into_queue_pair`](Self::into_queue_pair) plus [`QueuePair::modify`]) can start from
    /// exactly what the handshake would do and adjust it — a partition key, an alternate path, a
    /// timer — instead of rebuilding the address vector by hand.
    pub fn init_attributes(&self) -> QueuePairAttribute {
        self.bring_up.init.clone()
    }

    /// The attributes [`handshake`](Self::handshake) applies to reach `RTR` for `remote`: the
    /// address vector to it (a global route through the builder's GID index when `remote` carries
    /// a GID, with a hop limit of `0xff` and the builder's traffic class and service level), its
    /// queue pair number and starting PSN, and the builder's path MTU, RNR timer, and
    /// responder-side RDMA limit.
    ///
    /// # Errors
    ///
    ///  - [`GidMismatch`](Error::GidMismatch): `remote` carries a GID, but no `gid_index` was
    ///    set on the builder to route from.
    ///  - [`GidRequired`](Error::GidRequired): the port is RoCE, but `remote` carries no GID.
    ///  - [`ModifyQueuePair`](Error::ModifyQueuePair) with [`io::ErrorKind::InvalidInput`]: the
    ///    path MTU is not a valid MTU encoding, as when the port reported no active MTU to default
    ///    to and none was set with [`QueuePairBuilder::set_path_mtu`]; or `remote` carries a GID
    ///    and the builder's GID index is above 255, more than an address vector can hold; or
    ///    `remote`'s queue pair number or PSN is wider than 24 bits (which
    ///    [`from_bytes`](QueuePairEndpoint::from_bytes) refuses, but its fields are public).
    pub fn rtr_attributes(&self, remote: &QueuePairEndpoint) -> Result<QueuePairAttribute> {
        if remote.qp_num > MAX_24_BITS || remote.psn > MAX_24_BITS {
            return Err(Error::ModifyQueuePair(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "the remote queue pair number {:#x} and PSN {:#x} must fit in 24 bits",
                    remote.qp_num, remote.psn
                ),
            )));
        }
        let mut path = AddressHandleAttribute::new(self.qp.port_num);
        path.set_dest_lid(remote.lid)
            .set_service_level(self.service_level);
        if let Some(gid) = remote.gid {
            let sgid_index = self.gid_index.ok_or(Error::GidMismatch)?;
            // The address vector carries the index in 8 bits (`ibv_global_route.sgid_index`, and
            // the kernel ABI's), so a larger one would route from whatever entry it truncates to.
            let sgid_index = u8::try_from(sgid_index).map_err(|_| {
                Error::ModifyQueuePair(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!(
                        "GID index {sgid_index} is above 255, the highest an address vector can \
                         route from"
                    ),
                ))
            })?;
            path.set_grh(gid, sgid_index, 0xff, self.traffic_class);
        } else if self.roce {
            // RoCE routes every packet by GID; the kernel refuses an address vector without one
            // with nothing but `EINVAL`.
            return Err(Error::GidRequired);
        }
        let mut attr = self.bring_up.rtr.clone();
        // A port that reports no active MTU (rxe on a netdev whose MTU is too small for 256-byte
        // packets, or mlx5 RoCE without a netdev) leaves the default path MTU unknown, which mlx5
        // refuses with nothing but `EINVAL` and rxe accepts as an MTU of -1.
        if let Mtu::Unknown(raw) = attr.path_mtu() {
            return Err(Error::ModifyQueuePair(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "the path MTU {raw} is not a valid MTU encoding (the port reports no active \
                     MTU); set one with QueuePairBuilder::set_path_mtu"
                ),
            )));
        }
        attr.set_address_vector(&path)
            .set_dest_qp_num(remote.qp_num)
            // The receive queue starts at the PSN the peer's send queue starts at.
            .set_rq_psn(remote.psn);
        Ok(attr)
    }

    /// The attributes [`handshake`](Self::handshake) applies to reach `RTS` with `remote`: the
    /// send queue's starting PSN (the one [`endpoint`](Self::endpoint) advertises) and the
    /// builder's ACK timeout, retry counts, and initiator-side RDMA limit, capped to the responder
    /// resources `remote` advertises.
    pub fn rts_attributes(&self, remote: &QueuePairEndpoint) -> QueuePairAttribute {
        let mut attr = self.bring_up.rts.clone();
        if attr
            .mask()
            .contains(QueuePairAttributeMask::MAX_QP_RD_ATOMIC)
        {
            // More outstanding reads and atomics than the peer has responder resources for is a
            // protocol error, which the peer answers with an invalid-request NAK.
            attr.set_max_rd_atomic(attr.max_rd_atomic().min(remote.max_dest_rd_atomic));
        }
        attr
    }

    /// Set up the `QueuePair` such that it is ready to exchange packets with a remote `QueuePair`.
    ///
    /// Applies [`init_attributes`](Self::init_attributes),
    /// [`rtr_attributes`](Self::rtr_attributes), and [`rts_attributes`](Self::rts_attributes) in
    /// turn with [`QueuePair::modify`], moving the queue pair through `INIT`, `RTR`, and `RTS`
    /// with the settings configured on the builder. Further discussion of the protocol can be
    /// found on [RDMAmojo]. Use [`into_queue_pair`](Self::into_queue_pair) to drive the state
    /// machine yourself instead, starting from those same attributes if you like.
    ///
    /// If the endpoint contains a GID, the routing is global (`is_global = 1`, hop limit `0xff`).
    /// The packet sequence numbers pair up through the endpoints: the local send queue starts at
    /// this queue pair's PSN ([`QueuePairBuilder::set_sq_psn`], carried to the peer by
    /// [`endpoint`](Self::endpoint)), and the local receive queue starts at the PSN in `remote`.
    /// The partition-key index and the source path bits are 0.
    ///
    /// # Errors
    ///
    ///  - [`GidMismatch`](Error::GidMismatch): the remote endpoint carries a GID, but no
    ///    `gid_index` was set on the builder to route from.
    ///  - [`GidRequired`](Error::GidRequired): the port is RoCE, but the remote endpoint carries
    ///    no GID.
    ///  - [`ModifyQueuePair`](Error::ModifyQueuePair) with [`io::ErrorKind::InvalidInput`]: the
    ///    path MTU is not a valid MTU encoding, the GID index to route from is above 255, or the
    ///    remote queue pair number or PSN is wider than 24 bits (see
    ///    [`rtr_attributes`](Self::rtr_attributes)).
    ///  - The errors of [`QueuePair::modify`]: [`ModifyQueuePair`](Error::ModifyQueuePair) when
    ///    a transition fails (for example because the remote endpoint is unreachable — on RoCE,
    ///    the error spells out the route that failed), or its typed diagnoses of a rejected
    ///    attribute set.
    ///
    /// [RDMAmojo]: http://www.rdmamojo.com/2014/01/18/connecting-queue-pairs/
    pub fn handshake(self, remote: QueuePairEndpoint) -> Result<QueuePair<T>> {
        self.handshake_with(remote, |_| Ok(()))
    }

    /// As [`handshake`](Self::handshake), running `prepare` on the queue pair while it is in
    /// `INIT`, before it can receive: the place to post the receives the peer's first messages
    /// need. Posted after `handshake` returns instead, they race the peer's first send, which on
    /// missing them is retried after a receiver-not-ready back-off (RC; it fails once the peer's
    /// [`set_rnr_retry`](QueuePairBuilder::set_rnr_retry) budget is spent) or dropped (UC).
    ///
    /// # Errors
    ///
    /// Those of [`handshake`](Self::handshake), plus whatever `prepare` returns, which abandons
    /// the handshake (the queue pair is destroyed, discarding what was posted to it).
    pub fn handshake_with(
        self,
        remote: QueuePairEndpoint,
        prepare: impl FnOnce(&QueuePair<T>) -> Result<()>,
    ) -> Result<QueuePair<T>> {
        let init = self.init_attributes();
        let rtr = self.rtr_attributes(&remote)?;
        let rts = self.rts_attributes(&remote);
        let mut qp = self.qp;
        qp.modify(&init)?;
        prepare(&qp)?;
        if let Err(err) = qp.modify(&rtr) {
            // On RoCE, the provider resolves the route to the remote GID during this transition,
            // and reports a GID that does not answer as a timeout or unreachable network. Spell
            // that out: it is the most common RoCE bring-up failure, and "connection timed out"
            // alone sends people looking at the wrong layer.
            return Err(match err {
                Error::ModifyQueuePair(source)
                    if remote.gid.is_some()
                        && matches!(
                            source.raw_os_error(),
                            Some(nix::libc::ETIMEDOUT | nix::libc::ENETUNREACH)
                        ) =>
                {
                    Error::ModifyQueuePair(io::Error::new(
                        source.kind(),
                        format!(
                            "resolving the route to the remote GID failed ({source}); on RoCE this \
                             usually means the remote GID does not answer on the network of the \
                             local GID at index {}, or a firewall drops RoCE (UDP 4791) traffic",
                            rtr.as_raw().ah_attr.grh.sgid_index,
                        ),
                    ))
                }
                other => other,
            });
        }
        qp.modify(&rts)?;
        Ok(qp)
    }
}

/// A receive work request, binding the lifetime of its scatter/gather buffers.
///
/// Build one with [`RecvRequest::new`] and post a batch of them with [`QueuePair::post_recv`] or
/// [`SharedReceiveQueue::post_recv`]. Unlike the send doorbell, receives are posted from a
/// caller-owned slice, so batching allocates nothing.
///
/// A request is plain data until it is posted (posting links the requests of a batch afresh every
/// time), so it can be copied: `vec![RecvRequest::new(id, &sges); n]` posts `n` identical
/// receives.
#[derive(Clone, Copy)]
#[repr(transparent)]
pub struct RecvRequest<'a> {
    wr: ffi::ibv_recv_wr,
    _local: std::marker::PhantomData<&'a [LocalMemorySlice]>,
}

// The pointers are the borrowed scatter list (shared, immutable data) and the link to the next
// request, which every post rewrites before the provider reads it.
unsafe impl Send for RecvRequest<'_> {}
unsafe impl Sync for RecvRequest<'_> {}

impl<'a> RecvRequest<'a> {
    /// A receive that scatters an incoming message into `local`, tagged with `wr_id`.
    #[inline]
    pub fn new(wr_id: u64, local: &'a [LocalMemorySlice]) -> Self {
        RecvRequest {
            wr: ffi::ibv_recv_wr {
                wr_id,
                next: ptr::null_mut(),
                sg_list: ptr_or_null(local).cast::<ffi::ibv_sge>().cast_mut(),
                num_sge: local.len() as i32,
            },
            _local: std::marker::PhantomData,
        }
    }

    /// Posts `recvs` as one linked list with `post` (`ibv_post_recv` or `ibv_post_srq_recv`, handed
    /// the list's head and `bad_wr`); an empty batch posts nothing. `srq_attached` is for the
    /// error ([`post_recv_error`]).
    #[inline(always)]
    pub(crate) fn post(
        recvs: &mut [RecvRequest<'_>],
        srq_attached: bool,
        post: impl FnOnce(*mut ffi::ibv_recv_wr, *mut *mut ffi::ibv_recv_wr) -> i32,
    ) -> Result<()> {
        if recvs.is_empty() {
            return Ok(());
        }
        let mut bad_wr: *mut ffi::ibv_recv_wr = ptr::null_mut();
        let errno = post(Self::link(recvs), &mut bad_wr);
        if errno != 0 {
            return Err(post_recv_error(errno, recvs, bad_wr, srq_attached));
        }
        Ok(())
    }

    /// Links the non-empty `recvs` into the list `ibv_post_recv` and `ibv_post_srq_recv` walk, and
    /// returns its head. Every link comes from one pointer to the slice: indexing the slice again
    /// for each request would invalidate the links stored before it, which the provider then
    /// follows.
    fn link(recvs: &mut [RecvRequest<'_>]) -> *mut ffi::ibv_recv_wr {
        let base = recvs.as_mut_ptr();
        unsafe {
            for i in 1..recvs.len() {
                (*base.add(i - 1)).wr.next = &raw mut (*base.add(i)).wr;
            }
            (*base.add(recvs.len() - 1)).wr.next = ptr::null_mut();
            &raw mut (*base).wr
        }
    }
}

/// A real, readable byte for an empty [`InlineSlice`] to point at: C providers (`mlx5`, `mlx4`,
/// `rxe`, `efa`, `hns`, `ionic`, `bnxt_re`) pass `sg_list[i].addr` straight to `memcpy` even when
/// `length` is 0, where a null or dangling pointer is undefined behavior in C.
static EMPTY_INLINE: u8 = 0;

/// Bytes that [`QueuePair::post_send`] copies into a send work request, instead of the device
/// reading them from registered memory.
///
/// `ibv_post_send` reads inline bytes through the request's scatter/gather list, so each slice is
/// an `ibv_sge` that points at the caller's bytes (with no memory key). The bytes are copied during
/// the call, so they may be reused or dropped as soon as `post_send` returns. Post them with
/// [`SendRequest::send_inline`], [`SendRequest::write_inline`] or [`SendRequest::send_inline_to`].
#[derive(Clone, Copy)]
#[repr(transparent)]
pub struct InlineSlice<'a> {
    sge: ffi::ibv_sge,
    _data: std::marker::PhantomData<&'a [u8]>,
}

impl<'a> InlineSlice<'a> {
    /// An inline slice of `data`.
    ///
    /// # Panics
    ///
    /// Panics if `data` is longer than `u32::MAX` bytes, the most an `ibv_sge` describes.
    #[inline]
    pub fn new(data: &'a [u8]) -> Self {
        let length =
            u32::try_from(data.len()).expect("an inline slice holds at most u32::MAX bytes");
        InlineSlice {
            sge: ffi::ibv_sge {
                // Point an empty slice at a static byte instead of null, so C providers'
                // `memcpy(dst, addr, 0)` calls never see a null source pointer.
                addr: if data.is_empty() {
                    (&raw const EMPTY_INLINE) as u64
                } else {
                    data.as_ptr() as u64
                },
                length,
                lkey: 0,
            },
            _data: std::marker::PhantomData,
        }
    }
}

/// A send work request for [`QueuePair::post_send`], binding the lifetime of the buffers and the
/// [`AddressHandle`] it points at.
///
/// Build one with the constructor for its operation (`send`, `write`, `read`, the atomics, and
/// `send_to` on UD; which exist depends on the transport `T`), chain the modifiers
/// ([`signaled`](Self::signaled), [`imm`](Self::imm), `solicited`, on RC `fenced`, and on raw
/// packet `checksummed`), and post a slice of them with [`QueuePair::post_send`]. Like
/// [`RecvRequest`], requests are posted from a caller-owned slice and linked in place, so posting
/// allocates nothing, and a request is plain data until it is posted, so it can be copied. SRD
/// (behind the `efa` feature) has no constructor: an SRD queue pair sends through a batch
/// ([`QueuePair::start_send`]).
///
/// # Borrow-checked guarantees
///
/// `post_send` takes `&mut QueuePair`, so it cannot run while a send batch is open:
///
/// ```compile_fail,E0499
/// # fn f(qp: &mut ibverbs::QueuePair, note: &[ibverbs::LocalMemorySlice]) {
/// let batch = unsafe { qp.start_send() };
/// // error: `*qp` is already mutably borrowed by `batch`
/// let _ = unsafe { qp.post_send([ibverbs::SendRequest::send(1, note)]) };
/// drop(batch);
/// # }
/// ```
///
/// The receive side of a [`split`](QueuePair::split) queue pair cannot post sends:
///
/// ```compile_fail,E0596
/// # fn f(qp: &mut ibverbs::QueuePair, note: &[ibverbs::LocalMemorySlice]) {
/// let (_sends, recvs) = qp.split();
/// // error: `*recvs` is a `&` reference
/// let _ = unsafe { recvs.post_send([ibverbs::SendRequest::send(1, note)]) };
/// # }
/// ```
///
/// A datagram request keeps its [`AddressHandle`] borrowed until `post_send` returns, so the
/// handle cannot be destroyed while the provider still has to read it:
///
/// ```compile_fail,E0505
/// # fn f(
/// #     qp: &mut ibverbs::QueuePair<ibverbs::transport::Ud>,
/// #     ah: ibverbs::AddressHandle,
/// #     sges: &[ibverbs::LocalMemorySlice],
/// # ) {
/// let request = ibverbs::SendRequest::send_to(&ah, 1, 2, 3, sges);
/// drop(ah); // error: cannot move out of `ah` because it is borrowed
/// let _ = unsafe { qp.post_send([request]) };
/// # }
/// ```
///
/// Operations exist only on the transports that support them:
///
/// ```compile_fail,E0599
/// // A connected transport addresses no individual sends: `send_to` exists only on UD.
/// fn f(ah: &ibverbs::AddressHandle, sges: &[ibverbs::LocalMemorySlice]) {
///     let _ = ibverbs::SendRequest::<ibverbs::transport::Rc>::send_to(ah, 1, 2, 3, sges);
/// }
/// ```
///
/// ```compile_fail,E0599
/// // Only RC has RDMA reads: `read` requires `T: Reliable`.
/// fn f(local: &[ibverbs::LocalMemorySlice], remote: ibverbs::RemoteMemorySlice) {
///     let _ = ibverbs::SendRequest::<ibverbs::transport::Uc>::read(1, local, remote);
/// }
/// ```
#[repr(transparent)]
pub struct SendRequest<'a, T: Transport> {
    wr: ffi::ibv_send_wr,
    _borrows: std::marker::PhantomData<(&'a (), T)>,
}

impl<T: Transport> Clone for SendRequest<'_, T> {
    fn clone(&self) -> Self {
        *self
    }
}
impl<T: Transport> Copy for SendRequest<'_, T> {}

// The pointers are the borrowed scatter list or inline bytes (shared, immutable data), the
// borrowed address handle (`Sync`), and the link to the next request, which every post rewrites
// before the provider reads it.
unsafe impl<T: Transport> Send for SendRequest<'_, T> {}
unsafe impl<T: Transport> Sync for SendRequest<'_, T> {}

impl<'a, T: Transport> SendRequest<'a, T> {
    /// A request for `opcode` over the `len` scatter/gather entries at `sges` (null for none, see
    /// [`ptr_or_null`]), tagged with `wr_id`.
    #[inline]
    fn new(
        wr_id: u64,
        opcode: ffi::ibv_wr_opcode,
        sges: *const ffi::ibv_sge,
        len: usize,
        flags: u32,
    ) -> Self {
        SendRequest {
            wr: ffi::ibv_send_wr {
                wr_id,
                next: ptr::null_mut(),
                sg_list: sges.cast_mut(),
                // A count above `i32::MAX` saturates, so the capacity check in `link` refuses it.
                num_sge: i32::try_from(len).unwrap_or(i32::MAX),
                opcode,
                send_flags: flags,
                ..Default::default()
            },
            _borrows: std::marker::PhantomData,
        }
    }

    /// A request over registered memory.
    #[inline]
    fn local(wr_id: u64, opcode: ffi::ibv_wr_opcode, local: &'a [LocalMemorySlice]) -> Self {
        // `LocalMemorySlice` is `repr(transparent)` over `ibv_sge`.
        Self::new(wr_id, opcode, ptr_or_null(local).cast(), local.len(), 0)
    }

    /// A request whose payload is copied into it (`IBV_SEND_INLINE`).
    #[inline]
    fn inline(wr_id: u64, opcode: ffi::ibv_wr_opcode, data: &'a [InlineSlice<'a>]) -> Self {
        // `InlineSlice` is `repr(transparent)` over `ibv_sge`.
        let flags = ffi::ibv_send_flags::IBV_SEND_INLINE.0;
        Self::new(wr_id, opcode, ptr_or_null(data).cast(), data.len(), flags)
    }

    /// Mark this work request signaled (`IBV_SEND_SIGNALED`), so it generates a completion.
    #[inline]
    pub fn signaled(mut self) -> Self {
        self.wr.send_flags |= ffi::ibv_send_flags::IBV_SEND_SIGNALED.0;
        self
    }

    /// Set the solicited flag; the transports that allow it expose this as `solicited`.
    #[inline]
    fn solicit(mut self) -> Self {
        self.wr.send_flags |= ffi::ibv_send_flags::IBV_SEND_SOLICITED.0;
        self
    }

    /// Links the non-empty `sends` into the list `ibv_post_send` walks and returns its head,
    /// refusing a request that does not fit the queue pair, as [`SendOp::build`] and
    /// [`SendBatch::to`] do: more entries than `max_send_sge`, more inline bytes than
    /// `max_inline_data`, or (UD) an address handle from another protection domain than `pd`.
    /// Not every provider checks these: irdma and mlx5 sum inline lengths in 32-bit integers that
    /// can wrap. Every link comes from one pointer to the slice, as in [`RecvRequest::link`].
    fn link(
        sends: &mut [SendRequest<'_, T>],
        max_send_sge: u32,
        max_inline_data: u32,
        pd: *mut ffi::ibv_pd,
    ) -> *mut ffi::ibv_send_wr {
        let n = sends.len();
        let base = sends.as_mut_ptr();
        unsafe {
            for i in 0..n {
                let wr = &raw mut (*base.add(i)).wr;
                // `new` never stores a negative count.
                let num_sge = (*wr).num_sge as u32;
                if num_sge > max_send_sge {
                    too_many_sges(num_sge as usize, max_send_sge);
                }
                if (*wr).send_flags & ffi::ibv_send_flags::IBV_SEND_INLINE.0 != 0 {
                    let len = (0..num_sge as usize).fold(0usize, |len, k| {
                        len.saturating_add((*(*wr).sg_list.add(k)).length as usize)
                    });
                    if len > max_inline_data as usize {
                        inline_too_long(len, max_inline_data);
                    }
                }
                // Only the UD constructors write `wr.ud`, and every one of them does.
                if T::TYPE == ffi::ibv_qp_type::IBV_QPT_UD && (*(*wr).wr.ud.ah).pd != pd {
                    foreign_address_handle();
                }
                (*wr).next = if i + 1 < n {
                    &raw mut (*base.add(i + 1)).wr
                } else {
                    ptr::null_mut()
                };
            }
            &raw mut (*base).wr
        }
    }
}

impl<T: Messaging> SendRequest<'_, T> {
    /// Attach a 32-bit immediate (host byte order) to the SEND or RDMA WRITE this request posts,
    /// as [`SendOp::imm`] does. Ignored by the operations that cannot carry one (RDMA READ and the
    /// atomics).
    #[inline]
    pub fn imm(mut self, imm: u32) -> Self {
        use ffi::ibv_wr_opcode as O;
        self.wr.opcode = match self.wr.opcode {
            O::IBV_WR_SEND | O::IBV_WR_SEND_WITH_IMM => O::IBV_WR_SEND_WITH_IMM,
            O::IBV_WR_RDMA_WRITE | O::IBV_WR_RDMA_WRITE_WITH_IMM => O::IBV_WR_RDMA_WRITE_WITH_IMM,
            _ => return self,
        };
        // Network byte order, as `ibv_post_send(3)` documents.
        self.wr.__bindgen_anon_1.imm_data = imm.to_be();
        self
    }
}

// On the connected transports and raw packet, whose requests name no destination.
impl<'a, T: Transport + sealed::Unaddressed> SendRequest<'a, T> {
    /// A SEND of the registered memory in `local`: on a raw packet queue pair, one Ethernet
    /// frame, from its destination MAC address on.
    #[inline]
    pub fn send(wr_id: u64, local: &'a [LocalMemorySlice]) -> Self {
        Self::local(wr_id, ffi::ibv_wr_opcode::IBV_WR_SEND, local)
    }

    /// A SEND of the bytes in `data`, copied into the request (see [`InlineSlice`]). The queue pair
    /// needs inline capacity for their combined length
    /// ([`QueuePairBuilder::set_max_inline_data`]), and each slice counts as a scatter/gather entry
    /// ([`QueuePairBuilder::set_max_send_sge`]).
    #[inline]
    pub fn send_inline(wr_id: u64, data: &'a [InlineSlice<'a>]) -> Self {
        Self::inline(wr_id, ffi::ibv_wr_opcode::IBV_WR_SEND, data)
    }
}

impl<'a, T: Connected> SendRequest<'a, T> {
    /// An RDMA WRITE of the registered memory in `local` into `remote`.
    #[inline]
    pub fn write(wr_id: u64, local: &'a [LocalMemorySlice], remote: RemoteMemorySlice) -> Self {
        let mut request = Self::local(wr_id, ffi::ibv_wr_opcode::IBV_WR_RDMA_WRITE, local);
        request.set_rdma(remote);
        request
    }

    /// An RDMA WRITE of the bytes in `data` into `remote`, copied into the request (see
    /// [`send_inline`](Self::send_inline) for the capacity it needs).
    #[inline]
    pub fn write_inline(
        wr_id: u64,
        data: &'a [InlineSlice<'a>],
        remote: RemoteMemorySlice,
    ) -> Self {
        let mut request = Self::inline(wr_id, ffi::ibv_wr_opcode::IBV_WR_RDMA_WRITE, data);
        request.set_rdma(remote);
        request
    }

    /// Mark this work request solicited (`IBV_SEND_SOLICITED`), as [`SendOp::solicited`] does. The
    /// flag is valid only on a SEND or an RDMA WRITE with an immediate.
    #[inline]
    pub fn solicited(self) -> Self {
        self.solicit()
    }

    /// Address the RDMA operation at `remote`.
    #[inline]
    fn set_rdma(&mut self, remote: RemoteMemorySlice) {
        self.wr.wr.rdma = ffi::ibv_send_wr__bindgen_ty_2__bindgen_ty_1 {
            remote_addr: remote.addr,
            rkey: remote.rkey,
        };
    }
}

impl<'a, T: Reliable> SendRequest<'a, T> {
    /// An RDMA READ from `remote` into the registered memory in `local`.
    #[inline]
    pub fn read(wr_id: u64, local: &'a [LocalMemorySlice], remote: RemoteMemorySlice) -> Self {
        let mut request = Self::local(wr_id, ffi::ibv_wr_opcode::IBV_WR_RDMA_READ, local);
        request.set_rdma(remote);
        request
    }

    /// An atomic compare-and-swap on the 8-byte value at `remote`, as
    /// [`SendOp::atomic_cmp_swap`] describes. The value it held before is written to `local`.
    ///
    /// # Panics
    ///
    /// Panics if `local` is not 8 bytes long.
    #[inline]
    pub fn atomic_cmp_swap(
        wr_id: u64,
        local: &'a LocalMemorySlice,
        remote: RemoteMemorySlice,
        compare: u64,
        swap: u64,
    ) -> Self {
        let opcode = ffi::ibv_wr_opcode::IBV_WR_ATOMIC_CMP_AND_SWP;
        Self::atomic(wr_id, opcode, local, remote, compare, swap)
    }

    /// An atomic fetch-and-add on the 8-byte value at `remote`, as
    /// [`SendOp::atomic_fetch_add`] describes. The value it held before is written to `local`.
    ///
    /// # Panics
    ///
    /// Panics if `local` is not 8 bytes long.
    #[inline]
    pub fn atomic_fetch_add(
        wr_id: u64,
        local: &'a LocalMemorySlice,
        remote: RemoteMemorySlice,
        add: u64,
    ) -> Self {
        let opcode = ffi::ibv_wr_opcode::IBV_WR_ATOMIC_FETCH_AND_ADD;
        Self::atomic(wr_id, opcode, local, remote, add, 0)
    }

    /// Mark this work request fenced (`IBV_SEND_FENCE`), as [`SendOp::fenced`] does.
    #[inline]
    pub fn fenced(mut self) -> Self {
        self.wr.send_flags |= ffi::ibv_send_flags::IBV_SEND_FENCE.0;
        self
    }

    /// An atomic `opcode` whose original value lands in `local`. irdma reads the first entry of
    /// an atomic without checking the count, and rxe fails a shorter buffer only after applying
    /// the atomic, so refuse anything but one 8-byte entry, as [`SendOp`] does.
    #[inline]
    fn atomic(
        wr_id: u64,
        opcode: ffi::ibv_wr_opcode,
        local: &'a LocalMemorySlice,
        remote: RemoteMemorySlice,
        compare_add: u64,
        swap: u64,
    ) -> Self {
        if local.len() != 8 {
            atomic_local_not_8_bytes(local.len());
        }
        let mut request = Self::local(wr_id, opcode, std::slice::from_ref(local));
        request.wr.wr.atomic = ffi::ibv_send_wr__bindgen_ty_2__bindgen_ty_2 {
            remote_addr: remote.addr,
            compare_add,
            swap,
            rkey: remote.rkey,
        };
        request
    }
}

impl<'a> SendRequest<'a, Ud> {
    /// A SEND of the registered memory in `local` to `remote_qpn` / `remote_qkey` through `ah`.
    ///
    /// `ah` stays borrowed until `post_send` returns, since the provider reads the handle inside
    /// `ibv_post_send`. Keep it alive until the request completes too, as for [`SendBatch::to`]:
    /// irdma, EFA, bnxt_re, and rxe store its index in the work request and only resolve it when
    /// the request executes (`ibv_post_send(3)` asks for as much). `post_send` panics if `ah`
    /// comes from another protection domain than the queue pair's, as [`SendBatch::to`] does.
    #[inline]
    pub fn send_to(
        ah: &'a AddressHandle,
        remote_qpn: u32,
        remote_qkey: u32,
        wr_id: u64,
        local: &'a [LocalMemorySlice],
    ) -> Self {
        let mut request = Self::local(wr_id, ffi::ibv_wr_opcode::IBV_WR_SEND, local);
        request.set_ud(ah, remote_qpn, remote_qkey);
        request
    }

    /// A SEND of the bytes in `data`, copied into the request, to `remote_qpn` / `remote_qkey`
    /// through `ah` (see [`send_to`](Self::send_to) and [`InlineSlice`]).
    #[inline]
    pub fn send_inline_to(
        ah: &'a AddressHandle,
        remote_qpn: u32,
        remote_qkey: u32,
        wr_id: u64,
        data: &'a [InlineSlice<'a>],
    ) -> Self {
        let mut request = Self::inline(wr_id, ffi::ibv_wr_opcode::IBV_WR_SEND, data);
        request.set_ud(ah, remote_qpn, remote_qkey);
        request
    }

    /// Mark this work request solicited (`IBV_SEND_SOLICITED`), as [`SendOp::solicited`] does.
    #[inline]
    pub fn solicited(self) -> Self {
        self.solicit()
    }

    /// Address the datagram.
    #[inline]
    fn set_ud(&mut self, ah: &'a AddressHandle, remote_qpn: u32, remote_qkey: u32) {
        self.wr.wr.ud = ffi::ibv_send_wr__bindgen_ty_2__bindgen_ty_3 {
            ah: ah.as_raw(),
            remote_qpn,
            remote_qkey,
        };
    }
}

impl SendRequest<'_, RawPacket> {
    /// Have the device fill in the frame's IPv4 and TCP or UDP checksums (`IBV_SEND_IP_CSUM`), as
    /// [`SendOp::checksummed`] does.
    #[inline]
    pub fn checksummed(mut self) -> Self {
        self.wr.send_flags |= ffi::ibv_send_flags::IBV_SEND_IP_CSUM.0;
        self
    }
}

/// A batch of send work requests being built on a [`QueuePair`]'s send queue.
///
/// Created by [`QueuePair::start_send`]. Each work request starts at [`op`](Self::op) (on a
/// datagram queue pair, at [`to`](Self::to), which also addresses it), is optionally modified
/// ([`signaled`](SendOp::signaled), [`solicited`](SendOp::solicited), and on RC
/// [`fenced`](SendOp::fenced)), and ends with the opcode method (`send`, `write`, `read`,
/// ...) that appends it to the open block immediately, through the extended ("doorbell")
/// interface. The opcodes available depend on the queue pair's transport (see [`Transport`]).
/// [`submit`](Self::submit) then rings the doorbell once for the whole batch. Dropping the batch
/// without submitting aborts it.
///
/// # Borrow-checked guarantees
///
/// The batch borrows the queue pair for as long as it is open, so the type system enforces the
/// doorbell interface's rule that a queue pair has at most one block being built at a time. A
/// second [`start_send`](QueuePair::start_send) (or any other use of the queue pair) while a batch
/// is open is rejected at compile time:
///
/// ```compile_fail,E0499
/// # fn two_batches(qp: &mut ibverbs::QueuePair) {
/// let first = unsafe { qp.start_send() };
/// let second = unsafe { qp.start_send() }; // error: `*qp` is already mutably borrowed by `first`
/// let _ = (first, second);
/// # }
/// ```
///
/// Likewise, only one request at a time is configured on a batch: each [`op`](Self::op) (or
/// [`to`](Self::to)) borrows the batch until that work request is posted, so two half-built
/// requests cannot overlap:
///
/// ```compile_fail,E0499
/// # fn two_requests(qp: &mut ibverbs::QueuePair) {
/// let mut batch = unsafe { qp.start_send() };
/// let first = batch.op();
/// let second = batch.op(); // error: `batch` is already mutably borrowed by `first`
/// let _ = (first, second);
/// # }
/// ```
///
/// A datagram request keeps its [`AddressHandle`] borrowed until it is posted, so the handle
/// cannot be destroyed while the provider still has to read it:
///
/// ```compile_fail,E0505
/// # fn dropped_handle(
/// #     qp: &mut ibverbs::QueuePair<ibverbs::transport::Ud>,
/// #     ah: ibverbs::AddressHandle,
/// #     sges: &[ibverbs::LocalMemorySlice],
/// # ) {
/// let mut batch = unsafe { qp.start_send() };
/// let op = batch.to(&ah, 1, 2);
/// drop(ah); // error: cannot move out of `ah` because it is borrowed by `op`
/// op.send(1, sges);
/// # }
/// ```
///
/// # Deadlocks
///
/// The provider holds the send queue's lock from [`start_send`](QueuePair::start_send) until the
/// batch is submitted or dropped. On ionic, an open batch holds the lock of the queue pair's send
/// completion queue too, which polling and arming that completion queue take, and so does posting
/// a receive to a queue pair whose receive completion queue is the same one. So on ionic, while a
/// batch is open, the thread holding it must not poll or arm its send completion queue or post
/// receives through it, and other threads doing so wait until the batch ends. On hns, polling a
/// failed completion takes the send queue's lock, and so does posting a receive once the queue
/// pair is in the error state: do not poll this queue pair's completion queues or post receives
/// to it while holding an open batch either (see [`Completions`](crate::Completions)).
/// On EFA, polling any of this queue pair's send completions takes the send queue's lock to
/// retire it, so on EFA the thread holding the batch must not poll the send completion queue at
/// all, and other threads' polls that reach such a completion wait until the batch ends.
///
/// The lock is released by `submit` or the drop alone: a leaked batch ([`std::mem::forget`]) is
/// never aborted, and the next batch on its queue pair then blocks forever.
#[must_use = "a started batch must be `.submit()`ed (otherwise it is aborted on drop)"]
pub struct SendBatch<'qp, T: Transport> {
    qpx: *mut ffi::ibv_qp_ex,
    max_inline_data: u32,
    max_send_sge: u32,
    // Opened through a shared borrow (`QueuePair::open_batch`); what keeps a second batch out is
    // that every caller holds the send queue exclusively.
    _qp: std::marker::PhantomData<&'qp QueuePair<T>>,
}

// On the connected transports and raw packet, whose requests name no destination.
impl<'qp, T: Transport + sealed::Unaddressed> SendBatch<'qp, T> {
    /// Begin one work request on the batch.
    ///
    /// The returned [`SendOp`] carries the request until an opcode method posts it: chain the
    /// modifiers first (`batch.op().signaled().send(id, sges)`), because the provider reads the
    /// work-request flags inside the opcode builder.
    #[inline]
    pub fn op(&mut self) -> SendOp<'_, 'qp, T> {
        SendOp {
            batch: self,
            flags: 0,
            imm: None,
            dest: None,
        }
    }
}

impl<'qp, T: Datagram> SendBatch<'qp, T> {
    /// Begin one work request on the batch, addressed to `ah` / `remote_qpn` / `remote_qkey`.
    ///
    /// Every datagram send needs a destination, so this is the datagram batch's entry point; the
    /// destination is per work request, so one batch may address each request to a different
    /// peer. The returned [`SendOp`] carries the request until an opcode method posts it:
    /// chain the modifiers first (`batch.to(&ah, qpn, qkey).signaled().send(id, sges)`),
    /// because the provider reads the work-request flags and addressing inside the opcode
    /// builder.
    ///
    /// `ah` stays borrowed until the request is posted, since the provider reads the handle inside
    /// the opcode builder. Keep it alive until the request completes too: some providers (rxe,
    /// for one) only resolve the handle when the request executes.
    ///
    /// # Panics
    ///
    /// Panics if `ah` was created on another protection domain than the queue pair's: rxe fails
    /// the send (an address handle must share its queue pair's protection domain), and one from
    /// another device context would be read by the provider as one of its own (mlx5 copies its
    /// address vector out of it).
    #[inline]
    pub fn to<'b>(
        &'b mut self,
        ah: &'b AddressHandle,
        remote_qpn: u32,
        remote_qkey: u32,
    ) -> SendOp<'b, 'qp, T> {
        // One protection domain implies one device context.
        assert!(
            unsafe { (*ah.as_raw()).pd == (*self.qpx).qp_base.pd },
            "the address handle must come from the queue pair's protection domain"
        );
        SendOp {
            batch: self,
            flags: 0,
            imm: None,
            dest: Some((ah.as_raw(), remote_qpn, remote_qkey)),
        }
    }
}

impl<'qp, T: Transport> SendBatch<'qp, T> {
    /// Post the whole batch to the device, ringing the doorbell once.
    ///
    /// What the batch asks of its memory is [`start_send`](QueuePair::start_send)'s contract,
    /// which holds whether this succeeds or not.
    ///
    /// # Errors
    ///
    ///  - [`PostSend`](Error::PostSend): completing the batch failed (`EINVAL` for an invalid
    ///    value in one of the work requests, `ENOMEM` when out of resources or when the send queue
    ///    was full, which on mlx5 also corrupted a posted request; see the safety section of
    ///    [`start_send`](QueuePair::start_send)).
    pub fn submit(self) -> Result<()> {
        let qpx = self.qpx;
        // Disarm the abort-on-drop before completing: `Drop` would otherwise `wr_abort` the block we
        // are about to `wr_complete`.
        std::mem::forget(self);
        let ret = unsafe { (*qpx).wr_complete.unwrap()(qpx) };
        if ret != 0 {
            Err(Error::errno(ret, Error::PostSend))
        } else {
            Ok(())
        }
    }
}

impl<T: Transport> Drop for SendBatch<'_, T> {
    fn drop(&mut self) {
        // Reached only when the batch was started (`wr_start`) but not submitted; `submit` forgets
        // the batch to skip this. Abort the open work-request block.
        unsafe { (*self.qpx).wr_abort.unwrap()(self.qpx) };
    }
}

/// One work request being configured and posted on a [`SendBatch`]. Created by
/// [`SendBatch::op`] on the connected transports and raw packet, and by [`SendBatch::to`], which
/// also addresses it, on the datagram ones.
///
/// Chain the modifiers ([`signaled`](Self::signaled), [`imm`](Self::imm), except on SRD
/// [`solicited`](Self::solicited), and on RC [`fenced`](Self::fenced); raw packet has
/// [`checksummed`](Self::checksummed) in place of `imm` and `solicited`) and finish with an
/// opcode method (`send`, `write`, ...), which posts the request immediately. The opcodes exist
/// only on the transports that support them (see [`Transport`]): UD and raw packet support SEND,
/// and SRD (behind the `efa` feature) RDMA WRITE (from registered memory) and READ as well.
/// `send` and the connected transports' `write` take any [`Payload`].
#[must_use = "a send operation posts nothing until an opcode method (`send`, `write`, ...) is called"]
pub struct SendOp<'b, 'qp, T: Transport> {
    batch: &'b mut SendBatch<'qp, T>,
    flags: u32,
    pub(crate) imm: Option<u32>,
    dest: Option<(*mut ffi::ibv_ah, u32, u32)>,
}

impl<T: Transport> SendOp<'_, '_, T> {
    /// Mark this work request signaled (`IBV_SEND_SIGNALED`), so it generates a completion.
    ///
    /// An unsignaled request keeps its slot in the send queue until the completion of a later
    /// signaled request on the same queue has been polled (on mlx5; Soft-RoCE frees the slot as
    /// soon as the request is done, so a test there does not show this). Signal at least one
    /// request in every [`max_send_wr`](QueuePairBuilder::set_max_send_wr) and poll its
    /// completion, or the queue fills up for good: with the default capacity of 1, that is every
    /// request.
    ///
    /// On SRD every work request generates a completion, so this is implied there. EFA refuses
    /// unsignaled work requests on UD too, so on EFA mark every UD send signaled.
    #[inline]
    pub fn signaled(mut self) -> Self {
        self.flags |= ffi::ibv_send_flags::IBV_SEND_SIGNALED.0;
        self
    }

    /// Post a SEND of `payload`, with the immediate set by [`imm`](Self::imm) if any. On a raw
    /// packet queue pair the payload is one Ethernet frame.
    ///
    /// Registered memory converts implicitly (`send(id, &[mr.slice(..)])`); inline data is spelled
    /// out (`send(id, Payload::Inline(b"ping"))`). See [`Payload`] for the lifetime and capacity
    /// requirements of each. A message of no bytes is the empty list (`send(id, &[])`).
    ///
    /// # Panics
    ///
    /// Panics if an inline payload is longer than the queue pair's inline capacity, or a
    /// scatter/gather list has more entries than the queue pair was built for (see [`Payload`]).
    #[inline]
    pub fn send<'a>(self, wr_id: u64, payload: impl Into<Payload<'a>>) {
        let imm = self.imm;
        self.build(wr_id, payload.into(), Self::send_op(imm))
    }

    /// Set the solicited flag; the transports that allow it expose this as `solicited`.
    #[inline]
    fn solicit(mut self) -> Self {
        self.flags |= ffi::ibv_send_flags::IBV_SEND_SOLICITED.0;
        self
    }

    /// Post one work request: set id and flags, run the opcode builder, then the optional datagram
    /// address, then the payload.
    ///
    /// Always inlined: once an opcode has more than one call site, LLVM otherwise outlines this,
    /// and every work request then pays a call plus runtime branches on the destination and the
    /// payload kind that the inlined form folds away at compile time.
    #[inline(always)]
    pub(crate) fn build(
        self,
        wr_id: u64,
        payload: Payload<'_>,
        op: impl FnOnce(*mut ffi::ibv_qp_ex),
    ) {
        let qpx = self.batch.qpx;
        // Not every provider checks a payload against the queue pair's capacities before writing
        // it into the send queue, so refuse one that does not fit. rxe before rdma-core 64 checks
        // each buffer of an inline list alone, hns sums inline lengths in a u32, and mlx5's
        // single-entry setter writes its entry even into a work request with no room for one
        // (`max_send_sge` 0).
        let (inline_len, sges) = match payload {
            Payload::Sges(local) => (0, local.len()),
            Payload::Inline(data) => (data.len(), 0),
            Payload::InlineList(bufs) => (
                bufs.iter().fold(0, |n: usize, b| n.saturating_add(b.len())),
                0,
            ),
        };
        if inline_len > self.batch.max_inline_data as usize {
            inline_too_long(inline_len, self.batch.max_inline_data);
        }
        if sges > self.batch.max_send_sge as usize {
            too_many_sges(sges, self.batch.max_send_sge);
        }
        unsafe {
            (*qpx).wr_id = wr_id;
            (*qpx).wr_flags = match payload {
                Payload::Sges(_) => self.flags,
                // `IBV_SEND_INLINE` is the work-request flag that marks the payload as inline, as
                // the legacy `ibv_post_send` ABI carries it. Soft-RoCE copies the work-request
                // flags into the request verbatim and needs it; the other providers key off the
                // `wr_set_inline_data` call itself, so the flag is redundant but harmless there.
                Payload::Inline(_) | Payload::InlineList(_) => {
                    self.flags | ffi::ibv_send_flags::IBV_SEND_INLINE.0
                }
            };
            op(qpx);
            if let Some((ah, qpn, qkey)) = self.dest {
                (*qpx).wr_set_ud_addr.unwrap()(qpx, ah, qpn, qkey);
            }
            match payload {
                // A single entry goes through `wr_set_sge`, which providers implement without the
                // list setter's loop, bounds checks, and copy of the entry through memory (the
                // capacity check above stands in for the list setter's).
                Payload::Sges([one]) => {
                    (*qpx).wr_set_sge.unwrap()(qpx, one.lkey(), one.addr(), one.len() as u32)
                }
                Payload::Sges(local) => {
                    (*qpx).wr_set_sge_list.unwrap()(qpx, local.len(), ptr_or_null(local).cast())
                }
                // The bytes are copied during this call, so the payload need not outlive the work
                // completion.
                Payload::Inline(data) => (*qpx).wr_set_inline_data.unwrap()(
                    qpx,
                    ptr_or_null(data).cast_mut().cast(),
                    data.len(),
                ),
                // `std::io::IoSlice` is guaranteed ABI-compatible with `struct iovec` on Unix (the
                // only platform rdma-core targets), and `ibv_data_buf` has the same layout as
                // `iovec` (an address and a length), so the buffer list passes straight through
                // without copying it into a temporary array.
                Payload::InlineList(bufs) => (*qpx).wr_set_inline_data_list.unwrap()(
                    qpx,
                    bufs.len(),
                    ptr_or_null(bufs).cast(),
                ),
            }
        }
    }

    /// The opcode builder for a SEND, with or without the immediate set by [`imm`](Self::imm).
    #[inline]
    fn send_op(imm: Option<u32>) -> impl FnOnce(*mut ffi::ibv_qp_ex) + use<T> {
        move |q| unsafe {
            match imm {
                Some(imm) => (*q).wr_send_imm.unwrap()(q, imm.to_be()),
                None => (*q).wr_send.unwrap()(q),
            }
        }
    }

    /// The opcode builder for an RDMA WRITE into `remote`, with or without the immediate set by
    /// [`imm`](Self::imm).
    #[inline]
    pub(crate) fn write_op(
        imm: Option<u32>,
        remote: RemoteMemorySlice,
    ) -> impl FnOnce(*mut ffi::ibv_qp_ex) + use<T> {
        move |q| unsafe {
            match imm {
                Some(imm) => {
                    (*q).wr_rdma_write_imm.unwrap()(q, remote.rkey, remote.addr, imm.to_be())
                }
                None => (*q).wr_rdma_write.unwrap()(q, remote.rkey, remote.addr),
            }
        }
    }

    /// The opcode builder for an RDMA READ from `remote`.
    #[inline]
    pub(crate) fn read_op(remote: RemoteMemorySlice) -> impl FnOnce(*mut ffi::ibv_qp_ex) + use<T> {
        move |q| unsafe { (*q).wr_rdma_read.unwrap()(q, remote.rkey, remote.addr) }
    }
}

impl<T: Messaging> SendOp<'_, '_, T> {
    /// Attach a 32-bit immediate (host byte order) to the SEND or RDMA WRITE this request posts.
    ///
    /// The receiver reads it from the work completion ([`WorkCompletion::imm_data`](crate::WorkCompletion::imm_data)). An RDMA
    /// WRITE with an immediate consumes a receive on the remote side, like a SEND does, which is
    /// how the writer signals the write's arrival. Ignored by the operations that cannot carry one
    /// (RDMA READ and the atomics).
    #[inline]
    pub fn imm(mut self, imm: u32) -> Self {
        self.imm = Some(imm);
        self
    }
}

impl SendOp<'_, '_, RawPacket> {
    /// Have the device fill in the frame's IPv4 header checksum and its TCP or UDP checksum
    /// (`IBV_SEND_IP_CSUM`), so that a frame can be sent without the CPU reading its payload.
    ///
    /// The device must offer the offload (`IBV_DEVICE_RAW_IP_CSUM` in the `device_cap_flags` of
    /// [`Context::query_device`](crate::Context::query_device)). On an mlx5 device without it, the
    /// request is refused and the batch fails at [`submit`](SendBatch::submit).
    #[inline]
    pub fn checksummed(mut self) -> Self {
        self.flags |= ffi::ibv_send_flags::IBV_SEND_IP_CSUM.0;
        self
    }
}

impl<T: Connected> SendOp<'_, '_, T> {
    /// Mark this work request solicited (`IBV_SEND_SOLICITED`): a SEND or an RDMA WRITE with an
    /// immediate raises a solicited event on the remote side, waking a peer blocked on its
    /// completion channel after arming with [`CompletionQueue::req_notify`] for solicited events
    /// only. The flag is valid only on those operations: ionic refuses it on any other.
    #[inline]
    pub fn solicited(self) -> Self {
        self.solicit()
    }

    /// Post an RDMA WRITE of `payload` into `remote`, with the immediate set by [`imm`](Self::imm)
    /// if any.
    ///
    /// Registered memory converts implicitly (`write(id, &[mr.slice(..)], remote)`); inline data
    /// is spelled out (`write(id, Payload::Inline(b"ping"), remote)`). See [`Payload`] for the
    /// lifetime and capacity requirements of each.
    ///
    /// # Panics
    ///
    /// Panics if an inline payload is longer than the queue pair's inline capacity, or a
    /// scatter/gather list has more entries than the queue pair was built for (see [`Payload`]).
    #[inline]
    pub fn write<'a>(self, wr_id: u64, payload: impl Into<Payload<'a>>, remote: RemoteMemorySlice) {
        let imm = self.imm;
        self.build(wr_id, payload.into(), Self::write_op(imm, remote))
    }
}

impl<T: Reliable> SendOp<'_, '_, T> {
    /// Mark this work request fenced (`IBV_SEND_FENCE`): the device blocks it until prior RDMA
    /// reads and atomic operations on this queue pair have completed. Used to order a send or
    /// write after a read whose data it depends on. Only RC has reads and atomics to wait for
    /// (`ibv_post_send(3)`: the flag is valid only on RC queue pairs).
    #[inline]
    pub fn fenced(mut self) -> Self {
        self.flags |= ffi::ibv_send_flags::IBV_SEND_FENCE.0;
        self
    }

    /// Post an RDMA READ from `remote` into `local`.
    ///
    /// # Panics
    ///
    /// Panics if `local` has more entries than the queue pair was built for
    /// ([`QueuePairBuilder::set_max_send_sge`]).
    #[inline]
    pub fn read(self, wr_id: u64, local: &[LocalMemorySlice], remote: RemoteMemorySlice) {
        self.build(wr_id, Payload::Sges(local), Self::read_op(remote))
    }

    /// Post an atomic compare-and-swap on the 8-byte value at `remote`: if it equals `compare`, it
    /// is replaced by `swap`. The value it held before is written to `local`.
    ///
    /// `remote` must be 8-byte aligned: the responder refuses a misaligned target as an invalid
    /// request, which moves the queue pairs on both sides to the error state.
    ///
    /// The operands are numbers; which byte order spells one in the 8 bytes at `remote`, and in
    /// the 8 written to `local`, is the device's choice. It is each host's native order on rxe
    /// and on mlx5 (whose kernel driver offers atomics only when the device answers in host
    /// order), so read both with `u64::from_ne_bytes` there.
    ///
    /// # Panics
    ///
    /// Panics if `local` is not 8 bytes long, or the queue pair was built without room for a
    /// scatter/gather entry ([`QueuePairBuilder::set_max_send_sge`]).
    #[inline]
    pub fn atomic_cmp_swap(
        self,
        wr_id: u64,
        local: LocalMemorySlice,
        remote: RemoteMemorySlice,
        compare: u64,
        swap: u64,
    ) {
        self.atomic(wr_id, local, move |q| unsafe {
            (*q).wr_atomic_cmp_swp.unwrap()(q, remote.rkey, remote.addr, compare, swap)
        })
    }

    /// Post an atomic fetch-and-add on the 8-byte value at `remote`: `add` is added to it. The
    /// value it held before is written to `local`, in the byte order
    /// [`atomic_cmp_swap`](Self::atomic_cmp_swap) describes.
    ///
    /// `remote` must be 8-byte aligned: the responder refuses a misaligned target as an invalid
    /// request, which moves the queue pairs on both sides to the error state.
    ///
    /// # Panics
    ///
    /// Panics if `local` is not 8 bytes long, or the queue pair was built without room for a
    /// scatter/gather entry ([`QueuePairBuilder::set_max_send_sge`]).
    #[inline]
    pub fn atomic_fetch_add(
        self,
        wr_id: u64,
        local: LocalMemorySlice,
        remote: RemoteMemorySlice,
        add: u64,
    ) {
        self.atomic(wr_id, local, move |q| unsafe {
            (*q).wr_atomic_fetch_add.unwrap()(q, remote.rkey, remote.addr, add)
        })
    }

    /// Post the atomic `op`, whose original value lands in `local`. Not every provider checks
    /// that buffer: rxe applies the atomic remotely and only then fails it on a shorter one,
    /// moving the queue pair to the error state, so refuse anything but the 8 bytes written.
    #[inline(always)]
    fn atomic(self, wr_id: u64, local: LocalMemorySlice, op: impl FnOnce(*mut ffi::ibv_qp_ex)) {
        if local.len() != 8 {
            atomic_local_not_8_bytes(local.len());
        }
        self.build(wr_id, Payload::Sges(std::slice::from_ref(&local)), op)
    }
}

// UD has the solicited flag but SRD does not: EFA refuses it (on UD as well).
impl SendOp<'_, '_, Ud> {
    /// Mark this work request solicited (`IBV_SEND_SOLICITED`): a SEND raises a solicited event on
    /// the remote side, waking a peer blocked on its completion channel after arming with
    /// [`CompletionQueue::req_notify`] for solicited events only.
    #[inline]
    pub fn solicited(self) -> Self {
        self.solicit()
    }
}

/// The error for a failed `ibv_post_recv` or `ibv_post_srq_recv` of `recvs`, kept out of line.
///
/// `bad_wr` is the first request the provider refused, so its index in `recvs` counts the ones it
/// posted; rxe refuses a whole batch up front (on a queue pair in `RESET`, say) without setting
/// it, and a null `bad_wr` counts none. The errno is not promoted to
/// [`Unsupported`](Error::Unsupported), which would lose that count.
///
/// A queue pair that receives through a shared receive queue has no receive queue of its own,
/// and the providers refuse posts to it with errnos that point elsewhere (mlx5 reports a full
/// queue, hns `EOPNOTSUPP`, rxe `EINVAL`), so name the mistake instead. ionic returns its errnos
/// negated (`-EAGAIN` when the device still owns the slot, so posting again soon succeeds); the
/// others return them as they are.
#[cold]
#[inline(never)]
fn post_recv_error(
    errno: i32,
    recvs: &[RecvRequest<'_>],
    bad_wr: *const ffi::ibv_recv_wr,
    srq_attached: bool,
) -> Error {
    // The provider's pointer is only compared, never followed; a null one matches no request.
    let posted = recvs
        .iter()
        .position(|recv| ptr::eq(&recv.wr, bad_wr))
        .map_or(0, |index| u32::try_from(index).unwrap_or(u32::MAX));
    let source = if srq_attached {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "this queue pair receives through its shared receive queue; post receives there",
        )
    } else {
        io::Error::from_raw_os_error(errno.abs())
    };
    Error::PostReceive { posted, source }
}

/// The error for a failed `ibv_post_send` of `sends`, kept out of line like [`post_recv_error`]:
/// `bad_wr` is the first request the provider refused, so its index in `sends` counts the ones it
/// posted, and a null or foreign `bad_wr` counts none. rxe returns a failed doorbell write with a
/// null `bad_wr` after queueing every request, so there 0 can undercount. The errno is not
/// promoted to [`Unsupported`](Error::Unsupported), which would lose the count.
#[cold]
#[inline(never)]
fn post_send_error<T: Transport>(
    errno: i32,
    sends: &[SendRequest<'_, T>],
    bad_wr: *const ffi::ibv_send_wr,
) -> Error {
    // As in `post_recv_error`, the provider's pointer is only compared, never followed.
    let posted = sends
        .iter()
        .position(|send| ptr::eq(&send.wr, bad_wr))
        .map_or(0, |index| u32::try_from(index).unwrap_or(u32::MAX));
    Error::PostSendBatch {
        posted,
        source: io::Error::from_raw_os_error(errno.abs()),
    }
}

/// The panic for a datagram request whose address handle is from another protection domain than
/// the queue pair's, kept out of line like `inline_too_long`. Same message as `SendBatch::to`.
#[cold]
#[inline(never)]
fn foreign_address_handle() -> ! {
    panic!("the address handle must come from the queue pair's protection domain")
}

/// `s`'s address, or null if `s` is empty: an empty slice's address is dangling (`0x8` for a
/// `LocalMemorySlice`), and C providers such as irdma follow a non-null list even when its count
/// is 0 (`irdma_set_fragment` in `providers/irdma/uk.c`), so they get a genuine null instead.
#[inline(always)]
fn ptr_or_null<T>(s: &[T]) -> *const T {
    if s.is_empty() {
        ptr::null()
    } else {
        s.as_ptr()
    }
}

/// The panic for an inline payload longer than the queue pair's inline capacity, kept out of line
/// so the posting path carries only the comparison.
#[cold]
#[inline(never)]
fn inline_too_long(len: usize, max_inline_data: u32) -> ! {
    panic!(
        "{len} bytes of inline data exceed the queue pair's inline capacity of {max_inline_data} \
         bytes"
    )
}

/// The panic for a scatter/gather list longer than the queue pair's send capacity, kept out of line
/// like `inline_too_long`.
#[cold]
#[inline(never)]
fn too_many_sges(len: usize, max_send_sge: u32) -> ! {
    panic!(
        "{len} scatter/gather entries exceed the queue pair's capacity of {max_send_sge} per send \
         work request"
    )
}

/// The panic for an atomic whose local buffer is not 8 bytes long, kept out of line like
/// `inline_too_long`.
#[cold]
#[inline(never)]
fn atomic_local_not_8_bytes(len: usize) -> ! {
    panic!("an atomic writes 8 bytes to its local buffer, which is {len} bytes long")
}

// `Payload::InlineList` hands its `IoSlice`s to the provider as `ibv_data_buf`s. std lays an
// `IoSlice` out as an `iovec`, and an `iovec` is an `ibv_data_buf` under other names.
const _: () = {
    use nix::libc::iovec;
    use std::mem::{align_of, offset_of, size_of};
    assert!(size_of::<ffi::ibv_data_buf>() == size_of::<iovec>());
    assert!(align_of::<ffi::ibv_data_buf>() == align_of::<iovec>());
    assert!(offset_of!(ffi::ibv_data_buf, addr) == offset_of!(iovec, iov_base));
    assert!(offset_of!(ffi::ibv_data_buf, length) == offset_of!(iovec, iov_len));
    assert!(size_of::<io::IoSlice<'static>>() == size_of::<iovec>());
};

/// The data a SEND or RDMA WRITE carries: registered memory the device reads after the request is
/// posted, or bytes copied into the work request as it is posted.
///
/// [`Sges`](Self::Sges) references memory regions through scatter/gather entries, so the buffers
/// must stay valid until the work completion is reaped (the
/// [`start_send`](QueuePair::start_send) contract), and the opcode method panics on a list with more entries than the queue pair was
/// built for ([`QueuePairBuilder::set_max_send_sge`]). The inline variants copy the bytes into the
/// work request during the opcode call, which lowers latency for small messages and lets the bytes
/// be reused or dropped right away; they need a queue pair built with enough inline capacity
/// ([`QueuePairBuilder::set_max_inline_data`]), and the opcode method panics on a longer inline
/// payload.
///
/// A scatter/gather list converts implicitly, so `batch.op().send(id, &[mr.slice(..)])` reads
/// naturally; inline payloads are spelled out: `batch.op().send(id, Payload::Inline(b"ping"))`.
///
/// One work request carries at most the port's `max_msg_sz` bytes
/// ([`Context::query_port`](crate::Context::query_port); typically 1 GiB on mlx5, and never more
/// than the 2 GiB the transport allows), counting every entry of the list, and nothing here
/// checks that. Past it the providers go wrong each in its own way: mlx5 reads the top bit of an
/// entry's length as its inline-data marker, and rxe and hns add the lengths up in 32 bits, so a
/// list of 4 GiB or more is posted as its length modulo 4 GiB. Split a larger transfer across
/// requests.
#[derive(Clone, Copy)]
pub enum Payload<'a> {
    /// Registered memory, as scatter/gather entries.
    Sges(&'a [LocalMemorySlice]),
    /// Bytes copied into the work request.
    Inline(&'a [u8]),
    /// Several buffers concatenated into one inline payload (`wr_set_inline_data_list`), saving
    /// the copy into a contiguous buffer first; the queue pair needs inline capacity for their
    /// combined length.
    InlineList(&'a [io::IoSlice<'a>]),
}

impl<'a> From<&'a [LocalMemorySlice]> for Payload<'a> {
    fn from(local: &'a [LocalMemorySlice]) -> Self {
        Payload::Sges(local)
    }
}

/// A single slice is a scatter/gather list of one entry: `send(id, &mr.slice(..))`.
impl<'a> From<&'a LocalMemorySlice> for Payload<'a> {
    #[inline]
    fn from(local: &'a LocalMemorySlice) -> Self {
        Payload::Sges(std::slice::from_ref(local))
    }
}

impl<'a, const N: usize> From<&'a [LocalMemorySlice; N]> for Payload<'a> {
    fn from(local: &'a [LocalMemorySlice; N]) -> Self {
        Payload::Sges(local)
    }
}

/// A set of queue-pair attributes together with a mask of which of them are present.
///
/// Used with [`QueuePair::modify`] to change a queue pair's attributes (the general escape hatch
/// for transitions that [`PreparedQueuePair::handshake`] and friends do not cover), and returned by
/// [`QueuePair::query`]. Each `set_*` method records its field in the mask; [`modify`] reads only
/// the fields the mask marks as present, and after a [`query`] the getters are meaningful only for
/// the fields that were requested.
///
/// [`modify`]: QueuePair::modify
/// [`query`]: QueuePair::query
#[derive(Clone)]
pub struct QueuePairAttribute {
    attr: ffi::ibv_qp_attr,
    mask: ffi::ibv_qp_attr_mask,
}

impl Default for QueuePairAttribute {
    fn default() -> Self {
        Self::new()
    }
}

impl QueuePairAttribute {
    /// Create an empty set of attributes (no fields present).
    pub fn new() -> Self {
        QueuePairAttribute {
            attr: ffi::ibv_qp_attr::default(),
            mask: ffi::ibv_qp_attr_mask(0),
        }
    }

    /// Build attributes from a raw `ibv_qp_attr` and mask.
    ///
    /// This is for attributes produced elsewhere, for example the values the RDMA connection
    /// manager fills in via `rdma_init_qp_attr`.
    pub fn from_raw(attr: ffi::ibv_qp_attr, mask: ffi::ibv_qp_attr_mask) -> Self {
        QueuePairAttribute { attr, mask }
    }

    /// The underlying `ibv_qp_attr`. Escape hatch for fields this crate does not wrap.
    pub fn as_raw(&self) -> &ffi::ibv_qp_attr {
        &self.attr
    }

    /// The mask of which attributes are present.
    pub fn mask(&self) -> QueuePairAttributeMask {
        self.mask.into()
    }

    /// Set the next queue-pair state. Not every transition is valid; see [`QueuePair::modify`].
    pub fn set_state(&mut self, state: QueuePairState) -> &mut Self {
        self.attr.qp_state = state.into();
        self.mask |= ffi::ibv_qp_attr_mask::IBV_QP_STATE;
        self
    }

    /// Set the assumed current state, used to make a transition conditional on it.
    pub fn set_current_state(&mut self, state: QueuePairState) -> &mut Self {
        self.attr.cur_qp_state = state.into();
        self.mask |= ffi::ibv_qp_attr_mask::IBV_QP_CUR_STATE;
        self
    }

    /// Set the primary partition-key (P_Key) index.
    pub fn set_pkey_index(&mut self, pkey_index: u16) -> &mut Self {
        self.attr.pkey_index = pkey_index;
        self.mask |= ffi::ibv_qp_attr_mask::IBV_QP_PKEY_INDEX;
        self
    }

    /// Set the primary physical port number (ports are numbered from 1).
    pub fn set_port(&mut self, port_num: u8) -> &mut Self {
        self.attr.port_num = port_num;
        self.mask |= ffi::ibv_qp_attr_mask::IBV_QP_PORT;
        self
    }

    /// Set the remote-access flags (RC/UC only).
    pub fn set_access_flags(&mut self, access_flags: AccessFlags) -> &mut Self {
        self.attr.qp_access_flags = access_flags.0;
        self.mask |= ffi::ibv_qp_attr_mask::IBV_QP_ACCESS_FLAGS;
        self
    }

    /// Set the path MTU (RC/UC only).
    pub fn set_path_mtu(&mut self, path_mtu: Mtu) -> &mut Self {
        self.attr.path_mtu = path_mtu.into();
        self.mask |= ffi::ibv_qp_attr_mask::IBV_QP_PATH_MTU;
        self
    }

    /// Set the destination queue-pair number (RC/UC only).
    ///
    /// # Panics
    ///
    /// Panics if `dest_qp_num > 0xFF_FFFF` (the field is 24 bits).
    pub fn set_dest_qp_num(&mut self, dest_qp_num: u32) -> &mut Self {
        assert!(
            dest_qp_num <= MAX_24_BITS,
            "a queue pair number is 24 bits, got {dest_qp_num:#x}"
        );
        self.attr.dest_qp_num = dest_qp_num;
        self.mask |= ffi::ibv_qp_attr_mask::IBV_QP_DEST_QPN;
        self
    }

    /// Set the receive-queue packet sequence number.
    ///
    /// # Panics
    ///
    /// Panics if `rq_psn > 0xFF_FFFF` (the field is 24 bits).
    pub fn set_rq_psn(&mut self, rq_psn: u32) -> &mut Self {
        assert!(
            rq_psn <= MAX_24_BITS,
            "a packet sequence number is 24 bits, got {rq_psn:#x}"
        );
        self.attr.rq_psn = rq_psn;
        self.mask |= ffi::ibv_qp_attr_mask::IBV_QP_RQ_PSN;
        self
    }

    /// Set the send-queue packet sequence number.
    ///
    /// # Panics
    ///
    /// Panics if `sq_psn > 0xFF_FFFF` (the field is 24 bits).
    pub fn set_sq_psn(&mut self, sq_psn: u32) -> &mut Self {
        assert!(
            sq_psn <= MAX_24_BITS,
            "a packet sequence number is 24 bits, got {sq_psn:#x}"
        );
        self.attr.sq_psn = sq_psn;
        self.mask |= ffi::ibv_qp_attr_mask::IBV_QP_SQ_PSN;
        self
    }

    /// Set the number of outstanding RDMA reads and atomics this queue pair issues as the initiator
    /// (RC only).
    pub fn set_max_rd_atomic(&mut self, max_rd_atomic: u8) -> &mut Self {
        self.attr.max_rd_atomic = max_rd_atomic;
        self.mask |= ffi::ibv_qp_attr_mask::IBV_QP_MAX_QP_RD_ATOMIC;
        self
    }

    /// Set the number of outstanding RDMA reads and atomics this queue pair handles as the
    /// destination (RC only).
    pub fn set_max_dest_rd_atomic(&mut self, max_dest_rd_atomic: u8) -> &mut Self {
        self.attr.max_dest_rd_atomic = max_dest_rd_atomic;
        self.mask |= ffi::ibv_qp_attr_mask::IBV_QP_MAX_DEST_RD_ATOMIC;
        self
    }

    /// Set the minimum RNR-NAK timer: the delay this queue pair demands of its peer, in each
    /// receiver-not-ready NAK, before the peer retries a send that found no receive posted (RC
    /// only). The same knob as [`QueuePairBuilder::set_min_rnr_timer`].
    pub fn set_min_rnr_timer(&mut self, timer: RnrTimer) -> &mut Self {
        self.attr.min_rnr_timer = timer.encoding();
        self.mask |= ffi::ibv_qp_attr_mask::IBV_QP_MIN_RNR_TIMER;
        self
    }

    /// Set the ACK timeout: how long to wait for an ACK/NACK before retransmitting (RC only). The
    /// same knob as [`QueuePairBuilder::set_ack_timeout`].
    pub fn set_ack_timeout(&mut self, timeout: AckTimeout) -> &mut Self {
        self.attr.timeout = timeout.exponent();
        self.mask |= ffi::ibv_qp_attr_mask::IBV_QP_TIMEOUT;
        self
    }

    /// Set the retry count for the primary path (RC only): how many times to resend before
    /// reporting an error because the remote side does not answer. The same knob as
    /// [`QueuePairBuilder::set_retry_count`].
    ///
    /// # Panics
    ///
    /// Panics if `retry_count > 7` (the field is 3 bits).
    pub fn set_retry_count(&mut self, retry_count: u8) -> &mut Self {
        assert!(
            retry_count <= 7,
            "the retry count is 3 bits, got {retry_count}"
        );
        self.attr.retry_cnt = retry_count;
        self.mask |= ffi::ibv_qp_attr_mask::IBV_QP_RETRY_CNT;
        self
    }

    /// Set the RNR retry count (RC only): how many times to resend after a receiver-not-ready
    /// NAK before reporting an error, where `7` retries indefinitely. The same knob as
    /// [`QueuePairBuilder::set_rnr_retry`].
    ///
    /// # Panics
    ///
    /// Panics if `rnr_retry > 7` (the field is 3 bits).
    pub fn set_rnr_retry(&mut self, rnr_retry: u8) -> &mut Self {
        assert!(
            rnr_retry <= 7,
            "the RNR retry count is 3 bits, got {rnr_retry}"
        );
        self.attr.rnr_retry = rnr_retry;
        self.mask |= ffi::ibv_qp_attr_mask::IBV_QP_RNR_RETRY;
        self
    }

    /// Set the Q_Key (UD only).
    pub fn set_qkey(&mut self, qkey: u32) -> &mut Self {
        self.attr.qkey = qkey;
        self.mask |= ffi::ibv_qp_attr_mask::IBV_QP_QKEY;
        self
    }

    /// Set the primary path's address vector, describing how to reach the remote queue pair.
    pub fn set_address_vector(&mut self, ah_attr: &AddressHandleAttribute) -> &mut Self {
        self.attr.ah_attr = ah_attr.attr;
        self.mask |= ffi::ibv_qp_attr_mask::IBV_QP_AV;
        self
    }

    /// The queue-pair state (the value set, or the one read back by [`QueuePair::query`]).
    pub fn state(&self) -> QueuePairState {
        self.attr.qp_state.into()
    }

    /// The partition-key index.
    pub fn pkey_index(&self) -> u16 {
        self.attr.pkey_index
    }

    /// The physical port number.
    pub fn port(&self) -> u8 {
        self.attr.port_num
    }

    /// The remote-access flags.
    pub fn access_flags(&self) -> AccessFlags {
        AccessFlags(self.attr.qp_access_flags)
    }

    /// The path MTU. Meaningful only if it was set or queried.
    pub fn path_mtu(&self) -> Mtu {
        self.attr.path_mtu.into()
    }

    /// The destination queue-pair number.
    pub fn dest_qp_num(&self) -> u32 {
        self.attr.dest_qp_num
    }

    /// The receive-queue packet sequence number.
    pub fn rq_psn(&self) -> u32 {
        self.attr.rq_psn
    }

    /// The send-queue packet sequence number.
    pub fn sq_psn(&self) -> u32 {
        self.attr.sq_psn
    }

    /// The number of outstanding RDMA reads and atomics issued as the initiator.
    pub fn max_rd_atomic(&self) -> u8 {
        self.attr.max_rd_atomic
    }

    /// The number of outstanding RDMA reads and atomics handled as the destination.
    pub fn max_dest_rd_atomic(&self) -> u8 {
        self.attr.max_dest_rd_atomic
    }

    /// The minimum RNR-NAK timer.
    pub fn min_rnr_timer(&self) -> RnrTimer {
        RnrTimer::from_encoding(self.attr.min_rnr_timer & 0x1f)
    }

    /// The ACK timeout.
    pub fn ack_timeout(&self) -> AckTimeout {
        AckTimeout::from_exponent(self.attr.timeout & 0x1f)
    }

    /// The primary-path retry count.
    pub fn retry_count(&self) -> u8 {
        self.attr.retry_cnt
    }

    /// The RNR retry count.
    pub fn rnr_retry(&self) -> u8 {
        self.attr.rnr_retry
    }

    /// The Q_Key.
    pub fn qkey(&self) -> u32 {
        self.attr.qkey
    }
}

/// The configured capacities of a queue pair, as returned by [`QueuePair::query`].
#[derive(Debug, Clone, Copy)]
#[non_exhaustive]
pub struct QueuePairInitAttribute {
    /// The maximum number of outstanding send work requests.
    pub max_send_wr: u32,
    /// The maximum number of outstanding receive work requests.
    pub max_recv_wr: u32,
    /// The maximum number of scatter-gather entries per send work request.
    pub max_send_sge: u32,
    /// The maximum number of scatter-gather entries per receive work request.
    pub max_recv_sge: u32,
    /// The maximum amount of inline data, in bytes.
    pub max_inline_data: u32,
    init_attr: ffi::ibv_qp_init_attr,
}

impl QueuePairInitAttribute {
    /// The underlying `ibv_qp_init_attr`. Escape hatch for fields this crate does not wrap.
    pub fn as_raw(&self) -> &ffi::ibv_qp_init_attr {
        &self.init_attr
    }
}

/// The required and optional attribute-mask bits for a `cur -> next` transition of a queue pair of
/// the given type, or `None` if the transition is not valid.
///
/// This mirrors the kernel's `qp_state_table` and `ib_modify_qp_is_ok`
/// (drivers/infiniband/core/verbs.c): every queue pair may move to `RESET` from any state, and to
/// `ERR` from any state but `RESET`, with only `IBV_QP_STATE`; each type allows a specific set of
/// forward transitions; and `IBV_QP_STATE` and `IBV_QP_RATE_LIMIT` are accepted on every one. It
/// is used only to turn an `EINVAL` from `ibv_modify_qp` into a more precise [`Error`].
fn qp_transition_masks(
    qp_type: ffi::ibv_qp_type,
    cur: ffi::ibv_qp_state,
    next: ffi::ibv_qp_state,
) -> Option<(u32, u32)> {
    use ffi::ibv_qp_state as S;
    use ffi::ibv_qp_type as T;

    let state = ffi::ibv_qp_attr_mask::IBV_QP_STATE.0;
    let cur_state = ffi::ibv_qp_attr_mask::IBV_QP_CUR_STATE.0;
    let pkey = ffi::ibv_qp_attr_mask::IBV_QP_PKEY_INDEX.0;
    let port = ffi::ibv_qp_attr_mask::IBV_QP_PORT.0;
    let access = ffi::ibv_qp_attr_mask::IBV_QP_ACCESS_FLAGS.0;
    let qkey = ffi::ibv_qp_attr_mask::IBV_QP_QKEY.0;
    let av = ffi::ibv_qp_attr_mask::IBV_QP_AV.0;
    let path_mtu = ffi::ibv_qp_attr_mask::IBV_QP_PATH_MTU.0;
    let timeout = ffi::ibv_qp_attr_mask::IBV_QP_TIMEOUT.0;
    let retry = ffi::ibv_qp_attr_mask::IBV_QP_RETRY_CNT.0;
    let rnr_retry = ffi::ibv_qp_attr_mask::IBV_QP_RNR_RETRY.0;
    let rq_psn = ffi::ibv_qp_attr_mask::IBV_QP_RQ_PSN.0;
    let max_rd = ffi::ibv_qp_attr_mask::IBV_QP_MAX_QP_RD_ATOMIC.0;
    let alt_path = ffi::ibv_qp_attr_mask::IBV_QP_ALT_PATH.0;
    let min_rnr = ffi::ibv_qp_attr_mask::IBV_QP_MIN_RNR_TIMER.0;
    let sq_psn = ffi::ibv_qp_attr_mask::IBV_QP_SQ_PSN.0;
    let max_dest_rd = ffi::ibv_qp_attr_mask::IBV_QP_MAX_DEST_RD_ATOMIC.0;
    let mig = ffi::ibv_qp_attr_mask::IBV_QP_PATH_MIG_STATE.0;
    let dest_qpn = ffi::ibv_qp_attr_mask::IBV_QP_DEST_QPN.0;
    let rate = ffi::ibv_qp_attr_mask::IBV_QP_RATE_LIMIT.0;
    let sqd_async = ffi::ibv_qp_attr_mask::IBV_QP_EN_SQD_ASYNC_NOTIFY.0;

    // The kernel accepts IBV_QP_STATE and IBV_QP_RATE_LIMIT on every transition.
    let accepted = state | rate;

    // Any state may move to RESET, and any state but RESET to ERR, with only IBV_QP_STATE (and
    // staying in RESET or ERR needs not even that).
    if next == S::IBV_QPS_RESET || (next == S::IBV_QPS_ERR && cur != S::IBV_QPS_RESET) {
        return Some((if next == cur { 0 } else { state }, accepted));
    }

    let masks = match qp_type {
        T::IBV_QPT_RC => match (cur, next) {
            (S::IBV_QPS_RESET, S::IBV_QPS_INIT) => Some((state | pkey | port | access, 0)),
            (S::IBV_QPS_INIT, S::IBV_QPS_INIT) => Some((0, pkey | port | access)),
            (S::IBV_QPS_INIT, S::IBV_QPS_RTR) => Some((
                state | av | path_mtu | dest_qpn | rq_psn | max_dest_rd | min_rnr,
                pkey | access | alt_path,
            )),
            (S::IBV_QPS_RTR, S::IBV_QPS_RTS) => Some((
                state | sq_psn | timeout | retry | rnr_retry | max_rd,
                cur_state | access | min_rnr | alt_path | mig,
            )),
            (S::IBV_QPS_RTS, S::IBV_QPS_RTS) => {
                Some((0, cur_state | access | min_rnr | alt_path | mig))
            }
            (S::IBV_QPS_RTS, S::IBV_QPS_SQD) => Some((state, sqd_async)),
            (S::IBV_QPS_SQD, S::IBV_QPS_RTS) => {
                Some((state, cur_state | access | min_rnr | alt_path | mig))
            }
            (S::IBV_QPS_SQD, S::IBV_QPS_SQD) => Some((
                0,
                pkey | port
                    | access
                    | av
                    | max_rd
                    | min_rnr
                    | alt_path
                    | timeout
                    | retry
                    | rnr_retry
                    | max_dest_rd
                    | mig,
            )),
            // The kernel's table allows this cell for every type, though RC never enters SQE.
            (S::IBV_QPS_SQE, S::IBV_QPS_RTS) => Some((state, 0)),
            _ => None,
        },
        T::IBV_QPT_UC => match (cur, next) {
            (S::IBV_QPS_RESET, S::IBV_QPS_INIT) => Some((state | pkey | port | access, 0)),
            (S::IBV_QPS_INIT, S::IBV_QPS_INIT) => Some((0, pkey | port | access)),
            (S::IBV_QPS_INIT, S::IBV_QPS_RTR) => Some((
                state | av | path_mtu | dest_qpn | rq_psn,
                pkey | access | alt_path,
            )),
            (S::IBV_QPS_RTR, S::IBV_QPS_RTS) => {
                Some((state | sq_psn, cur_state | access | alt_path | mig))
            }
            (S::IBV_QPS_RTS, S::IBV_QPS_RTS) => Some((0, cur_state | access | alt_path | mig)),
            (S::IBV_QPS_RTS, S::IBV_QPS_SQD) => Some((state, sqd_async)),
            (S::IBV_QPS_SQD, S::IBV_QPS_RTS) => Some((state, cur_state | access | alt_path | mig)),
            (S::IBV_QPS_SQD, S::IBV_QPS_SQD) => Some((0, pkey | access | av | alt_path | mig)),
            (S::IBV_QPS_SQE, S::IBV_QPS_RTS) => Some((state, cur_state | access)),
            _ => None,
        },
        T::IBV_QPT_UD => match (cur, next) {
            (S::IBV_QPS_RESET, S::IBV_QPS_INIT) => Some((state | pkey | port | qkey, 0)),
            (S::IBV_QPS_INIT, S::IBV_QPS_INIT) => Some((0, pkey | port | qkey)),
            (S::IBV_QPS_INIT, S::IBV_QPS_RTR) => Some((state, pkey | qkey)),
            (S::IBV_QPS_RTR, S::IBV_QPS_RTS) => Some((state | sq_psn, cur_state | qkey)),
            (S::IBV_QPS_RTS, S::IBV_QPS_RTS) => Some((0, cur_state | qkey)),
            (S::IBV_QPS_RTS, S::IBV_QPS_SQD) => Some((state, sqd_async)),
            (S::IBV_QPS_SQD, S::IBV_QPS_RTS) => Some((state, cur_state | qkey)),
            (S::IBV_QPS_SQD, S::IBV_QPS_SQD) => Some((0, pkey | qkey)),
            (S::IBV_QPS_SQE, S::IBV_QPS_RTS) => Some((state, cur_state | qkey)),
            _ => None,
        },
        // Raw-packet queue pairs take no other attributes after RESET -> INIT.
        T::IBV_QPT_RAW_PACKET => match (cur, next) {
            (S::IBV_QPS_RESET, S::IBV_QPS_INIT) => Some((state | port, 0)),
            (S::IBV_QPS_INIT, S::IBV_QPS_INIT)
            | (S::IBV_QPS_RTS, S::IBV_QPS_RTS)
            | (S::IBV_QPS_SQD, S::IBV_QPS_SQD) => Some((0, 0)),
            (S::IBV_QPS_INIT, S::IBV_QPS_RTR)
            | (S::IBV_QPS_RTR, S::IBV_QPS_RTS)
            | (S::IBV_QPS_RTS, S::IBV_QPS_SQD)
            | (S::IBV_QPS_SQD, S::IBV_QPS_RTS)
            | (S::IBV_QPS_SQE, S::IBV_QPS_RTS) => Some((state, 0)),
            _ => None,
        },
        _ => None,
    };
    masks.map(|(required, optional)| (required, optional | accepted))
}

/// A fully initialized and ready `QueuePair`. Created by the connected transports'
/// [`handshake`](PreparedQueuePair::handshake) / the other transports' `activate` (or
/// [`into_queue_pair`](PreparedQueuePair::into_queue_pair) for manual bring-up).
///
/// The transport marker `T` (see [`Transport`]) selects which operations the queue pair supports
/// at compile time; it defaults to [`Rc`], so a plain `QueuePair` is a reliable-connection queue
/// pair.
///
/// A queue pair is the actual object that sends and receives data in the RDMA architecture
/// (something like a socket). It's not exactly like a socket, however. A socket is an abstraction,
/// which is maintained by the network stack and doesn't have a physical resource behind it. A QP
/// is a resource of an RDMA device and only one process at a time can use a given QP number (much
/// as one socket binds a TCP or UDP port).
#[must_use = "QueuePair is immediately destroyed via drop() unless assigned to a variable"]
pub struct QueuePair<T: Transport = Rc> {
    pd: ProtectionDomain,
    _srq: Option<SharedReceiveQueue>,
    // Keep the completion queues alive while the queue pair references them; `ibv_destroy_cq` fails
    // with EBUSY if a queue pair is still attached.
    _send_cq: CompletionQueue,
    _recv_cq: CompletionQueue,
    qp: *mut ffi::ibv_qp,
    // The extended (doorbell) view of `qp`, used by the send path. `ibv_qp_to_qp_ex` is a cast, so
    // this aliases `qp` and lives exactly as long. Null on a queue pair from `build_legacy`.
    qp_ex: *mut ffi::ibv_qp_ex,
    // The inline capacity the builder asked for (capped at what the provider granted), which the
    // send path enforces (`SendOp::build`).
    max_inline_data: u32,
    // The scatter/gather entries per send work request the builder asked for, which every
    // provider sizes its work requests to hold and the send path enforces (`SendOp::build`).
    max_send_sge: u32,
    // The device port the builder was created for (numbered from 1).
    pub(crate) port_num: u8,
    // The flow rules attached to the queue pair (raw packet only), which are destroyed before it:
    // the kernel refuses to destroy a queue pair that a rule still steers to.
    pub(crate) flows: Flows,
    _transport: std::marker::PhantomData<T>,
}

unsafe impl<T: Transport> Send for QueuePair<T> {}
unsafe impl<T: Transport> Sync for QueuePair<T> {}

impl<T: Transport> QueuePair<T> {
    /// Returns the local QP number of this QueuePair.
    pub fn qp_num(&self) -> u32 {
        unsafe { (*self.qp).qp_num }
    }

    /// Whether this queue pair receives through a shared receive queue.
    #[cfg(feature = "rdmacm")]
    pub(crate) fn uses_srq(&self) -> bool {
        self._srq.is_some()
    }

    /// Returns the underlying `ibv_qp` pointer.
    ///
    /// This is an escape hatch for verbs this crate does not yet wrap. Send batches use the
    /// extended (doorbell) interface; see [`as_raw_ex`](Self::as_raw_ex) for that view. The pointer
    /// is owned by this [`QueuePair`] and stays valid only while it is alive; do not destroy it.
    pub fn as_raw(&self) -> *mut ffi::ibv_qp {
        self.qp
    }

    /// Returns the underlying `ibv_qp_ex` pointer (the extended/doorbell view of this queue pair).
    ///
    /// This is an escape hatch for verbs this crate does not yet wrap. `ibv_qp_to_qp_ex` is a cast,
    /// so this aliases [`as_raw`](Self::as_raw) and lives exactly as long. The pointer stays valid
    /// only while this [`QueuePair`] is alive; do not destroy it. It is null on a queue pair from
    /// [`build_legacy`](QueuePairBuilder::build_legacy), which has no extended view.
    pub fn as_raw_ex(&self) -> *mut ffi::ibv_qp_ex {
        self.qp_ex
    }

    /// Modify this queue pair's attributes (`ibv_modify_qp`).
    ///
    /// This is the general escape hatch for transitions and attribute changes that
    /// [`PreparedQueuePair::handshake`] and the datagram transports' `activate` do not cover:
    /// changing access flags at runtime, draining the send queue, moving the queue pair to `ERR`
    /// for teardown, setting a custom partition-key index or packet sequence number, and so on.
    /// Only the attributes whose mask bits are set in `attr` are applied.
    ///
    /// On EFA, do not use a queue pair again after moving it to `RESET`; destroy it and create
    /// another. libefa neither rebuilds its table of free work-request slots nor removes the
    /// queue pair's entries from its completion queues on a reset, so completions polled
    /// afterwards can report the `wr_id` of another request, and one generated before the reset
    /// corrupts that table.
    ///
    /// # Errors
    ///
    /// If the device rejects the transition with `EINVAL`, the crate consults its queue-pair state
    /// table and returns [`Error::InvalidQueuePairTransition`] or
    /// [`Error::InvalidQueuePairAttributeMask`] where it can pinpoint the problem, and
    /// [`Error::ModifyQueuePair`] otherwise.
    pub fn modify(&mut self, attr: &QueuePairAttribute) -> Result<()> {
        let mut a = attr.attr;
        let errno = unsafe { ffi::ibv_modify_qp(self.qp, &mut a as *mut _, attr.mask.0 as i32) };
        if errno == 0 {
            return Ok(());
        }
        if errno == nix::libc::EINVAL {
            return Err(self.diagnose_modify(attr));
        }
        Err(Error::errno(errno, Error::ModifyQueuePair))
    }

    /// Query this queue pair's attributes (`ibv_query_qp`).
    ///
    /// `mask` selects which attributes to read; the returned [`QueuePairAttribute`]'s getters are
    /// meaningful only for the requested fields. The second return value describes the queue pair's
    /// configured capacities.
    ///
    /// Takes `&mut self`: libibverbs stores the queried state in the queue pair's cached `state`
    /// without a lock, and rxe, EFA, hns, and ionic read that cache on every receive post, so a
    /// query must not overlap any other use of the queue pair.
    ///
    /// # Errors
    ///
    ///  - [`QueryQueuePair`](Error::QueryQueuePair): `ibv_query_qp` failed.
    pub fn query(
        &mut self,
        mask: QueuePairAttributeMask,
    ) -> Result<(QueuePairAttribute, QueuePairInitAttribute)> {
        let mask = ffi::ibv_qp_attr_mask::from(mask);
        let mut attr = ffi::ibv_qp_attr::default();
        let mut init_attr = ffi::ibv_qp_init_attr::default();
        let errno = unsafe { ffi::ibv_query_qp(self.qp, &mut attr, mask.0 as i32, &mut init_attr) };
        if errno != 0 {
            return Err(Error::errno(errno, Error::QueryQueuePair));
        }
        let cap = init_attr.cap;
        Ok((
            QueuePairAttribute { attr, mask },
            QueuePairInitAttribute {
                max_send_wr: cap.max_send_wr,
                max_recv_wr: cap.max_recv_wr,
                max_send_sge: cap.max_send_sge,
                max_recv_sge: cap.max_recv_sge,
                max_inline_data: cap.max_inline_data,
                init_attr,
            },
        ))
    }

    /// Turn a rejected [`modify`](Self::modify) into a precise [`Error`], consulting the queue-pair
    /// state table for the actual queue-pair type and current state.
    fn diagnose_modify(&self, attr: &QueuePairAttribute) -> Error {
        let raw = || Error::ModifyQueuePair(io::Error::from_raw_os_error(nix::libc::EINVAL));
        let mask = attr.mask;
        let has = |bit: ffi::ibv_qp_attr_mask| mask.0 & bit.0 != 0;
        // The kernel judges the transition from the state the caller asserts, if it asserts one
        // (mlx5, rxe, EFA, ionic), and the mask without a next state as staying put.
        let cur = if has(ffi::ibv_qp_attr_mask::IBV_QP_CUR_STATE) {
            attr.attr.cur_qp_state
        } else {
            unsafe { (*self.qp).state }
        };
        let next = if has(ffi::ibv_qp_attr_mask::IBV_QP_STATE) {
            attr.attr.qp_state
        } else {
            cur
        };
        let qp_type = unsafe { (*self.qp).qp_type };
        // Only the types with a transition table can be diagnosed; others (driver/SRD, and XRC,
        // which this crate does not create) fall back to the raw error.
        match qp_type {
            ffi::ibv_qp_type::IBV_QPT_RC
            | ffi::ibv_qp_type::IBV_QPT_UC
            | ffi::ibv_qp_type::IBV_QPT_UD
            | ffi::ibv_qp_type::IBV_QPT_RAW_PACKET => {}
            _ => return raw(),
        }
        match qp_transition_masks(qp_type, cur, next) {
            None => Error::InvalidQueuePairTransition {
                current: cur.into(),
                next: next.into(),
            },
            Some((required, optional)) => {
                let invalid = mask.0 & !(required | optional);
                let needed = required & !mask.0;
                if invalid == 0 && needed == 0 {
                    raw()
                } else {
                    Error::InvalidQueuePairAttributeMask {
                        current: cur.into(),
                        next: next.into(),
                        invalid: QueuePairAttributeMask(invalid),
                        needed: QueuePairAttributeMask(needed),
                    }
                }
            }
        }
    }

    /// Posts a batch of receive Work Requests to this Queue Pair's receive queue with a single
    /// `ibv_post_recv`.
    ///
    /// Receives have no doorbell form, so the requests are posted as a linked list. `recvs` is the
    /// caller's storage — a stack array or a reusable `Vec` — linked in place rather than copied, so
    /// posting allocates nothing. Each request is consumed in order as incoming messages arrive.
    ///
    /// On a UD queue pair the 40-byte GRH of an incoming message is placed at the front of the
    /// scatter buffers, so the payload starts at offset 40. On a raw packet queue pair each
    /// receive takes one Ethernet frame, from its destination MAC address on, of the packets its
    /// flow rules match ([`attach_flow`](QueuePair::attach_flow)). If the queue pair uses a shared
    /// receive queue, post to the [`SharedReceiveQueue`] instead; its own receive queue is unused.
    /// On EFA, give every receive at least one scatter/gather entry: one without is accepted but
    /// lost, and keeps its slot in the receive queue.
    ///
    /// Takes `&self`: the provider serializes posts to the receive queue, so several threads may
    /// post at once. To post receives while a send batch is open, [`split`](Self::split) the
    /// queue pair.
    ///
    /// # Safety
    ///
    /// Each referenced memory region must stay valid until a work completion has been polled for the
    /// corresponding `wr_id`, or until the queue pair has been reset or destroyed (which discards
    /// its outstanding receives). After an `Err`, the requests ahead of the one that failed were
    /// posted (the error's `posted` counts them), so the same holds for theirs.
    ///
    /// A slice of a DMA-BUF region must also meet what "Receiving small messages on mlx5" asks
    /// for in [`register_dmabuf`](crate::ProtectionDomain::register_dmabuf): there the provider
    /// writes a small message to the slice's address with the CPU.
    ///
    /// # Errors
    ///
    ///  - [`PostReceive`](Error::PostReceive): the queue pair receives through a shared receive
    ///    queue ([`io::ErrorKind::InvalidInput`]), or `ibv_post_recv` failed (`EINVAL` for an
    ///    invalid value in one of the work requests or a queue pair in `RESET`, and on EFA in
    ///    `ERR`; `ENOMEM` when the receive queue is full or out of resources). Its `posted` counts
    ///    the requests at the front of `recvs` that were posted before the one that failed, so
    ///    the rest can be posted again once there is room.
    pub unsafe fn post_recv<'a>(&self, mut recvs: impl AsMut<[RecvRequest<'a>]>) -> Result<()> {
        RecvRequest::post(recvs.as_mut(), self._srq.is_some(), |head, bad_wr| unsafe {
            ffi::ibv_post_recv(self.qp, head, bad_wr)
        })
    }

    /// Posts a batch of send work requests to this queue pair's send queue with a single
    /// `ibv_post_send`.
    ///
    /// `sends` is the caller's storage — a stack array or a reusable `Vec` — linked in place rather
    /// than copied, so posting allocates nothing; the provider reads the requests, their
    /// scatter/gather lists, inline bytes and address handles during the call. This works on a
    /// queue pair from [`build_legacy`](QueuePairBuilder::build_legacy), which has no send batch,
    /// and on one from `build`, where rdma-core allows `ibv_post_send` outside an open batch
    /// (`ibv_wr_post(3)`).
    ///
    /// Takes `&mut self`, so it cannot run while a send batch is open, and at most one thread posts
    /// sends at a time. To post sends while other threads post receives,
    /// [`split`](Self::split) the queue pair and use [`SendQueue::post_send`].
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # use ibverbs::{QueuePair, LocalMemorySlice, RemoteMemorySlice, SendRequest};
    /// # unsafe fn f(qp: &mut QueuePair, payload: &[LocalMemorySlice], dest: RemoteMemorySlice, note: &[LocalMemorySlice]) -> ibverbs::Result<()> {
    /// let chain = [
    ///     SendRequest::write(1, payload, dest),
    ///     SendRequest::send(2, note).signaled(),
    /// ];
    /// unsafe { qp.post_send(chain) }
    /// # }
    /// ```
    ///
    /// # Safety
    ///
    /// Every memory region a request references must stay valid until the device is done with it,
    /// as for [`start_send`](Self::start_send): until a work completion has been polled for its
    /// request, or for a later signaled request on the same send queue (not on EFA, whose send
    /// queues complete requests out of order), or until the queue pair has been reset or
    /// destroyed.
    ///
    /// After an `Err`, the requests ahead of the one that failed were posted (the error's `posted`
    /// counts them), so the same holds for theirs. On rxe it holds for every request in `sends`:
    /// rxe queues them all before it rings its doorbell, and a refused doorbell (below `RTS`, for
    /// one) fails the call without naming a request, so `posted` is 0 with all of them queued.
    ///
    /// # Panics
    ///
    /// Panics if a request has more scatter/gather entries than the queue pair was built for
    /// ([`QueuePairBuilder::set_max_send_sge`]; each [`InlineSlice`] counts as one), more inline
    /// bytes than its inline capacity ([`QueuePairBuilder::set_max_inline_data`]), or (UD) an
    /// address handle from another protection domain than the queue pair's.
    ///
    /// # Errors
    ///
    ///  - [`PostSendBatch`](Error::PostSendBatch): `ibv_post_send` failed (`EINVAL` for an invalid
    ///    value in one of the work requests or an operation the provider does not support,
    ///    `ENOMEM` when the send queue is full or out of resources). Its `posted` counts the
    ///    requests at the front of `sends` that were posted before the one that failed (rxe can
    ///    queue more; see Safety).
    pub unsafe fn post_send<'a>(
        &mut self,
        mut sends: impl AsMut<[SendRequest<'a, T>]>,
    ) -> Result<()> {
        unsafe { self.post_send_list(sends.as_mut()) }
    }

    /// Posts `sends` with one `ibv_post_send`. Every caller holds the send queue exclusively (a
    /// `&mut` to the queue pair or to its [`SendQueue`]), which keeps it out of an open send batch.
    unsafe fn post_send_list(&self, sends: &mut [SendRequest<'_, T>]) -> Result<()> {
        if sends.is_empty() {
            return Ok(());
        }
        let pd = unsafe { (*self.qp).pd };
        let head = SendRequest::link(sends, self.max_send_sge, self.max_inline_data, pd);

        let mut bad_wr: *mut ffi::ibv_send_wr = ptr::null_mut();
        let errno = unsafe { ffi::ibv_post_send(self.qp, head, &mut bad_wr) };
        if errno != 0 {
            Err(post_send_error(errno, sends, bad_wr))
        } else {
            Ok(())
        }
    }

    /// Begin a batch of send work requests on this queue pair's send queue.
    ///
    /// Each [`op`](SendBatch::op) on the returned [`SendBatch`] appends one request (a datagram
    /// batch starts each request at [`to`](SendBatch::to) instead, which also addresses it):
    /// chain [`signaled`](SendOp::signaled) to request a completion, then post with the opcode
    /// method (`send`, `write`, `read`, the atomics, ...; which of them exist depends on the
    /// transport — see [`Transport`]). [`submit`](SendBatch::submit) then rings the doorbell once
    /// for the whole batch; before that, the requests normally do not reach the device (the
    /// safety section lists the exceptions).
    ///
    /// Start batches only once the queue pair is in `RTS`: providers handle a batch below it
    /// differently (most fail it at `submit`), and after a reset hns also loses track of its send
    /// queue (see the safety section).
    ///
    /// # Safety
    ///
    /// Every memory region the batch references must stay valid until the device is done with it:
    /// until a work completion has been polled for its request, or for a later signaled request on
    /// the same send queue (an unsignaled request produces no completion of its own), or until the
    /// queue pair has been reset or destroyed. EFA is the exception to the middle rule: its send
    /// queues complete requests out of order (SRD delivers over several paths), so there a
    /// request's memory is free only once its own completion has been polled (every request is
    /// signaled there anyway: SRD queue pairs signal them all, and EFA refuses unsignaled UD
    /// sends; see [`SendOp::signaled`]).
    ///
    /// That holds from the moment a request is added to the batch, whatever becomes of the batch:
    /// also when [`submit`](SendBatch::submit) returns `Err`, and when the batch is dropped
    /// instead.
    ///
    /// - rxe hands the requests to the device before it reports a failure (below `RTS`, for one);
    /// - on mlx5, a request added while the send queue is full rewrites the last request posted
    ///   before it, so never have more requests outstanding than the queue's capacity;
    /// - hns devices in owner-doorbell mode may execute each request as soon as its opcode method
    ///   returns, before `submit` and even if the batch is dropped.
    ///
    /// A batch that only carries inline payloads, or none, references no memory: there is nothing
    /// to uphold for it beyond the capacity rule above.
    ///
    /// On hns, a reset releases the requests posted before it only if no batch is started while
    /// the queue pair is below `RTS` afterwards: such a batch fails, and rolls hns' send queue back
    /// to where the last batch before the reset began, so the next doorbell in `RTS` makes the
    /// device execute those earlier requests again. Bring a reset queue pair back to `RTS` before
    /// starting a batch on it.
    ///
    /// # Panics
    ///
    /// Panics on a queue pair from [`build_legacy`](QueuePairBuilder::build_legacy), which has no
    /// extended work-request interface.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # use ibverbs::{QueuePair, LocalMemorySlice, RemoteMemorySlice};
    /// # unsafe fn f(qp: &mut QueuePair, payload: &[LocalMemorySlice], dest: RemoteMemorySlice, note: &[LocalMemorySlice]) -> ibverbs::Result<()> {
    /// let mut batch = unsafe { qp.start_send() };
    /// batch.op().write(1, payload, dest);
    /// batch.op().signaled().send(2, note);
    /// batch.submit()
    /// # }
    /// ```
    #[inline]
    pub unsafe fn start_send(&mut self) -> SendBatch<'_, T> {
        self.open_batch()
    }

    /// Splits the queue pair into its send half and a shared reference for the receive side, so
    /// that one thread can build and submit send batches while others post receives
    /// ([`post_recv`](Self::post_recv) takes `&self`). mlx5, rxe, EFA, and hns lock the two
    /// queues separately, so neither side waits for the other, except that hns, once the queue
    /// pair is in the error state, takes the send queue's lock to post a receive. ionic is the
    /// other exception: an open send batch also holds its send completion queue's lock, so when
    /// one completion queue serves both queues, receives posted meanwhile wait for the batch to
    /// end. On either, the thread holding a batch must not post receives itself (see
    /// [`SendBatch`]).
    ///
    /// Both borrow the queue pair, which is usable again once they are dropped.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # use ibverbs::{LocalMemorySlice, QueuePair, RecvRequest};
    /// # fn f(qp: &mut QueuePair, inbox: &[LocalMemorySlice], outbox: &[LocalMemorySlice]) {
    /// let (mut sends, recvs) = qp.split();
    /// std::thread::scope(|s| {
    ///     s.spawn(move || unsafe { recvs.post_recv([RecvRequest::new(1, inbox)]) });
    ///     s.spawn(move || {
    ///         let mut batch = unsafe { sends.start_send() };
    ///         batch.op().signaled().send(2, outbox);
    ///         batch.submit()
    ///     });
    /// });
    /// # }
    /// ```
    pub fn split(&mut self) -> (SendQueue<'_, T>, &Self) {
        (SendQueue { qp: self }, self)
    }

    /// Opens a work-request block on the send queue (`wr_start`). Every caller holds the send
    /// queue exclusively (a `&mut` to the queue pair or to its [`SendQueue`]), which is what keeps
    /// at most one block open at a time.
    #[inline]
    fn open_batch(&self) -> SendBatch<'_, T> {
        let qpx = self.qp_ex;
        if qpx.is_null() {
            no_extended_send_interface();
        }
        unsafe { (*qpx).wr_start.unwrap()(qpx) };
        SendBatch {
            qpx,
            max_inline_data: self.max_inline_data,
            max_send_sge: self.max_send_sge,
            _qp: std::marker::PhantomData,
        }
    }
}

/// The send half of a [`QueuePair`], from [`QueuePair::split`].
///
/// It starts send batches the way [`QueuePair::start_send`] does, and keeps the same rule that at
/// most one is open at a time:
///
/// ```compile_fail,E0499
/// # fn two_batches(qp: &mut ibverbs::QueuePair) {
/// let (mut sends, _recvs) = qp.split();
/// let first = unsafe { sends.start_send() };
/// let second = unsafe { sends.start_send() }; // error: `sends` is already mutably borrowed by `first`
/// let _ = (first, second);
/// # }
/// ```
pub struct SendQueue<'qp, T: Transport> {
    qp: &'qp QueuePair<T>,
}

impl<T: Transport> SendQueue<'_, T> {
    /// Begin a batch of send work requests, as [`QueuePair::start_send`] does.
    ///
    /// # Safety
    ///
    /// As for [`QueuePair::start_send`].
    ///
    /// # Panics
    ///
    /// Panics on a queue pair from [`build_legacy`](QueuePairBuilder::build_legacy), as
    /// [`QueuePair::start_send`] does.
    #[inline]
    pub unsafe fn start_send(&mut self) -> SendBatch<'_, T> {
        self.qp.open_batch()
    }

    /// Posts a batch of send work requests, as [`QueuePair::post_send`] does.
    ///
    /// # Safety
    ///
    /// As for [`QueuePair::post_send`].
    ///
    /// # Panics
    ///
    /// As [`QueuePair::post_send`] does.
    ///
    /// # Errors
    ///
    /// As [`QueuePair::post_send`].
    pub unsafe fn post_send<'a>(
        &mut self,
        mut sends: impl AsMut<[SendRequest<'a, T>]>,
    ) -> Result<()> {
        unsafe { self.qp.post_send_list(sends.as_mut()) }
    }
}

/// The panic for a send batch on a queue pair from `build_legacy`, kept out of line so opening a
/// batch carries only the null test.
#[cold]
#[inline(never)]
fn no_extended_send_interface() -> ! {
    panic!(
        "this queue pair was created by build_legacy and has no extended work-request interface, \
         so it cannot start a send batch; post with post_send"
    )
}

impl<T: Transport> Drop for QueuePair<T> {
    fn drop(&mut self) {
        let keep_parents = || {
            keep(&self.pd);
            keep(&self._srq);
            keep(&self._send_cq);
            keep(&self._recv_cq);
        };
        // A flow rule that could not be destroyed still steers to the queue pair, which then
        // cannot be destroyed either.
        if !destroyed("ibv_destroy_flow", self.flows.destroy_all(), keep_parents) {
            return;
        }
        // ibv_destroy_qp() fails if the QP is attached to a multicast group (through `as_raw`).
        destroyed(
            "ibv_destroy_qp",
            unsafe { ffi::ibv_destroy_qp(self.qp) },
            keep_parents,
        );
    }
}

#[cfg(test)]
mod test_send_request {
    use super::*;
    use ffi::ibv_wr_opcode as O;

    /// Follow the list the way a provider does, from the head through each `next`.
    fn walk(mut wr: *mut ffi::ibv_send_wr) -> Vec<u64> {
        let mut ids = Vec::new();
        while !wr.is_null() {
            unsafe {
                ids.push((*wr).wr_id);
                wr = (*wr).next;
            }
        }
        ids
    }

    fn sges(lens: &[u32]) -> Vec<LocalMemorySlice> {
        lens.iter()
            .map(|&length| {
                LocalMemorySlice::from(ffi::ibv_sge {
                    addr: 0x1000,
                    length,
                    lkey: 7,
                })
            })
            .collect()
    }

    const REMOTE: RemoteMemorySlice = RemoteMemorySlice {
        addr: 0x2000,
        len: 8,
        rkey: 9,
    };

    #[test]
    fn requests_are_plain_data() {
        fn plain<T: Copy + Send + Sync>() {}
        plain::<SendRequest<'_, Rc>>();
        plain::<SendRequest<'_, Ud>>();
        plain::<SendRequest<'_, RawPacket>>();
    }

    #[test]
    fn a_raw_packet_request_is_a_send_of_one_frame() {
        let frame = sges(&[60]);
        let send = SendRequest::<RawPacket>::send(1, &frame)
            .signaled()
            .checksummed();
        assert_eq!(send.wr.opcode, O::IBV_WR_SEND);
        assert_eq!(send.wr.sg_list.cast_const(), frame.as_ptr().cast());
        let expected =
            ffi::ibv_send_flags::IBV_SEND_SIGNALED.0 | ffi::ibv_send_flags::IBV_SEND_IP_CSUM.0;
        assert_eq!(send.wr.send_flags, expected);

        let bytes = [0u8; 60];
        let data = [InlineSlice::new(&bytes)];
        let inline = SendRequest::<RawPacket>::send_inline(2, &data);
        assert_eq!(inline.wr.opcode, O::IBV_WR_SEND);
        assert_eq!(inline.wr.send_flags, ffi::ibv_send_flags::IBV_SEND_INLINE.0);
    }

    #[test]
    fn link_chains_the_requests_in_order() {
        let local = sges(&[4]);
        let mut sends = [
            SendRequest::<Rc>::send(1, &local),
            SendRequest::write(2, &local, REMOTE),
            SendRequest::read(3, &local, REMOTE),
        ];
        let head = SendRequest::link(&mut sends, 1, 0, ptr::null_mut());
        assert_eq!(walk(head), [1, 2, 3]);

        let mut one = [SendRequest::<Rc>::send(4, &local)];
        assert_eq!(
            walk(SendRequest::link(&mut one, 1, 0, ptr::null_mut())),
            [4]
        );
    }

    #[test]
    fn each_opcode_is_encoded() {
        let local = sges(&[8]);
        let send = SendRequest::<Rc>::send(1, &local);
        assert_eq!(send.wr.opcode, O::IBV_WR_SEND);
        assert_eq!(send.wr.num_sge, 1);
        assert_eq!(send.wr.sg_list.cast_const(), local.as_ptr().cast());
        assert_eq!(send.wr.send_flags, 0);

        let write = SendRequest::<Rc>::write(2, &local, REMOTE);
        assert_eq!(write.wr.opcode, O::IBV_WR_RDMA_WRITE);
        let rdma = unsafe { write.wr.wr.rdma };
        assert_eq!((rdma.remote_addr, rdma.rkey), (0x2000, 9));

        let read = SendRequest::<Rc>::read(3, &local, REMOTE);
        assert_eq!(read.wr.opcode, O::IBV_WR_RDMA_READ);
        let rdma = unsafe { read.wr.wr.rdma };
        assert_eq!((rdma.remote_addr, rdma.rkey), (0x2000, 9));

        let cas = SendRequest::<Rc>::atomic_cmp_swap(4, &local[0], REMOTE, 5, 6);
        assert_eq!(cas.wr.opcode, O::IBV_WR_ATOMIC_CMP_AND_SWP);
        let atomic = unsafe { cas.wr.wr.atomic };
        assert_eq!(
            (
                atomic.remote_addr,
                atomic.compare_add,
                atomic.swap,
                atomic.rkey
            ),
            (0x2000, 5, 6, 9)
        );
        assert_eq!(cas.wr.num_sge, 1);

        let faa = SendRequest::<Rc>::atomic_fetch_add(5, &local[0], REMOTE, 10);
        assert_eq!(faa.wr.opcode, O::IBV_WR_ATOMIC_FETCH_AND_ADD);
        let atomic = unsafe { faa.wr.wr.atomic };
        assert_eq!((atomic.compare_add, atomic.swap), (10, 0));
    }

    #[test]
    fn modifiers_set_their_flags() {
        let local = sges(&[4]);
        let flags = SendRequest::<Rc>::send(1, &local)
            .signaled()
            .solicited()
            .fenced()
            .wr
            .send_flags;
        let expected = ffi::ibv_send_flags::IBV_SEND_SIGNALED.0
            | ffi::ibv_send_flags::IBV_SEND_SOLICITED.0
            | ffi::ibv_send_flags::IBV_SEND_FENCE.0;
        assert_eq!(flags, expected);
    }

    #[test]
    fn imm_switches_send_and_write_and_is_big_endian() {
        let local = sges(&[4]);
        let send = SendRequest::<Rc>::send(1, &local).imm(0x0102_0304);
        assert_eq!(send.wr.opcode, O::IBV_WR_SEND_WITH_IMM);
        assert_eq!(
            unsafe { send.wr.__bindgen_anon_1.imm_data },
            0x0102_0304u32.to_be()
        );
        let write = SendRequest::<Rc>::write(2, &local, REMOTE).imm(7);
        assert_eq!(write.wr.opcode, O::IBV_WR_RDMA_WRITE_WITH_IMM);
        // A second `imm` replaces the value and keeps the opcode.
        let again = write.imm(8);
        assert_eq!(again.wr.opcode, O::IBV_WR_RDMA_WRITE_WITH_IMM);
        assert_eq!(unsafe { again.wr.__bindgen_anon_1.imm_data }, 8u32.to_be());
        // Ignored where the operation cannot carry one.
        let read = SendRequest::<Rc>::read(3, &local, REMOTE).imm(9);
        assert_eq!(read.wr.opcode, O::IBV_WR_RDMA_READ);
        assert_eq!(unsafe { read.wr.__bindgen_anon_1.imm_data }, 0);
    }

    #[test]
    fn empty_slices_pass_a_null_sg_list() {
        let none: &[LocalMemorySlice] = &[];
        let send = SendRequest::<Rc>::send(1, none);
        assert!(send.wr.sg_list.is_null());
        assert_eq!(send.wr.num_sge, 0);

        let no_bytes: &[InlineSlice<'_>] = &[];
        let inline = SendRequest::<Rc>::send_inline(2, no_bytes);
        assert!(inline.wr.sg_list.is_null());
        assert_eq!(inline.wr.num_sge, 0);
        assert_eq!(inline.wr.send_flags, ffi::ibv_send_flags::IBV_SEND_INLINE.0);

        assert_eq!(
            InlineSlice::new(&[]).sge.addr,
            (&raw const EMPTY_INLINE) as u64
        );
    }

    #[test]
    fn empty_inline_slice_points_at_a_readable_byte() {
        let slices = [InlineSlice::new(&[])];
        let req = SendRequest::<Rc>::send_inline(1, &slices);
        assert!(!req.wr.sg_list.is_null());
        assert_eq!(req.wr.num_sge, 1);
        // SAFETY: `req.wr.sg_list` points to `slices[0]`, and an empty `InlineSlice` must carry a
        // non-null, 1-byte-readable C object address so providers' `memcpy(dst, addr, 0)` calls
        // never see a null source pointer.
        let sge = unsafe { *req.wr.sg_list };
        assert_ne!(sge.addr, 0);
        assert_eq!(sge.addr, (&raw const EMPTY_INLINE) as u64);
        assert_eq!((sge.length, sge.lkey), (0, 0));
        assert_eq!(EMPTY_INLINE, 0);
    }

    #[test]
    fn inline_slices_point_at_the_callers_bytes() {
        let bytes = *b"ping";
        let data = [InlineSlice::new(&bytes)];
        assert_eq!(data[0].sge.addr, bytes.as_ptr() as u64);
        assert_eq!((data[0].sge.length, data[0].sge.lkey), (4, 0));
        let write = SendRequest::<Rc>::write_inline(1, &data, REMOTE);
        assert_eq!(write.wr.opcode, O::IBV_WR_RDMA_WRITE);
        assert_eq!(write.wr.sg_list.cast_const(), data.as_ptr().cast());
        assert_eq!(write.wr.send_flags, ffi::ibv_send_flags::IBV_SEND_INLINE.0);
    }

    #[test]
    #[should_panic(
        expected = "an atomic writes 8 bytes to its local buffer, which is 4 bytes long"
    )]
    fn atomic_local_buffer_must_be_8_bytes() {
        let local = sges(&[4]);
        let _ = SendRequest::<Rc>::atomic_fetch_add(1, &local[0], REMOTE, 1);
    }

    #[test]
    #[should_panic(expected = "2 scatter/gather entries exceed the queue pair's capacity of 1")]
    fn link_refuses_more_entries_than_the_capacity() {
        let local = sges(&[4, 4]);
        let mut sends = [SendRequest::<Rc>::send(1, &local)];
        SendRequest::link(&mut sends, 1, 0, ptr::null_mut());
    }

    #[test]
    #[should_panic(expected = "1 scatter/gather entries exceed the queue pair's capacity of 0")]
    fn link_counts_inline_slices_as_entries() {
        let data = [InlineSlice::new(b"ab")];
        let mut sends = [SendRequest::<Rc>::send_inline(1, &data)];
        SendRequest::link(&mut sends, 0, 64, ptr::null_mut());
    }

    #[test]
    #[should_panic(
        expected = "5 bytes of inline data exceed the queue pair's inline capacity of 4"
    )]
    fn link_refuses_more_inline_bytes_than_the_capacity() {
        let (a, b) = (*b"abc", *b"de");
        let data = [InlineSlice::new(&a), InlineSlice::new(&b)];
        let mut sends = [SendRequest::<Rc>::send_inline(1, &data)];
        SendRequest::link(&mut sends, 2, 4, ptr::null_mut());
    }

    #[test]
    fn a_failed_post_counts_the_requests_ahead_of_bad_wr() {
        let local = sges(&[4]);
        let mut sends = [
            SendRequest::<Rc>::send(1, &local),
            SendRequest::send(2, &local),
            SendRequest::send(3, &local),
        ];
        let head = SendRequest::link(&mut sends, 1, 0, ptr::null_mut());
        let posted = |bad_wr| match post_send_error(nix::libc::ENOMEM, &sends, bad_wr) {
            Error::PostSendBatch { posted, source } => {
                assert_eq!(source.raw_os_error(), Some(nix::libc::ENOMEM));
                posted
            }
            other => panic!("{other:?}"),
        };
        assert_eq!(posted(head), 0);
        assert_eq!(posted(unsafe { (*head).next }), 1);
        assert_eq!(posted(unsafe { (*(*head).next).next }), 2);
        // A provider that refuses the batch without naming a request (or rxe after a failed
        // doorbell) posted none that the count can show.
        assert_eq!(posted(ptr::null()), 0);
        // Not even an unsupported errno loses the count.
        assert!(matches!(
            post_send_error(nix::libc::EOPNOTSUPP, &sends, head),
            Error::PostSendBatch { posted: 0, .. }
        ));
    }
}

#[cfg(test)]
mod test_recv_link {
    use super::*;

    /// Follow the list the way a provider does, from the head through each `next`.
    fn walk(mut wr: *mut ffi::ibv_recv_wr) -> Vec<u64> {
        let mut ids = Vec::new();
        while !wr.is_null() {
            unsafe {
                ids.push((*wr).wr_id);
                wr = (*wr).next;
            }
        }
        ids
    }

    #[test]
    fn link_chains_the_requests_in_order() {
        let sges = [LocalMemorySlice::default()];
        let mut recvs = [
            RecvRequest::new(1, &sges),
            RecvRequest::new(2, &sges),
            RecvRequest::new(3, &sges),
        ];
        assert_eq!(walk(RecvRequest::link(&mut recvs)), [1, 2, 3]);

        let mut one = [RecvRequest::new(4, &sges)];
        assert_eq!(walk(RecvRequest::link(&mut one)), [4]);
    }

    #[test]
    fn a_failed_post_counts_the_requests_ahead_of_bad_wr() {
        let sges = [LocalMemorySlice::default()];
        let mut recvs = [
            RecvRequest::new(1, &sges),
            RecvRequest::new(2, &sges),
            RecvRequest::new(3, &sges),
        ];
        let head = RecvRequest::link(&mut recvs);
        let posted = |bad_wr| match post_recv_error(nix::libc::ENOMEM, &recvs, bad_wr, false) {
            Error::PostReceive { posted, source } => {
                assert_eq!(source.raw_os_error(), Some(nix::libc::ENOMEM));
                posted
            }
            other => panic!("{other:?}"),
        };
        assert_eq!(posted(head), 0);
        assert_eq!(posted(unsafe { (*head).next }), 1);
        assert_eq!(posted(unsafe { (*(*head).next).next }), 2);
        // A provider that refuses the batch up front without naming a request posted none.
        assert_eq!(posted(ptr::null()), 0);
        // Not even an unsupported errno loses the count.
        assert!(matches!(
            post_recv_error(nix::libc::EOPNOTSUPP, &recvs, head, false),
            Error::PostReceive { posted: 0, .. }
        ));
    }

    #[test]
    fn a_failed_post_takes_ionics_negated_errno_and_names_an_srq_attachment() {
        let sges = [LocalMemorySlice::default()];
        let mut recvs = [RecvRequest::new(1, &sges)];
        let head = RecvRequest::link(&mut recvs);
        // ionic returns its errnos negated (6173038).
        match post_recv_error(-nix::libc::EAGAIN, &recvs, head, false) {
            Error::PostReceive { posted: 0, source } => {
                assert_eq!(source.raw_os_error(), Some(nix::libc::EAGAIN));
            }
            other => panic!("{other:?}"),
        }
        // A queue pair on a shared receive queue is named, whatever its provider reports (67d61aa).
        match post_recv_error(nix::libc::ENOMEM, &recvs, head, true) {
            Error::PostReceive { posted: 0, source } => {
                assert_eq!(source.kind(), io::ErrorKind::InvalidInput);
                assert_eq!(source.raw_os_error(), None);
            }
            other => panic!("{other:?}"),
        }
    }

    #[repr(C)]
    struct SpyQpEx {
        qp_ex: ffi::ibv_qp_ex,
        last_sge_ptr: *const ffi::ibv_sge,
        last_sge_len: usize,
        last_inline_ptr: *mut c_void,
        last_inline_len: usize,
        last_inline_list_ptr: *const ffi::ibv_data_buf,
        last_inline_list_len: usize,
    }

    impl SpyQpEx {
        fn new() -> Self {
            unsafe extern "C" fn on_send(_qpx: *mut ffi::ibv_qp_ex) {}
            unsafe extern "C" fn on_abort(_qpx: *mut ffi::ibv_qp_ex) {}
            unsafe extern "C" fn on_sge_list(
                qpx: *mut ffi::ibv_qp_ex,
                num_sge: usize,
                sg_list: *const ffi::ibv_sge,
            ) {
                let spy = unsafe { &mut *qpx.cast::<SpyQpEx>() };
                spy.last_sge_len = num_sge;
                spy.last_sge_ptr = sg_list;
            }
            unsafe extern "C" fn on_inline_data(
                qpx: *mut ffi::ibv_qp_ex,
                addr: *mut c_void,
                length: usize,
            ) {
                let spy = unsafe { &mut *qpx.cast::<SpyQpEx>() };
                spy.last_inline_ptr = addr;
                spy.last_inline_len = length;
            }
            unsafe extern "C" fn on_inline_data_list(
                qpx: *mut ffi::ibv_qp_ex,
                num_buf: usize,
                buf_list: *const ffi::ibv_data_buf,
            ) {
                let spy = unsafe { &mut *qpx.cast::<SpyQpEx>() };
                spy.last_inline_list_len = num_buf;
                spy.last_inline_list_ptr = buf_list;
            }

            Self {
                qp_ex: ffi::ibv_qp_ex {
                    wr_send: Some(on_send),
                    wr_abort: Some(on_abort),
                    wr_set_sge_list: Some(on_sge_list),
                    wr_set_inline_data: Some(on_inline_data),
                    wr_set_inline_data_list: Some(on_inline_data_list),
                    ..Default::default()
                },
                last_sge_ptr: ptr::NonNull::dangling().as_ptr(),
                last_sge_len: usize::MAX,
                last_inline_ptr: ptr::NonNull::<u8>::dangling().as_ptr().cast(),
                last_inline_len: usize::MAX,
                last_inline_list_ptr: ptr::NonNull::dangling().as_ptr(),
                last_inline_list_len: usize::MAX,
            }
        }
    }

    /// A batch open on `spy`, as `start_send` hands one out, posting through its readers. Built
    /// from a raw pointer, so the test can read the spy while the batch is open.
    fn spy_batch(spy: *mut SpyQpEx) -> SendBatch<'static, Rc> {
        SendBatch {
            qpx: spy.cast::<ffi::ibv_qp_ex>(),
            max_inline_data: 64,
            max_send_sge: 1,
            _qp: std::marker::PhantomData,
        }
    }

    // Building a receive work request with an empty SGE slice sets `sg_list` to null rather than
    // `NonNull::dangling()`.
    #[test]
    fn recv_request_with_empty_slice_sets_null_sg_list() {
        let empty: &[LocalMemorySlice] = &[];
        let recv = RecvRequest::new(7, empty);
        assert!(recv.wr.sg_list.is_null());
        assert_eq!(recv.wr.num_sge, 0);
        assert_eq!(recv.wr.wr_id, 7);
    }

    // Building a receive work request with a non-empty SGE slice preserves the slice pointer and
    // element count.
    #[test]
    fn recv_request_with_non_empty_slice_preserves_sge_pointer() {
        let non_empty = [LocalMemorySlice::default()];
        let recv_with_sge = RecvRequest::new(8, &non_empty);
        assert_eq!(
            recv_with_sge.wr.sg_list as *const ffi::ibv_sge,
            non_empty.as_ptr() as *const ffi::ibv_sge
        );
        assert_eq!(recv_with_sge.wr.num_sge, 1);
    }

    // Posting a send operation with an empty SGE slice passes a null pointer and zero count to
    // `wr_set_sge_list` rather than `NonNull::dangling()`.
    #[test]
    fn send_op_with_empty_sge_slice_passes_null_pointer_to_provider() {
        let mut spy = SpyQpEx::new();
        let mut batch = spy_batch(&raw mut spy);

        let empty_sges: &[LocalMemorySlice] = &[];
        batch.op().send(1, empty_sges);
        assert_eq!(spy.last_sge_len, 0);
        assert!(spy.last_sge_ptr.is_null());
    }

    // Posting a send operation with an empty inline byte slice passes a null pointer and zero
    // length to `wr_set_inline_data` rather than `NonNull::dangling()`.
    #[test]
    fn send_op_with_empty_inline_slice_passes_null_pointer_to_provider() {
        let mut spy = SpyQpEx::new();
        let mut batch = spy_batch(&raw mut spy);

        batch.op().send(2, Payload::Inline(&[]));
        assert_eq!(spy.last_inline_len, 0);
        assert!(spy.last_inline_ptr.is_null());
    }

    // Posting a send operation with an empty `IoSlice` list passes a null pointer and zero count
    // to `wr_set_inline_data_list` rather than `NonNull::dangling()`.
    #[test]
    fn send_op_with_empty_inline_list_passes_null_pointer_to_provider() {
        let mut spy = SpyQpEx::new();
        let mut batch = spy_batch(&raw mut spy);

        let empty_iov: &[io::IoSlice<'_>] = &[];
        batch.op().send(3, Payload::InlineList(empty_iov));
        assert_eq!(spy.last_inline_list_len, 0);
        assert!(spy.last_inline_list_ptr.is_null());
    }

    // A raw packet batch begins its requests at `op`, as a connected one does, and `checksummed`
    // sets the flag before the opcode builder runs, which is where the provider reads it.
    #[test]
    fn raw_packet_send_op_posts_a_checksummed_frame() {
        let mut spy = SpyQpEx::new();
        let mut batch = SendBatch::<RawPacket> {
            qpx: (&raw mut spy).cast::<ffi::ibv_qp_ex>(),
            max_inline_data: 64,
            max_send_sge: 1,
            _qp: std::marker::PhantomData,
        };

        let frame = [0u8; 60];
        batch
            .op()
            .signaled()
            .checksummed()
            .send(9, Payload::Inline(&frame));
        assert_eq!(spy.qp_ex.wr_id, 9);
        let expected = ffi::ibv_send_flags::IBV_SEND_SIGNALED.0
            | ffi::ibv_send_flags::IBV_SEND_IP_CSUM.0
            | ffi::ibv_send_flags::IBV_SEND_INLINE.0;
        assert_eq!(spy.qp_ex.wr_flags, expected);
        assert_eq!(spy.last_inline_ptr.cast_const(), frame.as_ptr().cast());
        assert_eq!(spy.last_inline_len, 60);
    }
}

#[cfg(test)]
mod test_default_send_ops {
    use super::*;
    use ffi::ibv_qp_type as T;

    /// A reliable connection defaults to the atomics only where the device executes them; the
    /// other operations, and the other transports, do not depend on it.
    #[test]
    fn atomics_follow_the_device() {
        let atomics = SendOps::ATOMIC_CMP_AND_SWP | SendOps::ATOMIC_FETCH_AND_ADD;
        let with = default_send_ops(T::IBV_QPT_RC, true);
        let without = default_send_ops(T::IBV_QPT_RC, false);
        assert!(with.contains(atomics));
        assert_eq!(without & atomics, SendOps::empty());
        assert_eq!(without | atomics, with);
        assert!(without.contains(SendOps::RDMA_READ | SendOps::RDMA_WRITE | SendOps::SEND));
        for qp_type in [T::IBV_QPT_UC, T::IBV_QPT_UD] {
            assert_eq!(
                default_send_ops(qp_type, true),
                default_send_ops(qp_type, false)
            );
            assert_eq!(default_send_ops(qp_type, true) & atomics, SendOps::empty());
        }
    }

    /// A raw packet queue pair sends frames and nothing else: mlx5 refuses to create one that
    /// asks for another operation, an immediate included.
    #[test]
    fn raw_packet_has_send_alone() {
        for atomics in [false, true] {
            assert_eq!(
                default_send_ops(T::IBV_QPT_RAW_PACKET, atomics),
                SendOps::SEND
            );
        }
    }
}

#[cfg(test)]
mod test_conversions {
    use super::*;

    #[test]
    fn split_halves_cross_threads() {
        fn send<T: Send>() {}
        fn sync<T: Sync>() {}
        send::<SendQueue<'static, Rc>>();
        send::<&'static QueuePair<Rc>>();
        sync::<QueuePair<Rc>>();
    }

    #[test]
    fn queue_pair_state_roundtrip() {
        for (wrapper, raw) in [
            (QueuePairState::Reset, ffi::ibv_qp_state::IBV_QPS_RESET),
            (
                QueuePairState::ReadyToReceive,
                ffi::ibv_qp_state::IBV_QPS_RTR,
            ),
            (QueuePairState::ReadyToSend, ffi::ibv_qp_state::IBV_QPS_RTS),
            (QueuePairState::Unknown, ffi::ibv_qp_state::IBV_QPS_UNKNOWN),
        ] {
            assert_eq!(QueuePairState::from(raw), wrapper);
            assert_eq!(ffi::ibv_qp_state::from(wrapper), raw);
        }
        assert_eq!(QueuePairState::ReadyToSend.to_string(), "RTS");
    }

    #[test]
    fn attribute_setters_record_their_mask_bit() {
        let mut attr = QueuePairAttribute::new();
        attr.set_state(QueuePairState::Init)
            .set_port(1)
            .set_access_flags(AccessFlags::LOCAL_WRITE);
        assert!(attr.mask().contains(
            QueuePairAttributeMask::STATE
                | QueuePairAttributeMask::PORT
                | QueuePairAttributeMask::ACCESS_FLAGS
        ));
        assert_eq!(attr.state(), QueuePairState::Init);
        assert_eq!(attr.access_flags(), AccessFlags::LOCAL_WRITE);
    }

    #[test]
    fn sequence_and_queue_pair_number_setters_refuse_more_than_24_bits() {
        let mut attr = QueuePairAttribute::new();
        attr.set_sq_psn(0xFF_FFFF)
            .set_rq_psn(0xFF_FFFF)
            .set_dest_qp_num(0xFF_FFFF);
        for set in [
            QueuePairAttribute::set_sq_psn,
            QueuePairAttribute::set_rq_psn,
            QueuePairAttribute::set_dest_qp_num,
        ] {
            let wide = std::panic::catch_unwind(|| {
                set(&mut QueuePairAttribute::new(), 0x100_0000);
            });
            assert!(wide.is_err());
        }
    }
}

#[cfg(test)]
mod test_timers {
    use super::*;

    #[test]
    fn ack_timeout_exact_step_is_itself() {
        // 4.096 µs × 2^4 = 65.536 µs.
        let d = Duration::from_nanos(4096 << 4);
        assert_eq!(AckTimeout::at_least(d), AckTimeout::from_exponent(4));
        assert_eq!(AckTimeout::at_least(d).duration(), Some(d));
    }

    #[test]
    fn ack_timeout_rounds_up_between_steps() {
        // One nanosecond above a step lands on the next one.
        let step4 = Duration::from_nanos(4096 << 4);
        assert_eq!(
            AckTimeout::at_least(step4 + Duration::from_nanos(1)),
            AckTimeout::from_exponent(5)
        );
        // 9 µs is between 8.192 µs (n=1) and 16.384 µs (n=2).
        assert_eq!(
            AckTimeout::at_least(Duration::from_micros(9)),
            AckTimeout::from_exponent(2)
        );
    }

    #[test]
    fn ack_timeout_clamps_both_ends() {
        // Below the smallest step: rounds up to it, never to INFINITE.
        assert_eq!(
            AckTimeout::at_least(Duration::ZERO),
            AckTimeout::from_exponent(1)
        );
        assert_eq!(
            AckTimeout::at_least(Duration::from_nanos(1)),
            AckTimeout::from_exponent(1)
        );
        // Beyond the largest step (4.096 µs × 2^31 ≈ 8796 s): clamps to it.
        assert_eq!(
            AckTimeout::at_least(Duration::from_secs(100_000)),
            AckTimeout::from_exponent(31)
        );
    }

    #[test]
    fn ack_timeout_infinite_roundtrip() {
        assert_eq!(AckTimeout::INFINITE, AckTimeout::from_exponent(0));
        assert_eq!(AckTimeout::INFINITE.exponent(), 0);
        assert_eq!(AckTimeout::INFINITE.duration(), None);
        assert_eq!(AckTimeout::INFINITE.to_string(), "infinite");
    }

    #[test]
    fn ack_timeout_exponent_roundtrip() {
        for n in 0..=31 {
            assert_eq!(AckTimeout::from_exponent(n).exponent(), n);
        }
        // Every finite timeout maps back to itself through its duration.
        for n in 1..=31 {
            let timeout = AckTimeout::from_exponent(n);
            assert_eq!(AckTimeout::at_least(timeout.duration().unwrap()), timeout);
        }
        assert_eq!(AckTimeout::from_exponent(4).to_string(), "65.536µs");
    }

    #[test]
    #[should_panic(expected = "5 bits")]
    fn ack_timeout_exponent_out_of_range_panics() {
        let _ = AckTimeout::from_exponent(32);
    }

    #[test]
    fn rnr_timer_exact_delay_is_itself() {
        // 2.56 ms, the default.
        let d = Duration::from_micros(2_560);
        assert_eq!(RnrTimer::at_least(d), RnrTimer::from_encoding(16));
        assert_eq!(RnrTimer::at_least(d).duration(), d);
    }

    #[test]
    fn rnr_timer_rounds_up_between_delays() {
        // Between 2.56 ms (16) and 3.84 ms (17).
        assert_eq!(
            RnrTimer::at_least(Duration::from_micros(2_561)),
            RnrTimer::from_encoding(17)
        );
        // Between 0.04 ms (4) and 0.06 ms (5).
        assert_eq!(
            RnrTimer::at_least(Duration::from_micros(41)),
            RnrTimer::from_encoding(5)
        );
    }

    #[test]
    fn rnr_timer_clamps_both_ends() {
        assert_eq!(
            RnrTimer::at_least(Duration::ZERO),
            RnrTimer::from_encoding(1)
        );
        assert_eq!(
            RnrTimer::at_least(Duration::from_secs(10)),
            RnrTimer::from_encoding(0)
        );
    }

    #[test]
    fn rnr_timer_encoding_zero_is_the_largest_delay() {
        // The non-monotonic oddity: 0 encodes 655.36 ms, above 491.52 ms at encoding 31.
        assert_eq!(
            RnrTimer::from_encoding(0).duration(),
            Duration::from_micros(655_360)
        );
        assert_eq!(
            RnrTimer::from_encoding(31).duration(),
            Duration::from_micros(491_520)
        );
        // A duration just above encoding 31's delay resolves to the encoding 0.
        assert_eq!(
            RnrTimer::at_least(Duration::from_micros(491_521)),
            RnrTimer::from_encoding(0)
        );
        assert_eq!(RnrTimer::from_encoding(0).to_string(), "655.36ms");
    }

    #[test]
    fn rnr_timer_encoding_roundtrip() {
        for v in 0..=31 {
            let timer = RnrTimer::from_encoding(v);
            assert_eq!(timer.encoding(), v);
            // Every delay maps back to its own encoding through its duration.
            assert_eq!(RnrTimer::at_least(timer.duration()), timer);
        }
        assert_eq!(RnrTimer::from_encoding(16).to_string(), "2.56ms");
    }

    /// The 32 delays without the table: in units of 10 µs, the encodings from 2 on alternate
    /// between 2 and 3 times a power of two, 1 is the unit, and 0 continues the series past 31
    /// (the names of Linux's `enum ib_rnr_timeout` spell out the same values).
    #[test]
    fn rnr_timer_delays_follow_the_specification() {
        for v in 0..=31u8 {
            let units = match v {
                0 => 2 << 15,
                1 => 1,
                v => (2 + u64::from(v & 1)) << (v / 2 - 1),
            };
            assert_eq!(
                RnrTimer::from_encoding(v).duration(),
                Duration::from_micros(10 * units),
                "encoding {v}"
            );
        }
    }

    #[test]
    #[should_panic(expected = "5 bits")]
    fn rnr_timer_encoding_out_of_range_panics() {
        let _ = RnrTimer::from_encoding(32);
    }
}

/// The kernel's `qp_state_table` and `ib_modify_qp_is_ok` (drivers/infiniband/core/verbs.c),
/// transcribed cell by cell, against `qp_transition_masks` for every type the crate diagnoses.
#[cfg(test)]
mod test_kernel_table {
    use super::*;
    use ffi::ibv_qp_attr_mask as M;
    use ffi::ibv_qp_state as S;
    use ffi::ibv_qp_type as T;

    const STATE: u32 = M::IBV_QP_STATE.0;
    const CUR: u32 = M::IBV_QP_CUR_STATE.0;
    const NOTIFY: u32 = M::IBV_QP_EN_SQD_ASYNC_NOTIFY.0;
    const ACCESS: u32 = M::IBV_QP_ACCESS_FLAGS.0;
    const PKEY: u32 = M::IBV_QP_PKEY_INDEX.0;
    const PORT: u32 = M::IBV_QP_PORT.0;
    const QKEY: u32 = M::IBV_QP_QKEY.0;
    const AV: u32 = M::IBV_QP_AV.0;
    const MTU: u32 = M::IBV_QP_PATH_MTU.0;
    const TIMEOUT: u32 = M::IBV_QP_TIMEOUT.0;
    const RETRY: u32 = M::IBV_QP_RETRY_CNT.0;
    const RNR_RETRY: u32 = M::IBV_QP_RNR_RETRY.0;
    const RQ_PSN: u32 = M::IBV_QP_RQ_PSN.0;
    const MAX_RD: u32 = M::IBV_QP_MAX_QP_RD_ATOMIC.0;
    const ALT: u32 = M::IBV_QP_ALT_PATH.0;
    const MIN_RNR: u32 = M::IBV_QP_MIN_RNR_TIMER.0;
    const SQ_PSN: u32 = M::IBV_QP_SQ_PSN.0;
    const MAX_DEST: u32 = M::IBV_QP_MAX_DEST_RD_ATOMIC.0;
    const MIG: u32 = M::IBV_QP_PATH_MIG_STATE.0;
    const DEST_QPN: u32 = M::IBV_QP_DEST_QPN.0;
    const RATE: u32 = M::IBV_QP_RATE_LIMIT.0;

    const STATES: [S; 7] = [
        S::IBV_QPS_RESET,
        S::IBV_QPS_INIT,
        S::IBV_QPS_RTR,
        S::IBV_QPS_RTS,
        S::IBV_QPS_SQD,
        S::IBV_QPS_SQE,
        S::IBV_QPS_ERR,
    ];

    /// (valid, req, opt) of the kernel cell for `ty` (UD, UC, RC, RAW_PACKET only).
    fn kernel_cell(cur: S, next: S, ty: T) -> (bool, u32, u32) {
        let pick = |ud: u32, uc: u32, rc: u32, raw: u32| match ty {
            T::IBV_QPT_UD => ud,
            T::IBV_QPT_UC => uc,
            T::IBV_QPT_RC => rc,
            T::IBV_QPT_RAW_PACKET => raw,
            _ => unreachable!(),
        };
        let none = (true, 0, 0);
        match (cur, next) {
            (S::IBV_QPS_RESET, S::IBV_QPS_RESET) => none,
            (S::IBV_QPS_RESET, S::IBV_QPS_INIT) => (
                true,
                pick(
                    PKEY | PORT | QKEY,
                    PKEY | PORT | ACCESS,
                    PKEY | PORT | ACCESS,
                    PORT,
                ),
                0,
            ),
            (S::IBV_QPS_INIT, S::IBV_QPS_RESET) | (S::IBV_QPS_INIT, S::IBV_QPS_ERR) => none,
            (S::IBV_QPS_INIT, S::IBV_QPS_INIT) => (
                true,
                0,
                pick(
                    PKEY | PORT | QKEY,
                    PKEY | PORT | ACCESS,
                    PKEY | PORT | ACCESS,
                    0,
                ),
            ),
            (S::IBV_QPS_INIT, S::IBV_QPS_RTR) => (
                true,
                pick(
                    0,
                    AV | MTU | DEST_QPN | RQ_PSN,
                    AV | MTU | DEST_QPN | RQ_PSN | MAX_DEST | MIN_RNR,
                    0,
                ),
                pick(PKEY | QKEY, ALT | ACCESS | PKEY, ALT | ACCESS | PKEY, 0),
            ),
            (S::IBV_QPS_RTR, S::IBV_QPS_RESET) | (S::IBV_QPS_RTR, S::IBV_QPS_ERR) => none,
            (S::IBV_QPS_RTR, S::IBV_QPS_RTS) => (
                true,
                pick(
                    SQ_PSN,
                    SQ_PSN,
                    TIMEOUT | RETRY | RNR_RETRY | SQ_PSN | MAX_RD,
                    0,
                ),
                pick(
                    CUR | QKEY,
                    CUR | ALT | ACCESS | MIG,
                    CUR | ALT | ACCESS | MIN_RNR | MIG,
                    0,
                ),
            ),
            (S::IBV_QPS_RTS, S::IBV_QPS_RESET) | (S::IBV_QPS_RTS, S::IBV_QPS_ERR) => none,
            (S::IBV_QPS_RTS, S::IBV_QPS_RTS) => (
                true,
                0,
                pick(
                    CUR | QKEY,
                    CUR | ACCESS | ALT | MIG,
                    CUR | ACCESS | ALT | MIG | MIN_RNR,
                    0,
                ),
            ),
            (S::IBV_QPS_RTS, S::IBV_QPS_SQD) => (true, 0, pick(NOTIFY, NOTIFY, NOTIFY, 0)),
            (S::IBV_QPS_SQD, S::IBV_QPS_RESET) | (S::IBV_QPS_SQD, S::IBV_QPS_ERR) => none,
            (S::IBV_QPS_SQD, S::IBV_QPS_RTS) => (
                true,
                0,
                pick(
                    CUR | QKEY,
                    CUR | ALT | ACCESS | MIG,
                    CUR | ALT | ACCESS | MIN_RNR | MIG,
                    0,
                ),
            ),
            (S::IBV_QPS_SQD, S::IBV_QPS_SQD) => (
                true,
                0,
                pick(
                    PKEY | QKEY,
                    AV | ALT | ACCESS | PKEY | MIG,
                    PORT | AV
                        | TIMEOUT
                        | RETRY
                        | RNR_RETRY
                        | MAX_RD
                        | MAX_DEST
                        | ALT
                        | ACCESS
                        | PKEY
                        | MIN_RNR
                        | MIG,
                    0,
                ),
            ),
            (S::IBV_QPS_SQE, S::IBV_QPS_RESET) | (S::IBV_QPS_SQE, S::IBV_QPS_ERR) => none,
            (S::IBV_QPS_SQE, S::IBV_QPS_RTS) => (true, 0, pick(CUR | QKEY, CUR | ACCESS, 0, 0)),
            (S::IBV_QPS_ERR, S::IBV_QPS_RESET) | (S::IBV_QPS_ERR, S::IBV_QPS_ERR) => none,
            _ => (false, 0, 0),
        }
    }

    /// The set of masks the kernel accepts for `cur -> next`, as (bits that must be set, bits that
    /// may be set), folding in ib_modify_qp_is_ok's CUR_STATE rule and the fact that a mask
    /// without STATE means "stay in `cur`" (so a real transition always carries STATE).
    fn kernel(ty: T, cur: S, next: S) -> Option<(u32, u32)> {
        let (valid, req, opt) = kernel_cell(cur, next, ty);
        if !valid {
            return None;
        }
        let mut must = req;
        if next != cur {
            must |= STATE;
        }
        let mut may = req | opt | STATE | RATE;
        if !matches!(
            cur,
            S::IBV_QPS_RTR | S::IBV_QPS_RTS | S::IBV_QPS_SQD | S::IBV_QPS_SQE
        ) {
            may &= !CUR;
        }
        Some((must, may))
    }

    #[test]
    fn every_cell_against_the_kernel() {
        let mut diffs = Vec::new();
        for ty in [
            T::IBV_QPT_RC,
            T::IBV_QPT_UC,
            T::IBV_QPT_UD,
            T::IBV_QPT_RAW_PACKET,
        ] {
            for cur in STATES {
                for next in STATES {
                    let k = kernel(ty, cur, next);
                    let c = qp_transition_masks(ty, cur, next).map(|(r, o)| (r, r | o));
                    if k != c {
                        let show = |m: Option<(u32, u32)>| match m {
                            None => "invalid".to_string(),
                            Some((must, may)) => format!(
                                "must {:?} may-also {:?}",
                                QueuePairAttributeMask(must),
                                QueuePairAttributeMask(may & !must)
                            ),
                        };
                        diffs.push(format!(
                            "{ty:?} {cur:?}->{next:?}: kernel {} / crate {}",
                            show(k),
                            show(c)
                        ));
                    }
                }
            }
        }
        assert!(diffs.is_empty(), "{}", diffs.join("\n"));
    }

    /// What a raw packet queue pair's `activate` applies is what the kernel takes at each step:
    /// the port at `INIT`, and nothing but the state after it.
    #[test]
    fn raw_packet_bring_up_against_the_kernel() {
        let BringUp { init, rtr, rts } = BringUp::defaults(T::IBV_QPT_RAW_PACKET, 2);
        assert_eq!(init.port(), 2);
        for (attr, cur, next) in [
            (init, S::IBV_QPS_RESET, S::IBV_QPS_INIT),
            (rtr, S::IBV_QPS_INIT, S::IBV_QPS_RTR),
            (rts, S::IBV_QPS_RTR, S::IBV_QPS_RTS),
        ] {
            let (must, may) = kernel(T::IBV_QPT_RAW_PACKET, cur, next).unwrap();
            let mask = attr.mask.0;
            assert_eq!(attr.attr.qp_state, next);
            assert_eq!((mask & must, mask & !may), (must, 0), "{cur:?}->{next:?}");
        }
        // The transports with a partition key and sequence numbers still name theirs.
        let BringUp { init, rts, .. } = BringUp::defaults(T::IBV_QPT_UD, 1);
        assert_eq!((init.mask.0 & PKEY, rts.mask.0 & SQ_PSN), (PKEY, SQ_PSN));
    }
}
