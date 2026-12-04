//! A safe Rust API for RDMA (`libibverbs`).
//!
//! RDMA "verbs" let userspace perform high-throughput, low-latency network operations directly
//! against the network adapter (zero copies on the data path and no kernel involvement) over
//! InfiniBand and RoCE. This crate wraps both the control path (creating,
//! querying, and tearing down resources such as protection domains, completion queues, queue
//! pairs, and memory regions) and the data path (posting work requests and reaping completions) in
//! safe Rust types whose lifetimes and aliasing rules encode the verbs contracts, while keeping
//! escape hatches (`as_raw` on every wrapper, and the re-exported [`ffi`] bindings) for anything
//! it does not yet cover.
//!
//! # Quick start
//!
//! The path to a working connection is always the same: open a device [`Context`], allocate a
//! [`ProtectionDomain`] and a [`CompletionQueue`], build a [`QueuePair`], exchange
//! [`QueuePairEndpoint`]s with the peer, and connect with [`PreparedQueuePair::handshake`]. Then
//! register memory, post work requests, and poll for their completions:
//!
//! ```no_run
//! # fn main() -> ibverbs::Result<()> {
//! let ctx = ibverbs::devices()?
//!     .iter()
//!     .next()
//!     .expect("no rdma device available")
//!     .open()?;
//!
//! let cq = ctx.create_cq(16).build()?;
//! let pd = ctx.alloc_pd()?;
//!
//! // On RoCE, routing needs a GID; take the port's routable entry (its IPv4 RoCE v2 one, when
//! // there is one).
//! let gid = ctx.routable_gid(1)?.expect("no GID on port 1");
//! let prepared = pd
//!     .create_qp::<ibverbs::transport::Rc>(&cq, &cq, 1)
//!     .set_gid_index(gid.gid_index)
//!     .build()?;
//!
//! // Exchange endpoints with the peer out of band (`QueuePairEndpoint::to_bytes` is the wire
//! // format), or let the `rdmacm` feature's connection manager negotiate the connection over IP.
//! // This example self-connects the queue pair, so the "exchange" is with itself.
//! let endpoint = prepared.endpoint()?;
//! let mut qp = prepared.handshake(endpoint)?;
//!
//! // Register memory with the device and post work requests: a receive, and a send that loops
//! // back into it.
//! let mut recv = pd.allocate(4096, ibverbs::AccessFlags::PERMISSIVE)?;
//! let mut send = pd.allocate(4096, ibverbs::AccessFlags::PERMISSIVE)?;
//! send.bytes_mut()[..5].copy_from_slice(b"hello");
//! unsafe { qp.post_recv([ibverbs::RecvRequest::new(/* wr_id */ 1, &[recv.slice(..)])]) }?;
//! let mut batch = unsafe { qp.start_send() };
//! batch.op().signaled().send(/* wr_id */ 2, &[send.slice(..5)]);
//! batch.submit()?;
//!
//! // Poll the completion queue until both work requests have completed.
//! let mut pending = 2;
//! while pending > 0 {
//!     let mut completions = cq.poll()?;
//!     while let Some(wc) = completions.next() {
//!         wc.ok().expect("work request failed");
//!         pending -= 1;
//!     }
//! }
//! assert_eq!(&recv.bytes_mut()[..5], b"hello");
//! # Ok(())
//! # }
//! ```
//!
//! Runnable programs live in the [`examples/` directory][examples] — a loopback transfer, an
//! event-driven loop over a shared completion channel, an `ibv_devinfo`-style device dump,
//! doorbell batching, the `rdmacm` connection manager, EFA SRD queue pairs, and raw Ethernet
//! frames. You can run all of them except the EFA and raw packet examples (and this crate's test
//! suite) without RDMA hardware on any modern Linux kernel using [SoftRoCE][soft]:
//! `rdma link add rxe0 type rxe netdev <netdev>`, with SoftRoCE's provider library from rdma-core
//! 63.1 or newer (see the README).
//!
//! You do not have to poll: completion channels ([`Context::create_comp_channel`]) deliver
//! completion notifications on a file descriptor to block on ([`CompletionChannel::wait_event`]) or hand
//! to an `epoll`/`tokio` reactor, and the device's out-of-band reports — port state changes,
//! queue-pair errors, SRQ low-watermark warnings — arrive the same two ways through the
//! asynchronous-event API ([`Context::wait_async_event`], or [`Context::async_fd`] plus
//! [`Context::poll_async_event`] from a reactor).
//!
//! # Cargo features
//!
//! - `rdmacm`: the `rdmacm` module, wrapping the `librdmacm` connection manager: connection setup
//!   over IP addresses, blocking or event-loop driven, instead of an out-of-band endpoint
//!   exchange. Links `librdmacm`, and needs the kernel's `rdma_ucm` module loaded.
//! - `efa`: SRD queue pairs on AWS Elastic Fabric Adapter, via the `transport::Srd` marker
//!   (`ProtectionDomain::create_qp::<transport::Srd>`). Links `libefa`.
//! - `mlx5`: mlx5 Data Direct DMA-BUF registration
//!   (`ProtectionDomain::register_dmabuf_data_direct`) and its device query
//!   (`Context::mlx5_data_direct_sysfs_path`). Links `libmlx5` from rdma-core 54 or newer, and
//!   needs Linux 6.12 or newer.
//!
//! # Library dependency
//!
//! At runtime, this crate dynamically links `libibverbs`, which is part of [`rdma-core`] (the
//! package is `libibverbs1`, with `libibverbs-dev` for linking, on Debian and Ubuntu; `rdma-core`
//! on Arch; `rdma-core-devel` on Fedora), plus `librdmacm`, `libefa`, and `libmlx5` when the
//! corresponding features are enabled. `libibverbs` in turn reaches a device through its provider
//! library, which Debian and Ubuntu package separately as `ibverbs-providers`; without it, no
//! device is listed.
//!
//! At build time, `bindgen` generates the bindings from the [`rdma-core`] headers vendored in
//! `ibverbs-sys`, so building needs `libclang` but not the installed headers; the development
//! packages are still needed for the unversioned library links (`libibverbs.so` and the like)
//! that the linker looks for. To generate bindings from installed `rdma-core` headers instead,
//! set `RDMA_CORE_INCLUDE_DIR` and `RDMA_CORE_LIB_DIR`; they must come from rdma-core 50 or newer
//! (54 with the `mlx5` feature).
//!
//! The crate creates every completion queue with rdma-core's extended `ibv_create_cq_ex`, so it
//! needs a provider that implements it. Queue pairs are created one of two ways:
//!
//! - [`QueuePairBuilder::build`] uses `ibv_create_qp_ex` with the `ibv_wr_*` send API
//!   ([`QueuePair::start_send`]). Of the in-tree rdma-core providers, `mlx5`, `hns`, `efa`, `rxe`
//!   (SoftRoCE), and, for reliable connections only, `ionic` implement both.
//! - [`QueuePairBuilder::build_legacy`] uses the legacy `ibv_create_qp`, for providers without the
//!   extended queue-pair verbs, such as `irdma` (which has `ibv_create_cq_ex` from its second
//!   hardware generation on). Such a queue pair sends with [`QueuePair::post_send`], which works on
//!   a queue pair from either method.
//!
//! Neither method falls back to the other: a provider that lacks what a call needs fails cleanly
//! (with [`Error::Unsupported`]), and the caller chooses `build_legacy` explicitly.
//!
//! # Typed transports
//!
//! The queue-pair family is typed by its transport, one of the markers in [`transport`] (see
//! [`transport::Transport`]): [`transport::Rc`] supports sends, RDMA read/write, and atomics;
//! [`transport::Uc`] sends and RDMA writes; [`transport::Ud`] (and, behind the `efa` feature,
//! `transport::Srd`) datagram sends addressed through an [`AddressHandle`]; and
//! [`transport::RawPacket`] whole Ethernet frames, of which it receives the ones its flow rules
//! match ([`FlowRule`]). Transport-specific operations only exist on the matching types, so using
//! one on the wrong transport is a compile error. The queue-pair types without a marker (XRC, and
//! driver-specific types other than EFA's SRD) are not usable through the portable wrapper
//! anyway; if that changes, they will get their own markers.
//!
//! # Thread safety
//!
//! The underlying ibverbs API [is thread safe][safe], and the wrapper types here are `Send` and
//! `Sync` where that holds. Handles like [`Context`], [`ProtectionDomain`], and
//! [`CompletionQueue`] can be shared freely across threads. Operations whose verbs contracts are
//! per-caller are encoded in the types instead: a send batch ([`QueuePair::start_send`]) takes
//! `&mut QueuePair` and borrows it until submitted, so at most one is open per send queue, and
//! [`QueuePair::post_send`] takes `&mut QueuePair` too, so it never runs inside an open batch (wrap
//! the queue pair in a lock to send from several threads), while receives
//! ([`QueuePair::post_recv`]) take `&self` and may be posted from several threads at once;
//! [`QueuePair::split`] separates the two so one thread can send (with a batch or
//! [`SendQueue::post_send`]) while others post receives. The views handed out during a poll
//! ([`Completions`], [`WorkCompletion`]) borrow the queue and cannot outlive or escape it.
//!
//! A few calls keep unlocked bookkeeping in the provider, so the same object must not see two of
//! them at once even though its type is `Sync`:
//!
//! - Arming a completion queue ([`CompletionQueue::req_notify`]) reads its consumer index, which
//!   polling advances, without a lock, and arming and consuming its notifications
//!   ([`CompletionChannel::poll_event`] or [`wait_event`](CompletionChannel::wait_event)) both update its arm
//!   sequence number without one (on mlx5, EFA, and hns): arm, poll, and consume the
//!   notifications of a given queue from one thread at a time, or an arm can be lost and its
//!   notification never arrive.
//! - Polling a completion queue ([`CompletionQueue::poll`]) on ionic: its extended poll takes the
//!   queue's lock only while it copies a completion into a buffer it keeps per queue, not from the
//!   poll's start to its end as mlx5, rxe, EFA, and hns do, so a second thread's poll of the same
//!   queue overwrites the completion a live [`Completions`] is reading (its `wr_id`, status, and
//!   fields become the other thread's). On ionic, poll a given queue from one thread at a time.
//! - Setting `MLX5_SINGLE_THREADED=1` in the environment tells mlx5 the process is single threaded
//!   and turns its locks into best-effort checks, which voids the `Sync` of completion queues,
//!   queue pairs, and shared receive queues: do not set it in a program that uses them from
//!   several threads. A check that fires aborts the process, also on one thread: polling a
//!   completion queue again, or dropping or resetting one of its queue pairs, while a
//!   [`Completions`] of that queue is alive.
//!
//! # Resource cleanup
//!
//! Wrappers return their resource to the device when dropped, in dependency order (internal
//! reference counts keep, for example, a completion queue alive until the last queue pair built on
//! it is gone). If the device rejects a teardown — when raw handles obtained through the escape
//! hatches still reference the resource, when a forked child already destroyed it (see below), or
//! when the device's firmware fails the command — the drop panics rather than silently leak the
//! resource. The resource then stays allocated, and so do the ones it was created on. A drop that
//! fails while its thread is already unwinding from a panic (such as the panic of another failed
//! drop) reports the failure on standard error instead, since a second panic there would abort
//! the process.
//!
//! # Forking
//!
//! Since Linux 5.13, registered memory stays intact across `fork()` without `ibv_fork_init`. A
//! forked child shares the parent's device handles, though: its drops destroy the parent's
//! resources (the parent's own drops then fail), and it inherits the parent's doorbell mappings
//! but only private copies of the queues, so posting from it can make the device run the parent's
//! stale or half-built work requests. A child must `exec` or exit without using or dropping the
//! ibverbs objects it inherited.
//!
//! # For the detail-oriented
//!
//! The control path is implemented through system calls to the `uverbs` kernel module, which
//! further calls the low-level hardware driver. The data path goes through a low-level hardware
//! library (the provider) which, in most cases, talks to the device directly — bypassing the
//! kernel and its network stack, with zero copies and an asynchronous I/O model.
//!
//! For more information on RDMA verbs, see the [InfiniBand Architecture Specification][infini]
//! vol. 1, especially chapter 11, and the RDMA Consortium's [RDMA Protocol Verbs
//! Specification][RFC5040]. See also the upstream [`libibverbs/verbs.h`] file for the original C
//! definitions, the manpages for the `ibv_*` functions, and the upstream [C examples].
//!
//! # Documentation
//!
//! Much of the documentation of this crate borrows heavily from the excellent posts over at
//! [RDMAmojo]. If you are going to be working a lot with ibverbs, chances are you will want to
//! head over there. In particular, [this overview post][overview] may be a good place to start.
//!
//! [`rdma-core`]: https://github.com/linux-rdma/rdma-core
//! [`libibverbs/verbs.h`]: https://github.com/linux-rdma/rdma-core/blob/master/libibverbs/verbs.h
//! [C examples]: https://github.com/linux-rdma/rdma-core/tree/master/libibverbs/examples
//! [examples]: https://github.com/jonhoo/rust-ibverbs/tree/main/ibverbs/examples
//! [infini]: https://infinibandta.org/ibta-specification/
//! [RFC5040]: https://tools.ietf.org/html/rfc5040
//! [safe]: http://www.rdmamojo.com/2013/07/26/libibverbs-thread-safe-level/
//! [soft]: https://github.com/linux-rdma/rdma-core/blob/master/Documentation/rxe.md
//! [RDMAmojo]: http://www.rdmamojo.com/
//! [overview]: http://www.rdmamojo.com/2012/05/18/libibverbs/

#![deny(missing_docs)]
#![warn(rust_2018_idioms)]
// avoid warnings about RDMAmojo, iWARP, InfiniBand, etc. not being in backticks
#![allow(clippy::doc_markdown)]

/// Implements the shared surface of the crate's flag newtypes: associated constants for each
/// known flag, `empty`/`contains`, the bit operators, a `Debug` that lists the names of the set
/// flags, and lossless conversions to and from the corresponding raw ffi bitfield type.
macro_rules! flags_newtype {
    (
        $(#[$meta:meta])*
        $vis:vis struct $name:ident($ffi:ty) {
            $( $(#[$cmeta:meta])* $cname:ident = $fconst:ident; )+
        }
    ) => {
        $(#[$meta])*
        #[derive(Clone, Copy, Default, PartialEq, Eq, Hash)]
        $vis struct $name(pub(crate) u32);

        impl $name {
            $(
                $(#[$cmeta])*
                pub const $cname: $name = $name(<$ffi>::$fconst.0);
            )+

            /// No flags set.
            #[must_use]
            pub const fn empty() -> Self {
                $name(0)
            }

            /// Whether every flag set in `other` is also set in `self`.
            #[must_use]
            pub const fn contains(self, other: Self) -> bool {
                self.0 & other.0 == other.0
            }
        }

        impl ::std::ops::BitOr for $name {
            type Output = Self;
            fn bitor(self, rhs: Self) -> Self {
                $name(self.0 | rhs.0)
            }
        }

        impl ::std::ops::BitOrAssign for $name {
            fn bitor_assign(&mut self, rhs: Self) {
                self.0 |= rhs.0;
            }
        }

        impl ::std::ops::BitAnd for $name {
            type Output = Self;
            fn bitand(self, rhs: Self) -> Self {
                $name(self.0 & rhs.0)
            }
        }

        impl ::std::fmt::Debug for $name {
            fn fmt(&self, f: &mut ::std::fmt::Formatter<'_>) -> ::std::fmt::Result {
                f.write_str(concat!(stringify!($name), "("))?;
                let mut rest = self.0;
                let mut first = true;
                $(
                    if $name::$cname.0 != 0 && rest & $name::$cname.0 == $name::$cname.0 {
                        if !first {
                            f.write_str(" | ")?;
                        }
                        f.write_str(stringify!($cname))?;
                        first = false;
                        rest &= !$name::$cname.0;
                    }
                )+
                if rest != 0 {
                    if !first {
                        f.write_str(" | ")?;
                    }
                    write!(f, "{rest:#x}")?;
                    first = false;
                }
                if first {
                    f.write_str("0")?;
                }
                f.write_str(")")
            }
        }

        impl From<$ffi> for $name {
            fn from(raw: $ffi) -> Self {
                $name(raw.0)
            }
        }

        impl From<$name> for $ffi {
            fn from(flags: $name) -> Self {
                Self(flags.0)
            }
        }
    };
}

/// Defines a crate enum for a C enum from one row per variant: `Variant = pattern => "name"`,
/// where the pattern matches the C value (`E` is the C enum's type in it) and the name is what
/// `Display` prints. Generates the enum with an `Unknown(u32)` variant for the values no row
/// matches, its `From` the C enum, and its `Display` (an unknown value prints as
/// `unknown (value)`).
macro_rules! ffi_enum {
    (
        $(#[$meta:meta])*
        $vis:vis enum $name:ident: $ffi:ty {
            $( $(#[$vmeta:meta])* $variant:ident = $raw:pat => $display:literal, )+
        }
    ) => {
        $(#[$meta])*
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
        #[non_exhaustive]
        $vis enum $name {
            $( $(#[$vmeta])* $variant, )+
            /// A value this version of the crate does not know.
            Unknown(u32),
        }

        impl From<$ffi> for $name {
            fn from(raw: $ffi) -> Self {
                use $ffi as E;
                match raw {
                    $( $raw => $name::$variant, )+
                    other => $name::Unknown(other.0),
                }
            }
        }

        impl ::std::fmt::Display for $name {
            fn fmt(&self, f: &mut ::std::fmt::Formatter<'_>) -> ::std::fmt::Result {
                match self {
                    $( $name::$variant => f.write_str($display), )+
                    $name::Unknown(raw) => write!(f, "unknown ({raw})"),
                }
            }
        }
    };
}

/// Implements identity comparison and hashing for a cloneable handle: two handles are equal when
/// they name the same underlying object (they are clones of one another), so a handle can key a
/// map or be told apart from another.
macro_rules! handle_identity {
    ($($ty:ty),+ $(,)?) => {$(
        impl PartialEq for $ty {
            fn eq(&self, other: &Self) -> bool {
                ::std::ptr::eq(self.as_raw(), other.as_raw())
            }
        }

        impl Eq for $ty {}

        impl ::std::hash::Hash for $ty {
            fn hash<H: ::std::hash::Hasher>(&self, state: &mut H) {
                self.as_raw().hash(state);
            }
        }
    )+};
}

mod address;
mod completion;
mod context;
mod device;
mod error;
mod flow;
mod mr;
mod pd;
mod qp;
mod srq;

#[cfg(feature = "efa")]
mod efa;

#[cfg(feature = "efa")]
pub use efa::EfaDeviceAttr;

#[cfg(feature = "mlx5")]
mod mlx5;

pub use address::*;
pub use completion::*;
pub use context::*;
pub use device::*;
pub use error::*;
pub use flow::*;
pub use mr::*;
pub use pd::*;
pub use qp::*;
pub use srq::*;

#[cfg(feature = "rdmacm")]
pub mod rdmacm;

pub mod transport;

/// The raw `libibverbs` bindings (the `ibverbs-sys` crate), re-exported.
///
/// This is the escape hatch of last resort: every wrapper in this crate exposes the raw handle it
/// owns (see the `as_raw` methods), which can be passed to any verb here that the safe API does
/// not cover — without adding a separate dependency on `ibverbs-sys` and keeping its version in
/// sync.
pub use ffi;

handle_identity!(
    Context,
    ProtectionDomain,
    CompletionChannel,
    CompletionQueue,
    SharedReceiveQueue,
);
// `CmId` implements its identity next to its definition.
#[cfg(feature = "rdmacm")]
handle_identity!(rdmacm::EventChannel);

#[cfg(test)]
mod test_flags_newtype {
    //! The surface `flags_newtype!` generates, tested once on [`AccessFlags`] rather than on every
    //! flag type.
    use crate::AccessFlags;

    /// A bit no `IBV_ACCESS_*` flag uses.
    const UNKNOWN: u32 = 1 << 30;

    #[test]
    fn empty_and_contains() {
        let empty = AccessFlags::empty();
        let write = AccessFlags::LOCAL_WRITE;
        let both = AccessFlags::LOCAL_WRITE | AccessFlags::REMOTE_READ;
        assert_eq!(empty, AccessFlags::default());
        assert!(empty.contains(empty));
        assert!(!empty.contains(write));
        assert!(write.contains(empty));
        assert!(both.contains(write));
        assert!(both.contains(both));
        assert!(!write.contains(both));
        assert!(!both.contains(AccessFlags::REMOTE_ATOMIC));
    }

    #[test]
    fn bit_operators() {
        let mut flags = AccessFlags::empty();
        flags |= AccessFlags::LOCAL_WRITE;
        flags |= AccessFlags::REMOTE_WRITE;
        assert_eq!(flags, AccessFlags::LOCAL_WRITE | AccessFlags::REMOTE_WRITE);
        assert_eq!(flags | AccessFlags::empty(), flags);
        assert_eq!(flags & AccessFlags::LOCAL_WRITE, AccessFlags::LOCAL_WRITE);
        assert_eq!(flags & AccessFlags::REMOTE_ATOMIC, AccessFlags::empty());
        // Bits without a name survive the operators.
        let unknown = AccessFlags(UNKNOWN);
        assert!((flags | unknown).contains(unknown));
        assert_eq!((flags | unknown) & unknown, unknown);
    }

    #[test]
    fn debug_names_known_and_unknown_bits() {
        assert_eq!(format!("{:?}", AccessFlags::empty()), "AccessFlags(0)");
        assert_eq!(
            format!("{:?}", AccessFlags::LOCAL_WRITE | AccessFlags::REMOTE_READ),
            "AccessFlags(LOCAL_WRITE | REMOTE_READ)"
        );
        // Unknown bits are kept visible as a hex remainder.
        assert_eq!(
            format!("{:?}", AccessFlags(UNKNOWN)),
            "AccessFlags(0x40000000)"
        );
        assert_eq!(
            format!("{:?}", AccessFlags(AccessFlags::LOCAL_WRITE.0 | UNKNOWN)),
            "AccessFlags(LOCAL_WRITE | 0x40000000)"
        );
    }

    #[test]
    fn ffi_round_trip_keeps_every_bit() {
        for bits in [0, AccessFlags::LOCAL_WRITE.0, UNKNOWN, u32::MAX] {
            let flags = AccessFlags::from(ffi::ibv_access_flags(bits));
            assert_eq!(flags.0, bits);
            assert_eq!(ffi::ibv_access_flags::from(flags).0, bits);
        }
    }
}
