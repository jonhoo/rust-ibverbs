use std::io;
use std::mem::{MaybeUninit, align_of, size_of};
use std::net::{Ipv4Addr, Ipv6Addr};
use std::ptr::NonNull;

use crate::error::{Error, Result, nonnull};
use crate::qp::QueuePair;
use crate::transport::RawPacket;

#[cfg(doc)]
use crate::{WcFields, WorkCompletion};

flags_newtype! {
    /// The flags of a [`FlowRule`] (`ibv_flow_flags`), set with [`FlowRule::set_flags`].
    pub struct FlowFlags(ffi::ibv_flow_flags) {
        /// The rule does not take the packets it matches away from the rules of lower priority
        /// (and from the kernel's network stack), which receive them as well. Only a rule made
        /// with [`FlowRule::new`] can carry it.
        DONT_TRAP = IBV_FLOW_ATTR_FLAGS_DONT_TRAP;
        /// The rule matches the packets the port sends instead of the ones it receives, to apply
        /// its actions to them; the queue pair only names the device.
        EGRESS = IBV_FLOW_ATTR_FLAGS_EGRESS;
    }
}

/// The size of `ibv_flow_attr`, in the 32-bit words a [`FlowRule`] is stored in.
const ATTR_WORDS: usize = size_of::<ffi::ibv_flow_attr>() / 4;
const _: () =
    assert!(size_of::<ffi::ibv_flow_attr>() % 4 == 0 && align_of::<ffi::ibv_flow_attr>() == 4);

/// The specification struct `$spec` of type `$type` that compares the fields of the match `$m`.
macro_rules! spec {
    ($spec:ident, $type:ident, $m:expr) => {
        ffi::$spec {
            type_: ffi::ibv_flow_spec_type::$type,
            size: size_of::<ffi::$spec>() as u16,
            val: $m.val,
            mask: $m.mask,
        }
    };
}

/// A flow steering rule: which packets a device delivers to a raw packet queue pair, once the
/// rule is attached to it with [`QueuePair::attach_flow`].
///
/// A rule made with [`new`](Self::new) takes the packets that match every one of its
/// specifications, each of which compares fields of one protocol header:
/// [`eth`](Self::eth), [`ipv4`](Self::ipv4) or [`ipv6`](Self::ipv6), and [`tcp`](Self::tcp) or
/// [`udp`](Self::udp). A packet that a rule takes no longer reaches the kernel's network stack
/// (unless the rule is [`DONT_TRAP`](FlowFlags::DONT_TRAP)), so match no more than the
/// application handles. The other constructors make the rules that take whole classes of traffic
/// and need no specifications.
///
/// ```no_run
/// # fn f(qp: &mut ibverbs::QueuePair<ibverbs::transport::RawPacket>) -> ibverbs::Result<()> {
/// use ibverbs::{EthMatch, FlowRule, PortMatch};
///
/// // The UDP datagrams for port 4000 among the frames addressed to this MAC.
/// let mut rule = FlowRule::new();
/// rule.eth(EthMatch::new().dst_mac([0x02, 0, 0, 0, 0, 1]))
///     .udp(PortMatch::new().dst(4000));
/// qp.attach_flow(&rule)?;
/// # Ok(())
/// # }
/// ```
///
/// What a device can match varies: most compare a field as a whole or not at all, so prefer the
/// exact matches, and the kernel takes at most 10 specifications in a rule (adding a 256th
/// panics).
#[derive(Clone)]
pub struct FlowRule {
    /// The rule as `ibv_create_flow` reads it: an `ibv_flow_attr`, then its specifications back
    /// to back. Stored in 32-bit words, the alignment of the attributes and of every
    /// specification struct, and as `MaybeUninit`, since the structs have padding.
    words: Vec<MaybeUninit<u32>>,
}

impl FlowRule {
    /// A rule that takes the packets matching its specifications (`IBV_FLOW_ATTR_NORMAL`).
    pub fn new() -> Self {
        Self::of_type(ffi::ibv_flow_attr_type::IBV_FLOW_ATTR_NORMAL)
    }

    /// The rule that takes every packet no other rule steers to a queue pair, unicast and
    /// multicast (`IBV_FLOW_ATTR_ALL_DEFAULT`). It has no specifications.
    pub fn all_default() -> Self {
        Self::of_type(ffi::ibv_flow_attr_type::IBV_FLOW_ATTR_ALL_DEFAULT)
    }

    /// The rule that takes every multicast packet no other rule steers to a queue pair
    /// (`IBV_FLOW_ATTR_MC_DEFAULT`). It has no specifications.
    pub fn multicast_default() -> Self {
        Self::of_type(ffi::ibv_flow_attr_type::IBV_FLOW_ATTR_MC_DEFAULT)
    }

    /// The rule that receives a copy of all the traffic of the port (`IBV_FLOW_ATTR_SNIFFER`),
    /// on mlx5 what the port sends as well as what it receives. It has no specifications, and
    /// leaves the traffic to whoever else receives it.
    pub fn sniffer() -> Self {
        Self::of_type(ffi::ibv_flow_attr_type::IBV_FLOW_ATTR_SNIFFER)
    }

    fn of_type(type_: ffi::ibv_flow_attr_type) -> Self {
        let mut rule = FlowRule {
            words: vec![MaybeUninit::zeroed(); ATTR_WORDS],
        };
        let attr = rule.attr_mut();
        attr.type_ = type_;
        attr.size = size_of::<ffi::ibv_flow_attr>() as u16;
        rule
    }

    /// The attributes at the front of the rule. All of their bytes are initialized: they start
    /// out zeroed, and only their fields are written.
    fn attr_mut(&mut self) -> &mut ffi::ibv_flow_attr {
        unsafe { &mut *self.words.as_mut_ptr().cast() }
    }

    /// Set the priority of the rule among the rules attached on the device: a packet that
    /// several rules match goes to the one with the lowest value. Devices have a limited range
    /// of priorities.
    ///
    /// Defaults to 0.
    pub fn set_priority(&mut self, priority: u16) -> &mut Self {
        self.attr_mut().priority = priority;
        self
    }

    /// Set the flags of the rule.
    ///
    /// Defaults to none.
    pub fn set_flags(&mut self, flags: FlowFlags) -> &mut Self {
        self.attr_mut().flags = flags.0;
        self
    }

    /// Match fields of the Ethernet header.
    pub fn eth(&mut self, eth: EthMatch) -> &mut Self {
        self.push(spec!(ibv_flow_spec_eth, IBV_FLOW_SPEC_ETH, eth))
    }

    /// Match fields of the IPv4 header.
    pub fn ipv4(&mut self, ipv4: Ipv4Match) -> &mut Self {
        self.push(spec!(ibv_flow_spec_ipv4, IBV_FLOW_SPEC_IPV4, ipv4))
    }

    /// Match fields of the IPv6 header.
    pub fn ipv6(&mut self, ipv6: Ipv6Match) -> &mut Self {
        self.push(spec!(ibv_flow_spec_ipv6, IBV_FLOW_SPEC_IPV6, ipv6))
    }

    /// Match TCP segments, and their ports if `ports` names any.
    pub fn tcp(&mut self, ports: PortMatch) -> &mut Self {
        self.push(spec!(ibv_flow_spec_tcp_udp, IBV_FLOW_SPEC_TCP, ports))
    }

    /// Match UDP datagrams, and their ports if `ports` names any.
    pub fn udp(&mut self, ports: PortMatch) -> &mut Self {
        self.push(spec!(ibv_flow_spec_tcp_udp, IBV_FLOW_SPEC_UDP, ports))
    }

    /// Mark the packets the rule matches with `tag` (`IBV_FLOW_SPEC_ACTION_TAG`), which their
    /// completions report ([`WorkCompletion::flow_tag`], on a completion queue created with
    /// [`WcFields::FLOW_TAG`]): a way to tell which rule delivered a packet. mlx5 takes tags
    /// below 2^24.
    pub fn tag(&mut self, tag: u32) -> &mut Self {
        self.push(ffi::ibv_flow_spec_action_tag {
            type_: ffi::ibv_flow_spec_type::IBV_FLOW_SPEC_ACTION_TAG,
            size: size_of::<ffi::ibv_flow_spec_action_tag>() as u16,
            tag_id: tag,
        })
    }

    /// Drop the packets the rule matches instead of delivering them
    /// (`IBV_FLOW_SPEC_ACTION_DROP`).
    pub fn discard(&mut self) -> &mut Self {
        self.push(ffi::ibv_flow_spec_action_drop {
            type_: ffi::ibv_flow_spec_type::IBV_FLOW_SPEC_ACTION_DROP,
            size: size_of::<ffi::ibv_flow_spec_action_drop>() as u16,
        })
    }

    /// Append a specification this crate does not wrap, as one of the `ibv_flow_spec_*` structs
    /// of [`ffi`](crate::ffi): a tunnel, ESP, or MPLS header, the fields of the extended IPv4
    /// one, a header inside a tunnel (`IBV_FLOW_SPEC_INNER`), or a flow action or counters
    /// object.
    ///
    /// # Safety
    ///
    /// `spec` must be the struct its `type_` field names (libibverbs reads that struct from the
    /// rule), and a flow action or counters object in it must stay alive until the rule has been
    /// attached.
    ///
    /// # Panics
    ///
    /// Panics if the `size` field of `spec` is not the size of `S`.
    pub unsafe fn spec_raw<S: Copy>(&mut self, spec: S) -> &mut Self {
        const { assert!(size_of::<S>() >= 8) };
        // Every specification starts with its type, in 32 bits, and its size, in 16.
        let size = unsafe { (&raw const spec).cast::<u16>().add(2).read_unaligned() };
        assert_eq!(
            usize::from(size),
            size_of::<S>(),
            "the size field of the specification"
        );
        self.push(spec)
    }

    /// Appends `spec`, one of the `ibv_flow_spec_*` structs, whose `size` field is its size.
    fn push<S: Copy>(&mut self, spec: S) -> &mut Self {
        const { assert!(size_of::<S>() % 4 == 0) };
        let attr = self.attr_mut();
        attr.num_of_specs = attr
            .num_of_specs
            .checked_add(1)
            .expect("a flow rule holds at most 255 specifications");
        attr.size = u16::try_from(usize::from(attr.size) + size_of::<S>())
            .expect("a flow rule is shorter than 64 KiB");
        let at = self.words.len();
        self.words
            .resize(at + size_of::<S>() / 4, MaybeUninit::uninit());
        // Unaligned, for the specifications that hold a pointer: they are aligned to 8 bytes,
        // which the 20-byte attributes in front of them are not a multiple of.
        unsafe {
            self.words
                .as_mut_ptr()
                .add(at)
                .cast::<S>()
                .write_unaligned(spec)
        };
        self
    }
}

impl Default for FlowRule {
    fn default() -> Self {
        Self::new()
    }
}

/// The Ethernet header fields a [`FlowRule`] matches ([`FlowRule::eth`]). A field that is not
/// set matches any value.
#[derive(Debug, Clone, Copy, Default)]
pub struct EthMatch {
    val: ffi::ibv_flow_eth_filter,
    mask: ffi::ibv_flow_eth_filter,
}

impl EthMatch {
    /// A match that compares no field yet, so every frame passes it.
    pub fn new() -> Self {
        Self::default()
    }

    /// A match from the value and mask of the verbs filter, for what the setters do not cover: a
    /// field is compared in the bits its mask sets. Both are in network byte order, and a value
    /// bit outside its mask makes mlx5 refuse the rule.
    pub fn from_raw(val: ffi::ibv_flow_eth_filter, mask: ffi::ibv_flow_eth_filter) -> Self {
        EthMatch { val, mask }
    }

    /// Match the destination MAC address.
    pub fn dst_mac(mut self, mac: [u8; 6]) -> Self {
        self.val.dst_mac = mac;
        self.mask.dst_mac = [0xff; 6];
        self
    }

    /// Match the source MAC address.
    pub fn src_mac(mut self, mac: [u8; 6]) -> Self {
        self.val.src_mac = mac;
        self.mask.src_mac = [0xff; 6];
        self
    }

    /// Match the EtherType (in host byte order: `0x0800` is IPv4), which on a tagged frame is
    /// the one after its last VLAN tag.
    pub fn ether_type(mut self, ether_type: u16) -> Self {
        self.val.ether_type = ether_type.to_be();
        self.mask.ether_type = u16::MAX;
        self
    }

    /// Match the VLAN the frame is tagged with, whatever its priority bits.
    ///
    /// # Panics
    ///
    /// Panics if `id` is above 4095: a VLAN identifier is 12 bits.
    pub fn vlan_id(mut self, id: u16) -> Self {
        assert!(id <= 0x0fff, "a VLAN identifier is 12 bits, got {id}");
        self.val.vlan_tag = id.to_be();
        self.mask.vlan_tag = 0x0fff_u16.to_be();
        self
    }
}

/// The IPv4 header fields a [`FlowRule`] matches ([`FlowRule::ipv4`]). A field that is not set
/// matches any value.
#[derive(Debug, Clone, Copy, Default)]
pub struct Ipv4Match {
    val: ffi::ibv_flow_ipv4_filter,
    mask: ffi::ibv_flow_ipv4_filter,
}

impl Ipv4Match {
    /// A match that compares no field yet, so every IPv4 packet passes it.
    pub fn new() -> Self {
        Self::default()
    }

    /// A match from the value and mask of the verbs filter, as [`EthMatch::from_raw`].
    pub fn from_raw(val: ffi::ibv_flow_ipv4_filter, mask: ffi::ibv_flow_ipv4_filter) -> Self {
        Ipv4Match { val, mask }
    }

    /// Match the source address.
    pub fn src(self, addr: Ipv4Addr) -> Self {
        self.src_net(addr, 32)
    }

    /// Match the destination address.
    pub fn dst(self, addr: Ipv4Addr) -> Self {
        self.dst_net(addr, 32)
    }

    /// Match a source address in the network of `addr` with a prefix of `prefix_len` bits.
    ///
    /// # Panics
    ///
    /// Panics if `prefix_len` is above 32.
    pub fn src_net(mut self, addr: Ipv4Addr, prefix_len: u8) -> Self {
        (self.val.src_ip, self.mask.src_ip) = ipv4_net(addr, prefix_len);
        self
    }

    /// Match a destination address in the network of `addr` with a prefix of `prefix_len` bits.
    ///
    /// # Panics
    ///
    /// Panics if `prefix_len` is above 32.
    pub fn dst_net(mut self, addr: Ipv4Addr, prefix_len: u8) -> Self {
        (self.val.dst_ip, self.mask.dst_ip) = ipv4_net(addr, prefix_len);
        self
    }
}

/// The network of `addr` under a prefix of `prefix_len` bits, as the value and mask of a filter
/// (in network byte order, the value cleared outside the mask).
fn ipv4_net(addr: Ipv4Addr, prefix_len: u8) -> (u32, u32) {
    assert!(
        prefix_len <= 32,
        "an IPv4 prefix is at most 32 bits, got {prefix_len}"
    );
    let mask = u32::MAX
        .checked_shl(32 - u32::from(prefix_len))
        .unwrap_or(0);
    ((u32::from(addr) & mask).to_be(), mask.to_be())
}

/// The IPv6 header fields a [`FlowRule`] matches ([`FlowRule::ipv6`]). A field that is not set
/// matches any value.
#[derive(Debug, Clone, Copy, Default)]
pub struct Ipv6Match {
    val: ffi::ibv_flow_ipv6_filter,
    mask: ffi::ibv_flow_ipv6_filter,
}

impl Ipv6Match {
    /// A match that compares no field yet, so every IPv6 packet passes it.
    pub fn new() -> Self {
        Self::default()
    }

    /// A match from the value and mask of the verbs filter, as [`EthMatch::from_raw`].
    pub fn from_raw(val: ffi::ibv_flow_ipv6_filter, mask: ffi::ibv_flow_ipv6_filter) -> Self {
        Ipv6Match { val, mask }
    }

    /// Match the source address.
    pub fn src(self, addr: Ipv6Addr) -> Self {
        self.src_net(addr, 128)
    }

    /// Match the destination address.
    pub fn dst(self, addr: Ipv6Addr) -> Self {
        self.dst_net(addr, 128)
    }

    /// Match a source address in the network of `addr` with a prefix of `prefix_len` bits.
    ///
    /// # Panics
    ///
    /// Panics if `prefix_len` is above 128.
    pub fn src_net(mut self, addr: Ipv6Addr, prefix_len: u8) -> Self {
        (self.val.src_ip, self.mask.src_ip) = ipv6_net(addr, prefix_len);
        self
    }

    /// Match a destination address in the network of `addr` with a prefix of `prefix_len` bits.
    ///
    /// # Panics
    ///
    /// Panics if `prefix_len` is above 128.
    pub fn dst_net(mut self, addr: Ipv6Addr, prefix_len: u8) -> Self {
        (self.val.dst_ip, self.mask.dst_ip) = ipv6_net(addr, prefix_len);
        self
    }
}

/// As [`ipv4_net`], for IPv6.
fn ipv6_net(addr: Ipv6Addr, prefix_len: u8) -> ([u8; 16], [u8; 16]) {
    assert!(
        prefix_len <= 128,
        "an IPv6 prefix is at most 128 bits, got {prefix_len}"
    );
    let mask = u128::MAX
        .checked_shl(128 - u32::from(prefix_len))
        .unwrap_or(0);
    ((u128::from(addr) & mask).to_be_bytes(), mask.to_be_bytes())
}

/// The TCP or UDP ports a [`FlowRule`] matches ([`FlowRule::tcp`], [`FlowRule::udp`]). A port
/// that is not set matches any value.
#[derive(Debug, Clone, Copy, Default)]
pub struct PortMatch {
    val: ffi::ibv_flow_tcp_udp_filter,
    mask: ffi::ibv_flow_tcp_udp_filter,
}

impl PortMatch {
    /// A match that compares no port yet.
    pub fn new() -> Self {
        Self::default()
    }

    /// A match from the value and mask of the verbs filter, as [`EthMatch::from_raw`].
    pub fn from_raw(val: ffi::ibv_flow_tcp_udp_filter, mask: ffi::ibv_flow_tcp_udp_filter) -> Self {
        PortMatch { val, mask }
    }

    /// Match the source port.
    pub fn src(mut self, port: u16) -> Self {
        self.val.src_port = port.to_be();
        self.mask.src_port = u16::MAX;
        self
    }

    /// Match the destination port.
    pub fn dst(mut self, port: u16) -> Self {
        self.val.dst_port = port.to_be();
        self.mask.dst_port = u16::MAX;
        self
    }
}

/// A flow rule attached to a queue pair, as [`QueuePair::attach_flow`] returns it: the handle to
/// detach the rule with ([`QueuePair::detach_flow`]).
///
/// The rule belongs to its queue pair, not to this handle: it stays attached when the handle is
/// dropped, and is detached with the queue pair at the latest.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct Flow(NonNull<ffi::ibv_flow>);

unsafe impl Send for Flow {}
unsafe impl Sync for Flow {}

impl Flow {
    /// Returns the underlying `ibv_flow` pointer.
    ///
    /// This is an escape hatch for verbs this crate does not yet wrap. The pointer stays valid
    /// until the rule is detached or its queue pair is dropped; do not destroy it.
    pub fn as_raw(&self) -> *mut ffi::ibv_flow {
        self.0.as_ptr()
    }
}

/// The flow rules attached to one queue pair, oldest first.
#[derive(Default)]
pub(crate) struct Flows(Vec<NonNull<ffi::ibv_flow>>);

impl Flows {
    /// Attaches the rule at `attr` to `qp`.
    ///
    /// # Safety
    ///
    /// `qp` must be a valid queue pair that outlives these flows, and `attr` an `ibv_flow_attr`
    /// followed by the specifications it announces.
    unsafe fn attach(
        &mut self,
        qp: *mut ffi::ibv_qp,
        attr: *mut ffi::ibv_flow_attr,
    ) -> Result<Flow> {
        let flow = nonnull(unsafe { ffi::ibv_create_flow(qp, attr) }, Error::AttachFlow)?;
        let flow = unsafe { NonNull::new_unchecked(flow) };
        self.0.push(flow);
        Ok(Flow(flow))
    }

    /// Detaches `flow`, which stays attached if the device refuses.
    fn detach(&mut self, flow: Flow) -> Result<()> {
        let Some(at) = self.0.iter().position(|&attached| attached == flow.0) else {
            return Err(Error::DetachFlow(io::Error::new(
                io::ErrorKind::InvalidInput,
                "the flow is not attached to this queue pair",
            )));
        };
        let errno = unsafe { ffi::ibv_destroy_flow(flow.0.as_ptr()) };
        if errno != 0 {
            return Err(Error::errno(errno, Error::DetachFlow));
        }
        self.0.remove(at);
        Ok(())
    }

    /// Detaches every flow, newest first, for the queue pair's drop. Returns 0, or the errno of
    /// the first flow the device refused to destroy: that one and the older ones stay attached.
    pub(crate) fn destroy_all(&mut self) -> i32 {
        while let Some(&flow) = self.0.last() {
            let errno = unsafe { ffi::ibv_destroy_flow(flow.as_ptr()) };
            if errno != 0 {
                return errno;
            }
            self.0.pop();
        }
        0
    }
}

impl QueuePair<RawPacket> {
    /// Attach `rule` to this queue pair (`ibv_create_flow`): from then on, the device delivers
    /// the packets the rule matches on the queue pair's port to its receive queue, each taking
    /// one posted receive. A packet that finds none is dropped.
    ///
    /// The rule stays attached until it is detached with the returned handle
    /// ([`detach_flow`](Self::detach_flow)) or the queue pair is dropped. A queue pair can have
    /// several.
    ///
    /// # Errors
    ///
    ///  - [`AttachFlow`](Error::AttachFlow): `ibv_create_flow` failed (`EPERM` without the
    ///    `CAP_NET_RAW` capability, `EINVAL` for a rule or a priority the device does not take,
    ///    `ENXIO` when the device's flow steering is not enabled, `ENOMEM` when out of
    ///    resources).
    ///  - [`Unsupported`](Error::Unsupported): the device or provider has no flow steering, or
    ///    not for what the rule matches (`EOPNOTSUPP`).
    pub fn attach_flow(&mut self, rule: &FlowRule) -> Result<Flow> {
        // The rule applies on the port the queue pair was created for.
        let mut rule = rule.clone();
        rule.attr_mut().port = self.port_num;
        unsafe {
            self.flows
                .attach(self.as_raw(), rule.words.as_mut_ptr().cast())
        }
    }

    /// Detach the rule `flow` stands for (`ibv_destroy_flow`): the device stops delivering what
    /// it matched.
    ///
    /// # Errors
    ///
    ///  - [`DetachFlow`](Error::DetachFlow): `flow` is not attached to this queue pair
    ///    ([`io::ErrorKind::InvalidInput`]), or `ibv_destroy_flow` failed; the rule then stays
    ///    attached until the queue pair is dropped.
    pub fn detach_flow(&mut self, flow: Flow) -> Result<()> {
        self.flows.detach(flow)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::RefCell;
    use std::mem::offset_of;
    use std::os::raw::c_int;

    /// One specification as the fake provider found it in a rule: its type, and its bytes, the
    /// padding between the fields among them.
    struct Spec {
        type_: u32,
        bytes: Vec<MaybeUninit<u8>>,
    }

    impl Spec {
        /// The bytes at `range`, which must be those of fields.
        fn at(&self, range: std::ops::Range<usize>) -> Vec<u8> {
            self.bytes[range]
                .iter()
                .map(|byte| unsafe { byte.assume_init() })
                .collect()
        }
    }

    thread_local! {
        /// The rules the fake provider was asked to create: their attributes and specifications.
        static CREATED: RefCell<Vec<(ffi::ibv_flow_attr, Vec<Spec>)>> =
            const { RefCell::new(Vec::new()) };
        /// The handles of the flows it destroyed, in order.
        static DESTROYED: RefCell<Vec<u32>> = const { RefCell::new(Vec::new()) };
        /// The handle of a flow it refuses to destroy.
        static STUCK: RefCell<Option<u32>> = const { RefCell::new(None) };
    }

    /// Walks the rule the way `ibv_cmd_create_flow` does, and hands out a flow whose handle
    /// counts the rules created on this thread.
    unsafe extern "C" fn create_flow(
        qp: *mut ffi::ibv_qp,
        attr: *mut ffi::ibv_flow_attr,
    ) -> *mut ffi::ibv_flow {
        unsafe {
            let mut specs = Vec::new();
            let mut spec = attr.add(1).cast::<u8>();
            for _ in 0..(*attr).num_of_specs {
                let type_ = spec.cast::<u32>().read();
                let size = usize::from(spec.add(4).cast::<u16>().read());
                let mut bytes = vec![MaybeUninit::uninit(); size];
                std::ptr::copy_nonoverlapping(spec, bytes.as_mut_ptr().cast(), size);
                specs.push(Spec { type_, bytes });
                spec = spec.add(size);
            }
            let handle = CREATED.with_borrow_mut(|created| {
                created.push((*attr, specs));
                created.len() as u32
            });
            Box::into_raw(Box::new(ffi::ibv_flow {
                comp_mask: 0,
                context: (*qp).context,
                handle,
            }))
        }
    }

    unsafe extern "C" fn destroy_flow(flow: *mut ffi::ibv_flow) -> c_int {
        let handle = unsafe { (*flow).handle };
        if STUCK.with_borrow(|stuck| *stuck == Some(handle)) {
            return nix::libc::EBUSY;
        }
        DESTROYED.with_borrow_mut(|destroyed| destroyed.push(handle));
        drop(unsafe { Box::from_raw(flow) });
        0
    }

    /// A queue pair on a device context whose provider has the two flow verbs above, or, if
    /// not `extended`, none at all.
    struct FakeQueuePair {
        context: *mut ffi::verbs_context,
        qp: ffi::ibv_qp,
    }

    impl FakeQueuePair {
        fn new(extended: bool) -> Self {
            let context = Box::into_raw(Box::new(ffi::verbs_context {
                ibv_create_flow: Some(create_flow),
                ibv_destroy_flow: Some(destroy_flow),
                sz: size_of::<ffi::verbs_context>(),
                ..Default::default()
            }));
            let qp = unsafe {
                if extended {
                    (*context).context.abi_compat = std::ptr::without_provenance_mut(usize::MAX);
                }
                // The shims reach back from the device context into the `verbs_context` around
                // it, so the pointer must come from the whole allocation.
                ffi::ibv_qp {
                    context: &raw mut (*context).context,
                    ..Default::default()
                }
            };
            CREATED.with_borrow_mut(Vec::clear);
            DESTROYED.with_borrow_mut(Vec::clear);
            STUCK.set(None);
            FakeQueuePair { context, qp }
        }

        fn attach(&mut self, flows: &mut Flows, rule: &FlowRule) -> Result<Flow> {
            let mut rule = rule.clone();
            unsafe { flows.attach(&raw mut self.qp, rule.words.as_mut_ptr().cast()) }
        }
    }

    impl Drop for FakeQueuePair {
        fn drop(&mut self) {
            drop(unsafe { Box::from_raw(self.context) });
        }
    }

    fn destroyed() -> Vec<u32> {
        DESTROYED.with_borrow(Vec::clone)
    }

    #[test]
    fn a_rule_is_encoded_as_attributes_and_specifications() {
        let mut rule = FlowRule::new();
        rule.set_priority(3)
            .set_flags(FlowFlags::DONT_TRAP)
            .eth(
                EthMatch::new()
                    .dst_mac([2, 0, 0, 0, 0, 1])
                    .ether_type(0x0800)
                    .vlan_id(5),
            )
            .ipv4(
                Ipv4Match::new()
                    .src_net(Ipv4Addr::new(10, 1, 2, 3), 16)
                    .dst(Ipv4Addr::new(10, 9, 8, 7)),
            )
            .udp(PortMatch::new().dst(4791))
            .tag(7);
        let mut qp = FakeQueuePair::new(true);
        let mut flows = Flows::default();
        qp.attach(&mut flows, &rule).unwrap();

        let (attr, specs) = CREATED.with_borrow_mut(|created| created.remove(0));
        assert_eq!(attr.type_, ffi::ibv_flow_attr_type::IBV_FLOW_ATTR_NORMAL);
        assert_eq!(
            (attr.comp_mask, attr.priority, attr.num_of_specs),
            (0, 3, 4)
        );
        assert_eq!(attr.flags, 2);
        assert_eq!(usize::from(attr.size), 20 + 40 + 24 + 16 + 12);

        let types: Vec<u32> = specs.iter().map(|spec| spec.type_).collect();
        assert_eq!(types, [0x20, 0x30, 0x41, 0x1000]);
        let [eth, ipv4, udp, tag] = &specs[..] else {
            unreachable!()
        };

        // Fields are in network byte order, each beside a mask of the bits compared.
        let val = offset_of!(ffi::ibv_flow_spec_eth, val);
        let mask = offset_of!(ffi::ibv_flow_spec_eth, mask);
        assert_eq!(
            eth.at(val..val + 16),
            [2, 0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 8, 0, 0, 5]
        );
        assert_eq!(
            eth.at(mask..mask + 16),
            [
                0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0, 0, 0, 0, 0, 0, 0xff, 0xff, 0x0f, 0xff
            ]
        );
        // The source network is cleared outside its prefix.
        assert_eq!(ipv4.at(8..16), [10, 1, 0, 0, 10, 9, 8, 7]);
        assert_eq!(ipv4.at(16..24), [0xff, 0xff, 0, 0, 0xff, 0xff, 0xff, 0xff]);
        // Destination port first.
        assert_eq!(udp.at(6..10), [0x12, 0xb7, 0, 0]);
        assert_eq!(udp.at(10..14), [0xff, 0xff, 0, 0]);
        assert_eq!(tag.at(8..12), 7u32.to_ne_bytes());
        for spec in &specs {
            let size = u16::from_ne_bytes(spec.at(4..6).try_into().unwrap());
            assert_eq!(usize::from(size), spec.bytes.len());
        }
        assert_eq!(flows.destroy_all(), 0);
    }

    #[test]
    fn the_other_rule_types_have_no_specifications() {
        use ffi::ibv_flow_attr_type as T;
        for (mut rule, type_) in [
            (FlowRule::all_default(), T::IBV_FLOW_ATTR_ALL_DEFAULT),
            (FlowRule::multicast_default(), T::IBV_FLOW_ATTR_MC_DEFAULT),
            (FlowRule::sniffer(), T::IBV_FLOW_ATTR_SNIFFER),
        ] {
            let attr = rule.attr_mut();
            assert_eq!(attr.type_, type_);
            assert_eq!((attr.num_of_specs, usize::from(attr.size)), (0, 20));
            assert_eq!(rule.words.len(), ATTR_WORDS);
        }
    }

    #[test]
    fn tcp_ipv6_and_drop_are_encoded() {
        let net = Ipv6Addr::new(0x2001, 0xdb8, 0xffff, 0xffff, 0, 0, 0, 1);
        let mut rule = FlowRule::new();
        rule.ipv6(Ipv6Match::new().dst_net(net, 36).src(Ipv6Addr::LOCALHOST))
            .tcp(PortMatch::new().src(443))
            .discard();
        let mut qp = FakeQueuePair::new(true);
        let mut flows = Flows::default();
        qp.attach(&mut flows, &rule).unwrap();
        let (attr, specs) = CREATED.with_borrow_mut(|created| created.remove(0));
        assert_eq!(usize::from(attr.size), 20 + 88 + 16 + 8);
        let types: Vec<u32> = specs.iter().map(|spec| spec.type_).collect();
        assert_eq!(types, [0x31, 0x40, 0x1001]);

        let ipv6 = &specs[0];
        let val = offset_of!(ffi::ibv_flow_spec_ipv6, val);
        let mask = offset_of!(ffi::ibv_flow_spec_ipv6, mask);
        assert_eq!(ipv6.at(val..val + 16), Ipv6Addr::LOCALHOST.octets());
        assert_eq!(ipv6.at(mask..mask + 16), [0xff; 16]);
        let mut dst = [0u8; 16];
        dst[..5].copy_from_slice(&[0x20, 0x01, 0x0d, 0xb8, 0xf0]);
        assert_eq!(ipv6.at(val + 16..val + 32), dst);
        let mut dst_mask = [0u8; 16];
        dst_mask[..5].copy_from_slice(&[0xff, 0xff, 0xff, 0xff, 0xf0]);
        assert_eq!(ipv6.at(mask + 16..mask + 32), dst_mask);
        // Source port second.
        assert_eq!(specs[1].at(6..10), [0, 0, 0x01, 0xbb]);
        assert_eq!(flows.destroy_all(), 0);
    }

    #[test]
    fn prefixes_of_every_length() {
        assert_eq!(ipv4_net(Ipv4Addr::BROADCAST, 0), (0, 0));
        assert_eq!(
            ipv4_net(Ipv4Addr::BROADCAST, 1),
            (0x8000_0000u32.to_be(), 0x8000_0000u32.to_be())
        );
        assert_eq!(ipv4_net(Ipv4Addr::BROADCAST, 32), (u32::MAX, u32::MAX));
        let all = Ipv6Addr::from([0xff; 16]);
        assert_eq!(ipv6_net(all, 0), ([0; 16], [0; 16]));
        assert_eq!(ipv6_net(all, 128), ([0xff; 16], [0xff; 16]));
        let mut one = [0u8; 16];
        one[0] = 0x80;
        assert_eq!(ipv6_net(all, 1), (one, one));
    }

    #[test]
    #[should_panic(expected = "an IPv4 prefix is at most 32 bits, got 33")]
    fn an_ipv4_prefix_is_at_most_32_bits() {
        let _ = Ipv4Match::new().src_net(Ipv4Addr::LOCALHOST, 33);
    }

    #[test]
    #[should_panic(expected = "a VLAN identifier is 12 bits, got 4096")]
    fn a_vlan_identifier_is_12_bits() {
        let _ = EthMatch::new().vlan_id(4096);
    }

    #[test]
    fn a_raw_specification_goes_between_the_typed_ones() {
        let vxlan = ffi::ibv_flow_spec_tunnel {
            type_: ffi::ibv_flow_spec_type::IBV_FLOW_SPEC_VXLAN_TUNNEL,
            size: size_of::<ffi::ibv_flow_spec_tunnel>() as u16,
            val: ffi::ibv_flow_tunnel_filter {
                tunnel_id: 0x1234_5600u32.to_be(),
            },
            mask: ffi::ibv_flow_tunnel_filter {
                tunnel_id: 0xffff_ff00u32.to_be(),
            },
        };
        let mut rule = FlowRule::new();
        unsafe { rule.spec_raw(vxlan) }.udp(PortMatch::new().dst(4789));
        let attr = rule.attr_mut();
        assert_eq!(attr.num_of_specs, 2);
        assert_eq!(usize::from(attr.size), 20 + 16 + 16);

        let mut qp = FakeQueuePair::new(true);
        let mut flows = Flows::default();
        qp.attach(&mut flows, &rule).unwrap();
        let (_, specs) = CREATED.with_borrow_mut(|created| created.remove(0));
        assert_eq!(specs[0].type_, 0x50);
        assert_eq!(
            specs[0].at(8..16),
            [0x12, 0x34, 0x56, 0, 0xff, 0xff, 0xff, 0]
        );
        assert_eq!(specs[1].type_, 0x41);
        assert_eq!(flows.destroy_all(), 0);
    }

    #[test]
    #[should_panic(expected = "the size field of the specification")]
    fn a_raw_specification_must_say_its_size() {
        let drop = ffi::ibv_flow_spec_action_drop {
            type_: ffi::ibv_flow_spec_type::IBV_FLOW_SPEC_ACTION_DROP,
            size: 6,
        };
        unsafe { FlowRule::new().spec_raw(drop) };
    }

    /// A specification with a pointer in it is aligned to 8 bytes, which its place in the rule
    /// is not.
    #[test]
    fn a_specification_with_a_pointer_is_written_unaligned() {
        let handle = ffi::ibv_flow_spec_action_handle {
            type_: ffi::ibv_flow_spec_type::IBV_FLOW_SPEC_ACTION_HANDLE,
            size: size_of::<ffi::ibv_flow_spec_action_handle>() as u16,
            action: std::ptr::without_provenance(0x1000),
        };
        let mut rule = FlowRule::new();
        unsafe { rule.spec_raw(handle) };
        let attr = rule.attr_mut();
        assert_eq!((attr.num_of_specs, usize::from(attr.size)), (1, 20 + 16));
        let action = unsafe {
            rule.words
                .as_ptr()
                .cast::<u8>()
                .add(20 + 8)
                .cast::<usize>()
                .read_unaligned()
        };
        assert_eq!(action, 0x1000);
    }

    #[test]
    fn flows_are_detached_by_handle_and_with_the_queue_pair() {
        let mut qp = FakeQueuePair::new(true);
        let mut flows = Flows::default();
        let first = qp.attach(&mut flows, &FlowRule::sniffer()).unwrap();
        let second = qp.attach(&mut flows, &FlowRule::all_default()).unwrap();
        let _third = qp.attach(&mut flows, &FlowRule::new()).unwrap();
        assert_ne!(first, second);
        assert!(!first.as_raw().is_null());

        flows.detach(second).unwrap();
        assert_eq!(destroyed(), [2]);
        // The queue pair's drop detaches what is left, newest first.
        assert_eq!(flows.destroy_all(), 0);
        assert_eq!(destroyed(), [2, 3, 1]);
        assert_eq!(flows.destroy_all(), 0);
        assert_eq!(destroyed(), [2, 3, 1]);
    }

    #[test]
    fn a_flow_of_another_queue_pair_is_refused() {
        let mut qp = FakeQueuePair::new(true);
        let (mut mine, mut other) = (Flows::default(), Flows::default());
        let flow = qp.attach(&mut other, &FlowRule::sniffer()).unwrap();
        match mine.detach(flow) {
            Err(Error::DetachFlow(e)) => assert_eq!(e.kind(), io::ErrorKind::InvalidInput),
            other => panic!("{other:?}"),
        }
        assert!(destroyed().is_empty());
        assert_eq!(other.destroy_all(), 0);
        assert_eq!(destroyed(), [1]);
    }

    #[test]
    fn a_flow_the_device_keeps_stays_attached() {
        let mut qp = FakeQueuePair::new(true);
        let mut flows = Flows::default();
        let first = qp.attach(&mut flows, &FlowRule::sniffer()).unwrap();
        let _second = qp.attach(&mut flows, &FlowRule::sniffer()).unwrap();
        STUCK.set(Some(1));
        // The newer flow goes, the stuck one and the count of what is left stay.
        assert_eq!(flows.destroy_all(), nix::libc::EBUSY);
        assert_eq!(destroyed(), [2]);
        let again = Flow(first.0);
        match flows.detach(first) {
            Err(Error::DetachFlow(e)) => assert_eq!(e.raw_os_error(), Some(nix::libc::EBUSY)),
            other => panic!("{other:?}"),
        }
        STUCK.set(None);
        flows.detach(again).unwrap();
        assert_eq!(destroyed(), [2, 1]);
        assert_eq!(flows.destroy_all(), 0);
    }

    #[test]
    fn a_provider_without_flow_steering_is_unsupported() {
        let mut qp = FakeQueuePair::new(false);
        let mut flows = Flows::default();
        match qp.attach(&mut flows, &FlowRule::sniffer()) {
            Err(Error::Unsupported { operation, errno }) => {
                assert_eq!(*operation, "ibv_create_flow");
                assert_eq!(errno, nix::libc::EOPNOTSUPP);
            }
            other => panic!("{other:?}"),
        }
        assert_eq!(flows.destroy_all(), 0);
    }
}
