//! Raw Ethernet frames on a raw packet queue pair: `recv` prints the frames a flow rule steers to
//! it, and `send` sends some. Run the receiver on one host and the sender on another, naming the
//! MAC address of the receiver's port:
//!
//! ```text
//! host-a$ cargo run --example raw_packet -- recv
//! host-b$ cargo run --example raw_packet -- send 0c:42:a1:00:00:01
//! ```
//!
//! The frames carry the EtherType IEEE 802 reserves for local experiments, and the receiver's
//! flow rule matches that EtherType alone, so the rest of the port's traffic stays with the
//! kernel.
//!
//! Both sides need a device with raw packet queue pairs and the extended send interface (mlx5)
//! and the `CAP_NET_RAW` capability; they use the device `IBVERBS_TEST_DEVICE` names, or else
//! the first one. This example follows the verbs documentation but has not been run on such
//! hardware; validate before relying on it.

use ibverbs::transport::RawPacket;
use ibverbs::{
    AccessFlags, CompletionQueue, Context, EthMatch, FlowRule, ProtectionDomain, QueuePair,
    RecvRequest,
};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

/// The EtherType for local experiments, which no protocol on the network uses.
const ETHER_TYPE: u16 = 0x88b5;
/// How many frames the sender sends and the receiver waits for.
const FRAMES: usize = 8;
/// Room for a frame of the standard 1500-byte MTU.
const BUF_LEN: usize = 1514;

fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let args: Vec<&str> = args.iter().map(String::as_str).collect();

    let name = std::env::var("IBVERBS_TEST_DEVICE").unwrap_or_default();
    let ctx = ibverbs::devices()?
        .iter()
        .find(|d| name.is_empty() || d.name().is_some_and(|n| n.to_bytes() == name.as_bytes()))
        .ok_or("no matching RDMA device found")?
        .open()?;
    let cq = ctx.create_cq(FRAMES as u32).build()?;
    let pd = ctx.alloc_pd()?;

    // A raw packet queue pair has no peer: it is ready once activated.
    let qp = pd
        .create_qp::<RawPacket>(&cq, &cq, 1)
        .set_max_send_wr(FRAMES as u32)
        .set_max_recv_wr(FRAMES as u32)
        .build()?
        .activate()?;

    match args[..] {
        ["recv"] => recv(&pd, &cq, qp),
        ["send", dst] => send(&ctx, &pd, &cq, qp, parse_mac(dst)?),
        _ => Err("usage: raw_packet recv | raw_packet send <MAC address of the receiver>".into()),
    }
}

fn recv(pd: &ProtectionDomain, cq: &CompletionQueue, mut qp: QueuePair<RawPacket>) -> Result<()> {
    // Each receive takes one frame, so give each a buffer of its own.
    let frames = pd.allocate(FRAMES * BUF_LEN, AccessFlags::LOCAL_WRITE)?;
    for i in 0..FRAMES {
        let buf = [frames.slice(i * BUF_LEN..(i + 1) * BUF_LEN)];
        unsafe { qp.post_recv([RecvRequest::new(i as u64, &buf)]) }?;
    }

    // Only now steer packets to the queue pair: one that finds no receive posted is dropped.
    let mut rule = FlowRule::new();
    rule.eth(EthMatch::new().ether_type(ETHER_TYPE));
    qp.attach_flow(&rule)?;
    println!("waiting for {FRAMES} frames of EtherType {ETHER_TYPE:#06x}");

    let mut received = 0;
    while received < FRAMES {
        let mut completions = cq.poll()?;
        while let Some(wc) = completions.next() {
            wc.ok()?;
            // The frame starts at its destination MAC address; the source follows it.
            let frame = &frames.bytes()[wc.wr_id() as usize * BUF_LEN..][..wc.len()];
            println!("{} bytes from {:02x?}", frame.len(), &frame[6..12]);
            received += 1;
        }
    }
    Ok(())
}

fn send(
    ctx: &Context,
    pd: &ProtectionDomain,
    cq: &CompletionQueue,
    mut qp: QueuePair<RawPacket>,
    dst: [u8; 6],
) -> Result<()> {
    // A send only reads its buffer, so the region needs no access flags. 60 bytes is the
    // shortest Ethernet frame (the device appends the frame check sequence).
    let mut frame = pd.allocate(60, AccessFlags::empty())?;
    let bytes = frame.bytes_mut();
    bytes[..6].copy_from_slice(&dst);
    bytes[6..12].copy_from_slice(&port_mac(ctx)?);
    bytes[12..14].copy_from_slice(&ETHER_TYPE.to_be_bytes());
    bytes[14..19].copy_from_slice(b"hello");

    // One doorbell for all the frames.
    let mut batch = unsafe { qp.start_send() };
    for i in 0..FRAMES {
        batch.op().signaled().send(i as u64, &[frame.slice(..)]);
    }
    batch.submit()?;

    let mut sent = 0;
    while sent < FRAMES {
        let mut completions = cq.poll()?;
        while let Some(wc) = completions.next() {
            wc.ok()?;
            sent += 1;
        }
    }
    println!("sent {FRAMES} frames to {dst:02x?}");
    Ok(())
}

/// The MAC address of the network device behind port 1, for the frames to name as their source.
fn port_mac(ctx: &Context) -> Result<[u8; 6]> {
    let netdev = ctx
        .gid_table()?
        .iter()
        .filter(|gid| gid.port_num == 1)
        .find_map(|gid| gid.netdev_name())
        .ok_or("port 1 has no network device")?;
    parse_mac(std::fs::read_to_string(format!("/sys/class/net/{netdev}/address"))?.trim())
}

fn parse_mac(text: &str) -> Result<[u8; 6]> {
    let mut mac = [0u8; 6];
    let mut parts = text.split(':');
    for byte in &mut mac {
        *byte = u8::from_str_radix(parts.next().ok_or("a MAC address has 6 bytes")?, 16)?;
    }
    match parts.next() {
        None => Ok(mac),
        Some(_) => Err("a MAC address has 6 bytes".into()),
    }
}
