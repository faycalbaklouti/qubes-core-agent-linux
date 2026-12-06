//! What qvm-connect-udp and qubes.ConnectUDP share: the frames on the qrexec
//! stream, and pacing of the datagrams they send to local receivers.
//!
//! Each frame carries one UDP datagram: an association id (u32), the payload
//! length (u16), both big-endian, and the payload. Each sender of the
//! listener is an association, with its own source port in the target qube.
//! The listener does not use an id again within a call, so it never gives a
//! reply to an association it has dropped to another sender. Id 0 is for
//! control: its payload is the id of an association the listener has
//! dropped.

use bytes::{Buf, BufMut, BytesMut};
use futures_util::{FutureExt, StreamExt};
use socket2::{Domain, Protocol, SockRef, Socket, Type};
use std::collections::HashMap;
use std::io::{self, ErrorKind, Read};
use std::net::{Ipv4Addr, SocketAddr, UdpSocket};
use std::os::unix::io::AsRawFd;
use std::time::{Duration, Instant};
use tokio::io::{AsyncRead, Interest};
use tokio_util::codec::{FramedRead, LengthDelimitedCodec};

pub mod batch;

/// The largest UDP payload over IPv4.
pub const MAX_PAYLOAD: usize = 65507;
/// The id of control frames.
pub const CONTROL: u32 = 0;
/// Frames written to the qrexec stream at once.
pub const BATCH: usize = 256 * 1024;
/// Most associations of one call. Each takes a source port in the target.
pub const MAX_ASSOCIATIONS: usize = 4096;

fn codec() -> LengthDelimitedCodec {
    LengthDelimitedCodec::builder()
        .length_field_offset(4)
        .length_field_length(2)
        .length_adjustment(6)
        .num_skip(0)
        .max_frame_length(MAX_PAYLOAD)
        .new_codec()
}

pub fn put_frame(out: &mut BytesMut, id: u32, payload: &[u8]) {
    out.reserve(6 + payload.len());
    out.put_u32(id);
    out.put_u16(payload.len() as u16);
    out.put_slice(payload);
}

/// The id and payload of a frame from codec().
fn split_frame(mut frame: BytesMut) -> (u32, BytesMut) {
    let id = frame.get_u32();
    frame.advance(2);
    (id, frame)
}

/// A port given in decimal, from 1 to 65535.
pub fn parse_port(s: &str) -> io::Result<u16> {
    match s.parse::<u16>() {
        Ok(port) if port != 0 && port.to_string() == s => Ok(port),
        _ => Err(io::Error::new(ErrorKind::InvalidInput, format!("invalid port: {s}"))),
    }
}

/// Lets datagrams wait in the socket while the qrexec stream is busy. Linux
/// caps the size at net.core.rmem_max.
pub fn set_recv_buffer(udp: &UdpSocket) -> io::Result<()> {
    SockRef::from(udp).set_recv_buffer_size(4 * 1024 * 1024)
}

/// How long a receiver that makes no room is waited for.
const PATIENCE: Duration = Duration::from_millis(250);
/// How long a full receiver is looked at without a pause.
const SPIN: Duration = Duration::from_millis(2);
const SOCK_DIAG_BY_FAMILY: u16 = 20;
const INET_DIAG_SKMEMINFO: u16 = 7;
const LOOPBACK_IFINDEX: u32 = 1;

struct Receiver {
    used: u64,
    size: u64,
    cookie: u64,
}

/// Loopback UDP has no flow control: a datagram for a socket whose receive
/// buffer is full is dropped. Qrexec delivers datagrams in bursts, which
/// would overflow the buffer of a receiver that keeps up with the rate they
/// were sent at. So datagrams to a receiver on the loopback interface go
/// only while that socket's buffer has room for them: the pacer asks the
/// kernel (sock_diag, which needs no privilege) how full it is, and asks
/// again, and waits, once the room it reported is used up. A receiver that
/// makes no room for PATIENCE gets datagrams without waiting, as with plain
/// UDP, until it has room again.
pub struct Pacer {
    diag: Option<Socket>,
    seq: u32,
    /// Since when each full receiver, by socket cookie, has had no room.
    stalled: HashMap<u64, Instant>,
    /// The room the receiver of the last datagram had, less what was sent
    /// to it since, by source and destination: datagrams that fit go
    /// without asking.
    room: Option<(SocketAddr, SocketAddr, u64)>,
}

impl Pacer {
    pub fn new() -> Self {
        let mut pacer = Self { diag: None, seq: 0, stalled: HashMap::new(), room: None };
        pacer.diag = Socket::new(Domain::from(libc::AF_NETLINK), Type::DGRAM,
                                 Some(Protocol::from(libc::NETLINK_SOCK_DIAG)))
            .and_then(|s| s.set_read_timeout(Some(Duration::from_millis(100))).map(|_| s))
            .ok();
        // Without udp_diag the kernel finds no socket at all, after trying
        // to load the module every time: then the pacer is off.
        let probe = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0));
        let own = probe.as_ref().ok().and_then(|s| s.local_addr().ok());
        if !matches!(own, Some(own) if pacer.receiver(own, own).is_some()) {
            pacer.diag = None;
        }
        pacer
    }

    /// Sends a run of datagrams from "udp", bound to "from", to "to", in as
    /// few calls as the receiver has room for.
    pub async fn send(&mut self, udp: &tokio::net::UdpSocket, from: SocketAddr, to: SocketAddr,
                      run: &[(u32, BytesMut)]) {
        // Others may have sent to the receiver since the last answer.
        self.room = None;
        let mut ready: Vec<&[u8]> = Vec::with_capacity(run.len());
        for (_, datagram) in run {
            if !self.reserve(from, to, datagram.len()) {
                send_now(udp, to, &ready).await;
                ready.clear();
                self.wait(from, to, datagram.len()).await;
            }
            ready.push(datagram);
        }
        send_now(udp, to, &ready).await;
    }

    /// Takes room for a datagram of "len" bytes from "from" to "to" from what
    /// the last answer of the kernel left, without asking it again. False if
    /// that is not enough: then wait() asks.
    fn reserve(&mut self, from: SocketAddr, to: SocketAddr, len: usize) -> bool {
        if self.diag.is_none() || !unmap(to).ip().is_loopback() {
            return true;
        }
        match self.room.as_mut() {
            Some((src, dst, room)) if (*src, *dst) == (from, to) && *room >= batch::charge(to, len) => {
                *room -= batch::charge(to, len);
                true
            }
            _ => false,
        }
    }

    /// Waits until a datagram of "len" bytes from "from" to "to" fits into
    /// the buffer of the socket that receives it.
    async fn wait(&mut self, from: SocketAddr, to: SocketAddr, len: usize) {
        let need = batch::charge(to, len);
        self.room = None;
        let started = Instant::now();
        while let Some(r) = self.receiver(from, to) {
            // An empty buffer takes a datagram of any size.
            if r.used == 0 || r.used + need <= r.size {
                self.stalled.remove(&r.cookie);
                self.room = Some((from, to, r.size.saturating_sub(r.used + need)));
                return;
            }
            if self.stalled.len() > MAX_ASSOCIATIONS {
                self.stalled.clear();
            }
            if self.stalled.entry(r.cookie).or_insert_with(Instant::now).elapsed() >= PATIENCE {
                return;
            }
            // A receiver that reads makes room within microseconds, much
            // sooner than a timer fires: look again soon for a while,
            // leaving the processor to the receiver in between.
            if started.elapsed() < SPIN {
                std::thread::yield_now();
                tokio::task::yield_now().await;
            } else {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        }
    }

    /// The local socket that receives UDP datagrams from "from" to "to", if
    /// there is one and the kernel tells.
    fn receiver(&mut self, from: SocketAddr, to: SocketAddr) -> Option<Receiver> {
        let diag = self.diag.as_ref()?;
        let (family, src, dst) = match (unmap(from), unmap(to)) {
            (SocketAddr::V4(f), SocketAddr::V4(t)) => (libc::AF_INET, f.ip().octets().to_vec(), t.ip().octets().to_vec()),
            (SocketAddr::V6(f), SocketAddr::V6(t)) => (libc::AF_INET6, f.ip().octets().to_vec(), t.ip().octets().to_vec()),
            _ => return None,
        };
        self.seq = self.seq.wrapping_add(1);
        // struct nlmsghdr, then struct inet_diag_req_v2 asking for the
        // socket's memory use (INET_DIAG_SKMEMINFO).
        let mut req = Vec::with_capacity(72);
        req.extend_from_slice(&72u32.to_ne_bytes());
        req.extend_from_slice(&SOCK_DIAG_BY_FAMILY.to_ne_bytes());
        req.extend_from_slice(&(libc::NLM_F_REQUEST as u16).to_ne_bytes());
        req.extend_from_slice(&self.seq.to_ne_bytes());
        req.extend_from_slice(&0u32.to_ne_bytes());
        req.extend_from_slice(&[family as u8, libc::IPPROTO_UDP as u8, 1 << (INET_DIAG_SKMEMINFO - 1), 0]);
        req.extend_from_slice(&u32::MAX.to_ne_bytes());
        // struct inet_diag_sockid: the kernel finds the socket a datagram
        // from src to dst reaches, as when it delivers one.
        req.extend_from_slice(&from.port().to_be_bytes());
        req.extend_from_slice(&to.port().to_be_bytes());
        for addr in [src, dst] {
            let mut field = [0u8; 16];
            field[..addr.len()].copy_from_slice(&addr);
            req.extend_from_slice(&field);
        }
        req.extend_from_slice(&LOOPBACK_IFINDEX.to_ne_bytes());
        req.extend_from_slice(&[0xff; 8]);
        diag.send(&req).ok()?;
        let mut buf = [0u8; 512];
        loop {
            let n = (&*diag).read(&mut buf).ok()?;
            let msg = &buf[..n];
            // An answer that came after an earlier question timed out.
            if n >= 16 && u32_at(msg, 8) != self.seq {
                continue;
            }
            // Anything else is an error, such as ENOENT for no socket.
            if n < 88 || u16_at(msg, 4) != SOCK_DIAG_BY_FAMILY {
                return None;
            }
            // struct inet_diag_msg holds the socket's cookie; its
            // attributes follow it.
            let cookie = u64::from(u32_at(msg, 60)) | u64::from(u32_at(msg, 64)) << 32;
            let mut at = 88;
            while at + 12 <= n {
                let len = usize::from(u16_at(msg, at));
                if len < 4 {
                    return None;
                }
                if u16_at(msg, at + 2) == INET_DIAG_SKMEMINFO && len >= 12 {
                    // SK_MEMINFO_RMEM_ALLOC and SK_MEMINFO_RCVBUF.
                    return Some(Receiver { used: u32_at(msg, at + 4).into(), size: u32_at(msg, at + 8).into(), cookie });
                }
                at += (len + 3) & !3;
            }
            return None;
        }
    }
}

impl Default for Pacer {
    fn default() -> Self {
        Self::new()
    }
}

/// The frames of a qrexec stream, taken in batches.
pub struct Frames<S> {
    stream: FramedRead<S, LengthDelimitedCodec>,
    error: Option<io::Error>,
}

impl<S: AsyncRead + Unpin> Frames<S> {
    pub fn new(stream: S) -> Self {
        Self { stream: FramedRead::with_capacity(stream, codec(), BATCH), error: None }
    }

    /// Waits for a frame, then takes the frames that have come after it, up
    /// to 256 or BATCH bytes, into "taken". False at the end of the stream.
    /// An error after some frames comes with the next call, so that those
    /// frames still go out.
    pub async fn next_batch(&mut self, taken: &mut Vec<(u32, BytesMut)>) -> io::Result<bool> {
        taken.clear();
        if let Some(e) = self.error.take() {
            return Err(e);
        }
        let mut bytes = match self.stream.next().await {
            Some(frame) => {
                let frame = frame?;
                let len = frame.len();
                taken.push(split_frame(frame));
                len
            }
            None => return Ok(false),
        };
        while taken.len() < 256 && bytes < BATCH {
            match self.stream.next().now_or_never() {
                Some(Some(Ok(frame))) => {
                    bytes += frame.len();
                    taken.push(split_frame(frame));
                }
                Some(Some(Err(e))) => {
                    self.error = Some(e);
                    break;
                }
                _ => break,
            }
        }
        Ok(true)
    }
}

/// The frames, in runs of one id.
pub fn runs(frames: &[(u32, BytesMut)]) -> impl Iterator<Item = &[(u32, BytesMut)]> {
    let mut rest = frames;
    std::iter::from_fn(move || {
        let id = rest.first()?.0;
        let (run, after) = rest.split_at(rest.iter().take_while(|(i, _)| *i == id).count());
        rest = after;
        Some(run)
    })
}

async fn send_now(udp: &tokio::net::UdpSocket, to: SocketAddr, datagrams: &[&[u8]]) {
    let (mut sent, mut failed) = (0, false);
    while sent < datagrams.len() {
        match udp.try_io(Interest::WRITABLE, || batch::send(udp.as_raw_fd(), to, &datagrams[sent..])) {
            Ok(n) => (sent, failed) = (sent + n, false),
            Err(e) if e.kind() == ErrorKind::WouldBlock => {
                if udp.writable().await.is_err() {
                    return;
                }
            }
            // An error (such as a refusal) can be that of an earlier
            // datagram, and then this one is not sent yet: it is tried
            // again once. Lost, as with plain UDP, if nothing listens.
            Err(_) if !failed => failed = true,
            Err(_) => (sent, failed) = (sent + 1, false),
        }
    }
}

/// An IPv4-mapped IPv6 address as the IPv4 address it is.
pub(crate) fn unmap(addr: SocketAddr) -> SocketAddr {
    match addr {
        SocketAddr::V6(a) => match a.ip().to_ipv4_mapped() {
            Some(ip) => SocketAddr::new(ip.into(), a.port()),
            None => addr,
        },
        _ => addr,
    }
}

fn u16_at(b: &[u8], at: usize) -> u16 {
    u16::from_ne_bytes([b[at], b[at + 1]])
}

fn u32_at(b: &[u8], at: usize) -> u32 {
    u32::from_ne_bytes([b[at], b[at + 1], b[at + 2], b[at + 3]])
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio_util::codec::Decoder;

    #[test]
    fn frames_round_trip() {
        let mut stream = BytesMut::new();
        put_frame(&mut stream, 70000, b"");
        put_frame(&mut stream, 1, &[7; MAX_PAYLOAD]);
        let mut codec = codec();
        let (id, payload) = split_frame(codec.decode(&mut stream).unwrap().unwrap());
        assert_eq!((id, &payload[..]), (70000, &b""[..]));
        let (id, payload) = split_frame(codec.decode(&mut stream).unwrap().unwrap());
        assert_eq!((id, payload.len()), (1, MAX_PAYLOAD));
        assert!(codec.decode(&mut stream).unwrap().is_none());
    }

    #[test]
    fn oversized_frames_are_invalid() {
        let mut stream = BytesMut::new();
        stream.put_u32(1);
        stream.put_u16(MAX_PAYLOAD as u16 + 1);
        assert!(codec().decode(&mut stream).is_err());
    }

    #[test]
    fn frames_before_an_error_still_come() {
        let mut stream = BytesMut::new();
        put_frame(&mut stream, 1, b"a");
        put_frame(&mut stream, 2, b"b");
        stream.put_u32(3);
        stream.put_u16(MAX_PAYLOAD as u16 + 1);
        let mut frames = Frames::new(&stream[..]);
        let mut taken = Vec::new();
        tokio::runtime::Builder::new_current_thread().build().unwrap().block_on(async {
            assert!(frames.next_batch(&mut taken).await.unwrap());
            assert_eq!(taken.iter().map(|(id, _)| *id).collect::<Vec<_>>(), [1, 2]);
            assert!(frames.next_batch(&mut taken).await.is_err());
        });
    }

    #[test]
    fn the_kernel_reports_a_receivers_buffer() {
        let mut pacer = Pacer::new();
        // Without udp_diag the pacer is off, and there is nothing to test.
        if pacer.diag.is_none() {
            return;
        }
        let rx = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let tx = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let (from, to) = (tx.local_addr().unwrap(), rx.local_addr().unwrap());
        let empty = pacer.receiver(from, to).unwrap();
        assert_eq!((empty.used, empty.size), (0, SockRef::from(&rx).recv_buffer_size().unwrap() as u64));
        tx.send_to(&[1; 1000], to).unwrap();
        let used = pacer.receiver(from, to).unwrap();
        assert!(used.used > 1000 && used.cookie == empty.cookie);
        drop(rx);
        assert!(pacer.receiver(from, to).is_none());
    }

    #[test]
    fn ports_are_plain_decimal() {
        assert_eq!(parse_port("53").unwrap(), 53);
        assert_eq!(parse_port("65535").unwrap(), 65535);
        for bad in ["", "0", "053", "+53", "65536", "5x"] {
            assert!(parse_port(bad).is_err(), "{bad}");
        }
    }
}
