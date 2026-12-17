//! A stream recovers lost packets without waiting for the retransmit timeout, which is at least
//! a second: by fast retransmit after duplicate acks, by retransmitting the next hole on a
//! partial ack, and by a loss probe when nothing comes back. Selective acks tell the sender what did
//! arrive, so that it only sends the rest again.
//!
//! One side runs on a transport that drops exactly the data packets a test names, by sequence
//! number and attempt, so each case is deterministic. Each transfer must finish well inside one
//! retransmit timeout.

mod js_sender;

use std::collections::{BTreeSet, HashMap, HashSet};
use std::io::{self, IoSliceMut};
use std::net::{SocketAddr, UdpSocket as PlainSocket};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use js_sender::{JsSender, contents};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use udx::udp::{RecvMeta, Transmit, UdpSocket, UdpState};
use udx::{Transport, UdxSocket};

/// Data packets carry this flag in the third header byte (`UDX_HEADER_DATA`).
const HEADER_DATA_FLAG: u8 = 1;
/// And those with selective acks this one (`UDX_HEADER_SACK`).
const HEADER_SACK_FLAG: u8 = 4;
/// Payload bytes per data packet (`UDX_MAX_DATA_SIZE`).
const DATA_BYTES_PER_PACKET: usize = 1380;
const TRANSFER_BYTES: usize = 1024 * 1024;
/// Half the shortest retransmit timeout: a transfer that needed one takes longer than this.
const WITHOUT_A_RETRANSMIT_TIMEOUT: Duration = Duration::from_millis(500);

/// Uses a real socket, but silently drops the data packets in `drops`, sent or received: sequence
/// number to how many of its transmissions to drop.
#[derive(Debug)]
struct DroppingTransport {
    inner: UdpSocket,
    drops: Arc<Mutex<HashMap<u32, usize>>>,
}

impl DroppingTransport {
    fn bind(drops: HashMap<u32, usize>) -> io::Result<Self> {
        Ok(Self {
            inner: UdpSocket::from_std(std::net::UdpSocket::bind("127.0.0.1:0")?)?,
            drops: Arc::new(Mutex::new(drops)),
        })
    }

    /// Whether to drop this datagram, counting it against its sequence number's drops.
    fn should_drop(&self, contents: &[u8]) -> bool {
        if contents.len() < 20 || contents[2] & HEADER_DATA_FLAG == 0 {
            return false;
        }
        let seq = u32::from_le_bytes(contents[12..16].try_into().unwrap());
        let mut drops = self.drops.lock().unwrap();
        match drops.get_mut(&seq) {
            Some(remaining) if *remaining > 0 => {
                *remaining -= 1;
                true
            }
            _ => false,
        }
    }
}

impl Transport for DroppingTransport {
    fn poll_send(
        &mut self,
        state: &UdpState,
        cx: &mut Context<'_>,
        transmits: &[Transmit],
    ) -> Poll<io::Result<usize>> {
        // One datagram per transmit (no GSO, see `udp_state`), sent one at a time so any can
        // be left out. A dropped datagram counts as sent.
        let mut handled = 0;
        for transmit in transmits {
            if self.should_drop(&transmit.contents) {
                handled += 1;
                continue;
            }
            match self
                .inner
                .poll_send(state, cx, std::slice::from_ref(transmit))
            {
                Poll::Ready(Ok(0)) | Poll::Pending => break,
                Poll::Ready(Ok(_)) => handled += 1,
                Poll::Ready(Err(error)) if handled == 0 => return Poll::Ready(Err(error)),
                Poll::Ready(Err(_)) => break,
            }
        }
        if handled == 0 {
            Poll::Pending
        } else {
            Poll::Ready(Ok(handled))
        }
    }

    fn poll_recv(
        &self,
        cx: &mut Context<'_>,
        bufs: &mut [IoSliceMut<'_>],
        meta: &mut [RecvMeta],
    ) -> Poll<io::Result<usize>> {
        // One at a time, so that any can be left out.
        loop {
            match self.inner.poll_recv(cx, &mut bufs[..1], &mut meta[..1]) {
                Poll::Ready(Ok(1)) if self.should_drop(&bufs[0][..meta[0].len]) => {}
                result => return result,
            }
        }
    }

    fn local_addr(&self) -> io::Result<SocketAddr> {
        self.inner.local_addr()
    }

    fn udp_state(&self) -> UdpState {
        UdpState::with_max_gso_segments(1)
    }
}

/// Send [`TRANSFER_BYTES`] from a socket on a [`DroppingTransport`] to a plain one, check
/// they all arrive in order, and return how long it took.
async fn transfer_dropping(drops: HashMap<u32, usize>) -> io::Result<Duration> {
    let sender = UdxSocket::with_transport(DroppingTransport::bind(drops)?);
    let receiver = UdxSocket::bind("127.0.0.1:0")?;
    let mut sending = sender.connect(receiver.local_addr()?, 1, 2)?;
    let mut receiving = receiver.connect(sender.local_addr()?, 2, 1)?;

    let message: Vec<u8> = (0..TRANSFER_BYTES).map(|i| (i % 251) as u8).collect();
    let started = Instant::now();
    let write = {
        let message = message.clone();
        tokio::spawn(async move { sending.write_all(&message).await.map(|()| sending) })
    };
    let mut received = vec![0u8; TRANSFER_BYTES];
    tokio::time::timeout(Duration::from_secs(10), receiving.read_exact(&mut received))
        .await
        .expect("the transfer did not finish within 10 s")?;
    let elapsed = started.elapsed();
    let _sending = write.await.unwrap()?;
    assert!(received == message, "the bytes arrived wrong");
    Ok(elapsed)
}

/// The last data packet's sequence number in a [`TRANSFER_BYTES`] transfer.
fn last_seq() -> u32 {
    (TRANSFER_BYTES.div_ceil(DATA_BYTES_PER_PACKET) - 1) as u32
}

fn assert_no_retransmit_timeout(case: &str, elapsed: Duration) {
    assert!(
        elapsed < WITHOUT_A_RETRANSMIT_TIMEOUT,
        "{case}: took {elapsed:?}, as long as waiting for a retransmit timeout"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn one_lost_packet_is_fast_retransmitted() -> io::Result<()> {
    let elapsed = transfer_dropping(HashMap::from([(50, 1)])).await?;
    assert_no_retransmit_timeout("one lost packet", elapsed);
    Ok(())
}

/// Ten packets in a row.
#[tokio::test(flavor = "multi_thread")]
async fn a_burst_of_lost_packets_is_recovered() -> io::Result<()> {
    let elapsed = transfer_dropping((100..110).map(|seq| (seq, 1)).collect()).await?;
    assert_no_retransmit_timeout("a burst of ten lost packets", elapsed);
    Ok(())
}

/// The fast retransmission is lost too, so no more duplicate acks are coming: the loss probe
/// sends it again.
#[tokio::test(flavor = "multi_thread")]
async fn a_lost_retransmission_is_sent_again_by_the_loss_probe() -> io::Result<()> {
    let elapsed = transfer_dropping(HashMap::from([(50, 2)])).await?;
    assert_no_retransmit_timeout("a lost retransmission", elapsed);
    Ok(())
}

/// The last packets of the transfer: nothing comes after them to produce duplicate acks.
#[tokio::test(flavor = "multi_thread")]
async fn lost_packets_at_the_end_are_sent_again_by_the_loss_probe() -> io::Result<()> {
    let last = last_seq();
    let elapsed = transfer_dropping((last - 4..=last).map(|seq| (seq, 1)).collect()).await?;
    assert_no_retransmit_timeout("the last five packets lost", elapsed);
    Ok(())
}

/// A packet for stream 1 with the data flag if `data` is not empty, and the selective acks given.
fn packet(seq: u32, ack: u32, selective_acks: &[(u32, u32)], data: &[u8]) -> Vec<u8> {
    let data_flag = if data.is_empty() { 0 } else { HEADER_DATA_FLAG };
    let sack_flag = if selective_acks.is_empty() {
        0
    } else {
        HEADER_SACK_FLAG
    };
    let mut packet = vec![255, 1, data_flag | sack_flag, 0];
    // Stream id, receive window, sequence number and acknowledgement.
    for field in [1, 1 << 20, seq, ack] {
        packet.extend(u32::to_le_bytes(field));
    }
    for (start, end) in selective_acks {
        packet.extend(start.to_le_bytes());
        packet.extend(end.to_le_bytes());
    }
    packet.extend(data);
    packet
}

/// A packet's sequence number, acknowledgement, and selective acks if it has any.
fn parse(packet: &[u8]) -> (u32, u32, Vec<(u32, u32)>) {
    let number = |bytes: &[u8]| u32::from_le_bytes(bytes.try_into().unwrap());
    let selective_acks = if packet[2] & HEADER_SACK_FLAG == 0 {
        vec![]
    } else {
        packet[20..]
            .chunks(8)
            .map(|range| (number(&range[..4]), number(&range[4..])))
            .collect()
    };
    (
        number(&packet[12..16]),
        number(&packet[16..20]),
        selective_acks,
    )
}

#[tokio::test(flavor = "multi_thread")]
async fn packets_that_arrived_after_a_gap_are_selectively_acked() -> io::Result<()> {
    let socket = UdxSocket::bind("127.0.0.1:0")?;
    let peer = PlainSocket::bind("127.0.0.1:0")?;
    peer.set_read_timeout(Some(Duration::from_secs(5)))?;
    let _stream = socket.connect(peer.local_addr()?, 1, 1)?;

    let mut acks = vec![];
    for seq in [0, 2, 3, 5, 4, 1] {
        peer.send_to(&packet(seq, 0, &[], b"data"), socket.local_addr()?)?;
        let mut reply = [0; 1500];
        let length = peer.recv(&mut reply)?;
        let (_, ack, selective_acks) = parse(&reply[..length]);
        acks.push((ack, selective_acks));
    }
    let expected = [
        (1, vec![]),
        (1, vec![(2, 3)]),
        (1, vec![(2, 4)]),
        (1, vec![(2, 4), (5, 6)]),
        (1, vec![(2, 6)]),
        (6, vec![]),
    ];
    assert_eq!(acks, expected);
    Ok(())
}

/// Two packets are sent, and the peer says it has only the second.
#[tokio::test(flavor = "multi_thread")]
async fn selectively_acked_packets_are_not_sent_again() -> io::Result<()> {
    let socket = UdxSocket::bind("127.0.0.1:0")?;
    let peer = PlainSocket::bind("127.0.0.1:0")?;
    let mut stream = socket.connect(peer.local_addr()?, 1, 1)?;
    stream.write_all(&[7; 2 * DATA_BYTES_PER_PACKET]).await?;

    let mut buffer = [0; 1500];
    peer.set_read_timeout(Some(Duration::from_secs(5)))?;
    for expected_seq in 0..2 {
        let length = peer.recv(&mut buffer)?;
        assert_eq!(parse(&buffer[..length]).0, expected_seq);
    }
    // The first two ranges make no sense, and must neither be believed nor take long.
    let selective_acks = [(0, 0), (2, u32::MAX), (1, 2)];
    peer.send_to(&packet(0, 0, &selective_acks, &[]), socket.local_addr()?)?;

    // Long enough for loss probes and a retransmit timeout.
    let until = Instant::now() + Duration::from_millis(1500);
    let mut sent_again = vec![];
    peer.set_read_timeout(Some(Duration::from_millis(100)))?;
    while Instant::now() < until {
        if let Ok(length) = peer.recv(&mut buffer)
            && buffer[2] & HEADER_DATA_FLAG != 0
        {
            sent_again.push(parse(&buffer[..length]).0);
        }
    }
    assert!(!sent_again.is_empty(), "the lost packet was not sent again");
    assert!(
        sent_again.iter().all(|seq| *seq == 0),
        "sent again: {sent_again:?}"
    );
    Ok(())
}

/// The peer loses four packets, and does not ack the ones sent again, so none can wait for another.
#[tokio::test(flavor = "multi_thread")]
async fn all_lost_packets_are_sent_again_at_once() -> io::Result<()> {
    let lost = [20, 22, 23, 26];
    let socket = UdxSocket::bind("127.0.0.1:0")?;
    let peer = PlainSocket::bind("127.0.0.1:0")?;
    peer.set_read_timeout(Some(Duration::from_millis(100)))?;
    let mut stream = socket.connect(peer.local_addr()?, 1, 1)?;
    let write = tokio::spawn(async move {
        let _ = stream.write_all(&[7; 60 * DATA_BYTES_PER_PACKET]).await;
        stream
    });

    let mut arrived = BTreeSet::new();
    let mut seen = HashSet::new();
    let mut sent_again = BTreeSet::new();
    let mut buffer = [0; 1500];
    let until = Instant::now() + WITHOUT_A_RETRANSMIT_TIMEOUT;
    while Instant::now() < until && sent_again.len() < lost.len() {
        let Ok(length) = peer.recv(&mut buffer) else {
            continue;
        };
        let seq = parse(&buffer[..length]).0;
        let is_first_time = seen.insert(seq);
        if lost.contains(&seq) {
            if !is_first_time {
                sent_again.insert(seq);
            }
            continue;
        }
        arrived.insert(seq);
        let ack = (0..).find(|seq| !arrived.contains(seq)).unwrap();
        // One range per packet is as valid as joining them.
        let selective_acks: Vec<_> = arrived.range(ack..).map(|seq| (*seq, seq + 1)).collect();
        peer.send_to(&packet(0, ack, &selective_acks, &[]), socket.local_addr()?)?;
    }
    write.abort();
    assert_eq!(sent_again, BTreeSet::from(lost));
    Ok(())
}

/// Without selective acks, JS waits for a timeout, at least a second, after most losses. How many
/// packets it sends again is not checked: without the delay of a real network, our acks can come too
/// late for it.
#[tokio::test(flavor = "multi_thread")]
async fn js_recovers_lost_packets_without_a_timeout() -> io::Result<()> {
    const BYTE_COUNT: usize = 5_000_000;
    // Single packets, and a burst.
    let drops: HashMap<u32, usize> = [300, 1200, 2000]
        .into_iter()
        .chain(800..820)
        .map(|seq| (seq, 1))
        .collect();

    let transport = DroppingTransport::bind(drops)?;
    let drops_left = Arc::clone(&transport.drops);
    let socket = UdxSocket::with_transport(transport);
    let mut js = JsSender::start(socket.local_addr()?.port(), BYTE_COUNT);
    let mut stream = socket.connect(([127, 0, 0, 1], js.port).into(), 1, 1)?;
    let mut received = vec![0; BYTE_COUNT];
    tokio::time::timeout(Duration::from_secs(20), stream.read_exact(&mut received))
        .await
        .expect("timed out")?;

    assert!(received == contents(BYTE_COUNT), "the bytes arrived wrong");
    assert!(drops_left.lock().unwrap().values().all(|left| *left == 0));
    let stats = js.stats_when_done();
    assert_eq!(stats.timeouts, 0, "{stats:?}");
    Ok(())
}
