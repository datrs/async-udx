//! A stream recovers lost packets without waiting for the retransmit timeout, which is at least
//! a second: by fast retransmit after duplicate acks, by retransmitting the next hole on a
//! partial ack, and by a loss probe when nothing comes back.
//!
//! The sender runs on a transport that drops exactly the data packets a test names, by sequence
//! number and attempt, so each case is deterministic. Each transfer must finish well inside one
//! retransmit timeout.

use std::collections::HashMap;
use std::io::{self, IoSliceMut};
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use udx::udp::{RecvMeta, Transmit, UdpSocket, UdpState};
use udx::{Transport, UdxSocket};

/// Data packets carry this flag in the third header byte (`UDX_HEADER_DATA`).
const HEADER_DATA_FLAG: u8 = 1;
/// Payload bytes per data packet (`UDX_MAX_DATA_SIZE`).
const DATA_BYTES_PER_PACKET: usize = 1380;
const TRANSFER_BYTES: usize = 1024 * 1024;
/// Half the shortest retransmit timeout: a transfer that needed one takes longer than this.
const WITHOUT_A_RETRANSMIT_TIMEOUT: Duration = Duration::from_millis(500);

/// Sends through a real socket, but silently drops the data packets in `drops`: sequence number
/// to how many of its transmissions to drop.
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
    fn should_drop(&self, transmit: &Transmit) -> bool {
        let contents = &transmit.contents;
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
            if self.should_drop(transmit) {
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
        self.inner.poll_recv(cx, bufs, meta)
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

/// Ten packets in a row: after the fast retransmit of the first, each partial ack sends the
/// next.
#[tokio::test(flavor = "multi_thread")]
async fn a_burst_of_lost_packets_is_recovered_one_round_trip_each() -> io::Result<()> {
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
