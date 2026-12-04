//! A stream whose peer vanishes mid-transfer gives up, and then goes quiet.
//!
//! The peer here never answers, as when its process was killed: the sender's data is never
//! acked, its retransmits run out, and the stream fails with "Max retransmits reached
//! without ack". After that the stream must stop sending. It used to busy-loop instead, queueing
//! another end-of-stream packet on every poll, which filled the socket's unbounded send queue at
//! gigabytes a minute until the process was killed for running out of memory.

use std::io;
use std::time::{Duration, Instant};

use tokio::io::AsyncWriteExt;
use udx::UdxSocket;

/// How long the sender may take to notice its peer is gone.
const GIVE_UP_WITHIN: Duration = Duration::from_secs(30);
/// How long the failed stream is watched for packets it should no longer send.
const WATCHED_AFTER_FAILING: Duration = Duration::from_secs(1);
/// Packets a failed stream may still send while watched: its end-of-stream packet, with room to
/// spare. The busy loop sent hundreds of thousands in a second.
const PACKETS_ALLOWED_AFTER_FAILING: usize = 10;

#[tokio::test(flavor = "multi_thread")]
async fn a_stream_whose_peer_vanishes_fails_and_then_stops_sending() -> io::Result<()> {
    let sender_socket = UdxSocket::bind("127.0.0.1:0")?;
    // A peer that never answers, as when its process was killed: a socket stays bound to its
    // address, so no "port unreachable" comes back either.
    let silent_peer = std::net::UdpSocket::bind("127.0.0.1:0")?;
    let mut sending = sender_socket.connect(silent_peer.local_addr()?, 1, 2)?;

    // Keep writing until the stream fails: the peer never acks, so the writes stall and the
    // retransmits run out.
    let started = Instant::now();
    let chunk = vec![7u8; 64 * 1024];
    let error = loop {
        match tokio::time::timeout_at((started + GIVE_UP_WITHIN).into(), sending.write_all(&chunk))
            .await
        {
            Err(_elapsed) => panic!("the stream did not fail within {GIVE_UP_WITHIN:?}"),
            Ok(Ok(())) => continue,
            Ok(Err(error)) => break error,
        }
    };
    assert_eq!(error.kind(), io::ErrorKind::TimedOut, "{error}");

    let packets_when_failed = sending.stats().tx_packets;
    tokio::time::sleep(WATCHED_AFTER_FAILING).await;
    let packets_after_failing = sending.stats().tx_packets - packets_when_failed;
    assert!(
        packets_after_failing <= PACKETS_ALLOWED_AFTER_FAILING,
        "the failed stream sent {packets_after_failing} more packets in {WATCHED_AFTER_FAILING:?}"
    );
    Ok(())
}
