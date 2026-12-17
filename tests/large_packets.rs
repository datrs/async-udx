//! Receiving packets larger than the ones we send. JS (libudx) starts with 1200 bytes per packet and,
//! once a stream is busy, probes for more, up to 1500 including the IP and UDP headers. A probe is a
//! data packet with padding between its header and its data.

use std::{
    io::{BufRead, BufReader},
    net::UdpSocket,
    path::Path,
    process::{Child, Command, Stdio},
    time::Duration,
};

use tokio::{io::AsyncReadExt, time::timeout};
use udx::UdxSocket;

/// How long to wait for data before the test fails instead of hanging.
const PATIENCE: Duration = Duration::from_secs(20);

/// The largest UDP payload JS sends: 1500, less the IPv4 and UDP headers.
const LARGEST_PACKET: usize = 1500 - 28;

/// Different for every byte nearby, so that missing or extra ones show.
fn contents(length: usize) -> Vec<u8> {
    (0..length).map(|index| (index % 251) as u8).collect()
}

/// A packet with the data flag, for stream 1.
fn data_packet(seq: u32, padding_length: u8, data: &[u8]) -> Vec<u8> {
    let mut packet = vec![255, 1, 1, padding_length];
    // Stream id, receive window, sequence number and acknowledgement.
    for field in [1, 1 << 20, seq, 0] {
        packet.extend(u32::to_le_bytes(field));
    }
    packet.extend(vec![0xee; padding_length.into()]);
    packet.extend(data);
    packet
}

#[tokio::test]
async fn padded_and_largest_packets_arrive_whole() {
    let socket = UdxSocket::bind("127.0.0.1:0").unwrap();
    let sender = UdpSocket::bind("127.0.0.1:0").unwrap();
    let mut stream = socket.connect(sender.local_addr().unwrap(), 1, 1).unwrap();

    let largest_data_length = LARGEST_PACKET - 20;
    let data = contents(100 + 2 * largest_data_length);
    let (padded, rest) = data.split_at(100);
    let (largest, next_largest) = rest.split_at(largest_data_length);
    let packets = [
        data_packet(0, 32, padded),
        // Padding longer than the packet makes it invalid, so it is ignored.
        data_packet(1, 255, &[])[..30].to_vec(),
        data_packet(1, 0, largest),
        data_packet(2, 0, next_largest),
    ];
    for packet in packets {
        sender
            .send_to(&packet, socket.local_addr().unwrap())
            .unwrap();
    }

    let mut received = vec![0; data.len()];
    timeout(PATIENCE, stream.read_exact(&mut received))
        .await
        .expect("timed out")
        .unwrap();
    assert!(received == data, "the data is not what was sent");
}

/// JS sends in bursts, and what does not fit in the receive buffer is lost.
#[tokio::test]
async fn a_burst_before_the_socket_is_read_arrives_whole() {
    // More than fit in Linux's default buffer (90), fewer than in the largest many systems allow.
    const PACKET_COUNT: u32 = 150;
    let socket = UdxSocket::bind("127.0.0.1:0").unwrap();
    let sender = UdpSocket::bind("127.0.0.1:0").unwrap();
    let mut stream = socket.connect(sender.local_addr().unwrap(), 1, 1).unwrap();

    let data = contents(LARGEST_PACKET - 20);
    // This test has one thread, so the socket is first read at the `await` below.
    for seq in 0..PACKET_COUNT {
        sender
            .send_to(&data_packet(seq, 0, &data), socket.local_addr().unwrap())
            .unwrap();
    }

    let mut received = vec![0; data.len() * PACKET_COUNT as usize];
    timeout(Duration::from_secs(5), stream.read_exact(&mut received))
        .await
        .expect("timed out, so packets were lost")
        .unwrap();
    assert!(received == data.repeat(PACKET_COUNT as usize));
}

/// A read used to lose the bytes it got if it had no room for the rest of the packet.
#[tokio::test]
async fn packets_larger_than_the_read_buffer_arrive_whole() {
    let socket = UdxSocket::bind("127.0.0.1:0").unwrap();
    let sender = UdpSocket::bind("127.0.0.1:0").unwrap();
    let mut stream = socket.connect(sender.local_addr().unwrap(), 1, 1).unwrap();

    let data = contents(2000);
    for (seq, part) in (0..).zip(data.chunks(1000)) {
        sender
            .send_to(&data_packet(seq, 0, part), socket.local_addr().unwrap())
            .unwrap();
    }

    let mut received: Vec<u8> = Vec::new();
    while received.len() < data.len() {
        let mut buffer = [0; 300];
        let length = timeout(Duration::from_secs(5), stream.read(&mut buffer))
            .await
            .expect("timed out, so bytes were lost")
            .unwrap();
        received.extend(&buffer[..length]);
    }
    assert!(received == data, "the data is not what was sent");
}

/// Stops Node.js when the test ends, however it does.
struct Sender(Child);

impl Drop for Sender {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// Needs Node.js and npm. The first run installs `tests/js`'s packages.
#[tokio::test(flavor = "multi_thread")]
async fn megabytes_from_js_arrive_whole() {
    const BYTE_COUNT: usize = 5_000_000;
    let js_dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/js");
    if !js_dir.join("node_modules/udx-native").exists() {
        let npm = Command::new("npm")
            .arg("install")
            .current_dir(&js_dir)
            .status()
            .expect("could not run npm");
        assert!(npm.success(), "npm install failed");
    }

    let socket = UdxSocket::bind("127.0.0.1:0").unwrap();
    let mut node = Command::new("node")
        .arg("send.js")
        .arg(socket.local_addr().unwrap().port().to_string())
        .arg(BYTE_COUNT.to_string())
        .current_dir(&js_dir)
        .stdout(Stdio::piped())
        .spawn()
        .expect("could not run node");
    let mut node_says = BufReader::new(node.stdout.take().unwrap()).lines();
    let _sender = Sender(node);
    let mut next_number = || -> usize { node_says.next().unwrap().unwrap().parse().unwrap() };

    let js_address = format!("127.0.0.1:{}", next_number()).parse().unwrap();
    let mut stream = socket.connect(js_address, 1, 1).unwrap();
    let mut received = vec![0; BYTE_COUNT];
    timeout(PATIENCE, stream.read_exact(&mut received))
        .await
        .expect("timed out")
        .unwrap();

    let first_wrong = received
        .iter()
        .zip(contents(BYTE_COUNT))
        .position(|(received, sent)| *received != sent);
    assert_eq!(first_wrong, None, "index of the first wrong byte");
    let js_packet_size = next_number();
    assert!(
        js_packet_size > 1400,
        "JS only sent packets of {js_packet_size} bytes, so this tested nothing"
    );
}
