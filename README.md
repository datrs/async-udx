# udx

[![crates.io](https://img.shields.io/crates/v/udx.svg)](https://crates.io/crates/udx)
[![docs.rs](https://docs.rs/udx/badge.svg)](https://docs.rs/udx)

Reliable, multiplexed, congestion-controlled streams over UDP: a Rust port of
[libudx](https://github.com/holepunchto/libudx), wire-compatible with the Node.js version. It
uses Tokio.

## Example

Two sockets, a stream on each connected to the other, and a message sent across:

```rust
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use udx::UdxSocket;

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let socket_a = UdxSocket::bind("127.0.0.1:0")?;
    let socket_b = UdxSocket::bind("127.0.0.1:0")?;

    // A stream is identified by a local id and the id of the stream it talks to.
    let mut stream_a = socket_a.connect(socket_b.local_addr()?, 1, 2)?;
    let mut stream_b = socket_b.connect(socket_a.local_addr()?, 2, 1)?;

    stream_a.write_all(b"hello udx").await?;

    let mut received = [0; 9];
    stream_b.read_exact(&mut received).await?;
    assert_eq!(&received, b"hello udx");
    Ok(())
}
```

Streams implement Tokio's `AsyncRead` and `AsyncWrite`. A socket also sends plain datagrams
(`UdxSocket::send`, `send_with_ttl`) and can run on a transport of your own instead of a kernel
socket (`UdxSocket::with_transport`), for example a simulated network in tests. More in
[`examples/`](examples/).

## Status

Alpha. The wire protocol works and interoperates with Node.js. Some of libudx's congestion
control and its network interface detection are not implemented.

## Development

- [`end-to-end/`](end-to-end/README.md) runs the protocol between the Rust and Node.js
  implementations.
- [`docs/wireshark/`](docs/wireshark/README.md) has a Wireshark dissector for debugging the
  protocol.
- [`udx-udp/`](udx-udp/README.md) is the UDP socket layer underneath.

Contributions are welcome!

## Thanks

This implementation was possible in part due to support from the [NLNet foundation](https://nlnet.nl).

![NLNet logo](https://nlnet.nl/logo/banner-160x60.jpg)
