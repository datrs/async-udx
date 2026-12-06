# udx-udp

[![crates.io](https://img.shields.io/crates/v/udx-udp.svg)](https://crates.io/crates/udx-udp)
[![docs.rs](https://docs.rs/udx-udp/badge.svg)](https://docs.rs/udx-udp)

The UDP socket layer under [`udx`](https://crates.io/crates/udx): a Tokio UDP socket that sends
and receives datagrams in batches (`sendmmsg`/`recvmmsg`, and GSO where the platform has it),
with ECN bits and a per-datagram TTL. Most users want `udx` itself.

## Example

```rust
use std::{future::poll_fn, io::IoSliceMut};
use udx_udp::{RecvMeta, Transmit, UdpSocket, UdpState};

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let mut sender = UdpSocket::from_std(std::net::UdpSocket::bind("127.0.0.1:0")?)?;
    let receiver = UdpSocket::from_std(std::net::UdpSocket::bind("127.0.0.1:0")?)?;

    let transmit = Transmit {
        destination: receiver.local_addr()?,
        ecn: None,
        contents: b"hello".to_vec(),
        segment_size: None,
        src_ip: None,
        ttl: 64,
    };
    let state = UdpState::new();
    poll_fn(|cx| sender.poll_send(&state, cx, std::slice::from_ref(&transmit))).await?;

    let mut buffer = [0; 1500];
    let mut meta = [RecvMeta::default()];
    let received = poll_fn(|cx| {
        receiver.poll_recv(cx, &mut [IoSliceMut::new(&mut buffer)], &mut meta)
    })
    .await?;
    assert_eq!(received, 1);
    assert_eq!(&buffer[..meta[0].len], b"hello");
    Ok(())
}
```

## Origin

Copied from [quinn-udp](https://github.com/quinn-rs/quinn) at revision
`16769e3fa9c8f366d6cdb49808e0d4fa83b88930`, then changed:

- `Transmit` and `EcnCodepoint` moved here from `quinn-proto` (the `proto` module), so this
  crate does not depend on it.
- `Transmit::ttl`, sent as an `IP_TTL` / `IPV6_HOPLIMIT` control message.
- `UdpState::with_max_gso_segments`, for transports that are not kernel sockets.

## License

MIT OR Apache-2.0
