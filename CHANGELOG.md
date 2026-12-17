# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

<!-- next-header -->

## [Unreleased] - ReleaseDate

### Added

### Changed

### Fixed

### Removed



## [0.3.2] - 2026-12-17

### Added

- Selective acks: when packets are missing, acks now also say which later ones arrived, as libudx's do.
  Without them a JS peer waits for a timeout, at least a second, and then sends everything in flight
  again.

### Changed

- All packets that selective acks show to be lost are sent again at once, as the window allows, and
  not one per round trip. This includes ones lost a second time.

### Fixed

- Selective acks from a peer are checked. One packet could claim a range of four billion packets and
  keep the stream busy for minutes, and the last range in each packet was ignored.
- A packet that acks data we never sent is ignored.
- Data from JS is no longer corrupted once a stream is busy. JS (libudx) then probes for a larger
  packet size, up to 1500 bytes. Packets over 1400 were cut short, and the padding of its probes was
  taken for data. So was anything between a packet's header and its data.
- Reading with less room than the next packet needs no longer loses bytes. The part that fit was taken
  off the stream, but the read was reported as still pending. Encrypted connections then failed to
  decrypt and were dropped, often when receiving a lot of data.
- Sockets ask for a 1 MB receive buffer, as libudx does, instead of the system's default. Bursts from a
  fast peer overflowed it, and 50 MB from JS over loopback took 4 to 8 s instead of 0.15 s. Linux
  allows at most `net.core.rmem_max`.

### Removed



## [0.3.1] - 2026-12-06

### Added

- `HalfOpenStreamHandle::poll_first_packet` resolves to the first packet a stream that is not
  connected yet received (`FirstPacket`: who sent it, and which socket it arrived on). A
  holepunching server learns the client's real address this way, as JS does through libudx's
  stream firewall hook.
- `UdxSocket::share_streams_with` puts two sockets' half-open streams in one table, so a packet
  arriving on either finds a stream created on either, as libudx's sockets share one.
  `HalfOpenStreamHandle::connect_on` connects a stream on the socket its first packet arrived
  on. Every socket has an id (`UdxSocket::id`, `UdxSocketId`).
- The README's examples run as doctests.

### Changed

- Clippy now lints the public API too (`avoid-breaking-exported-api = false` in `.clippy.toml`).

### Fixed

- A lost packet no longer waits for the retransmit timeout (at least 1 s), which then resent
  everything in flight. Three duplicate acks retransmit it at once (fast retransmit and NewReno
  recovery, RFC 5681 and 6582), and a loss probe (after RFC 8985) covers losses nothing follows,
  such as the tail of a burst. The congestion window halves into a real slow-start threshold
  (it was a constant). 32 MB over loopback went from 31 to about 440 MB/s in a release build.
- RTT samples came only from retransmitted packets, a sub-millisecond RTT counted as no sample,
  and send times were stamped after their ack could already arrive.
- A stream whose retransmits ran out busy-looped, queueing end packets without bound (a seeder
  whose peer vanished grew to 14 GB). It now drops its unacked data, sends one end packet and
  ends, and the writer sees the first error rather than a reset. A stream ends once its last
  packet goes out instead of at its next timer.
- A half-open stream dropped without connecting kept its socket open forever. Dropping its
  `HalfOpenStreamHandle` now frees it.

### Removed



## [0.3.0] - 2026-11-28

### Added

- `UdxSocket::send_with_ttl` sends a datagram with a per-datagram TTL (IPv4) or hop limit (IPv6). Holepunching uses this to send low-TTL packets that open a mapping on the local NAT but expire before reaching the remote one, which would otherwise see them as a port scan. Stream traffic still uses the default TTL.
- `Transport` trait (`poll_send` / `poll_recv` / `local_addr` / `udp_state`) and `UdxSocket::with_transport`, so a socket can run on a caller-supplied transport, such as a simulated network for testing holepunching, instead of a kernel UDP socket.
- `udp` module re-exports `udx-udp`, so an out-of-tree `Transport` can name `Transmit` and `RecvMeta` without a separate (and possibly mismatched) `udx-udp` dependency.
- Logging for stream creation, half-open connects, stream drops and packets for unknown streams. `create_stream` now warns when it replaces an existing stream with the same local id, which used to happen silently.

### Changed

- `UdxSocket::send` now delegates to `send_with_ttl` with the default TTL. Its signature is unchanged.
- Send batching follows the transport's own `UdpState` rather than the platform's, so non-kernel transports are not handed GSO transmits.
- Replaced the deprecated `AtomicUsize::fetch_update` with `try_update` in stream retransmission.

### Removed



## [0.2.0] - 2025-12-10

### Added

### Changed

### Removed


<!-- next-url -->
[Unreleased]: https://github.com/datrs/async-udx/compare/v0.3.2...HEAD
[0.3.2]: https://github.com/datrs/async-udx/compare/v0.3.1...v0.3.2
[0.3.1]: https://github.com/datrs/async-udx/compare/v0.3.0...v0.3.1
[0.3.0]: https://github.com/datrs/async-udx/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/datrs/async-udx/compare/v0.1.0...v0.2.0
