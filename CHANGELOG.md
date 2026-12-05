# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

<!-- next-header -->

## [Unreleased] - ReleaseDate

### Added

### Changed

- Breaking: `HalfOpenStreamHandle::poll_first_packet` takes `cx: &Context` instead of
  `&mut Context`; it only registers the waker. Callers holding a `&mut Context` pass it unchanged.
- Clippy now lints the public API too (`avoid-breaking-exported-api = false` in `.clippy.toml`).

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
[Unreleased]: https://github.com/datrs/async-udx/compare/v0.3.0...HEAD
[0.3.0]: https://github.com/datrs/async-udx/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/datrs/async-udx/compare/v0.1.0...v0.2.0
