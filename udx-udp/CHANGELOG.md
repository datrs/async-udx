# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

<!-- next-header -->

## [Unreleased] - ReleaseDate

### Added

### Changed

- Requires tokio 1.53.3, for `AsyncFd::register`, which replaces the deprecated `AsyncFd::new`.

### Fixed

- Build on macOS again, where `msg_controllen` and `cmsg_len` are `u32`.
- No warnings on Windows (`libc` is now a unix-only dependency) or Android (an unused variable).

### Removed



## [0.3.1] - 2026-12-06

### Added

- The README's example runs as a doctest.

### Changed

- Edition 2024, so building it needs Rust 1.85 or later.

### Removed

- The `error!` log of every failed `sendmmsg`, with its whole batch of transmits, which flooded
  the log ahead of the rate-limited warning that stays. Also leftover commented-out debug lines.



## [0.3.0] - 2026-11-28

### Added

- `Transmit::ttl` sets a per-datagram TTL, sent as an `IP_TTL` (IPv4) or `IPV6_HOPLIMIT` (IPv6) control message. The non-unix fallback sets it as a socket option when the value changes (untested).
- `UdpState::with_max_gso_segments` builds a `UdpState` with a given GSO segment limit, for transports that are not kernel sockets.

### Changed

- **Breaking:** `Transmit` has a new public `ttl` field, so code constructing it with a struct literal must set it.
- Control message buffer grows from 88 to 112 bytes to fit the TTL message.

### Removed



## [0.2.0] - 2025-12-10

### Added

### Changed

### Removed


<!-- next-url -->
[Unreleased]: https://github.com/datrs/async-udx/compare/udx-udp-v0.3.1...HEAD
[0.3.1]: https://github.com/datrs/async-udx/compare/udx-udp-v0.3.0...udx-udp-v0.3.1
[0.3.0]: https://github.com/datrs/async-udx/compare/udx-udp-v0.2.0...udx-udp-v0.3.0
[0.2.0]: https://github.com/datrs/async-udx/compare/v0.1.0...udx-udp-v0.2.0
