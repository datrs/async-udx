//! Uniform interface to send/recv UDP packets with ECN information.
use std::{
    io,
    net::{IpAddr, Ipv6Addr, SocketAddr},
    sync::atomic::{AtomicUsize, Ordering},
    time::{Duration, Instant},
};

use socket2::SockRef;
use tracing::{debug, warn};

mod proto;
pub use proto::{EcnCodepoint, Transmit};

macro_rules! ready {
    ($e:expr $(,)?) => {
        match $e {
            std::task::Poll::Ready(t) => t,
            std::task::Poll::Pending => return std::task::Poll::Pending,
        }
    };
}

#[cfg(unix)]
mod cmsg;
#[cfg(unix)]
#[path = "unix.rs"]
mod imp;

// No ECN support
#[cfg(not(unix))]
#[path = "fallback.rs"]
mod imp;

pub use imp::UdpSocket;

/// Number of UDP packets to send/receive at a time
pub const BATCH_SIZE: usize = imp::BATCH_SIZE;

/// Receive buffer sizes to ask the system for, the first it accepts. The same as libudx's.
const RECEIVE_BUFFER_SIZES: [usize; 4] = [1024 * 1024, 512 * 1024, 256 * 1024, 208 * 1024];

/// Let more packets wait to be read. Those that do not fit are lost, and the default, 208 kB on
/// Linux, is less than peers send in one burst. This is a limit, not memory taken up front.
fn enlarge_receive_buffer(socket: &std::net::UdpSocket) -> io::Result<()> {
    let socket = SockRef::from(socket);
    let default_size = socket.recv_buffer_size()?;
    // Too much is an error on macOS. Linux gives what it can instead, at most `net.core.rmem_max`.
    for size in RECEIVE_BUFFER_SIZES {
        if size <= default_size || socket.set_recv_buffer_size(size).is_ok() {
            break;
        }
    }
    let size = socket.recv_buffer_size()?;
    if size < RECEIVE_BUFFER_SIZES[0] {
        debug!(
            size,
            "the system limits the receive buffer, bursts of packets may be lost"
        );
    }
    Ok(())
}

/// The capabilities a UDP socket suppports on a certain platform
#[derive(Debug)]
pub struct UdpState {
    max_gso_segments: AtomicUsize,
}

impl UdpState {
    pub fn new() -> Self {
        imp::udp_state()
    }

    /// State reporting a caller-chosen GSO limit instead of probing the platform.
    ///
    /// For transports that are not a kernel socket and so have no platform to probe. A
    /// simulated network wants `1`, which stops the sender from building multi-segment
    /// transmits it would then have to split apart again.
    pub fn with_max_gso_segments(max_gso_segments: usize) -> Self {
        Self {
            max_gso_segments: AtomicUsize::new(max_gso_segments),
        }
    }

    /// The maximum amount of segments which can be transmitted if a platform
    /// supports Generic Send Offload (GSO).
    ///
    /// This is 1 if the platform doesn't support GSO. Subject to change if errors are detected
    /// while using GSO.
    #[inline]
    pub fn max_gso_segments(&self) -> usize {
        self.max_gso_segments.load(Ordering::Relaxed)
    }
}

impl Default for UdpState {
    fn default() -> Self {
        Self::new()
    }
}

#[derive(Debug, Copy, Clone)]
pub struct RecvMeta {
    pub addr: SocketAddr,
    pub len: usize,
    pub ecn: Option<EcnCodepoint>,
    /// The destination IP address which was encoded in this datagram
    pub dst_ip: Option<IpAddr>,
}

impl Default for RecvMeta {
    /// Constructs a value with arbitrary fields, intended to be overwritten
    fn default() -> Self {
        Self {
            addr: SocketAddr::new(Ipv6Addr::UNSPECIFIED.into(), 0),
            len: 0,
            ecn: None,
            dst_ip: None,
        }
    }
}

/// Log at most 1 IO error per minute
const IO_ERROR_LOG_INTERVAL: Duration = std::time::Duration::from_secs(60);

/// Logs a warning message when sendmsg fails
///
/// Logging will only be performed if at least [`IO_ERROR_LOG_INTERVAL`]
/// has elapsed since the last error was logged.
fn log_sendmsg_error(
    last_send_error: &mut Instant,
    err: impl core::fmt::Debug,
    transmit: &Transmit,
) {
    let now = Instant::now();
    if now.saturating_duration_since(*last_send_error) > IO_ERROR_LOG_INTERVAL {
        *last_send_error = now;
        warn!(
            "sendmsg error: {:?}, Transmit: {{ destination: {:?}, src_ip: {:?}, enc: {:?}, len: {:?}, segment_size: {:?} }}",
            err,
            transmit.destination,
            transmit.src_ip,
            transmit.ecn,
            transmit.contents.len(),
            transmit.segment_size
        );
    }
}

/// The README's examples, compiled and run as doctests.
#[cfg(doctest)]
#[doc = include_str!("../README.md")]
struct ReadmeDoctests;
