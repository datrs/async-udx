use bytes::BytesMut;
use futures::Future;
use std::collections::HashMap;
use std::collections::VecDeque;
use std::fmt;
use std::fmt::Debug;
use std::io;
use std::io::IoSliceMut;
use std::mem::MaybeUninit;
use std::net::IpAddr;
use std::net::Ipv4Addr;
use std::net::SocketAddr;
use std::net::ToSocketAddrs;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::task::Waker;
use std::task::{Context, Poll};
use std::time::Duration;
use std::time::Instant;
use tokio::sync::mpsc::{self, UnboundedReceiver as Receiver, UnboundedSender as Sender};
use tokio::time::Sleep;
use tracing::{debug, trace, warn};

use crate::constants::UDX_DEFAULT_TTL;
use crate::constants::UDX_HEADER_SIZE;
use crate::constants::UDX_MAX_RECEIVED_PACKET_SIZE;
use crate::mutex::Mutex;
use crate::packet::{Dgram, Header, IncomingPacket, PacketSet};
use crate::stream::UdxStream;
use crate::transport::Transport;
use crate::udp::{BATCH_SIZE, RecvMeta, Transmit, UdpSocket, UdpState};

const MAX_LOOP: usize = 60;

const RECV_QUEUE_MAX_LEN: usize = 1024;

#[derive(Debug)]
pub(crate) enum EventIncoming {
    Packet(IncomingPacket),
}

#[derive(Debug)]
pub(crate) enum EventOutgoing {
    Transmit(PacketSet),
    TransmitDgram(Dgram),
    // TransmitOne(PacketRef),
    StreamDropped(u32),
}

#[derive(Debug)]
struct StreamHandle {
    recv_tx: Sender<EventIncoming>,
}

/// Tells sockets apart, for [`FirstPacket::arrived_on`] and [`HalfOpenStreamHandle::connect_on`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct UdxSocketId(u64);

static NEXT_SOCKET_ID: AtomicU64 = AtomicU64::new(0);

/// The half-open streams of a group of sockets, found by local id from any socket in the
/// group. See [`UdxSocket::share_streams_with`].
#[derive(Clone, Debug)]
struct HalfOpenTable(Arc<Mutex<HashMap<u32, HalfOpenStream>>>);

impl HalfOpenTable {
    fn new() -> Self {
        Self(Arc::new(Mutex::new(HashMap::new())))
    }
}

/// The first packet a half-open stream received: where from, and which socket of the group
/// it arrived on. See [`HalfOpenStreamHandle::poll_first_packet`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FirstPacket {
    pub from: SocketAddr,
    pub arrived_on: UdxSocketId,
}

#[derive(Clone, Debug)]
pub struct UdxSocket(Arc<Mutex<UdxSocketInner>>);

impl std::ops::Deref for UdxSocket {
    type Target = Mutex<UdxSocketInner>;
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl UdxSocket {
    pub fn bind_rnd() -> io::Result<Self> {
        Self::bind_port(0)
    }
    pub fn bind_port(port: u16) -> io::Result<Self> {
        let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port);
        Self::bind(addr)
    }
    // TODO FIXME this is not async but requires tokio running. Which will cause a runtime failure.
    // rm this depndence
    /// Create a socket on the given `addr`. Note `addr` is a *local* address normally it would
    /// look like `127.0.0.1:8080` which creates a socket on port `8080`. To connect to any random
    /// port pass `:0` as the port.
    pub fn bind<A: ToSocketAddrs>(addr: A) -> io::Result<Self> {
        Ok(Self::spawn_driving(UdxSocketInner::bind(addr)?))
    }

    /// Run udx over a [`Transport`] of your own rather than a kernel UDP socket.
    ///
    /// Everything above this point is unchanged: the socket, its streams, congestion
    /// control and retransmission all behave exactly as they do on a real socket. Only
    /// where the datagrams go is different.
    pub fn with_transport(transport: impl Transport) -> Self {
        Self::spawn_driving(UdxSocketInner::with_transport(Box::new(transport)))
    }

    fn spawn_driving(inner: UdxSocketInner) -> Self {
        let socket = Self(Arc::new(Mutex::new(inner)));
        let driver = SocketDriver(socket.clone());
        tokio::spawn(async {
            if let Err(e) = driver.await {
                tracing::error!("Socket I/O error: {}", e);
            }
        });
        socket
    }

    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.0.lock("UdxSocket::local_addr").socket.local_addr()
    }

    /// This socket's id, which [`FirstPacket::arrived_on`] reports.
    pub fn id(&self) -> UdxSocketId {
        self.0.lock("UdxSocket::id").id
    }

    /// Look up half-open streams in `other`'s table from now on, so a packet arriving on
    /// either socket finds a half-open stream created on either. Half-open streams this
    /// socket already has move over.
    ///
    /// libudx gives every socket of a udx instance one stream table
    /// (`socket->streams_by_id = &(udx->streams_by_id)`), and JS's hyperdht relies on it: a
    /// server waiting on one socket for a client to punch through still hears a client that
    /// reached it on another. Only half-open streams are shared here, which is what that
    /// needs; a connected stream takes packets on its own socket alone.
    pub fn share_streams_with(&self, other: &UdxSocket) {
        let shared = other
            .0
            .lock("UdxSocket::share_streams_with other")
            .half_open
            .clone();
        let old = std::mem::replace(
            &mut self.0.lock("UdxSocket::share_streams_with").half_open,
            shared.clone(),
        );
        if Arc::ptr_eq(&old.0, &shared.0) {
            return;
        }
        let moved = std::mem::take(&mut *old.0.lock("UdxSocket::share_streams_with old table"));
        shared
            .0
            .lock("UdxSocket::share_streams_with new table")
            .extend(moved);
    }

    fn shares_streams_with(&self, other: &UdxSocket) -> bool {
        let mine = self
            .0
            .lock("UdxSocket::shares_streams_with")
            .half_open
            .clone();
        let theirs = other
            .0
            .lock("UdxSocket::shares_streams_with other")
            .half_open
            .clone();
        Arc::ptr_eq(&mine.0, &theirs.0)
    }

    pub fn create_stream(&self, local_id: u32) -> io::Result<HalfOpenStreamHandle> {
        let table = self.0.lock("UdxSocket::make_stream").half_open.clone();
        let replaced = table.0.lock("UdxSocket::make_stream table").insert(
            local_id,
            HalfOpenStream {
                _keeps_open: self.clone(),
                rx_messages: vec![],
                first_arrival: None,
                first_packet_waker: None,
            },
        );
        // Dropped outside the table's lock: it holds a socket, whose drop may lock.
        let replaced_one = replaced.is_some();
        drop(replaced);
        if replaced_one {
            warn!(
                local_id,
                "create_stream replaced an existing stream with the same local id"
            );
        } else {
            debug!(local_id, "create_stream");
        }
        Ok(HalfOpenStreamHandle {
            socket: self.clone(),
            local_id,
        })
    }
    pub fn connect(
        &self,
        dest: SocketAddr,
        local_id: u32,
        remote_id: u32,
    ) -> io::Result<UdxStream> {
        self.0
            .lock("UdxSocket::connect")
            .connect(dest, local_id, remote_id)
    }

    pub fn stats(&self) -> SocketStats {
        self.0.lock("UdxSocket::stats").stats.clone()
    }

    pub fn send(&self, dest: SocketAddr, buf: &[u8]) {
        self.send_with_ttl(dest, buf, UDX_DEFAULT_TTL)
    }

    /// Send a datagram with a hop budget other than [`send`](Self::send)'s 64: the IPv4 TTL or
    /// IPv6 hop limit. Holepunching uses a low TTL to open a local NAT binding without the
    /// packet reaching the peer.
    pub fn send_with_ttl(&self, dest: SocketAddr, buf: &[u8], ttl: u8) {
        let dgram = Dgram::new(dest, buf.to_vec()).with_ttl(ttl);
        let ev = EventOutgoing::TransmitDgram(dgram);
        self.0.lock("UdxSocket::send").send_tx.send(ev).unwrap();
    }

    pub fn recv(&self) -> RecvFuture {
        RecvFuture(self.clone())
    }
}

pub struct RecvFuture(UdxSocket);
impl Future for RecvFuture {
    type Output = io::Result<(SocketAddr, Vec<u8>)>;
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut socket = self.0.lock("UdxSocket::recv");
        if let Some(dgram) = socket.recv_dgrams.pop_front() {
            if !socket.recv_dgrams.is_empty() {
                cx.waker().wake_by_ref();
            }
            Poll::Ready(Ok((dgram.dest, dgram.buf)))
        } else {
            socket.recv_waker = Some(cx.waker().clone());
            Poll::Pending
        }
    }
}

impl Drop for UdxSocket {
    fn drop(&mut self) {
        // Only the driver is left, shutdown.
        if Arc::strong_count(&self.0) == 2 {
            let mut socket = self.0.lock("UdxSocket::drop");
            socket.has_refs = false;
            if let Some(waker) = socket.drive_waker.take() {
                waker.wake();
            }
        }
    }
}

pub struct SocketDriver(UdxSocket);

impl Future for SocketDriver {
    type Output = io::Result<()>;
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut socket = self.0.lock("UdxSocket::poll_drive");
        let mut should_continue = false;
        should_continue |= socket.poll_recv(cx)?;
        if let Some(send_overflow_timer) = socket.send_overflow_timer.as_mut() {
            match send_overflow_timer.as_mut().poll(cx) {
                Poll::Pending => {}
                Poll::Ready(()) => {
                    log::warn!("send overflow timer clear!");
                    socket.send_overflow_timer = None;
                    should_continue = true;
                }
            }
        } else {
            should_continue |= socket.poll_transmit(cx)?;
        }

        if !should_continue && !socket.has_refs && socket.streams.is_empty() {
            return Poll::Ready(Ok(()));
        }
        if should_continue {
            drop(socket);
            cx.waker().wake_by_ref();
        } else {
            socket.drive_waker = Some(cx.waker().clone());
        }
        Poll::Pending
    }
}

#[derive(Debug)]
pub struct HalfOpenStreamHandle {
    socket: UdxSocket,
    local_id: u32,
}

impl HalfOpenStreamHandle {
    fn table(&self) -> HalfOpenTable {
        self.socket
            .0
            .lock("HalfOpenStreamHandle::table")
            .half_open
            .clone()
    }

    /// The first packet for this stream, once one has arrived: who sent it, and which socket
    /// of the group it came in on.
    ///
    /// Packets that arrive before [`Self::connect`] are kept and replayed into the stream when
    /// it connects. This says where the first of them came from, so that a side that does
    /// not know the other's address yet can connect to wherever its traffic comes from, on
    /// the socket it came in on. Holepunching needs that: the server learns the client's real
    /// address from the client's first packet. libudx gives JS the same through the stream's
    /// `firewall` hook.
    ///
    /// An error if the stream is no longer half-open, which only happens if another stream
    /// was created with the same local id and replaced it.
    pub fn poll_first_packet(&self, cx: &Context<'_>) -> Poll<io::Result<FirstPacket>> {
        let table = self.table();
        let mut streams = table.0.lock("HalfOpenStreamHandle::poll_first_packet");
        let Some(ds) = streams.get_mut(&self.local_id) else {
            return Poll::Ready(Err(io::Error::new(
                io::ErrorKind::NotFound,
                format!("stream {} is no longer half-open", self.local_id),
            )));
        };
        match (ds.rx_messages.first(), ds.first_arrival) {
            (Some(EventIncoming::Packet(packet)), Some(arrived_on)) => {
                Poll::Ready(Ok(FirstPacket {
                    from: packet.from,
                    arrived_on,
                }))
            }
            _ => {
                ds.first_packet_waker = Some(cx.waker().clone());
                Poll::Pending
            }
        }
    }

    /// Connect on the socket the stream was created on.
    pub fn connect(self, dest: SocketAddr, remote_id: u32) -> io::Result<UdxStream> {
        let socket = self.socket.clone();
        self.connect_on(&socket, dest, remote_id)
    }

    /// Connect on `socket`, which must share half-open streams with the one the stream was
    /// created on ([`UdxSocket::share_streams_with`]): typically the socket its first packet
    /// arrived on. JS's `rawStream.connect(socket, ..)` from its `firewall` hook.
    pub fn connect_on(
        self,
        socket: &UdxSocket,
        dest: SocketAddr,
        remote_id: u32,
    ) -> io::Result<UdxStream> {
        if !self.socket.shares_streams_with(socket) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "a stream can only connect on a socket that shares its half-open streams",
            ));
        }
        let table = self.table();
        let Some(mut ds) = table
            .0
            .lock("HalfOpenStreamHandle::connect_on")
            .remove(&self.local_id)
        else {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                format!("stream {} is no longer half-open", self.local_id),
            ));
        };
        let stream = {
            let mut inner = socket.0.lock("HalfOpenStreamHandle::connect_on socket");
            debug!(
                local_id = self.local_id,
                %dest,
                remote_id,
                buffered_packets = ds.rx_messages.len(),
                "half-open stream connect"
            );
            let (recv_tx, recv_rx) = mpsc::unbounded_channel();
            let stream = UdxStream::connect(
                recv_rx,
                inner.send_tx.clone(),
                inner.udp_state.clone(),
                dest,
                remote_id,
                self.local_id,
            );
            // Replay what arrived while half-open, whichever socket it came in on.
            for event in std::mem::take(&mut ds.rx_messages) {
                let _ = recv_tx.send(event);
            }
            inner.streams.insert(
                self.local_id,
                MaybeOpenStream::Open(StreamHandle { recv_tx }),
            );
            stream
        };
        // Outside every lock: it holds a socket, whose drop may lock.
        drop(ds);
        Ok(stream)
    }
}

/// A handle dropped without [`HalfOpenStreamHandle::connect`] takes its stream with it.
///
/// Without this the half-open stream stays in the stream table forever. The entry holds a
/// clone of the socket, so the socket could never close: every connection attempt that never
/// got far enough to connect, such as a handshake with no reply, would leak a whole socket.
impl Drop for HalfOpenStreamHandle {
    fn drop(&mut self) {
        let table = self.table();
        // `connect` consumes the handle, so this also runs after a successful connect, by
        // which point the entry is gone.
        let abandoned = table
            .0
            .lock("HalfOpenStreamHandle::drop")
            .remove(&self.local_id);
        if let Some(abandoned) = abandoned {
            // Outside the lock: it holds a socket, and `UdxSocket::drop` may need to lock.
            drop(abandoned);
            debug!(
                local_id = self.local_id,
                "half-open stream dropped without connecting"
            );
        }
    }
}

#[derive(Debug)]
struct HalfOpenStream {
    /// The socket it was created on, held only so the socket stays open while it waits.
    _keeps_open: UdxSocket,
    rx_messages: Vec<EventIncoming>,
    /// Which socket the first packet arrived on.
    first_arrival: Option<UdxSocketId>,
    /// Whoever is waiting in [`HalfOpenStreamHandle::poll_first_packet`].
    first_packet_waker: Option<Waker>,
}

#[derive(Debug)]
enum MaybeOpenStream {
    Open(StreamHandle),
}

pub struct UdxSocketInner {
    socket: Box<dyn Transport>,
    send_rx: Receiver<EventOutgoing>,
    send_tx: Sender<EventOutgoing>,
    streams: HashMap<u32, MaybeOpenStream>,
    id: UdxSocketId,
    /// Half-open streams, shared with every socket in this one's group.
    half_open: HalfOpenTable,
    outgoing_transmits: VecDeque<Transmit>,
    outgoing_packet_sets: VecDeque<PacketSet>,
    recv_buf: Option<Box<[u8]>>,
    udp_state: Arc<UdpState>,
    stats: SocketStats,
    has_refs: bool,
    drive_waker: Option<Waker>,

    send_overflow_timer: Option<Pin<Box<Sleep>>>,
    recv_dgrams: VecDeque<Dgram>,
    recv_waker: Option<Waker>,
}

impl fmt::Debug for UdxSocketInner {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("UdxSocketInner")
            .field("socket", &self.socket)
            .field("streams", &self.streams)
            .field("pending_transmits", &self.outgoing_transmits.len())
            .field("udp_state", &self.udp_state)
            .field("stats", &self.stats)
            .field("has_refs", &self.has_refs)
            .field("drive_waker", &self.drive_waker)
            .finish()
    }
}

#[derive(Default, Clone, Debug)]
pub struct SocketStats {
    tx_transmits: usize,
    tx_dgrams: usize,
    tx_bytes: usize,
    rx_bytes: usize,
    rx_dgrams: usize,
    tx_window_start: Option<Instant>,
    tx_window_bytes: usize,
    tx_window_dgrams: usize,
}

impl SocketStats {
    fn track_tx(&mut self, transmit: &Transmit) {
        self.tx_bytes += transmit.contents.len();
        self.tx_transmits += 1;
        self.tx_dgrams += transmit.num_segments();
        self.tx_window_bytes += transmit.contents.len();
        self.tx_window_dgrams += transmit.num_segments();
        if self.tx_window_start.is_none() {
            self.tx_window_start = Some(Instant::now());
        }
        if self.tx_window_start.as_ref().unwrap().elapsed() > Duration::from_millis(1000) {
            let elapsed = self
                .tx_window_start
                .as_ref()
                .unwrap()
                .elapsed()
                .as_secs_f32();
            trace!(
                "{} MB/s {} pps",
                self.tx_window_bytes as f32 / (1024. * 1024.) / elapsed,
                self.tx_window_dgrams as f32 / elapsed
            );
            self.tx_window_bytes = 0;
            self.tx_window_dgrams = 0;
            self.tx_window_start = Some(Instant::now());
        }
    }
}

impl UdxSocketInner {
    pub fn bind<A: ToSocketAddrs>(addr: A) -> io::Result<Self> {
        let socket = std::net::UdpSocket::bind(addr)?;
        Ok(Self::with_transport(Box::new(UdpSocket::from_std(socket)?)))
    }

    pub fn with_transport(socket: Box<dyn Transport>) -> Self {
        let (send_tx, send_rx) = mpsc::unbounded_channel();
        let recv_buf = vec![0; UDX_MAX_RECEIVED_PACKET_SIZE * BATCH_SIZE];
        Self {
            // Batching is sized by what the transport says it can do, not by what the
            // platform can do, so a transport that is not a kernel socket is not handed
            // GSO transmits it would have to take apart again.
            udp_state: Arc::new(socket.udp_state()),
            socket,
            send_rx,
            send_tx,
            streams: HashMap::new(),
            id: UdxSocketId(NEXT_SOCKET_ID.fetch_add(1, Ordering::Relaxed)),
            half_open: HalfOpenTable::new(),
            recv_buf: Some(recv_buf.into()),
            outgoing_transmits: VecDeque::with_capacity(BATCH_SIZE),
            outgoing_packet_sets: VecDeque::with_capacity(BATCH_SIZE),
            stats: SocketStats::default(),
            has_refs: true,
            drive_waker: None,
            send_overflow_timer: None,
            recv_waker: None,
            recv_dgrams: VecDeque::new(),
        }
    }

    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.socket.local_addr()
    }

    pub fn connect(
        &mut self,
        dest: SocketAddr,
        local_id: u32,
        remote_id: u32,
    ) -> io::Result<UdxStream> {
        debug!(
            "UdxSocketInner::connect {} [{}] -> {} [{}])",
            self.local_addr().unwrap(),
            local_id,
            dest,
            remote_id
        );
        let (recv_tx, recv_rx) = mpsc::unbounded_channel();
        let stream = UdxStream::connect(
            recv_rx,
            self.send_tx.clone(),
            self.udp_state.clone(),
            dest,
            remote_id,
            local_id,
        );
        let handle = StreamHandle { recv_tx };
        self.streams.insert(local_id, MaybeOpenStream::Open(handle));
        Ok(stream)
    }

    fn poll_transmit(&mut self, cx: &mut Context<'_>) -> io::Result<bool> {
        let mut iters = 0;
        loop {
            iters += 1;
            let mut send_rx_pending = false;
            while self.outgoing_transmits.len() < BATCH_SIZE {
                match Pin::new(&mut self.send_rx).poll_recv(cx) {
                    Poll::Pending => {
                        send_rx_pending = true;
                        break;
                    }
                    Poll::Ready(None) => unreachable!(),
                    Poll::Ready(Some(event)) => match event {
                        EventOutgoing::StreamDropped(local_id) => {
                            debug!(local_id, "stream dropped");
                            let _ = self.streams.remove(&local_id);
                        }
                        EventOutgoing::TransmitDgram(dgram) => {
                            self.outgoing_transmits.push_back(dgram.into_transmit());
                        }
                        EventOutgoing::Transmit(packet_set) => {
                            let transmit = packet_set.to_transmit();
                            trace!("send {:?}", packet_set);
                            self.outgoing_transmits.push_back(transmit);
                            self.outgoing_packet_sets.push_back(packet_set);
                        }
                    },
                }
            }
            if self.outgoing_transmits.is_empty() {
                break Ok(false);
            }

            match self
                .socket
                .poll_send(&self.udp_state, cx, self.outgoing_transmits.as_slices().0)
            {
                Poll::Pending => break Ok(false),
                Poll::Ready(Err(err)) if err.kind() == io::ErrorKind::Interrupted => {
                    // Send overflow! Scale back write rate.
                    self.send_overflow_timer =
                        Some(Box::pin(tokio::time::sleep(Duration::from_millis(20))));
                    log::warn!("send overflow timer set!");
                    break Ok(false);
                }
                Poll::Ready(Err(err)) => break Err(err),
                Poll::Ready(Ok(n)) => {
                    for transmit in self.outgoing_transmits.drain(..n) {
                        self.stats.track_tx(&transmit);
                    }
                    // update packet sent time for data packets.
                    let n = n.min(self.outgoing_packet_sets.len());
                    for packet_set in self.outgoing_packet_sets.drain(..n) {
                        for packet in packet_set.iter_shared() {
                            packet.time_sent.set_now();
                        }
                    }
                }
            }
            if send_rx_pending {
                break Ok(false);
            }
            if iters > 0 {
                break Ok(true);
            }
        }
    }

    fn poll_recv(&mut self, cx: &mut Context<'_>) -> io::Result<bool> {
        let mut metas = [RecvMeta::default(); BATCH_SIZE];
        let mut recv_buf = self.recv_buf.take().unwrap();
        let mut iovs = unsafe { iovectors_from_buf::<BATCH_SIZE>(&mut recv_buf) };

        // process recv
        let mut iters = 0;
        let res = loop {
            iters += 1;
            if iters == MAX_LOOP {
                break Ok(true);
            }
            match self.socket.poll_recv(cx, &mut iovs, &mut metas) {
                Poll::Ready(Ok(msgs)) => {
                    for (meta, buf) in metas.iter().zip(iovs.iter()).take(msgs) {
                        let data: BytesMut = buf[0..meta.len].into();
                        if let Err(data) = self.process_packet(data, meta) {
                            // received invalid header. emit as message on socket.
                            // TODO: Remove the queue and invoke a poll handler directly?
                            self.on_recv_dgram(data, meta);
                        }
                    }
                }
                Poll::Pending => break Ok(false),
                Poll::Ready(Err(e)) => break Err(e),
            }
        };
        self.recv_buf = Some(recv_buf);
        res
    }

    fn on_recv_dgram(&mut self, data: BytesMut, meta: &RecvMeta) {
        if self.recv_dgrams.len() < RECV_QUEUE_MAX_LEN {
            self.recv_dgrams
                .push_back(Dgram::new(meta.addr, data.to_vec()));
            if let Some(waker) = self.recv_waker.take() {
                waker.wake()
            }
        } else {
            drop(data)
        }
    }

    fn process_packet(&mut self, mut data: BytesMut, meta: &RecvMeta) -> Result<(), BytesMut> {
        let local_addr = self.local_addr().unwrap();
        let len = data.len();
        self.stats.rx_bytes += len;
        self.stats.rx_dgrams += 1;

        // try to decode the udx header
        let header = match Header::from_bytes(&data) {
            Ok(header) => header,
            Err(_) => return Err(data),
        };
        let stream_id = header.stream_id;
        trace!(
            to = stream_id,
            "[{}] recv from :{} typ {} seq {} ack {} len {}",
            local_addr.port(),
            meta.addr.port(),
            header.typ,
            header.seq,
            header.ack,
            len
        );
        match self.streams.get_mut(&stream_id) {
            Some(stream) => {
                let _ = data.split_to(UDX_HEADER_SIZE);
                let incoming = IncomingPacket {
                    header,
                    buf: data.into(),
                    read_offset: 0,
                    from: meta.addr,
                };
                let event = EventIncoming::Packet(incoming);
                match stream {
                    MaybeOpenStream::Open(handle) => {
                        if let Err(_p) = handle.recv_tx.send(event) {
                            // stream was dropped.
                            // remove stream?
                            self.streams.remove(&stream_id);
                        }
                    }
                }
            }
            // A half-open stream of any socket in the group: keep the packet for when it
            // connects, and note where the first one arrived.
            None if let Some(ds) = self
                .half_open
                .0
                .lock("UdxSocketInner::process_packet half-open")
                .get_mut(&stream_id) =>
            {
                let _ = data.split_to(UDX_HEADER_SIZE);
                ds.rx_messages.push(EventIncoming::Packet(IncomingPacket {
                    header,
                    buf: data.into(),
                    read_offset: 0,
                    from: meta.addr,
                }));
                ds.first_arrival.get_or_insert(self.id);
                if let Some(waker) = ds.first_packet_waker.take() {
                    waker.wake();
                }
            }
            None => {
                // received packet for nonexisting stream.
                debug!(
                    stream_id,
                    from = %meta.addr,
                    typ = header.typ,
                    seq = header.seq,
                    "packet for unknown stream, handing it back to the socket's owner"
                );
                return Err(data);
            }
        }
        Ok(())
    }
}

pub enum SocketEvent {
    UnknownStream,
}

// Create an array of IO vectors from a buffer.
// Safety: buf has to be longer than N. You may only read from slices that have been written to.
// Taken from: quinn/src/endpoint.rs
unsafe fn iovectors_from_buf<const N: usize>(buf: &mut [u8]) -> [IoSliceMut<'_>; N] {
    let mut iovs = MaybeUninit::<[IoSliceMut; N]>::uninit();
    buf.chunks_mut(buf.len() / N)
        .enumerate()
        .for_each(|(i, buf)| {
            unsafe {
                iovs.as_mut_ptr()
                    .cast::<IoSliceMut>()
                    .add(i)
                    .write(IoSliceMut::new(buf))
            };
        });
    unsafe { iovs.assume_init() }
}
