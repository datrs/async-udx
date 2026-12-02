use std::{io, time::Duration};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use udx::{UdxSocket, UdxStream};

#[tokio::test]
async fn stream_read_write() -> io::Result<()> {
    eprintln!("ok go");
    run().await?;
    // drop(streama);
    // drop(streamb);
    // drop(socka);
    // drop(sockb);
    eprintln!("wait");
    tokio::time::sleep(Duration::from_secs(1)).await;
    eprintln!("done");
    Ok(())
}

async fn run() -> io::Result<()> {
    let ((socka, _sockb), (mut streama, mut streamb)) = create_pair().await?;
    assert_eq!(socka.local_addr().unwrap(), streamb.remote_addr());

    let msg = vec![1, 2, 3];
    streama.write_all(&msg).await?;
    let mut read = vec![0u8; 3];
    streamb.read_exact(&mut read).await?;
    assert_eq!(msg, read);
    eprintln!("now drop");
    Ok(())
}

#[tokio::test]
async fn stream_close() -> io::Result<()> {
    let ((socka, _sockb), (mut streama, mut streamb)) = create_pair().await?;
    assert_eq!(socka.local_addr().unwrap(), streamb.remote_addr());

    // write a message.
    let msg = vec![1, 2, 3];
    streama.write_all(&msg).await?;
    assert_eq!(streama.stats().inflight_packets, 1, "inflight 1 after send");

    // close the stream
    let close = streama.close();
    assert_eq!(
        streama.stats().inflight_packets,
        1,
        "inflight still 1 after send"
    );

    // wait until closing is complete == all packages flushed
    close.await;
    assert_eq!(
        streama.stats().inflight_packets,
        0,
        "inflight 0 after close await"
    );

    // ensure reading on other end still works
    let mut read = vec![0u8; 3];
    let res = streamb.read_exact(&mut read).await;
    let _res = res?;
    assert_eq!(msg, read, "read ok");

    // try to write on closed stream
    let res = streama.write_all(&msg).await;
    assert_eq!(
        res.err().unwrap().kind(),
        io::ErrorKind::ConnectionReset,
        "stream closed"
    );
    // try to read on closed stream
    let res = streama.read(&mut read).await;
    assert_eq!(
        res.err().unwrap().kind(),
        io::ErrorKind::ConnectionReset,
        "stream closed"
    );

    Ok(())
}

async fn create_pair() -> io::Result<((UdxSocket, UdxSocket), (UdxStream, UdxStream))> {
    let socka = UdxSocket::bind("127.0.0.1:0")?;
    let sockb = UdxSocket::bind("127.0.0.1:0")?;
    let addra = socka.local_addr()?;
    let addrb = sockb.local_addr()?;
    let streama = socka.connect(addrb, 1, 2)?;
    let streamb = sockb.connect(addra, 2, 1)?;
    Ok(((socka, sockb), (streama, streamb)))
}

#[tokio::test]
async fn test_sockets() -> io::Result<()> {
    let a = UdxSocket::bind("127.0.0.1:0")?;
    let b = UdxSocket::bind("127.0.0.1:0")?;

    a.send(b.local_addr()?, b"boo");
    let (_sender, msg) = b.recv().await?;
    assert_eq!(msg, b"boo");
    Ok(())
}

#[tokio::test]
async fn test_stream_msg_replayed_on_connect() -> io::Result<()> {
    let aid = 66;
    let bid = 77;
    let a = UdxSocket::bind("127.0.0.1:0")?;
    let b = UdxSocket::bind("127.0.0.1:0")?;

    let mut bstr = b.connect(a.local_addr()?, bid, aid)?;
    bstr.write_all(b"AAA").await?;
    // b"AAA" seen as socket msg bc other stream doesn't exist yet
    let (_, _x) = a.recv().await?;

    let mut astr = a.connect(b.local_addr()?, aid, bid)?;

    bstr.write_all(b"BBB").await?;
    let mut buf = vec![];
    astr.read_buf(&mut buf).await?;
    assert_eq!(&buf, b"AAABBB");
    Ok(())
}

#[tokio::test]
async fn test_halfopen_streams() -> io::Result<()> {
    let aid = 66;
    let bid = 77;
    let a_socket = UdxSocket::bind("127.0.0.1:0")?;
    let b_socket = UdxSocket::bind("127.0.0.1:0")?;

    // `b` creates a stream
    let mut b_stream = b_socket.connect(a_socket.local_addr()?, bid, aid)?;
    // `b_stream` sends a stream message to `a`'s address with `aid`.
    b_stream.write_all(b"AAA").await?;

    let (_, _x) = a_socket.recv().await?;
    // `a` receives socket message, despite `b` sending stream message, because `a` does not yet have a stream with id = `aid`
    assert!(_x != b"AAA");

    let a_half_str = a_socket.create_stream(aid)?;

    b_stream.write_all(b"BBB").await?;

    // b_stream message not seen as socket message to a bc a_stream is half open
    assert!(
        tokio::time::timeout(Duration::from_millis(100), a_socket.recv())
            .await
            .is_err()
    );

    let mut a_stream = a_half_str.connect(b_socket.local_addr()?, bid)?;
    b_stream.write_all(b"CCC").await?;
    // b_stream message not seen as socket message to a bc a_stream is open
    assert!(
        tokio::time::timeout(Duration::from_millis(100), a_socket.recv())
            .await
            .is_err()
    );
    let mut buf = vec![];
    a_stream.read_buf(&mut buf).await?;
    assert_eq!(&buf, b"AAABBBCCC");
    Ok(())
}

/// A side that does not know the other's address can wait for its first packet and connect
/// to wherever that came from, and still reads everything sent before it connected. This is
/// how a holepunching server finds the client: libudx gives JS the same through a stream's
/// `firewall` hook.
#[tokio::test]
async fn a_half_open_stream_learns_its_first_sender() -> io::Result<()> {
    let server_id = 66;
    let client_id = 77;
    let server_socket = UdxSocket::bind("127.0.0.1:0")?;
    let client_socket = UdxSocket::bind("127.0.0.1:0")?;
    let half_open = server_socket.create_stream(server_id)?;

    let waiting =
        std::future::poll_fn(|cx| std::task::Poll::Ready(half_open.poll_first_packet(cx))).await;
    assert!(waiting.is_pending(), "nothing has arrived yet");

    let mut client_stream =
        client_socket.connect(server_socket.local_addr()?, client_id, server_id)?;
    client_stream.write_all(b"before").await?;

    // The deadline checked first: `timeout`, or an unbiased `select!`, polls the waiting
    // future again when the deadline wakes the task, which would hide a missing wake-up
    // behind a delay.
    let first_sender = tokio::select! {
        biased;
        () = tokio::time::sleep(Duration::from_millis(500)) => {
            panic!("the client's packet never woke the waiting server")
        }
        first = std::future::poll_fn(|cx| half_open.poll_first_packet(cx)) => first?,
    };
    assert_eq!(first_sender.from, client_socket.local_addr()?);
    assert_eq!(first_sender.arrived_on, server_socket.id());

    let mut server_stream = half_open.connect(first_sender.from, client_id)?;
    client_stream.write_all(b" and after").await?;
    let mut read = vec![0u8; b"before and after".len()];
    server_stream.read_exact(&mut read).await?;
    assert_eq!(read, b"before and after");

    server_stream.write_all(b"reply").await?;
    let mut reply = vec![0u8; 5];
    client_stream.read_exact(&mut reply).await?;
    assert_eq!(reply, b"reply");
    Ok(())
}

/// Once its stream has connected through another handle with the same local id, a handle has
/// no half-open stream left to report on.
#[tokio::test]
async fn a_half_open_stream_connected_elsewhere_reports_an_error() -> io::Result<()> {
    let socket = UdxSocket::bind("127.0.0.1:0")?;
    let stale = socket.create_stream(5)?;
    let other = socket.create_stream(5)?;
    let _connected = other.connect("127.0.0.1:9".parse().unwrap(), 6)?;
    let polled =
        std::future::poll_fn(|cx| std::task::Poll::Ready(stale.poll_first_packet(cx))).await;
    assert!(matches!(polled, std::task::Poll::Ready(Err(_))));
    Ok(())
}

/// Sockets that share half-open streams find each other's: a stream waiting on one hears a
/// packet that arrives on the other, says which socket it came in on, and connects there.
/// A holepunching server needs this, as JS's gets it from libudx's one stream table per udx
/// instance: it waits on a socket of its own, and a client may still reach its main socket.
#[tokio::test]
async fn a_half_open_stream_hears_its_first_packet_on_another_socket_of_its_group() -> io::Result<()>
{
    let (server_id, client_id) = (66, 77);
    let main = UdxSocket::bind("127.0.0.1:0")?;
    let pooled = UdxSocket::bind("127.0.0.1:0")?;
    pooled.share_streams_with(&main);
    let half_open = pooled.create_stream(server_id)?;

    let client_socket = UdxSocket::bind("127.0.0.1:0")?;
    let mut client_stream = client_socket.connect(main.local_addr()?, client_id, server_id)?;
    client_stream.write_all(b"to the main socket").await?;

    let first = tokio::select! {
        biased;
        () = tokio::time::sleep(Duration::from_millis(500)) => {
            panic!("a packet on the main socket never reached the pooled socket's stream")
        }
        first = std::future::poll_fn(|cx| half_open.poll_first_packet(cx)) => first?,
    };
    assert_eq!(first.from, client_socket.local_addr()?);
    assert_eq!(first.arrived_on, main.id(), "arrived on the main socket");

    let mut server_stream = half_open.connect_on(&main, first.from, client_id)?;
    let mut read = vec![0u8; b"to the main socket".len()];
    server_stream.read_exact(&mut read).await?;
    assert_eq!(read, b"to the main socket");
    server_stream.write_all(b"from the main socket").await?;
    let mut reply = vec![0u8; b"from the main socket".len()];
    client_stream.read_exact(&mut reply).await?;
    assert_eq!(reply, b"from the main socket");
    Ok(())
}

/// Without sharing, a socket's half-open streams are its own: a packet for one arriving on
/// another socket goes to that socket's owner as an unknown datagram.
#[tokio::test]
async fn without_sharing_a_half_open_stream_does_not_hear_another_socket() -> io::Result<()> {
    let main = UdxSocket::bind("127.0.0.1:0")?;
    let pooled = UdxSocket::bind("127.0.0.1:0")?;
    let half_open = pooled.create_stream(66)?;
    let client_socket = UdxSocket::bind("127.0.0.1:0")?;
    let mut client_stream = client_socket.connect(main.local_addr()?, 77, 66)?;
    client_stream.write_all(b"to the main socket").await?;

    let (from, _) = tokio::time::timeout(Duration::from_secs(1), main.recv()).await??;
    assert_eq!(
        from,
        client_socket.local_addr()?,
        "handed to the main socket's owner"
    );
    let polled =
        std::future::poll_fn(|cx| std::task::Poll::Ready(half_open.poll_first_packet(cx))).await;
    assert!(polled.is_pending());
    Ok(())
}

/// A stream connects only on a socket it shares half-open streams with.
#[tokio::test]
async fn connecting_on_a_socket_outside_the_group_is_refused() -> io::Result<()> {
    let socket = UdxSocket::bind("127.0.0.1:0")?;
    let stranger = UdxSocket::bind("127.0.0.1:0")?;
    let half_open = socket.create_stream(5)?;
    let refused = half_open.connect_on(&stranger, "127.0.0.1:9".parse().unwrap(), 6);
    assert!(matches!(refused, Err(e) if e.kind() == io::ErrorKind::InvalidInput));
    Ok(())
}
