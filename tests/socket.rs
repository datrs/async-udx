use std::io;
use udx::UdxSocket;

#[tokio::test]
async fn socket_dgrams() -> io::Result<()> {
    let socka = UdxSocket::bind("127.0.0.1:0")?;
    let sockb = UdxSocket::bind("127.0.0.1:0")?;

    let msg = "hi!".as_bytes();
    socka.send(sockb.local_addr()?, msg);
    let (_from, buf) = sockb.recv().await?;
    assert_eq!(&buf, msg);

    Ok(())
}

/// Dropping every handle closes the socket: its driver finishes and the port is freed.
///
/// Whether the port can be bound again is the one outside view of that. This is the control
/// for the test below, showing the check works when nothing is leaked.
#[tokio::test]
async fn a_dropped_socket_frees_its_port() -> io::Result<()> {
    let socket = UdxSocket::bind("127.0.0.1:0")?;
    let addr = socket.local_addr()?;
    drop(socket);

    assert!(
        port_freed(addr).await,
        "a socket nobody holds should have released {addr}"
    );
    Ok(())
}

/// A stream that was created but never connected must not keep its socket alive. This is
/// what a connection attempt that never got a reply leaves behind, and before the handle
/// cleaned up after itself, every one of them leaked a socket.
#[tokio::test]
async fn a_half_open_stream_dropped_unconnected_frees_its_socket() -> io::Result<()> {
    let socket = UdxSocket::bind("127.0.0.1:0")?;
    let addr = socket.local_addr()?;
    let half_open = socket.create_stream(1)?;
    drop(half_open);
    drop(socket);

    assert!(
        port_freed(addr).await,
        "an abandoned half-open stream kept {addr} bound"
    );
    Ok(())
}

/// The same for a stream waiting in a table shared with another socket, which outlives
/// the socket the stream was created on.
#[tokio::test]
async fn a_shared_half_open_stream_dropped_unconnected_frees_its_socket() -> io::Result<()> {
    let main = UdxSocket::bind("127.0.0.1:0")?;
    let pooled = UdxSocket::bind("127.0.0.1:0")?;
    pooled.share_streams_with(&main);
    let addr = pooled.local_addr()?;
    let half_open = pooled.create_stream(1)?;
    drop(half_open);
    drop(pooled);

    assert!(
        port_freed(addr).await,
        "an abandoned shared half-open stream kept {addr} bound"
    );
    drop(main);
    Ok(())
}

/// Whether `addr` can be bound again within a short while. The socket's driver runs on its
/// own task, so closing is not instant.
async fn port_freed(addr: std::net::SocketAddr) -> bool {
    for _ in 0..50 {
        if std::net::UdpSocket::bind(addr).is_ok() {
            return true;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    false
}
