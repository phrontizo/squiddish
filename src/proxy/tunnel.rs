use crate::error::{ProxyError, Result};
use crate::proxy::client::MAX_CONNECT_TIMEOUT;
use hyper::upgrade::Upgraded;
use hyper_util::rt::TokioIo;
use socket2::{SockRef, TcpKeepalive};
use std::io::ErrorKind;
use std::net::SocketAddr;
use std::time::Duration;
use tokio::net::TcpStream;
use tokio::time::timeout;

/// Prepare a socket that may stay open for a long time: detect vanished peers, which
/// would otherwise occupy a connection slot forever, and don't delay small writes.
pub fn configure_socket(stream: &TcpStream) {
    let keepalive = TcpKeepalive::new()
        .with_time(Duration::from_secs(60))
        .with_interval(Duration::from_secs(15));
    let result = SockRef::from(stream)
        .set_tcp_keepalive(&keepalive)
        .and_then(|()| stream.set_nodelay(true));
    if let Err(e) = result {
        tracing::debug!("Failed to set socket options: {}", e);
    }
}

/// Connect to a tunnel's target, with the same limits as for HTTP requests.
pub async fn connect(target_addr: &str, limit: Duration) -> Result<TcpStream> {
    let timed_out = || ProxyError::Timeout(format!("connecting to {}", target_addr));
    let failed = |e| ProxyError::Tunnel(format!("Failed to connect to {}: {}", target_addr, e));

    let addrs = timeout(limit, tokio::net::lookup_host(target_addr))
        .await
        .map_err(|_| timed_out())?
        .map_err(failed)?
        .collect::<Vec<_>>();
    connect_to_any(&addrs, limit.min(MAX_CONNECT_TIMEOUT))
        .await
        .map_err(|e| match e.kind() {
            ErrorKind::TimedOut => timed_out(),
            _ => failed(e),
        })
}

/// Try the addresses one after the other. Each gets an equal share of the time, so that one
/// that doesn't answer leaves enough for the next.
async fn connect_to_any(addrs: &[SocketAddr], limit: Duration) -> std::io::Result<TcpStream> {
    let mut error = ErrorKind::AddrNotAvailable.into();
    for addr in addrs {
        match timeout(limit / addrs.len() as u32, TcpStream::connect(addr)).await {
            Ok(Ok(stream)) => return Ok(stream),
            Ok(Err(e)) => error = e,
            Err(_) => error = ErrorKind::TimedOut.into(),
        }
    }
    Err(error)
}

/// Handle HTTPS CONNECT tunneling using a pre-established target connection.
/// Uses copy_bidirectional which correctly handles TCP half-close,
/// ensuring data in both directions is fully drained before closing.
pub async fn handle_connect_tunnel(
    upgraded: Upgraded,
    mut target_stream: TcpStream,
    peer_addr: SocketAddr,
    target_addr: String,
) {
    tracing::info!(
        "Establishing CONNECT tunnel from {} to {}",
        peer_addr,
        target_addr
    );

    let mut client_stream = TokioIo::new(upgraded);

    match tokio::io::copy_bidirectional(&mut client_stream, &mut target_stream).await {
        Ok((from_client, from_target)) => {
            tracing::debug!(
                "Tunnel closed for {} (client->target: {} bytes, target->client: {} bytes)",
                target_addr,
                from_client,
                from_target
            );
        }
        Err(e) => {
            tracing::debug!("Tunnel error for {}: {}", target_addr, e);
        }
    }

    tracing::info!("CONNECT tunnel closed for {}", target_addr);
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;
    use tokio::net::{TcpListener, TcpSocket};

    /// An address that ignores connection attempts, because its queue is full
    async fn unresponsive_listener() -> (TcpListener, Vec<TcpStream>) {
        let socket = TcpSocket::new_v4().unwrap();
        socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let listener = socket.listen(1).unwrap();
        let addr = listener.local_addr().unwrap();
        let mut queue = Vec::new();
        while let Ok(stream) = timeout(Duration::from_millis(200), TcpStream::connect(addr)).await {
            queue.push(stream.unwrap());
        }
        (listener, queue)
    }

    #[tokio::test]
    async fn test_connect_tries_next_address_in_time() {
        let (dead, _queue) = unresponsive_listener().await;
        let live = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let [dead, live] = [&dead, &live].map(|l| l.local_addr().unwrap());

        let limit = Duration::from_millis(600);
        let stream = timeout(limit, connect_to_any(&[dead, live], limit)).await;
        assert_eq!(stream.unwrap().unwrap().peer_addr().unwrap(), live);

        let error = connect(&dead.to_string(), limit).await.unwrap_err();
        assert!(matches!(error, ProxyError::Timeout(_)), "{}", error);
    }
}
