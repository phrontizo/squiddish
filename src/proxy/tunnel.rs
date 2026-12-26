use hyper::upgrade::Upgraded;
use hyper_util::rt::TokioIo;
use socket2::{SockRef, TcpKeepalive};
use std::net::SocketAddr;
use std::time::Duration;
use tokio::net::TcpStream;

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
