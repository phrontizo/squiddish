mod client;
mod handler;
mod policy;
mod streaming;
mod tunnel;

use crate::cache::TieredCache;
use crate::config::Config;
use crate::error::{ProxyError, Result};
use client::create_client;
use handler::ProxyHandler;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::rt::{TokioIo, TokioTimer};
use std::future::Future;
use std::io::ErrorKind;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::sync::{watch, Semaphore};
use tunnel::configure_socket;

/// How long active requests and downloads may take to finish after a shutdown signal.
/// Shorter than the 10 seconds after which `docker stop` kills the process.
const SHUTDOWN_GRACE_PERIOD: Duration = Duration::from_secs(8);

/// Upper limit for receiving request headers, including idle time between requests
const MAX_HEADER_READ_TIMEOUT: Duration = Duration::from_secs(30);

/// Resolves on SIGINT (Ctrl+C) or SIGTERM (docker stop, systemd).
async fn shutdown_signal() {
    let interrupt = async {
        if let Err(e) = tokio::signal::ctrl_c().await {
            tracing::error!("Failed to listen for SIGINT: {}", e);
            std::future::pending::<()>().await;
        }
    };

    #[cfg(unix)]
    let terminate = async {
        use tokio::signal::unix::{signal, SignalKind};
        match signal(SignalKind::terminate()) {
            Ok(mut stream) => {
                stream.recv().await;
            }
            Err(e) => {
                tracing::error!("Failed to listen for SIGTERM: {}", e);
                std::future::pending::<()>().await;
            }
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = interrupt => {}
        _ = terminate => {}
    }
}

pub struct ProxyServer {
    config: Config,
    cache: Arc<TieredCache>,
}

impl ProxyServer {
    pub async fn new(config: Config) -> Result<Self> {
        // Initialize cache
        let cache = TieredCache::new(
            config.cache.memory_size,
            config.cache.cache_dir.clone(),
            config.cache.disk_size,
        )
        .await?;

        Ok(Self {
            config,
            cache: Arc::new(cache),
        })
    }

    pub async fn run(self) -> Result<()> {
        let address = &self.config.bind_addr;
        let listener = TcpListener::bind(address)
            .await
            .map_err(|e| ProxyError::Network(format!("Failed to listen on {}: {}", address, e)))?;
        self.serve(listener).await
    }

    /// Serve using a pre-bound listener (used by tests to avoid port races)
    pub async fn serve(self, listener: TcpListener) -> Result<()> {
        self.serve_until(listener, shutdown_signal()).await
    }

    async fn serve_until(
        self,
        listener: TcpListener,
        shutdown: impl Future<Output = ()>,
    ) -> Result<()> {
        tracing::info!("Proxy server listening on {}", listener.local_addr()?);

        let config = Arc::new(self.config.clone());
        let semaphore = Arc::new(Semaphore::new(config.security.max_connections));
        // Create a single HTTP client shared across all connections for proper connection pooling
        let timeout = Duration::from_secs(config.security.timeout_seconds);
        let shared_client = create_client(timeout);
        let header_read_timeout = MAX_HEADER_READ_TIMEOUT.min(timeout);

        // Every connection and background download holds a receiver, so the channel also
        // tells when all are done. Tunnels don't: they can stay open forever.
        let (shutdown_tx, shutdown_rx) = watch::channel(());
        tokio::pin!(shutdown);

        loop {
            let (stream, peer_addr) = tokio::select! {
                result = listener.accept() => match result {
                    Ok(connection) => connection,
                    Err(e) => {
                        tracing::error!("Failed to accept connection: {}", e);
                        // Errors other than a client that already gave up persist (e.g.
                        // out of file descriptors); don't spin until they are resolved.
                        if !matches!(
                            e.kind(),
                            ErrorKind::ConnectionAborted | ErrorKind::ConnectionReset
                        ) {
                            tokio::time::sleep(Duration::from_millis(100)).await;
                        }
                        continue;
                    }
                },
                _ = &mut shutdown => break,
            };

            let permit = match semaphore.clone().try_acquire_owned() {
                Ok(p) => Arc::new(p),
                Err(_) => {
                    tracing::warn!(
                        "Max connections ({}) reached, rejecting {}",
                        config.security.max_connections,
                        peer_addr
                    );
                    continue;
                }
            };

            tracing::debug!("New connection from {}", peer_addr);
            configure_socket(&stream);

            let handler = ProxyHandler::new(
                self.cache.clone(),
                config.clone(),
                shared_client.clone(),
                peer_addr,
                permit,
                shutdown_rx.clone(),
            );
            let mut shutdown_rx = shutdown_rx.clone();

            tokio::spawn(async move {
                let service = service_fn(move |req| {
                    let handler = handler.clone();
                    async move { handler.handle(req).await }
                });

                let connection = http1::Builder::new()
                    .preserve_header_case(true)
                    .title_case_headers(true)
                    .timer(TokioTimer::new())
                    .header_read_timeout(header_read_timeout)
                    .serve_connection(TokioIo::new(stream), service)
                    .with_upgrades();
                tokio::pin!(connection);

                let result = tokio::select! {
                    result = connection.as_mut() => result,
                    _ = shutdown_rx.changed() => {
                        // Finish the current request, then close
                        connection.as_mut().graceful_shutdown();
                        connection.await
                    }
                };
                match result {
                    // Idle and vanished clients are part of normal operation
                    Err(e) if e.is_timeout() || e.is_incomplete_message() => {
                        tracing::debug!("Connection from {} closed: {}", peer_addr, e);
                    }
                    Err(e) => {
                        tracing::warn!("Error serving connection from {}: {}", peer_addr, e);
                    }
                    Ok(()) => {}
                }
            });
        }

        tracing::info!("Shutting down, waiting for active requests and downloads");
        drop(listener);
        drop(shutdown_rx);
        let _ = shutdown_tx.send(());
        if tokio::time::timeout(SHUTDOWN_GRACE_PERIOD, shutdown_tx.closed())
            .await
            .is_err()
        {
            tracing::warn!("Aborting requests and downloads that are still active");
        }

        Ok(())
    }
}
