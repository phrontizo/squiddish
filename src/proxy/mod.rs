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

/// Resolves on SIGINT (Ctrl+C) or SIGTERM (docker stop, systemd). The signals are caught
/// from the time of the call, not only when the future is polled.
#[cfg(unix)]
fn shutdown_signal() -> Result<impl Future<Output = ()>> {
    use tokio::signal::unix::{signal, SignalKind};
    let mut interrupt = signal(SignalKind::interrupt())?;
    let mut terminate = signal(SignalKind::terminate())?;
    Ok(async move {
        tokio::select! {
            _ = interrupt.recv() => {}
            _ = terminate.recv() => {}
        }
    })
}

#[cfg(not(unix))]
fn shutdown_signal() -> Result<impl Future<Output = ()>> {
    Ok(async {
        if let Err(e) = tokio::signal::ctrl_c().await {
            tracing::error!("Failed to listen for Ctrl+C: {}", e);
            std::future::pending::<()>().await;
        }
    })
}

pub struct ProxyServer {
    config: Config,
    cache: Arc<TieredCache>,
}

impl ProxyServer {
    pub async fn new(config: Config) -> Result<Self> {
        tracing::info!("Loading cache from {}", config.cache.cache_dir.display());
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

    /// Load the cache and serve until SIGINT or SIGTERM.
    pub async fn run(config: Config) -> Result<()> {
        // First of all: as process 1 of a container, signals are ignored without a handler,
        // and loading a large cache takes a while
        let shutdown = shutdown_signal()?;
        tokio::pin!(shutdown);
        let server = tokio::select! {
            server = Self::new(config) => server?,
            _ = &mut shutdown => return Ok(()),
        };

        let address = &server.config.bind_addr;
        let listener = TcpListener::bind(address)
            .await
            .map_err(|e| ProxyError::Network(format!("Failed to listen on {}: {}", address, e)))?;
        server.serve_until(listener, shutdown).await
    }

    /// Serve using a pre-bound listener (used by tests to avoid port races)
    pub async fn serve(self, listener: TcpListener) -> Result<()> {
        self.serve_until(listener, shutdown_signal()?).await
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
