use crate::error::{ProxyError, Result};
use crate::proxy::streaming::{Activity, LimitedBody};
use bytes::Bytes;
use http_body_util::{Either, Empty};
use hyper::body::{Body, Incoming};
use hyper::{Method, Request, Response};
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::client::legacy::{Client, Error as ClientError};
use hyper_util::rt::TokioExecutor;
use std::error::Error;
use std::future::Future;
use std::io::ErrorKind;
use std::time::Duration;
use tokio::time::{sleep_until, Instant};

type RequestBody = Either<LimitedBody<Incoming>, Empty<Bytes>>;

/// Upper limit for connecting. It is divided among the addresses of a host, so this also
/// determines how soon the second one is tried if the first one doesn't answer.
pub const MAX_CONNECT_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Clone)]
pub struct HttpClient {
    pooled: Client<HttpConnector, RequestBody>,
    /// Opens a new connection for each request
    unpooled: Client<HttpConnector, RequestBody>,
}

pub fn create_client(timeout: Duration) -> HttpClient {
    let mut connector = HttpConnector::new();
    connector.set_connect_timeout(Some(timeout.min(MAX_CONNECT_TIMEOUT)));
    connector.set_nodelay(true);
    connector.set_keepalive(Some(Duration::from_secs(60)));

    HttpClient {
        pooled: Client::builder(TokioExecutor::new())
            .pool_idle_timeout(Duration::from_secs(90))
            .pool_max_idle_per_host(10)
            .build(connector.clone()),
        unpooled: Client::builder(TokioExecutor::new())
            .pool_max_idle_per_host(0)
            .build(connector),
    }
}

/// Send a request and wait for the response headers.
///
/// A server may close an idle connection just when it is reused. The client library only
/// repeats requests that were not sent at all, so this case is handled here, for requests
/// that can safely be sent twice.
pub async fn fetch_with_timeout(
    client: &HttpClient,
    req: Request<LimitedBody<Incoming>>,
    timeout: Duration,
) -> Result<Response<Incoming>> {
    let host = req.uri().host().unwrap_or("unknown").to_string();
    let activity = req.body().activity();

    let is_repeatable =
        matches!(*req.method(), Method::GET | Method::HEAD) && req.body().is_end_stream();
    let result = if is_repeatable {
        let req = req.map(|_| Empty::new());
        let first = client.pooled.request(req.clone().map(Either::Right));
        match response_or_timeout(first, &activity, timeout, &host).await? {
            Err(e) if is_connection_closed(&e) => {
                tracing::debug!("Connection to {} was closed, trying again", host);
                // The other idle connections may have been closed as well
                let second = client.unpooled.request(req.map(Either::Right));
                response_or_timeout(second, &activity, timeout, &host).await?
            }
            result => result,
        }
    } else {
        let response = client.pooled.request(req.map(Either::Left));
        response_or_timeout(response, &activity, timeout, &host).await?
    };
    result.map_err(|e| request_error(&host, &e))
}

/// The timeout only covers the time in which the server is to act, so it doesn't limit the
/// duration of large or slow uploads.
async fn response_or_timeout<T>(
    response: impl Future<Output = T>,
    activity: &Activity,
    timeout: Duration,
    host: &str,
) -> Result<T> {
    tokio::pin!(response);
    loop {
        tokio::select! {
            result = &mut response => return Ok(result),
            _ = sleep_until(activity.waiting_since() + timeout) => {
                if activity.waiting_since() + timeout <= Instant::now() {
                    return Err(ProxyError::Timeout(format!("no response from {}", host)));
                }
            }
        }
    }
}

/// Whether an established connection was closed before any response arrived
fn is_connection_closed(error: &ClientError) -> bool {
    if error.is_connect() {
        return false;
    }
    let mut source = error.source();
    while let Some(cause) = source {
        let is_incomplete = cause
            .downcast_ref::<hyper::Error>()
            .is_some_and(hyper::Error::is_incomplete_message);
        let is_reset = cause.downcast_ref::<std::io::Error>().is_some_and(|e| {
            matches!(
                e.kind(),
                ErrorKind::ConnectionReset | ErrorKind::ConnectionAborted | ErrorKind::BrokenPipe
            )
        });
        if is_incomplete || is_reset {
            return true;
        }
        source = cause.source();
    }
    false
}

/// Find the cause of a failed request in its error chain.
fn request_error(host: &str, error: &(dyn Error + 'static)) -> ProxyError {
    let mut message = error.to_string();
    let mut source = error.source();
    while let Some(cause) = source {
        // Failures of our own request body
        match cause.downcast_ref::<ProxyError>() {
            Some(ProxyError::RequestTooLarge(limit)) => return ProxyError::RequestTooLarge(*limit),
            Some(ProxyError::ValidationFailed(e)) => {
                return ProxyError::ValidationFailed(e.clone());
            }
            _ => {}
        }
        // hyper-util doesn't expose the error type, and the kind of the underlying
        // io::Error is unstable, so its message is the only distinguishing feature.
        if cause.to_string() == "dns error" {
            return ProxyError::DnsError(format!("Failed to resolve hostname: {}", host));
        }
        if let Some(io_error) = cause.downcast_ref::<std::io::Error>() {
            if io_error.kind() == ErrorKind::TimedOut {
                return ProxyError::Timeout(format!("connecting to {}", host));
            }
        }
        message = format!("{}: {}", message, cause);
        source = cause.source();
    }
    ProxyError::Upstream(format!("{}: {}", host, message))
}
