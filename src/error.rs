use std::sync::Arc;
use thiserror::Error;

#[derive(Error, Debug)]
pub enum ProxyError {
    #[error("IO error: {0}")]
    Io(#[from] std::io::Error),

    #[error("HTTP error: {0}")]
    Http(#[from] hyper::http::Error),

    #[error("Hyper error: {0}")]
    Hyper(#[from] hyper::Error),

    #[error("Upstream request failed: {0}")]
    Upstream(String),

    #[error("Upstream timed out: {0}")]
    Timeout(String),

    #[error("Invalid URI: {0}")]
    InvalidUri(String),

    #[error("Cache error: {0}")]
    Cache(String),

    #[error("Tunnel error: {0}")]
    Tunnel(String),

    #[error("Request validation failed: {0}")]
    ValidationFailed(String),

    #[error("Request body exceeds the limit of {0} bytes")]
    RequestTooLarge(u64),

    #[error("Response body exceeds the limit of {0} bytes")]
    ResponseTooLarge(u64),

    #[error("DNS lookup failed: {0}")]
    DnsError(String),

    #[error("Network error: {0}")]
    Network(String),

    /// Failure of a download that is shared by several requests
    #[error("{0}")]
    Shared(Arc<ProxyError>),
}

pub type Result<T> = std::result::Result<T, ProxyError>;
