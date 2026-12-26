use crate::apt::is_apt_request;
use crate::cache::{
    CacheEntry, CacheKey, CachedBody, Download, DownloadAction, DownloadStatus, DownloadWriter,
    ResponseMeta, TieredCache,
};
use crate::config::Config;
use crate::error::{ProxyError, Result};
use crate::hosts::{host_matches, is_ambiguous_ip};
use crate::proxy::client::{fetch_with_timeout, HttpClient};
use crate::proxy::policy::{self, CacheUse};
use crate::proxy::streaming::{
    BodyLimits, Direction, FileBody, LimitedBody, ProxyBody, SharedBody,
};
use crate::proxy::tunnel::{configure_socket, connect, handle_connect_tunnel};
use http_body_util::BodyExt;
use hyper::body::{Body, Incoming};
use hyper::header::{self, HeaderMap, HeaderName, HeaderValue};
use hyper::http::uri::Authority;
use hyper::{Method, Request, Response, StatusCode, Uri};
use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, SystemTime};
use tokio::sync::{oneshot, watch, OwnedSemaphorePermit};

const VIA: HeaderValue = HeaderValue::from_static("1.1 squiddish");
const X_CACHE: HeaderName = HeaderName::from_static("x-cache");
const X_CACHE_TTL: HeaderName = HeaderName::from_static("x-cache-ttl");

#[derive(Clone)]
pub struct ProxyHandler {
    cache: Arc<TieredCache>,
    config: Arc<Config>,
    client: HttpClient,
    peer_addr: SocketAddr,
    /// Connection slot. Also held by tunnels and background downloads, which can
    /// outlive the client connection that started them.
    permit: Arc<OwnedSemaphorePermit>,
    /// The process doesn't exit while there are clones of this, which includes those held
    /// by background downloads. Only its existence matters.
    _shutdown_guard: watch::Receiver<()>,
}

impl ProxyHandler {
    pub fn new(
        cache: Arc<TieredCache>,
        config: Arc<Config>,
        client: HttpClient,
        peer_addr: SocketAddr,
        permit: Arc<OwnedSemaphorePermit>,
        shutdown_guard: watch::Receiver<()>,
    ) -> Self {
        Self {
            cache,
            config,
            client,
            peer_addr,
            permit,
            _shutdown_guard: shutdown_guard,
        }
    }

    pub async fn handle(
        &self,
        req: Request<Incoming>,
    ) -> std::result::Result<Response<ProxyBody>, Infallible> {
        Ok(self.handle_request(req).await.unwrap_or_else(|e| {
            tracing::error!("Proxy error: {}", e);
            self.build_error_page(&e)
        }))
    }

    async fn handle_request(&self, mut req: Request<Incoming>) -> Result<Response<ProxyBody>> {
        // Security validations
        self.validate_request(&req)?;

        // Handle CONNECT method for HTTPS tunneling
        if req.method() == Method::CONNECT {
            return self.handle_connect(req).await;
        }

        *req.uri_mut() = normalize_uri(req.uri())?;

        // RFC 9110 §7.6.2: OPTIONS and TRACE can address a proxy on the way
        if matches!(*req.method(), Method::OPTIONS | Method::TRACE) {
            if let Some(response) = apply_max_forwards(&mut req) {
                return Ok(response);
            }
        }

        let has_body = !req.body().is_end_stream();
        match policy::cache_use(req.method(), req.headers(), has_body) {
            CacheUse::Bypass => {
                tracing::info!("Passthrough request: {} {}", req.method(), req.uri());
                self.forward(req).await
            }
            cache_use => self.handle_cacheable_request(req, cache_use).await,
        }
    }

    fn validate_request(&self, req: &Request<Incoming>) -> Result<()> {
        // RFC 7230 §5.7.1: Detect request loops via Via header
        if has_via_loop(req.headers()) {
            return Err(ProxyError::ValidationFailed(
                "Request loop detected via Via header".to_string(),
            ));
        }

        // The request target alone decides where the request goes; the Host header is
        // neither trusted nor forwarded.
        if req.uri().scheme().is_none() && req.method() != Method::CONNECT {
            return Err(ProxyError::InvalidUri(
                "Request must include scheme".to_string(),
            ));
        }
        let host = req
            .uri()
            .host()
            .filter(|host| !host.is_empty())
            .ok_or_else(|| ProxyError::ValidationFailed("Missing host".to_string()))?;

        let security = &self.config.security;
        if security.allowed_hosts.is_empty() && security.blocked_hosts.is_empty() {
            return Ok(());
        }

        if is_ambiguous_ip(host) {
            return Err(ProxyError::ValidationFailed(format!(
                "Invalid IP address: {}",
                host
            )));
        }
        let matches_any = |patterns: &[String]| patterns.iter().any(|p| host_matches(host, p));
        if !security.allowed_hosts.is_empty() && !matches_any(&security.allowed_hosts) {
            return Err(ProxyError::ValidationFailed(format!(
                "Host not allowed: {}",
                host
            )));
        }
        if matches_any(&security.blocked_hosts) {
            return Err(ProxyError::ValidationFailed(format!(
                "Host blocked: {}",
                host
            )));
        }

        Ok(())
    }

    async fn handle_connect(&self, req: Request<Incoming>) -> Result<Response<ProxyBody>> {
        // Parse target host and port
        let (host, port) = parse_connect_uri(req.uri())?;
        let target_addr = format!("{}:{}", host, port);
        tracing::info!("CONNECT request to {}", target_addr);

        // Validate HTTPS port (security measure)
        if self.config.security.strict_https && port != 443 {
            return Err(ProxyError::Tunnel(format!(
                "Only port 443 allowed for CONNECT, got {}",
                port
            )));
        }

        // Connect to target BEFORE sending 200 OK.
        // This prevents returning success for non-existent domains
        // and eliminates the double-connection overhead.
        let target_stream = connect(&target_addr, self.timeout()).await?;
        configure_socket(&target_stream);

        let peer_addr = self.peer_addr;
        let upgrade_timeout = self.timeout();
        let permit = self.permit.clone();

        // Now send 200 Connection Established (we know the target is reachable)
        // Pass the pre-established connection to the tunnel handler
        tokio::spawn(async move {
            // The connection itself ends with the upgrade; keep its slot for the tunnel
            let _permit = permit;

            // Timeout the upgrade handshake to prevent holding the pre-established
            // target connection indefinitely if the client never completes the upgrade.
            match tokio::time::timeout(upgrade_timeout, hyper::upgrade::on(req)).await {
                Ok(Ok(upgraded)) => {
                    handle_connect_tunnel(upgraded, target_stream, peer_addr, target_addr).await;
                }
                Ok(Err(e)) => {
                    tracing::error!("Upgrade error: {}", e);
                }
                Err(_) => {
                    tracing::warn!("Upgrade timed out for {}, dropping connection", target_addr);
                }
            }
        });

        Ok(Response::new(ProxyBody::full("")))
    }

    async fn handle_cacheable_request(
        &self,
        req: Request<Incoming>,
        cache_use: CacheUse,
    ) -> Result<Response<ProxyBody>> {
        // The key stores the URI string, reused for APT detection
        let cache_key = create_cache_key(req.method(), req.uri(), req.headers());
        let is_apt = self.config.apt.enabled && is_apt_request(cache_key.uri());
        let cache_type = if is_apt { "[APT]" } else { "[HTTP]" };

        let use_cached = cache_use != CacheUse::Refresh;
        if use_cached {
            if let Some(entry) = self.lookup(&cache_key, req.headers()).await {
                tracing::info!("{} Cache HIT: {}", cache_type, req.uri());
                return Ok(build_response_from_cache(&req, entry));
            }
        }
        tracing::info!("{} Cache MISS: {}", cache_type, req.uri());

        if cache_use == CacheUse::LookupOnly {
            return self.forward(req).await;
        }

        // Without a chance to fill the cache, leave the condition to the origin, which can
        // answer it without sending the body
        if policy::is_conditional(req.headers()) && self.cache.is_known_uncacheable(&cache_key) {
            let response = self.forward(req).await?;
            if self.storage_ttl(&cache_key, &response).is_some() {
                self.cache.unmark_uncacheable(&cache_key).await;
            }
            return Ok(response);
        }

        // Atomically join an existing download or start a new one, so that concurrent
        // requests for the same resource cause a single upstream request.
        match self
            .cache
            .inflight()
            .join_or_start_download(&cache_key, !use_cached)
        {
            DownloadAction::Joined(download) => {
                tracing::info!("{} Joining in-flight download: {}", cache_type, req.uri());
                match shared_response(&req, download).await? {
                    Some(response) => Ok(response),
                    None => self.forward(req).await,
                }
            }
            DownloadAction::Started(writer) => {
                // Another download may have finished since the lookup above
                if use_cached {
                    if let Some(entry) = self.lookup(&cache_key, req.headers()).await {
                        writer.not_shareable();
                        return Ok(build_response_from_cache(&req, entry));
                    }
                }
                self.download(req, cache_key, writer).await
            }
        }
    }

    async fn lookup(&self, key: &CacheKey, headers: &HeaderMap) -> Option<CacheEntry<CachedBody>> {
        let entry = self.cache.get(key).await?;
        policy::vary_matches(&entry.vary, headers).then_some(entry)
    }

    /// Download a resource in the background, independently of the requesting client:
    /// others may have joined, and the result is worth caching even if nobody is left.
    /// Responses that can't be shared are handed over to the client's own connection.
    async fn download(
        &self,
        req: Request<Incoming>,
        cache_key: CacheKey,
        writer: DownloadWriter,
    ) -> Result<Response<ProxyBody>> {
        let download = writer.download();
        let (parts, body) = req.into_parts();
        let mut upstream_req = Request::new(body);
        *upstream_req.method_mut() = parts.method.clone();
        *upstream_req.uri_mut() = parts.uri.clone();
        *upstream_req.headers_mut() = parts.headers.clone();
        // Others need the full response; the condition is evaluated for each client
        upstream_req.headers_mut().remove(header::IF_NONE_MATCH);
        upstream_req.headers_mut().remove(header::IF_MODIFIED_SINCE);
        let client_req = Request::from_parts(parts, ());

        let (unshared_tx, unshared_rx) = oneshot::channel();
        let handler = self.clone();
        let request_headers = client_req.headers().clone();
        tokio::spawn(async move {
            let response = match handler.fetch(upstream_req).await {
                Ok(response) => response,
                Err(e) => return writer.fail(Arc::new(e)),
            };
            match handler.storage_ttl(&cache_key, &response) {
                Some(ttl_seconds) => {
                    drop(unshared_tx);
                    let vary = policy::vary_values(response.headers(), &request_headers);
                    handler
                        .share_and_store(writer, response, vary, ttl_seconds)
                        .await;
                }
                None => {
                    tracing::debug!("Response not cacheable: {}", cache_key.uri());
                    let status = response.status();
                    let is_gone = matches!(status, StatusCode::NOT_FOUND | StatusCode::GONE);
                    // Other errors don't mean that a stored copy is outdated
                    if status.is_success() || is_gone {
                        let is_uncacheable = status == StatusCode::OK;
                        handler.cache.reject(&writer, is_uncacheable).await;
                    }
                    writer.not_shareable();
                    // If the client is gone, this drops the response and stops the download
                    let _ = unshared_tx.send(response);
                    handler.cache.purge(&cache_key).await;
                }
            }
        });

        match unshared_rx.await {
            Ok(response) => Ok(respond_not_modified_or(&client_req, response)),
            Err(_) => shared_response(&client_req, download)
                .await?
                .ok_or_else(|| ProxyError::Network("Request failed".to_string())),
        }
    }

    fn storage_ttl(&self, key: &CacheKey, response: &Response<ProxyBody>) -> Option<u64> {
        // Don't buffer what fits into neither cache tier
        if response.body().size_hint().lower() > self.cache.capacity() {
            return None;
        }
        policy::storage_ttl(
            &self.config,
            key.uri(),
            response.status(),
            response.headers(),
        )
    }

    async fn share_and_store(
        &self,
        mut writer: DownloadWriter,
        response: Response<ProxyBody>,
        vary: Vec<(String, String)>,
        ttl_seconds: u64,
    ) {
        let (parts, mut body) = response.into_parts();
        let meta = Arc::new(ResponseMeta {
            status: parts.status,
            headers: parts.headers,
            vary,
            timestamp: SystemTime::now(),
            ttl_seconds,
        });
        writer.publish_meta(meta.clone());

        while let Some(frame) = body.frame().await {
            match frame {
                Ok(frame) => {
                    if let Ok(chunk) = frame.into_data() {
                        writer.push(chunk);
                    }
                }
                Err(e) => {
                    tracing::error!("Download failed: {} - {}", writer.key().uri(), e);
                    return writer.fail(Arc::new(e));
                }
            }
        }
        writer.complete(meta.clone());
        tracing::debug!("Download completed successfully: {}", writer.key().uri());

        let entry = CacheEntry {
            data: writer.body(),
            headers: encode_headers(&meta.headers),
            vary: meta.vary.clone(),
            status: meta.status.as_u16(),
            timestamp: meta.timestamp,
            ttl_seconds: meta.ttl_seconds,
        };
        self.cache.store(&writer, entry).await;
        // Only now, so that there is always either a download to join or a cached copy
        drop(writer);
    }

    /// Forward a request without answering it from the cache or storing the response.
    async fn forward(&self, req: Request<Incoming>) -> Result<Response<ProxyBody>> {
        if req.method().is_safe() {
            return self.fetch(req).await;
        }

        // RFC 9111 §4.4: a successful unsafe request invalidates what is stored for its URI
        let mut variants = vec![HeaderMap::new()];
        if let Some(value) = req.headers().get(header::ACCEPT_ENCODING) {
            let variant = (header::ACCEPT_ENCODING, value.clone());
            variants.push(HeaderMap::from_iter([variant]));
        }
        let keys: Vec<_> = variants
            .iter()
            .flat_map(|headers| {
                [Method::GET, Method::HEAD]
                    .map(|method| create_cache_key(&method, req.uri(), headers))
            })
            .collect();

        // In its own task, because the origin may process the request even if the client
        // has given up waiting
        let handler = self.clone();
        let (response_tx, response_rx) = oneshot::channel();
        tokio::spawn(async move {
            let result = handler.fetch(req).await;
            let has_changed = match &result {
                Ok(response) => {
                    response.status().is_success() || response.status().is_redirection()
                }
                // Possibly: the connection may have failed after the request was processed
                Err(_) => true,
            };
            if has_changed {
                handler.cache.invalidate(&keys).await;
            }
            let _ = response_tx.send(result);
            if has_changed {
                for key in &keys {
                    handler.cache.purge(key).await;
                }
            }
        });
        response_rx
            .await
            .map_err(|_| ProxyError::Network("Request failed".to_string()))?
    }

    /// Send a request upstream and prepare the response for forwarding.
    async fn fetch(&self, req: Request<Incoming>) -> Result<Response<ProxyBody>> {
        let limits = BodyLimits {
            max_size: self.config.security.max_body_size,
            idle_timeout: self.timeout(),
        };
        let (parts, body) = req.into_parts();
        let is_chunked = !body.is_end_stream() && body.size_hint().exact().is_none();
        let body = LimitedBody::new(body, limits, Direction::Request)?;
        let upload = body.activity();
        let mut upstream_req = Request::new(body);
        *upstream_req.method_mut() = parts.method;
        *upstream_req.uri_mut() = parts.uri;
        *upstream_req.headers_mut() = filter_headers(parts.headers);
        if is_chunked {
            // Otherwise the client library omits bodies of unknown length for GET
            let chunked = HeaderValue::from_static("chunked");
            upstream_req
                .headers_mut()
                .insert(header::TRANSFER_ENCODING, chunked);
        }
        // The client library derives Host from the URI. Forwarding the client's value
        // would allow storing one site's content under the name of another.
        upstream_req.headers_mut().remove(header::HOST);
        // Expect is answered by our own server side
        upstream_req.headers_mut().remove(header::EXPECT);
        // RFC 7230 §5.7.1: proxies MUST append (not replace) Via header
        upstream_req.headers_mut().append(header::VIA, VIA);

        let response = fetch_with_timeout(&self.client, upstream_req, self.timeout()).await?;

        let (parts, body) = response.into_parts();
        let body = LimitedBody::new(body, limits, Direction::Response)?.waiting_for(upload);
        let mut response = Response::new(ProxyBody::Upstream(body));
        *response.status_mut() = parts.status;
        *response.headers_mut() = filter_headers(parts.headers);
        normalize_content_length(response.headers_mut());
        // These describe our own cache, not another one upstream
        response.headers_mut().remove(X_CACHE);
        response.headers_mut().remove(X_CACHE_TTL);
        // RFC 7230 §5.7.1: proxies MUST add a Via header to responses
        response.headers_mut().append(header::VIA, VIA);
        Ok(response)
    }

    fn timeout(&self) -> Duration {
        Duration::from_secs(self.config.security.timeout_seconds)
    }

    fn build_error_page(&self, error: &ProxyError) -> Response<ProxyBody> {
        let error_html = format!(
            r#"<!DOCTYPE html>
<html>
<head>
    <meta charset="utf-8">
    <title>Squiddish Proxy Error</title>
    <style>
        body {{
            font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif;
            max-width: 800px;
            margin: 50px auto;
            padding: 20px;
            background: #f5f5f5;
        }}
        .error-container {{
            background: white;
            border-radius: 8px;
            padding: 30px;
            box-shadow: 0 2px 10px rgba(0,0,0,0.1);
        }}
        h1 {{
            color: #d32f2f;
            margin-top: 0;
        }}
        .error-code {{
            font-family: monospace;
            background: #f5f5f5;
            padding: 15px;
            border-radius: 4px;
            margin: 20px 0;
            word-wrap: break-word;
        }}
        .info {{
            color: #666;
            margin-top: 20px;
            padding-top: 20px;
            border-top: 1px solid #eee;
        }}
        .timestamp {{
            color: #999;
            font-size: 0.9em;
        }}
    </style>
</head>
<body>
    <div class="error-container">
        <h1>🦑 Squiddish Proxy Error</h1>
        <p>The proxy encountered an error while processing your request.</p>

        <div class="error-code">
            <strong>Error:</strong> {}
        </div>

        <div class="info">
            <p><strong>What happened?</strong></p>
            <p>The proxy was unable to complete your request. This could be due to:</p>
            <ul>
                <li>The remote server being unreachable</li>
                <li>Network connectivity issues</li>
                <li>Invalid request format</li>
                <li>Cache system errors</li>
            </ul>

            <p class="timestamp">Time: {}</p>
        </div>
    </div>
</body>
</html>"#,
            html_escape(&error.to_string()),
            httpdate::fmt_http_date(SystemTime::now())
        );

        Response::builder()
            .status(error_status(error))
            .header(header::CONTENT_TYPE, "text/html; charset=utf-8")
            .body(ProxyBody::full(error_html))
            .expect("static response parts are valid")
    }
}

/// Decrement Max-Forwards, or answer the request if it must not be forwarded any further.
fn apply_max_forwards<B>(req: &mut Request<B>) -> Option<Response<ProxyBody>> {
    let value = req.headers().get(header::MAX_FORWARDS)?;
    let remaining: u64 = value.to_str().ok()?.trim().parse().ok()?;
    if let Some(remaining) = remaining.checked_sub(1) {
        req.headers_mut()
            .insert(header::MAX_FORWARDS, remaining.into());
        return None;
    }

    let mut response = Response::new(ProxyBody::full(""));
    if req.method() == Method::TRACE {
        // Echoing the request could reveal credentials to scripts
        *response.status_mut() = StatusCode::METHOD_NOT_ALLOWED;
    }
    Some(response)
}

fn error_status(error: &ProxyError) -> StatusCode {
    match error {
        ProxyError::ValidationFailed(_) | ProxyError::InvalidUri(_) => StatusCode::BAD_REQUEST,
        ProxyError::RequestTooLarge(_) => StatusCode::PAYLOAD_TOO_LARGE,
        ProxyError::Timeout(_) => StatusCode::GATEWAY_TIMEOUT,
        ProxyError::Shared(error) => error_status(error),
        _ => StatusCode::BAD_GATEWAY,
    }
}

/// Escape a string for safe inclusion in HTML content.
fn html_escape(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&#x27;")
}

/// RFC 7230 §5.7.1: Detect request loops by checking if the Via header
/// already contains our pseudonym ("1.1 squiddish"). Prevents infinite
/// forwarding loops when the proxy is accidentally configured to proxy to itself.
fn has_via_loop(headers: &hyper::HeaderMap) -> bool {
    for via in headers.get_all("via") {
        if let Ok(value) = via.to_str() {
            for entry in value.split(',') {
                if entry.trim().eq_ignore_ascii_case("1.1 squiddish") {
                    return true;
                }
            }
        }
    }
    false
}

/// Bring equivalent URIs into the same form and remove credentials, which are not used
/// for anything but would end up in logs and cache keys.
fn normalize_uri(uri: &Uri) -> Result<Uri> {
    let authority = uri
        .authority()
        .ok_or_else(|| ProxyError::InvalidUri("Missing host".to_string()))?;
    let host = authority.host().to_ascii_lowercase();
    let port = match explicit_port(authority)? {
        None | Some("") => 80,
        Some(port) => parse_port(port)?,
    };
    let authority = match port {
        80 => host,
        port => format!("{}:{}", host, port),
    };

    if uri.scheme_str() != Some("http") {
        return Err(ProxyError::InvalidUri(
            "Only http:// is supported, use CONNECT for https".to_string(),
        ));
    }
    Ok(Uri::builder()
        .scheme("http")
        .authority(authority)
        .path_and_query(uri.path_and_query().map_or("/", |p| p.as_str()))
        .build()?)
}

fn create_cache_key(method: &Method, uri: &Uri, headers: &HeaderMap) -> CacheKey {
    // Include Accept-Encoding in cache key since servers commonly vary on it.
    // Other headers are compared after the lookup if the response varies on them.
    let vary_headers: Vec<(String, String)> = headers
        .get_all(header::ACCEPT_ENCODING)
        .iter()
        .map(|value| {
            let value = String::from_utf8_lossy(value.as_bytes()).into_owned();
            (header::ACCEPT_ENCODING.to_string(), value)
        })
        .collect();
    CacheKey::new(method.as_str(), &uri.to_string(), &vary_headers)
}

/// What follows the colon after the host. (`Authority::port` ignores invalid ports.)
fn explicit_port(authority: &Authority) -> Result<Option<&str>> {
    let invalid = || ProxyError::InvalidUri("Invalid authority".to_string());
    let without_credentials = authority.as_str().rsplit('@').next().unwrap_or_default();
    match without_credentials.strip_prefix(authority.host()) {
        Some("") => Ok(None),
        Some(rest) => rest.strip_prefix(':').map(Some).ok_or_else(invalid),
        None => Err(invalid()),
    }
}

fn parse_port(port: &str) -> Result<u16> {
    port.parse()
        .map_err(|_| ProxyError::InvalidUri(format!("Invalid port: {}", port)))
}

fn parse_connect_uri(uri: &Uri) -> Result<(String, u16)> {
    let authority = uri
        .authority()
        .ok_or_else(|| ProxyError::InvalidUri("Missing authority in CONNECT".to_string()))?;

    if authority.as_str().contains('@') {
        return Err(ProxyError::InvalidUri(
            "Unexpected credentials in CONNECT".to_string(),
        ));
    }
    let port = explicit_port(authority)?.map_or(Ok(443), parse_port)?;
    Ok((authority.host().to_string(), port))
}

/// Wait for a shared download to begin and build a response from it.
/// Returns `None` if the response turns out to be unsuitable for this request.
async fn shared_response<B>(
    req: &Request<B>,
    download: Arc<Download>,
) -> Result<Option<Response<ProxyBody>>> {
    let status = download
        .subscribe()
        .wait_for(|status| !matches!(status, DownloadStatus::Connecting))
        .await
        .map_err(|_| ProxyError::Network("Download was aborted".to_string()))?
        .clone();

    let meta = match status {
        DownloadStatus::Streaming(meta) | DownloadStatus::Complete(meta) => meta,
        DownloadStatus::Failed(e) => return Err(ProxyError::Shared(e)),
        DownloadStatus::Connecting | DownloadStatus::NotShareable => return Ok(None),
    };
    if !policy::vary_matches(&meta.vary, req.headers()) {
        return Ok(None);
    }

    let mut response = Response::new(ProxyBody::Shared(SharedBody::new(download)));
    *response.status_mut() = meta.status;
    *response.headers_mut() = meta.headers.clone();
    Ok(Some(respond_not_modified_or(req, response)))
}

fn build_response_from_cache<B>(
    req: &Request<B>,
    entry: CacheEntry<CachedBody>,
) -> Response<ProxyBody> {
    let resident_time = entry.timestamp.elapsed().map_or(0, |d| d.as_secs());
    let body = match entry.data {
        CachedBody::Memory(data) => ProxyBody::full(data),
        CachedBody::File(file) => ProxyBody::File(FileBody::new(file)),
    };
    let body_len = body.size_hint().lower();

    let mut response = Response::new(body);
    // Fall back to 200 if corrupted (e.g., from tampered disk cache)
    *response.status_mut() = StatusCode::from_u16(entry.status).unwrap_or(StatusCode::OK);

    let headers = response.headers_mut();
    *headers = decode_headers(&entry.headers);
    // The stored length of a HEAD response is that of the corresponding GET
    if req.method() != Method::HEAD && headers.contains_key(header::CONTENT_LENGTH) {
        headers.insert(header::CONTENT_LENGTH, body_len.into());
    }
    let age = policy::upstream_age(headers, entry.timestamp).saturating_add(resident_time);
    headers.insert(header::AGE, age.into());
    headers.insert(X_CACHE, HeaderValue::from_static("HIT"));
    let remaining_ttl = entry.ttl_seconds.saturating_sub(resident_time);
    headers.insert(X_CACHE_TTL, remaining_ttl.into());

    respond_not_modified_or(req, response)
}

/// Replace a 200 response by 304 Not Modified if the client already has this version.
fn respond_not_modified_or<B>(
    req: &Request<B>,
    response: Response<ProxyBody>,
) -> Response<ProxyBody> {
    if response.status() != StatusCode::OK
        || !policy::is_not_modified(req.headers(), response.headers())
    {
        return response;
    }

    let (mut parts, _) = response.into_parts();
    parts.status = StatusCode::NOT_MODIFIED;
    for name in [
        header::CONTENT_LENGTH,
        header::CONTENT_TYPE,
        header::CONTENT_ENCODING,
    ] {
        parts.headers.remove(name);
    }
    Response::from_parts(parts, ProxyBody::full(""))
}

/// Convert headers for storage. Values may contain arbitrary bytes, so each byte is
/// mapped to the char with the same code (plain ASCII stays as it is).
fn encode_headers(headers: &HeaderMap) -> Vec<(String, String)> {
    headers
        .iter()
        .map(|(name, value)| {
            let value = value.as_bytes().iter().map(|&b| char::from(b)).collect();
            (name.to_string(), value)
        })
        .collect()
}

/// Reverse `encode_headers`, skipping invalid headers from a damaged cache file.
fn decode_headers(encoded: &[(String, String)]) -> HeaderMap {
    let mut headers = HeaderMap::with_capacity(encoded.len() + 3);
    for (name, value) in encoded {
        let bytes: std::result::Result<Vec<u8>, _> = value.chars().map(u8::try_from).collect();
        let value = bytes.ok().and_then(|b| HeaderValue::from_bytes(&b).ok());
        if let (Ok(name), Some(value)) = (HeaderName::try_from(name), value) {
            headers.append(name, value);
        }
    }
    headers
}

/// Bring a repeated length ("5, 5"), which recipients must accept but nobody should send,
/// into its regular form.
fn normalize_content_length(headers: &mut HeaderMap) {
    let mut lengths = headers
        .get_all(header::CONTENT_LENGTH)
        .iter()
        .flat_map(|value| value.to_str().unwrap_or_default().split(','))
        .map(|length| length.trim().parse::<u64>().ok());
    let Some(first) = lengths.next() else {
        return;
    };
    match first.filter(|_| lengths.all(|length| length == first)) {
        Some(length) => {
            headers.insert(header::CONTENT_LENGTH, length.into());
        }
        None => {
            headers.remove(header::CONTENT_LENGTH);
        }
    }
}

fn filter_headers(mut headers: HeaderMap) -> HeaderMap {
    // RFC 9112 §6.3: Transfer-Encoding overrides Content-Length. The body has been
    // decoded, so forwarding the disregarded length would desynchronise the connection
    // (request smuggling, response splitting).
    if headers.contains_key(header::TRANSFER_ENCODING) {
        headers.remove(header::CONTENT_LENGTH);
    }

    // Per RFC 7230 Section 6.1: the Connection header can list additional
    // hop-by-hop header names that must be removed before forwarding.
    let extra_hop_by_hop: Vec<String> = headers
        .get_all(header::CONNECTION)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|v| v.split(','))
        .map(|name| name.trim().to_lowercase())
        .collect();

    for name in &extra_hop_by_hop {
        headers.remove(name.as_str());
    }

    // Remove well-known hop-by-hop headers
    for name in [
        "connection",
        "keep-alive",
        "proxy-authenticate",
        "proxy-authorization",
        "proxy-connection",
        "te",
        "trailer",
        "transfer-encoding",
        "upgrade",
    ] {
        headers.remove(name);
    }

    headers
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_connect_uri() {
        let uri: Uri = "example.com:443".parse().unwrap();
        let (host, port) = parse_connect_uri(&uri).unwrap();
        assert_eq!(host, "example.com");
        assert_eq!(port, 443);
    }

    #[test]
    fn test_parse_connect_uri_default_port() {
        let uri: Uri = "example.com".parse().unwrap();
        let (host, port) = parse_connect_uri(&uri).unwrap();
        assert_eq!(host, "example.com");
        assert_eq!(port, 443);
    }

    #[test]
    fn test_parse_connect_uri_custom_port() {
        let uri: Uri = "example.com:8443".parse().unwrap();
        let (host, port) = parse_connect_uri(&uri).unwrap();
        assert_eq!(host, "example.com");
        assert_eq!(port, 8443);
    }

    #[test]
    fn test_parse_connect_uri_ipv6() {
        let uri: Uri = "[::1]:443".parse().unwrap();
        let (host, port) = parse_connect_uri(&uri).unwrap();
        assert_eq!(host, "[::1]");
        assert_eq!(port, 443);
    }

    #[test]
    fn test_parse_connect_uri_ipv6_full() {
        let uri: Uri = "[2001:db8::1]:8443".parse().unwrap();
        let (host, port) = parse_connect_uri(&uri).unwrap();
        assert_eq!(host, "[2001:db8::1]");
        assert_eq!(port, 8443);
    }

    #[test]
    fn test_filter_headers_removes_hop_by_hop() {
        let mut headers = hyper::HeaderMap::new();
        headers.insert("content-type", "text/html".parse().unwrap());
        headers.insert("connection", "keep-alive".parse().unwrap());
        headers.insert("keep-alive", "timeout=5".parse().unwrap());
        headers.insert("proxy-authorization", "Basic abc123".parse().unwrap());
        headers.insert("transfer-encoding", "chunked".parse().unwrap());
        headers.insert("x-custom", "preserved".parse().unwrap());

        let filtered = filter_headers(headers);

        // Hop-by-hop headers should be removed
        assert!(filtered.get("connection").is_none());
        assert!(filtered.get("keep-alive").is_none());
        assert!(filtered.get("proxy-authorization").is_none());
        assert!(filtered.get("transfer-encoding").is_none());

        // End-to-end headers should be preserved
        assert_eq!(filtered.get("content-type").unwrap(), "text/html");
        assert_eq!(filtered.get("x-custom").unwrap(), "preserved");
    }

    #[test]
    fn test_filter_headers_connection_declared_hop_by_hop() {
        // RFC 7230 Section 6.1: Connection header can declare additional hop-by-hop headers
        let mut headers = hyper::HeaderMap::new();
        headers.insert("content-type", "text/html".parse().unwrap());
        headers.insert("connection", "X-Custom-Hop, X-Another".parse().unwrap());
        headers.insert("x-custom-hop", "should-be-removed".parse().unwrap());
        headers.insert("x-another", "also-removed".parse().unwrap());
        headers.insert("x-normal", "preserved".parse().unwrap());

        let filtered = filter_headers(headers);

        assert!(filtered.get("connection").is_none());
        assert!(
            filtered.get("x-custom-hop").is_none(),
            "Connection-declared hop-by-hop header should be removed"
        );
        assert!(
            filtered.get("x-another").is_none(),
            "Connection-declared hop-by-hop header should be removed"
        );
        assert_eq!(filtered.get("x-normal").unwrap(), "preserved");
        assert_eq!(filtered.get("content-type").unwrap(), "text/html");
    }

    #[test]
    fn test_detect_via_loop() {
        // "1.1 squiddish" in Via header should be detected as a loop
        assert!(has_via_loop(&{
            let mut h = hyper::HeaderMap::new();
            h.insert("via", "1.1 squiddish".parse().unwrap());
            h
        }));

        // Other proxy names should NOT be detected as a loop
        assert!(!has_via_loop(&{
            let mut h = hyper::HeaderMap::new();
            h.insert("via", "1.1 other-proxy".parse().unwrap());
            h
        }));

        // Multiple Via entries with squiddish among them
        assert!(has_via_loop(&{
            let mut h = hyper::HeaderMap::new();
            h.insert("via", "1.1 other-proxy, 1.1 squiddish".parse().unwrap());
            h
        }));

        // Multiple Via headers (append) with squiddish in second
        assert!(has_via_loop(&{
            let mut h = hyper::HeaderMap::new();
            h.append("via", "1.1 first-proxy".parse().unwrap());
            h.append("via", "1.1 squiddish".parse().unwrap());
            h
        }));

        // No Via header at all
        assert!(!has_via_loop(&hyper::HeaderMap::new()));

        // Substring that contains "squiddish" but isn't the exact pseudonym
        assert!(!has_via_loop(&{
            let mut h = hyper::HeaderMap::new();
            h.insert("via", "1.1 not-squiddish-proxy".parse().unwrap());
            h
        }));
    }

    #[test]
    fn test_html_escape() {
        assert_eq!(html_escape("hello"), "hello");
        assert_eq!(
            html_escape("<script>alert(1)</script>"),
            "&lt;script&gt;alert(1)&lt;/script&gt;"
        );
        assert_eq!(html_escape("a&b"), "a&amp;b");
        assert_eq!(html_escape(r#"he said "hi""#), "he said &quot;hi&quot;");
        assert_eq!(html_escape("it's"), "it&#x27;s");
        // Combined: a URI with HTML injection
        assert_eq!(
            html_escape("http://<evil>.com/path?q=1&r=2"),
            "http://&lt;evil&gt;.com/path?q=1&amp;r=2"
        );
    }

    #[test]
    fn test_parse_connect_uri_rejects_userinfo() {
        for authority in [
            "[::ffff:169.254.169.254]@allowed.com:443",
            "user:443@allowed.com",
            "allowed.com:99999",
            "allowed.com:",
        ] {
            if let Ok(uri) = authority.parse() {
                assert!(parse_connect_uri(&uri).is_err(), "{}", authority);
            }
        }
    }

    #[test]
    fn test_max_forwards() {
        let request = |method: &str, value: &str| {
            Request::builder()
                .method(method)
                .header("max-forwards", value)
                .body(())
                .unwrap()
        };
        let mut forwarded = request("OPTIONS", "2");
        assert!(apply_max_forwards(&mut forwarded).is_none());
        assert_eq!(forwarded.headers()["max-forwards"], "1");
        assert!(apply_max_forwards(&mut request("OPTIONS", "x")).is_none());

        let status = |method| {
            apply_max_forwards(&mut request(method, "0"))
                .unwrap()
                .status()
        };
        assert_eq!(status("OPTIONS"), 200);
        assert_eq!(status("TRACE"), 405);
    }

    #[test]
    fn test_normalize_uri() {
        for (uri, expected) in [
            (
                "http://user:pw@Example.COM:80/A?b=C",
                "http://example.com/A?b=C",
            ),
            ("HTTP://example.com:8080", "http://example.com:8080/"),
            ("http://[::1]:80/x", "http://[::1]/x"),
            ("http://example.com:/", "http://example.com/"),
            ("http://example.com:0080/", "http://example.com/"),
        ] {
            let normalized = normalize_uri(&uri.parse().unwrap()).unwrap();
            assert_eq!(normalized.to_string(), expected);
        }
        for uri in ["https://example.com/", "http://example.com:99999/"] {
            assert!(normalize_uri(&uri.parse().unwrap()).is_err(), "{}", uri);
        }
    }

    #[test]
    fn test_filter_headers_drops_overridden_content_length() {
        let mut headers = HeaderMap::new();
        headers.insert("content-length", "50".parse().unwrap());
        assert!(filter_headers(headers.clone()).contains_key("content-length"));

        headers.insert("transfer-encoding", "chunked".parse().unwrap());
        // Even if Transfer-Encoding is itself declared as hop-by-hop
        headers.insert("connection", "transfer-encoding".parse().unwrap());
        assert!(filter_headers(headers).is_empty());
    }

    #[test]
    fn test_header_encoding_roundtrip() {
        let mut headers = HeaderMap::new();
        headers.append("x-name", HeaderValue::from_bytes(b"caf\xe9").unwrap());
        headers.append("x-name", "ascii".parse().unwrap());
        let mut encoded = encode_headers(&headers);
        assert_eq!(decode_headers(&encoded), headers);

        // Damaged entries are skipped
        encoded.push(("bad name".to_string(), "x".to_string()));
        encoded.push(("x-bad".to_string(), "a\nb".to_string()));
        encoded.push(("x-bad".to_string(), "\u{20ac}".to_string()));
        assert_eq!(decode_headers(&encoded), headers);
    }
}
