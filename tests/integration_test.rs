use bytes::Bytes;
use futures::TryStreamExt;
use http_body_util::combinators::UnsyncBoxBody;
use http_body_util::{BodyExt, Full, StreamBody};
use hyper::body::{Frame, Incoming};
use hyper::service::service_fn;
use hyper::{Request, Response, StatusCode};
use squiddish::{Config, ProxyServer};
use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::{sleep, timeout, Duration};

/// Helper function to start a test HTTP server
async fn start_test_server() -> (SocketAddr, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let handle = tokio::spawn(async move {
        let request_count = Arc::new(AtomicUsize::new(0));

        loop {
            let (stream, _) = listener.accept().await.unwrap();
            let io = hyper_util::rt::TokioIo::new(stream);
            let count = request_count.clone();

            tokio::spawn(async move {
                let service = service_fn(move |req: Request<Incoming>| {
                    let count = count.clone();
                    async move {
                        let path = req.uri().path().to_string();
                        count.fetch_add(1, Ordering::SeqCst);

                        // Different responses based on path
                        let body: String = match path.as_str() {
                            "/test" => "Hello from test server".to_string(),
                            "/large" => {
                                // 1MB of data for streaming test
                                "x".repeat(1024 * 1024)
                            }
                            "/slow" => {
                                // Simulate slow response for concurrent test
                                sleep(Duration::from_millis(100)).await;
                                "Slow response".to_string()
                            }
                            "/slow-typed" => {
                                // Slow response with explicit headers for concurrent header test
                                sleep(Duration::from_millis(200)).await;
                                let response = Response::builder()
                                    .status(StatusCode::OK)
                                    .header("content-type", "application/octet-stream")
                                    .header("x-test-header", "test-value")
                                    .body(Full::new(Bytes::from("typed slow response")))
                                    .unwrap();
                                return Ok::<_, Infallible>(response);
                            }
                            "/cache-control" => {
                                // Test cache header parsing
                                let response = Response::builder()
                                    .status(StatusCode::OK)
                                    .header("cache-control", "max-age=300")
                                    .body(Full::new(Bytes::from("Cached content")))
                                    .unwrap();
                                return Ok::<_, Infallible>(response);
                            }
                            "/vary" => {
                                // Test Vary header support - response varies by Accept-Encoding
                                let accept_encoding = req
                                    .headers()
                                    .get("accept-encoding")
                                    .and_then(|v| v.to_str().ok())
                                    .unwrap_or("identity");

                                let body = if accept_encoding.contains("gzip") {
                                    "gzip content"
                                } else {
                                    "plain content"
                                };

                                let response = Response::builder()
                                    .status(StatusCode::OK)
                                    .header("vary", "Accept-Encoding")
                                    .header(
                                        "content-encoding",
                                        if accept_encoding.contains("gzip") {
                                            "gzip"
                                        } else {
                                            "identity"
                                        },
                                    )
                                    .body(Full::new(Bytes::from(body)))
                                    .unwrap();
                                return Ok::<_, Infallible>(response);
                            }
                            "/echo" => {
                                // Echo back the request method and body for passthrough tests
                                let method = req.method().to_string();
                                let body_bytes = http_body_util::BodyExt::collect(req.into_body())
                                    .await
                                    .unwrap()
                                    .to_bytes();
                                let body_str = String::from_utf8_lossy(&body_bytes);
                                let response = Response::builder()
                                    .status(StatusCode::OK)
                                    .header("content-type", "text/plain")
                                    .body(Full::new(Bytes::from(format!(
                                        "{}: {}",
                                        method, body_str
                                    ))))
                                    .unwrap();
                                return Ok::<_, Infallible>(response);
                            }
                            _ => {
                                let response = Response::builder()
                                    .status(StatusCode::NOT_FOUND)
                                    .body(Full::new(Bytes::from("Not found")))
                                    .unwrap();
                                return Ok::<_, Infallible>(response);
                            }
                        };

                        Ok::<_, Infallible>(Response::new(Full::new(Bytes::from(body))))
                    }
                });

                let _ = hyper_util::server::conn::auto::Builder::new(
                    hyper_util::rt::TokioExecutor::new(),
                )
                .serve_connection(io, service)
                .await;
            });
        }
    });

    (addr, handle)
}

/// Start a proxy with a customised configuration on a pre-bound listener (no port race).
/// Every proxy gets its own temporary cache directory, so tests share no state.
async fn start_proxy_with(
    configure: impl FnOnce(&mut Config),
) -> (SocketAddr, tokio::task::JoinHandle<()>) {
    // Only the first call has an effect; output is shown with RUST_LOG and --nocapture
    let _ = tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .with_test_writer()
        .try_init();

    let cache_dir = tempfile::TempDir::new().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let mut config = Config {
        bind_addr: addr,
        ..Config::default()
    };
    config.cache.cache_dir = cache_dir.path().to_path_buf();
    configure(&mut config);

    let server = ProxyServer::new(config).await.unwrap();
    let handle = tokio::spawn(async move {
        let _cache_dir = cache_dir; // removed when the server stops
        let _ = server.serve(listener).await;
    });

    // Wait for server readiness with retry instead of fixed sleep
    wait_for_server(addr).await;

    (addr, handle)
}

async fn start_proxy_server() -> (SocketAddr, tokio::task::JoinHandle<()>) {
    start_proxy_with(|_| {}).await
}

/// Wait for a server to become ready by retrying TCP connections
async fn wait_for_server(addr: SocketAddr) {
    for _ in 0..100 {
        if tokio::net::TcpStream::connect(addr).await.is_ok() {
            return;
        }
        sleep(Duration::from_millis(10)).await;
    }
    panic!("Server at {} didn't start within 1 second", addr);
}

#[tokio::test]
async fn test_basic_proxy_request() {
    // Start test HTTP server
    let (origin_addr, _origin_handle) = start_test_server().await;

    // Start proxy server
    let (proxy_addr, _proxy_handle) = start_proxy_server().await;

    // Make request through proxy
    let client = reqwest::Client::builder()
        .proxy(reqwest::Proxy::http(format!("http://{}", proxy_addr)).unwrap())
        .build()
        .unwrap();

    let response = client
        .get(format!("http://{}/test", origin_addr))
        .send()
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::OK);
    let body = response.text().await.unwrap();
    assert_eq!(body, "Hello from test server");
}

#[tokio::test]
async fn test_cache_hit_miss_behavior() {
    let (origin_addr, _origin_handle) = start_test_server().await;
    let (proxy_addr, _proxy_handle) = start_proxy_server().await;

    let client = reqwest::Client::builder()
        .proxy(reqwest::Proxy::http(format!("http://{}", proxy_addr)).unwrap())
        .build()
        .unwrap();

    // First request - should be cache miss
    let response1 = client
        .get(format!("http://{}/test", origin_addr))
        .send()
        .await
        .unwrap();

    assert_eq!(response1.status(), StatusCode::OK);
    let body1 = response1.text().await.unwrap();

    // Second request - should be cache hit
    let response2 = get_until_hit(&client, &format!("http://{}/test", origin_addr)).await;

    assert_eq!(response2.status(), StatusCode::OK);

    // Check for cache hit header and TTL before consuming body
    let has_cache_hit = response2
        .headers()
        .get("x-cache")
        .map(|v| v.to_str().unwrap())
        == Some("HIT");
    let cache_ttl = response2
        .headers()
        .get("x-cache-ttl")
        .and_then(|v| v.to_str().ok())
        .map(|s| s.to_string());
    let body2 = response2.text().await.unwrap();

    // Both responses should have same content
    assert_eq!(body1, body2);
    assert!(has_cache_hit, "Expected cache HIT header");

    // Verify X-Cache-TTL header is present and is a valid number
    assert!(
        cache_ttl.is_some(),
        "Expected X-Cache-TTL header on cache hit"
    );
    let ttl_value = cache_ttl
        .unwrap()
        .parse::<u64>()
        .expect("X-Cache-TTL should be a valid number");
    assert!(ttl_value > 0, "X-Cache-TTL should be greater than 0");
    assert!(
        ttl_value <= 7 * 24 * 60 * 60,
        "X-Cache-TTL should not exceed default TTL of 7 days"
    );
}

#[tokio::test]
async fn test_concurrent_requests_cause_a_single_download() {
    let (origin, hits) = start_origin(|_| async {
        sleep(Duration::from_millis(300)).await;
        Response::new(full("Slow response"))
    })
    .await;
    let (proxy, _handle) = start_proxy_server().await;
    let client = proxied(proxy);

    let requests = (0..5).map(|_| async {
        let response = client.get(format!("http://{}/slow", origin)).send();
        response.await.unwrap().text().await.unwrap()
    });
    for body in futures::future::join_all(requests).await {
        assert_eq!(body, "Slow response");
    }
    assert_eq!(hits.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn test_streaming_large_file() {
    let (origin_addr, _origin_handle) = start_test_server().await;
    let (proxy_addr, _proxy_handle) = start_proxy_server().await;

    let client = reqwest::Client::builder()
        .proxy(reqwest::Proxy::http(format!("http://{}", proxy_addr)).unwrap())
        .build()
        .unwrap();

    // Request large file
    let response = client
        .get(format!("http://{}/large", origin_addr))
        .send()
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::OK);

    // Get the body and verify size
    let body = response.bytes().await.unwrap();
    let total_bytes = body.len();

    // Should have received 1MB
    assert_eq!(total_bytes, 1024 * 1024);
}

#[tokio::test]
async fn test_cache_control_headers() {
    let (origin_addr, _origin_handle) = start_test_server().await;
    let (proxy_addr, _proxy_handle) = start_proxy_server().await;

    let client = reqwest::Client::builder()
        .proxy(reqwest::Proxy::http(format!("http://{}", proxy_addr)).unwrap())
        .build()
        .unwrap();

    // Request resource with cache-control header
    let response = client
        .get(format!("http://{}/cache-control", origin_addr))
        .send()
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::OK);
    let body = response.text().await.unwrap();
    assert_eq!(body, "Cached content");

    // Second request should be served from cache
    let response2 = get_until_hit(&client, &format!("http://{}/cache-control", origin_addr)).await;

    assert_eq!(response2.status(), StatusCode::OK);
    let has_cache_hit = response2
        .headers()
        .get("x-cache")
        .map(|v| v.to_str().unwrap())
        == Some("HIT");
    assert!(has_cache_hit, "Expected cache HIT header");
}

#[tokio::test]
async fn test_proxy_roundtrip() {
    let (origin_addr, _origin_handle) = start_test_server().await;
    let (proxy_addr, _proxy_handle) = start_proxy_server().await;

    let client = reqwest::Client::builder()
        .proxy(reqwest::Proxy::http(format!("http://{}", proxy_addr)).unwrap())
        .build()
        .unwrap();

    let response = client
        .get(format!("http://{}/test", origin_addr))
        .send()
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::OK);
    let body = response.text().await.unwrap();
    assert_eq!(body, "Hello from test server");
}

#[tokio::test]
async fn test_apt_request_detection() {
    use squiddish::apt::{is_apt_package_file, is_apt_package_list, is_apt_request};

    // Test APT request detection
    assert!(is_apt_request(
        "http://archive.ubuntu.com/ubuntu/pool/main/a/apache2/apache2_2.4.41-4ubuntu3_amd64.deb"
    ));
    assert!(is_apt_request(
        "http://deb.debian.org/debian/dists/stable/main/binary-amd64/Packages.gz"
    ));
    assert!(!is_apt_request("http://example.com/file.tar.gz"));

    // Test package file detection
    assert!(is_apt_package_file(
        "http://archive.ubuntu.com/ubuntu/pool/main/a/apache2/apache2_2.4.41-4ubuntu3_amd64.deb"
    ));
    assert!(!is_apt_package_file(
        "http://archive.ubuntu.com/ubuntu/dists/stable/Release"
    ));

    // Test package list detection
    assert!(is_apt_package_list(
        "http://archive.ubuntu.com/ubuntu/dists/stable/main/binary-amd64/Packages.gz"
    ));
    assert!(is_apt_package_list(
        "http://archive.ubuntu.com/ubuntu/dists/stable/InRelease"
    ));
    assert!(!is_apt_package_list(
        "http://archive.ubuntu.com/ubuntu/pool/main/a/apache2/apache2_2.4.41-4ubuntu3_amd64.deb"
    ));
}

#[tokio::test]
async fn test_concurrent_downloads_preserve_headers() {
    let (origin_addr, _origin_handle) = start_test_server().await;
    let (proxy_addr, _proxy_handle) = start_proxy_server().await;

    let client = reqwest::Client::builder()
        .proxy(reqwest::Proxy::http(format!("http://{}", proxy_addr)).unwrap())
        .build()
        .unwrap();

    // Start 3 concurrent requests for the same slow resource that returns explicit headers
    let mut handles = vec![];
    for i in 0..3 {
        let client = client.clone();
        let url = format!("http://{}/slow-typed", origin_addr);

        let handle = tokio::spawn(async move {
            let response = client.get(&url).send().await.unwrap();
            let status = response.status();
            let content_type = response
                .headers()
                .get("content-type")
                .map(|v| v.to_str().unwrap().to_string());
            let x_test = response
                .headers()
                .get("x-test-header")
                .map(|v| v.to_str().unwrap().to_string());
            let body = response.text().await.unwrap();
            (i, status, content_type, x_test, body)
        });

        handles.push(handle);
        // Stagger slightly so some join the in-flight download
        sleep(Duration::from_millis(20)).await;
    }

    let results: Vec<_> = futures::future::join_all(handles)
        .await
        .into_iter()
        .map(|r| r.unwrap())
        .collect();

    // ALL responses must have correct status, headers, and body
    for (i, status, content_type, x_test, body) in &results {
        assert_eq!(
            *status,
            StatusCode::OK,
            "Request {} got wrong status: {:?}",
            i,
            status
        );
        assert_eq!(
            content_type.as_deref(),
            Some("application/octet-stream"),
            "Request {} missing or wrong content-type header",
            i
        );
        assert_eq!(
            x_test.as_deref(),
            Some("test-value"),
            "Request {} missing or wrong x-test-header",
            i
        );
        assert_eq!(body, "typed slow response", "Request {} wrong body", i);
    }
}

#[tokio::test]
async fn test_vary_header_support() {
    // Start test HTTP server
    let (origin_addr, _origin_handle) = start_test_server().await;

    // Start proxy server
    let (proxy_addr, _proxy_handle) = start_proxy_server().await;

    // Create client configured to use proxy
    let client = reqwest::Client::builder()
        .proxy(reqwest::Proxy::http(format!("http://{}", proxy_addr)).unwrap())
        .build()
        .unwrap();

    // First request with gzip Accept-Encoding
    let response1 = client
        .get(format!("http://{}/vary", origin_addr))
        .header("Accept-Encoding", "gzip")
        .send()
        .await
        .unwrap();

    assert_eq!(response1.status(), StatusCode::OK);
    let body1 = response1.text().await.unwrap();
    assert_eq!(body1, "gzip content");

    // Second request with no Accept-Encoding (should get different cached response)
    let response2 = client
        .get(format!("http://{}/vary", origin_addr))
        .send()
        .await
        .unwrap();

    assert_eq!(response2.status(), StatusCode::OK);
    let body2 = response2.text().await.unwrap();
    assert_eq!(body2, "plain content");

    // Third request with gzip again - should hit cache and get gzip content
    let response3 = client
        .get(format!("http://{}/vary", origin_addr))
        .header("Accept-Encoding", "gzip")
        .send()
        .await
        .unwrap();

    assert_eq!(response3.status(), StatusCode::OK);
    let body3 = response3.text().await.unwrap();
    assert_eq!(body3, "gzip content");
}

#[tokio::test]
async fn test_post_passthrough() {
    let (origin_addr, _origin_handle) = start_test_server().await;
    let (proxy_addr, _proxy_handle) = start_proxy_server().await;

    let client = reqwest::Client::builder()
        .proxy(reqwest::Proxy::http(format!("http://{}", proxy_addr)).unwrap())
        .build()
        .unwrap();

    // POST requests should pass through without caching
    let response = client
        .post(format!("http://{}/echo", origin_addr))
        .body("hello world")
        .send()
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::OK);
    let body = response.text().await.unwrap();
    assert_eq!(body, "POST: hello world");
}

#[tokio::test]
async fn test_blocked_host_rejected() {
    let (origin_addr, _origin_handle) = start_test_server().await;

    // Block the origin host (127.0.0.1)
    let (proxy_addr, _proxy_handle) =
        start_proxy_with(|c| c.security.blocked_hosts = vec!["127.0.0.1".to_string()]).await;

    let client = reqwest::Client::builder()
        .proxy(reqwest::Proxy::http(format!("http://{}", proxy_addr)).unwrap())
        .build()
        .unwrap();

    let response = client
        .get(format!("http://{}/test", origin_addr))
        .send()
        .await
        .unwrap();

    // Should get a 400 error page because the host is blocked (validation failure)
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let body = response.text().await.unwrap();
    assert!(
        body.contains("Host blocked"),
        "Expected blocked host error, got: {}",
        body
    );
}

// ---------------------------------------------------------------------------
// Proxy semantics: programmable origin and raw client
// ---------------------------------------------------------------------------

type OriginBody = UnsyncBoxBody<Bytes, std::io::Error>;

fn full(body: impl Into<Bytes>) -> OriginBody {
    Full::new(body.into())
        .map_err(|never| match never {})
        .boxed_unsync()
}

fn chunks(
    stream: impl futures::Stream<Item = Result<Bytes, std::io::Error>> + Send + 'static,
) -> OriginBody {
    StreamBody::new(stream.map_ok(Frame::data)).boxed_unsync()
}

/// Start an origin that answers with `respond`; returns its address and a request counter.
async fn start_origin<F, Fut>(respond: F) -> (SocketAddr, Arc<AtomicUsize>)
where
    F: Fn(Request<Incoming>) -> Fut + Send + Sync + 'static,
    Fut: std::future::Future<Output = Response<OriginBody>> + Send + 'static,
{
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let hits = Arc::new(AtomicUsize::new(0));
    let counter = hits.clone();
    let respond = Arc::new(respond);

    tokio::spawn(async move {
        loop {
            let (stream, _) = listener.accept().await.unwrap();
            let respond = respond.clone();
            let counter = counter.clone();
            tokio::spawn(async move {
                let service = service_fn(move |req| {
                    counter.fetch_add(1, Ordering::SeqCst);
                    let response = respond(req);
                    async move { Ok::<_, Infallible>(response.await) }
                });
                let _ = hyper::server::conn::http1::Builder::new()
                    .serve_connection(hyper_util::rt::TokioIo::new(stream), service)
                    .await;
            });
        }
    });

    (addr, hits)
}

/// Client that uses the proxy and never pools connections.
fn proxied(proxy: SocketAddr) -> reqwest::Client {
    reqwest::Client::builder()
        .proxy(reqwest::Proxy::http(format!("http://{}", proxy)).unwrap())
        .pool_max_idle_per_host(0)
        .build()
        .unwrap()
}

/// Send raw bytes to the proxy and read until it closes the connection.
async fn raw_exchange(proxy: SocketAddr, request: &str) -> Vec<u8> {
    let mut stream = TcpStream::connect(proxy).await.unwrap();
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut response = Vec::new();
    timeout(Duration::from_secs(10), stream.read_to_end(&mut response))
        .await
        .expect("proxy did not finish the response")
        .unwrap();
    response
}

/// Repeat a GET until it is answered from the cache. Storing happens after the last
/// byte is delivered, so a request sent immediately afterwards may still join the download.
async fn get_until_hit(client: &reqwest::Client, url: &str) -> reqwest::Response {
    for _ in 0..100 {
        let response = client.get(url).send().await.unwrap();
        if response.headers().contains_key("x-cache") {
            return response;
        }
        response.bytes().await.unwrap();
        sleep(Duration::from_millis(10)).await;
    }
    panic!("{} was never served from the cache", url);
}

fn header(req: &Request<Incoming>, name: &str) -> String {
    req.headers()
        .get(name)
        .map(|v| v.to_str().unwrap().to_string())
        .unwrap_or_default()
}

#[tokio::test]
async fn test_partial_response_is_not_reused_for_full_request() {
    let (origin, _) = start_origin(|req| async move {
        if req.headers().contains_key("range") {
            Response::builder()
                .status(206)
                .header("content-range", "bytes 6-10/11")
                .body(full("world"))
                .unwrap()
        } else {
            Response::new(full("hello world"))
        }
    })
    .await;
    let (proxy, _handle) = start_proxy_server().await;
    let client = proxied(proxy);
    let url = format!("http://{}/pool/a.deb", origin);

    let partial = client
        .get(&url)
        .header("range", "bytes=6-")
        .send()
        .await
        .unwrap();
    assert_eq!(partial.status(), 206);
    assert_eq!(partial.text().await.unwrap(), "world");
    sleep(Duration::from_millis(50)).await;

    let complete = client.get(&url).send().await.unwrap();
    assert_eq!(complete.status(), 200);
    assert_eq!(complete.text().await.unwrap(), "hello world");
}

#[tokio::test]
async fn test_host_header_is_derived_from_request_target() {
    let (origin, _) =
        start_origin(|req| async move { Response::new(full(header(&req, "host"))) }).await;
    let (proxy, _handle) = start_proxy_server().await;

    let response = raw_exchange(
        proxy,
        &format!(
            "GET http://{origin}/x HTTP/1.1\r\nHost: evil.example\r\nConnection: close\r\n\r\n"
        ),
    )
    .await;
    let response = String::from_utf8(response).unwrap();
    assert!(!response.contains("evil.example"), "{}", response);
    assert!(response.contains(&origin.to_string()), "{}", response);
}

#[tokio::test]
async fn test_concurrent_private_responses_are_not_shared() {
    let (origin, _) = start_origin(|req| async move {
        sleep(Duration::from_millis(200)).await;
        Response::builder()
            .header("cache-control", "private")
            .body(full(header(&req, "cookie")))
            .unwrap()
    })
    .await;
    let (proxy, _handle) = start_proxy_server().await;
    let client = proxied(proxy);

    let requests = ["alice", "bob", "carol"].map(|user| {
        let request = client
            .get(format!("http://{}/account", origin))
            .header("cookie", user);
        async move { (user, request.send().await.unwrap().text().await.unwrap()) }
    });
    for (user, body) in futures::future::join_all(requests).await {
        assert_eq!(user, body, "{} received the response of {}", user, body);
    }
}

#[tokio::test]
async fn test_authorized_and_cookie_setting_responses_are_not_cached() {
    let (origin, hits) = start_origin(|req| async move {
        let mut response = Response::new(full(header(&req, "authorization")));
        if req.uri().path() == "/login" {
            let cookie = "session=1".parse().unwrap();
            response.headers_mut().insert("set-cookie", cookie);
        }
        response
    })
    .await;
    let (proxy, _handle) = start_proxy_server().await;
    let client = proxied(proxy);

    let secret = client
        .get(format!("http://{}/secret", origin))
        .header("authorization", "Bearer token");
    assert_eq!(
        secret.send().await.unwrap().text().await.unwrap(),
        "Bearer token"
    );
    sleep(Duration::from_millis(50)).await;
    let anonymous = client.get(format!("http://{}/secret", origin));
    assert_eq!(anonymous.send().await.unwrap().text().await.unwrap(), "");

    let before = hits.load(Ordering::SeqCst);
    for _ in 0..2 {
        let login = client.get(format!("http://{}/login", origin));
        login.send().await.unwrap().bytes().await.unwrap();
        sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(hits.load(Ordering::SeqCst), before + 2);
}

#[tokio::test]
async fn test_vary_on_uncommon_header_is_respected() {
    let (origin, hits) = start_origin(|req| async move {
        sleep(Duration::from_millis(100)).await;
        Response::builder()
            .header("vary", "Accept-Language")
            .body(full(header(&req, "accept-language")))
            .unwrap()
    })
    .await;
    let (proxy, _handle) = start_proxy_server().await;
    let client = proxied(proxy);
    let url = format!("http://{}/greeting", origin);
    let get = |language: &'static str| {
        let request = client.get(&url).header("accept-language", language);
        async move { request.send().await.unwrap().text().await.unwrap() }
    };

    // Concurrent (in-flight) and sequential (cached) requests both respect Vary
    assert_eq!(
        futures::join!(get("de"), get("fr")),
        ("de".into(), "fr".into())
    );
    sleep(Duration::from_millis(50)).await;
    assert_eq!(get("it").await, "it");
    sleep(Duration::from_millis(50)).await;

    // The same variant is still served from the cache
    let before = hits.load(Ordering::SeqCst);
    assert_eq!(get("it").await, "it");
    assert_eq!(hits.load(Ordering::SeqCst), before);
}

#[tokio::test]
async fn test_slow_client_receives_complete_body() {
    const CHUNKS: usize = 6000;
    const CHUNK_SIZE: usize = 8 * 1024;
    let (origin, _) = start_origin(|_| async {
        Response::new(chunks(futures::stream::iter(
            (0..CHUNKS).map(|i| Ok(Bytes::from(vec![i as u8; CHUNK_SIZE]))),
        )))
    })
    .await;
    let (proxy, _handle) = start_proxy_server().await;

    let mut response = proxied(proxy)
        .get(format!("http://{}/big", origin))
        .send()
        .await
        .unwrap();
    // Let the download run far ahead of this client
    sleep(Duration::from_millis(1000)).await;
    let mut received = 0;
    while let Some(chunk) = response.chunk().await.expect("body was aborted") {
        received += chunk.len();
    }
    assert_eq!(received, CHUNKS * CHUNK_SIZE);
}

#[tokio::test]
async fn test_upstream_abort_is_not_a_clean_end_of_body() {
    let (origin, _) = start_origin(|_| async {
        Response::new(chunks(futures::stream::unfold(0, |i| async move {
            sleep(Duration::from_millis(50)).await;
            match i {
                0 => Some((Ok(Bytes::from("partial")), 1)),
                _ => Some((Err(std::io::Error::other("crash")), 2)),
            }
        })))
    })
    .await;
    let (proxy, _handle) = start_proxy_server().await;
    let client = proxied(proxy);
    let url = format!("http://{}/broken", origin);

    let fetch = || async { client.get(&url).send().await?.bytes().await };
    let (first, second) = futures::join!(fetch(), fetch());
    assert!(first.is_err() && second.is_err());
}

#[tokio::test]
async fn test_uncacheable_download_stops_when_client_leaves() {
    struct NotifyOnDrop(tokio::sync::mpsc::UnboundedSender<()>);
    impl Drop for NotifyOnDrop {
        fn drop(&mut self) {
            let _ = self.0.send(());
        }
    }
    let (dropped_tx, mut dropped_rx) = tokio::sync::mpsc::unbounded_channel();
    let (origin, _) = start_origin(move |_| {
        let guard = NotifyOnDrop(dropped_tx.clone());
        async move {
            let endless = futures::stream::unfold(guard, |guard| async {
                sleep(Duration::from_millis(5)).await;
                Some((Ok(Bytes::from("tick")), guard))
            });
            Response::builder()
                .header("cache-control", "no-store")
                .body(chunks(endless))
                .unwrap()
        }
    })
    .await;
    let (proxy, _handle) = start_proxy_server().await;

    let mut response = proxied(proxy)
        .get(format!("http://{}/live", origin))
        .send()
        .await
        .unwrap();
    assert!(response.chunk().await.unwrap().is_some());
    drop(response);
    timeout(Duration::from_secs(3), dropped_rx.recv())
        .await
        .expect("upstream download kept running without any client");
}

#[tokio::test]
async fn test_passthrough_streams_request_and_response() {
    // The origin echoes, so the first echo proves neither direction is buffered
    let (origin, _) = start_origin(|req| async move {
        Response::new(
            req.into_body()
                .map_err(std::io::Error::other)
                .boxed_unsync(),
        )
    })
    .await;
    let (proxy, _handle) = start_proxy_server().await;

    let (tx, rx) = tokio::sync::mpsc::unbounded_channel::<Result<Bytes, std::io::Error>>();
    let body = chunks(tokio_stream::wrappers::UnboundedReceiverStream::new(rx));
    tx.send(Ok(Bytes::from("ping"))).unwrap();

    let stream = TcpStream::connect(proxy).await.unwrap();
    let (mut sender, connection) =
        hyper::client::conn::http1::handshake(hyper_util::rt::TokioIo::new(stream))
            .await
            .unwrap();
    tokio::spawn(connection);
    let request = Request::post(format!("http://{}/echo", origin))
        .header("host", origin.to_string())
        .body(body)
        .unwrap();
    let mut response = timeout(Duration::from_secs(3), sender.send_request(request))
        .await
        .expect("request body was buffered")
        .unwrap();
    let first = timeout(Duration::from_secs(3), response.body_mut().frame())
        .await
        .expect("response body was buffered");
    assert_eq!(first.unwrap().unwrap().into_data().unwrap(), "ping");
    drop(tx);
    assert!(response.body_mut().frame().await.is_none());
}

#[tokio::test]
async fn test_conditional_requests_use_and_fill_the_cache() {
    const MODIFIED: &str = "Sat, 01 Jan 2022 00:00:00 GMT";
    let (origin, hits) = start_origin(|req| async move {
        sleep(Duration::from_millis(100)).await;
        let conditional = req.headers().contains_key("if-modified-since")
            || req.headers().contains_key("if-none-match");
        Response::builder()
            .status(if conditional { 304 } else { 200 })
            .header("last-modified", MODIFIED)
            .header("etag", "\"v1\"")
            .body(full(if conditional { "" } else { "release" }))
            .unwrap()
    })
    .await;
    let (proxy, _handle) = start_proxy_server().await;
    let client = proxied(proxy);
    let url = format!("http://{}/dists/stable/InRelease", origin);
    let conditional =
        |date: &'static str| client.get(&url).header("if-modified-since", date).send();

    // A miss is answered correctly for both kinds of client, with one upstream request
    let plain = client.get(&url).send();
    let etag = client.get(&url).header("if-none-match", "\"v1\"").send();
    let (not_modified, etag, plain) = futures::join!(conditional(MODIFIED), etag, plain);
    assert_eq!(not_modified.unwrap().status(), 304);
    assert_eq!(etag.unwrap().status(), 304);
    assert_eq!(hits.load(Ordering::SeqCst), 1);
    let plain = plain.unwrap();
    assert_eq!(plain.status(), 200);
    assert_eq!(plain.text().await.unwrap(), "release");

    // ...and so is a hit
    get_until_hit(&client, &url).await;
    let before = hits.load(Ordering::SeqCst);
    assert_eq!(conditional(MODIFIED).await.unwrap().status(), 304);
    let older = conditional("Fri, 01 Jan 2021 00:00:00 GMT").await.unwrap();
    assert_eq!(older.status(), 200);
    assert_eq!(older.text().await.unwrap(), "release");
    assert_eq!(hits.load(Ordering::SeqCst), before);
}

#[tokio::test]
async fn test_request_cache_control() {
    let counter = Arc::new(AtomicUsize::new(0));
    let (origin, _) = start_origin(move |_| {
        let n = counter.fetch_add(1, Ordering::SeqCst);
        async move { Response::new(full(n.to_string())) }
    })
    .await;
    let (proxy, _handle) = start_proxy_server().await;
    let client = proxied(proxy);
    let url = format!("http://{}/counter", origin);
    let get = |cache_control: &'static str| {
        let request = client.get(&url).header("cache-control", cache_control);
        async move {
            let body = request.send().await.unwrap().text().await.unwrap();
            sleep(Duration::from_millis(50)).await;
            body
        }
    };

    assert_eq!(get("").await, "0");
    assert_eq!(get("").await, "0");
    // apt sends max-age=0 for every index; the configured TTLs deliberately win
    assert_eq!(get("max-age=0").await, "0");
    // no-store is neither answered from nor written to the cache
    assert_eq!(get("no-store").await, "1");
    assert_eq!(get("").await, "0");
    // no-cache refreshes the stored copy
    assert_eq!(get("no-cache").await, "2");
    assert_eq!(get("").await, "2");
}

#[tokio::test]
async fn test_age_is_accounted_for() {
    let (origin, _) = start_origin(|_| async {
        Response::builder()
            .header("cache-control", "max-age=3600")
            .header("age", "3000")
            .body(full("cdn"))
            .unwrap()
    })
    .await;
    let (proxy, _handle) = start_proxy_server().await;

    let hit = get_until_hit(&proxied(proxy), &format!("http://{}/cdn", origin)).await;
    let number = |name: &str| -> u64 {
        assert_eq!(hit.headers().get_all(name).iter().count(), 1, "{}", name);
        hit.headers()[name].to_str().unwrap().parse().unwrap()
    };
    assert!((3000..3010).contains(&number("age")));
    assert!((590..=600).contains(&number("x-cache-ttl")));
}

#[tokio::test]
async fn test_header_bytes_and_head_length_are_preserved() {
    let (origin, _) = start_origin(|_| async {
        let name = hyper::header::HeaderValue::from_bytes(b"caf\xe9.txt").unwrap();
        Response::builder()
            .header("x-name", name)
            .header("x-cache", "MISS from origin")
            .header("x-cache-ttl", "1")
            .body(full("12345"))
            .unwrap()
    })
    .await;
    let (proxy, _handle) = start_proxy_server().await;
    let client = proxied(proxy);
    let url = format!("http://{}/file", origin);

    let miss = client.get(&url).send().await.unwrap();
    assert_eq!(miss.headers()["x-name"].as_bytes(), b"caf\xe9.txt");
    assert!(!miss.headers().contains_key("x-cache"));
    assert!(!miss.headers().contains_key("x-cache-ttl"));
    miss.bytes().await.unwrap();
    sleep(Duration::from_millis(50)).await;
    let hit = client.get(&url).send().await.unwrap();
    assert_eq!(hit.headers()["x-name"].as_bytes(), b"caf\xe9.txt");
    assert_eq!(hit.headers().get_all("x-cache").iter().count(), 1);
    assert_eq!(hit.headers()["x-cache"], "HIT");

    for _ in 0..2 {
        let head = client.head(&url).send().await.unwrap();
        assert_eq!(head.headers()["content-length"], "5");
        sleep(Duration::from_millis(50)).await;
    }
}

#[tokio::test]
async fn test_corrupt_disk_entry_is_replaced() {
    let (origin, hits) =
        start_origin(|_| async { Response::new(full(vec![7u8; 2 * 1024 * 1024])) }).await;
    let dir = tempfile::TempDir::new().unwrap();
    let path = dir.path().to_path_buf();
    // Memory is too small for the entry, so hits come from disk
    let (proxy, _handle) = start_proxy_with(|c| {
        c.cache.cache_dir = path;
        c.cache.memory_size = 1024;
    })
    .await;
    let client = proxied(proxy);
    let url = format!("http://{}/pool/big.deb", origin);
    get_until_hit(&client, &url).await;

    for (extension, contents) in [("meta", "{broken"), ("data", "truncated")] {
        let mut damaged = 0;
        let mut stack = vec![dir.path().to_path_buf()];
        while let Some(current) = stack.pop() {
            for entry in std::fs::read_dir(current).unwrap() {
                let file = entry.unwrap().path();
                if file.is_dir() {
                    stack.push(file);
                } else if file.extension().is_some_and(|e| e == extension) {
                    std::fs::write(file, contents).unwrap();
                    damaged += 1;
                }
            }
        }
        assert_eq!(damaged, 1);

        let before = hits.load(Ordering::SeqCst);
        let response = client.get(&url).send().await.unwrap();
        assert_eq!(response.status(), 200, "damaged {} file", extension);
        assert_eq!(response.bytes().await.unwrap().len(), 2 * 1024 * 1024);
        assert_eq!(hits.load(Ordering::SeqCst), before + 1);
        get_until_hit(&client, &url).await;
    }
}

#[tokio::test]
async fn test_blocked_host_spellings() {
    let (proxy, _handle) = start_proxy_with(|c| {
        c.security.blocked_hosts = ["*.blocked.example", "[::1]", "127.0.0.1"]
            .map(String::from)
            .to_vec()
    })
    .await;
    for (target, reason) in [
        ("blocked.example.", "Host blocked"),
        ("a.BLOCKED.example", "Host blocked"),
        ("[::1]:9", "Host blocked"),
        ("127.1", "Invalid IP address"),
        ("0x7f000001", "Invalid IP address"),
    ] {
        let request = format!(
            "GET http://{target}/ HTTP/1.1\r\nHost: ok.example\r\nConnection: close\r\n\r\n"
        );
        let response = String::from_utf8(raw_exchange(proxy, &request).await).unwrap();
        assert!(response.contains(reason), "{}: {}", target, response);
    }
}

#[tokio::test]
async fn test_error_status_and_messages() {
    let (origin, _) = start_origin(|req| async move {
        if req.uri().path() == "/stall" {
            sleep(Duration::from_secs(30)).await;
        }
        Response::new(full("0123456789"))
    })
    .await;
    let (proxy, _handle) = start_proxy_with(|c| {
        c.security.max_body_size = 5;
        c.security.timeout_seconds = 1;
    })
    .await;
    let client = proxied(proxy);

    let too_large = client.get(format!("http://{}/large", origin));
    assert_eq!(too_large.send().await.unwrap().status(), 502);
    let upload = client
        .post(format!("http://{}/", origin))
        .body("0123456789");
    assert_eq!(upload.send().await.unwrap().status(), 413);
    let stalled = client.get(format!("http://{}/stall", origin));
    assert_eq!(stalled.send().await.unwrap().status(), 504);

    let unresolvable = client
        // Labels are limited to 63 characters, so this fails without asking a DNS server
        .get(format!("http://{}.invalid/", "a".repeat(64)))
        .send();
    let unresolvable = unresolvable.await.unwrap();
    assert_eq!(unresolvable.status(), 502);
    let page = unresolvable.text().await.unwrap();
    assert!(page.contains("DNS lookup failed"), "{}", page);
}

#[tokio::test]
async fn test_idle_connection_releases_its_slot() {
    let (origin, _) = start_origin(|_| async { Response::new(full("ok")) }).await;
    let (proxy, _handle) = start_proxy_with(|c| {
        c.security.max_connections = 1;
        c.security.timeout_seconds = 1;
    })
    .await;

    sleep(Duration::from_millis(100)).await; // let the readiness probe disconnect
    let mut idle = TcpStream::connect(proxy).await.unwrap();
    let mut buffer = [0; 1024];
    timeout(Duration::from_secs(5), idle.read(&mut buffer))
        .await
        .expect("idle connection was never closed")
        .unwrap();
    drop(idle);
    sleep(Duration::from_millis(100)).await;
    let response = proxied(proxy).get(format!("http://{}/", origin)).send();
    assert_eq!(response.await.unwrap().status(), 200);
}

#[tokio::test]
async fn test_connect_tunnel_uses_a_single_connection_slot() {
    let target = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let target_addr = target.local_addr().unwrap();
    tokio::spawn(async move {
        let (mut stream, _) = target.accept().await.unwrap();
        let (mut read, mut write) = stream.split();
        tokio::io::copy(&mut read, &mut write).await.unwrap();
    });
    let (proxy, _handle) = start_proxy_with(|c| {
        c.security.max_connections = 1;
        c.security.strict_https = false;
    })
    .await;
    sleep(Duration::from_millis(100)).await; // let the readiness probe disconnect

    let mut tunnel = TcpStream::connect(proxy).await.unwrap();
    let request = format!("CONNECT {target_addr} HTTP/1.1\r\nHost: {target_addr}\r\n\r\n");
    tunnel.write_all(request.as_bytes()).await.unwrap();
    let mut buffer = [0; 1024];
    let n = tunnel.read(&mut buffer).await.unwrap();
    let reply = String::from_utf8_lossy(&buffer[..n]).to_string();
    assert!(reply.starts_with("HTTP/1.1 200"), "{}", reply);

    // The open tunnel keeps occupying the only slot
    let mut rejected = TcpStream::connect(proxy).await.unwrap();
    let closed = timeout(Duration::from_secs(3), rejected.read(&mut [0; 16])).await;
    assert!(matches!(closed.expect("not rejected"), Ok(0) | Err(_)));

    tunnel.write_all(b"ping").await.unwrap();
    let n = tunnel.read(&mut buffer).await.unwrap();
    assert_eq!(&buffer[..n], b"ping");
}

/// Origin that answers every connection with fixed bytes and records what it receives.
async fn start_raw_origin(
    response: &'static str,
) -> (SocketAddr, tokio::sync::mpsc::UnboundedReceiver<String>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
    tokio::spawn(async move {
        loop {
            let (mut stream, _) = listener.accept().await.unwrap();
            let tx = tx.clone();
            tokio::spawn(async move {
                let mut buffer = [0; 4096];
                let n = stream.read(&mut buffer).await.unwrap();
                tx.send(String::from_utf8_lossy(&buffer[..n]).to_lowercase())
                    .unwrap();
                stream.write_all(response.as_bytes()).await.unwrap();
            });
        }
    });
    (addr, rx)
}

#[tokio::test]
async fn test_conflicting_request_length_is_not_forwarded() {
    let (origin, mut received) =
        start_raw_origin("HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok").await;
    let (proxy, _handle) = start_proxy_server().await;
    for method in ["POST", "GET"] {
        let request = format!(
            "{method} http://{origin}/ HTTP/1.1\r\nHost: {origin}\r\nConnection: close\r\n\
             Content-Length: 50\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n"
        );
        raw_exchange(proxy, &request).await;
        let forwarded = received.recv().await.unwrap();
        assert!(!forwarded.contains("content-length: 50"), "{}", forwarded);
    }
}

#[tokio::test]
async fn test_get_request_with_body_is_forwarded_uncached() {
    let (origin, _) = start_origin(|req| async move {
        Response::new(full(req.into_body().collect().await.unwrap().to_bytes()))
    })
    .await;
    let (proxy, _handle) = start_proxy_server().await;
    for (framing, body) in [
        ("Content-Length: 3", "one"),
        ("Transfer-Encoding: chunked", "3\r\ntwo\r\n0\r\n\r\n"),
    ] {
        let request = format!(
            "GET http://{origin}/search HTTP/1.1\r\nHost: {origin}\r\n\
             Connection: close\r\n{framing}\r\n\r\n{body}"
        );
        let response = String::from_utf8(raw_exchange(proxy, &request).await).unwrap();
        let expected = if body == "one" { "one" } else { "two" };
        assert!(response.ends_with(expected), "{}", response);
    }
}

#[tokio::test]
async fn test_conflicting_response_length_is_not_forwarded() {
    let (origin, _received) = start_raw_origin(
        "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nContent-Length: 5\r\n\r\n\
         a\r\nhelloEXTRA\r\n0\r\n\r\n",
    )
    .await;
    let (proxy, _handle) = start_proxy_server().await;
    let client = proxied(proxy);
    let url = format!("http://{}/", origin);
    let miss = client.get(&url).send().await.unwrap();
    assert_eq!(miss.text().await.unwrap(), "helloEXTRA");
    let hit = get_until_hit(&client, &url).await;
    assert_eq!(hit.text().await.unwrap(), "helloEXTRA");
}

#[tokio::test]
async fn test_unsafe_request_invalidates_cached_response() {
    let version = Arc::new(AtomicUsize::new(1));
    let (origin, _) = start_origin(move |req| {
        let is_failing = req.headers().contains_key("x-fail");
        let is_slow = req.headers().contains_key("x-slow");
        let body = version.load(Ordering::SeqCst).to_string();
        if req.method() == "PUT" {
            version.fetch_add(1, Ordering::SeqCst);
        }
        async move {
            if is_slow {
                sleep(Duration::from_millis(400)).await;
            }
            Response::builder()
                .status(if is_failing { 403 } else { 200 })
                .header("x-version", &body)
                .body(full(body.clone()))
                .unwrap()
        }
    })
    .await;
    let (proxy, _handle) = start_proxy_server().await;
    let client = proxied(proxy);
    let url = format!("http://{}/pkg.json", origin);
    let version = |method: &str, encoding: Option<&'static str>| {
        let mut request = client.request(method.parse().unwrap(), &url);
        if let Some(encoding) = encoding {
            request = request.header("accept-encoding", encoding);
        }
        async move {
            let response = request.send().await.unwrap();
            let version = response.headers()["x-version"]
                .to_str()
                .unwrap()
                .to_string();
            response.bytes().await.unwrap();
            sleep(Duration::from_millis(50)).await;
            version
        }
    };

    let variants = [("GET", None), ("GET", Some("gzip")), ("HEAD", Some("gzip"))];
    for (method, encoding) in variants {
        assert_eq!(version(method, encoding).await, "1");
    }

    // A rejected request doesn't invalidate anything
    let put = || {
        client
            .put(&url)
            .header("accept-encoding", "gzip")
            .body("new")
    };
    put().header("x-fail", "1").send().await.unwrap();
    assert_eq!(version("GET", None).await, "1");

    put().send().await.unwrap();
    for (method, encoding) in variants {
        assert_eq!(version(method, encoding).await, "3");
    }

    // A download that began before the update must not be stored afterwards
    let slow_url = format!("{}?slow", url);
    let slow = tokio::spawn(client.get(&slow_url).header("x-slow", "1").send());
    sleep(Duration::from_millis(100)).await;
    client.put(&slow_url).body("new").send().await.unwrap();
    // ...nor be joined
    let current = client.get(&slow_url).send().await.unwrap();
    assert_eq!(current.text().await.unwrap(), "4");
    let outdated = slow.await.unwrap().unwrap();
    assert_eq!(outdated.text().await.unwrap(), "3");
    sleep(Duration::from_millis(50)).await;
    let current = client.get(&slow_url).send().await.unwrap();
    assert_eq!(current.text().await.unwrap(), "4");
}

fn count_files(dir: &std::path::Path) -> usize {
    std::fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .map(|path| if path.is_dir() { count_files(&path) } else { 1 })
        .sum()
}

#[tokio::test]
async fn test_update_takes_effect_even_if_its_client_leaves() {
    let version = Arc::new(AtomicUsize::new(1));
    let (origin, _) = start_origin(move |req| {
        let version = version.clone();
        async move {
            if req.method() == "PUT" {
                sleep(Duration::from_millis(300)).await;
                version.fetch_add(1, Ordering::SeqCst);
            }
            // Large enough for the disk
            Response::new(full(vec![version.load(Ordering::SeqCst) as u8; 2 << 20]))
        }
    })
    .await;
    let dir = tempfile::TempDir::new().unwrap();
    let path = dir.path().to_path_buf();
    let (proxy, _handle) = start_proxy_with(|c| c.cache.cache_dir = path).await;
    let client = proxied(proxy);
    let url = format!("http://{}/file", origin);
    get_until_hit(&client, &url).await;
    // The hit may come from memory while the disk is being written
    for _ in 0..100 {
        if count_files(dir.path()) == 2 {
            break;
        }
        sleep(Duration::from_millis(20)).await;
    }

    let put = client.put(&url).body("new");
    let abandoned = put.timeout(Duration::from_millis(100)).send().await;
    assert!(abandoned.unwrap_err().is_timeout());
    sleep(Duration::from_millis(600)).await;
    assert_eq!(count_files(dir.path()), 0);
    let current = client.get(&url).send().await.unwrap();
    assert_eq!(current.bytes().await.unwrap()[0], 2);
}

#[tokio::test]
async fn test_refresh_to_uncacheable_response_removes_old_copy() {
    let count = Arc::new(AtomicUsize::new(0));
    let (origin, _) = start_origin(move |_| {
        let n = count.fetch_add(1, Ordering::SeqCst);
        async move {
            // An error says nothing about the stored copy, unlike a new version
            Response::builder()
                .status(match n {
                    1 => 503,
                    5 => 404,
                    _ => 200,
                })
                .header("cache-control", if n == 2 { "no-store" } else { "public" })
                .body(full(n.to_string()))
                .unwrap()
        }
    })
    .await;
    let (proxy, _handle) = start_proxy_server().await;
    let client = proxied(proxy);
    let url = format!("http://{}/", origin);
    let get = |cache_control: &'static str| {
        let request = client.get(&url).header("cache-control", cache_control);
        async move { request.send().await.unwrap().text().await.unwrap() }
    };
    get_until_hit(&client, &url).await;
    assert_eq!(get("no-cache").await, "1");
    assert_eq!(get("").await, "0");
    assert_eq!(get("no-cache").await, "2");
    assert_eq!(get("").await, "3");
    get_until_hit(&client, &url).await;
    assert_eq!(get("no-cache").await, "4");
    get_until_hit(&client, &url).await;
    assert_eq!(get("no-cache").await, "5");
    assert_eq!(get("").await, "6");
}

#[tokio::test]
async fn test_conditional_requests_for_uncacheable_resources_are_forwarded() {
    let full_responses = Arc::new(AtomicUsize::new(0));
    let counter = full_responses.clone();
    let (origin, hits) = start_origin(move |req| {
        let conditional = req.headers().contains_key("if-none-match");
        // A later version is cacheable
        let is_new = header(&req, "if-none-match") == "\"v0\"";
        if !conditional {
            counter.fetch_add(1, Ordering::SeqCst);
        }
        async move {
            Response::builder()
                .status(if conditional && !is_new { 304 } else { 200 })
                .header("cache-control", if is_new { "public" } else { "no-cache" })
                .header("etag", "\"v1\"")
                .body(full(if conditional { "" } else { "large" }))
                .unwrap()
        }
    })
    .await;
    let (proxy, _handle) = start_proxy_server().await;
    let client = proxied(proxy);
    let get = |etag: &'static str| {
        let request = client.get(format!("http://{}/", origin));
        async move { request.header("if-none-match", etag).send().await.unwrap() }
    };
    for _ in 0..3 {
        assert_eq!(get("\"v1\"").await.status(), 304);
    }
    assert_eq!(full_responses.load(Ordering::SeqCst), 1);

    // Seeing a cacheable version ends the special treatment: the next request is sent
    // without its condition, in order to fill the cache
    assert_eq!(get("\"v0\"").await.status(), 200);
    assert_eq!(get("\"v1\"").await.status(), 304);
    assert_eq!(full_responses.load(Ordering::SeqCst), 2);
    assert_eq!(hits.load(Ordering::SeqCst), 5);
}

#[tokio::test]
async fn test_unusual_upstream_length_and_port() {
    let (origin, _received) =
        start_raw_origin("HTTP/1.1 200 OK\r\nContent-Length: 5, 5\r\n\r\nhello").await;
    let (proxy, _handle) = start_proxy_server().await;
    let response = proxied(proxy).get(format!("http://{}/", origin)).send();
    assert_eq!(response.await.unwrap().text().await.unwrap(), "hello");

    let request = "GET http://127.0.0.1:99999/ HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n";
    let response = String::from_utf8(raw_exchange(proxy, request).await).unwrap();
    assert!(response.starts_with("HTTP/1.1 400"), "{}", response);
}

#[tokio::test]
async fn test_upload_timeout_measures_inactivity() {
    let (origin, _) = start_origin(|req| async move {
        let body = req.into_body().collect().await;
        Response::new(full(body.map(|b| b.to_bytes()).unwrap_or_default()))
    })
    .await;
    let (proxy, _handle) = start_proxy_with(|c| c.security.timeout_seconds = 1).await;
    let upload = |pieces: usize, pause: u64| async move {
        let mut stream = TcpStream::connect(proxy).await.unwrap();
        let head = format!(
            "POST http://{origin}/ HTTP/1.1\r\nHost: {origin}\r\nConnection: close\r\n\
             Content-Length: 5\r\n\r\n"
        );
        stream.write_all(head.as_bytes()).await.unwrap();
        for _ in 0..pieces {
            sleep(Duration::from_millis(pause)).await;
            stream.write_all(b"x").await.unwrap();
        }
        let mut buffer = vec![0; 4096];
        let read = timeout(Duration::from_secs(4), stream.read(&mut buffer));
        let n = read.await.expect("no response").unwrap();
        String::from_utf8_lossy(&buffer[..n]).to_string()
    };

    let (slow, stalled) = futures::join!(upload(5, 500), upload(2, 0));
    assert!(slow.starts_with("HTTP/1.1 200"), "{}", slow);
    // The client is to blame, not the origin
    assert!(stalled.starts_with("HTTP/1.1 400"), "{}", stalled);
}

#[tokio::test]
async fn test_slow_upload_survives_early_response_headers() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = listener.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let (mut stream, _) = listener.accept().await.unwrap();
            tokio::spawn(async move {
                let mut received = Vec::new();
                while !received.ends_with(b"\r\n\r\n") {
                    received.push(stream.read_u8().await.unwrap());
                }
                let head = b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\n";
                stream.write_all(head).await.unwrap();
                stream.read_exact(&mut [0; 5]).await.unwrap();
                stream.write_all(b"done").await.unwrap();
            });
        }
    });
    let (proxy, _handle) = start_proxy_with(|c| c.security.timeout_seconds = 1).await;

    let mut stream = TcpStream::connect(proxy).await.unwrap();
    let head = format!(
        "POST http://{origin}/ HTTP/1.1\r\nHost: {origin}\r\nConnection: close\r\n\
         Content-Length: 5\r\n\r\n"
    );
    stream.write_all(head.as_bytes()).await.unwrap();
    for _ in 0..5 {
        sleep(Duration::from_millis(500)).await;
        stream.write_all(b"x").await.unwrap();
    }
    let mut response = String::new();
    timeout(Duration::from_secs(4), stream.read_to_string(&mut response))
        .await
        .expect("no complete response")
        .unwrap();
    assert!(response.ends_with("done"), "{}", response);
}

#[tokio::test]
async fn test_stale_pooled_connection_is_replaced() {
    // Answers one request per connection, but only closes it when the next one arrives
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = listener.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let (mut stream, _) = listener.accept().await.unwrap();
            tokio::spawn(async move {
                let mut buffer = [0; 4096];
                let _ = stream.read(&mut buffer).await;
                sleep(Duration::from_millis(100)).await;
                let response = b"HTTP/1.1 200 OK\r\nCache-Control: no-store\r\n\
                    Content-Length: 2\r\n\r\nok";
                stream.write_all(response).await.unwrap();
                let _ = stream.read(&mut buffer).await;
            });
        }
    });
    let (proxy, _handle) = start_proxy_server().await;
    let client = proxied(proxy);
    let get = || async {
        let response = client.get(format!("http://{}/", origin)).send().await;
        assert_eq!(response.unwrap().text().await.unwrap(), "ok");
        sleep(Duration::from_millis(20)).await;
    };
    // Now there are several of them
    futures::join!(get(), get(), get(), get());
    get().await;
    get().await;
}

#[tokio::test]
async fn test_huge_file_is_served_from_disk() {
    const SIZE: usize = 65 * 1024 * 1024;
    let (origin, _) = start_origin(|_| async { Response::new(full(vec![42u8; SIZE])) }).await;
    let (proxy, _handle) = start_proxy_with(|c| c.cache.memory_size = 1024).await;
    let client = proxied(proxy);
    let url = format!("http://{}/pool/huge.deb", origin);

    client
        .get(&url)
        .send()
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    // Storing takes a moment; until then requests join the download
    let hit = get_until_hit(&client, &url).await;
    assert_eq!(hit.content_length(), Some(SIZE as u64));
    let body = hit.bytes().await.unwrap();
    assert_eq!(body.len(), SIZE);
    assert!(body.iter().all(|&b| b == 42));
}

#[cfg(unix)]
struct ProxyProcess {
    process: tokio::process::Child,
    addr: SocketAddr,
}

#[cfg(unix)]
impl ProxyProcess {
    fn command(addr: SocketAddr, cache_dir: &std::path::Path) -> tokio::process::Command {
        let mut command = tokio::process::Command::new(env!("CARGO_BIN_EXE_squiddish"));
        command
            .env("SQUIDDISH_BIND_ADDR", addr.to_string())
            .env("SQUIDDISH_CACHE_DIR", cache_dir)
            .env("SQUIDDISH_STRICT_HTTPS", "false")
            .env("RUST_LOG", "off")
            .kill_on_drop(true);
        command
    }

    async fn start(cache_dir: &std::path::Path) -> Self {
        let probe = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = probe.local_addr().unwrap();
        drop(probe);
        let process = Self::command(addr, cache_dir).spawn().unwrap();
        wait_for_server(addr).await;
        Self { process, addr }
    }

    fn terminate(&self) {
        let pid = self.process.id().unwrap().to_string();
        let kill = std::process::Command::new("kill")
            .args(["-TERM", &pid])
            .status();
        assert!(kill.unwrap().success());
    }

    async fn wait(&mut self, limit: Duration) {
        let status = timeout(limit, self.process.wait())
            .await
            .expect("process did not exit in time")
            .unwrap();
        assert!(status.success(), "{:?}", status);
    }
}

#[cfg(unix)]
#[tokio::test]
async fn test_sigterm_finishes_active_requests() {
    let (origin, _) = start_origin(|_| async {
        sleep(Duration::from_millis(800)).await;
        Response::new(full("finished"))
    })
    .await;
    let dir = tempfile::TempDir::new().unwrap();
    let mut proxy = ProxyProcess::start(dir.path()).await;

    let url = format!("http://{}/", origin);
    let request = tokio::spawn(proxied(proxy.addr).get(url).send());
    sleep(Duration::from_millis(300)).await;
    proxy.terminate();
    let response = request
        .await
        .unwrap()
        .expect("in-flight request was cut off");
    assert_eq!(response.text().await.unwrap(), "finished");
    proxy.wait(Duration::from_secs(5)).await;
}

#[cfg(unix)]
#[tokio::test]
async fn test_sigterm_finishes_storing_but_ignores_idle_clients() {
    const SIZE: usize = 100 * 1024 * 1024;
    let (origin, hits) = start_origin(|_| async { Response::new(full(vec![1u8; SIZE])) }).await;
    let dir = tempfile::TempDir::new().unwrap();
    let mut proxy = ProxyProcess::start(dir.path()).await;
    let url = format!("http://{}/pool/a.deb", origin);

    // This client keeps its connection open
    let client = reqwest::Client::builder()
        .proxy(reqwest::Proxy::http(format!("http://{}", proxy.addr)).unwrap())
        .build()
        .unwrap();
    let body = client.get(&url).send().await.unwrap().bytes().await;
    assert_eq!(body.unwrap().len(), SIZE);
    // ...and so does this one, with a tunnel
    let mut tunnel = TcpStream::connect(proxy.addr).await.unwrap();
    let request = format!("CONNECT {origin} HTTP/1.1\r\nHost: {origin}\r\n\r\n");
    tunnel.write_all(request.as_bytes()).await.unwrap();
    assert!(tunnel.read(&mut [0; 1024]).await.unwrap() > 0);
    proxy.terminate();
    proxy.wait(Duration::from_secs(6)).await;

    let restarted = ProxyProcess::start(dir.path()).await;
    let hit = proxied(restarted.addr).get(&url).send().await.unwrap();
    assert!(hit.headers().contains_key("x-cache"), "file was not stored");
    assert_eq!(hits.load(Ordering::SeqCst), 1);
}

#[cfg(unix)]
#[tokio::test]
async fn test_startup_errors_name_the_cause() {
    let dir = tempfile::TempDir::new().unwrap();
    let occupied = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = occupied.local_addr().unwrap();
    let file = dir.path().join("file");
    std::fs::write(&file, "").unwrap();

    for (cache_dir, cause) in [
        (dir.path(), addr.to_string()),
        (&file, file.display().to_string()),
    ] {
        let output = ProxyProcess::command(addr, cache_dir).output();
        let output = timeout(Duration::from_secs(5), output).await;
        let output = output.expect("process kept running").unwrap();
        assert_eq!(output.status.code(), Some(1));
        let message = String::from_utf8(output.stderr).unwrap();
        assert!(message.contains(&cause), "{}", message);
        assert!(!message.contains("Os {"), "{}", message);
    }
}

#[cfg(unix)]
#[tokio::test]
async fn test_sigterm_during_startup_is_not_lost() {
    // As process 1 of a container, it would be ignored without a handler
    let dir = tempfile::TempDir::new().unwrap();
    // Loading has to take long enough for the signal to arrive meanwhile
    let shard = dir.path().join("00/00");
    std::fs::create_dir_all(&shard).unwrap();
    for i in 0..5000 {
        for extension in ["meta", "data"] {
            std::fs::write(shard.join(format!("{:064x}.{}", i, extension)), "").unwrap();
        }
    }
    let mut process = ProxyProcess::command("127.0.0.1:0".parse().unwrap(), dir.path())
        .env("RUST_LOG", "squiddish=info")
        .stdout(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    let mut output = tokio::io::BufReader::new(process.stdout.take().unwrap());
    let mut line = String::new();
    timeout(Duration::from_secs(5), output.read_line(&mut line))
        .await
        .expect("no output")
        .unwrap();
    assert!(line.contains("Loading cache"), "{}", line);

    let mut proxy = ProxyProcess {
        process,
        addr: "127.0.0.1:0".parse().unwrap(),
    };
    proxy.terminate();
    proxy.wait(Duration::from_secs(5)).await;
    let mut rest = String::new();
    output.read_to_string(&mut rest).await.unwrap();
    assert!(!rest.contains("listening"), "loading was not interrupted");
}
