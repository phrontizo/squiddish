# Squiddish - Development Guide

## Project Overview

Squiddish is a high-performance HTTP caching proxy written in Rust, optimized for APT package managers.
It uses a two-tier cache (memory + disk), concurrent request deduplication via shared downloads,
and CONNECT tunneling for HTTPS passthrough.

## Development Workflow

### Test-Driven Development (TDD)

All changes MUST follow TDD. No exceptions.

1. **Write a failing test first** that describes the expected behavior
2. **Run the test** to confirm it fails for the right reason
3. **Write the minimal implementation** to make the test pass
4. **Refactor** while keeping tests green
5. **Run the full test suite** before considering the change complete

```bash
# Run all tests
cargo test

# Run a specific test
cargo test test_name

# Run tests with output
cargo test -- --nocapture

# Run with logging (integration tests)
RUST_LOG=debug cargo test -- --nocapture
```

### Test Organization

- **Unit tests**: In `#[cfg(test)] mod tests` blocks within each source file
- **Integration tests**: In `tests/integration_test.rs` — full proxy with test HTTP server
- Integration tests use pre-bound listeners (`server.serve(listener)`) to avoid port races
- Integration tests use retry-based `wait_for_server()` instead of fixed sleeps
- Start proxies with `start_proxy_with()`, which gives each one its own temporary cache directory
- Responses are stored after the last byte is delivered: use `get_until_hit()` to wait for a cache hit

## Architecture

### Key Design Decisions

- **No trait for Cache**: `TieredCache` calls `MemoryCache` and `DiskCache` directly (no dynamic dispatch overhead)
- **moka for memory cache**: Concurrent reads without write locks, TinyLFU admission policy, automatic weighted eviction
- **Shared chunk list for downloads**: Readers of an in-flight download index into one append-only list and are notified through a `watch` channel. Nobody can lag behind and lose data, unlike with a broadcast channel. `tokio_stream::wrappers::WatchStream` provides correct async waker registration (never poll manually with `wake_by_ref`)
- **Truncation is always an error**: A `DownloadWriter` that is dropped without a final status marks the download as failed; a body must never end cleanly unless it is complete
- **Only shareable responses are shared**: The same predicate (`policy::storage_ttl`) decides about storing and about sharing with concurrent requests. Everything else streams to its own client with backpressure
- **Request target is authoritative**: The client's `Host` header is neither used for filtering nor forwarded (cache poisoning)
- **Content-Length is dropped if Transfer-Encoding is present**: Prevents request smuggling and response splitting
- **copy_bidirectional for tunneling**: Correctly handles TCP half-close
- **Pre-connect before 200 OK**: CONNECT handler connects to target first, then sends success to client
- **Shared connection permit**: Tunnels and background downloads hold an `Arc` of their connection's permit instead of acquiring a second one
- **Atomic join_or_start_download**: Single lock prevents TOCTOU between check and insert
- **Update locks**: Storing, removing and promoting a key are mutually exclusive (`TieredCache::update_lock`), so a
  promotion can't bring back a replaced version. Promotions use `try_lock` and are skipped instead of waiting
- **Requests never wait for disk writes**: Dropping an entry only marks it as obsolete in the index and deletes its
  metadata (`hide`); the space is freed afterwards (`purge`)
- **Unsafe requests outlive their client**: They run in their own task, so that the cache is invalidated in any case
- **Outdated downloads**: Invalidating a key takes its in-flight download out of the map and prevents it from being stored
- **Disk format version**: Increase `FORMAT_VERSION` in `disk.rs` if existing entries must not be used anymore
- **Shutdown guard**: Connections and background downloads hold a clone of the shutdown receiver, and the process waits
  for them; tunnels don't. `main` uses `shutdown_background()`, since dropping the runtime waits for DNS lookups
- **Bodyless GET/HEAD are sent twice at most**: Only if the connection was closed before the response headers arrived;
  the second time over a new connection, since all pooled ones may be stale
- **Atomic disk writes**: Temporary files are renamed into place, metadata last, and the data length is verified on read
- **s-maxage precedence**: Per RFC 9111, `s-maxage` takes priority over `max-age` for shared caches
- **Request `max-age` is ignored**: apt sends `max-age=0` for all indexes, which would defeat the list TTL
- **Config returns Result**: Invalid env vars terminate the process with a descriptive error

### Module Responsibilities

| Module | Responsibility |
|--------|---------------|
| `config.rs` | Env var parsing with `from_vars()` for testability |
| `error.rs` | Error types (`ProxyError` enum, `Result` alias) via `thiserror` |
| `apt.rs` | APT request classification (package, list, other) by host and path |
| `hosts.rs` | Matching and validation of host patterns for allow and block lists |
| `cache/mod.rs` | `CacheEntry`, `TieredCache` (memory-first, disk-fallback, auto-promote) |
| `cache/key.rs` | SHA-256 cache key with 2-level directory sharding |
| `cache/memory.rs` | moka concurrent cache, weighted by entry size |
| `cache/disk.rs` | File-based cache with atomic writes and oldest-first eviction |
| `cache/inflight.rs` | Download deduplication: shared chunk list with a single writer |
| `proxy/mod.rs` | TCP accept loop, semaphore connection limiting, graceful shutdown |
| `proxy/handler.rs` | Request routing, cache usage, shared downloads, header filtering, error pages |
| `proxy/policy.rs` | Caching rules: request cache use, storability, TTL, `Vary`, conditional requests |
| `proxy/client.rs` | Upstream HTTP client with connection pooling |
| `proxy/tunnel.rs` | CONNECT tunnel with `copy_bidirectional` |
| `proxy/streaming.rs` | Response bodies: `SharedBody`, `LimitedBody` (size limit, idle timeout), `FileBody` |

## Coding Conventions

### Rust Style

- Use `thiserror` for error types, not manual `impl Display`
- Use `tracing` for logging, not `println!` or `log`
- Prefer `parking_lot::RwLock` over `std::sync::RwLock` for synchronous locks
- Use `tokio::sync` types for async-aware synchronization
- No `#[allow(dead_code)]` — remove unused code instead
- No `async_trait` — use concrete types to avoid heap allocation on hot paths
- Use `strip_suffix`/`strip_prefix` instead of manual byte-index slicing

### Error Handling

- Config parsing errors terminate the process (not silently fall back to defaults)
- Network/proxy errors return HTML error pages to the client
- Cache errors are logged but don't crash the proxy

### Caching Rules

- Only cache status 200, 203 and 204 (never 206 Partial Content)
- Never store or share responses to requests with `Authorization`, or responses with `Set-Cookie`
- Respect `Cache-Control: no-store`, `no-cache`, `private`, and `Pragma: no-cache`
- Only `Accept-Encoding` is included in the cache key (not `User-Agent`); other `Vary` headers are stored with the entry and compared on lookup
- Items > 1MB are written to both memory and disk; smaller items are memory-only
- Disk hits > 64MB are streamed from the file and not promoted to memory

## Files to Keep Updated

When making changes, ensure these files stay in sync with the codebase:

- `README.md` — features, config options, project structure, architecture
- `Dockerfile` — env var defaults, build steps, Rust version (same as `rust-version` in `Cargo.toml` and the `msrv` CI job)
- `compose.yml` — env var defaults and documentation
- `.github/workflows/` — CI and Docker publish pipelines
- `CLAUDE.md` — this file: architecture, conventions, module responsibilities
