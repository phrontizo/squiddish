# Squiddish

A high-performance HTTP caching proxy server written in Rust, optimized for package managers and content delivery.

This project was created for 2 reasons:

1. The existing apt-cache-ng wasn't working for me. I run quite a few Debian and Ubuntu VMs, and the caching just didn't
   seem efficient; not to mention apt-cache-ng kept crashing for reasons I couldn't understand.
2. I wanted to try out Claude for writing code and see how well it worked.

This proxy should work effectively for other purposes such as video streaming, but I have only tested it with deb
packages. At some point, I'll probably implement MITM support for HTTPS, but at the moment I don't need it.

## Features

- **Streaming Architecture**: Efficient memory usage with concurrent request deduplication
- **Two-Tier Cache**: Memory (moka/TinyLFU) + Disk persistence
- **APT-Aware Caching**: Intelligent TTL handling for Debian/Ubuntu packages
- **HTTP/1.1 Support**: With connection keep-alive
- **CONNECT Tunneling**: HTTPS passthrough without interception
- **Graceful Shutdown**: On SIGINT or SIGTERM, stops accepting connections and gives active requests
  and downloads 8 seconds to finish. CONNECT tunnels are closed
- **Connection Limiting**: Semaphore-based limit covering connections, tunnels and background downloads
- **Configurable via Environment Variables**: No config files required

## Limitations

- **No HTTPS Interception**: Squiddish is not a MITM proxy. HTTPS traffic passes through via CONNECT tunneling without
  inspection or caching.
- **HTTP/1.1 only**: HTTP/2 is not supported (would require TLS termination for ALPN negotiation).
- **Downloads are cached via memory**: A cacheable response is held in memory until it has been downloaded and stored,
  so plan for enough RAM for the largest files that are downloaded at the same time, or lower
  `SQUIDDISH_MAX_BODY_SIZE`. Responses that are not cacheable, and cached files above 64MB, are streamed.
  A client that stops reading without disconnecting keeps the response it was receiving in memory.
- **Small files are not persistent**: Entries up to 1MB are kept in memory only and are gone after a restart.
- **APT repositories without by-hash**: `InRelease` and the indexes it refers to expire independently. If the
  repository changes in between, `apt update` can report a hash mismatch for up to `SQUIDDISH_APT_LIST_TTL`.
  `apt -o Acquire::http::No-Cache=true update` refreshes the cached files. Debian and Ubuntu use by-hash and are
  not affected.

## Installation

```bash
cargo build --release
```

## Docker

```bash
# Build and run with Docker Compose
docker compose up -d

# Or build the image directly
docker build -t squiddish .
docker run -d -p 3128:3128 -v ./cache:/cache squiddish
```

The container runs as uid 1000. Named volumes get the right owner automatically, but a bind-mounted directory has to be
writable for that user (`sudo chown -R 1000:1000 ./cache`). Otherwise only the memory cache works, and a warning is
logged for each file that can't be stored.

The Docker image uses a multi-stage build with musl for static linking, producing a minimal scratch-based image.
Supports multi-arch: `linux/amd64` and `linux/arm64`.

### Docker Tags

| Tag | Description |
|-----|-------------|
| `:latest` | Latest stable release (no pre-releases) |
| `:edge` | Latest build from `master` (may be unstable) |
| `:v1.2.3` | Specific version |
| `:v1.2` | Latest patch for a minor version |
| `:v1` | Latest minor/patch for a major version |

### Upgrading from 1.0.2 or earlier

Check your allow and block lists first. Patterns with a scheme, port, path or inner wildcard (`https://debian.org`,
`debian.org:80`, `10.0.0.0/8`, `deb.*.org`) now stop the process at startup. Earlier versions accepted them, but they
never matched anything. Use `debian.org`, which includes its subdomains, and list IP addresses one by one.
`*.debian.org` never matched anything either, and now means the same as `debian.org`.

An empty `SQUIDDISH_CACHE_DIR` and a `SQUIDDISH_TIMEOUT` of more than 365 days are also rejected now. If the container
keeps restarting after the upgrade, `docker logs squiddish-proxy` shows which setting is invalid.

A named volume, as in `compose.yml`, usually needs no changes. Earlier versions couldn't write to a new named volume, so
it is still empty, and Docker corrects its owner when the new version starts. If the log shows `Permission denied`,
change the owner of the cache directory and restart the container:

```bash
# Bind mount
sudo chown -R 1000:1000 ./cache

# Named volume (docker volume ls shows the exact name)
docker run --rm -v squiddish_cache-data:/cache alpine chown -R 1000:1000 /cache
```

Files stored by earlier versions are not used anymore, because those versions also stored responses that must not be
shared. They are deleted when they are requested again or when space is needed. To free the space right away, run
`docker compose down`, then empty the cache directory or remove the named volume
(`docker volume rm squiddish_cache-data`).

## Usage

```bash
# Basic usage with defaults
./target/release/squiddish

# Custom configuration
SQUIDDISH_BIND_ADDR=0.0.0.0:8080 SQUIDDISH_DISK_SIZE=2GB ./target/release/squiddish
```

Configure your client to use `http://localhost:3128` as the HTTP proxy.

**Note**: Invalid configuration values cause the process to exit with a descriptive error message.

## Configuration

All configuration is done via environment variables:

### Server Settings

| Variable              | Default          | Description           |
|-----------------------|------------------|-----------------------|
| `SQUIDDISH_BIND_ADDR` | `127.0.0.1:3128` | Bind address and port |

### Cache Settings

| Variable                | Default   | Description                                        |
|-------------------------|-----------|----------------------------------------------------|
| `SQUIDDISH_CACHE_DIR`   | `./cache` | Disk cache directory                               |
| `SQUIDDISH_DISK_SIZE`   | `100GB`   | Max disk cache size (supports B, KB, MB, GB, TB)   |
| `SQUIDDISH_MEMORY_SIZE` | `1GB`     | In-memory cache size                               |
| `SQUIDDISH_TTL`         | `7d`      | Default TTL for cached items (supports s, m, h, d) |

### APT-Specific Settings

APT requests are automatically detected and given optimized TTL values:

| Variable                    | Default | Description                                |
|-----------------------------|---------|--------------------------------------------|
| `SQUIDDISH_APT_ENABLED`     | `true`  | Enable APT-specific caching logic          |
| `SQUIDDISH_APT_PACKAGE_TTL` | `30d`   | TTL for immutable files (`.deb`, by-hash)  |
| `SQUIDDISH_APT_LIST_TTL`    | `1h`    | TTL for package lists (frequently updated) |
| `SQUIDDISH_APT_OTHER_TTL`   | `1d`    | TTL for other APT files                    |

A TTL of `0` disables caching for that category.

### Security Settings

| Variable                    | Default   | Description                                               |
|-----------------------------|-----------|-----------------------------------------------------------|
| `SQUIDDISH_MAX_BODY_SIZE`   | `10GB`    | Maximum request and response body size                    |
| `SQUIDDISH_MAX_CONNECTIONS` | `1000`    | Maximum concurrent connections, tunnels and downloads     |
| `SQUIDDISH_TIMEOUT`         | `5m`      | Limit for connecting (30s at most), response headers and stalled bodies |
| `SQUIDDISH_STRICT_HTTPS`    | `true`    | Only allow CONNECT on port 443                            |
| `SQUIDDISH_ALLOWED_HOSTS`   | _(empty)_ | Comma-separated allowed host patterns (empty = allow all) |
| `SQUIDDISH_BLOCKED_HOSTS`   | _(empty)_ | Comma-separated blocked host patterns                     |

### Logging

| Variable   | Default | Description                                 |
|------------|---------|---------------------------------------------|
| `RUST_LOG` | `squiddish=info` | Log level filter (e.g., `debug`, `squiddish=debug`) |

## HTTP Headers

### Response Headers Added

| Header        | Values        | Description                             |
|---------------|---------------|-----------------------------------------|
| `X-Cache`     | `HIT`         | Present on cache hits (absent on miss)  |
| `X-Cache-TTL` | Seconds       | Remaining TTL for cached items (on HIT) |
| `Age`         | Seconds       | Time since the origin generated the response (on HIT) |
| `Via`         | `1.1 squiddish` | Standard proxy identification header |

### Cache Behavior

Squiddish respects standard HTTP caching semantics:

Which responses are stored:

- **Status 200, 203 and 204** only; in particular no partial content (206)
- **`Cache-Control: no-store`, `no-cache`, `private`** prevent storing (`no-cache` is treated as `no-store` since
  cached responses are not revalidated with the origin), as do `Pragma: no-cache` and `Set-Cookie`
- **`Vary`**: `Accept-Encoding` is part of the cache key. For other headers, the values of the original request are
  stored, and the entry is only used for requests with the same values. `Vary: *`, `Authorization` and `Cookie`
  prevent storing.

How requests are handled:

- **`Authorization`** or a request body: forwarded without using the cache
- **`Cache-Control: no-store`**: forwarded without using the cache; **`no-cache`** fetches a new copy and stores it
  (or removes the old one if the new one can't be cached).
  `max-age` is ignored in requests, because apt sends `max-age=0` for every package list.
- **`If-None-Match`, `If-Modified-Since`**: evaluated by the proxy, which answers with 304 if appropriate.
  For resources that turned out not to be cacheable, they are forwarded.
- **`Range`**: answered with the full cached file if there is one, otherwise forwarded
- **`POST`, `PUT`, `DELETE`** etc.: forwarded; if successful, the cached response for the URL is removed (for the
  `Accept-Encoding` of the request and for none), and downloads that began earlier are not stored. The same happens if
  there is no response, since the server may have processed the request nevertheless

Responses are only shared between concurrent requests if they could also be stored.

### Host Filtering

Host patterns use domain suffix matching: pattern `example.com` matches `example.com` and `sub.example.com`
but NOT `evil-example.com`. `*.example.com` and `.example.com` mean the same. IP addresses are compared by value.
Patterns with a scheme, port or path are rejected at startup.

Filters apply to the host as written in the request. A domain that resolves to a blocked IP address is not blocked.

### TTL Determination

1. **APT Requests** (auto-detected by host and path):
    - Packages (`.deb`, `.udeb`, `.ddeb`) and by-hash indexes: 30 days (immutable)
    - Package lists (everything else below `/dists/`, and `Packages`, `Sources`, `Release`, `InRelease` anywhere): 1 hour
    - Other files in `/pool/` or on well-known APT hosts: 1 day

   For packages and lists below `/dists/` or `/pool/`, these TTLs replace the lifetime sent by the origin.
   Otherwise they are only used if the origin doesn't send one.

2. **Non-APT Requests**:
    - Respects `Cache-Control: s-maxage` (highest priority)
    - Falls back to `Cache-Control: max-age`
    - Falls back to `Expires` header
    - Uses default TTL if no cache headers present

The time a response has already spent in upstream caches (`Age`, or the time since `Date` if that is longer) is subtracted
from lifetimes sent by the origin.

### Streaming & Deduplication

When multiple clients request the same uncached resource:

- Only one upstream request is made
- Response is streamed to all waiting clients simultaneously
- Every client reads the shared chunks at its own pace, so late joiners and slow clients get the complete response
- Response is cached after the download completes, even if all clients have disconnected
- Responses that must not be shared (e.g. `private`) are fetched separately for each client

### Cache Storage

- **Memory Cache**: moka concurrent cache with TinyLFU admission policy, weighted by entry size
- **Disk Cache**: For entries above 1MB. Persistent across restarts, sharded by key hash, evicts the oldest entries first.
  Files are written under a temporary name and renamed, and their length is verified when they are read.
- **Two-tier lookup**: Checks memory first, then disk
- **Automatic promotion**: Disk hits up to 64MB are promoted to memory; larger files are streamed from disk

## APT Configuration Example

Configure APT to use Squiddish:

```bash
# /etc/apt/apt.conf.d/02proxy
Acquire::http::Proxy "http://127.0.0.1:3128";
```

## Development

### Running Tests

```bash
# Run all tests
cargo test

# Unit tests only
cargo test --lib

# Integration tests only
cargo test --test integration_test

# With logging
RUST_LOG=debug cargo test -- --nocapture
```

### Project Structure

```
src/
├── main.rs              # Entry point, logging setup, config loading
├── lib.rs               # Public module exports
├── config.rs            # Environment variable configuration with validation
├── error.rs             # Error types (thiserror)
├── hosts.rs             # Host patterns for allow and block lists
├── apt.rs               # APT request detection and categorization
├── cache/
│   ├── mod.rs           # CacheEntry, TieredCache coordinator
│   ├── key.rs           # SHA-256 cache key generation with sharding
│   ├── memory.rs        # In-memory cache (moka concurrent cache)
│   ├── disk.rs          # Disk-based cache with VecDeque eviction
│   └── inflight.rs      # In-flight download deduplication (shared chunk list)
└── proxy/
    ├── mod.rs           # ProxyServer, TCP accept loop, connection limiting, graceful shutdown
    ├── handler.rs       # Request routing, cache usage, shared downloads
    ├── policy.rs        # Caching rules (RFC 9111): what may be stored, shared and for how long
    ├── client.rs        # Upstream HTTP client (hyper-util)
    ├── tunnel.rs        # CONNECT tunnel (copy_bidirectional)
    └── streaming.rs     # Response bodies (shared, forwarded with limits, from file)

tests/
└── integration_test.rs  # Full proxy integration tests with test HTTP server
```

## Architecture

```
Client Request
       │
       ▼
  ┌─────────┐     ┌─────────────┐
  │ Accept   │────▶│ Semaphore   │  (connection limiting)
  │ Loop     │     │ Permit      │
  └─────────┘     └──────┬──────┘
                         │
                         ▼
                 ┌───────────────┐
                 │ ProxyHandler  │
                 └───────┬───────┘
                         │
            ┌────────────┼────────────┐
            ▼            ▼            ▼
       CONNECT       GET/HEAD      Other
       (tunnel)     (cacheable)   (passthrough)
            │            │
            ▼            ▼
    ┌──────────┐  ┌─────────────┐
    │ TCP      │  │ TieredCache │
    │ bidir    │  │ lookup      │
    │ copy     │  └──────┬──────┘
    └──────────┘    HIT? │ MISS?
                    │    │
                    ▼    ▼
               Return  ┌──────────┐
               cached  │ Inflight │──▶ Join existing?
                       │ check    │
                       └────┬─────┘
                            │ New download
                            ▼
                     ┌──────────────┐
                     │ Fetch +      │
                     │ Share chunks │──▶ Stream to all clients
                     │ + Cache      │
                     └──────────────┘
```

## Performance Characteristics

- **Streaming**: Clients receive data as it arrives. Cacheable responses are also accumulated in memory for storage;
  everything else is forwarded with backpressure.
- **Concurrent request deduplication**: N clients = 1 upstream request
- **Concurrent memory cache reads**: moka uses concurrent data structures internally
- **Async I/O**: Non-blocking throughout using Tokio
- **Multi-threaded runtime**: Tokio work-stealing scheduler uses all CPU cores
- **Connection pooling**: Upstream connections are reused via hyper-util's connection pool
