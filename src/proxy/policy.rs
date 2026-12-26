//! Caching rules (RFC 9111): which requests may use the cache, which responses may be
//! stored or shared, and for how long.

use crate::apt::{self, AptResource};
use crate::config::Config;
use hyper::header::{self, HeaderMap, HeaderName};
use hyper::{Method, StatusCode};
use std::time::SystemTime;

/// How a request may interact with the cache
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CacheUse {
    /// Answer from the cache, otherwise download, share and store
    Full,
    /// Download even if there is a cached copy, and replace it
    Refresh,
    /// Answer from the cache, otherwise forward unchanged
    LookupOnly,
    /// Neither read nor write the cache
    Bypass,
}

/// All comma-separated elements of all header fields with the given name.
/// Undecodable values yield an empty element.
fn list_elements(headers: &HeaderMap, name: HeaderName) -> impl Iterator<Item = &str> {
    headers
        .get_all(name)
        .iter()
        .flat_map(|value| value.to_str().unwrap_or("").split(','))
        .map(str::trim)
}

/// Cache-Control directives as (name, value) pairs. Names are not normalised.
fn cache_control(headers: &HeaderMap) -> impl Iterator<Item = (&str, Option<&str>)> {
    list_elements(headers, header::CACHE_CONTROL).map(|directive| match directive.split_once('=') {
        Some((name, value)) => (name.trim(), Some(value.trim().trim_matches('"'))),
        None => (directive, None),
    })
}

fn has_directive(headers: &HeaderMap, name: &str) -> bool {
    cache_control(headers).any(|(n, _)| n.eq_ignore_ascii_case(name))
}

fn has_pragma_no_cache(headers: &HeaderMap) -> bool {
    list_elements(headers, header::PRAGMA).any(|token| token.eq_ignore_ascii_case("no-cache"))
}

/// Decide how a request may use the cache.
///
/// The request directive `max-age` is deliberately ignored: apt sends `max-age=0` with
/// every index request, which would defeat the configured list TTL.
pub fn cache_use(method: &Method, headers: &HeaderMap, has_body: bool) -> CacheUse {
    if !matches!(*method, Method::GET | Method::HEAD)
        || has_body
        || headers.contains_key(header::AUTHORIZATION)
        || headers.contains_key(header::IF_MATCH)
        || headers.contains_key(header::IF_UNMODIFIED_SINCE)
        || has_directive(headers, "no-store")
    {
        return CacheUse::Bypass;
    }

    let refresh = has_directive(headers, "no-cache") || has_pragma_no_cache(headers);
    match (headers.contains_key(header::RANGE), refresh) {
        (false, false) => CacheUse::Full,
        (false, true) => CacheUse::Refresh,
        // A partial response can't be stored, but a cached full one is a valid answer
        (true, false) => CacheUse::LookupOnly,
        (true, true) => CacheUse::Bypass,
    }
}

/// Check if a response may be stored and shared, based on status and headers.
fn should_cache_response(status: StatusCode, headers: &HeaderMap) -> bool {
    // Complete successful responses only; in particular not 206 Partial Content
    if !matches!(
        status,
        StatusCode::OK | StatusCode::NON_AUTHORITATIVE_INFORMATION | StatusCode::NO_CONTENT
    ) {
        return false;
    }

    // Fail safe if there are restrictions we can't read
    let unreadable = [header::CACHE_CONTROL, header::VARY]
        .iter()
        .flat_map(|name| headers.get_all(name))
        .any(|value| value.to_str().is_err());
    if unreadable {
        return false;
    }

    // Also covers the qualified forms such as private="Set-Cookie"
    if ["no-store", "no-cache", "private"]
        .iter()
        .any(|name| has_directive(headers, name))
    {
        return false;
    }

    // Pragma: no-cache (HTTP/1.0 compatibility)
    if has_pragma_no_cache(headers) {
        return false;
    }

    // Intended for a single client, even if the origin forgot to say so
    if headers.contains_key(header::SET_COOKIE) {
        return false;
    }

    // Varying on credentials means the response is personal
    !list_elements(headers, header::VARY).any(|field| {
        field == "*"
            || field.eq_ignore_ascii_case("authorization")
            || field.eq_ignore_ascii_case("cookie")
    })
}

/// Parse a delta-seconds value. Anything invalid counts as already expired.
fn delta_seconds(value: Option<&str>) -> u64 {
    match value {
        // Only digits: a parse failure is an overflow, which means "very long"
        Some(v) if !v.is_empty() && v.bytes().all(|b| b.is_ascii_digit()) => {
            v.parse().unwrap_or(u64::MAX)
        }
        _ => 0,
    }
}

/// Explicit freshness lifetime of a response.
/// Some(0) means already expired, None that there are no cache headers.
fn explicit_lifetime(headers: &HeaderMap) -> Option<u64> {
    let directive = |name: &str| {
        cache_control(headers)
            .find(|(n, _)| n.eq_ignore_ascii_case(name))
            .map(|(_, value)| delta_seconds(value))
    };

    // s-maxage takes precedence over max-age for shared caches
    if let Some(ttl) = directive("s-maxage").or_else(|| directive("max-age")) {
        return Some(ttl);
    }

    // Expires is relative to the origin's own clock if it sent a Date.
    // Invalid dates must be interpreted as already expired.
    let date = |name| -> Option<SystemTime> {
        httpdate::parse_http_date(headers.get(name)?.to_str().ok()?).ok()
    };
    headers.get(header::EXPIRES)?;
    let origin_now = date(header::DATE).unwrap_or_else(SystemTime::now);
    let lifetime = date(header::EXPIRES).and_then(|e| e.duration_since(origin_now).ok());
    Some(lifetime.map_or(0, |d| d.as_secs()))
}

/// Age of a response when it was received: the time already spent in upstream caches.
/// Not all of them send Age, so the time since the origin's Date counts as well.
pub fn upstream_age(headers: &HeaderMap, received: SystemTime) -> u64 {
    let value = |name| headers.get(name).and_then(|v| v.to_str().ok());
    let age = value(header::AGE).and_then(|v| v.trim().parse().ok());
    let since_date = value(header::DATE)
        .and_then(|v| httpdate::parse_http_date(v).ok())
        .and_then(|date| received.duration_since(date).ok());
    age.unwrap_or(0).max(since_date.map_or(0, |d| d.as_secs()))
}

/// How long a response may be stored in seconds, or `None` if it must not be stored.
pub fn storage_ttl(
    config: &Config,
    uri: &str,
    status: StatusCode,
    headers: &HeaderMap,
) -> Option<u64> {
    if !should_cache_response(status, headers) {
        return None;
    }

    let apt_resource = config.apt.enabled.then(|| apt::classify(uri)).flatten();
    let configured_ttl = match apt_resource {
        Some(AptResource::Package) => config.apt.package_ttl_seconds,
        Some(AptResource::List) => config.apt.list_ttl_seconds,
        Some(AptResource::Other) => config.apt.other_ttl_seconds,
        None => config.cache.ttl_seconds,
    };
    if configured_ttl == 0 {
        return None;
    }

    // For packages and lists in a regular repository we know better than the origin
    let override_origin = matches!(apt_resource, Some(AptResource::Package | AptResource::List))
        && apt::is_repository_layout(uri);
    let ttl = match explicit_lifetime(headers) {
        Some(lifetime) if !override_origin => {
            lifetime.saturating_sub(upstream_age(headers, SystemTime::now()))
        }
        _ => configured_ttl,
    };
    (ttl > 0).then_some(ttl)
}

fn combined_value(headers: &HeaderMap, name: &str) -> String {
    let values: Vec<_> = headers
        .get_all(name)
        .iter()
        .map(|v| String::from_utf8_lossy(v.as_bytes()))
        .collect();
    values.join(",")
}

/// Record the request headers a response varies on.
/// Accept-Encoding is omitted because it is part of the cache key.
pub fn vary_values(response: &HeaderMap, request: &HeaderMap) -> Vec<(String, String)> {
    let mut names: Vec<_> = list_elements(response, header::VARY)
        .map(str::to_ascii_lowercase)
        .filter(|name| !name.is_empty() && name != "accept-encoding")
        .collect();
    names.sort();
    names.dedup();
    names
        .into_iter()
        .map(|name| {
            let value = combined_value(request, &name);
            (name, value)
        })
        .collect()
}

/// Whether a response recorded with `vary` is also the right one for `request`
pub fn vary_matches(vary: &[(String, String)], request: &HeaderMap) -> bool {
    vary.iter()
        .all(|(name, value)| combined_value(request, name) == *value)
}

/// Whether a request is only interested in a response other than its own copy
pub fn is_conditional(request: &HeaderMap) -> bool {
    request.contains_key(header::IF_NONE_MATCH) || request.contains_key(header::IF_MODIFIED_SINCE)
}

/// Whether the client's own copy, described by the conditional headers of its request,
/// is still current with respect to a 200 response.
pub fn is_not_modified(request: &HeaderMap, response: &HeaderMap) -> bool {
    if request.contains_key(header::IF_NONE_MATCH) {
        let opaque = |tag: &str| tag.strip_prefix("W/").unwrap_or(tag).to_string();
        let etag = response.get(header::ETAG).and_then(|v| v.to_str().ok());
        return list_elements(request, header::IF_NONE_MATCH)
            .any(|tag| tag == "*" || etag.is_some_and(|etag| opaque(etag) == opaque(tag)));
    }

    let date = |headers: &HeaderMap, name| {
        httpdate::parse_http_date(headers.get(name)?.to_str().ok()?).ok()
    };
    match (
        date(request, header::IF_MODIFIED_SINCE),
        date(response, header::LAST_MODIFIED),
    ) {
        (Some(since), Some(modified)) => modified <= since,
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn headers(fields: &[(&'static str, &str)]) -> HeaderMap {
        let mut headers = HeaderMap::new();
        for (name, value) in fields {
            headers.append(*name, value.parse().unwrap());
        }
        headers
    }

    #[test]
    fn test_cache_use() {
        let get =
            |fields: &[(&'static str, &str)]| cache_use(&Method::GET, &headers(fields), false);
        assert_eq!(get(&[]), CacheUse::Full);
        assert_eq!(get(&[("cache-control", "max-age=0")]), CacheUse::Full);
        assert_eq!(get(&[("cache-control", "No-Cache")]), CacheUse::Refresh);
        assert_eq!(get(&[("pragma", "no-cache")]), CacheUse::Refresh);
        assert_eq!(get(&[("range", "bytes=1-")]), CacheUse::LookupOnly);
        assert_eq!(get(&[("cache-control", "no-store")]), CacheUse::Bypass);
        assert_eq!(get(&[("authorization", "Basic x")]), CacheUse::Bypass);
        assert_eq!(get(&[("if-match", "\"x\"")]), CacheUse::Bypass);
        let empty = HeaderMap::new();
        assert_eq!(cache_use(&Method::HEAD, &empty, false), CacheUse::Full);
        assert_eq!(cache_use(&Method::GET, &empty, true), CacheUse::Bypass);
        assert_eq!(cache_use(&Method::POST, &empty, false), CacheUse::Bypass);
    }

    #[test]
    fn test_only_complete_shareable_responses_are_stored() {
        for status in [201, 202, 206, 304, 404, 500] {
            let status = StatusCode::from_u16(status).unwrap();
            assert!(!should_cache_response(status, &HeaderMap::new()));
        }
        for field in [
            ("cache-control", "private=\"x-user\", max-age=60"),
            ("cache-control", "no-cache=\"set-cookie\""),
            ("set-cookie", "id=1"),
        ] {
            assert!(!should_cache_response(StatusCode::OK, &headers(&[field])));
        }
        for name in ["cache-control", "vary"] {
            let mut headers = HeaderMap::new();
            headers.insert(name, b"no-store, x=\xe9".as_slice().try_into().unwrap());
            assert!(!should_cache_response(StatusCode::OK, &headers));
        }
    }

    #[test]
    fn test_malformed_max_age_is_expired() {
        for (value, expected) in [
            ("max-age=\"300\"", 300),
            ("max-age = 300", 300),
            ("max-age=99999999999999999999999", u64::MAX),
            ("max-age=-1", 0),
            ("max-age=soon", 0),
            ("max-age", 0),
        ] {
            let lifetime = explicit_lifetime(&headers(&[("cache-control", value)]));
            assert_eq!(lifetime, Some(expected), "{}", value);
        }
    }

    #[test]
    fn test_expires_is_relative_to_date() {
        let fields = headers(&[
            ("date", "Sat, 01 Jan 2000 00:00:00 GMT"),
            ("expires", "Sat, 01 Jan 2000 00:10:00 GMT"),
        ]);
        assert_eq!(explicit_lifetime(&fields), Some(600));
    }

    #[test]
    fn test_storage_ttl() {
        let mut config = Config::default();
        let hour = headers(&[("cache-control", "max-age=3600"), ("age", "600")]);
        let expired = headers(&[("cache-control", "max-age=0")]);
        let none = HeaderMap::new();
        let ttl = |config: &Config, uri: &str, headers: &HeaderMap| {
            storage_ttl(config, uri, StatusCode::OK, headers)
        };

        let page = "http://example.com/page";
        assert_eq!(ttl(&config, page, &none), Some(config.cache.ttl_seconds));
        assert_eq!(ttl(&config, page, &hour), Some(3000));
        assert_eq!(ttl(&config, page, &expired), None);

        // Regular repository: configured TTLs win
        let list = "http://example.com/dists/a/InRelease";
        let package = "http://example.com/pool/a.deb";
        for headers in [&none, &hour, &expired] {
            assert_eq!(ttl(&config, list, headers), Some(3600));
            assert_eq!(ttl(&config, package, headers), Some(30 * 86400));
        }

        // Elsewhere, and for anything else in the pool, explicit headers win
        for (uri, default) in [
            ("http://example.com/current.deb", 30 * 86400),
            ("http://example.com/Packages", 3600),
            ("http://example.com/pool/stats", 86400),
        ] {
            assert_eq!(ttl(&config, uri, &none), Some(default));
            assert_eq!(ttl(&config, uri, &hour), Some(3000));
            assert_eq!(ttl(&config, uri, &expired), None);
        }

        config.apt.list_ttl_seconds = 0;
        assert_eq!(ttl(&config, list, &none), None);
        config.apt.enabled = false;
        assert_eq!(ttl(&config, package, &hour), Some(3000));
    }

    #[test]
    fn test_time_since_date_counts_as_age() {
        let config = Config::default();
        let past = |seconds| {
            httpdate::fmt_http_date(SystemTime::now() - std::time::Duration::from_secs(seconds))
        };
        let ttl = |fields: &[(&'static str, &str)]| {
            storage_ttl(&config, "http://a.com/", StatusCode::OK, &headers(fields))
        };
        // Replayed by an upstream cache that doesn't send Age
        let (date, expires) = (past(2 * 86400), past(86400));
        assert_eq!(ttl(&[("date", &date), ("expires", &expires)]), None);
        assert_eq!(
            ttl(&[("date", &date), ("cache-control", "max-age=60")]),
            None
        );
        let remaining = ttl(&[("date", &past(100)), ("cache-control", "max-age=300")]);
        assert!((195..=200).contains(&remaining.unwrap()));
    }

    #[test]
    fn test_zero_ttl_disables_caching() {
        let mut config = Config::default();
        config.apt.other_ttl_seconds = 0;
        config.cache.ttl_seconds = 0;
        let hour = headers(&[("cache-control", "max-age=3600")]);
        for uri in ["http://a.com/pool/a.dsc", "http://a.com/page"] {
            assert_eq!(storage_ttl(&config, uri, StatusCode::OK, &hour), None);
        }
    }

    #[test]
    fn test_vary() {
        let response = headers(&[
            ("vary", "Accept-Encoding, Origin"),
            ("vary", "origin, Accept"),
        ]);
        let request = headers(&[
            ("accept", "a"),
            ("accept", "b"),
            ("accept-encoding", "gzip"),
        ]);
        let vary = vary_values(&response, &request);
        assert_eq!(
            vary,
            [
                ("accept".to_string(), "a,b".to_string()),
                ("origin".to_string(), String::new())
            ]
        );
        assert!(vary_matches(&vary, &request));
        assert!(!vary_matches(&vary, &headers(&[("accept", "a")])));
    }

    #[test]
    fn test_is_not_modified() {
        const DATE: &str = "Sat, 01 Jan 2022 00:00:00 GMT";
        const LATER: &str = "Sun, 02 Jan 2022 00:00:00 GMT";
        let response = headers(&[("etag", "W/\"b\""), ("last-modified", DATE)]);
        for (fields, expected) in [
            (vec![], false),
            (vec![("if-none-match", "\"a\", \"b\"")], true),
            (vec![("if-none-match", "*")], true),
            (vec![("if-none-match", "\"a\"")], false),
            // If-None-Match takes precedence
            (
                vec![("if-none-match", "\"a\""), ("if-modified-since", LATER)],
                false,
            ),
            (vec![("if-modified-since", LATER)], true),
            (
                vec![("if-modified-since", "Fri, 31 Dec 2021 00:00:00 GMT")],
                false,
            ),
            (vec![("if-modified-since", "garbage")], false),
        ] {
            assert_eq!(
                is_not_modified(&headers(&fields), &response),
                expected,
                "{:?}",
                fields
            );
        }
        let unknown = headers(&[("if-modified-since", DATE)]);
        assert!(!is_not_modified(&unknown, &HeaderMap::new()));
    }

    #[test]
    fn test_should_cache_response() {
        let mut headers = HeaderMap::new();
        assert!(should_cache_response(StatusCode::OK, &headers));

        // Non-2xx should not be cached
        assert!(!should_cache_response(StatusCode::NOT_FOUND, &headers));
        assert!(!should_cache_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            &headers
        ));

        // no-store
        headers.insert("cache-control", "no-store".parse().unwrap());
        assert!(!should_cache_response(StatusCode::OK, &headers));

        // no-cache
        headers.insert("cache-control", "no-cache".parse().unwrap());
        assert!(!should_cache_response(StatusCode::OK, &headers));

        // private
        headers.insert("cache-control", "private, max-age=300".parse().unwrap());
        assert!(!should_cache_response(StatusCode::OK, &headers));

        // Normal cacheable response
        headers.insert("cache-control", "public, max-age=3600".parse().unwrap());
        assert!(should_cache_response(StatusCode::OK, &headers));
    }

    #[test]
    fn test_should_cache_response_multiple_headers() {
        // RFC 7230: multiple headers with the same name must all be processed
        let mut headers = HeaderMap::new();

        // no-store in a second Cache-Control header must prevent caching
        headers.append("cache-control", "public, max-age=3600".parse().unwrap());
        headers.append("cache-control", "no-store".parse().unwrap());
        assert!(
            !should_cache_response(StatusCode::OK, &headers),
            "no-store in second Cache-Control header should prevent caching"
        );

        // Vary: Authorization in a second Vary header must prevent caching
        let mut headers = HeaderMap::new();
        headers.append("vary", "Accept-Encoding".parse().unwrap());
        headers.append("vary", "Authorization".parse().unwrap());
        assert!(
            !should_cache_response(StatusCode::OK, &headers),
            "Authorization in second Vary header should prevent caching"
        );
    }

    #[test]
    fn test_parse_cache_control_multiple_headers() {
        let mut headers = HeaderMap::new();

        // s-maxage in a separate header should still be found
        headers.append("cache-control", "public".parse().unwrap());
        headers.append("cache-control", "s-maxage=600".parse().unwrap());
        assert_eq!(explicit_lifetime(&headers), Some(600));
    }

    #[test]
    fn test_s_maxage_precedence() {
        let mut headers = HeaderMap::new();

        // s-maxage should take precedence over max-age
        headers.insert("cache-control", "max-age=0, s-maxage=3600".parse().unwrap());
        assert_eq!(explicit_lifetime(&headers), Some(3600));

        // max-age alone
        headers.insert("cache-control", "max-age=300".parse().unwrap());
        assert_eq!(explicit_lifetime(&headers), Some(300));

        // s-maxage alone
        headers.insert("cache-control", "s-maxage=600".parse().unwrap());
        assert_eq!(explicit_lifetime(&headers), Some(600));

        // Case-insensitive per RFC 7234
        headers.insert("cache-control", "Max-Age=120".parse().unwrap());
        assert_eq!(explicit_lifetime(&headers), Some(120));

        headers.insert("cache-control", "S-MAXAGE=900".parse().unwrap());
        assert_eq!(explicit_lifetime(&headers), Some(900));
    }

    #[test]
    fn test_should_cache_response_pragma_no_cache() {
        let mut headers = HeaderMap::new();

        // Pragma: no-cache should prevent caching (HTTP/1.0 compatibility)
        headers.insert("pragma", "no-cache".parse().unwrap());
        assert!(!should_cache_response(StatusCode::OK, &headers));

        // Other Pragma values should not prevent caching
        headers.remove("pragma");
        headers.insert("pragma", "something-else".parse().unwrap());
        assert!(should_cache_response(StatusCode::OK, &headers));

        // Pragma values containing "no-cache" as substring should NOT prevent caching
        headers.insert("pragma", "x-no-cache-extension".parse().unwrap());
        assert!(
            should_cache_response(StatusCode::OK, &headers),
            "Pragma substring match should not prevent caching"
        );

        // Pragma with multiple comma-separated tokens including no-cache
        headers.insert("pragma", "x-custom, no-cache".parse().unwrap());
        assert!(
            !should_cache_response(StatusCode::OK, &headers),
            "Pragma no-cache token in comma-separated list should prevent caching"
        );
    }

    #[test]
    fn test_should_not_cache_vary_authorization() {
        let mut headers = HeaderMap::new();

        // Vary: Accept-Encoding is fine (included in cache key)
        headers.insert("vary", "Accept-Encoding".parse().unwrap());
        assert!(should_cache_response(StatusCode::OK, &headers));

        // Vary: Authorization must prevent caching (not in cache key)
        headers.insert("vary", "Authorization".parse().unwrap());
        assert!(!should_cache_response(StatusCode::OK, &headers));

        // Vary: Cookie must prevent caching
        headers.insert("vary", "Cookie".parse().unwrap());
        assert!(!should_cache_response(StatusCode::OK, &headers));

        // Vary: * must prevent caching
        headers.insert("vary", "*".parse().unwrap());
        assert!(!should_cache_response(StatusCode::OK, &headers));

        // Vary with mixed headers including Authorization
        headers.insert("vary", "Accept-Encoding, Authorization".parse().unwrap());
        assert!(!should_cache_response(StatusCode::OK, &headers));

        // Case insensitive
        headers.insert("vary", "authorization".parse().unwrap());
        assert!(!should_cache_response(StatusCode::OK, &headers));
    }

    #[test]
    fn test_zero_ttl_returns_zero() {
        let mut headers = HeaderMap::new();

        // max-age=0 should return Some(0) so caller can skip caching
        headers.insert("cache-control", "max-age=0".parse().unwrap());
        assert_eq!(explicit_lifetime(&headers), Some(0));

        // s-maxage=0 should also return Some(0)
        headers.insert("cache-control", "s-maxage=0".parse().unwrap());
        assert_eq!(explicit_lifetime(&headers), Some(0));

        // s-maxage=0 with non-zero max-age: s-maxage takes precedence, returns Some(0)
        headers.insert("cache-control", "max-age=300, s-maxage=0".parse().unwrap());
        assert_eq!(explicit_lifetime(&headers), Some(0));
    }

    #[test]
    fn test_expires_header_ttl() {
        let mut headers = HeaderMap::new();

        // Expires in the future should return a positive TTL
        let future = std::time::SystemTime::now() + std::time::Duration::from_secs(600);
        headers.insert("expires", httpdate::fmt_http_date(future).parse().unwrap());
        let ttl = explicit_lifetime(&headers);
        assert!(ttl.is_some());
        // Allow some tolerance for test execution time
        let ttl_val = ttl.unwrap();
        assert!(
            (598..=601).contains(&ttl_val),
            "Expected ~600, got {}",
            ttl_val
        );

        // Expires in the past should return Some(0) — explicitly expired
        headers.insert("expires", "Thu, 01 Jan 1970 00:00:00 GMT".parse().unwrap());
        assert_eq!(explicit_lifetime(&headers), Some(0));

        // Invalid Expires (e.g., "0") should return Some(0) per RFC 7234 §5.3:
        // "A cache recipient MUST interpret invalid date formats [...] as
        // representing a time in the past (i.e., 'already expired')."
        headers.insert("expires", "0".parse().unwrap());
        assert_eq!(explicit_lifetime(&headers), Some(0));

        // Cache-Control max-age takes precedence over Expires
        headers.insert("cache-control", "max-age=120".parse().unwrap());
        assert_eq!(explicit_lifetime(&headers), Some(120));
    }
}
