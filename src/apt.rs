//! APT-specific optimizations and cache handling

/// Well-known APT repository hosts; their subdomains (country mirrors) count as well
const APT_HOSTS: [&str; 7] = [
    "deb.debian.org",
    "security.debian.org",
    "archive.ubuntu.com",
    "security.ubuntu.com",
    "ports.ubuntu.com",
    "ppa.launchpad.net",
    "ppa.launchpadcontent.net",
];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AptResource {
    /// Immutable: package files and content-addressed (by-hash) indexes
    Package,
    /// Repository metadata that is updated in place
    List,
    Other,
}

/// Split a URI into host and path, without userinfo, port, query and fragment.
fn host_and_path(uri: &str) -> (&str, &str) {
    let uri = uri.split(['?', '#']).next().unwrap_or(uri);
    let Some((_, rest)) = uri.split_once("://") else {
        return ("", uri);
    };
    let (authority, path) = rest.find('/').map_or((rest, ""), |i| rest.split_at(i));
    let host = authority.rsplit('@').next().unwrap_or(authority);
    (host.split(':').next().unwrap_or(host), path)
}

fn is_apt_host(host: &str) -> bool {
    let host = host.to_ascii_lowercase();
    APT_HOSTS.iter().any(|apt_host| {
        host.strip_suffix(apt_host)
            .is_some_and(|prefix| prefix.is_empty() || prefix.ends_with('.'))
    })
}

/// Index files recognised by name wherever they are, so that flat repositories
/// (without /dists/) work as well.
fn is_list_file_name(name: &str) -> bool {
    if matches!(name, "InRelease" | "Release" | "Release.gpg") {
        return true;
    }
    let stem = ["gz", "xz", "bz2", "lzma", "lz4", "zst"]
        .iter()
        .find_map(|extension| name.strip_suffix(extension)?.strip_suffix('.'))
        .unwrap_or(name);
    matches!(stem, "Packages" | "Sources")
}

fn in_dists(path: &str) -> bool {
    path.contains("/dists/")
}

/// Classify a request URI, or return `None` if it is unrelated to APT.
/// Only host and path are considered: a query string is under the control of whoever
/// creates the link and must not influence caching.
pub fn classify(uri: &str) -> Option<AptResource> {
    let (host, path) = host_and_path(uri);
    let file_name = path.rsplit('/').next().unwrap_or(path);

    if [".deb", ".udeb", ".ddeb"]
        .iter()
        .any(|extension| file_name.ends_with(extension))
        || (in_dists(path) && path.contains("/by-hash/"))
    {
        Some(AptResource::Package)
    } else if in_dists(path) || is_list_file_name(file_name) {
        // Everything else below /dists/ is covered by the checksums in (In)Release.
        // It must not outlive that file, or clients get "Hash Sum mismatch".
        Some(AptResource::List)
    } else if path.contains("/pool/") || is_apt_host(host) {
        Some(AptResource::Other)
    } else {
        None
    }
}

/// Whether the URI follows the standard repository layout. There, the configured TTLs
/// replace the origin's cache headers; elsewhere explicit cache headers win.
pub fn is_repository_layout(uri: &str) -> bool {
    let (_, path) = host_and_path(uri);
    in_dists(path) || path.contains("/pool/")
}

/// Detect if a request is an APT package manager request
pub fn is_apt_request(uri: &str) -> bool {
    classify(uri).is_some()
}

/// Determine if an APT request is a package list (should be cached shorter)
/// Package lists change frequently as repositories are updated
pub fn is_apt_package_list(uri: &str) -> bool {
    classify(uri) == Some(AptResource::List)
}

/// Determine if an APT request is a package file (can be cached longer)
/// Package files are immutable and can be cached for extended periods
pub fn is_apt_package_file(uri: &str) -> bool {
    classify(uri) == Some(AptResource::Package)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_is_apt_request() {
        assert!(is_apt_request("http://archive.ubuntu.com/ubuntu/pool/main/a/apache2/apache2_2.4.41-4ubuntu3_amd64.deb"));
        assert!(is_apt_request(
            "http://deb.debian.org/debian/dists/bullseye/Release"
        ));
        assert!(is_apt_request(
            "http://custom-mirror.example.com/dists/focal/main/binary-amd64/Packages.gz"
        ));
        assert!(is_apt_request(
            "http://custom-mirror.example.com/pool/main/a/apache2/apache2.deb"
        ));
        assert!(!is_apt_request("http://example.com/file.tar.gz"));
        // Should NOT match broad patterns like /ubuntu/ or /debian/ in arbitrary URLs
        assert!(!is_apt_request("https://wiki.debian.org/Teams/Dpkg"));
        assert!(!is_apt_request("https://ubuntu.com/download"));
    }

    #[test]
    fn test_is_apt_package_list() {
        assert!(is_apt_package_list(
            "http://archive.ubuntu.com/ubuntu/dists/focal/main/binary-amd64/Packages.gz"
        ));
        assert!(is_apt_package_list(
            "http://archive.ubuntu.com/ubuntu/dists/focal/Release"
        ));
        assert!(is_apt_package_list(
            "http://archive.ubuntu.com/ubuntu/dists/focal/InRelease"
        ));
        assert!(!is_apt_package_list("http://archive.ubuntu.com/ubuntu/pool/main/a/apache2/apache2_2.4.41-4ubuntu3_amd64.deb"));
    }

    #[test]
    fn test_is_apt_package_file() {
        assert!(is_apt_package_file("http://archive.ubuntu.com/ubuntu/pool/main/a/apache2/apache2_2.4.41-4ubuntu3_amd64.deb"));
        assert!(!is_apt_package_file(
            "http://archive.ubuntu.com/ubuntu/dists/focal/Release"
        ));
    }

    #[test]
    fn test_apt_categorization() {
        let package_url = "http://archive.ubuntu.com/ubuntu/pool/main/a/apache2/apache2_2.4.41-4ubuntu3_amd64.deb";
        let list_url = "http://archive.ubuntu.com/ubuntu/dists/focal/main/binary-amd64/Packages.gz";
        let release_url = "http://archive.ubuntu.com/ubuntu/dists/focal/Release";

        assert!(is_apt_request(package_url));
        assert!(is_apt_package_file(package_url));
        assert!(!is_apt_package_list(package_url));

        assert!(is_apt_request(list_url));
        assert!(is_apt_package_list(list_url));
        assert!(!is_apt_package_file(list_url));

        assert!(is_apt_request(release_url));
        assert!(is_apt_package_list(release_url));
        assert!(!is_apt_package_file(release_url));
    }

    #[test]
    fn test_all_mutable_indexes_are_lists() {
        for path in [
            "dists/noble/main/binary-amd64/Packages",
            "dists/noble/main/binary-amd64/Packages.zst",
            "dists/noble/main/binary-amd64/Packages.diff/Index",
            "dists/noble/main/source/Sources.xz",
            "dists/noble/main/i18n/Translation-en.xz",
            "dists/noble/main/Contents-amd64.gz",
            "dists/noble/main/dep11/Components-amd64.yml.gz",
            "dists/noble/Release.gpg",
            // Flat repositories
            "Release",
            "Release.gpg",
            "Packages",
            "Sources.gz",
        ] {
            let uri = format!("http://repo.example/ubuntu/{}", path);
            assert_eq!(classify(&uri), Some(AptResource::List), "{}", uri);
        }
    }

    #[test]
    fn test_immutable_files_are_packages() {
        for path in [
            "dists/noble/main/binary-amd64/by-hash/SHA256/0123abcd",
            "pool/main/a/a_1_amd64.udeb",
            "pool/main/a/a-dbgsym_1_amd64.ddeb",
            "a_1_amd64.deb?token=x",
        ] {
            let uri = format!("http://repo.example/{}", path);
            assert_eq!(classify(&uri), Some(AptResource::Package), "{}", uri);
        }
    }

    #[test]
    fn test_only_host_and_path_are_considered() {
        for uri in [
            "http://app.example/account?next=/pool/",
            "http://app.example/account?.deb",
            "http://app.example/account?InRelease",
            "http://deb.debian.org.evil.example/account",
            "http://app.example/?u=http://deb.debian.org/",
            "http://app.example/MyRelease",
            "http://app.example/ReleaseNotes",
        ] {
            assert_eq!(classify(uri), None, "{}", uri);
        }
        for host in [
            "deb.debian.org:80",
            "gb.archive.ubuntu.com",
            "u:p@Deb.Debian.org",
        ] {
            let uri = format!("http://{}/debian/README", host);
            assert_eq!(classify(&uri), Some(AptResource::Other), "{}", uri);
        }
    }
}
