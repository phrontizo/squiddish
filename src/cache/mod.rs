mod disk;
mod inflight;
mod key;
mod memory;

pub use disk::DiskBody;
pub use disk::DiskCache;
pub use inflight::{Download, DownloadAction, DownloadStatus, DownloadWriter, InflightDownloads};
pub use key::CacheKey;
pub use memory::MemoryCache;

use bytes::Bytes;
use hyper::{HeaderMap, StatusCode};
use std::time::{Duration, SystemTime};
use tokio::sync::Mutex;

/// Entries above this size are written to disk
const DISK_THRESHOLD: usize = 1024 * 1024;

/// Larger disk hits are streamed from the file instead of being loaded (and promoted),
/// so concurrent hits on huge files don't each allocate a full copy.
const MAX_PROMOTED_SIZE: u64 = 64 * 1024 * 1024;

/// Number of locks that the keys are distributed over. High enough that a request rarely
/// has to wait for an unrelated file being loaded.
const UPDATE_LOCKS: usize = 1024;

/// How long and for how many resources to remember that they can't be cached
const UNCACHEABLE_TTL: Duration = Duration::from_secs(10 * 60);
const MAX_UNCACHEABLE: u64 = 10_000;

/// Status and headers of an upstream response
#[derive(Debug, Clone)]
pub struct ResponseMeta {
    pub status: StatusCode,
    pub headers: HeaderMap,
    /// Request headers the response varies on (see `CacheEntry::vary`)
    pub vary: Vec<(String, String)>,
    pub timestamp: SystemTime,
    pub ttl_seconds: u64,
}

impl ResponseMeta {
    pub fn is_expired(&self) -> bool {
        is_expired(self.timestamp, self.ttl_seconds)
    }
}

fn is_expired(timestamp: SystemTime, ttl_seconds: u64) -> bool {
    // A timestamp in the future means that the clock was changed
    timestamp
        .elapsed()
        .map_or(true, |elapsed| elapsed.as_secs() >= ttl_seconds)
}

#[derive(Debug, Clone)]
pub struct CacheEntry<B = Bytes> {
    pub data: B,
    /// Response headers. Bytes above 0x7F are stored as the char with the same code.
    pub headers: Vec<(String, String)>,
    /// Request headers the response varies on (those not covered by the cache key)
    pub vary: Vec<(String, String)>,
    pub status: u16,
    pub timestamp: SystemTime,
    pub ttl_seconds: u64,
}

/// Body of a cache hit
#[derive(Debug)]
pub enum CachedBody {
    Memory(Bytes),
    File(DiskBody),
}

impl<B> CacheEntry<B> {
    pub fn is_expired(&self) -> bool {
        is_expired(self.timestamp, self.ttl_seconds)
    }

    fn map_data<T>(self, f: impl FnOnce(B) -> T) -> CacheEntry<T> {
        CacheEntry {
            data: f(self.data),
            headers: self.headers,
            vary: self.vary,
            status: self.status,
            timestamp: self.timestamp,
            ttl_seconds: self.ttl_seconds,
        }
    }
}

impl CacheEntry {
    pub fn size(&self) -> usize {
        self.data.len()
            + self
                .headers
                .iter()
                .chain(&self.vary)
                .map(|(k, v)| k.len() + v.len() + 48) // +48 for two String heap allocs (24 bytes each)
                .sum::<usize>()
            + 64 // Bytes struct + Vec header + status + timestamp overhead
    }
}

/// Two-tier cache: memory and disk
pub struct TieredCache {
    memory: MemoryCache,
    disk: DiskCache,
    inflight: InflightDownloads,
    /// Held while a key is updated or promoted from disk to memory. Otherwise a promotion
    /// could bring back a version that has just been replaced or removed. Never held while
    /// waiting for a disk write, since requests wait for it.
    update_locks: Vec<Mutex<()>>,
    /// Resources whose last response could not be cached
    uncacheable: moka::future::Cache<CacheKey, ()>,
    /// Size of the largest entry that fits into either tier
    capacity: u64,
}

impl TieredCache {
    pub async fn new(
        memory_size: usize,
        disk_cache_dir: std::path::PathBuf,
        disk_size: u64,
    ) -> crate::error::Result<Self> {
        let memory = MemoryCache::new(memory_size);
        let disk = DiskCache::new(disk_cache_dir, disk_size).await?;
        let inflight = InflightDownloads::new();

        Ok(Self {
            memory,
            disk,
            inflight,
            update_locks: (0..UPDATE_LOCKS).map(|_| Mutex::new(())).collect(),
            uncacheable: moka::future::Cache::builder()
                .max_capacity(MAX_UNCACHEABLE)
                .time_to_live(UNCACHEABLE_TTL)
                .build(),
            capacity: disk_size.max(memory_size as u64),
        })
    }

    pub fn capacity(&self) -> u64 {
        self.capacity
    }

    pub fn inflight(&self) -> &InflightDownloads {
        &self.inflight
    }

    fn update_lock(&self, key: &CacheKey) -> &Mutex<()> {
        &self.update_locks[key.group(UPDATE_LOCKS)]
    }

    pub fn is_known_uncacheable(&self, key: &CacheKey) -> bool {
        self.uncacheable.contains_key(key)
    }

    pub async fn unmark_uncacheable(&self, key: &CacheKey) {
        self.uncacheable.invalidate(key).await;
    }

    /// Look up a fresh entry. Cache failures are logged and treated as a miss.
    pub async fn get(&self, key: &CacheKey) -> Option<CacheEntry<CachedBody>> {
        // Try memory first
        if let Some(entry) = self.memory.get(key).await {
            if !entry.is_expired() {
                tracing::debug!("Cache hit (memory): {}", key.hash_hex());
                return Some(entry.map_data(CachedBody::Memory));
            }
            // Expired. Not removed here, because it may have been replaced meanwhile;
            // it is either overwritten by the next download or evicted.
        }

        // Try disk second
        match self.get_from_disk(key).await {
            Ok(Some(entry)) => {
                tracing::debug!("Cache hit (disk): {}", key.hash_hex());
                Some(entry)
            }
            Ok(None) => {
                tracing::debug!("Cache miss: {}", key.hash_hex());
                None
            }
            Err(e) => {
                tracing::warn!("Failed to read {} from disk cache: {}", key, e);
                None
            }
        }
    }

    async fn get_from_disk(
        &self,
        key: &CacheKey,
    ) -> crate::error::Result<Option<CacheEntry<CachedBody>>> {
        // Don't wait: if the key is being updated, use what is there without promoting it
        let promotion = self.update_lock(key).try_lock();
        let Some(entry) = self.disk.open(key).await? else {
            return Ok(None);
        };
        if entry.data.len > MAX_PROMOTED_SIZE {
            return Ok(Some(entry.map_data(CachedBody::File)));
        }
        // Promote to memory cache
        let entry = entry.load().await?;
        if promotion.is_ok() {
            self.memory.put(key.clone(), entry.clone()).await;
        }
        Ok(Some(entry.map_data(CachedBody::Memory)))
    }

    /// Store the result of a download, unless it has been invalidated in the meantime.
    /// Failures are logged; the other tier is still used.
    pub async fn store(&self, download: &DownloadWriter, entry: CacheEntry) {
        self.write(download.key(), entry, || !download.is_outdated())
            .await;
    }

    async fn write(&self, key: &CacheKey, entry: CacheEntry, is_current: impl Fn() -> bool) {
        {
            let _guard = self.update_lock(key).lock().await;
            if !is_current() {
                tracing::debug!("Not storing outdated response for {}", key);
                return;
            }
            self.uncacheable.invalidate(key).await;
            // This makes the entry available while the disk is being written. The previous
            // version must not reappear, not even if memory evicts this one.
            self.memory.put(key.clone(), entry.clone()).await;
            self.disk.hide(key).await;
        }

        if entry.size() > DISK_THRESHOLD {
            if let Err(e) = self.disk.put_if(key, &entry, is_current).await {
                tracing::warn!("Failed to update disk cache for {}: {}", key, e);
            }
        } else {
            self.purge(key).await;
        }
    }

    /// Drop what is stored for a resource whose latest response can't be cached.
    /// Like `invalidate`, this has to be followed by `purge`.
    pub async fn reject(&self, download: &DownloadWriter, is_uncacheable: bool) {
        let key = download.key();
        let _guard = self.update_lock(key).lock().await;
        // Don't drop a newer version
        if download.is_outdated() {
            return;
        }
        if is_uncacheable {
            self.uncacheable.insert(key.clone(), ()).await;
        }
        self.hide(key).await;
    }

    /// Stop using stored and in-flight responses. Doesn't wait for running disk writes; the
    /// files are deleted by `purge`.
    pub async fn invalidate(&self, keys: &[CacheKey]) {
        for key in keys {
            self.inflight.invalidate(key);
        }
        for key in keys {
            let _guard = self.update_lock(key).lock().await;
            self.hide(key).await;
        }
    }

    /// Callers must hold the key's update lock.
    async fn hide(&self, key: &CacheKey) {
        self.memory.remove(key).await;
        self.disk.hide(key).await;
    }

    /// Delete the files of an entry that is not used anymore.
    pub async fn purge(&self, key: &CacheKey) {
        if let Err(e) = self.disk.purge(key).await {
            tracing::warn!("Failed to remove {} from disk cache: {}", key, e);
        }
    }

    #[cfg(test)]
    async fn put(&self, key: CacheKey, entry: CacheEntry) {
        self.write(&key, entry, || true).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn create_test_entry() -> CacheEntry {
        CacheEntry {
            data: Bytes::from("test data"),
            headers: vec![("content-type".to_string(), "text/plain".to_string())],
            vary: vec![],
            status: 200,
            timestamp: SystemTime::now(),
            ttl_seconds: 3600,
        }
    }

    fn memory_body(entry: Option<CacheEntry<CachedBody>>) -> Bytes {
        match entry.expect("cache miss").data {
            CachedBody::Memory(data) => data,
            CachedBody::File(_) => panic!("expected an in-memory body"),
        }
    }

    #[test]
    fn test_cache_entry_expires_at_ttl() {
        let mut entry = create_test_entry();
        entry.ttl_seconds = 0;
        assert!(entry.is_expired());
    }

    #[test]
    fn test_cache_entry_expiration() {
        let mut entry = create_test_entry();
        assert!(!entry.is_expired());

        // Simulate old timestamp
        entry.timestamp = SystemTime::now()
            .checked_sub(std::time::Duration::from_secs(7200))
            .unwrap();
        assert!(entry.is_expired());
    }

    #[test]
    fn test_cache_entry_size() {
        let entry = create_test_entry();
        // 9 bytes data + (12 + 10 + 48) per-header with heap overhead + 64 struct overhead
        let expected = 9 + (12 + 10 + 48) + 64;
        assert_eq!(entry.size(), expected);
    }

    #[tokio::test]
    async fn test_tiered_cache_small_entry_memory_only() {
        let temp_dir = tempfile::TempDir::new().unwrap();
        let cache = TieredCache::new(
            10 * 1024 * 1024,
            temp_dir.path().to_path_buf(),
            10 * 1024 * 1024,
        )
        .await
        .unwrap();

        let key = CacheKey::new("GET", "http://example.com/small", &[]);
        let entry = create_test_entry();

        // Small entry (<1MB) goes to memory only
        cache.put(key.clone(), entry.clone()).await;

        // Should be retrievable
        let retrieved = cache.get(&key).await;
        assert_eq!(memory_body(retrieved), entry.data);

        // Should NOT be on disk (small entry)
        let disk_entry = cache.disk.get(&key).await.unwrap();
        assert!(
            disk_entry.is_none(),
            "Small entry should not be written to disk"
        );
    }

    #[tokio::test]
    async fn test_tiered_cache_large_entry_on_disk() {
        let temp_dir = tempfile::TempDir::new().unwrap();
        let cache = TieredCache::new(
            10 * 1024 * 1024,
            temp_dir.path().to_path_buf(),
            10 * 1024 * 1024,
        )
        .await
        .unwrap();

        let key = CacheKey::new("GET", "http://example.com/large", &[]);
        // Create an entry >1MB to trigger disk write
        let entry = CacheEntry {
            data: Bytes::from(vec![0u8; 2 * 1024 * 1024]),
            headers: vec![],
            vary: vec![],
            status: 200,
            timestamp: SystemTime::now(),
            ttl_seconds: 3600,
        };

        cache.put(key.clone(), entry.clone()).await;

        // Should be on disk
        let disk_entry = cache.disk.get(&key).await.unwrap();
        assert!(
            disk_entry.is_some(),
            "Large entry should be written to disk"
        );
        assert_eq!(disk_entry.unwrap().data.len(), 2 * 1024 * 1024);
    }

    #[tokio::test]
    async fn test_tiered_cache_disk_to_memory_promotion() {
        let temp_dir = tempfile::TempDir::new().unwrap();
        let cache = TieredCache::new(
            10 * 1024 * 1024,
            temp_dir.path().to_path_buf(),
            10 * 1024 * 1024,
        )
        .await
        .unwrap();

        let key = CacheKey::new("GET", "http://example.com/promote", &[]);
        let entry = CacheEntry {
            data: Bytes::from(vec![0u8; 2 * 1024 * 1024]),
            headers: vec![],
            vary: vec![],
            status: 200,
            timestamp: SystemTime::now(),
            ttl_seconds: 3600,
        };

        // Put large entry (goes to both memory and disk)
        cache.put(key.clone(), entry).await;

        // Remove from memory to simulate eviction
        cache.memory.remove(&key).await;
        assert!(cache.memory.get(&key).await.is_none());

        // Get should find it on disk and promote to memory
        let retrieved = cache.get(&key).await;
        assert!(retrieved.is_some());

        // Now it should be back in memory
        let memory_entry = cache.memory.get(&key).await;
        assert!(memory_entry.is_some(), "Disk hit should promote to memory");
    }

    #[tokio::test]
    async fn test_smaller_version_replaces_disk_copy() {
        let temp_dir = tempfile::TempDir::new().unwrap();
        let cache = TieredCache::new(10 << 20, temp_dir.path().to_path_buf(), 10 << 20)
            .await
            .unwrap();
        let key = CacheKey::new("GET", "http://example.com/shrinks", &[]);
        let large = CacheEntry {
            data: Bytes::from(vec![0u8; 2 << 20]),
            ..create_test_entry()
        };

        cache.put(key.clone(), large).await;
        cache.put(key.clone(), create_test_entry()).await;
        cache.memory.remove(&key).await;
        assert!(cache.get(&key).await.is_none(), "old version reappeared");
    }

    #[tokio::test]
    async fn test_disk_failure_does_not_affect_memory() {
        let temp_dir = tempfile::TempDir::new().unwrap();
        let cache = TieredCache::new(10 << 20, temp_dir.path().to_path_buf(), 10 << 20)
            .await
            .unwrap();
        let key = CacheKey::new("GET", "http://example.com/large", &[]);
        // A file where the shard directory belongs makes every disk operation fail
        std::fs::write(temp_dir.path().join(&key.hash_hex()[..2]), "").unwrap();

        assert!(cache.get(&key).await.is_none());
        let entry = CacheEntry {
            data: Bytes::from(vec![0u8; 2 << 20]),
            ..create_test_entry()
        };
        cache.put(key.clone(), entry.clone()).await;
        assert_eq!(memory_body(cache.get(&key).await), entry.data);
    }

    #[tokio::test]
    async fn test_huge_disk_hit_is_not_loaded() {
        let temp_dir = tempfile::TempDir::new().unwrap();
        let cache = TieredCache::new(1024, temp_dir.path().to_path_buf(), 1 << 30)
            .await
            .unwrap();
        let key = CacheKey::new("GET", "http://example.com/huge", &[]);
        let entry = CacheEntry {
            data: Bytes::from(vec![0u8; MAX_PROMOTED_SIZE as usize + 1]),
            ..create_test_entry()
        };
        cache.disk.put(&key, &entry).await.unwrap();
        let hit = cache.get(&key).await.expect("cache miss");
        assert!(matches!(hit.data, CachedBody::File(body) if body.len == MAX_PROMOTED_SIZE + 1));
    }

    #[tokio::test]
    async fn test_expired_memory_entry_is_a_miss() {
        let temp_dir = tempfile::TempDir::new().unwrap();
        let cache = TieredCache::new(10 << 20, temp_dir.path().to_path_buf(), 10 << 20)
            .await
            .unwrap();
        let key = CacheKey::new("GET", "http://example.com/", &[]);
        let mut entry = create_test_entry();
        entry.timestamp -= std::time::Duration::from_secs(7200);
        cache.put(key.clone(), entry).await;
        assert!(cache.memory.get(&key).await.is_some());
        assert!(cache.get(&key).await.is_none());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_old_version_is_not_promoted_after_update_or_removal() {
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::sync::Arc;

        let temp_dir = tempfile::TempDir::new().unwrap();
        // The new version only fits on disk
        let cache = TieredCache::new(3 << 20, temp_dir.path().to_path_buf(), 1 << 30)
            .await
            .unwrap();
        let cache = Arc::new(cache);
        let key = CacheKey::new("GET", "http://example.com/", &[]);
        let version = |status, megabytes: usize| CacheEntry {
            data: Bytes::from(vec![0u8; megabytes << 20]),
            status,
            ..create_test_entry()
        };

        for _ in 0..10 {
            for remove in [false, true] {
                cache.put(key.clone(), version(200, 2)).await;
                let stop = Arc::new(AtomicBool::new(false));
                let readers = (0..4).map(|_| {
                    let (cache, key, stop) = (cache.clone(), key.clone(), stop.clone());
                    tokio::spawn(async move {
                        while !stop.load(Ordering::Relaxed) {
                            cache.memory.remove(&key).await;
                            cache.get(&key).await;
                        }
                    })
                });
                let readers: Vec<_> = readers.collect();
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                if remove {
                    cache.invalidate(std::slice::from_ref(&key)).await;
                } else {
                    cache.put(key.clone(), version(203, 5)).await;
                }
                // Readers stop evicting now, so whatever they promoted stays
                stop.store(true, Ordering::Relaxed);
                for reader in readers {
                    reader.await.unwrap();
                }
                let status = cache.get(&key).await.map(|entry| entry.status);
                assert_eq!(status, (!remove).then_some(203));
            }
        }
    }

    fn start(cache: &TieredCache, key: &CacheKey) -> DownloadWriter {
        match cache.inflight().join_or_start_download(key, false) {
            DownloadAction::Started(writer) => writer,
            DownloadAction::Joined(_) => panic!("already downloading"),
        }
    }

    fn large_entry(status: u16) -> CacheEntry {
        CacheEntry {
            data: Bytes::from(vec![0; 2 << 20]),
            status,
            ..create_test_entry()
        }
    }

    #[tokio::test]
    async fn test_dropping_entries_does_not_wait_for_disk_writes() {
        let temp_dir = tempfile::TempDir::new().unwrap();
        // Entries are on disk only
        let cache = TieredCache::new(1024, temp_dir.path().to_path_buf(), 1 << 30)
            .await
            .unwrap();
        let keys = ["a", "b"].map(|name| CacheKey::new("GET", name, &[]));
        for key in &keys {
            cache.put(key.clone(), large_entry(200)).await;
            assert!(cache.get(key).await.is_some());
        }

        let busy = cache.disk.block_writes().await;
        let drop_both = async {
            cache.invalidate(&keys[..1]).await;
            cache.reject(&start(&cache, &keys[1]), true).await;
        };
        tokio::time::timeout(Duration::from_secs(5), drop_both)
            .await
            .expect("waited for the disk");
        for key in &keys {
            assert!(cache.get(key).await.is_none());
        }
        assert!(!cache.is_known_uncacheable(&keys[0]));
        assert!(cache.is_known_uncacheable(&keys[1]));
        drop(busy);

        for key in &keys {
            assert!(key
                .file_path(temp_dir.path())
                .with_extension("data")
                .exists());
            cache.purge(key).await;
            assert!(!key
                .file_path(temp_dir.path())
                .with_extension("data")
                .exists());
        }
    }

    #[tokio::test]
    async fn test_outdated_download_does_not_affect_newer_version() {
        let temp_dir = tempfile::TempDir::new().unwrap();
        let cache = TieredCache::new(1024, temp_dir.path().to_path_buf(), 1 << 30)
            .await
            .unwrap();
        let key = CacheKey::new("GET", "http://example.com/", &[]);
        let status = || async { cache.get(&key).await.map(|entry| entry.status) };

        // Invalidated while waiting for the disk
        let outdated = start(&cache, &key);
        let busy = cache.disk.block_writes().await;
        let invalidate = async {
            tokio::task::yield_now().await;
            cache.invalidate(std::slice::from_ref(&key)).await;
            drop(busy);
        };
        tokio::join!(cache.store(&outdated, large_entry(200)), invalidate);
        assert_eq!(status().await, None);

        // The newer one is neither replaced nor dropped, and can still be joined
        let current = start(&cache, &key);
        cache.store(&current, large_entry(203)).await;
        cache.store(&outdated, large_entry(200)).await;
        cache.reject(&outdated, true).await;
        assert_eq!(status().await, Some(203));
        assert!(!cache.is_known_uncacheable(&key));
        assert!(!current.is_outdated());
    }
}
