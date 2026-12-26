use super::{CacheEntry, CacheKey};
use crate::error::{ProxyError, Result};
use bytes::Bytes;
use parking_lot::Mutex;
use std::collections::{HashMap, VecDeque};
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::time::SystemTime;
use tokio::fs;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

/// Version of the storage rules and format. Entries of other versions are discarded:
/// up to 1.0.2 (without a version), even responses that must not be shared were stored.
const FORMAT_VERSION: u32 = 1;

/// Give up freeing space after this many files that can't be deleted
const MAX_EVICTION_FAILURES: usize = 3;

/// Construct a cache file base path from a hash hex string.
/// Uses the same 2-level sharding as `CacheKey::file_path`: base_dir/XX/YY/hash.
fn file_path_from_hash(base_dir: &Path, hash_hex: &str) -> PathBuf {
    let shard = &hash_hex[0..2];
    let subshard = &hash_hex[2..4];
    base_dir.join(shard).join(subshard).join(hash_hex)
}

fn is_hash_hex(s: &str) -> bool {
    s.len() == 64 && s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

/// Delete a file; a file that is already gone counts as deleted.
async fn delete_file(path: &Path) -> std::io::Result<()> {
    match fs::remove_file(path).await {
        Err(e) if e.kind() != ErrorKind::NotFound => Err(e),
        _ => Ok(()),
    }
}

async fn write_file(path: &Path, contents: &[u8]) -> std::io::Result<()> {
    let mut file = fs::File::create(path).await?;
    file.write_all(contents).await?;
    file.flush().await
}

/// On-disk cache entry metadata. Uses `#[serde(default)]` so that new fields
/// added in future versions won't break deserialization of existing cache files.
#[derive(Debug, serde::Serialize, serde::Deserialize)]
#[serde(default)]
struct DiskCacheMetadata {
    version: u32,
    headers: Vec<(String, String)>,
    vary: Vec<(String, String)>,
    status: u16,
    timestamp: SystemTime,
    ttl_seconds: u64,
    data_size: u64,
}

impl Default for DiskCacheMetadata {
    fn default() -> Self {
        Self {
            version: 0,
            headers: Vec::new(),
            vary: Vec::new(),
            status: 200,
            timestamp: SystemTime::UNIX_EPOCH,
            ttl_seconds: 0,
            data_size: 0,
        }
    }
}

/// An opened data file. The handle stays readable even if the entry is evicted meanwhile.
#[derive(Debug)]
pub struct DiskBody {
    pub file: fs::File,
    pub len: u64,
}

struct IndexEntry {
    size: u64,
    /// Must not be used anymore. The files still have to be deleted.
    is_obsolete: bool,
}

/// Tracked entries, and their insertion order for eviction (oldest first).
/// Only entries that are tracked and not obsolete are visible to readers.
#[derive(Default)]
struct Index {
    entries: HashMap<String, IndexEntry>,
    order: VecDeque<String>,
    total_size: u64,
}

impl Index {
    fn insert(&mut self, hash_hex: String, size: u64) {
        self.remove(&hash_hex);
        self.total_size += size;
        let entry = IndexEntry {
            size,
            is_obsolete: false,
        };
        self.entries.insert(hash_hex.clone(), entry);
        self.order.push_back(hash_hex);
    }

    fn remove(&mut self, hash_hex: &str) {
        if let Some(entry) = self.entries.remove(hash_hex) {
            self.total_size -= entry.size;
            // Eviction always removes the first one
            if self.order.front().is_some_and(|h| h == hash_hex) {
                self.order.pop_front();
            } else {
                self.order.retain(|h| h != hash_hex);
            }
        }
    }
}

pub struct DiskCache {
    cache_dir: PathBuf,
    max_size: u64,
    index: Mutex<Index>,
    /// Serializes modifications (evict + put + remove), so that concurrent puts don't
    /// both base their eviction on the same size.
    write_mutex: tokio::sync::Mutex<()>,
    /// Held exclusively while an entry's two files are swapped in and shared while they
    /// are opened, so a reader never combines metadata and data of different versions.
    swap_lock: tokio::sync::RwLock<()>,
}

impl DiskCache {
    pub async fn new(cache_dir: PathBuf, max_size: u64) -> Result<Self> {
        fs::create_dir_all(&cache_dir).await.map_err(|e| {
            let dir = cache_dir.display();
            ProxyError::Cache(format!("Failed to create directory {}: {}", dir, e))
        })?;

        let cache = Self {
            cache_dir,
            max_size,
            index: Mutex::new(Index::default()),
            write_mutex: tokio::sync::Mutex::new(()),
            swap_lock: tokio::sync::RwLock::new(()),
        };

        cache.rebuild_index().await?;
        // The limit may have been lowered since the last run
        if let Err(e) = cache.evict_if_needed(0).await {
            tracing::warn!("Failed to reduce the disk cache to its limit: {}", e);
        }

        Ok(cache)
    }

    /// Index the entries left by a previous run and delete leftovers of interrupted
    /// writes. Files that don't follow the cache's naming scheme are left alone.
    async fn rebuild_index(&self) -> Result<()> {
        let mut entries: Vec<(String, u64, SystemTime)> = Vec::new();
        let mut stack = vec![self.cache_dir.clone()];

        while let Some(dir) = stack.pop() {
            let mut dir_entries = match fs::read_dir(&dir).await {
                Ok(e) => e,
                Err(e) => {
                    tracing::warn!("Failed to read cache directory {:?}: {}", dir, e);
                    continue;
                }
            };

            while let Ok(Some(dir_entry)) = dir_entries.next_entry().await {
                let path = dir_entry.path();
                let is_dir = dir_entry.file_type().await.is_ok_and(|ft| ft.is_dir());
                if is_dir {
                    stack.push(path);
                    continue;
                }

                let Some((hash_hex, extension)) = path
                    .file_name()
                    .and_then(|name| name.to_str())
                    .and_then(|name| name.split_once('.'))
                    .filter(|(hash_hex, _)| is_hash_hex(hash_hex))
                    .filter(|(hash_hex, _)| {
                        file_path_from_hash(&self.cache_dir, hash_hex).parent() == path.parent()
                    })
                else {
                    continue;
                };

                match extension {
                    "meta" => {
                        let data = fs::metadata(path.with_extension("data")).await;
                        if let (Ok(meta), Ok(data)) = (fs::metadata(&path).await, data) {
                            let modified = meta.modified().unwrap_or(SystemTime::UNIX_EPOCH);
                            entries.push((hash_hex.to_string(), meta.len() + data.len(), modified));
                        } else {
                            Self::delete_leftover(&path).await;
                        }
                    }
                    "data"
                        if fs::try_exists(path.with_extension("meta")).await.ok()
                            == Some(false) =>
                    {
                        Self::delete_leftover(&path).await;
                    }
                    "meta.tmp" | "data.tmp" => Self::delete_leftover(&path).await,
                    _ => {}
                }
            }
        }

        // Oldest first for eviction order
        entries.sort_by_key(|(_, _, modified)| *modified);

        let mut index = self.index.lock();
        for (hash_hex, size, _) in entries {
            index.insert(hash_hex, size);
        }

        tracing::info!(
            "Disk cache index rebuilt: {} bytes used, {} entries tracked",
            index.total_size,
            index.entries.len()
        );
        Ok(())
    }

    async fn delete_leftover(path: &Path) {
        tracing::debug!("Deleting leftover cache file {:?}", path);
        if let Err(e) = delete_file(path).await {
            tracing::warn!("Failed to delete {:?}: {}", path, e);
        }
    }

    /// Evict the oldest entries until `needed_size` more bytes fit.
    /// Callers must hold `write_mutex` (or have exclusive access).
    async fn evict_if_needed(&self, needed_size: u64) -> Result<()> {
        let mut failures = 0;
        // Every entry is tried at most once, so files that can't be deleted don't loop
        let attempts = self.index.lock().order.len();

        for _ in 0..attempts {
            let oldest = {
                let index = self.index.lock();
                if index.total_size.saturating_add(needed_size) <= self.max_size {
                    return Ok(());
                }
                index.order.front().cloned()
            };
            let Some(hash_hex) = oldest else {
                break;
            };

            if let Err(e) = self.delete_entry(&hash_hex).await {
                // Still occupies space: keep tracking it, but let others go first
                self.index.lock().order.rotate_left(1);
                failures += 1;
                if failures == MAX_EVICTION_FAILURES {
                    return Err(e);
                }
            } else {
                tracing::debug!("Evicted disk cache entry {}", hash_hex);
            }
        }

        if self.index.lock().total_size.saturating_add(needed_size) > self.max_size {
            return Err(ProxyError::Cache(
                "Not enough space could be freed".to_string(),
            ));
        }
        Ok(())
    }

    /// Delete an entry's files and stop tracking it. Callers must hold `write_mutex`.
    async fn delete_entry(&self, hash_hex: &str) -> Result<()> {
        let base_path = file_path_from_hash(&self.cache_dir, hash_hex);
        // Metadata first: data without metadata is recognised as a leftover
        for path in [
            base_path.with_extension("meta"),
            base_path.with_extension("data"),
        ] {
            delete_file(&path).await.map_err(|e| {
                ProxyError::Cache(format!("Failed to delete {}: {}", path.display(), e))
            })?;
        }
        self.index.lock().remove(hash_hex);
        Ok(())
    }

    /// Write an entry to temporary files and move them into place once they are complete,
    /// so neither a failed write nor a crash can leave a partial entry behind.
    /// Returns whether the entry was still current in the end, and is tracked now.
    async fn write_entry(
        &self,
        key: &CacheKey,
        meta_json: &[u8],
        data: &[u8],
        is_current: impl Fn() -> bool,
    ) -> Result<bool> {
        let base_path = key.file_path(&self.cache_dir);
        if let Some(parent) = base_path.parent() {
            fs::create_dir_all(parent).await?;
        }

        let meta_tmp = base_path.with_extension("meta.tmp");
        let data_tmp = base_path.with_extension("data.tmp");

        let result = async {
            write_file(&data_tmp, data).await?;
            write_file(&meta_tmp, meta_json).await?;
            let _swap = self.swap_lock.write().await;
            // Metadata last: it is what makes the entry visible
            fs::rename(&data_tmp, base_path.with_extension("data")).await?;
            fs::rename(&meta_tmp, base_path.with_extension("meta")).await?;

            // Whoever makes the entry outdated does so before calling `hide`.
            // So either it is noticed here, or `hide` finds the entry.
            let mut index = self.index.lock();
            let is_current = is_current();
            if is_current {
                index.insert(key.hash_hex(), (meta_json.len() + data.len()) as u64);
            }
            Ok(is_current)
        }
        .await;

        if !matches!(result, Ok(true)) {
            let [meta, data] = ["meta", "data"].map(|ext| base_path.with_extension(ext));
            for path in [meta_tmp, data_tmp, meta, data] {
                Self::delete_leftover(&path).await;
            }
        }
        result
    }

    /// Open an entry without reading its body.
    /// Expired and damaged entries are deleted and reported as missing.
    pub async fn open(&self, key: &CacheKey) -> Result<Option<CacheEntry<DiskBody>>> {
        let base_path = key.file_path(&self.cache_dir);

        let (mut meta_file, data_file) = {
            let _swap = self.swap_lock.read().await;
            let is_visible = {
                let index = self.index.lock();
                let entry = index.entries.get(&key.hash_hex());
                entry.is_some_and(|entry| !entry.is_obsolete)
            };
            if !is_visible {
                return Ok(None);
            }
            let meta_file = match fs::File::open(base_path.with_extension("meta")).await {
                Err(e) if e.kind() == ErrorKind::NotFound => return Ok(None),
                result => result?,
            };
            let data_file = match fs::File::open(base_path.with_extension("data")).await {
                Err(e) if e.kind() == ErrorKind::NotFound => None,
                result => Some(result?),
            };
            (meta_file, data_file)
        };

        let mut meta_json = Vec::new();
        meta_file.read_to_end(&mut meta_json).await?;
        let len = match &data_file {
            Some(file) => file.metadata().await?.len(),
            None => 0,
        };

        let entry = match (serde_json::from_slice(&meta_json), data_file) {
            (Ok(DiskCacheMetadata { version, .. }), _) if version != FORMAT_VERSION => {
                tracing::debug!("Discarding {}: format version {}", key, version);
                None
            }
            (Ok(DiskCacheMetadata { data_size, .. }), Some(_)) if data_size != len => {
                tracing::warn!("Discarding {}: {} of {} bytes", key, len, data_size);
                None
            }
            (Ok(metadata), Some(file)) => Some(CacheEntry {
                data: DiskBody { file, len },
                headers: metadata.headers,
                vary: metadata.vary,
                status: metadata.status,
                timestamp: metadata.timestamp,
                ttl_seconds: metadata.ttl_seconds,
            }),
            (Err(e), _) => {
                tracing::warn!("Discarding {}: invalid metadata: {}", key, e);
                None
            }
            (Ok(_), None) => {
                tracing::warn!("Discarding {}: data file is missing", key);
                None
            }
        };

        match entry {
            Some(entry) if !entry.is_expired() => Ok(Some(entry)),
            _ => {
                self.discard(key, &meta_json).await;
                Ok(None)
            }
        }
    }

    /// Read an entry including its body into memory.
    pub async fn get(&self, key: &CacheKey) -> Result<Option<CacheEntry>> {
        match self.open(key).await? {
            Some(entry) => entry.load().await.map(Some),
            None => Ok(None),
        }
    }

    /// Delete an unusable entry, unless it has been replaced since `seen_meta` was read.
    async fn discard(&self, key: &CacheKey, seen_meta: &[u8]) {
        // Don't make a request wait for somebody else's large write; whoever stores the
        // key again or finds it next cleans up.
        let Ok(_guard) = self.write_mutex.try_lock() else {
            return;
        };
        let meta_path = key.file_path(&self.cache_dir).with_extension("meta");
        if fs::read(&meta_path).await.is_ok_and(|m| m == seen_meta) {
            if let Err(e) = self.delete_entry(&key.hash_hex()).await {
                tracing::warn!("{}", e);
            }
        }
    }

    #[cfg(test)]
    pub async fn put(&self, key: &CacheKey, entry: &CacheEntry) -> Result<()> {
        self.put_if(key, entry, || true).await
    }

    /// Store an entry, unless `is_current` returns false at any time until it is stored.
    pub async fn put_if(
        &self,
        key: &CacheKey,
        entry: &CacheEntry,
        is_current: impl Fn() -> bool,
    ) -> Result<()> {
        let _guard = self.write_mutex.lock().await;
        // A newer version may already have been stored
        if !is_current() {
            return Ok(());
        }

        let meta_json = serde_json::to_vec(&DiskCacheMetadata {
            version: FORMAT_VERSION,
            headers: entry.headers.clone(),
            vary: entry.vary.clone(),
            status: entry.status,
            timestamp: entry.timestamp,
            ttl_seconds: entry.ttl_seconds,
            data_size: entry.data.len() as u64,
        })
        .map_err(|e| ProxyError::Cache(format!("Failed to serialize metadata: {}", e)))?;
        let entry_size = meta_json.len() as u64 + entry.data.len() as u64;

        // The previous version is obsolete in any case. Removing it first also means
        // its space doesn't force unrelated entries out.
        self.delete_entry(&key.hash_hex()).await?;

        // Reject entries that exceed the entire cache capacity — writing them would
        // evict everything and then immediately exceed max_size with no recourse.
        if entry_size > self.max_size {
            tracing::debug!(
                "Entry too large for disk cache ({} > {}), skipping",
                entry_size,
                self.max_size
            );
            return Ok(());
        }

        self.evict_if_needed(entry_size).await?;
        if self
            .write_entry(key, &meta_json, &entry.data, is_current)
            .await?
        {
            tracing::debug!(
                "Cached entry on disk: {} bytes, total: {}/{}",
                entry_size,
                self.index.lock().total_size,
                self.max_size
            );
        }
        Ok(())
    }

    fn is_obsolete(&self, hash_hex: &str) -> bool {
        let index = self.index.lock();
        let entry = index.entries.get(hash_hex);
        entry.is_some_and(|entry| entry.is_obsolete)
    }

    /// Hide an entry from readers, without waiting for running writes. Freeing its space
    /// does have to wait and is left to `purge`.
    pub async fn hide(&self, key: &CacheKey) {
        let hash_hex = key.hash_hex();
        match self.index.lock().entries.get_mut(&hash_hex) {
            Some(entry) => entry.is_obsolete = true,
            None => return,
        }

        // Delete the metadata right away, so that the entry doesn't come back if the
        // process ends before `purge` gets its turn
        let _swap = self.swap_lock.write().await;
        // It may have been replaced in the meantime
        if self.is_obsolete(&hash_hex) {
            let path = key.file_path(&self.cache_dir).with_extension("meta");
            Self::delete_leftover(&path).await;
        }
    }

    /// Delete the files of an obsolete entry.
    pub async fn purge(&self, key: &CacheKey) -> Result<()> {
        let hash_hex = key.hash_hex();
        // Usually there is nothing to do and no need to wait
        if !self.is_obsolete(&hash_hex) {
            return Ok(());
        }
        let _guard = self.write_mutex.lock().await;
        // It may have been replaced in the meantime
        if self.is_obsolete(&hash_hex) {
            self.delete_entry(&hash_hex).await?;
        }
        Ok(())
    }

    /// Simulate a long write
    #[cfg(test)]
    pub async fn block_writes(&self) -> tokio::sync::MutexGuard<'_, ()> {
        self.write_mutex.lock().await
    }
}

impl CacheEntry<DiskBody> {
    /// Read the body into memory.
    pub async fn load(self) -> Result<CacheEntry> {
        let DiskBody { mut file, len } = self.data;
        let mut data = Vec::with_capacity(usize::try_from(len).unwrap_or(0));
        file.read_to_end(&mut data).await?;
        Ok(CacheEntry {
            data: Bytes::from(data),
            headers: self.headers,
            vary: self.vary,
            status: self.status,
            timestamp: self.timestamp,
            ttl_seconds: self.ttl_seconds,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    fn create_entry(size: usize) -> CacheEntry {
        CacheEntry {
            data: Bytes::from(vec![0u8; size]),
            headers: vec![("content-type".to_string(), "text/plain".to_string())],
            vary: vec![],
            status: 200,
            timestamp: SystemTime::now(),
            ttl_seconds: 3600,
        }
    }

    #[tokio::test]
    async fn test_disk_cache_basic() {
        let temp_dir = TempDir::new().unwrap();
        let cache = DiskCache::new(temp_dir.path().to_path_buf(), 10 * 1024 * 1024)
            .await
            .unwrap();

        let key = CacheKey::new("GET", "http://example.com/test", &[]);
        let entry = create_entry(1024);

        cache.put(&key, &entry).await.unwrap();
        let retrieved = cache.get(&key).await.unwrap();
        assert!(retrieved.is_some());
        assert_eq!(retrieved.unwrap().data.len(), 1024);
    }

    #[tokio::test]
    async fn test_disk_cache_remove() {
        let temp_dir = TempDir::new().unwrap();
        let cache = DiskCache::new(temp_dir.path().to_path_buf(), 10 * 1024 * 1024)
            .await
            .unwrap();

        let key = CacheKey::new("GET", "http://example.com/test", &[]);
        let entry = create_entry(1024);

        cache.put(&key, &entry).await.unwrap();
        assert!(cache.get(&key).await.unwrap().is_some());

        cache.hide(&key).await;
        assert!(cache.get(&key).await.unwrap().is_none());
        cache.purge(&key).await.unwrap();
        assert_eq!(cache.index.lock().total_size, 0);
        assert!(cache.get(&key).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn test_disk_cache_persistence() {
        let temp_dir = TempDir::new().unwrap();
        let key = CacheKey::new("GET", "http://example.com/test", &[]);
        let entry = create_entry(1024);

        {
            let cache = DiskCache::new(temp_dir.path().to_path_buf(), 10 * 1024 * 1024)
                .await
                .unwrap();
            cache.put(&key, &entry).await.unwrap();
        }

        // Create a new cache instance with the same directory
        let cache = DiskCache::new(temp_dir.path().to_path_buf(), 10 * 1024 * 1024)
            .await
            .unwrap();

        let retrieved = cache.get(&key).await.unwrap();
        assert!(retrieved.is_some());
        assert_eq!(retrieved.unwrap().data.len(), 1024);

        // Verify eviction order was rebuilt
        assert_eq!(cache.index.lock().order.len(), 1);
    }

    #[tokio::test]
    async fn test_disk_cache_overwrite_no_ghost_in_eviction() {
        // Regression: overwriting a key used to leave a ghost entry in eviction_order.
        // When eviction popped the ghost, it deleted the live entry's files.
        let temp_dir = TempDir::new().unwrap();
        // Small cache: 10KB
        let cache = DiskCache::new(temp_dir.path().to_path_buf(), 10 * 1024)
            .await
            .unwrap();

        let key = CacheKey::new("GET", "http://example.com/overwrite", &[]);

        // Write entry, then overwrite with different data
        cache.put(&key, &create_entry(1024)).await.unwrap();
        cache.put(&key, &create_entry(2048)).await.unwrap();

        // Eviction order should have exactly 1 entry for this key, not 2
        {
            let index = cache.index.lock();
            let count = index.order.iter().filter(|h| *h == &key.hash_hex()).count();
            assert_eq!(
                count, 1,
                "Expected 1 eviction entry, got {} (ghost entry present)",
                count
            );
        }

        // The entry should still be retrievable
        let retrieved = cache.get(&key).await.unwrap();
        assert!(retrieved.is_some());
        assert_eq!(retrieved.unwrap().data.len(), 2048);
    }

    #[tokio::test]
    async fn test_disk_cache_overwrite_survives_eviction() {
        // After overwriting a key, filling the cache should evict other entries
        // but NOT the overwritten entry's live files.
        let temp_dir = TempDir::new().unwrap();
        // 8KB cache — tight so we trigger eviction
        let cache = DiskCache::new(temp_dir.path().to_path_buf(), 8 * 1024)
            .await
            .unwrap();

        let key_a = CacheKey::new("GET", "http://example.com/a", &[]);
        let key_b = CacheKey::new("GET", "http://example.com/b", &[]);

        // Write A (1KB), then overwrite A (1KB again)
        cache.put(&key_a, &create_entry(1024)).await.unwrap();
        cache.put(&key_a, &create_entry(1024)).await.unwrap();

        // Write B large enough to trigger eviction
        cache.put(&key_b, &create_entry(6 * 1024)).await.unwrap();

        // A should still be retrievable (eviction should not have destroyed it via ghost)
        let retrieved_a = cache.get(&key_a).await.unwrap();
        assert!(
            retrieved_a.is_some(),
            "Overwritten entry A was destroyed by eviction via ghost entry"
        );
    }

    #[test]
    fn test_disk_cache_metadata_serde_forward_compat() {
        // Simulate a metadata JSON from a future version with an unknown field
        let json_with_extra = r#"{
            "headers": [["content-type", "text/plain"]],
            "status": 200,
            "timestamp": {"secs_since_epoch": 1700000000, "nanos_since_epoch": 0},
            "ttl_seconds": 3600,
            "data_size": 1024,
            "new_future_field": "should be ignored"
        }"#;
        let meta: DiskCacheMetadata = serde_json::from_str(json_with_extra).unwrap();
        assert_eq!(meta.status, 200);
        assert_eq!(meta.data_size, 1024);
    }

    #[test]
    fn test_disk_cache_metadata_serde_missing_field() {
        // Simulate a metadata JSON missing a field (e.g., old version without ttl_seconds)
        let json_missing_field = r#"{
            "headers": [],
            "status": 200,
            "timestamp": {"secs_since_epoch": 1700000000, "nanos_since_epoch": 0},
            "data_size": 512
        }"#;
        let meta: DiskCacheMetadata = serde_json::from_str(json_missing_field).unwrap();
        assert_eq!(meta.status, 200);
        assert_eq!(meta.ttl_seconds, 0); // default
        assert_eq!(meta.data_size, 512);
    }

    async fn new_cache(dir: &TempDir, max_size: u64) -> DiskCache {
        DiskCache::new(dir.path().to_path_buf(), max_size)
            .await
            .unwrap()
    }

    fn test_key(name: &str) -> CacheKey {
        CacheKey::new("GET", &format!("http://example.com/{}", name), &[])
    }

    fn file(dir: &TempDir, key: &CacheKey, extension: &str) -> PathBuf {
        key.file_path(dir.path()).with_extension(extension)
    }

    #[tokio::test]
    async fn test_damaged_entries_are_discarded() {
        let dir = TempDir::new().unwrap();
        let cache = new_cache(&dir, 1024 * 1024).await;
        let key = test_key("damaged");

        for (extension, contents) in [("data", "short"), ("meta", "{broken"), ("meta", "")] {
            cache.put(&key, &create_entry(1024)).await.unwrap();
            std::fs::write(file(&dir, &key, extension), contents).unwrap();
            assert!(cache.get(&key).await.unwrap().is_none());
            assert!(!file(&dir, &key, "meta").exists());
            assert!(!file(&dir, &key, "data").exists());
            assert_eq!(cache.index.lock().total_size, 0);
        }
    }

    #[tokio::test]
    async fn test_expired_entry_is_deleted_unless_replaced() {
        let dir = TempDir::new().unwrap();
        let cache = new_cache(&dir, 1024 * 1024).await;
        let key = test_key("expired");
        let expired = CacheEntry {
            ttl_seconds: 0,
            ..create_entry(1024)
        };

        cache.put(&key, &expired).await.unwrap();
        let stale_meta = std::fs::read(file(&dir, &key, "meta")).unwrap();
        cache.put(&key, &create_entry(10)).await.unwrap();
        cache.discard(&key, &stale_meta).await;
        assert!(cache.get(&key).await.unwrap().is_some());

        cache.put(&key, &expired).await.unwrap();
        assert!(cache.get(&key).await.unwrap().is_none());
        assert!(!file(&dir, &key, "data").exists());
        assert_eq!(cache.index.lock().total_size, 0);
    }

    #[tokio::test]
    async fn test_failed_write_leaves_nothing_behind() {
        let dir = TempDir::new().unwrap();
        let cache = new_cache(&dir, 1024 * 1024).await;
        let key = test_key("failing");
        cache.put(&key, &create_entry(1024)).await.unwrap();

        // A directory in place of the temporary metadata file makes the write fail
        // after the data has been written
        std::fs::create_dir(file(&dir, &key, "meta.tmp")).unwrap();
        assert!(cache.put(&key, &create_entry(2048)).await.is_err());
        assert!(cache.get(&key).await.unwrap().is_none());
        assert!(!file(&dir, &key, "data").exists());
        assert!(!file(&dir, &key, "data.tmp").exists());
        assert_eq!(cache.index.lock().total_size, 0);
    }

    #[tokio::test]
    async fn test_startup_cleans_leftovers_and_ignores_foreign_files() {
        let dir = TempDir::new().unwrap();
        let (kept, orphan, partial) = (test_key("kept"), test_key("orphan"), test_key("partial"));
        {
            let cache = new_cache(&dir, 1024 * 1024).await;
            for key in [&kept, &orphan, &partial] {
                cache.put(key, &create_entry(1024)).await.unwrap();
            }
        }
        std::fs::remove_file(file(&dir, &orphan, "meta")).unwrap();
        std::fs::remove_file(file(&dir, &partial, "data")).unwrap();
        std::fs::write(file(&dir, &kept, "data.tmp"), "tmp").unwrap();
        std::fs::write(dir.path().join("a.meta"), "foreign").unwrap();
        std::fs::write(dir.path().join("é.meta"), "foreign").unwrap();
        // Right name, wrong directory
        let misplaced = dir.path().join(format!("{}.meta", kept.hash_hex()));
        std::fs::write(&misplaced, "foreign").unwrap();

        let cache = new_cache(&dir, 3000).await;
        assert_eq!(cache.index.lock().order, [kept.hash_hex()]);
        assert!(!file(&dir, &orphan, "data").exists());
        assert!(!file(&dir, &partial, "meta").exists());
        assert!(!file(&dir, &kept, "data.tmp").exists());
        assert!(cache.get(&kept).await.unwrap().is_some());

        // Eviction neither panics on nor touches foreign files
        cache.put(&orphan, &create_entry(2500)).await.unwrap();
        assert!(cache.get(&kept).await.unwrap().is_none());
        assert!(dir.path().join("a.meta").exists() && misplaced.exists());
    }

    #[tokio::test]
    async fn test_lowered_limit_is_enforced_at_startup() {
        let dir = TempDir::new().unwrap();
        {
            let cache = new_cache(&dir, 1024 * 1024).await;
            for name in ["a", "b", "c"] {
                let entry = create_entry(1024);
                cache.put(&test_key(name), &entry).await.unwrap();
            }
        }
        let cache = new_cache(&dir, 1500).await;
        let index = cache.index.lock();
        assert_eq!(index.order.len(), 1);
        assert!(index.total_size <= 1500);
    }

    #[tokio::test]
    async fn test_accounting_survives_missing_files_and_overwrites() {
        let dir = TempDir::new().unwrap();
        let cache = new_cache(&dir, 4096).await;
        let (a, b) = (test_key("a"), test_key("b"));

        // Overwriting must not evict others to make room for the obsolete copy
        cache.put(&a, &create_entry(1024)).await.unwrap();
        cache.put(&b, &create_entry(2048)).await.unwrap();
        cache.put(&b, &create_entry(2048)).await.unwrap();
        assert!(cache.get(&a).await.unwrap().is_some());

        // Files deleted behind our back are neither leaked nor counted twice
        std::fs::remove_file(file(&dir, &a, "meta")).unwrap();
        std::fs::remove_file(file(&dir, &a, "data")).unwrap();
        cache.put(&a, &create_entry(1024)).await.unwrap();
        let index = cache.index.lock();
        assert_eq!(index.order, [b.hash_hex(), a.hash_hex()]);
        assert_eq!(
            index.total_size,
            index.entries.values().map(|e| e.size).sum::<u64>()
        );
    }

    #[tokio::test]
    async fn test_undeletable_entry_stays_tracked() {
        let dir = TempDir::new().unwrap();
        let cache = new_cache(&dir, 2500).await;
        let (stuck, other) = (test_key("stuck"), test_key("other"));
        cache.put(&stuck, &create_entry(1000)).await.unwrap();
        cache.put(&other, &create_entry(1000)).await.unwrap();

        // remove_file fails on a directory, even for root
        std::fs::remove_file(file(&dir, &stuck, "meta")).unwrap();
        std::fs::create_dir(file(&dir, &stuck, "meta")).unwrap();
        cache
            .put(&test_key("new"), &create_entry(1000))
            .await
            .unwrap();

        let index = cache.index.lock();
        assert!(index.entries.contains_key(&stuck.hash_hex()));
        assert!(!index.entries.contains_key(&other.hash_hex()));
    }

    #[tokio::test]
    async fn test_limit_is_kept_if_nothing_can_be_evicted() {
        let dir = TempDir::new().unwrap();
        let cache = new_cache(&dir, 2500).await;
        let (stuck, new) = (test_key("stuck"), test_key("new"));
        cache.put(&stuck, &create_entry(1000)).await.unwrap();
        std::fs::remove_file(file(&dir, &stuck, "meta")).unwrap();
        std::fs::create_dir(file(&dir, &stuck, "meta")).unwrap();

        assert!(cache.put(&new, &create_entry(2000)).await.is_err());
        assert!(!file(&dir, &new, "data").exists());
        assert!(cache.index.lock().total_size <= 2500);
    }

    #[tokio::test]
    async fn test_entries_of_older_versions_are_not_used() {
        // Version 1.0.2 stored responses that must not be shared, e.g. partial ones
        let dir = TempDir::new().unwrap();
        let cache = new_cache(&dir, 1024 * 1024).await;
        let key = test_key("old");
        cache.put(&key, &create_entry(1024)).await.unwrap();
        let path = file(&dir, &key, "meta");
        let mut meta: serde_json::Value =
            serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        meta.as_object_mut().unwrap().remove("version");
        std::fs::write(&path, meta.to_string()).unwrap();
        assert!(cache.get(&key).await.unwrap().is_none());
        assert!(!path.exists());
    }

    #[tokio::test]
    async fn test_entry_that_becomes_outdated_during_the_write_is_dropped() {
        let dir = TempDir::new().unwrap();
        let cache = new_cache(&dir, 1024 * 1024).await;
        let key = test_key("outdated");
        cache.put(&key, &create_entry(1024)).await.unwrap();
        let checks = std::sync::atomic::AtomicUsize::new(0);
        let is_current = || checks.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0;
        cache
            .put_if(&key, &create_entry(1024), is_current)
            .await
            .unwrap();
        assert!(checks.into_inner() > 1);
        assert!(cache.get(&key).await.unwrap().is_none());
        assert_eq!(cache.index.lock().total_size, 0);
        for extension in ["meta", "data", "meta.tmp", "data.tmp"] {
            assert!(!file(&dir, &key, extension).exists(), "{}", extension);
        }
    }

    #[tokio::test]
    async fn test_hidden_entry_does_not_return_after_a_crash() {
        let dir = TempDir::new().unwrap();
        let cache = new_cache(&dir, 1024 * 1024).await;
        let key = test_key("hidden");
        cache.put(&key, &create_entry(1024)).await.unwrap();
        let _busy = cache.block_writes().await;
        cache.hide(&key).await;

        let restarted = new_cache(&dir, 1024 * 1024).await;
        assert!(restarted.get(&key).await.unwrap().is_none());
        assert_eq!(restarted.index.lock().total_size, 0);
        assert!(!file(&dir, &key, "data").exists());
    }
}
