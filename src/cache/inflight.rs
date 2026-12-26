use bytes::Bytes;
use parking_lot::{Mutex, RwLock};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use tokio::sync::watch;

use super::{CacheKey, ResponseMeta};
use crate::error::ProxyError;

/// Smaller chunks are copied. They are slices of the connection's read buffer, so keeping
/// one alive would keep the whole buffer, which can be many times as large.
const MIN_SHARED_CHUNK: usize = 16 * 1024;

/// Progress of an in-flight download, as seen by its readers.
#[derive(Debug, Clone)]
pub enum DownloadStatus {
    /// Waiting for the upstream response headers
    Connecting,
    /// Headers received, body chunks are arriving
    Streaming(Arc<ResponseMeta>),
    /// The whole body has been received
    Complete(Arc<ResponseMeta>),
    /// The response may only be used by the request that triggered it
    NotShareable,
    /// The download failed; the body received so far is incomplete
    Failed(Arc<ProxyError>),
}

/// A download shared by every client that requested the same resource.
///
/// All chunks stay available until the last reader is gone, so readers proceed at
/// their own pace: a slow client can fall arbitrarily far behind without losing data.
pub struct Download {
    chunks: RwLock<Vec<Bytes>>,
    status: watch::Sender<DownloadStatus>,
    /// The resource has been modified since the download began
    outdated: AtomicBool,
}

impl Download {
    fn new() -> Self {
        Self {
            chunks: RwLock::new(Vec::new()),
            status: watch::Sender::new(DownloadStatus::Connecting),
            outdated: AtomicBool::new(false),
        }
    }

    pub fn chunk(&self, index: usize) -> Option<Bytes> {
        self.chunks.read().get(index).cloned()
    }

    /// Observe the status. Receivers are also notified about every new chunk.
    pub fn subscribe(&self) -> watch::Receiver<DownloadStatus> {
        self.status.subscribe()
    }
}

type DownloadMap = Arc<Mutex<HashMap<CacheKey, Arc<Download>>>>;

/// Manages in-flight downloads to handle concurrent requests for the same resource
#[derive(Default)]
pub struct InflightDownloads {
    downloads: DownloadMap,
}

/// Result of an atomic join-or-start operation on an in-flight download.
pub enum DownloadAction {
    /// Somebody else is already downloading this resource
    Joined(Arc<Download>),
    /// The caller is responsible for downloading and must drive the writer
    Started(DownloadWriter),
}

impl InflightDownloads {
    pub fn new() -> Self {
        Self::default()
    }

    /// Atomically join an existing download or start a new one.
    /// A single lock covers the check and the insert, so two callers can never both
    /// see "no download" and both start one.
    ///
    /// A finished download stays available until it is stored, which can take a while. It
    /// is replaced if it has expired by then, or if `refresh` demands a new response.
    pub fn join_or_start_download(&self, key: &CacheKey, refresh: bool) -> DownloadAction {
        let mut downloads = self.downloads.lock();
        if let Some(download) = downloads.get(key) {
            let is_too_old = match &*download.status.borrow() {
                DownloadStatus::Complete(meta) => refresh || meta.is_expired(),
                _ => false,
            };
            if !is_too_old {
                tracing::debug!("Joining existing download for {}", key.hash_hex());
                return DownloadAction::Joined(download.clone());
            }
            download.outdated.store(true, Ordering::SeqCst);
        }

        let download = Arc::new(Download::new());
        downloads.insert(key.clone(), download.clone());
        tracing::debug!("Started new download for {}", key.hash_hex());
        DownloadAction::Started(DownloadWriter {
            downloads: self.downloads.clone(),
            key: key.clone(),
            download,
            finished: false,
        })
    }

    /// Prevent a running download from being joined and from being stored.
    /// Requests that already joined it still get their response.
    pub fn invalidate(&self, key: &CacheKey) {
        if let Some(download) = self.downloads.lock().remove(key) {
            download.outdated.store(true, Ordering::SeqCst);
        }
    }
}

/// Exclusive write access to an in-flight download.
///
/// The download can be joined until the writer is dropped. Dropping it without a final
/// status (panic, cancelled task) marks a begun download as failed, so readers never
/// mistake a truncated body for a complete one.
pub struct DownloadWriter {
    downloads: DownloadMap,
    key: CacheKey,
    download: Arc<Download>,
    finished: bool,
}

impl DownloadWriter {
    pub fn key(&self) -> &CacheKey {
        &self.key
    }

    pub fn download(&self) -> Arc<Download> {
        self.download.clone()
    }

    pub fn is_outdated(&self) -> bool {
        self.download.outdated.load(Ordering::SeqCst)
    }

    /// Publish the response status and headers.
    pub fn publish_meta(&self, meta: Arc<ResponseMeta>) {
        self.download
            .status
            .send_replace(DownloadStatus::Streaming(meta));
    }

    /// Append a body chunk and wake all readers.
    pub fn push(&self, chunk: Bytes) {
        let chunk = if chunk.len() < MIN_SHARED_CHUNK {
            Bytes::copy_from_slice(&chunk)
        } else {
            chunk
        };
        self.download.chunks.write().push(chunk);
        self.download.status.send_modify(|_| ());
    }

    /// Concatenate everything received so far. Always a copy, even of a single chunk:
    /// in the cache, that chunk would keep the read buffer alive that it is a slice of.
    pub fn body(&self) -> Bytes {
        self.download.chunks.read().concat().into()
    }

    /// Mark the body as complete. Requests can still join until the writer is dropped,
    /// which bridges the time until the response is stored in the cache.
    pub fn complete(&mut self, meta: Arc<ResponseMeta>) {
        self.finish(DownloadStatus::Complete(meta));
    }

    pub fn not_shareable(mut self) {
        self.finish(DownloadStatus::NotShareable);
    }

    pub fn fail(mut self, error: Arc<ProxyError>) {
        self.finish(DownloadStatus::Failed(error));
    }

    fn finish(&mut self, status: DownloadStatus) {
        self.finished = true;
        self.download.status.send_replace(status);
    }
}

impl Drop for DownloadWriter {
    fn drop(&mut self) {
        if !self.finished {
            let has_begun = !matches!(*self.download.status.borrow(), DownloadStatus::Connecting);
            self.finish(if has_begun {
                DownloadStatus::Failed(Arc::new(ProxyError::Network(
                    "Download was aborted".to_string(),
                )))
            } else {
                // Nothing has been delivered yet, so everybody can try on their own
                DownloadStatus::NotShareable
            });
        }
        let mut downloads = self.downloads.lock();
        // After an invalidation, the entry may already belong to a newer download
        if downloads
            .get(&self.key)
            .is_some_and(|current| Arc::ptr_eq(current, &self.download))
        {
            downloads.remove(&self.key);
        }
        tracing::debug!("Finished download for {}", self.key.hash_hex());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_key() -> CacheKey {
        CacheKey::new("GET", "http://example.com/file.deb", &[])
    }

    fn meta() -> Arc<ResponseMeta> {
        let mut headers = hyper::HeaderMap::new();
        headers.insert("x-custom", "value".parse().unwrap());
        Arc::new(ResponseMeta {
            status: hyper::StatusCode::OK,
            headers,
            vary: vec![],
            timestamp: std::time::SystemTime::now(),
            ttl_seconds: 60,
        })
    }

    fn start(inflight: &InflightDownloads) -> DownloadWriter {
        match inflight.join_or_start_download(&test_key(), false) {
            DownloadAction::Started(writer) => writer,
            DownloadAction::Joined(_) => panic!("expected to start a download"),
        }
    }

    fn join(inflight: &InflightDownloads) -> Arc<Download> {
        match inflight.join_or_start_download(&test_key(), false) {
            DownloadAction::Joined(download) => download,
            DownloadAction::Started(_) => panic!("expected to join a download"),
        }
    }

    #[test]
    fn test_join_until_finished() {
        let inflight = InflightDownloads::new();
        let mut writer = start(&inflight);
        join(&inflight);
        writer.complete(meta());
        join(&inflight);
        drop(writer);

        let writer = start(&inflight);
        writer.not_shareable();
        start(&inflight);
    }

    #[tokio::test]
    async fn test_meta_and_chunks_reach_joiner() {
        let inflight = InflightDownloads::new();
        let writer = start(&inflight);
        writer.push(Bytes::from("early "));

        let download = join(&inflight);
        let mut status = download.subscribe();
        writer.publish_meta(meta());

        status.changed().await.unwrap();
        match &*status.borrow_and_update() {
            DownloadStatus::Streaming(meta) => assert_eq!(meta.headers["x-custom"], "value"),
            other => panic!("unexpected status {:?}", other),
        }

        // A chunk notifies readers although the status stays the same
        writer.push(Bytes::from("late"));
        status.changed().await.unwrap();
        assert_eq!(download.chunk(0).unwrap(), "early ");
        assert_eq!(download.chunk(1).unwrap(), "late");
        assert!(download.chunk(2).is_none());
        assert_eq!(writer.body(), "early late");
    }

    #[test]
    fn test_error_reaches_joiner() {
        let inflight = InflightDownloads::new();
        let writer = start(&inflight);
        let download = join(&inflight);
        writer.fail(Arc::new(ProxyError::DnsError("example.com".to_string())));
        match &*download.subscribe().borrow() {
            DownloadStatus::Failed(e) => assert!(matches!(**e, ProxyError::DnsError(_))),
            other => panic!("unexpected status {:?}", other),
        }
    }

    #[test]
    fn test_dropped_writer_fails_download() {
        let inflight = InflightDownloads::new();
        let writer = start(&inflight);
        let download = join(&inflight);
        drop(writer);
        assert!(matches!(
            &*download.subscribe().borrow(),
            DownloadStatus::NotShareable
        ));

        let writer = start(&inflight);
        let download = join(&inflight);
        writer.publish_meta(meta());
        drop(writer);
        assert!(matches!(
            &*download.subscribe().borrow(),
            DownloadStatus::Failed(_)
        ));
        // The key is free again
        start(&inflight);
    }

    #[test]
    fn test_small_chunks_do_not_pin_the_read_buffer() {
        let writer = start(&InflightDownloads::new());
        let buffer = Bytes::from(vec![0; 64 * 1024]);
        writer.push(buffer.slice(..1000));
        writer.push(buffer.slice(1000..));
        let download = writer.download();
        assert_ne!(download.chunk(0).unwrap().as_ptr(), buffer.as_ptr());
        assert_eq!(download.chunk(1).unwrap().as_ptr(), buffer[1000..].as_ptr());

        let writer = start(&InflightDownloads::new());
        writer.push(buffer.clone());
        assert_eq!(writer.body(), buffer);
        assert_ne!(writer.body().as_ptr(), buffer.as_ptr());
    }

    #[test]
    fn test_invalidated_download_does_not_affect_its_successor() {
        let inflight = InflightDownloads::new();
        let outdated = start(&inflight);
        inflight.invalidate(&test_key());
        assert!(outdated.is_outdated());

        let current = start(&inflight);
        assert!(!current.is_outdated());
        drop(outdated);
        let action = inflight.join_or_start_download(&test_key(), false);
        assert!(matches!(action, DownloadAction::Joined(_)));
    }

    #[test]
    fn test_finished_download_is_replaced_if_too_old() {
        let inflight = InflightDownloads::new();
        let join = |refresh| match inflight.join_or_start_download(&test_key(), refresh) {
            DownloadAction::Started(writer) => Some(writer),
            DownloadAction::Joined(_) => None,
        };
        let mut first = start(&inflight);
        assert!(join(true).is_none(), "still running");
        first.complete(meta());
        assert!(join(false).is_none(), "still fresh");

        let mut second = join(true).expect("refresh joined a finished download");
        assert!(first.is_outdated() && !second.is_outdated());
        second.complete(Arc::new(ResponseMeta {
            ttl_seconds: 0,
            ..(*meta()).clone()
        }));
        assert!(join(false).is_some(), "joined an expired download");
    }
}
