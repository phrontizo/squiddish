use bytes::Bytes;
use http_body_util::Full;
use hyper::body::{Body, Frame, Incoming, SizeHint};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{ready, Context, Poll};
use std::time::Duration;
use tokio::io::{AsyncRead, ReadBuf};
use tokio::time::{Instant, Sleep};
use tokio_stream::wrappers::WatchStream;
use tokio_stream::Stream;

use crate::cache::{DiskBody, Download, DownloadStatus};
use crate::error::ProxyError;

type FramePoll = Poll<Option<Result<Frame<Bytes>, ProxyError>>>;

/// Body of every response sent to a client.
/// An enum rather than a boxed trait object to avoid an allocation per response.
pub enum ProxyBody {
    /// Error pages and memory cache hits
    Full(Full<Bytes>),
    /// Download shared with other clients
    Shared(SharedBody),
    /// Forwarded from upstream for this client only
    Upstream(LimitedBody<Incoming>),
    /// Large disk cache hit
    File(FileBody),
}

impl ProxyBody {
    pub fn full(data: impl Into<Bytes>) -> Self {
        Self::Full(Full::new(data.into()))
    }
}

impl Body for ProxyBody {
    type Data = Bytes;
    type Error = ProxyError;

    fn poll_frame(self: Pin<&mut Self>, cx: &mut Context<'_>) -> FramePoll {
        match self.get_mut() {
            Self::Full(body) => Pin::new(body)
                .poll_frame(cx)
                .map_err(|never| match never {}),
            Self::Shared(body) => Pin::new(body).poll_frame(cx),
            Self::Upstream(body) => Pin::new(body).poll_frame(cx),
            Self::File(body) => Pin::new(body).poll_frame(cx),
        }
    }

    fn is_end_stream(&self) -> bool {
        match self {
            Self::Full(body) => body.is_end_stream(),
            Self::Shared(body) => body.is_end_stream(),
            Self::Upstream(body) => body.is_end_stream(),
            Self::File(body) => body.is_end_stream(),
        }
    }

    fn size_hint(&self) -> SizeHint {
        match self {
            Self::Full(body) => body.size_hint(),
            Self::Shared(body) => body.size_hint(),
            Self::Upstream(body) => body.size_hint(),
            Self::File(body) => body.size_hint(),
        }
    }
}

/// Reads a shared download at the client's own pace.
/// Uses WatchStream for correct waker registration.
pub struct SharedBody {
    download: Arc<Download>,
    status: WatchStream<DownloadStatus>,
    next_chunk: usize,
    /// Final status; reported once all chunks have been delivered
    outcome: Option<Result<(), ProxyError>>,
    finished: bool,
}

impl SharedBody {
    pub fn new(download: Arc<Download>) -> Self {
        Self {
            status: WatchStream::new(download.subscribe()),
            download,
            next_chunk: 0,
            outcome: None,
            finished: false,
        }
    }
}

impl Body for SharedBody {
    type Data = Bytes;
    type Error = ProxyError;

    fn poll_frame(self: Pin<&mut Self>, cx: &mut Context<'_>) -> FramePoll {
        let this = self.get_mut();
        if this.finished {
            return Poll::Ready(None);
        }

        loop {
            if let Some(chunk) = this.download.chunk(this.next_chunk) {
                this.next_chunk += 1;
                return Poll::Ready(Some(Ok(Frame::data(chunk))));
            }
            if let Some(outcome) = this.outcome.take() {
                this.finished = true;
                return Poll::Ready(outcome.err().map(Err));
            }
            // After a final status, go around once more: chunks may have been added
            // between looking for one and receiving the status.
            match ready!(Pin::new(&mut this.status).poll_next(cx)) {
                Some(DownloadStatus::Connecting | DownloadStatus::Streaming(_)) => {}
                Some(DownloadStatus::Complete(_)) => this.outcome = Some(Ok(())),
                Some(DownloadStatus::Failed(e)) => {
                    this.outcome = Some(Err(ProxyError::Shared(e)));
                }
                Some(DownloadStatus::NotShareable) | None => {
                    let message = "Download ended unexpectedly".to_string();
                    this.outcome = Some(Err(ProxyError::Network(message)));
                }
            }
        }
    }
}

/// Progress of a request body, observed while waiting for the response
#[derive(Clone)]
pub struct Activity(Arc<parking_lot::Mutex<Progress>>);

enum Progress {
    /// The client has to send the next part. That has its own timeout.
    AwaitingClient,
    /// Since then, only the server can be the reason for a delay
    Received(Instant),
}

impl Activity {
    fn start() -> Self {
        Self(Arc::new(parking_lot::Mutex::new(Progress::Received(
            Instant::now(),
        ))))
    }

    fn set(&self, progress: Progress) {
        *self.0.lock() = progress;
    }

    /// Since when the server has been keeping us waiting
    pub fn waiting_since(&self) -> Instant {
        match *self.0.lock() {
            Progress::AwaitingClient => Instant::now(),
            Progress::Received(at) => at,
        }
    }
}

/// Limits for bodies read from the network
#[derive(Debug, Clone, Copy)]
pub struct BodyLimits {
    pub max_size: u64,
    /// Maximum time without any progress
    pub idle_timeout: Duration,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Direction {
    Request,
    Response,
}

/// Forwards a body with backpressure while enforcing a size limit and an idle timeout.
pub struct LimitedBody<B> {
    inner: B,
    limits: BodyLimits,
    direction: Direction,
    received: u64,
    sleep: Pin<Box<Sleep>>,
    /// Whether `sleep` measures the current wait. It only runs while the sender is the
    /// one being waited for, so a slow receiver doesn't count as a stalled sender.
    waiting: bool,
    activity: Activity,
    /// Another body that has to make progress before this one can be expected to
    prerequisite: Option<Activity>,
    finished: bool,
}

impl<B: Body> LimitedBody<B> {
    /// Fails right away if the declared length already exceeds the limit.
    pub fn new(inner: B, limits: BodyLimits, direction: Direction) -> Result<Self, ProxyError> {
        let body = Self {
            limits,
            direction,
            received: 0,
            sleep: Box::pin(tokio::time::sleep(limits.idle_timeout)),
            waiting: false,
            activity: Activity::start(),
            prerequisite: None,
            finished: false,
            inner,
        };
        if body.inner.size_hint().lower() > limits.max_size {
            return Err(body.too_large());
        }
        Ok(body)
    }

    /// Don't count the time in which the given upload is still in progress.
    /// The server may send response headers first, but the body only after the upload.
    pub fn waiting_for(mut self, upload: Activity) -> Self {
        self.prerequisite = Some(upload);
        self
    }

    pub fn activity(&self) -> Activity {
        self.activity.clone()
    }

    fn too_large(&self) -> ProxyError {
        match self.direction {
            Direction::Request => ProxyError::RequestTooLarge(self.limits.max_size),
            Direction::Response => ProxyError::ResponseTooLarge(self.limits.max_size),
        }
    }

    fn timed_out(&self) -> ProxyError {
        match self.direction {
            Direction::Request => {
                ProxyError::ValidationFailed("Timed out reading the request body".to_string())
            }
            Direction::Response => ProxyError::Timeout("response body stalled".to_string()),
        }
    }
}

impl<B> Drop for LimitedBody<B> {
    fn drop(&mut self) {
        // Nobody waits for the client anymore
        self.activity.set(Progress::Received(Instant::now()));
    }
}

impl<B> Body for LimitedBody<B>
where
    B: Body<Data = Bytes> + Unpin,
    ProxyError: From<B::Error>,
{
    type Data = Bytes;
    type Error = ProxyError;

    fn poll_frame(self: Pin<&mut Self>, cx: &mut Context<'_>) -> FramePoll {
        let this = self.get_mut();
        if this.finished {
            return Poll::Ready(None);
        }

        let result = match Pin::new(&mut this.inner).poll_frame(cx) {
            Poll::Ready(result) => result,
            Poll::Pending => {
                if !this.waiting {
                    this.waiting = true;
                    this.activity.set(Progress::AwaitingClient);
                    let deadline = Instant::now() + this.limits.idle_timeout;
                    this.sleep.as_mut().reset(deadline);
                }
                loop {
                    ready!(this.sleep.as_mut().poll(cx));
                    let Some(upload) = &this.prerequisite else {
                        break;
                    };
                    let deadline = upload.waiting_since() + this.limits.idle_timeout;
                    if deadline <= Instant::now() {
                        break;
                    }
                    this.sleep.as_mut().reset(deadline);
                }
                this.finished = true;
                return Poll::Ready(Some(Err(this.timed_out())));
            }
        };

        this.waiting = false;
        this.activity.set(Progress::Received(Instant::now()));
        let result = match result {
            Some(Ok(frame)) => {
                this.received += frame.data_ref().map_or(0, |data| data.len() as u64);
                if this.received > this.limits.max_size {
                    Some(Err(this.too_large()))
                } else {
                    Some(Ok(frame))
                }
            }
            Some(Err(e)) => Some(Err(e.into())),
            None => None,
        };
        this.finished = !matches!(result, Some(Ok(_)));
        Poll::Ready(result)
    }

    fn is_end_stream(&self) -> bool {
        self.finished || self.inner.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.inner.size_hint()
    }
}

/// Streams a cache file.
pub struct FileBody {
    file: tokio::fs::File,
    remaining: u64,
    buffer: Vec<u8>,
}

impl FileBody {
    const CHUNK_SIZE: usize = 128 * 1024;

    pub fn new(body: DiskBody) -> Self {
        Self {
            file: body.file,
            remaining: body.len,
            buffer: Vec::new(),
        }
    }
}

impl Body for FileBody {
    type Data = Bytes;
    type Error = ProxyError;

    fn poll_frame(self: Pin<&mut Self>, cx: &mut Context<'_>) -> FramePoll {
        let this = self.get_mut();
        if this.remaining == 0 {
            return Poll::Ready(None);
        }

        let size = this.remaining.min(Self::CHUNK_SIZE as u64) as usize;
        this.buffer.resize(size, 0);
        let mut read_buf = ReadBuf::new(&mut this.buffer);
        let result = ready!(Pin::new(&mut this.file).poll_read(cx, &mut read_buf));
        let len = read_buf.filled().len();
        let error = match result {
            Ok(()) if len > 0 => {
                this.remaining -= len as u64;
                let mut chunk = std::mem::take(&mut this.buffer);
                chunk.truncate(len);
                return Poll::Ready(Some(Ok(Frame::data(chunk.into()))));
            }
            Ok(()) => std::io::ErrorKind::UnexpectedEof.into(),
            Err(e) => e,
        };
        this.remaining = 0;
        Poll::Ready(Some(Err(ProxyError::Io(error))))
    }

    fn is_end_stream(&self) -> bool {
        self.remaining == 0
    }

    fn size_hint(&self) -> SizeHint {
        SizeHint::with_exact(self.remaining)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cache::{CacheKey, DownloadAction, DownloadWriter, InflightDownloads, ResponseMeta};
    use futures::StreamExt;
    use http_body_util::{BodyExt, StreamBody};

    fn start() -> DownloadWriter {
        let key = CacheKey::new("GET", "http://example.com/", &[]);
        match InflightDownloads::new().join_or_start_download(&key, false) {
            DownloadAction::Started(writer) => writer,
            DownloadAction::Joined(_) => unreachable!(),
        }
    }

    fn meta() -> Arc<ResponseMeta> {
        Arc::new(ResponseMeta {
            status: hyper::StatusCode::OK,
            headers: hyper::HeaderMap::new(),
            vary: vec![],
            timestamp: std::time::SystemTime::now(),
            ttl_seconds: 60,
        })
    }

    #[tokio::test]
    async fn test_shared_body_never_loses_chunks() {
        let mut writer = start();
        writer.publish_meta(meta());
        let idle = SharedBody::new(writer.download());
        let concurrent = tokio::spawn(SharedBody::new(writer.download()).collect());
        for i in 0..5000u32 {
            writer.push(Bytes::copy_from_slice(&i.to_be_bytes()));
            if i % 100 == 0 {
                tokio::task::yield_now().await;
            }
        }
        let expected = writer.body();
        writer.complete(meta());
        let late = SharedBody::new(writer.download());
        drop(writer);

        assert_eq!(concurrent.await.unwrap().unwrap().to_bytes(), expected);
        assert_eq!(idle.collect().await.unwrap().to_bytes(), expected);
        assert_eq!(late.collect().await.unwrap().to_bytes(), expected);
    }

    #[tokio::test]
    async fn test_shared_body_reports_abort_after_data() {
        let writer = start();
        writer.publish_meta(meta());
        writer.push(Bytes::from("partial"));
        let mut body = SharedBody::new(writer.download());
        drop(writer);

        let frame = body.frame().await.unwrap().unwrap();
        assert_eq!(frame.into_data().unwrap(), "partial");
        assert!(body.frame().await.unwrap().is_err());
        assert!(body.frame().await.is_none());
    }

    fn limited(
        delays: Vec<u64>,
        max_size: u64,
    ) -> LimitedBody<impl Body<Data = Bytes, Error = std::io::Error> + Unpin> {
        let stream = futures::stream::iter(delays).then(|delay| async move {
            tokio::time::sleep(Duration::from_secs(delay)).await;
            Ok(Frame::data(Bytes::from("12345")))
        });
        let limits = BodyLimits {
            max_size,
            idle_timeout: Duration::from_secs(10),
        };
        LimitedBody::new(
            StreamBody::new(Box::pin(stream)),
            limits,
            Direction::Response,
        )
        .unwrap()
    }

    #[tokio::test(start_paused = true)]
    async fn test_limited_body_times_out_only_when_idle() {
        // 27s in total, but never more than 9s without progress
        let body = limited(vec![9, 9, 9], 100).collect().await.unwrap();
        assert_eq!(body.to_bytes().len(), 15);

        let error = limited(vec![1, 11], 100).collect().await.unwrap_err();
        assert!(matches!(error, ProxyError::Timeout(_)), "{:?}", error);

        // The same delay is fine during an upload, but not after it
        let upload = limited(vec![], 100);
        let activity = upload.activity();
        activity.set(Progress::AwaitingClient);
        let mut body = limited(vec![35, 11], 100).waiting_for(activity);
        body.frame().await.unwrap().unwrap();
        drop(upload);
        assert!(body.frame().await.unwrap().is_err());

        // A receiver that takes its time is not mistaken for a stalled sender
        let mut body = limited(vec![1, 5], 100);
        body.frame().await.unwrap().unwrap();
        tokio::time::sleep(Duration::from_secs(60)).await;
        body.frame().await.unwrap().unwrap();
        assert!(body.frame().await.is_none());
    }

    #[tokio::test]
    async fn test_limited_body_enforces_size() {
        assert!(limited(vec![0, 0], 10).collect().await.is_ok());
        let error = limited(vec![0, 0], 9).collect().await.unwrap_err();
        assert!(matches!(error, ProxyError::ResponseTooLarge(9)));
    }

    #[tokio::test]
    async fn test_file_body() {
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("data");
        let data: Vec<u8> = (0..300_000u32).map(|i| i as u8).collect();
        std::fs::write(&path, &data).unwrap();
        let open = |len| {
            let file = tokio::fs::File::from_std(std::fs::File::open(&path).unwrap());
            FileBody::new(DiskBody { file, len })
        };

        let body = open(data.len() as u64);
        assert_eq!(body.size_hint().exact(), Some(data.len() as u64));
        assert_eq!(body.collect().await.unwrap().to_bytes(), data);
        // Truncated file
        assert!(open(data.len() as u64 + 1).collect().await.is_err());
    }
}
