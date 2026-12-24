use crate::error;
use contract::*;
use qdrant_client::{
    Qdrant, QdrantError,
    qdrant::{PointStruct, UpsertPointsBuilder},
};
use std::{
    future::Future,
    sync::{Arc, mpsc},
    time::Duration,
};
use tokio::{runtime::Runtime, sync::Semaphore};
use tokio_util::sync::CancellationToken;
use tonic::Code;

#[derive(Clone)]
pub struct Bridge(Arc<Semaphore>);

impl Bridge {
    pub fn new(limit: usize) -> Self {
        Self(Arc::new(Semaphore::new(limit)))
    }

    pub async fn run<T: Send + 'static>(
        &self,
        f: impl FnOnce() -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let permit = self
            .0
            .clone()
            .try_acquire_owned()
            .map_err(|_| error(Cause::Unavailable, true, Effect::NotApplied))?;
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            f()
        })
        .await
        .map_err(|_| error(Cause::Unavailable, true, Effect::Unknown))?
    }
}

pub struct PeerRuntime {
    runtime: Option<Runtime>,
    stop: CancellationToken,
    deadline: Duration,
}

impl PeerRuntime {
    pub fn new(stop: CancellationToken, deadline: Duration) -> std::io::Result<Self> {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()?;
        Ok(Self {
            runtime: Some(runtime),
            stop,
            deadline,
        })
    }

    fn call<T: Send + 'static>(
        &self,
        effect: Effect,
        request: impl Future<Output = Result<T>> + Send + 'static,
    ) -> Result<T> {
        self.call_with_deadline(self.deadline, effect, request)
    }

    pub(crate) fn call_with_deadline<T: Send + 'static>(
        &self,
        deadline: Duration,
        effect: Effect,
        request: impl Future<Output = Result<T>> + Send + 'static,
    ) -> Result<T> {
        let stop = self.stop.clone();
        let (send, receive) = mpsc::sync_channel(1);
        let task = self.runtime.as_ref().unwrap().spawn(async move {
            let result = tokio::select! {
                biased;
                _ = stop.cancelled() => Err(error(Cause::Cancelled, true, effect)),
                result = tokio::time::timeout(deadline, request) =>
                    result.unwrap_or(Err(error(Cause::Deadline, true, effect))),
            };
            let _ = send.send(result);
        });
        receive
            .recv_timeout(deadline + Duration::from_millis(50))
            .unwrap_or_else(|_| {
                task.abort();
                Err(error(Cause::Deadline, true, effect))
            })
    }
}

impl Drop for PeerRuntime {
    fn drop(&mut self) {
        self.stop.cancel();
        self.runtime.take().unwrap().shutdown_background();
    }
}

#[derive(Clone)]
pub struct HttpPeer {
    pub runtime: Arc<PeerRuntime>,
    pub client: reqwest::Client,
    pub url: String,
}

fn peer_error(e: reqwest::Error, effect: Effect) -> Error {
    if e.is_connect() {
        return error(Cause::Unavailable, true, Effect::NotApplied);
    }
    error(Cause::Unavailable, true, effect)
}

fn http_status(status: reqwest::StatusCode, effect: Effect) -> Error {
    use reqwest::StatusCode;
    match status {
        StatusCode::REQUEST_TIMEOUT | StatusCode::GATEWAY_TIMEOUT => {
            error(Cause::Deadline, true, effect)
        }
        StatusCode::TOO_MANY_REQUESTS => error(Cause::Unavailable, true, effect),
        _ if status.is_success() || status.is_server_error() => {
            error(Cause::Unavailable, true, effect)
        }
        _ if status.is_client_error() => error(Cause::Invalid, false, Effect::NotApplied),
        _ => error(Cause::Unavailable, false, effect),
    }
}

fn qdrant_error(e: QdrantError) -> Error {
    use Effect::{NotApplied, Unknown};
    let status = match e {
        QdrantError::ResponseError { status }
        | QdrantError::ResourceExhaustedError { status, .. } => status,
        QdrantError::Io(_) => return error(Cause::Unavailable, true, Unknown),
        _ => return error(Cause::Invalid, false, NotApplied),
    };
    match status.code() {
        Code::DeadlineExceeded => error(Cause::Deadline, true, Unknown),
        Code::Cancelled => error(Cause::Cancelled, true, Unknown),
        Code::Unknown
        | Code::ResourceExhausted
        | Code::Aborted
        | Code::Internal
        | Code::Unavailable => error(Cause::Unavailable, true, Unknown),
        Code::InvalidArgument
        | Code::NotFound
        | Code::AlreadyExists
        | Code::PermissionDenied
        | Code::Unauthenticated
        | Code::FailedPrecondition
        | Code::OutOfRange
        | Code::Unimplemented => error(Cause::Invalid, false, NotApplied),
        _ => error(Cause::Unavailable, false, Unknown),
    }
}

impl Embedder for HttpPeer {
    fn embed(&self, text: &str) -> Result<Vec<f32>> {
        let request = self.client.post(&self.url).body(text.to_owned());
        self.runtime.call(Effect::NotApplied, async move {
            let effect = Effect::NotApplied;
            let response = request.send().await.map_err(|e| peer_error(e, effect))?;
            if !response.status().is_success() {
                return Err(http_status(response.status(), effect));
            }
            let bytes = response
                .bytes()
                .await
                .map_err(|_| error(Cause::Unavailable, true, effect))?;
            serde_json::from_slice(&bytes).map_err(|e| {
                if e.is_eof() {
                    error(Cause::Unavailable, true, effect)
                } else {
                    error(Cause::Invalid, false, effect)
                }
            })
        })
    }
}

impl VectorStore for HttpPeer {
    fn upsert(&self, points: Vec<Point>) -> Result<()> {
        let request = self.client.post(&self.url).json(&points);
        self.runtime.call(Effect::Unknown, async move {
            let response = request
                .send()
                .await
                .map_err(|e| peer_error(e, Effect::Unknown))?;
            if response.status() == reqwest::StatusCode::NO_CONTENT {
                Ok(())
            } else {
                Err(http_status(response.status(), Effect::Unknown))
            }
        })
    }
}

pub struct QdrantStore(pub Arc<PeerRuntime>, pub Qdrant);

impl VectorStore for QdrantStore {
    fn upsert(&self, points: Vec<Point>) -> Result<()> {
        let q = self.1.clone();
        self.0.call(Effect::Unknown, async move {
            let points: Vec<_> = points
                .into_iter()
                .map(|p| PointStruct::new(p.id, p.vector, qdrant_client::Payload::new()))
                .collect();
            let response = q
                .upsert_points(UpsertPointsBuilder::new("spike", points).wait(true))
                .await
                .map_err(qdrant_error)?;
            match response.result.map(|result| result.status()) {
                Some(qdrant_client::qdrant::UpdateStatus::Completed) => Ok(()),
                Some(qdrant_client::qdrant::UpdateStatus::WaitTimeout) => {
                    Err(error(Cause::Deadline, true, Effect::Unknown))
                }
                _ => Err(error(Cause::Unavailable, true, Effect::Unknown)),
            }
        })
    }
}
