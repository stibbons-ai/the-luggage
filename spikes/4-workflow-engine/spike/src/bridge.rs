use crate::error;
use contract::*;
use qdrant_client::{
    Qdrant,
    qdrant::{PointStruct, UpsertPointsBuilder},
};
use std::{
    future::Future,
    sync::{Arc, mpsc},
    time::Duration,
};
use tokio::{runtime::Runtime, sync::Semaphore};
use tokio_util::sync::CancellationToken;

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
        let stop = self.stop.clone();
        let deadline = self.deadline;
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
    if e.is_decode() {
        return error(Cause::Invalid, false, effect);
    }
    error(Cause::Unavailable, true, effect)
}

impl Embedder for HttpPeer {
    fn embed(&self, text: &str) -> Result<Vec<f32>> {
        let request = self.client.post(&self.url).body(text.to_owned());
        self.runtime.call(Effect::NotApplied, async move {
            let effect = Effect::NotApplied;
            request
                .send()
                .await
                .and_then(reqwest::Response::error_for_status)
                .map_err(|e| peer_error(e, effect))?
                .json()
                .await
                .map_err(|e| peer_error(e, effect))
        })
    }
}

impl VectorStore for HttpPeer {
    fn upsert(&self, points: Vec<Point>) -> Result<()> {
        let request = self.client.post(&self.url).json(&points);
        self.runtime.call(Effect::Unknown, async move {
            request
                .send()
                .await
                .and_then(reqwest::Response::error_for_status)
                .map_err(|e| peer_error(e, Effect::Unknown))?;
            Ok(())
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
                .map_err(|_| error(Cause::Unavailable, true, Effect::Unknown))?;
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
