mod bridge;
mod engines;
mod fault;
mod vault;

use axum::{
    Json, Router,
    extract::{Path, Query, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::{get as get_route, post},
};
use bridge::{Bridge, HttpPeer, PeerRuntime, QdrantStore};
use contract::*;
use engines::Ingestion;
use fault::Fault;
use std::{future::IntoFuture, path::PathBuf, sync::Arc, time::Duration};
use tokio::{
    net::TcpListener,
    signal::unix::{SignalKind, signal},
};
use tokio_util::sync::CancellationToken;
use vault::SqliteVault;

const LIMIT: usize = 2;
const PIPELINE_VERSION: i64 = if cfg!(feature = "changed") { 2 } else { 1 };
const DRAIN: Duration = Duration::from_millis(250);

fn error(cause: Cause, retryable: bool, effect: Effect) -> Error {
    Error {
        cause,
        retryable,
        effect,
    }
}

struct HttpError(Error);

impl From<Error> for HttpError {
    fn from(error: Error) -> Self {
        Self(error)
    }
}

impl IntoResponse for HttpError {
    fn into_response(self) -> Response {
        let status = match self.0.cause {
            Cause::Invalid => StatusCode::BAD_REQUEST,
            Cause::Conflict => StatusCode::CONFLICT,
            Cause::Missing => StatusCode::NOT_FOUND,
            Cause::Deadline => StatusCode::GATEWAY_TIMEOUT,
            _ => StatusCode::SERVICE_UNAVAILABLE,
        };
        (status, Json(self.0)).into_response()
    }
}

struct HttpState {
    vault: Arc<dyn Vault + Send + Sync>,
    bridge: Bridge,
    engine: Option<DurableEngine>,
    fault: Fault,
}

use durare::DurableEngine;

type HttpResult<T> = std::result::Result<Json<T>, HttpError>;

async fn submit(
    State(state): State<Arc<HttpState>>,
    Json(submission): Json<Submission>,
) -> HttpResult<JobId> {
    let vault = state.vault.clone();
    let revisions = state.engine.as_ref().map(|_| {
        submission
            .revisions
            .iter()
            .map(|r| r.id)
            .collect::<Vec<_>>()
    });
    let job = state.bridge.run(move || vault.accept(submission)).await?;
    if let Some((engine, revisions)) = state.engine.as_ref().zip(revisions) {
        for id in revisions {
            engines::enqueue(engine, &state.fault, id).await?;
        }
    }
    Ok(Json(job))
}

async fn status(State(state): State<Arc<HttpState>>, Path(id): Path<JobId>) -> HttpResult<Status> {
    let vault = state.vault.clone();
    Ok(Json(state.bridge.run(move || vault.status(id)).await?))
}

#[derive(serde::Deserialize)]
struct Search {
    q: String,
}

async fn search(
    State(state): State<Arc<HttpState>>,
    Query(Search { q }): Query<Search>,
) -> HttpResult<Vec<Memory>> {
    let vault = state.vault.clone();
    Ok(Json(state.bridge.run(move || vault.search(&q)).await?))
}

fn main() -> anyhow::Result<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let (pairs, remainder) = args.as_chunks::<2>();
    anyhow::ensure!(remainder.is_empty(), "expected option/value pairs");
    let get = |key| {
        pairs
            .iter()
            .rev()
            .find(|[name, _]| name == key)
            .map(|[_, value]| value.as_str())
    };
    let pipeline = match get("--engine") {
        Some("pipeline") => true,
        Some("durare") => false,
        _ => anyhow::bail!("expected --engine pipeline|durare"),
    };
    let fault = Fault(get("--fault").unwrap_or("").into());
    let vault = SqliteVault {
        path: PathBuf::from(get("--db").unwrap_or("spike.sqlite")),
        fault: fault.clone(),
        pipeline,
    };
    vault.init()?;
    let stop = CancellationToken::new();
    let deadline = Duration::from_millis(
        get("--deadline-ms")
            .map(str::parse)
            .transpose()?
            .unwrap_or(400),
    );
    let peer = Arc::new(PeerRuntime::new(stop.clone(), deadline)?);
    let http = |url: &str| HttpPeer {
        runtime: peer.clone(),
        client: reqwest::Client::new(),
        url: url.into(),
    };
    let embedder = Box::new(http(get("--embedder").unwrap_or("http://127.0.0.1:9")));
    let store: Box<dyn VectorStore + Send + Sync> = if let Some(url) = get("--qdrant") {
        Box::new(QdrantStore(
            peer,
            qdrant_client::Qdrant::from_url(url)
                .skip_compatibility_check()
                .build()?,
        ))
    } else {
        Box::new(http(get("--vectors").unwrap_or("http://127.0.0.1:9")))
    };
    let naive = get("--naive") == Some("true");
    let ingestion = Arc::new(Ingestion {
        vault: vault.clone(),
        embedder,
        store,
        bridge: Bridge::new(LIMIT + 1),
        stop: stop.clone(),
        naive,
    });
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(if naive { 1 } else { 2 })
        .max_blocking_threads(8)
        .enable_all()
        .build()?;
    let result = runtime.block_on(async {
        let mut term = signal(SignalKind::terminate())?;
        let engine = if pipeline { None } else { Some(engines::start_durare(ingestion.clone(), get("--version").unwrap_or("pinned")).await?) };
        let mut dispatcher = pipeline.then(|| tokio::spawn(engines::pipeline(ingestion)));
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let state = Arc::new(HttpState { vault: Arc::new(vault), bridge: Bridge::new(4), engine, fault });
        let app = Router::new().route("/submit", post(submit)).route("/status/{job}", get_route(status)).route("/search", get_route(search)).with_state(state.clone());
        println!("ready {} rebuilt={} changed={} version={}", listener.local_addr()?, cfg!(feature = "rebuilt"), cfg!(feature = "changed"),
            state.engine.as_ref().map_or("pipeline", DurableEngine::app_version));
        let mut server = Box::pin(axum::serve(listener, app).into_future());
        let result = tokio::select! {
            result = &mut server => result.map_err(anyhow::Error::from),
            _ = term.recv() => Ok(()),
            result = async {
                if let Some(task) = &mut dispatcher { task.await? } else { std::future::pending().await }
            } => result,
        };
        // In-flight connection tasks, including incomplete request bodies, are not drained.
        drop(server);
        stop.cancel();
        if let Some(engine) = &state.engine { engine.shutdown(DRAIN).await?; }
        result
    });
    runtime.shutdown_timeout(DRAIN);
    result
}
