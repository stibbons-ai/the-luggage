mod bridge;
mod diagnostics;
mod engines;
mod fault;
mod recovery_signal;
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
use engines::{DurareSubmit, Ingestion};
use fault::Fault;
use std::{future::IntoFuture, path::PathBuf, process::ExitCode, sync::Arc, time::Duration};
use tokio::{
    net::TcpListener,
    signal::unix::{SignalKind, signal},
};
use tokio_util::sync::CancellationToken;
use vault::SqliteVault;

const LIMIT: usize = 2;
const READ_LIMIT: usize = 4;
const SUBMIT_LIMIT: usize = 4;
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
    submit: Arc<dyn Submit + Send + Sync>,
    reads: Bridge,
    submissions: Bridge,
}

type HttpResult<T> = std::result::Result<Json<T>, HttpError>;

async fn submit(
    State(state): State<Arc<HttpState>>,
    Json(submission): Json<Submission>,
) -> HttpResult<JobId> {
    let port = state.submit.clone();
    Ok(Json(
        state
            .submissions
            .run(move || port.accept(submission))
            .await?,
    ))
}

async fn status(State(state): State<Arc<HttpState>>, Path(id): Path<JobId>) -> HttpResult<Status> {
    let vault = state.vault.clone();
    Ok(Json(state.reads.run(move || vault.status(id)).await?))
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
    Ok(Json(state.reads.run(move || vault.search(&q)).await?))
}

fn main() -> ExitCode {
    let drain_diagnostics = diagnostics::install();
    let code = match serve() {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            diagnostics::stderr(format_args!("Error: {error:?}"));
            ExitCode::FAILURE
        }
    };
    drain_diagnostics();
    code
}

fn serve() -> anyhow::Result<()> {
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
    let recovery_required = CancellationToken::new();
    if !pipeline {
        recovery_signal::install(recovery_required.clone())?;
    }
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
    let client = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .build()?;
    let http = |url: &str| HttpPeer {
        runtime: peer.clone(),
        client: client.clone(),
        url: url.into(),
    };
    let embedder = Box::new(http(get("--embedder").unwrap_or("http://127.0.0.1:9")));
    let store: Box<dyn VectorStore + Send + Sync> = if let Some(url) = get("--qdrant") {
        Box::new(QdrantStore(
            peer.clone(),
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
        .max_blocking_threads(LIMIT + 1 + READ_LIMIT + SUBMIT_LIMIT)
        .enable_all()
        .build()?;
    let result = runtime.block_on(async {
        let mut term = signal(SignalKind::terminate())?;
        let engine = if pipeline { None } else { Some(Arc::new(engines::start_durare(ingestion.clone(), get("--version").unwrap_or("pinned")).await?)) };
        let mut dispatcher = pipeline.then(|| tokio::spawn(engines::pipeline(ingestion)));
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let vault = Arc::new(vault);
        let submit_port: Arc<dyn Submit + Send + Sync> = match &engine {
            Some(engine) => Arc::new(DurareSubmit { engine: engine.clone(), runtime: peer, fault }),
            None => vault.clone(),
        };
        let state = Arc::new(HttpState { vault, submit: submit_port, reads: Bridge::new(READ_LIMIT), submissions: Bridge::new(SUBMIT_LIMIT) });
        let app = Router::new().route("/submit", post(submit)).route("/status/{job}", get_route(status)).route("/search", get_route(search)).with_state(state);
        diagnostics::stdout(format_args!("ready {} rebuilt={} changed={} changed-rebuilt={} version={}", listener.local_addr()?, cfg!(feature = "rebuilt"), cfg!(feature = "changed"), cfg!(feature = "changed-rebuilt"),
            engine.as_deref().map_or("pipeline", durare::DurableEngine::app_version)));
        let mut server = Box::pin(axum::serve(listener, app).into_future());
        let result = tokio::select! {
            result = &mut server => result.map_err(anyhow::Error::from),
            _ = term.recv() => Ok(()),
            _ = recovery_required.cancelled() => Err(anyhow::anyhow!("Durare requires recovery on restart")),
            result = async {
                if let Some(task) = &mut dispatcher { task.await? } else { std::future::pending().await }
            } => result,
        };
        // In-flight connection tasks, including incomplete request bodies, are not drained.
        drop(server);
        stop.cancel();
        if let Some(engine) = &engine { engine.shutdown(DRAIN).await?; }
        result
    });
    runtime.shutdown_timeout(DRAIN);
    result
}
