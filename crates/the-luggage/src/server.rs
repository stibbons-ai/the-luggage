mod egress;
#[cfg(test)]
mod host_tests;
pub(crate) mod logging;

use std::{error::Error, future::IntoFuture, path::PathBuf, sync::Arc, time::Duration};

use axum::{
    Json, Router,
    body::{Body, Bytes, to_bytes},
    extract::{Request, State},
    http::{HeaderValue, StatusCode, Version, header, request::Parts},
    response::{IntoResponse, Response},
};
use http_body::Body as _;
use http_body_util::BodyExt;
use luggage_application::{
    ExtractionStore, IngestionStore, MemoryExtractor, SearchStore, SemanticPeers, SemanticStore,
};
use luggage_domain::{
    DomainError, EffectStatus, ErrorCode, JobId, Memory, RequestId, Retryability, SourceKey,
    SourceType,
};
use luggage_sqlite::SqliteStore;
use rmcp::transport::streamable_http_server::{
    StreamableHttpServerConfig, StreamableHttpService, session::never::NeverSessionManager,
};
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;
use tokio::{
    net::TcpListener,
    signal::unix::{SignalKind, signal},
    sync::Semaphore,
    time::timeout,
};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::{
    config::ServerConfig,
    server_path::ApprovedRoots,
    tools::{self, PathAccess, Tools},
    wire,
};

pub(crate) const MAX_BODY: usize = 32 * 1024 * 1024;
const SMALL_BODY: usize = 64 * 1024;
const SMALL_BODY_CAPACITY: u32 = 4 * tools::OPERATION_CAPACITY as u32;
const BODY_WAIT: Duration = Duration::from_secs(1);
const BODY_DEADLINE: Duration = Duration::from_secs(30);
const WRITE_DEADLINE: Duration = Duration::from_secs(30);
const SHUTDOWN_DEADLINE: Duration = Duration::from_secs(5);

struct Credentials {
    main: [u8; 32],
    paths: Option<([u8; 32], ApprovedRoots)>,
}

struct Http<S> {
    credentials: Credentials,
    mcp: StreamableHttpService<Tools<S>, NeverSessionManager>,
    small: Arc<Semaphore>,
    large: Arc<Semaphore>,
    stop: CancellationToken,
    body_deadline: Duration,
}

pub fn serve(config: ServerConfig, abandoned: CancellationToken) -> Result<(), DomainError> {
    let credentials = Credentials {
        main: Sha256::digest(config.token.as_bytes()).into(),
        paths: config
            .server_paths
            .map(|paths| (paths.token, ApprovedRoots(paths.roots.into()))),
    };
    drop(config.token);
    let model = luggage_ollama::model();
    let (store, created) = SqliteStore::open(&config.vault_path, config.vault, model)?;
    // Build without contacting either peer; the last owner drops outside Tokio.
    let peers = Arc::new(SemanticPeers::new(
        luggage_ollama::Ollama::new(config.ollama_url.as_str())
            .map_err(|_| startup("ollama_client_unavailable"))?,
        luggage_qdrant::Qdrant::new(
            config.qdrant_url.as_str(),
            store.vault_id(),
            model.dimensions(),
        )
        .map_err(|_| startup("qdrant_client_unavailable"))?,
        model,
    ));
    // Engine threads can write after the store drops; the kernel releases the lock at process exit.
    std::mem::forget(store.lock()?);
    if created {
        tracing::info!("vault_created");
    }
    let (path, identity) = store.location();
    let vault = (path.to_owned(), identity);
    host(
        config.listen,
        config.allowed_hosts,
        credentials,
        store,
        vault,
        &peers,
        abandoned,
    )
}

fn host<
    S: IngestionStore + SearchStore + ExtractionStore + SemanticStore + Send + Sync + 'static,
>(
    listen: std::net::SocketAddr,
    hosts: Option<Vec<String>>,
    credentials: Credentials,
    store: S,
    vault: (PathBuf, (u64, u64)),
    peers: &Arc<SemanticPeers>,
    abandoned: CancellationToken,
) -> Result<(), DomainError> {
    install_panic_hook();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .map_err(|_| startup("runtime_unavailable"))?;
    let result = runtime.block_on(run(
        listen,
        hosts,
        credentials,
        Arc::new(store),
        vault,
        peers,
        abandoned,
    ));
    runtime.shutdown_timeout(Duration::ZERO);
    result
}

// Omit the panic payload and any directory in the source location.
fn install_panic_hook() {
    std::panic::set_hook(Box::new(|info| {
        tracing::error!(
            file = info.location().and_then(|location| {
                std::path::Path::new(location.file()).file_name()?.to_str()
            }),
            line = info.location().map(|location| location.line()),
            "panicked"
        );
    }));
}

struct Extractor;

impl MemoryExtractor for Extractor {
    fn extract<'a>(&self, original: &'a str, kind: SourceType, key: &SourceKey) -> Vec<Memory<'a>> {
        match kind {
            SourceType::Markdown => luggage_markdown::Markdown.extract(original, kind, key),
            SourceType::Session => luggage_session::Session.extract(original, kind, key),
        }
    }
}

fn startup(cause: &'static str) -> DomainError {
    wire::failure(ErrorCode::Internal, "serve", cause)
}

async fn run<
    S: IngestionStore + SearchStore + ExtractionStore + SemanticStore + Send + Sync + 'static,
>(
    listen: std::net::SocketAddr,
    hosts: Option<Vec<String>>,
    credentials: Credentials,
    store: Arc<S>,
    vault: (PathBuf, (u64, u64)),
    peers: &Arc<SemanticPeers>,
    abandoned: CancellationToken,
) -> Result<(), DomainError> {
    let mut term = signal(SignalKind::terminate()).map_err(|_| startup("signal_unavailable"))?;
    let mut interrupt =
        signal(SignalKind::interrupt()).map_err(|_| startup("signal_unavailable"))?;
    let listener = TcpListener::bind(listen)
        .await
        .map_err(|_| startup("listen_failed"))?;
    let address = listener
        .local_addr()
        .map_err(|_| startup("listen_failed"))?;
    let launch = luggage_durare::Workflows::launch(
        vault,
        store.clone(),
        Extractor,
        peers,
        abandoned.clone(),
        |error| wire::log_failure(Uuid::new_v4(), error),
    );
    let workflows = tokio::select! {
        biased;
        _ = abandoned.cancelled() => return Err(startup("workflow_abandoned")),
        _ = term.recv() => return Ok(()),
        _ = interrupt.recv() => return Ok(()),
        result = launch => result?,
    };
    let stop = CancellationToken::new();
    let scheduler = workflows.start_port();
    let tools = Tools::new(store, Arc::downgrade(peers), scheduler);
    let app = router(http(
        credentials,
        &tools,
        stop.clone(),
        hosts,
        BODY_DEADLINE,
    ));
    let serving = axum::serve(egress::TimedListener(listener, WRITE_DEADLINE), app)
        .with_graceful_shutdown(stop.clone().cancelled_owned())
        .into_future();
    tokio::pin!(serving);
    tracing::info!(listen = %address, "server_ready");
    let ended = tokio::select! {
        biased;
        _ = abandoned.cancelled() => None,
        result = &mut serving => Some(result),
        _ = term.recv() => None,
        _ = interrupt.recv() => None,
    };
    stop.cancel();
    #[cfg(test)]
    tracing::info!("test_shutdown_started");
    let (result, ()) = tokio::join!(
        async {
            if let Some(result) = ended {
                return result.map_err(|_| startup("server_failed"));
            }
            match timeout(SHUTDOWN_DEADLINE, finish(serving, &tools)).await {
                Ok(result) => result.map_err(|_| startup("server_failed")),
                Err(_) => {
                    tracing::warn!("shutdown_deadline");
                    Ok(())
                }
            }
        },
        workflows.shutdown()
    );
    if abandoned.is_cancelled() {
        Err(startup("workflow_abandoned"))
    } else {
        result
    }
}

pub(crate) async fn finish<S: IngestionStore, T>(
    serving: impl Future<Output = T>,
    tools: &Tools<S>,
) -> T {
    // A served request may still need a slot; drain only detached calls.
    let result = serving.await;
    tools.drain().await;
    result
}

fn http<S: IngestionStore + SearchStore + Send + Sync + 'static>(
    credentials: Credentials,
    tools: &Tools<S>,
    stop: CancellationToken,
    hosts: Option<Vec<String>>,
    body_deadline: Duration,
) -> Arc<Http<S>> {
    let mut config = StreamableHttpServerConfig::default()
        .with_legacy_session_mode(false)
        .with_json_response(true)
        .with_max_request_body_bytes(MAX_BODY)
        .enforce_origin_validation();
    if let Some(hosts) = hosts {
        config.allowed_hosts.extend(hosts);
    }
    let factory = tools.clone();
    let mcp = StreamableHttpService::new(
        move || Ok(factory.clone()),
        Arc::new(NeverSessionManager::default()),
        config,
    );
    // Each enabled operation queue must fit without consuming another's body permits.
    let small_capacity = SMALL_BODY_CAPACITY as usize
        + usize::from(credentials.paths.is_some()) * tools::OPERATION_CAPACITY;
    Arc::new(Http {
        credentials,
        mcp,
        stop,
        body_deadline,
        small: Arc::new(Semaphore::new(small_capacity)),
        large: Arc::new(Semaphore::new(2)),
    })
}

fn router<S: IngestionStore + SearchStore + Send + Sync + 'static>(state: Arc<Http<S>>) -> Router {
    Router::new().fallback(dispatch::<S>).with_state(state)
}

async fn dispatch<S: IngestionStore + SearchStore + Send + Sync + 'static>(
    State(state): State<Arc<Http<S>>>,
    request: Request,
) -> Response {
    let close_unread = matches!(request.version(), Version::HTTP_10 | Version::HTTP_11)
        && !request.body().is_end_stream();
    match receive(&state, request).await {
        Ok(response) => response,
        Err(mut refusal) => {
            if close_unread {
                refusal
                    .headers_mut()
                    .insert(header::CONNECTION, HeaderValue::from_static("close"));
            }
            refusal
        }
    }
}

/// Errors here mean the request body was not read to completion.
async fn receive<S: IngestionStore + SearchStore + Send + Sync + 'static>(
    state: &Http<S>,
    mut request: Request,
) -> Result<Response, Response> {
    let correlation = Uuid::new_v4();
    // The fallback is the sole entry point, including unknown paths and methods.
    let Some(roots) = authorized(&request, &state.credentials) else {
        let mut response = refuse(
            correlation,
            StatusCode::UNAUTHORIZED,
            ErrorCode::Unauthorized,
            "invalid_bearer",
            Retryability::Permanent,
        );
        response
            .headers_mut()
            .insert(header::WWW_AUTHENTICATE, HeaderValue::from_static("Bearer"));
        return Err(response);
    };
    request.headers_mut().remove(header::AUTHORIZATION);
    if request.uri().path() != "/mcp" {
        return Err(refuse(
            correlation,
            StatusCode::NOT_FOUND,
            ErrorCode::InvalidRequest,
            "unknown_path",
            Retryability::Permanent,
        ));
    }
    let length = request
        .headers()
        .get(header::CONTENT_LENGTH)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<usize>().ok());
    if length.is_some_and(|length| length > MAX_BODY) {
        return Err(body_limit(correlation));
    }
    let (pool, limit) = if length.is_some_and(|length| length <= SMALL_BODY) {
        (&state.small, SMALL_BODY)
    } else {
        (&state.large, MAX_BODY)
    };
    let overloaded = |cause| {
        refuse(
            correlation,
            StatusCode::SERVICE_UNAVAILABLE,
            ErrorCode::Overloaded,
            cause,
            Retryability::Retryable,
        )
    };
    let mut permit = tokio::select! {
        biased;
        _ = state.stop.cancelled() => return Err(overloaded("server_stopping")),
        result = timeout(BODY_WAIT, pool.clone().acquire_owned()) => match result {
            Ok(permit) => permit.expect("body pool is open"),
            Err(_) => return Err(overloaded("body_pool_full")),
        },
    };
    let (mut parts, body) = request.into_parts();
    let body = tokio::select! {
        biased;
        _ = state.stop.cancelled() => Err(overloaded("server_stopping")),
        result = timeout(state.body_deadline, to_bytes(body, limit)) => match result {
            Ok(Ok(bytes)) => Ok(bytes),
            Ok(Err(error)) if error.source().is_some_and(|cause| cause.is::<http_body_util::LengthLimitError>()) => Err(body_limit(correlation)),
            Ok(Err(_)) => Err(refuse(correlation, StatusCode::BAD_REQUEST, ErrorCode::InvalidRequest, "body_unreadable", Retryability::Permanent)),
            Err(_) => Err(refuse(correlation, StatusCode::REQUEST_TIMEOUT, ErrorCode::DeadlineExceeded, "body_deadline", Retryability::Retryable)),
        },
    };
    let consumed = body.is_ok();
    let response = match body {
        Err(refusal) => refusal,
        Ok(_) if state.stop.is_cancelled() => overloaded("server_stopping"),
        Ok(bytes) => {
            if let Some(roots) = roots {
                let access = if bytes.len() > SMALL_BODY {
                    PathAccess::OversizedBody
                } else {
                    if limit != SMALL_BODY {
                        // Acquire before releasing so retained bodies remain bounded.
                        permit = match state.small.clone().try_acquire_owned() {
                            Ok(small) => small,
                            Err(_) => return Ok(overloaded("body_pool_full")),
                        };
                    }
                    PathAccess::Allowed(roots.clone())
                };
                parts.extensions.insert(access);
            }
            admitted(state, parts, correlation, bytes).await
        }
    };
    let (parts, body) = response.into_parts();
    let data = body
        .collect()
        .await
        .expect("admitted response is buffered")
        .to_bytes();
    let response = Response::from_parts(parts, egress::receipt(data, permit));
    if consumed {
        Ok(response)
    } else {
        Err(response)
    }
}

async fn admitted<S: IngestionStore + SearchStore + Send + Sync + 'static>(
    state: &Http<S>,
    mut parts: Parts,
    correlation: Uuid,
    body: Bytes,
) -> Response {
    parts.extensions.insert(correlation);
    let response = state
        .mcp
        .handle(Request::from_parts(parts, Body::from(body.clone())))
        .await;
    if response
        .headers()
        .get(header::CONTENT_TYPE)
        .is_some_and(|value| value == "application/json")
    {
        let (parts, result) = response.into_parts();
        let data = match result.collect().await {
            Ok(data) => data.to_bytes(),
            Err(impossible) => match impossible {},
        };
        if let Ok(RpcReply {
            id,
            error: Some(error),
        }) = serde_json::from_slice(&data)
        {
            return protocol_error(parts.status, correlation, id, error.code, body);
        }
        if parts.status.is_success() {
            return Response::from_parts(parts, Body::from(data));
        }
        return rejected(correlation, parts.status, &body, &data);
    }
    if response.status().is_success() {
        return response.map(Body::new);
    }
    // Do not forward SDK diagnostics: JSON deserialization errors can echo input.
    let (parts, result) = response.into_parts();
    let diagnostic = if parts.status == StatusCode::FORBIDDEN {
        match result.collect().await {
            Ok(data) => data.to_bytes(),
            Err(impossible) => match impossible {},
        }
    } else {
        Bytes::new()
    };
    let mut safe = rejected(correlation, parts.status, &body, &diagnostic);
    if let Some(allow) = parts.headers.get(header::ALLOW) {
        safe.headers_mut().insert(header::ALLOW, allow.clone());
    }
    safe
}

#[derive(Deserialize)]
struct RpcReply {
    id: Option<rmcp::model::RequestId>,
    error: Option<RpcError>,
}

#[derive(Deserialize)]
struct RpcError {
    code: rmcp::model::ErrorCode,
}

fn protocol_error(
    status: StatusCode,
    correlation: Uuid,
    id: Option<rmcp::model::RequestId>,
    code: rmcp::model::ErrorCode,
    body: Bytes,
) -> Response {
    use rmcp::model::{CallToolRequestParams, ErrorCode as RpcCode};

    if !status.is_server_error()
        && code == RpcCode::INVALID_PARAMS
        && let Some(id) = id.as_ref()
        && let Ok(request) = serde_json::from_slice::<Value>(&body)
        && request["method"] == "tools/call"
        && CallToolRequestParams::deserialize(&request["params"]).is_err()
    {
        let params = &request["params"];
        let operation = tools::operation(
            params["name"].as_str().unwrap_or_default(),
            &params["arguments"]["retry_failed"],
        );
        let result = tools::failed(
            correlation,
            &tools::invalid(operation, "invalid_tool_arguments"),
        );
        return Json(json!({"jsonrpc": "2.0", "id": id, "result": result})).into_response();
    }
    let error = if status.is_server_error() || code == RpcCode::INTERNAL_ERROR {
        sdk_failure("mcp", "mcp_internal_error", &body)
    } else {
        tools::invalid(
            "mcp",
            match code {
                RpcCode::PARSE_ERROR => "mcp_parse_error",
                RpcCode::INVALID_REQUEST => "mcp_invalid_request",
                RpcCode::METHOD_NOT_FOUND => "mcp_method_not_found",
                RpcCode::INVALID_PARAMS => "mcp_invalid_params",
                RpcCode::HEADER_MISMATCH => "mcp_header_mismatch",
                RpcCode::UNSUPPORTED_PROTOCOL_VERSION => "mcp_unsupported_protocol_version",
                RpcCode::MISSING_REQUIRED_CLIENT_CAPABILITY => "mcp_missing_client_capability",
                _ => "mcp_request_rejected",
            },
        )
    };
    wire::log_failure(correlation, &error);
    (
        status,
        Json(json!({
            "jsonrpc": "2.0", "id": id,
            "error": {"code": code, "message": "MCP request failed", "data": wire::error(&error)}
        })),
    )
        .into_response()
}

fn rejected(correlation: Uuid, status: StatusCode, body: &[u8], diagnostic: &[u8]) -> Response {
    let error = if status.is_server_error() {
        sdk_failure("http", "mcp_request_rejected", body)
    } else {
        // rmcp uses the same HTTP status and has no structured discriminator for these.
        let cause = match (status, diagnostic) {
            (StatusCode::FORBIDDEN, b"Forbidden: Host header is not allowed") => "host_not_allowed",
            (
                StatusCode::FORBIDDEN,
                b"Forbidden: Invalid Origin header encoding"
                | b"Forbidden: Invalid Origin header"
                | b"Forbidden: Origin header is not allowed",
            ) => "origin_not_allowed",
            (StatusCode::METHOD_NOT_ALLOWED, _) => "method_not_allowed",
            (StatusCode::NOT_ACCEPTABLE, _) => "not_acceptable",
            (StatusCode::UNSUPPORTED_MEDIA_TYPE, _) => "unsupported_media_type",
            _ => "mcp_request_rejected",
        };
        tools::invalid("http", cause)
    };
    wire::log_failure(correlation, &error);
    (status, Json(wire::error(&error))).into_response()
}

fn sdk_failure(operation: &'static str, cause: &'static str, body: &[u8]) -> DomainError {
    if let Ok(request) = serde_json::from_slice::<Value>(body)
        && request["method"] == "tools/call"
    {
        let params = &request["params"];
        let args = &params["arguments"];
        let operation = tools::operation(
            params["name"].as_str().unwrap_or_default(),
            &args["retry_failed"],
        );
        match operation {
            "ingest" => {
                // The SDK can fail after dispatch.
                let mut error = DomainError::new(
                    ErrorCode::Internal,
                    "ingest",
                    cause,
                    Retryability::Retryable,
                    if args["dry_run"] == true && args.get("sources").is_none() {
                        EffectStatus::NotApplied
                    } else {
                        EffectStatus::Unknown
                    },
                );
                error.request_id = args["request_id"]
                    .as_str()
                    .and_then(|id| RequestId::new(id.to_owned()));
                return error;
            }
            "job" | "retry" => {
                let mut error = if operation == "retry" {
                    DomainError::new(
                        ErrorCode::Internal,
                        operation,
                        cause,
                        Retryability::Retryable,
                        EffectStatus::Unknown,
                    )
                } else {
                    wire::failure(ErrorCode::Internal, operation, cause)
                };
                error.job_id = args["job_id"]
                    .as_str()
                    .and_then(|id| JobId::new(id.to_owned()));
                return error;
            }
            "search" => return wire::failure(ErrorCode::Internal, "search", cause),
            _ => (),
        }
    }
    wire::failure(ErrorCode::Internal, operation, cause)
}

fn authorized<'a>(
    request: &Request,
    expected: &'a Credentials,
) -> Option<Option<&'a ApprovedRoots>> {
    let mut values = request.headers().get_all(header::AUTHORIZATION).iter();
    let (scheme, token) = values.next()?.to_str().ok()?.split_once(' ')?;
    if values.next().is_some()
        || !scheme.eq_ignore_ascii_case("Bearer")
        || token.is_empty()
        || !token.bytes().all(|byte| byte.is_ascii_graphic())
    {
        return None;
    }
    let provided: [u8; 32] = Sha256::digest(token.as_bytes()).into();
    let main = expected.main.ct_eq(&provided);
    let paths = expected
        .paths
        .as_ref()
        .map(|(token, roots)| (token.ct_eq(&provided), roots));
    match paths {
        Some((matches, roots)) if bool::from(matches) => Some(Some(roots)),
        _ if bool::from(main) => Some(None),
        _ => None,
    }
}

fn body_limit(correlation: Uuid) -> Response {
    refuse(
        correlation,
        StatusCode::PAYLOAD_TOO_LARGE,
        ErrorCode::PayloadTooLarge,
        "body_limit",
        Retryability::Permanent,
    )
}

fn refuse(
    correlation: Uuid,
    status: StatusCode,
    code: ErrorCode,
    cause: &'static str,
    retryability: Retryability,
) -> Response {
    let error = DomainError::new(code, "http", cause, retryability, EffectStatus::NotApplied);
    wire::log_failure(correlation, &error);
    (status, Json(wire::error(&error))).into_response()
}

#[cfg(test)]
mod tests {
    use super::*;
    use luggage_domain::VaultName;
    use rusqlite::Connection;

    #[tokio::test]
    async fn missing_client_capability_has_its_own_cause() {
        let response = protocol_error(
            StatusCode::BAD_REQUEST,
            Uuid::nil(),
            None,
            rmcp::model::ErrorCode::MISSING_REQUIRED_CLIENT_CAPABILITY,
            Bytes::new(),
        );
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        let reply = to_bytes(response.into_body(), SMALL_BODY).await.unwrap();
        let reply: Value = serde_json::from_slice(&reply).unwrap();
        assert_eq!(reply["error"]["code"], -32021);
        assert_eq!(
            reply["error"]["data"]["error"],
            json!({
                "code": "invalid_request", "operation": "mcp",
                "cause": "mcp_missing_client_capability",
                "retryability": "permanent", "effect": "not_applied"
            })
        );
    }

    #[tokio::test]
    async fn sdk_failures_preserve_operation_identifiers_and_effect() {
        let call = |name, arguments| json!({"method": "tools/call", "params": {"name": name, "arguments": arguments}});
        for (body, operation, effect, request_id, job_id) in [
            (
                call(
                    "luggage_ingest",
                    json!({"request_id": "request", "sources": 1}),
                ),
                "ingest",
                "unknown",
                Some("request"),
                None,
            ),
            (
                call("luggage_ingest", json!({"request_id": "bad id"})),
                "ingest",
                "unknown",
                None,
                None,
            ),
            (
                call("luggage_ingest", json!({"request_id": 1})),
                "ingest",
                "unknown",
                None,
                None,
            ),
            (
                call("luggage_ingest", json!("private")),
                "ingest",
                "unknown",
                None,
                None,
            ),
            (
                call(
                    "luggage_job",
                    json!({"job_id": "test-private-sdk", "retry_failed": true}),
                ),
                "retry",
                "unknown",
                None,
                Some("test-private-sdk"),
            ),
            (
                call("luggage_job", json!({"job_id": "job"})),
                "job",
                "not_applied",
                None,
                Some("job"),
            ),
            (
                call("luggage_job", json!({"job_id": "bad job"})),
                "job",
                "not_applied",
                None,
                None,
            ),
            (
                call("luggage_job", json!({"job_id": 1})),
                "job",
                "not_applied",
                None,
                None,
            ),
            (
                call(
                    "luggage_search",
                    json!({"query": "private", "mode": "lexical"}),
                ),
                "search",
                "not_applied",
                None,
                None,
            ),
            (
                call("unknown", json!({"job_id": "job", "request_id": "request"})),
                "http",
                "not_applied",
                None,
                None,
            ),
            (
                json!({"method": "tools/list"}),
                "http",
                "not_applied",
                None,
                None,
            ),
        ] {
            let body = Bytes::from(body.to_string());
            let log = tempfile::NamedTempFile::new().unwrap();
            let file = log.reopen().unwrap();
            let subscriber = tracing_subscriber::fmt()
                .json()
                .with_writer(move || file.try_clone().unwrap())
                .finish();
            let (http, rpc) = tracing::subscriber::with_default(subscriber, || {
                let http = rejected(
                    Uuid::new_v4(),
                    StatusCode::INTERNAL_SERVER_ERROR,
                    &body,
                    b"private-sdk-payload",
                );
                let rpc = protocol_error(
                    StatusCode::OK,
                    Uuid::new_v4(),
                    Some(serde_json::from_value(json!(1)).unwrap()),
                    rmcp::model::ErrorCode::INTERNAL_ERROR,
                    body.clone(),
                );
                (http, rpc)
            });
            for (response, pointer, operation) in [
                (http, "/error", operation),
                (
                    rpc,
                    "/error/data/error",
                    if operation == "http" {
                        "mcp"
                    } else {
                        operation
                    },
                ),
            ] {
                let http_ok = response.status().is_success();
                let bytes = to_bytes(response.into_body(), SMALL_BODY).await.unwrap();
                let reply: Value = serde_json::from_slice(&bytes).unwrap();
                let error = reply.pointer(pointer).unwrap();
                if operation == "retry" {
                    assert_eq!(error["code"], "internal");
                    assert_eq!(
                        error["cause"],
                        if http_ok {
                            "mcp_internal_error"
                        } else {
                            "mcp_request_rejected"
                        }
                    );
                    assert_eq!(
                        crate::client::tests::decoded_job_error(
                            &bytes,
                            http_ok,
                            job_id.unwrap(),
                            "test-token"
                        ),
                        *error
                    );
                }
                assert_eq!(error["operation"], operation, "{body:?}");
                assert_eq!(error["effect"], effect, "{body:?}");
                assert_eq!(error["request_id"].as_str(), request_id, "{body:?}");
                assert_eq!(error["job_id"].as_str(), job_id, "{body:?}");
                if effect == "unknown" {
                    assert_eq!(error["retryability"], "retryable");
                }
            }
            if operation == "retry" {
                let logs = std::fs::read_to_string(log.path()).unwrap();
                assert!(
                    !logs.contains("test-private-sdk") && !logs.contains("private-sdk-payload")
                );
                let events = logs
                    .lines()
                    .map(|line| serde_json::from_str::<Value>(line).unwrap()["fields"].take())
                    .collect::<Vec<_>>();
                assert_eq!(events.len(), 2, "{logs}");
                assert_ne!(events[0]["correlation_id"], events[1]["correlation_id"]);
                for (event, cause) in events
                    .iter()
                    .zip(["mcp_request_rejected", "mcp_internal_error"])
                {
                    assert_eq!(event["cause"], cause);
                    assert_eq!(event["operation"], "retry");
                    assert_eq!(event["effect"], "unknown");
                    assert_eq!(event["retryability"], "retryable");
                    assert_eq!(
                        event["job_id_sha256"],
                        luggage_domain::ContentHash::new(
                            Sha256::digest(job_id.unwrap().as_bytes()).into()
                        )
                        .to_string()
                    );
                    assert!(event.get("job_id").is_none());
                }
            }
        }
    }

    #[tokio::test]
    async fn unfinished_body_times_out_before_dispatch() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let temp = tempfile::tempdir().unwrap();
        let (store, _) = SqliteStore::open(
            &temp.path().join("vault"),
            VaultName::new("work".into()).unwrap(),
            luggage_ollama::model(),
        )
        .unwrap();
        let tools = Tools::new(
            Arc::new(store),
            std::sync::Weak::new(),
            luggage_contracts::NoWorkflowStart,
        );
        let token = "upload-timeout";
        let app = router(http(
            Credentials {
                main: Sha256::digest(token).into(),
                paths: None,
            },
            &tools,
            CancellationToken::new(),
            None,
            Duration::from_millis(25),
        ));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(axum::serve(listener, app).into_future());
        let reply = timeout(Duration::from_secs(2), async {
            let mut socket = tokio::net::TcpStream::connect(addr).await.unwrap();
            socket.write_all(format!("POST /mcp HTTP/1.1\r\nHost: {addr}\r\nAuthorization: Bearer {token}\r\nContent-Length: 100\r\n\r\n{{").as_bytes()).await.unwrap();
            let mut reply = String::new();
            socket.read_to_string(&mut reply).await.unwrap();
            reply
        }).await.unwrap();
        assert!(reply.starts_with("HTTP/1.1 408"), "{reply}");
        let (headers, body) = reply.split_once("\r\n\r\n").unwrap();
        assert!(
            headers
                .lines()
                .any(|line| line.eq_ignore_ascii_case("connection: close")),
            "{reply}"
        );
        assert_eq!(
            serde_json::from_str::<Value>(body).unwrap(),
            json!({"schema_version": 1, "error": {
                "code": "deadline_exceeded", "cause": "body_deadline", "operation": "http",
                "retryability": "retryable", "effect": "not_applied",
            }})
        );
        server.abort();
    }

    #[tokio::test(start_paused = true)]
    async fn body_slot_wait_ends_on_release_deadline_or_shutdown() {
        use std::{
            convert::Infallible,
            pin::Pin,
            task::{Context, Poll, ready},
        };

        use http_body::Frame;
        use tokio::time::{Sleep, advance, sleep};

        struct DelayedBody {
            delay: Pin<Box<Sleep>>,
            bytes: Option<Bytes>,
        }

        impl http_body::Body for DelayedBody {
            type Data = Bytes;
            type Error = Infallible;

            fn poll_frame(
                mut self: Pin<&mut Self>,
                cx: &mut Context<'_>,
            ) -> Poll<Option<Result<Frame<Bytes>, Infallible>>> {
                ready!(self.delay.as_mut().poll(cx));
                Poll::Ready(self.bytes.take().map(|bytes| Ok(Frame::data(bytes))))
            }
        }

        let temp = tempfile::tempdir().unwrap();
        let (store, _) = SqliteStore::open(
            &temp.path().join("vault"),
            VaultName::new("work".into()).unwrap(),
            luggage_ollama::model(),
        )
        .unwrap();
        let stop = CancellationToken::new();
        let state = http(
            Credentials {
                main: Sha256::digest("token").into(),
                paths: None,
            },
            &Tools::new(
                Arc::new(store),
                std::sync::Weak::new(),
                luggage_contracts::NoWorkflowStart,
            ),
            stop.clone(),
            None,
            Duration::from_millis(10),
        );
        let body = r#"{"jsonrpc":"2.0","id":1,"method":"tools/list"}"#;
        let request = |body_payload| {
            Request::builder()
                .method("POST")
                .uri("/mcp")
                .header("host", "localhost")
                .header("authorization", "Bearer token")
                .header("accept", "application/json, text/event-stream")
                .header("content-type", "application/json")
                .header("content-length", body.len())
                .body(body_payload)
                .unwrap()
        };
        let _held = state
            .small
            .acquire_many(SMALL_BODY_CAPACITY - 1)
            .await
            .unwrap();
        for outcome in ["released", "body_pool_full", "server_stopping"] {
            let last = state.small.acquire().await.unwrap();
            let body_payload = if outcome == "released" {
                Body::new(DelayedBody {
                    delay: Box::pin(sleep(Duration::from_millis(28))),
                    bytes: Some(Bytes::from_static(body.as_bytes())),
                })
            } else {
                Body::from(body)
            };
            let mut query = std::pin::pin!(receive(&state, request(body_payload)));
            let first =
                std::future::poll_fn(|cx| std::task::Poll::Ready(query.as_mut().poll(cx))).await;
            assert!(
                first.is_pending(),
                "{outcome}: request did not wait for a body slot"
            );
            match outcome {
                "released" => {
                    // The upload deadline must not start until a slot is granted.
                    advance(Duration::from_millis(20)).await;
                    drop(last);
                    assert_eq!(
                        query
                            .await
                            .map(|reply| reply.status())
                            .map_err(|reply| reply.status()),
                        Ok(StatusCode::OK)
                    );
                }
                cause => {
                    let started = tokio::time::Instant::now();
                    if cause == "server_stopping" {
                        stop.cancel();
                    }
                    let refusal = query.await.unwrap_err();
                    if cause == "server_stopping" {
                        assert_eq!(started.elapsed(), Duration::ZERO);
                    } else {
                        assert!(started.elapsed() >= Duration::from_secs(1));
                    }
                    assert_eq!(refusal.status(), 503);
                    let body = to_bytes(refusal.into_body(), SMALL_BODY).await.unwrap();
                    assert_eq!(
                        serde_json::from_slice::<Value>(&body).unwrap()["error"]["cause"],
                        cause
                    );
                }
            }
        }
    }

    #[tokio::test]
    async fn full_path_queue_leaves_every_other_queue_its_small_permits() {
        let temp = tempfile::tempdir().unwrap();
        let (store, _) = SqliteStore::open(
            &temp.path().join("vault"),
            VaultName::new("work".into()).unwrap(),
            luggage_ollama::model(),
        )
        .unwrap();
        let state = http(
            Credentials {
                main: Sha256::digest("main").into(),
                paths: Some((Sha256::digest("paths").into(), ApprovedRoots(vec![].into()))),
            },
            &Tools::new(
                Arc::new(store),
                std::sync::Weak::new(),
                luggage_contracts::NoWorkflowStart,
            ),
            CancellationToken::new(),
            None,
            BODY_DEADLINE,
        );
        let _paths = state
            .small
            .clone()
            .try_acquire_many_owned(tools::OPERATION_CAPACITY as u32)
            .unwrap();
        // Submissions, status, search and semantic search admit eight calls each.
        for index in 0..4 * tools::OPERATION_CAPACITY {
            match state.small.clone().try_acquire_owned() {
                Ok(permit) => std::mem::forget(permit),
                Err(_) => panic!("ordinary call {index} refused: body_pool_full"),
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn chunked_path_call_refuses_when_no_small_permit_is_free() {
        let temp = tempfile::tempdir().unwrap();
        let log = temp.path().join("events");
        let file = std::fs::File::create(&log).unwrap();
        let subscriber = tracing_subscriber::fmt()
            .json()
            .with_writer(move || file.try_clone().unwrap())
            .finish();
        let _tracing = tracing::subscriber::set_default(subscriber);
        let path = temp.path().join("private-path.md");
        std::fs::write(&path, "private-content").unwrap();
        let vault = temp.path().join("vault");
        let (store, _) = SqliteStore::open(
            &vault,
            VaultName::new("work".into()).unwrap(),
            luggage_ollama::model(),
        )
        .unwrap();
        let state = http(
            Credentials {
                main: Sha256::digest("main-token").into(),
                paths: Some((
                    Sha256::digest("private-path-token").into(),
                    ApprovedRoots(vec![temp.path().to_owned()].into()),
                )),
            },
            &Tools::new(
                Arc::new(store),
                std::sync::Weak::new(),
                luggage_contracts::NoWorkflowStart,
            ),
            CancellationToken::new(),
            None,
            BODY_DEADLINE,
        );
        let _held = state
            .small
            .try_acquire_many(state.small.available_permits().try_into().unwrap())
            .unwrap();
        assert_eq!(state.large.available_permits(), 2);
        let body = json!({"jsonrpc":"2.0","id":1,"method":"tools/call","params":{
            "name":"luggage_ingest","arguments":{"request_id":"private-attempt","path":path}
        }});
        let request = Request::builder()
            .method("POST")
            .uri("/mcp")
            .header("host", "localhost")
            .header("authorization", "Bearer private-path-token")
            .header("accept", "application/json, text/event-stream")
            .header("content-type", "application/json")
            .header("transfer-encoding", "chunked")
            .body(Body::from(body.to_string()))
            .unwrap();
        let started = tokio::time::Instant::now();
        let reply = receive(&state, request).await.unwrap();
        assert_eq!(started.elapsed(), Duration::ZERO);
        assert_eq!(reply.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(state.large.available_permits(), 2);
        let body = to_bytes(reply.into_body(), SMALL_BODY).await.unwrap();
        let reply: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(
            reply,
            json!({"schema_version":1,"error":{
                "code":"overloaded","operation":"http","cause":"body_pool_full",
                "retryability":"retryable","effect":"not_applied"
            }})
        );
        let logs = std::fs::read_to_string(log).unwrap();
        assert!(!logs.contains("private-"), "{logs}");
        assert!(!String::from_utf8_lossy(&body).contains("private-"));
        assert_eq!(logs.lines().count(), 1, "{logs}");
        let event: Value = serde_json::from_str(logs.trim_end()).unwrap();
        let fields = &event["fields"];
        assert_eq!(fields["message"], "operation_failed");
        assert!(Uuid::parse_str(fields["correlation_id"].as_str().unwrap()).is_ok());
        for field in ["code", "operation", "cause", "retryability", "effect"] {
            assert_eq!(fields[field], reply["error"][field]);
        }
        let db = Connection::open(vault).unwrap();
        assert_eq!(
            db.query_row("SELECT count(*) FROM jobs", [], |row| row.get::<_, u64>(0))
                .unwrap(),
            0
        );
    }

    struct ReceiptPeer {
        url: String,
        client: reqwest::Client,
        state: Arc<Http<SqliteStore>>,
        server: tokio::task::JoinHandle<std::io::Result<()>>,
        _vault: tempfile::TempDir,
    }

    impl ReceiptPeer {
        async fn start(write_deadline: Duration) -> Self {
            let temp = tempfile::tempdir().unwrap();
            let path = temp.path().join("vault");
            let (store, _) = SqliteStore::open(
                &path,
                VaultName::new("work".into()).unwrap(),
                luggage_ollama::model(),
            )
            .unwrap();
            Connection::open(path).unwrap().execute_batch("
            INSERT INTO jobs(id, request_id, accepted_at_unix_ms) VALUES ('large', 'large', 0);
            WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<2048)
            INSERT INTO sources(key, type) SELECT printf('%01000d', i), 'markdown' FROM n;
            INSERT INTO revisions(source_id, hash, recorded_at_unix_ms) SELECT id, zeroblob(32), 0 FROM sources;
            INSERT INTO originals(revision_id, head, start, original) SELECT id, x'', 0, x'' FROM revisions;
            INSERT INTO job_revisions(job_id, source_id, revision_id) SELECT 'large', source_id, id FROM revisions;
        ").unwrap();

            let tools = Tools::new(
                Arc::new(store),
                std::sync::Weak::new(),
                luggage_contracts::NoWorkflowStart,
            );
            let token = "stalled-receipt-test";
            let state = http(
                Credentials {
                    main: Sha256::digest(token).into(),
                    paths: None,
                },
                &tools,
                CancellationToken::new(),
                None,
                BODY_DEADLINE,
            );
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("http://{}/mcp", listener.local_addr().unwrap());
            let server = tokio::spawn(
                axum::serve(
                    egress::TimedListener(listener, write_deadline),
                    router(state.clone()),
                )
                .into_future(),
            );
            let client = reqwest::Client::builder().no_proxy().build().unwrap();
            Self {
                url,
                client,
                state,
                server,
                _vault: temp,
            }
        }

        async fn query(&self, id: &str, padding: usize) -> reqwest::Response {
            let mut body = json!({"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"luggage_job","arguments":{"job_id":id}}}).to_string();
            body.extend(std::iter::repeat_n(' ', padding));
            timeout(
                Duration::from_secs(30),
                self.client
                    .post(&self.url)
                    .bearer_auth("stalled-receipt-test")
                    .header("accept", "application/json, text/event-stream")
                    .header("content-type", "application/json")
                    .header("connection", "close")
                    .body(body)
                    .send(),
            )
            .await
            .expect("receipt response headers")
            .unwrap()
        }
    }

    impl Drop for ReceiptPeer {
        fn drop(&mut self) {
            self.server.abort();
        }
    }

    #[tokio::test]
    async fn stalled_receipts_hold_only_their_pool() {
        let peer = ReceiptPeer::start(Duration::from_secs(120)).await;
        // Exercise the last slot with one real stalled receipt.
        let _other_requests = peer
            .state
            .small
            .acquire_many(SMALL_BODY_CAPACITY - 1)
            .await
            .unwrap();
        let stalled = peer.query("large", 0).await;
        assert_eq!(stalled.status(), 200);
        assert_eq!(peer.query("absent", 0).await.status(), 503);
        assert_eq!(peer.query("absent", SMALL_BODY + 1).await.status(), 200);
    }

    #[tokio::test]
    async fn write_deadline_frees_stalled_receipt_permit() {
        let peer = ReceiptPeer::start(Duration::from_secs(2)).await;
        let stalled = peer.query("large", 0).await;
        assert_eq!(stalled.status(), 200);
        let _all = timeout(
            Duration::from_secs(30),
            peer.state.small.acquire_many(SMALL_BODY_CAPACITY),
        )
        .await
        .expect("write deadline did not release stalled receipt")
        .unwrap();
        assert!(stalled.bytes().await.is_err(), "receipt was not cut off");
    }
}
