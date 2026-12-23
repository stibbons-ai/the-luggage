use std::{error::Error, future::IntoFuture, io, sync::Arc, time::Duration};

use axum::{
    Json, Router,
    body::{Body, Bytes, to_bytes},
    extract::{Request, State},
    http::{HeaderName, HeaderValue, StatusCode, header},
    response::{IntoResponse, Response},
};
use http_body_util::BodyExt;
use luggage_domain::{DomainError, EffectStatus, ErrorCode, Retryability};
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
use tracing_subscriber::{filter::filter_fn, layer::SubscriberExt, util::SubscriberInitExt};
use uuid::Uuid;

use crate::{
    config::ServerConfig,
    tools::{self, Tools},
    wire,
};

const MAX_BODY: usize = 32 * 1024 * 1024;
const SMALL_BODY: usize = 64 * 1024;
const BODY_DEADLINE: Duration = Duration::from_secs(30);
const SHUTDOWN_DEADLINE: Duration = Duration::from_secs(5);

type Mcp = StreamableHttpService<Tools<SqliteStore>, NeverSessionManager>;

struct Http {
    token: [u8; 32],
    mcp: Mcp,
    small: Semaphore,
    large: Semaphore,
    stop: CancellationToken,
}

pub fn init_logging() {
    tracing_subscriber::registry()
        .with(
            tracing_subscriber::fmt::layer()
                .json()
                .with_writer(io::stderr),
        )
        .with(filter_fn(|metadata| {
            metadata.target().starts_with("luggage::") && *metadata.level() <= tracing::Level::INFO
        }))
        .init();
}

pub fn serve(config: ServerConfig) -> Result<(), DomainError> {
    let (store, created) = SqliteStore::open(&config.vault_path, config.vault)?;
    if created {
        tracing::info!("vault_created");
    }
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .map_err(|_| startup("runtime_unavailable"))?;
    let result = runtime.block_on(run(
        config.listen,
        config.allowed_hosts,
        Sha256::digest(config.token.as_bytes()).into(),
        store,
    ));
    runtime.shutdown_timeout(Duration::ZERO);
    result
}

fn startup(cause: &'static str) -> DomainError {
    wire::failure(ErrorCode::Internal, "serve", cause)
}

async fn run(
    listen: std::net::SocketAddr,
    hosts: Option<Vec<String>>,
    token: [u8; 32],
    store: SqliteStore,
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
    let stop = CancellationToken::new();
    let mut config = StreamableHttpServerConfig::default()
        .with_legacy_session_mode(false)
        .with_json_response(true)
        .with_max_request_body_bytes(MAX_BODY)
        .with_cancellation_token(stop.clone())
        .enforce_origin_validation();
    if let Some(hosts) = hosts {
        config = config.with_allowed_hosts(hosts);
    }
    let tools = Tools::new(store);
    let factory = tools.clone();
    let mcp = StreamableHttpService::new(
        move || Ok(factory.clone()),
        Arc::new(NeverSessionManager::default()),
        config,
    );
    let state = Http {
        token,
        mcp,
        stop: stop.clone(),
        small: Semaphore::new(8),
        large: Semaphore::new(2),
    };
    let app = Router::new().fallback(dispatch).with_state(Arc::new(state));
    let serving = axum::serve(listener, app)
        .with_graceful_shutdown(stop.clone().cancelled_owned())
        .into_future();
    tokio::pin!(serving);
    tracing::info!(listen = %address, "server_ready");
    tokio::select! {
        result = &mut serving => return result.map_err(|_| startup("server_failed")),
        _ = term.recv() => (),
        _ = interrupt.recv() => (),
    }
    stop.cancel();
    match timeout(SHUTDOWN_DEADLINE, async {
        tokio::join!(&mut serving, tools.drain()).0
    })
    .await
    {
        Ok(result) => result.map_err(|_| startup("server_failed")),
        Err(_) => {
            tracing::warn!("shutdown_deadline");
            Ok(())
        }
    }
}

async fn dispatch(State(state): State<Arc<Http>>, mut request: Request) -> Response {
    let correlation = Uuid::new_v4();
    // The fallback is the sole entry point, including unknown paths and methods.
    if !authorized(&request, &state.token) {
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
        return response;
    }
    request.headers_mut().remove(header::AUTHORIZATION);
    if request.uri().path() != "/mcp" {
        return refuse(
            correlation,
            StatusCode::NOT_FOUND,
            ErrorCode::InvalidRequest,
            "unknown_path",
            Retryability::Permanent,
        );
    }
    let length = request
        .headers()
        .get(header::CONTENT_LENGTH)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<usize>().ok());
    let too_large = || {
        refuse(
            correlation,
            StatusCode::PAYLOAD_TOO_LARGE,
            ErrorCode::PayloadTooLarge,
            "body_limit",
            Retryability::Permanent,
        )
    };
    if length.is_some_and(|length| length > MAX_BODY) {
        return too_large();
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
    let Ok(_permit) = pool.try_acquire() else {
        return overloaded("body_pool_full");
    };
    let (mut parts, body) = request.into_parts();
    let body = tokio::select! {
        biased;
        _ = state.stop.cancelled() => return overloaded("server_stopping"),
        result = timeout(BODY_DEADLINE, to_bytes(body, limit)) => match result {
            Ok(Ok(bytes)) => bytes,
            Ok(Err(error)) if error.source().is_some_and(|cause| cause.is::<http_body_util::LengthLimitError>()) => return too_large(),
            Ok(Err(_)) => return refuse(correlation, StatusCode::BAD_REQUEST, ErrorCode::InvalidRequest, "body_unreadable", Retryability::Permanent),
            Err(_) => return refuse(correlation, StatusCode::REQUEST_TIMEOUT, ErrorCode::DeadlineExceeded, "body_deadline", Retryability::Retryable),
        },
    };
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
        return rejected(correlation, parts.status);
    }
    if response.status().is_success() {
        return response.map(Body::new);
    }
    // Do not forward SDK diagnostics: JSON deserialization errors can echo input.
    let status = response.status();
    let mut safe = rejected(correlation, status);
    if let Some(allow) = response.headers().get(header::ALLOW) {
        safe.headers_mut()
            .insert(HeaderName::from_static("allow"), allow.clone());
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
    use rmcp::model::ErrorCode as RpcCode;

    if code == RpcCode::INVALID_PARAMS
        && let Some(id) = id.as_ref()
        && let Ok(request) = serde_json::from_slice::<Value>(&body)
        && request["method"] == "tools/call"
    {
        let operation = tools::operation(request["params"]["name"].as_str().unwrap_or_default());
        let result = tools::failed(
            correlation,
            &tools::invalid(operation, "invalid_tool_arguments"),
        );
        return Json(json!({"jsonrpc": "2.0", "id": id, "result": result})).into_response();
    }
    let error = if code == RpcCode::INTERNAL_ERROR {
        wire::failure(ErrorCode::Internal, "mcp", "mcp_internal_error")
    } else {
        tools::invalid("mcp", "mcp_request_rejected")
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

fn rejected(correlation: Uuid, status: StatusCode) -> Response {
    let code = if status.is_server_error() {
        ErrorCode::Internal
    } else {
        ErrorCode::InvalidRequest
    };
    refuse(
        correlation,
        status,
        code,
        "mcp_request_rejected",
        Retryability::Permanent,
    )
}

fn authorized(request: &Request, expected: &[u8; 32]) -> bool {
    let mut values = request.headers().get_all(header::AUTHORIZATION).iter();
    let Some((scheme, token)) = values
        .next()
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split_once(' '))
    else {
        return false;
    };
    if values.next().is_some()
        || !scheme.eq_ignore_ascii_case("Bearer")
        || token.is_empty()
        || !token.bytes().all(|byte| byte.is_ascii_graphic())
    {
        return false;
    }
    let provided: [u8; 32] = Sha256::digest(token.as_bytes()).into();
    bool::from(expected.ct_eq(&provided))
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
