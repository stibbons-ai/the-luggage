use std::{
    error::Error,
    ffi::OsStr,
    net::{Ipv4Addr, Ipv6Addr, SocketAddr},
    path::PathBuf,
    process::ExitCode,
    time::Duration,
};

use luggage_domain::{DomainError, EffectStatus, ErrorCode, JobId, Retryability};
use rmcp::{
    ClientLifecycleMode, ClientServiceExt, ServiceError,
    model::CallToolRequestParams,
    service::ClientInitializeError,
    transport::{
        StreamableHttpClientTransport,
        streamable_http_client::{StreamableHttpClientTransportConfig, StreamableHttpError},
    },
};
use serde_json::{Value, json};
use tokio::time::timeout;

use crate::{config::ClientConfig, wire};

const CONNECT_DEADLINE: Duration = Duration::from_secs(2);
const CALL_DEADLINE: Duration = Duration::from_secs(12);
const MAX_JSON_RESPONSE: usize = 320 * 1024 * 1024;

pub fn job(id: &OsStr, json: bool, path: Option<PathBuf>) -> ExitCode {
    let (success, data) = match lookup(id, path) {
        Ok(result) => result,
        Err(error) => (false, wire::error(&error)),
    };
    if json {
        println!("{data}");
    } else if success {
        println!(
            "Job {}: {} in {}",
            text(&data, "job_id"),
            text(&data, "state"),
            text(&data, "vault")
        );
        println!(
            "Request: {}; accepted at {} ms since Unix epoch",
            text(&data, "request_id"),
            data["accepted_at_unix_ms"]
        );
        if let Some(sources) = data["sources"].as_array() {
            for source in sources {
                println!(
                    "  {} ({} bytes, SHA-256 {})",
                    text(source, "key"),
                    source["bytes"],
                    text(source, "sha256")
                );
            }
        }
    } else {
        let error = &data["error"];
        eprintln!(
            "{}: {} ({}, {}, {})",
            text(error, "operation"),
            text(error, "code"),
            text(error, "cause"),
            text(error, "retryability"),
            text(error, "effect")
        );
    }
    if success {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}

fn text<'a>(value: &'a Value, key: &str) -> &'a str {
    value[key].as_str().unwrap_or_default()
}

fn lookup(id: &OsStr, path: Option<PathBuf>) -> Result<(bool, Value), DomainError> {
    let id = id
        .to_str()
        .and_then(|id| JobId::new(id.to_owned()))
        .ok_or_else(|| wire::failure(ErrorCode::InvalidRequest, "job", "invalid_job_id"))?;
    let config = ClientConfig::load(path)?;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|_| wire::failure(ErrorCode::Internal, "job", "runtime_unavailable"))?;
    let result = runtime.block_on(call(config, &id));
    runtime.shutdown_timeout(Duration::ZERO);
    result
}

async fn call(config: ClientConfig, id: &JobId) -> Result<(bool, Value), DomainError> {
    let client = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .resolve_to_addrs(
            "localhost",
            &[
                SocketAddr::from((Ipv4Addr::LOCALHOST, 0)),
                SocketAddr::from((Ipv6Addr::LOCALHOST, 0)),
            ],
        )
        .connect_timeout(CONNECT_DEADLINE)
        .timeout(CALL_DEADLINE)
        .build()
        .map_err(|_| wire::failure(ErrorCode::Internal, "job", "http_client_unavailable"))?;
    let transport = StreamableHttpClientTransport::with_client(
        client,
        StreamableHttpClientTransportConfig::with_uri(config.url.as_str())
            .auth_header(config.token)
            .max_json_response_size(MAX_JSON_RESPONSE)
            .reinit_on_expired_session(false),
    );
    let connection = timeout(
        CONNECT_DEADLINE,
        ().serve_with_lifecycle(transport, ClientLifecycleMode::Initialize),
    )
    .await
    .map_err(|_| deadline())?;
    let connection = match connection {
        Ok(connection) => connection,
        Err(error) if error.auth_challenge().is_some() => return Err(unauthorized()),
        Err(ClientInitializeError::JsonRpcError(error)) => return rejected(error),
        Err(error) => return Err(transport_failure(&error)),
    };
    let args = [("job_id".into(), json!(id.as_str()))]
        .into_iter()
        .collect();
    let result = timeout(
        CALL_DEADLINE,
        connection.call_tool(CallToolRequestParams::new("luggage_job").with_arguments(args)),
    )
    .await
    .map_err(|_| deadline())?;
    let result = match result {
        Ok(result) => result,
        Err(error) if error.auth_challenge().is_some() => return Err(unauthorized()),
        Err(ServiceError::McpError(error)) => return rejected(error),
        Err(ServiceError::Timeout { .. }) => return Err(deadline()),
        Err(error) => return Err(transport_failure(&error)),
    };
    let value = result.structured_content.ok_or_else(invalid_response)?;
    let success = !result.is_error.unwrap_or(false);
    if value["schema_version"] != 1
        || (if success {
            value["state"] != "accepted" || value["job_id"] != id.as_str()
        } else {
            !value["error"].is_object()
        })
    {
        return Err(invalid_response());
    }
    Ok((success, value))
}

fn rejected(error: rmcp::ErrorData) -> Result<(bool, Value), DomainError> {
    match error.data {
        Some(value) if value["schema_version"] == 1 && value["error"].is_object() => {
            Ok((false, value))
        }
        _ => Err(invalid_response()),
    }
}

fn transport_failure(error: &(dyn Error + 'static)) -> DomainError {
    let mut cause = Some(error);
    while let Some(error) = cause {
        let request_error = match error.downcast_ref::<StreamableHttpError<reqwest::Error>>() {
            Some(StreamableHttpError::Client(error)) => Some(error),
            _ => error.downcast_ref::<reqwest::Error>(),
        };
        if let Some(error) = request_error {
            if error.is_timeout() {
                return deadline();
            }
            if error.is_connect() {
                return unavailable("server_unreachable");
            }
        }
        if let Some(error) =
            error.downcast_ref::<rmcp::transport::streamable_http_client::HttpStatusError>()
            && error.status == 503
        {
            return DomainError::new(
                ErrorCode::Overloaded,
                "http",
                "server_unavailable",
                Retryability::Retryable,
                EffectStatus::NotApplied,
            );
        }
        cause = error.source();
    }
    unavailable("mcp_transport_failed")
}

fn unavailable(cause: &'static str) -> DomainError {
    DomainError::new(
        ErrorCode::TransportFailed,
        "job",
        cause,
        Retryability::Retryable,
        EffectStatus::NotApplied,
    )
}

fn deadline() -> DomainError {
    DomainError::new(
        ErrorCode::DeadlineExceeded,
        "job",
        "client_deadline",
        Retryability::Retryable,
        EffectStatus::Unknown,
    )
}

fn invalid_response() -> DomainError {
    wire::failure(ErrorCode::TransportFailed, "job", "invalid_server_response")
}

fn unauthorized() -> DomainError {
    wire::failure(ErrorCode::Unauthorized, "http", "invalid_bearer")
}
