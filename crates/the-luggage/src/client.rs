mod reply;

use std::{
    ffi::OsStr,
    net::{Ipv4Addr, Ipv6Addr, SocketAddr},
    path::PathBuf,
    process::ExitCode,
    time::Duration,
};

use luggage_domain::{DomainError, EffectStatus, ErrorCode, JobId, Retryability};
use reqwest::{StatusCode, header};
use serde_json::{Value, json};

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
    let mut response = client
        .post(config.url)
        .bearer_auth(config.token)
        .header(header::ACCEPT, "application/json, text/event-stream")
        .header(header::CONTENT_TYPE, "application/json")
        .body(
            json!({
                "jsonrpc": "2.0", "id": 1, "method": "tools/call",
                "params": {"name": "luggage_job", "arguments": {"job_id": id.as_str()}},
            })
            .to_string(),
        )
        .send()
        .await
        .map_err(transport_failure)?;
    let status = response.status();
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(|error| {
        if error.is_timeout() {
            deadline()
        } else {
            refusal(status)
        }
    })? {
        if chunk.len() > MAX_JSON_RESPONSE - body.len() {
            return Err(refusal(status));
        }
        body.extend_from_slice(&chunk);
    }
    let mut value: Value = serde_json::from_slice(&body).map_err(|_| refusal(status))?;
    if status != StatusCode::OK {
        if value["jsonrpc"] == "2.0" {
            value = value
                .pointer_mut("/error/data")
                .map(Value::take)
                .unwrap_or_default();
        }
        return reply::failure(value, id)
            .map(|value| (false, value))
            .ok_or_else(|| refusal(status));
    }
    if value["jsonrpc"] != "2.0" || value["id"] != 1 {
        return Err(invalid_response());
    }
    match (value.get("result"), value.get("error")) {
        (Some(_), None) => {
            let result = &mut value["result"];
            let success = match result.get("isError") {
                None => true,
                Some(Value::Bool(is_error)) => !is_error,
                _ => return Err(invalid_response()),
            };
            let data = result
                .get_mut("structuredContent")
                .map(Value::take)
                .ok_or_else(invalid_response)?;
            let validated = if success {
                reply::receipt(data, id)
            } else {
                reply::failure(data, id)
            };
            Ok((success, validated.ok_or_else(invalid_response)?))
        }
        (None, Some(_)) => Ok((
            false,
            value
                .pointer_mut("/error/data")
                .map(Value::take)
                .and_then(|data| reply::failure(data, id))
                .ok_or_else(invalid_response)?,
        )),
        _ => Err(invalid_response()),
    }
}

fn refusal(status: StatusCode) -> DomainError {
    if status == StatusCode::SERVICE_UNAVAILABLE {
        DomainError::new(
            ErrorCode::Overloaded,
            "http",
            "server_unavailable",
            Retryability::Retryable,
            EffectStatus::NotApplied,
        )
    } else if status.is_server_error() {
        unavailable("mcp_transport_failed")
    } else {
        invalid_response()
    }
}

fn transport_failure(error: reqwest::Error) -> DomainError {
    if error.is_timeout() {
        deadline()
    } else if error.is_connect() {
        unavailable("server_unreachable")
    } else {
        unavailable("mcp_transport_failed")
    }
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
