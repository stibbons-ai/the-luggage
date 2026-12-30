mod reply;
#[cfg(test)]
pub(crate) mod tests;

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

use crate::{config::ClientConfig, search_wire, wire};
use reply::Expected;

const CONNECT_DEADLINE: Duration = Duration::from_secs(2);
const CALL_DEADLINE: Duration = Duration::from_secs(12);
const MAX_JSON_RESPONSE: usize = 320 * 1024 * 1024;

pub fn job(id: &OsStr, json: bool, path: Option<PathBuf>, retry: bool) -> ExitCode {
    let operation = if retry { "retry" } else { "job" };
    let result = id
        .to_str()
        .and_then(|id| JobId::new(id.to_owned()))
        .ok_or_else(|| wire::failure(ErrorCode::InvalidRequest, operation, "invalid_job_id"))
        .and_then(|id| {
            let arguments = if retry {
                json!({"job_id": id.as_str(), "retry_failed": true})
            } else {
                json!({"job_id": id.as_str()})
            };
            request(
                path,
                operation,
                "luggage_job",
                arguments,
                Expected::Job(&id),
            )
        });
    print(result, json, |data| {
        println!(
            "Job {}: {} in {} (lexical: {}; semantic: {})",
            text(data, "job_id"),
            text(data, "state"),
            text(data, "vault"),
            text(data, "lexical"),
            text(data, "semantic")
        );
        println!(
            "Request: {}; accepted at {} ms since Unix epoch",
            text(data, "request_id"),
            data["accepted_at_unix_ms"]
        );
        if let Some(sources) = data["sources"].as_array() {
            for source in sources {
                println!(
                    "  {} ({} bytes, SHA-256 {}; lexical: {}; semantic: {})",
                    text(source, "key"),
                    source["bytes"],
                    text(source, "sha256"),
                    text(source, "lexical"),
                    text(source, "semantic")
                );
            }
        }
    })
}

pub fn search(args: serde_json::Map<String, Value>, json: bool, path: Option<PathBuf>) -> ExitCode {
    let result = if args.contains_key("query") {
        let args = Value::Object(args);
        search_wire::Request::parse(&args).and_then(|search| {
            request(
                path,
                "search",
                "luggage_search",
                args,
                Expected::Search(search.mode, search.limit),
            )
        })
    } else {
        Err(wire::failure(
            ErrorCode::InvalidRequest,
            "search",
            "invalid_search_query",
        ))
    };
    print(result, json, |data| {
        let hits = data["hits"].as_array().expect("validated results");
        println!(
            "{} {} hits in {}",
            hits.len(),
            text(data, "mode"),
            text(data, "vault")
        );
        if let Some(degraded) = data["degraded"].as_object() {
            println!(
                "Degraded: semantic search unavailable ({}; {}); showing lexical results only.",
                degraded["cause"].as_str().expect("validated cause"),
                degraded["retryability"]
                    .as_str()
                    .expect("validated retryability"),
            );
        }
        if data["omitted_hits"] != 0 {
            println!("{} hits omitted by the token budget.", data["omitted_hits"]);
        }
        for hit in hits {
            let source = &hit["source"];
            println!(
                "  {} [{}] section {}: {}",
                text(source, "key"),
                text(source, "sha256"),
                hit["position"],
                text(hit, "heading").escape_debug()
            );
            println!("    {}", text(hit, "excerpt").escape_debug());
        }
    })
}

fn print(
    result: Result<(bool, Value), DomainError>,
    json: bool,
    readable: impl FnOnce(&Value),
) -> ExitCode {
    let (success, data) = match result {
        Ok(result) => result,
        Err(error) => (false, wire::error(&error)),
    };
    if json {
        println!("{data}");
    } else if success {
        readable(&data);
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

fn request(
    path: Option<PathBuf>,
    operation: &'static str,
    tool: &str,
    arguments: Value,
    expected: Expected<'_>,
) -> Result<(bool, Value), DomainError> {
    let config = ClientConfig::load(path, operation)?;
    let body = json!({
        "jsonrpc": "2.0", "id": 1, "method": "tools/call",
        "params": {"name": tool, "arguments": arguments},
    })
    .to_string();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|_| wire::failure(ErrorCode::Internal, operation, "runtime_unavailable"))?;
    let result = runtime.block_on(call(config, operation, body, expected));
    runtime.shutdown_timeout(Duration::ZERO);
    result
}

async fn call(
    config: ClientConfig,
    operation: &'static str,
    body: String,
    expected: Expected<'_>,
) -> Result<(bool, Value), DomainError> {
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
        .map_err(|_| wire::failure(ErrorCode::Internal, operation, "http_client_unavailable"))?;
    let response = client
        .post(config.url)
        .bearer_auth(&config.token)
        .header(header::ACCEPT, "application/json, text/event-stream")
        .header(header::CONTENT_TYPE, "application/json")
        .body(body)
        .send()
        .await
        .map_err(|error| transport_failure(operation, error))?;
    let status = response.status();
    let body = read_body(operation, response, MAX_JSON_RESPONSE).await?;
    reply::decode(&body, status == StatusCode::OK, expected, &config.token)
        .ok_or_else(|| refusal(operation, status))
}

async fn read_body(
    operation: &'static str,
    mut response: reqwest::Response,
    cap: usize,
) -> Result<Vec<u8>, DomainError> {
    let status = response.status();
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(|error| {
        if error.is_timeout() {
            deadline(operation)
        } else {
            refusal(operation, status)
        }
    })? {
        if chunk.len() > cap - body.len() {
            return Err(refusal(operation, status));
        }
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}

fn refusal(operation: &'static str, status: StatusCode) -> DomainError {
    let mut error = if status == StatusCode::SERVICE_UNAVAILABLE {
        DomainError::new(
            ErrorCode::Overloaded,
            if operation == "job" {
                "http"
            } else {
                operation
            },
            "server_unavailable",
            Retryability::Retryable,
            EffectStatus::NotApplied,
        )
    } else if status.is_server_error() {
        unavailable(operation, "mcp_transport_failed")
    } else {
        wire::failure(
            ErrorCode::TransportFailed,
            operation,
            "invalid_server_response",
        )
    };
    if operation == "retry" {
        error.effect = EffectStatus::Unknown;
    }
    error
}

fn transport_failure(operation: &'static str, error: reqwest::Error) -> DomainError {
    if error.is_connect() {
        unavailable(operation, "server_unreachable")
    } else if error.is_timeout() {
        deadline(operation)
    } else {
        let mut failure = unavailable(operation, "mcp_transport_failed");
        if operation == "retry" {
            failure.effect = EffectStatus::Unknown;
        }
        failure
    }
}

fn unavailable(operation: &'static str, cause: &'static str) -> DomainError {
    DomainError::new(
        ErrorCode::TransportFailed,
        operation,
        cause,
        Retryability::Retryable,
        EffectStatus::NotApplied,
    )
}

fn deadline(operation: &'static str) -> DomainError {
    DomainError::new(
        ErrorCode::DeadlineExceeded,
        operation,
        "client_deadline",
        Retryability::Retryable,
        EffectStatus::Unknown,
    )
}
