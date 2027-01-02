mod walk;

use std::{
    ffi::{OsStr, OsString},
    io::ErrorKind,
    path::{Path, PathBuf},
    process::ExitCode,
    time::Duration,
};

use luggage_domain::{DomainError, ErrorCode, JobId, RequestId};
use serde_json::{Value, json};
use tokio::time::{Instant, sleep};

use crate::{
    client::{self, Expected, Rpc, text},
    server_path, wire,
};

const PATIENCE: Duration = Duration::from_secs(30);
const PAUSE: Duration = Duration::from_millis(200);

pub(crate) fn command(path: &OsStr, mut args: &[OsString]) -> Option<ExitCode> {
    let (mut dry, mut no_wait, mut json, mut config) = (false, false, false, None);
    while !args.is_empty() {
        match args {
            [flag, rest @ ..] if flag == "--dry-run" && !dry => {
                dry = true;
                args = rest;
            }
            [flag, rest @ ..] if flag == "--no-wait" && !no_wait => {
                no_wait = true;
                args = rest;
            }
            [flag, rest @ ..] if flag == "--json" && !json => {
                json = true;
                args = rest;
            }
            [flag, path, rest @ ..] if flag == "--config" && config.is_none() => {
                config = Some(PathBuf::from(path));
                args = rest;
            }
            _ => return None,
        }
    }
    if dry && no_wait {
        return None;
    }
    let result = client::with_rpc(config, "ingest", async |rpc| {
        run(&rpc, Path::new(path), dry, no_wait).await
    });
    Some(match result {
        Ok((code, data)) if data.get("dry_run").is_some() => {
            let _ = client::print(Ok((true, data)), json, readable);
            ExitCode::from(code)
        }
        Ok((_, data)) => client::print(Ok((false, data)), json, |_| ()),
        Err(error) => client::print(Err(error), json, |_| ()),
    })
}

fn invalid(cause: &'static str) -> DomainError {
    wire::failure(ErrorCode::InvalidRequest, "ingest", cause)
}

fn target(path: &Path) -> Result<(PathBuf, bool), DomainError> {
    let normalized = path.components().collect::<PathBuf>();
    let path = normalized.as_path();
    let missing = |_| invalid("path_unresolvable");
    let metadata = path.symlink_metadata().map_err(missing)?;
    let is_link = metadata.is_symlink();
    let directory = if is_link {
        match path.metadata() {
            Ok(target) => target.is_dir(),
            Err(error) if error.kind() == ErrorKind::NotFound => false,
            Err(error) => return Err(missing(error)),
        }
    } else {
        metadata.is_dir()
    };
    if is_link && !directory {
        // Canonicalize the container, not the link we must exclude.
        let parent = path
            .parent()
            .filter(|path| !path.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        return Ok((
            parent
                .canonicalize()
                .map_err(missing)?
                .join(path.file_name().unwrap()),
            false,
        ));
    }
    Ok((path.canonicalize().map_err(missing)?, directory))
}

async fn run(rpc: &Rpc, path: &Path, dry: bool, no_wait: bool) -> Result<(u8, Value), DomainError> {
    if path.to_str().is_none() {
        return Err(invalid("path_not_utf8"));
    }
    let (target, directory) = target(path)?;
    if target.to_str().is_none() {
        return Err(invalid("path_not_utf8"));
    }
    // Preflight checks a directory so files excluded by selection are never read.
    let preflight = if directory {
        &target
    } else {
        target.parent().unwrap_or(&target)
    };
    let preflight = preflight.to_str().ok_or_else(|| invalid("path_not_utf8"))?;
    let (ok, preflight) = submit(rpc, preflight, true, true, None).await;
    if !ok {
        return Ok((1, preflight));
    }
    let vault = &preflight["vault"];
    let selection = walk::select(&target, directory).await?;
    let mut excluded = selection.excluded;
    let discovered = selection.files.len() + excluded;
    let (mut new, mut modified, mut unchanged) = (0, 0, 0);
    let mut refused = Vec::new();
    let mut jobs = Vec::new();
    let mut stopped = None;
    for path in selection.files {
        let Some(name) = path.to_str() else {
            refused.push(json!({"path":format!("{path:?}"),"error":wire::error(&invalid("path_not_utf8"))["error"]}));
            continue;
        };
        let (ok, mut reply) = submit(rpc, name, dry, false, Some(vault)).await;
        if ok {
            if dry {
                match text(&reply, "change") {
                    "new" => new += 1,
                    "modified" => modified += 1,
                    "unchanged" => unchanged += 1,
                    _ => unreachable!("validated file preview"),
                }
            } else {
                jobs.push(json!({"path":name,"receipt":reply}));
            }
        } else {
            let error = reply["error"].take();
            if error["effect"] == "not_applied"
                && matches!(
                    text(&error, "code"),
                    "invalid_request"
                        | "source_conflict"
                        | "payload_too_large"
                        | "request_conflict"
                )
            {
                if matches!(
                    server_path::kind(&path),
                    Some(luggage_domain::SourceType::Session)
                ) && error["cause"] == "unsupported_session_format"
                {
                    excluded += 1;
                } else {
                    refused.push(json!({"path":name,"error":error}));
                }
            } else {
                stopped = Some(error);
                break;
            }
        }
    }
    let mut summary = json!({
        "schema_version":1,"dry_run":dry,"vault":vault,
        "discovered":discovered,"excluded":excluded,
    });
    let has_refusal = !refused.is_empty();
    summary["refused"] = Value::Array(refused);
    let code = if dry {
        summary["new"] = json!(new);
        summary["modified"] = json!(modified);
        summary["unchanged"] = json!(unchanged);
        u8::from(has_refusal || stopped.is_some())
    } else {
        let submission_failed = stopped.is_some();
        if !no_wait && !submission_failed {
            stopped = observe(rpc, &mut jobs).await;
        }
        let (mut failed, mut succeeded, mut pending) = (has_refusal, false, false);
        for job in &jobs {
            match text(&job["receipt"], "state") {
                "accepted" => pending = true,
                "succeeded" => succeeded = true,
                "failed" => failed = true,
                "partially_succeeded" => (failed, succeeded) = (true, true),
                _ => unreachable!("validated receipt state"),
            }
        }
        let state = match (jobs.is_empty(), pending, succeeded, failed) {
            (true, _, _, _) => "nothing_accepted",
            (_, true, _, _) => "accepted",
            (_, _, true, true) => "partially_succeeded",
            (_, _, true, _) => "succeeded",
            _ => "failed",
        };
        summary["state"] = json!(state);
        let empty = jobs.is_empty();
        summary["jobs"] = Value::Array(jobs);
        if failed || submission_failed || empty {
            1
        } else if pending {
            3
        } else {
            0
        }
    };
    if let Some(error) = stopped {
        summary["error"] = error;
    }
    Ok((code, summary))
}

async fn submit(
    rpc: &Rpc,
    path: &str,
    dry: bool,
    directory: bool,
    vault: Option<&Value>,
) -> (bool, Value) {
    let request_id = RequestId::new(uuid::Uuid::new_v4().to_string()).expect("valid UUID");
    let arguments = json!({"request_id":request_id.as_str(),"path":path,"dry_run":dry});
    let expected = if dry {
        Expected::Preview(&request_id, directory)
    } else {
        Expected::Ingest(&request_id)
    };
    let (mut ok, mut reply) = retry(rpc, "ingest", "luggage_ingest", &arguments, expected).await;
    if ok && vault.is_some_and(|vault| reply["vault"] != *vault) {
        ok = false;
        reply = json!({"schema_version":1,"error":invalid_reply(!dry)});
    }
    if !ok && reply["error"]["request_id"].is_null() {
        reply["error"]["request_id"] = json!(request_id.as_str());
    }
    (ok, reply)
}

async fn observe(rpc: &Rpc, jobs: &mut [Value]) -> Option<Value> {
    loop {
        let mut pending = false;
        for job in &mut *jobs {
            let prior = &mut job["receipt"];
            if prior["state"] != "accepted" {
                continue;
            }
            let id = JobId::new(text(prior, "job_id").to_owned()).expect("validated receipt");
            let args = json!({"job_id":id.as_str()});
            let (ok, mut receipt) =
                retry(rpc, "job", "luggage_job", &args, Expected::Job(&id)).await;
            if !ok {
                return Some(receipt["error"].take());
            }
            if !same_acceptance(prior, &receipt) {
                return Some(invalid_reply(false));
            }
            pending |= receipt["state"] == "accepted";
            *prior = receipt;
        }
        if !pending {
            return None;
        }
        sleep(PAUSE).await;
    }
}

fn same_acceptance(accepted: &Value, observed: &Value) -> bool {
    ["request_id", "vault", "accepted_at_unix_ms"]
        .into_iter()
        .all(|field| accepted[field] == observed[field])
        && observed["sources"].as_array().is_some_and(|sources| {
            let [source] = sources.as_slice() else {
                return false;
            };
            ["key", "sha256", "bytes"]
                .into_iter()
                .all(|field| accepted["sources"][0][field] == source[field])
        })
}

async fn retry(
    rpc: &Rpc,
    operation: &'static str,
    tool: &str,
    args: &Value,
    expected: Expected<'_>,
) -> (bool, Value) {
    let deadline = Instant::now() + PATIENCE;
    let mut effect_unknown = false;
    loop {
        let (ok, mut reply) = rpc
            .request(
                operation,
                tool,
                args,
                expected,
                deadline.saturating_duration_since(Instant::now()),
            )
            .await
            .unwrap_or_else(|error| (false, wire::error(&error)));
        if ok {
            return (true, reply);
        }
        let error = &mut reply["error"];
        let applied = error["effect"] == "applied";
        effect_unknown |= error["effect"] == "unknown";
        if !applied && effect_unknown {
            error["effect"] = json!("unknown");
        }
        if applied || error["retryability"] != "retryable" || Instant::now() + PAUSE >= deadline {
            return (false, reply);
        }
        sleep(PAUSE).await;
        if Instant::now() >= deadline {
            return (false, reply);
        }
    }
}

fn invalid_reply(write: bool) -> Value {
    let mut error = wire::failure(
        ErrorCode::TransportFailed,
        "ingest",
        "invalid_server_response",
    );
    if write {
        error.effect = luggage_domain::EffectStatus::Unknown;
    }
    wire::error(&error)["error"].take()
}

fn readable(summary: &Value) {
    println!(
        "Vault {}: {} discovered, {} excluded",
        text(summary, "vault"),
        summary["discovered"],
        summary["excluded"]
    );
    if summary["dry_run"] == true {
        println!(
            "Dry run: {} new, {} modified, {} unchanged",
            summary["new"], summary["modified"], summary["unchanged"]
        );
    } else {
        println!("Ingestion: {}", text(summary, "state"));
        for job in summary["jobs"].as_array().expect("job list") {
            println!("  {}", text(job, "path").escape_debug());
            client::show_receipt(&job["receipt"]);
        }
    }
    for refusal in summary["refused"].as_array().expect("refusal list") {
        println!("  {}: refused", text(refusal, "path").escape_debug());
        client::show_error(&refusal["error"]);
    }
    if let Some(error) = summary.get("error") {
        client::show_error(error);
    }
}
