use luggage_domain::{
    AcceptedJob, ContentHash, DomainError, EffectStatus, ErrorCode, Retryability, SourceKey,
    VaultName,
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use uuid::Uuid;

pub fn receipt(job: &AcceptedJob) -> Value {
    let sources = job.sources.iter().map(|source| json!({
        "key": source.key.as_str(), "sha256": source.hash.to_string(), "bytes": source.bytes,
        "lexical": source.lexical.as_str(),
        "semantic": source.semantic.as_str(),
    })).collect::<Vec<_>>();
    let mut result = json!({
        "schema_version": 1,
        "job_id": job.job_id.as_str(),
        "request_id": job.request_id.as_str(),
        "vault": job.vault.as_str(),
        "state": job.state().as_str(),
        "lexical": job.lexical().as_str(),
        "semantic": job.semantic().as_str(),
        "accepted_at_unix_ms": job.accepted_at_unix_ms,
    });
    result["sources"] = Value::Array(sources);
    result
}

pub fn search(vault: &VaultName, hits: impl Iterator<Item = Value>) -> Value {
    let mut reply = json!({"schema_version": 1, "vault": vault.as_str(), "mode": "lexical"});
    reply["hits"] = Value::Array(hits.collect());
    reply
}

pub fn lexical_hit(
    key: &SourceKey,
    hash: ContentHash,
    heading: Option<&str>,
    position: u64,
    excerpt: &str,
) -> Value {
    json!({
        "source": {"key": key.as_str(), "sha256": hash.to_string()},
        "heading": heading, "position": position, "excerpt": excerpt,
        "match_methods": ["lexical"],
    })
}

pub fn error(error: &DomainError) -> Value {
    let mut body = json!({
        "code": error.code.as_str(),
        "operation": error.operation,
        "cause": error.cause,
        "retryability": error.retryability.as_str(),
        "effect": error.effect.as_str(),
    });
    if let Some(id) = &error.request_id {
        body["request_id"] = json!(id.as_str());
    }
    if let Some(id) = &error.job_id {
        body["job_id"] = json!(id.as_str());
    }
    json!({"schema_version": 1, "error": body})
}

pub fn failure(code: ErrorCode, operation: &'static str, cause: &'static str) -> DomainError {
    DomainError::new(
        code,
        operation,
        cause,
        Retryability::Permanent,
        EffectStatus::NotApplied,
    )
}

pub fn log_failure(correlation: Uuid, error: &DomainError) {
    let fingerprint = |id: &str| ContentHash::new(Sha256::digest(id.as_bytes()).into()).to_string();
    let request_id_sha256 = error.request_id.as_ref().map(|id| fingerprint(id.as_str()));
    let job_id_sha256 = error.job_id.as_ref().map(|id| fingerprint(id.as_str()));
    let revision_id_sha256 = error
        .revision_id
        .map(|id| fingerprint(&id.get().to_string()));
    tracing::warn!(correlation_id = %correlation, code = error.code.as_str(), operation = error.operation,
        cause = error.cause, retryability = error.retryability.as_str(), effect = error.effect.as_str(),
        diagnostic_code = error.diagnostic_code,
        request_id_sha256 = request_id_sha256.as_deref(),
        job_id_sha256 = job_id_sha256.as_deref(),
        revision_id_sha256 = revision_id_sha256.as_deref(), "operation_failed");
}
