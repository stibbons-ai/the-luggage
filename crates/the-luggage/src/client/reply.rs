use std::collections::BTreeSet;

use luggage_domain::{
    AcceptedJob, ContentHash, EffectStatus, ErrorCode, JobId, LexicalState, MatchMethod, RequestId,
    Retryability, SearchHit, SearchLimit, SearchMode, SemanticState, SourceKey, SourceReceipt,
    SourceType, VaultName,
};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{Value, json, value::RawValue};

use crate::{search_wire, wire};

// Keep payloads raw until their typed decoder can reject duplicate members.
#[derive(Deserialize)]
struct Envelope<'a> {
    #[serde(borrow, default, deserialize_with = "present")]
    jsonrpc: Option<&'a RawValue>,
    #[serde(borrow)]
    id: Option<&'a RawValue>,
    #[serde(borrow, default, deserialize_with = "present")]
    result: Option<&'a RawValue>,
    #[serde(borrow, default, deserialize_with = "present")]
    error: Option<&'a RawValue>,
}

// A JSON null is a present member, not the same as a missing member.
fn present<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<&'de RawValue>, D::Error> {
    <&RawValue>::deserialize(deserializer).map(Some)
}

#[derive(Deserialize)]
struct ToolResult<'a> {
    #[serde(rename = "isError", default)]
    is_error: bool,
    #[serde(rename = "structuredContent", borrow)]
    data: &'a RawValue,
}

#[derive(Deserialize)]
struct RpcError<'a> {
    #[serde(borrow)]
    data: &'a RawValue,
}

// Ignore extra fields, but reject unknown states and error codes.
#[derive(Deserialize)]
struct Receipt {
    schema_version: u32,
    job_id: String,
    request_id: String,
    vault: String,
    state: String,
    lexical: String,
    semantic: String,
    accepted_at_unix_ms: i64,
    sources: Vec<Source>,
}

#[derive(Deserialize)]
struct Source {
    key: String,
    sha256: String,
    bytes: u64,
    lexical: String,
    semantic: String,
}

#[derive(Deserialize)]
struct Failure {
    schema_version: u32,
    error: FailureBody,
}

#[derive(Deserialize, Serialize)]
struct FailureBody {
    code: String,
    operation: String,
    cause: String,
    retryability: String,
    effect: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    request_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    job_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    source_index: Option<u8>,
}

#[derive(Clone, Copy)]
pub(super) enum Expected<'a> {
    Job(&'a JobId),
    Search(SearchMode, SearchLimit),
}

/// Rebuilds a reply from validated peer fields.
pub(super) fn decode(
    body: &[u8],
    http_ok: bool,
    expected: Expected<'_>,
    token: &str,
) -> Option<(bool, Value)> {
    let envelope: Envelope = object(body)?;
    let (success, payload) = if let Some(version) = envelope.jsonrpc {
        if serde_json::from_str::<String>(version.get()).ok()? != "2.0" || envelope.id?.get() != "1"
        {
            return None;
        }
        match (envelope.result, envelope.error) {
            (Some(result), None) => {
                let result: ToolResult = object(result.get().as_bytes())?;
                if !http_ok && !result.is_error {
                    return None;
                }
                (!result.is_error, result.data.get().as_bytes())
            }
            (None, Some(error)) => {
                let error: RpcError = object(error.get().as_bytes())?;
                (false, error.data.get().as_bytes())
            }
            _ => return None,
        }
    } else if !http_ok {
        (false, body)
    } else {
        return None;
    };
    let value = match (success, expected) {
        (true, Expected::Job(id)) => receipt(object(payload)?, id, token)?,
        (true, Expected::Search(mode, limit)) => search(object(payload)?, mode, limit, token)?,
        (false, Expected::Job(id)) => failure(object(payload)?, Some(id), token)?,
        (false, Expected::Search(..)) => failure(object(payload)?, None, token)?,
    };
    Some((success, value))
}

fn object<'a, T: Deserialize<'a>>(body: &'a [u8]) -> Option<T> {
    if !body.trim_ascii_start().starts_with(b"{") {
        return None;
    }
    serde_json::from_slice(body).ok()
}

fn receipt(receipt: Receipt, id: &JobId, token: &str) -> Option<Value> {
    if receipt.schema_version != 1
        || receipt.job_id != id.as_str()
        || receipt.sources.is_empty()
        || receipt.request_id.contains(token)
        || receipt.vault.contains(token)
        || receipt.accepted_at_unix_ms.to_string() == token
    {
        return None;
    }
    let token_bytes = token.parse::<u64>().ok().filter(|n| n.to_string() == token);
    let sources = receipt
        .sources
        .into_iter()
        .map(|source| {
            if source.key.contains(token)
                || source.sha256.contains(token)
                || token_bytes == Some(source.bytes)
            {
                return None;
            }
            let lexical = LexicalState::parse(&source.lexical)?;
            let semantic = SemanticState::parse(&source.semantic)?;
            if !semantic.valid_for(lexical) {
                return None;
            }
            Some(SourceReceipt {
                key: SourceKey::new(source.key)?,
                hash: ContentHash::parse(&source.sha256)?,
                bytes: source.bytes,
                lexical,
                semantic,
            })
        })
        .collect::<Option<Vec<_>>>()?;
    let mut keys = BTreeSet::new();
    if sources.iter().any(|source| !keys.insert(&source.key)) {
        return None;
    }
    let job = AcceptedJob {
        job_id: id.clone(),
        request_id: RequestId::new(receipt.request_id)?,
        vault: VaultName::new(receipt.vault)?,
        accepted_at_unix_ms: receipt.accepted_at_unix_ms,
        sources,
    };
    (receipt.lexical == job.lexical().as_str()
        && receipt.semantic == job.semantic().as_str()
        && receipt.state == job.state().as_str())
    .then(|| wire::receipt(&job))
}

fn search(
    reply: search_wire::Reply,
    mode: SearchMode,
    limit: SearchLimit,
    token: &str,
) -> Option<Value> {
    let token_number = token.parse::<u64>().ok().filter(|n| n.to_string() == token);
    if reply.schema_version != 1
        || reply.mode != mode.as_str()
        || reply.hits.len().checked_add(reply.omitted_hits)? > limit.get()
        || reply.vault.contains(token)
        || token_number.is_some_and(|n| usize::try_from(n).ok() == Some(reply.omitted_hits))
    {
        return None;
    }
    VaultName::new(reply.vault.clone())?;
    if let Some(degraded) = &reply.degraded
        && (mode != SearchMode::Hybrid
            || degraded.code != ErrorCode::SemanticSearchUnavailable.as_str()
            || !identifier(&degraded.cause)
            || degraded.cause.contains(token)
            || Retryability::parse(&degraded.retryability).is_none())
    {
        return None;
    }
    let mut keys = BTreeSet::new();
    for hit in &reply.hits {
        let lexical_only = mode == SearchMode::Lexical || reply.degraded.is_some();
        let mut matched = (false, false);
        for method in &hit.match_methods {
            match MatchMethod::parse(method)? {
                MatchMethod::Lexical if mode != SearchMode::Semantic && !matched.0 => {
                    matched.0 = true;
                }
                MatchMethod::Semantic if !lexical_only && !matched.1 => matched.1 = true,
                _ => return None,
            }
        }
        if matched == (false, false)
            || hit.recorded_at_unix_ms < 0
            || token_number == Some(hit.position)
            || token_number == Some(hit.recorded_at_unix_ms as u64)
            || hit.source.key.contains(token)
            || hit.source.sha256.contains(token)
            || hit.excerpt.is_empty()
            || hit.excerpt.len() > SearchHit::MAX_EXCERPT_BYTES
            || hit
                .heading
                .as_ref()
                .is_some_and(|heading| heading.len() > SearchHit::MAX_HEADING_BYTES)
            || !keys.insert((&hit.source.key, &hit.source.sha256, hit.position))
        {
            return None;
        }
        SourceKey::new(hit.source.key.clone())?;
        ContentHash::parse(&hit.source.sha256)?;
        SourceType::parse(&hit.source.kind)?;
    }
    serde_json::to_value(reply).ok()
}

fn failure(
    Failure {
        schema_version,
        error,
    }: Failure,
    id: Option<&JobId>,
    token: &str,
) -> Option<Value> {
    let valid = schema_version == 1
        && ErrorCode::parse(&error.code).is_some()
        && Retryability::parse(&error.retryability).is_some()
        && EffectStatus::parse(&error.effect).is_some()
        && identifier(&error.operation)
        && identifier(&error.cause)
        && !error.operation.contains(token)
        && !error.cause.contains(token)
        && error
            .job_id
            .as_deref()
            .is_none_or(|job| id.is_some_and(|id| job == id.as_str()))
        && error.request_id.as_ref().is_none_or(|request| {
            !request.contains(token) && RequestId::new(request.clone()).is_some()
        });
    valid.then(|| json!({"schema_version": 1, "error": error}))
}

fn identifier(value: &str) -> bool {
    (1..=64).contains(&value.len())
        && value
            .bytes()
            .all(|byte| matches!(byte, b'a'..=b'z' | b'0'..=b'9' | b'_'))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn search_distinguishes_session_parts_at_the_same_position() {
        let hit = json!({
            "source":{"key":"omp:notes","sha256":"ab".repeat(32),"type":"session"},
            "heading":null,"position":0,"recorded_at_unix_ms":34,"excerpt":"passage",
            "match_methods":["lexical"]
        });
        let decode_hits = |other: Value| {
            let frame = json!({"jsonrpc":"2.0","id":1,"result":{
                "isError":false,"structuredContent":{
                    "schema_version":1,"vault":"work","mode":"lexical",
                    "degraded":null,"hits":[hit,other],"omitted_hits":0
                }
            }});
            decode(
                frame.to_string().as_bytes(),
                true,
                Expected::Search(SearchMode::Lexical, SearchLimit::default()),
                "secret",
            )
        };
        let mut next = hit.clone();
        next["source"]["sha256"] = json!("cd".repeat(32));
        assert!(decode_hits(next).unwrap().0);
        assert!(decode_hits(hit.clone()).is_none());
    }

    #[test]
    fn search_tokens_matching_protocol_constants_are_not_echoes() {
        let expected = |mode| Expected::Search(mode, SearchLimit::default());
        let degraded = json!({"code":"semantic_search_unavailable","cause":"embedding_connect","retryability":"retryable"});
        let hit = json!({
            "source":{"key":"notes","sha256":"ab".repeat(32),"type":"markdown"},
            "heading":"title","position":2,"recorded_at_unix_ms":34,"excerpt":"passage",
            "match_methods":["lexical"]
        });
        let success = json!({"schema_version":1,"vault":"work","mode":"hybrid",
            "degraded":degraded,"hits":[hit],"omitted_hits":0});
        let error = json!({"schema_version":1,"error":{
            "code":"semantic_search_unavailable","cause":"embedding_connect","retryability":"retryable",
            "effect":"not_applied","operation":"search","request_id":"request"
        }});
        let unwrap = |reply: &Value, mode, token, failed| {
            let frame = json!({"jsonrpc":"2.0","id":1,"result":{
                "isError":failed,"structuredContent":reply
            }});
            decode(frame.to_string().as_bytes(), true, expected(mode), token)
        };
        for token in [
            "lexical",
            "hybrid",
            "1",
            "markdown",
            "retryable",
            "semantic_search_unavailable",
            "itl",
            "ass",
        ] {
            assert!(
                unwrap(&success, SearchMode::Hybrid, token, false)
                    .unwrap()
                    .0,
                "{token}"
            );
            assert!(
                !unwrap(&error, SearchMode::Semantic, token, true).unwrap().0,
                "{token}"
            );
        }
        for (path, token) in [
            ("/vault", "or"),
            ("/degraded/cause", "connect"),
            ("/hits/0/source/key", "note"),
            ("/hits/0/source/sha256", "abab"),
            ("/hits/0/position", "2"),
            ("/hits/0/recorded_at_unix_ms", "34"),
            ("/omitted_hits", "0"),
        ] {
            assert!(
                unwrap(&success, SearchMode::Hybrid, token, false).is_none(),
                "{path}"
            );
        }
        for token in ["search", "connect", "request"] {
            assert!(
                unwrap(&error, SearchMode::Semantic, token, true).is_none(),
                "{token}"
            );
        }
    }
}
