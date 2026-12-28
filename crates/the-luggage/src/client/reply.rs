use std::collections::BTreeSet;

use luggage_domain::{
    AcceptedJob, ContentHash, EffectStatus, ErrorCode, JobId, LexicalHit, LexicalState, RequestId,
    Retryability, SearchResult, SemanticState, SourceKey, SourceReceipt, VaultName,
};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{Value, json, value::RawValue};

use crate::wire;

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
struct SearchReply {
    schema_version: u32,
    vault: String,
    mode: String,
    hits: Vec<Hit>,
}

#[derive(Deserialize)]
struct Hit {
    source: Provenance,
    #[serde(deserialize_with = "Deserialize::deserialize")]
    heading: Option<String>,
    position: u64,
    excerpt: String,
    match_methods: [String; 1],
}

#[derive(Deserialize)]
struct Provenance {
    key: String,
    sha256: String,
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
}

/// Rebuilds a reply from validated peer fields; `None` selects lexical search.
pub(super) fn decode(
    body: &[u8],
    http_ok: bool,
    id: Option<&JobId>,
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
    let value = match (success, id) {
        (true, Some(id)) => receipt(object(payload)?, id, token)?,
        (true, None) => search(object(payload)?, token)?,
        (false, _) => failure(object(payload)?, id, token)?,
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
                hash: hash(&source.sha256)?,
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

fn search(reply: SearchReply, token: &str) -> Option<Value> {
    if reply.schema_version != 1
        || reply.mode != "lexical"
        || reply.vault.contains(token)
        || reply.hits.len() > SearchResult::MAX_HITS
    {
        return None;
    }
    let mut keys = BTreeSet::new();
    let hits = reply
        .hits
        .into_iter()
        .map(|hit| {
            if hit.source.key.contains(token)
                || hit.source.sha256.contains(token)
                || hit.excerpt.is_empty()
                || hit.excerpt.len() > LexicalHit::MAX_EXCERPT_BYTES
                || hit
                    .heading
                    .as_ref()
                    .is_some_and(|heading| heading.len() > LexicalHit::MAX_HEADING_BYTES)
                || hit.match_methods != ["lexical"]
            {
                return None;
            }
            Some(LexicalHit {
                key: SourceKey::new(hit.source.key)?,
                hash: hash(&hit.source.sha256)?,
                heading: hit.heading,
                position: hit.position,
                excerpt: hit.excerpt,
            })
        })
        .collect::<Option<Vec<_>>>()?;
    if hits
        .iter()
        .any(|hit| !keys.insert((&hit.key, hit.position)))
    {
        return None;
    }
    Some(wire::search(&SearchResult {
        vault: VaultName::new(reply.vault)?,
        hits,
    }))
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

fn hash(text: &str) -> Option<ContentHash> {
    let digit = |byte: u8| match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        _ => None,
    };
    if text.len() != 64 {
        return None;
    }
    let mut bytes = [0; 32];
    for (byte, pair) in bytes.iter_mut().zip(text.as_bytes().as_chunks::<2>().0) {
        *byte = digit(pair[0])? << 4 | digit(pair[1])?;
    }
    Some(ContentHash::new(bytes))
}
