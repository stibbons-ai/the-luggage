use std::time::{Duration, Instant};

use luggage_application::{PointId, PointPayload, VectorError, VectorMatch, VectorSearch};
use luggage_domain::{ContentHash, SourceKey};
use luggage_local_http::Method;
use serde::Deserialize;
use serde_json::{Value, json};

use crate::{DEADLINE, MAX_REPLY, Qdrant, decode, map_http};

impl Qdrant {
    pub(super) fn search_page(
        &self,
        query: VectorSearch<'_>,
        deadline: Instant,
    ) -> Result<Vec<VectorMatch>, VectorError> {
        let remaining = || -> Result<Duration, VectorError> {
            deadline
                .checked_duration_since(Instant::now())
                .filter(|time| !time.is_zero())
                .map(|time| time.min(DEADLINE))
                .ok_or(VectorError::DeadlineElapsed)
        };
        let collection = self
            .http
            .request(
                Method::GET,
                &self.collection,
                None,
                None,
                remaining()?,
                MAX_REPLY,
            )
            .map_err(map_http)?;
        if collection.status == 404 {
            return Err(VectorError::CollectionMissing);
        }
        self.check_collection(collection)?;

        // shortcut: the hash list shares Qdrant's default 32 MiB request limit; change scope representation before vaults exceed it.
        let hashes = query
            .revision_hashes
            .iter()
            .map(|hash| Value::String(hash.to_string()))
            .collect();
        let mut revision = json!({"key":"revision_hash", "match":{}});
        revision["match"]["any"] = Value::Array(hashes);
        let mut must = vec![revision];
        if let Some(source) = query.source {
            must.push(exact("source_key", source.as_str()));
        }
        let mut must_not = query
            .excluded_memories
            .iter()
            .map(|payload| {
                json!({"must":[
                    exact("source_key", payload.key.as_str()),
                    exact("revision_hash", payload.hash.to_string()),
                    exact("position", payload.position),
                ]})
            })
            .collect::<Vec<_>>();
        if !query.excluded_points.is_empty() {
            must_not.push(json!({"has_id": query.excluded_points.iter().map(ToString::to_string).collect::<Vec<_>>()}));
        }
        let mut request = json!({
            "query":query.vector,
            "params":{"exact":query.exact},
            "filter":{},
            "limit":VectorSearch::PAGE_SIZE,
            "with_payload":["source_key","revision_hash","position","start","end"],
            "with_vector":false,
        });
        request["filter"]["must"] = Value::Array(must);
        request["filter"]["must_not"] = Value::Array(must_not);
        let body = serde_json::to_vec(&request).map_err(|_| VectorError::Transport)?;
        let reply = self
            .http
            .request(
                Method::POST,
                &format!("{}/query", self.points),
                None,
                Some(body),
                remaining()?,
                MAX_REPLY,
            )
            .map_err(map_http)?;
        if reply.status == 404 {
            return Err(VectorError::CollectionMissing);
        }
        if reply.status == 504 {
            return Err(VectorError::Timeout);
        }
        let page: Page = decode(reply)?;
        if page.points.len() > VectorSearch::PAGE_SIZE {
            return Err(VectorError::ReplyInvalid);
        }
        let matches = page
            .points
            .into_iter()
            .map(|point| {
                let id = PointId::parse(&point.id).ok_or(VectorError::ReplyInvalid)?;
                Ok(VectorMatch {
                    id,
                    payload: parse_payload(point.payload),
                })
            })
            .collect();
        remaining().map_err(|_| VectorError::Timeout)?;
        matches
    }
}

fn exact(key: &str, value: impl serde::Serialize) -> Value {
    json!({"key": key, "match":{"value":value}})
}

#[derive(Deserialize)]
struct Page {
    points: Vec<ScoredPoint>,
}

#[derive(Deserialize)]
struct ScoredPoint {
    id: String,
    #[serde(default)]
    payload: Value,
}

fn parse_payload(payload: Value) -> Option<PointPayload> {
    #[derive(Deserialize)]
    struct Payload {
        source_key: String,
        revision_hash: String,
        position: u64,
        start: usize,
        end: usize,
    }
    let payload: Payload = serde_json::from_value(payload).ok()?;
    Some(PointPayload {
        key: SourceKey::new(payload.source_key)?,
        hash: ContentHash::parse(&payload.revision_hash)?,
        position: payload.position,
        start: payload.start,
        end: payload.end,
    })
}
