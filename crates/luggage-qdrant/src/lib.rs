mod search;

use std::{
    sync::{
        Mutex, PoisonError,
        atomic::{AtomicU64, Ordering::SeqCst},
    },
    time::{Duration, Instant},
};

use luggage_application::{
    EffectStatus, MissingPoints, Point, PointId, VaultId, VectorError, VectorMatch,
    VectorReadError, VectorSearch, VectorStore,
};
use luggage_local_http::{HttpError, LocalHttp, Method, Reply};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

const DEADLINE: Duration = Duration::from_secs(3);
const MAX_REPLY: usize = 256 * 1024;

pub struct Qdrant {
    http: LocalHttp,
    collection: String,
    points: String,
    dimensions: u32,
    creating: Mutex<()>,
    losses: AtomicU64,
}

impl Qdrant {
    pub fn new(url: &str, vault: VaultId, dimensions: u32) -> Result<Self, HttpError> {
        let collection = format!("/collections/luggage-{vault}");
        let points = format!("{collection}/points");
        Ok(Self {
            http: LocalHttp::new(url)?,
            collection,
            points,
            dimensions,
            creating: Mutex::new(()),
            losses: AtomicU64::new(0),
        })
    }

    fn ensure_collection(&self) -> Result<EffectStatus, VectorReadError> {
        let mut effect = EffectStatus::NotApplied;
        let mut reply = self.send::<()>(Method::GET, &self.collection, None, None)?;
        if reply.status == 404 {
            let _guard = self.creating.lock().unwrap_or_else(PoisonError::into_inner);
            reply = self.send::<()>(Method::GET, &self.collection, None, None)?;
            if reply.status == 404 {
                // A missing acknowledgement must not hide an observed absence.
                self.losses.fetch_add(1, SeqCst);
                let config = json!({"vectors": {"size": self.dimensions, "distance": "Cosine"}});
                let created = self
                    .send(
                        Method::PUT,
                        &self.collection,
                        Some("timeout=2"),
                        Some(&config),
                    )
                    .map_err(|error| VectorReadError {
                        error,
                        effect: if error == VectorError::Connect {
                            EffectStatus::NotApplied
                        } else {
                            EffectStatus::Unknown
                        },
                    })?;
                let conflict = created.status == 409;
                if !conflict {
                    if !created.success() {
                        return Err(VectorReadError {
                            error: VectorError::Http,
                            effect: EffectStatus::Unknown,
                        });
                    }
                    effect = EffectStatus::Applied;
                }
                // Even another creator's success must match this vault's configuration.
                reply = self
                    .send::<()>(Method::GET, &self.collection, None, None)
                    .map_err(|error| VectorReadError { error, effect })?;
                // A losing creator can see a registered collection before its shard is ready.
                if conflict && matches!(reply.status, 404 | 500) {
                    return Err(VectorReadError {
                        error: VectorError::CollectionCreating,
                        effect,
                    });
                }
            }
        }
        self.check_collection(reply)
            .map_err(|error| VectorReadError { error, effect })?;
        Ok(effect)
    }

    fn check_collection(&self, reply: Reply) -> Result<(), VectorError> {
        let result: Value = decode(reply)?;
        let vectors = result
            .pointer("/config/params/vectors")
            .ok_or(VectorError::ReplyInvalid)?;
        if vectors.get("size").and_then(Value::as_u64) != Some(u64::from(self.dimensions))
            || vectors.get("distance").and_then(Value::as_str) != Some("Cosine")
        {
            return Err(VectorError::CollectionMismatch);
        }
        Ok(())
    }

    fn send<T: Serialize>(
        &self,
        method: Method,
        path: &str,
        query: Option<&str>,
        body: Option<&T>,
    ) -> Result<Reply, VectorError> {
        let body = body
            .map(serde_json::to_vec)
            .transpose()
            .map_err(|_| VectorError::Transport)?;
        self.http
            .request(method, path, query, body, DEADLINE, MAX_REPLY)
            .map_err(map_http)
    }
}

impl VectorStore for Qdrant {
    fn search(
        &self,
        query: VectorSearch<'_>,
        deadline: Instant,
    ) -> Result<Vec<VectorMatch>, VectorError> {
        self.search_page(query, deadline)
    }

    fn missing(&self, ids: &[PointId]) -> Result<MissingPoints, VectorReadError> {
        let effect = self.ensure_collection()?;
        let losses = self.losses.load(SeqCst);
        if ids.is_empty() {
            return Ok(MissingPoints {
                ids: Vec::new(),
                losses,
            });
        }
        let request = json!({
            "ids": ids.iter().map(ToString::to_string).collect::<Vec<_>>(),
            "with_payload": false, "with_vector": false,
        });
        #[derive(Deserialize)]
        struct Found {
            id: String,
        }
        let read_error = |error| VectorReadError { error, effect };
        let found: Vec<Found> = self
            .send(Method::POST, &self.points, None, Some(&request))
            .and_then(decode)
            .map_err(read_error)?;
        let mut missing = ids.to_vec();
        for entry in found {
            let id =
                PointId::parse(&entry.id).ok_or_else(|| read_error(VectorError::ReplyInvalid))?;
            if !missing.contains(&id) {
                return Err(read_error(VectorError::ReplyInvalid));
            }
            missing.retain(|candidate| *candidate != id);
        }
        Ok(MissingPoints {
            ids: missing,
            losses,
        })
    }

    fn upsert(&self, points: &[Point]) -> Result<(), VectorError> {
        #[derive(Serialize)]
        struct Payload<'a> {
            source_key: &'a str,
            revision_hash: String,
            position: u64,
            start: usize,
            end: usize,
        }
        #[derive(Serialize)]
        struct Record<'a> {
            id: String,
            vector: &'a [f32],
            payload: Payload<'a>,
        }
        #[derive(Serialize)]
        struct Upsert<'a> {
            points: Vec<Record<'a>>,
        }
        #[derive(Deserialize)]
        #[serde(rename_all = "snake_case")]
        enum Status {
            Completed,
            Acknowledged,
            WaitTimeout,
        }
        #[derive(Deserialize)]
        struct Update {
            status: Status,
        }
        let body = Upsert {
            points: points
                .iter()
                .map(|point| Record {
                    id: point.id.to_string(),
                    vector: &point.vector,
                    payload: Payload {
                        source_key: point.payload.key.as_str(),
                        revision_hash: point.payload.hash.to_string(),
                        position: point.payload.position,
                        start: point.payload.start,
                        end: point.payload.end,
                    },
                })
                .collect(),
        };
        let reply = self.send(
            Method::PUT,
            &self.points,
            Some("wait=true&timeout=2"),
            Some(&body),
        )?;
        if reply.status == 504 {
            return Err(VectorError::WaitTimeout);
        }
        let update: Update = decode(reply)?;
        match update.status {
            Status::Completed => Ok(()),
            Status::Acknowledged => Err(VectorError::Acknowledged),
            Status::WaitTimeout => Err(VectorError::WaitTimeout),
        }
    }
}

fn map_http(error: HttpError) -> VectorError {
    match error {
        HttpError::Connect => VectorError::Connect,
        HttpError::Timeout => VectorError::Timeout,
        HttpError::BodyTooLarge => VectorError::ReplyTooLarge,
        HttpError::BodyTruncated => VectorError::ReplyTruncated,
        HttpError::Url | HttpError::Client | HttpError::Transport => VectorError::Transport,
    }
}

fn decode<T: serde::de::DeserializeOwned>(reply: Reply) -> Result<T, VectorError> {
    if !reply.success() {
        return Err(VectorError::Http);
    }
    #[derive(Deserialize)]
    struct Envelope<T> {
        status: String,
        result: T,
    }
    let decoded: Envelope<T> = serde_json::from_slice(&reply.body).map_err(|error| {
        if error.is_eof() {
            VectorError::ReplyTruncated
        } else {
            VectorError::ReplyInvalid
        }
    })?;
    if decoded.status != "ok" {
        return Err(VectorError::ReplyInvalid);
    }
    Ok(decoded.result)
}
