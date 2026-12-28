mod tokenizer;

use std::time::Duration;

use luggage_application::{EmbedError, Embedder, MAX_INDEX_BATCH};
use luggage_domain::EmbeddingModel;
use luggage_local_http::{HttpError, LocalHttp, Method};
use serde::{Deserialize, Serialize};

const MODEL_NAME: &str = "qwen3-embedding:4b";
const MODEL_DIGEST: &str =
    "sha256:df5bd2e3c74cd8d069d21dc038f1b359fcdc9458fce1c99bd43c9eb1518ff907";
const DOCUMENT_PREFIX: &str = "";
const QUERY_PREFIX: &str =
    "Instruct: Given a search query, retrieve relevant passages that answer the query\nQuery:";
const DIMENSIONS: u32 = 2560;
const CONTEXT: u32 = 32768;
const TAG_DEADLINE: Duration = Duration::from_secs(2);
const EMBED_DEADLINE: Duration = Duration::from_secs(90);
const MAX_TAGS_REPLY: usize = 1024 * 1024;
const MAX_EMBED_REPLY: usize = MAX_INDEX_BATCH * DIMENSIONS as usize * 32 + 4096;

pub fn model() -> EmbeddingModel<'static> {
    EmbeddingModel::new(
        MODEL_NAME,
        MODEL_DIGEST,
        DIMENSIONS,
        DOCUMENT_PREFIX,
        QUERY_PREFIX,
    )
    .expect("valid pinned embedding model")
}

pub struct Ollama(LocalHttp);

impl Ollama {
    /// Construct and drop this adapter outside async contexts.
    pub fn new(url: &str) -> Result<Self, HttpError> {
        LocalHttp::new(url).map(Self)
    }
}

impl Embedder for Ollama {
    fn count_tokens(&self, input: &str) -> Result<usize, EmbedError> {
        tokenizer::count(input)
    }

    fn embed(&self, inputs: &[&str]) -> Result<Vec<Vec<f32>>, EmbedError> {
        if inputs.is_empty() {
            return Ok(Vec::new());
        }
        let overflow = match self.embed_once(inputs) {
            Ok(vectors) => return Ok(vectors),
            Err(CallError::Failure(error)) => return Err(error),
            Err(CallError::Http { overflow }) => overflow,
        };
        // A short probe separates a refused input from an unhealthy model or peer.
        self.embed_once(&["test"]).map_err(CallError::retryable)?;
        if overflow {
            return Err(EmbedError::ContextLimit);
        }
        let mut vectors = Vec::with_capacity(inputs.len());
        for &input in inputs {
            match self.embed_once(&[input]) {
                Ok(mut vector) => {
                    vectors.push(vector.pop().expect("validated singleton embedding"))
                }
                Err(CallError::Http { overflow }) => {
                    return Err(if overflow {
                        EmbedError::ContextLimit
                    } else {
                        EmbedError::InputRefused
                    });
                }
                Err(CallError::Failure(error)) => return Err(error),
            }
        }
        Ok(vectors)
    }
}

impl Ollama {
    fn verify_model(&self) -> Result<(), EmbedError> {
        let reply = self
            .0
            .request(
                Method::GET,
                "/api/tags",
                None,
                None,
                TAG_DEADLINE,
                MAX_TAGS_REPLY,
            )
            .map_err(map_http)?;
        if !reply.success() {
            return Err(EmbedError::Http);
        }
        #[derive(Deserialize)]
        struct Installed<'a> {
            name: &'a str,
            digest: &'a str,
        }
        #[derive(Deserialize)]
        struct Tags<'a> {
            #[serde(borrow)]
            models: Vec<Installed<'a>>,
        }
        let tags: Tags<'_> = decode(&reply.body)?;
        let mut matching = tags.models.iter().filter(|model| model.name == MODEL_NAME);
        let model = matching.next().ok_or(EmbedError::ModelMissing)?;
        if matching.next().is_some() {
            return Err(EmbedError::ReplyInvalid);
        }
        let digest = model.digest.strip_prefix("sha256:").unwrap_or(model.digest);
        if Some(digest) != MODEL_DIGEST.strip_prefix("sha256:") {
            return Err(EmbedError::ModelDigest);
        }
        Ok(())
    }

    fn embed_once(&self, inputs: &[&str]) -> Result<Vec<Vec<f32>>, CallError> {
        #[derive(Serialize)]
        struct Options {
            num_ctx: u32,
        }
        #[derive(Serialize)]
        struct Request<'a> {
            model: &'static str,
            input: &'a [&'a str],
            truncate: bool,
            options: Options,
        }
        let body = serde_json::to_vec(&Request {
            model: MODEL_NAME,
            input: inputs,
            truncate: false,
            options: Options { num_ctx: CONTEXT },
        })
        .expect("embedding request is serializable");
        self.verify_model()?;
        let reply = self
            .0
            .request(
                Method::POST,
                "/api/embed",
                None,
                Some(body),
                EMBED_DEADLINE,
                MAX_EMBED_REPLY,
            )
            .map_err(map_http)?;
        if !reply.success() {
            if !(400..600).contains(&reply.status) {
                return Err(EmbedError::Http.into());
            }
            #[derive(Deserialize)]
            struct Refusal<'a> {
                error: &'a str,
            }
            let refusal = decode::<Refusal<'_>>(&reply.body)?;
            return Err(CallError::Http {
                overflow: matches!(reply.status, 400 | 413)
                    && refusal.error == "the input length exceeds the context length",
            });
        }
        #[derive(Deserialize)]
        struct Embedded {
            embeddings: Vec<Vec<f32>>,
        }
        let Embedded { embeddings } = decode(&reply.body)?;
        if embeddings.len() != inputs.len() {
            return Err(EmbedError::VectorCount.into());
        }
        for vector in &embeddings {
            if vector.len() != DIMENSIONS as usize {
                return Err(EmbedError::VectorDimensions.into());
            }
            if vector.iter().any(|value| !value.is_finite()) {
                return Err(EmbedError::VectorNonFinite.into());
            }
        }
        Ok(embeddings)
    }
}

enum CallError {
    Failure(EmbedError),
    Http { overflow: bool },
}

impl From<EmbedError> for CallError {
    fn from(error: EmbedError) -> Self {
        Self::Failure(error)
    }
}

impl CallError {
    fn retryable(self) -> EmbedError {
        match self {
            Self::Failure(error) => error,
            Self::Http { .. } => EmbedError::Http,
        }
    }
}

fn map_http(error: HttpError) -> EmbedError {
    match error {
        HttpError::Connect => EmbedError::Connect,
        HttpError::Timeout => EmbedError::Timeout,
        HttpError::BodyTooLarge => EmbedError::ReplyTooLarge,
        HttpError::BodyTruncated => EmbedError::ReplyTruncated,
        HttpError::Url | HttpError::Client | HttpError::Transport => EmbedError::Transport,
    }
}

fn decode<'a, T: Deserialize<'a>>(body: &'a [u8]) -> Result<T, EmbedError> {
    serde_json::from_slice(body).map_err(|error| {
        if error.is_eof() {
            EmbedError::ReplyTruncated
        } else {
            EmbedError::ReplyInvalid
        }
    })
}
