use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{error::Error, num::NonZeroUsize, time::Duration};

pub type Result<T, E = Box<dyn Error + Send + Sync>> = std::result::Result<T, E>;
const ORIGIN: &str = "http://localhost:11434";
const QWEN_QUERY: &str =
    "Instruct: Given a search query, retrieve relevant passages that answer the query\nQuery:";

#[derive(Clone, Copy, Serialize)]
pub struct Model {
    pub tag: &'static str,
    pub repo: &'static str,
    pub revision: &'static str,
    pub license: &'static str,
    pub card_context: usize,
    pub query_prefix: &'static str,
    pub document_prefix: &'static str,
}

pub const MODELS: [Model; 4] = [
    Model {
        tag: "embeddinggemma-2:latest",
        repo: "google/embeddinggemma-2",
        revision: "f9972ac22e696a105c482202646979e33e4b5a1e",
        license: "Apache-2.0",
        card_context: 8192,
        query_prefix: "task: search result | query: ",
        document_prefix: "title: none | text: ",
    },
    Model {
        tag: "bge-m3:latest",
        repo: "BAAI/bge-m3",
        revision: "5617a9f61b028005a4858fdac845db406aefb181",
        license: "MIT",
        card_context: 8192,
        query_prefix: "",
        document_prefix: "",
    },
    Model {
        tag: "qwen3-embedding:0.6b",
        repo: "Qwen/Qwen3-Embedding-0.6B",
        revision: "97b0c614be4d77ee51c0cef4e5f07c00f9eb65b3",
        license: "Apache-2.0",
        card_context: 32768,
        query_prefix: QWEN_QUERY,
        document_prefix: "",
    },
    Model {
        tag: "qwen3-embedding:4b",
        repo: "Qwen/Qwen3-Embedding-4B",
        revision: "5cf2132abc99cad020ac570b19d031efec650f2b",
        license: "Apache-2.0",
        card_context: 32768,
        query_prefix: QWEN_QUERY,
        document_prefix: "",
    },
];

impl Model {
    pub fn file_url(self, file: &str) -> String {
        format!(
            "https://huggingface.co/{}/resolve/{}/{file}",
            self.repo, self.revision
        )
    }
}

#[derive(Debug)]
pub struct HttpFailure {
    status: u16,
    message: String,
}

impl std::fmt::Display for HttpFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Ollama HTTP {}: {}", self.status, self.message)
    }
}
impl Error for HttpFailure {}

impl HttpFailure {
    pub fn is_context_overflow(&self) -> bool {
        matches!(self.status, 400 | 413)
            && self
                .message
                .to_ascii_lowercase()
                .contains("exceeds the context length")
    }
}

#[derive(Deserialize, Serialize)]
pub struct Tag {
    pub name: String,
    pub digest: String,
    pub details: Details,
}

#[derive(Deserialize, Serialize)]
pub struct Details {
    pub format: String,
    pub quantization_level: String,
    pub runner: String,
    pub context_length: usize,
}

fn selected_tags(response: Value) -> Result<Vec<Tag>> {
    let Value::Array(models) = response
        .as_object()
        .and_then(|object| object.get("models"))
        .ok_or("missing Ollama tag list")?
    else {
        return Err("invalid Ollama tag list".into());
    };
    models
        .iter()
        .filter(|tag| MODELS.iter().any(|model| tag["name"] == model.tag))
        .map(|tag| Ok(Tag::deserialize(tag)?))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::{Embed, HttpFailure, MODELS, json, selected_tags};

    #[test]
    fn only_explicit_context_errors_count_as_overflow() {
        for (status, message, expected) in [
            (
                400,
                r#"{"error":"the input length exceeds the context length"}"#,
                true,
            ),
            (
                413,
                r#"{"error":"the input length (8193 tokens) exceeds the context length (8192)"}"#,
                true,
            ),
            (413, r#"{"error":"request body too large"}"#, false),
        ] {
            let error = HttpFailure {
                status,
                message: message.to_owned(),
            };
            assert_eq!(error.is_context_overflow(), expected, "{error}");
        }
    }

    #[test]
    fn embedding_response_requires_a_positive_token_count() {
        let missing = json!({"embeddings": [[1.0]]});
        let zero = json!({"embeddings": [[1.0]], "prompt_eval_count": 0});
        let valid = json!({"embeddings": [[1.0]], "prompt_eval_count": 1});
        assert!(
            serde_json::from_value::<Embed>(missing)
                .unwrap_err()
                .to_string()
                .contains("missing field `prompt_eval_count`")
        );
        assert!(
            serde_json::from_value::<Embed>(zero)
                .unwrap_err()
                .to_string()
                .contains("nonzero usize")
        );
        assert_eq!(
            serde_json::from_value::<Embed>(valid)
                .unwrap()
                .prompt_eval_count
                .get(),
            1
        );
    }

    #[test]
    fn unrelated_installed_models_need_not_report_embedding_context() {
        let response = json!({"models": [
            {"name": "text-only:latest", "details": {}},
            {"name": MODELS[0].tag, "digest": "fixture",
                "details": {"format": "safetensors", "quantization_level": "nvfp4",
                    "runner": "mlx", "context_length": 8192}}
        ]});
        let tags = selected_tags(response).unwrap();
        assert_eq!(tags.len(), 1);
        assert_eq!(tags[0].name, MODELS[0].tag);
        assert_eq!(tags[0].details.context_length, 8192);
    }
}

#[derive(Debug, Deserialize)]
pub struct Embed {
    pub embeddings: Vec<Vec<f32>>,
    pub prompt_eval_count: NonZeroUsize,
    #[serde(default)]
    pub load_duration: u64,
}

pub struct Ollama(ureq::Agent);

impl Ollama {
    pub fn new() -> Self {
        Self(
            ureq::Agent::config_builder()
                .http_status_as_error(false)
                .timeout_global(Some(Duration::from_secs(240)))
                .build()
                .into(),
        )
    }

    pub fn version(&self) -> Result<Value> {
        let mut response = self.0.get(format!("{ORIGIN}/api/version")).call()?;
        Ok(response.body_mut().read_json()?)
    }

    pub fn tags(&self) -> Result<Vec<Tag>> {
        let mut response = self.0.get(format!("{ORIGIN}/api/tags")).call()?;
        selected_tags(response.body_mut().read_json()?)
    }

    pub fn embed(&self, model: Model, texts: &[String], num_ctx: Option<usize>) -> Result<Embed> {
        let mut request = json!({"model": model.tag, "input": texts, "truncate": false});
        if let Some(num_ctx) = num_ctx {
            request["options"] = json!({"num_ctx": num_ctx});
        }
        let mut response = self
            .0
            .post(format!("{ORIGIN}/api/embed"))
            .send_json(request)?;
        if !response.status().is_success() {
            let status = response.status().as_u16();
            let message = response.body_mut().read_to_string()?;
            return Err(Box::new(HttpFailure { status, message }));
        }
        let result: Embed = response.body_mut().read_json()?;
        let Some(first) = result.embeddings.first() else {
            return Err(format!("{}: no embeddings returned", model.tag).into());
        };
        if result.embeddings.len() != texts.len()
            || result.embeddings.iter().any(|v| {
                v.len() != first.len()
                    || v.iter().any(|x| !x.is_finite())
                    || !v.iter().any(|&x| x != 0.)
            })
        {
            return Err(format!(
                "{}: missing, inconsistent, non-finite or zero embeddings",
                model.tag
            )
            .into());
        }
        Ok(result)
    }
}
