use std::time::Instant;

use luggage_application::{Embedder, SearchOutcome};
use luggage_domain::{
    DomainError, EffectStatus, ErrorCode, Retryability, SearchBudget, SearchFilters, SearchLimit,
    SearchMode, SearchQuery, SourceKey, SourceType,
};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{Value, json};

use crate::wire;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Arguments {
    query: String,
    #[serde(default, deserialize_with = "supplied")]
    mode: Option<String>,
    #[serde(default, deserialize_with = "supplied")]
    limit: Option<usize>,
    #[serde(default, deserialize_with = "supplied")]
    max_tokens: Option<usize>,
    #[serde(default, deserialize_with = "supplied")]
    source: Option<String>,
    #[serde(default, deserialize_with = "supplied")]
    source_type: Option<String>,
    #[serde(default, deserialize_with = "supplied")]
    recorded_from_unix_ms: Option<i64>,
    #[serde(default, deserialize_with = "supplied")]
    recorded_until_unix_ms: Option<i64>,
}

fn supplied<'de, D: Deserializer<'de>, T: Deserialize<'de>>(d: D) -> Result<Option<T>, D::Error> {
    T::deserialize(d).map(Some)
}

fn invalid(cause: &'static str) -> DomainError {
    wire::failure(ErrorCode::InvalidRequest, "search", cause)
}

pub(crate) struct Request {
    pub query: SearchQuery,
    pub mode: SearchMode,
    pub limit: SearchLimit,
    pub budget: SearchBudget,
    pub filters: SearchFilters,
}

impl Request {
    pub fn parse<'de>(
        arguments: impl Deserializer<'de, Error = serde_json::Error>,
    ) -> Result<Self, DomainError> {
        let args =
            Arguments::deserialize(arguments).map_err(|_| invalid("invalid_tool_arguments"))?;
        let query = SearchQuery::new(args.query).ok_or_else(|| invalid("invalid_search_query"))?;
        let mode = match args.mode {
            Some(mode) => {
                SearchMode::parse(&mode).ok_or_else(|| invalid("invalid_tool_arguments"))?
            }
            None => SearchMode::default(),
        };
        let limit = match args.limit {
            Some(limit) => {
                SearchLimit::new(limit).ok_or_else(|| invalid("invalid_search_limit"))?
            }
            None => SearchLimit::default(),
        };
        let budget = match args.max_tokens {
            Some(tokens) => {
                SearchBudget::new(tokens).ok_or_else(|| invalid("invalid_search_budget"))?
            }
            None => SearchBudget::default(),
        };
        let source = match args.source {
            Some(key) => Some(SourceKey::new(key).ok_or_else(|| invalid("invalid_source_key"))?),
            None => None,
        };
        let source_type = match args.source_type {
            Some(kind) => {
                Some(SourceType::parse(&kind).ok_or_else(|| invalid("invalid_source_type"))?)
            }
            None => None,
        };
        let filters = SearchFilters::new(
            source,
            source_type,
            args.recorded_from_unix_ms,
            args.recorded_until_unix_ms,
        )?;
        Ok(Self {
            query,
            mode,
            limit,
            budget,
            filters,
        })
    }
}

pub fn schema() -> Value {
    json!({
        "type": "object", "required": ["query"], "additionalProperties": false,
        "properties": {
            "query": {"type": "string", "minLength": 1, "maxLength": SearchQuery::MAX_BYTES},
            "mode": {"type": "string", "default": SearchMode::default().as_str(),
                "enum": [SearchMode::Hybrid.as_str(), SearchMode::Lexical.as_str(), SearchMode::Semantic.as_str()]},
            "limit": {"type": "integer", "minimum": SearchLimit::MIN, "maximum": SearchLimit::MAX,
                "default": SearchLimit::default().get()},
            "max_tokens": {"type": "integer", "minimum": SearchBudget::MIN, "maximum": SearchBudget::MAX,
                "default": SearchBudget::default().get()},
            "source": {"type": "string", "minLength": 1, "maxLength": SourceKey::MAX_BYTES},
            "source_type": {"type": "string", "enum": [SourceType::Markdown.as_str(), SourceType::Session.as_str()]},
            "recorded_from_unix_ms": {"type": "integer", "minimum": 0, "maximum": i64::MAX},
            "recorded_until_unix_ms": {"type": "integer", "minimum": 1, "maximum": i64::MAX},
        },
    })
}

#[derive(Deserialize, Serialize)]
pub(crate) struct Reply {
    pub schema_version: u32,
    pub vault: String,
    pub mode: String,
    #[serde(deserialize_with = "Deserialize::deserialize")]
    pub degraded: Option<Degradation>,
    pub hits: Vec<Hit>,
    pub omitted_hits: usize,
}

#[derive(Deserialize, Serialize)]
pub(crate) struct Degradation {
    pub code: String,
    pub cause: String,
    pub retryability: String,
}

#[derive(Deserialize, Serialize)]
pub(crate) struct Hit {
    pub source: Provenance,
    pub recorded_at_unix_ms: i64,
    #[serde(deserialize_with = "Deserialize::deserialize")]
    pub heading: Option<String>,
    pub position: u64,
    pub excerpt: String,
    pub match_methods: Vec<String>,
}

#[derive(Deserialize, Serialize)]
pub(crate) struct Provenance {
    pub key: String,
    pub sha256: String,
    #[serde(rename = "type")]
    pub kind: String,
}

pub(crate) fn render(
    outcome: SearchOutcome,
    budget: SearchBudget,
    embedder: &dyn Embedder,
    deadline: Instant,
) -> Result<Value, DomainError> {
    let total = outcome.hits.len();
    let mut reply = json!({
        "schema_version": 1, "vault": outcome.vault.as_str(), "mode": outcome.mode.as_str(),
        "degraded": outcome.degraded.as_ref().map(|error| json!({
            "code": error.code.as_str(), "cause": error.cause, "retryability": error.retryability.as_str(),
        })),
        "hits": [], "omitted_hits": 0,
    });
    let fits = |reply: &Value| -> Result<bool, DomainError> {
        check_deadline(deadline)?;
        // The MCP SDK uses this same compact JSON for its text copy of the object.
        let text = reply.to_string();
        if text.len() > luggage_ollama::MAX_TOKENIZER_INPUT_BYTES {
            return Ok(false);
        }
        let tokens = embedder.count_tokens(&text).map_err(|error| {
            let mut error = DomainError::from(error);
            error.operation = "search";
            error
        })?;
        check_deadline(deadline)?;
        Ok(tokens <= budget.get())
    };
    for hit in outcome.hits {
        let methods: Vec<_> = hit
            .match_methods
            .into_iter()
            .map(|method| method.as_str())
            .collect();
        hits(&mut reply).push(json!({
            "source": {"key": hit.key.as_str(), "sha256": hit.hash.to_string(), "type": hit.source_type.as_str()},
            "recorded_at_unix_ms": hit.recorded_at_unix_ms, "heading": hit.heading,
            "position": hit.position, "excerpt": hit.excerpt, "match_methods": methods,
        }));
    }
    if fits(&reply)? {
        return Ok(reply);
    }

    // Move the untested tail aside without rebuilding hits. Only return a counted prefix.
    let mut tail = Vec::with_capacity(total);
    let mut probe = |n| {
        let prefix = hits(&mut reply);
        while prefix.len() > n {
            tail.push(prefix.pop().unwrap());
        }
        while prefix.len() < n {
            prefix.push(tail.pop().unwrap());
        }
        reply["omitted_hits"] = json!(total - n);
        fits(&reply)
    };
    if total == 0 || !probe(0)? {
        return Err(wire::failure(
            ErrorCode::Internal,
            "search",
            "search_envelope_exceeds_budget",
        ));
    }
    let (mut low, mut high) = (0, total);
    while high - low > 1 {
        let mid = low.midpoint(high);
        if probe(mid)? {
            low = mid;
        } else {
            high = mid;
        }
    }
    hits(&mut reply).truncate(low);
    reply["omitted_hits"] = json!(total - low);
    Ok(reply)
}

fn hits(reply: &mut Value) -> &mut Vec<Value> {
    reply["hits"]
        .as_array_mut()
        .expect("reply has a hits array")
}

fn check_deadline(deadline: Instant) -> Result<(), DomainError> {
    if Instant::now() >= deadline {
        return Err(DomainError::new(
            ErrorCode::DeadlineExceeded,
            "search",
            "operation_deadline",
            Retryability::Retryable,
            EffectStatus::NotApplied,
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    use luggage_application::EmbedError;
    use luggage_domain::{ContentHash, MatchMethod, SearchHit, VaultName};

    struct Counter(Result<usize, EmbedError>);

    impl Embedder for Counter {
        fn count_tokens(&self, input: &str) -> Result<usize, EmbedError> {
            assert!(input.len() <= 65_536, "oversized JSON reached the adapter");
            self.0
        }

        fn embed(&self, _: &[&str]) -> Result<Vec<Vec<f32>>, EmbedError> {
            unreachable!("budgeting does not embed");
        }

        fn embed_query(&self, _: &str, _: Instant) -> Result<Vec<f32>, EmbedError> {
            unreachable!("budgeting does not embed");
        }
    }

    fn long_reply() -> SearchOutcome {
        SearchOutcome {
            vault: VaultName::new("work".into()).unwrap(),
            mode: SearchMode::Lexical,
            degraded: None,
            hits: (0..50)
                .map(|position| SearchHit {
                    key: SourceKey::new("\"".repeat(1024)).unwrap(),
                    hash: ContentHash::new([1; 32]),
                    source_type: SourceType::Markdown,
                    recorded_at_unix_ms: 0,
                    heading: Some("\u{1}".repeat(512)),
                    position,
                    excerpt: "\u{2}".repeat(512),
                    match_methods: vec![MatchMethod::Lexical],
                })
                .collect(),
        }
    }

    #[test]
    fn oversized_candidates_stop_before_the_tokenizer_guard() {
        let reply = render(
            long_reply(),
            SearchBudget::default(),
            &Counter(Ok(1)),
            Instant::now() + Duration::from_secs(2),
        )
        .unwrap();
        let hits = reply["hits"].as_array().unwrap().len();
        assert_eq!(hits, 7);
        assert_eq!(reply["omitted_hits"], 43);
    }

    #[test]
    fn counter_errors_never_return_an_uncounted_reply() {
        let mut reply = long_reply();
        reply.hits.clear();
        let error = render(
            reply,
            SearchBudget::default(),
            &Counter(Err(EmbedError::Tokenizer)),
            Instant::now() + Duration::from_secs(2),
        )
        .unwrap_err();
        assert_eq!(
            (error.operation, error.cause),
            ("search", "embedding_tokenizer")
        );
    }

    #[test]
    fn empty_envelope_must_fit_the_budget() {
        let mut reply = long_reply();
        reply.hits.clear();
        assert_eq!(
            render(
                reply,
                SearchBudget::new(512).unwrap(),
                &Counter(Ok(513)),
                Instant::now() + Duration::from_secs(2),
            )
            .unwrap_err()
            .cause,
            "search_envelope_exceeds_budget"
        );
    }

    #[test]
    fn nonmonotone_counts_return_a_counted_prefix_in_at_most_eight_calls() {
        use std::cell::RefCell;

        struct Script(RefCell<Vec<String>>);
        impl Embedder for Script {
            fn count_tokens(&self, input: &str) -> Result<usize, EmbedError> {
                self.0.borrow_mut().push(input.into());
                let json: Value = serde_json::from_str(input).unwrap();
                Ok(cost(json["hits"].as_array().unwrap().len()))
            }
            fn embed(&self, _: &[&str]) -> Result<Vec<Vec<f32>>, EmbedError> {
                unreachable!()
            }
            fn embed_query(&self, _: &str, _: Instant) -> Result<Vec<f32>, EmbedError> {
                unreachable!()
            }
        }

        fn cost(n: usize) -> usize {
            if n < 37 && n != 1 || n == 43 {
                512
            } else {
                513
            }
        }

        let mut outcome = long_reply();
        for hit in &mut outcome.hits {
            hit.key = SourceKey::new("source".into()).unwrap();
            hit.heading = None;
            hit.excerpt = "text".into();
        }
        let counter = Script(RefCell::default());
        let reply = render(
            outcome,
            SearchBudget::new(512).unwrap(),
            &counter,
            Instant::now() + Duration::from_secs(2),
        )
        .unwrap();
        let n = reply["hits"].as_array().unwrap().len();
        assert!(n > 1, "stopped at the first unfit prefix");
        assert!(cost(n) <= 512);
        assert_eq!(reply["omitted_hits"], 50 - n);
        let counted = counter.0.into_inner();
        assert!(counted.contains(&reply.to_string()));
        assert!(counted.len() <= 8);
    }
}
