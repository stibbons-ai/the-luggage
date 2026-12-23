use crate::ollama::{HttpFailure, Model, Ollama, Result};
use serde::Serialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokenizers::Tokenizer;

const EDGE_CASES: [(&str, &str); 8] = [
    (
        "umlauts",
        "Äußerst süße Grüße aus dem Süden; O\u{308} und Ö.",
    ),
    ("nfc_sentence", "Die Tür ist geöffnet."),
    ("nfd_sentence", "Die Tu\u{308}r ist geo\u{308}ffnet."),
    ("emoji", "Status 👩🏽‍💻 ✅ 🧳 🇩🇪"),
    (
        "code",
        "```rust\nif bytes.len() > LIMIT { return Err(Full); }\n```",
    ),
    ("whitespace", "  eins\t\t zwei\n\n\n  drei \u{a0} vier  "),
    ("whitespace_only", " \t \n \u{a0} "),
    ("empty_prefix", "Raw input: Schlüssel \t✅"),
];

#[derive(Serialize)]
struct TokenCount<'a> {
    kind: &'static str,
    id: &'a str,
    without_special: usize,
    with_special: usize,
    ollama: usize,
}

pub fn tokenizer_audit<'a>(
    client: &Ollama,
    model: Model,
    num_ctx: usize,
    docs: impl Iterator<Item = (&'a str, &'a String)>,
    queries: impl Iterator<Item = (&'a str, &'a String)>,
) -> Result<Value> {
    let url = model.file_url("tokenizer.json");
    let bytes = ureq::get(&url)
        .call()?
        .body_mut()
        .with_config()
        .limit(64 * 1024 * 1024)
        .read_to_vec()?;
    let sha256 = format!("{:x}", Sha256::digest(&bytes));
    let tokenizer = Tokenizer::from_bytes(&bytes)?;
    let edges: Vec<_> = EDGE_CASES
        .iter()
        .map(|(id, text)| {
            let prefix = if id.starts_with("empty_") {
                ""
            } else {
                model.query_prefix
            };
            (*id, format!("{prefix}{text}"))
        })
        .collect();
    let mut counts = Vec::new();
    for (kind, id, text) in docs
        .map(|(id, t)| ("document", id, t))
        .chain(queries.map(|(id, t)| ("query", id, t)))
        .chain(edges.iter().map(|(id, t)| ("edge", *id, t)))
    {
        let ollama = client
            .embed(model, std::slice::from_ref(text), Some(num_ctx))?
            .prompt_eval_count
            .get();
        counts.push(TokenCount {
            kind,
            id,
            ollama,
            without_special: tokenizer.encode(text.as_str(), false)?.len(),
            with_special: tokenizer.encode(text.as_str(), true)?.len(),
        });
    }
    let mismatch_with_special = counts.iter().filter(|x| x.ollama != x.with_special).count();
    let mismatch_without_special = counts
        .iter()
        .filter(|x| x.ollama != x.without_special)
        .count();
    Ok(json!({
        "model": model.tag, "url": url, "revision": model.revision, "sha256": sha256,
        "mismatch_with_special": mismatch_with_special, "mismatch_without_special": mismatch_without_special,
        "edges": EDGE_CASES, "counts": counts,
    }))
}

#[derive(Serialize)]
struct ContextAttempt {
    words: usize,
    ollama_tokens: Option<usize>,
    error: Option<String>,
}

#[derive(Serialize)]
pub struct Context {
    num_ctx: Option<usize>,
    probe_limit: usize,
    pub largest_accepted_tokens: usize,
    first_rejected_words: usize,
    attempts: Vec<ContextAttempt>,
}

pub fn context(
    client: &Ollama,
    model: Model,
    probe_limit: usize,
    num_ctx: Option<usize>,
) -> Result<Context> {
    let mut attempts = Vec::new();
    let (largest_accepted_tokens, first_rejected_words) =
        context_boundary(model, probe_limit, num_ctx, |words| {
            let text = format!(
                "{}apple{}",
                model.document_prefix,
                " apple".repeat(words - 1)
            );
            let (tokens, error) = match client.embed(model, &[text], num_ctx) {
                Ok(response) => (Some(response.prompt_eval_count.get()), None),
                Err(err)
                    if err
                        .downcast_ref::<HttpFailure>()
                        .is_some_and(HttpFailure::is_context_overflow) =>
                {
                    (None, Some(err.to_string()))
                }
                Err(err) => return Err(err),
            };
            attempts.push(ContextAttempt {
                words,
                ollama_tokens: tokens,
                error,
            });
            Ok(tokens)
        })?;
    Ok(Context {
        num_ctx,
        probe_limit,
        largest_accepted_tokens,
        first_rejected_words,
        attempts,
    })
}

fn context_boundary(
    model: Model,
    probe_limit: usize,
    num_ctx: Option<usize>,
    mut probe: impl FnMut(usize) -> Result<Option<usize>>,
) -> Result<(usize, usize)> {
    let base = probe(64)?.ok_or("context rejected calibration input")?;
    let later = probe(128)?.ok_or("context rejected calibration input")?;
    if base < 64 || later != base + 64 {
        return Err(format!(
            "{}: probe isn't one token per repeated word ({base}, {later})",
            model.tag
        )
        .into());
    }
    let overhead = base - 64;
    let ceiling = probe_limit - overhead;
    let mut low = 128;
    let mut high = ceiling + 1;
    let mut largest = later;
    let mut attempt = |words: usize| -> Result<_> {
        let tokens = probe(words)?;
        if let Some(tokens) = tokens {
            if tokens != words + overhead {
                return Err(format!(
                    "{}: context probe count drift, expected {}, got {tokens}",
                    model.tag,
                    words + overhead
                )
                .into());
            }
            largest = tokens;
        }
        Ok(tokens)
    };
    // Try expected boundaries first. Many runners fail immediately beyond one of them.
    for target in [model.card_context, num_ctx.unwrap_or(4096), probe_limit] {
        for words in [
            (target - overhead).min(ceiling),
            (target - overhead + 1).min(ceiling),
        ] {
            if words > low && words < high {
                if attempt(words)?.is_some() {
                    low = words;
                } else {
                    high = words;
                }
            }
        }
    }
    while high - low > 1 {
        let mid = low + (high - low) / 2;
        if attempt(mid)?.is_some() {
            low = mid;
        } else {
            high = mid;
        }
    }
    if high > ceiling {
        return Err(format!(
            "{}: no context refusal through {probe_limit} tokens",
            model.tag
        )
        .into());
    }
    Ok((largest, high))
}

#[cfg(test)]
mod tests {
    use super::context_boundary;
    use crate::ollama::MODELS;

    #[test]
    fn context_boundary_requires_an_adjacent_refusal() {
        let model = MODELS[0];
        let count = |words| Ok(Some(words + 2));
        let error = context_boundary(model, 500, None, count).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("no context refusal through 500 tokens")
        );

        let bounded = |words| Ok((words <= 250).then_some(words + 2));
        assert_eq!(
            context_boundary(model, 500, None, bounded).unwrap(),
            (252, 251)
        );
    }

    #[test]
    fn context_boundary_rejects_calibration_failure_and_count_drift() {
        let model = MODELS[0];
        let invalid = |words| Ok(Some(if words == 128 { 129 } else { words }));
        assert!(
            context_boundary(model, 500, None, invalid)
                .unwrap_err()
                .to_string()
                .contains("isn't one token per repeated word")
        );

        let drifting = |words| Ok(Some(if words > 128 { words + 1 } else { words }));
        assert!(
            context_boundary(model, 500, None, drifting)
                .unwrap_err()
                .to_string()
                .contains("context probe count drift")
        );
    }
}
