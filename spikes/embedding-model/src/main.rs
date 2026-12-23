mod corpus;
mod metrics;
mod ollama;
mod probes;

use corpus::{Category, Memory, Query};
use metrics::{Ranker, Score, mean, paired_interval, score};
use ollama::{MODELS, Model, Ollama, Result};
use serde::Serialize;
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    fs::{self, File},
    io::{BufWriter, Write},
    path::Path,
    process::Command,
    time::Instant,
};

const RESULTS: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/results");
const BATCH: usize = 16;
const MEMORIES_PER_LONG_DOCUMENT: usize = 15;
// Cover the 40,960-token default observed on Qwen 4B, without probing Gemma's 262K tag value.
const DEFAULT_PROBE_LIMIT: usize = 40_960 + 16;
const REPEATS: usize = 3;
const LATENCY_QUERIES: usize = 12;

fn output(command: &str, args: &[&str]) -> Result<String> {
    let output = Command::new(command).args(args).output()?;
    if !output.status.success() {
        return Err(format!(
            "{command} {args:?}: {}",
            String::from_utf8_lossy(&output.stderr)
        )
        .into());
    }
    Ok(String::from_utf8(output.stdout)?.trim().to_owned())
}

fn save(name: &str, value: &impl Serialize) -> Result<()> {
    let file = Path::new(RESULTS).join(name);
    let temporary = file.with_extension("tmp");
    {
        let mut writer = BufWriter::new(File::create(&temporary)?);
        serde_json::to_writer_pretty(&mut writer, value)?;
        writer.write_all(b"\n")?;
        writer.flush()?;
    }
    fs::rename(temporary, file)?;
    Ok(())
}

#[derive(Serialize)]
struct QueryResult<'a> {
    id: &'a str,
    category: Category,
    top_10: Vec<&'a str>,
    score: Score,
}

#[derive(Serialize)]
struct Quality<'a> {
    model: &'static str,
    dimensions: usize,
    categories: BTreeMap<Category, Score>,
    macro_average: Score,
    queries: Vec<QueryResult<'a>>,
}

fn collect_vectors(
    client: &Ollama,
    model: Model,
    num_ctx: usize,
    texts: &[String],
) -> Result<Vec<Vec<f32>>> {
    let mut vectors = Vec::with_capacity(texts.len());
    for batch in texts.chunks(BATCH) {
        vectors.extend(client.embed(model, batch, Some(num_ctx))?.embeddings);
    }
    Ok(vectors)
}

fn quality<'a>(
    client: &Ollama,
    model: Model,
    num_ctx: usize,
    memories: &'a [Memory],
    queries: &'a [Query],
    docs: &[String],
    questions: &[String],
) -> Result<Quality<'a>> {
    let doc_vectors = collect_vectors(client, model, num_ctx, docs)?;
    let query_vectors = collect_vectors(client, model, num_ctx, questions)?;
    let dimensions = doc_vectors[0].len();
    if doc_vectors
        .iter()
        .chain(&query_vectors)
        .any(|v| v.len() != dimensions)
    {
        return Err(format!("{}: vector dimension changed between requests", model.tag).into());
    }
    let indices: BTreeMap<_, _> = memories
        .iter()
        .enumerate()
        .map(|(i, m)| (m.id.as_str(), i))
        .collect();
    let ranker = Ranker::new(&doc_vectors);
    let queries: Vec<_> = queries
        .iter()
        .zip(&query_vectors)
        .map(|(query, vector)| {
            let ranks = ranker.rank(vector);
            let relevant: Vec<_> = query
                .relevant
                .iter()
                .map(|id| indices[id.as_str()])
                .collect();
            let top_10 = ranks
                .iter()
                .take(10)
                .map(|&i| memories[i].id.as_str())
                .collect();
            QueryResult {
                id: &query.id,
                category: query.category,
                top_10,
                score: score(&ranks, &relevant),
            }
        })
        .collect();
    let categories: BTreeMap<_, _> = Category::ALL
        .into_iter()
        .map(|category| {
            (
                category,
                mean(
                    queries
                        .iter()
                        .filter(|q| q.category == category)
                        .map(|q| q.score),
                ),
            )
        })
        .collect();
    Ok(Quality {
        model: model.tag,
        dimensions,
        macro_average: mean(categories.values().copied()),
        categories,
        queries,
    })
}

fn intervals(quality: &[Quality<'_>]) -> Vec<Value> {
    let mut pairs = Vec::new();
    for (i, a) in quality.iter().enumerate() {
        for b in &quality[i + 1..] {
            let differences: Vec<Vec<_>> = Category::ALL
                .into_iter()
                .map(|cat| {
                    a.queries
                        .iter()
                        .zip(&b.queries)
                        .filter(|(a, _)| a.category == cat)
                        .map(|(a, b)| a.score.mrr_10 - b.score.mrr_10)
                        .collect()
                })
                .collect();
            pairs.push(json!({
                "left": a.model, "right": b.model, "left_minus_right": a.macro_average.mrr_10 - b.macro_average.mrr_10,
                "interval_95": paired_interval(&differences),
            }));
        }
    }
    pairs
}

#[derive(Serialize)]
struct Timing {
    count: usize,
    seconds: f64,
    ollama_tokens: usize,
    ollama_load_ns: u64,
}

fn timed(client: &Ollama, model: Model, num_ctx: usize, texts: &[String]) -> Result<Timing> {
    let start = Instant::now();
    let response = client.embed(model, texts, Some(num_ctx))?;
    Ok(Timing {
        seconds: start.elapsed().as_secs_f64(),
        count: texts.len(),
        ollama_tokens: response.prompt_eval_count.get(),
        ollama_load_ns: response.load_duration,
    })
}

fn document_throughput(
    client: &Ollama,
    model: Model,
    num_ctx: usize,
    docs: &[String],
    batch_size: usize,
) -> Result<Value> {
    let warmup = timed(client, model, num_ctx, &docs[..batch_size])?;
    let batches = docs
        .chunks(batch_size)
        .map(|batch| timed(client, model, num_ctx, batch))
        .collect::<Result<Vec<_>>>()?;
    let seconds: f64 = batches.iter().map(|b| b.seconds).sum();
    let tokens: usize = batches.iter().map(|b| b.ollama_tokens).sum();
    Ok(json!({
        "warmup": warmup, "batches": batches,
        "texts_per_second": docs.len() as f64 / seconds, "tokens_per_second": tokens as f64 / seconds,
    }))
}

fn throughput(
    client: &Ollama,
    model: Model,
    num_ctx: usize,
    repeat: usize,
    docs: &[String],
    long_docs: &[String],
    questions: &[String],
) -> Result<Value> {
    let before = output("sysctl", &["-n", "vm.loadavg"])?;
    let short = document_throughput(client, model, num_ctx, docs, BATCH)?;
    let long = document_throughput(client, model, num_ctx, long_docs, long_docs.len())?;
    let query_samples = questions
        .iter()
        .step_by(questions.len() / LATENCY_QUERIES)
        .map(|q| timed(client, model, num_ctx, std::slice::from_ref(q)))
        .collect::<Result<Vec<_>>>()?;
    let after = output("sysctl", &["-n", "vm.loadavg"])?;
    Ok(json!({
        "model": model.tag, "repeat": repeat, "load_before": before, "load_after": after,
        "short": short, "long": long, "query_samples": query_samples,
    }))
}

fn main() -> Result<()> {
    let (memories, queries) = corpus::load()?;
    let client = Ollama::new();
    let tags = client.tags()?;
    let tags: Vec<_> = MODELS
        .iter()
        .map(|model| {
            tags.iter()
                .find(|t| t.name == model.tag)
                .ok_or_else(|| format!("{}: model is not pulled", model.tag))
        })
        .collect::<std::result::Result<_, _>>()?;
    let num_ctx: [usize; MODELS.len()] =
        std::array::from_fn(|i| tags[i].details.context_length.min(MODELS[i].card_context));
    let run = json!({
            "started_utc": output("date", &["-u", "+%Y-%m-%dT%H:%M:%SZ"])?,
            "machine": output("sysctl", &["-n", "hw.model"])?,
            "cpu": output("sysctl", &["-n", "machdep.cpu.brand_string"])?,
            "memory_bytes": output("sysctl", &["-n", "hw.memsize"])?.parse::<u64>()?,
            "load_average": output("sysctl", &["-n", "vm.loadavg"])?,
            "ollama": client.version()?, "served_tags": tags,
            "configuration": MODELS.iter().zip(num_ctx).map(|(model, num_ctx)| json!({"model": model, "card_url": model.file_url("README.md"), "num_ctx": num_ctx})).collect::<Vec<_>>(),
            "memories": memories.len(), "queries": queries.len(), "batch_size": BATCH,
            "memories_per_long_document": MEMORIES_PER_LONG_DOCUMENT,
            "throughput_repeats": REPEATS, "query_samples_per_repeat": LATENCY_QUERIES,
            "bootstrap_draws": metrics::BOOTSTRAP_DRAWS, "bootstrap_seed": metrics::BOOTSTRAP_SEED,
            "truncate": false,
    });

    let inputs = MODELS.map(|model| {
        let docs = memories
            .iter()
            .map(|m| format!("{}{}", model.document_prefix, m.text))
            .collect::<Vec<_>>();
        let questions = queries
            .iter()
            .map(|q| format!("{}{}", model.query_prefix, q.text))
            .collect::<Vec<_>>();
        let long_docs = memories
            .chunks(MEMORIES_PER_LONG_DOCUMENT)
            .map(|chunk| {
                let mut text = format!("{}{}", model.document_prefix, chunk[0].text);
                for memory in &chunk[1..] {
                    text.push_str("\n\n");
                    text.push_str(&memory.text);
                }
                text
            })
            .collect::<Vec<_>>();
        (docs, long_docs, questions)
    });

    let mut quality_results = Vec::new();
    for ((model, num_ctx), (docs, _, questions)) in MODELS.into_iter().zip(num_ctx).zip(&inputs) {
        eprintln!("Quality: {}", model.tag);
        quality_results.push(quality(
            &client, model, num_ctx, &memories, &queries, docs, questions,
        )?);
    }
    let paired_bootstrap = intervals(&quality_results);

    let mut timings = Vec::new();
    for round in 0..REPEATS {
        for offset in 0..MODELS.len() {
            let index = (round + offset) % MODELS.len();
            let model = MODELS[index];
            let (docs, long_docs, questions) = &inputs[index];
            eprintln!("Throughput: {} repeat {}", model.tag, round + 1);
            timings.push(throughput(
                &client,
                model,
                num_ctx[index],
                round + 1,
                docs,
                long_docs,
                questions,
            )?);
        }
    }

    let mut token_counts = Vec::new();
    let mut long_document_counts = BTreeMap::new();
    for ((model, num_ctx), (docs, long_docs, questions)) in
        MODELS.into_iter().zip(num_ctx).zip(&inputs)
    {
        let counts = long_docs
            .iter()
            .map(|text| {
                Ok(client
                    .embed(model, std::slice::from_ref(text), Some(num_ctx))?
                    .prompt_eval_count
                    .get())
            })
            .collect::<Result<Vec<_>>>()?;
        long_document_counts.insert(model.tag, counts);
        eprintln!("Tokenizer audit: {}", model.tag);
        token_counts.push(probes::tokenizer_audit(
            &client,
            model,
            num_ctx,
            memories.iter().map(|m| m.id.as_str()).zip(docs),
            queries.iter().map(|q| q.id.as_str()).zip(questions),
        )?);
    }

    let mut contexts = Vec::new();
    for (model, explicit) in MODELS.into_iter().zip(num_ctx) {
        eprintln!("Context: {} server default", model.tag);
        let default = probes::context(&client, model, DEFAULT_PROBE_LIMIT, None)?;
        eprintln!("Context: {} explicit num_ctx={explicit}", model.tag);
        let configured = probes::context(&client, model, explicit + 16, Some(explicit))?;
        let accepted = configured.largest_accepted_tokens;
        contexts.push(
            json!({"model": model.tag, "default": default, "explicit": configured,
            "usable_with_explicit_num_ctx": accepted.min(explicit)}),
        );
    }
    let after = client.tags()?;
    for tag in tags {
        if !after
            .iter()
            .any(|t| t.name == tag.name && t.digest == tag.digest)
        {
            return Err(format!("{}: tag digest changed during the run", tag.name).into());
        }
    }
    fs::create_dir_all(RESULTS)?;
    save("run.json", &run)?;
    save(
        "quality.json",
        &json!({"models": quality_results, "paired_bootstrap": paired_bootstrap}),
    )?;
    save(
        "throughput.json",
        &json!({"repeats": timings, "long_document_tokens_by_input": long_document_counts}),
    )?;
    save("token-counts.json", &token_counts)?;
    save("context.json", &contexts)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::corpus::{Category, Lang, load};
    use regex::Regex;
    use std::collections::{BTreeMap, HashSet};

    #[test]
    fn exact_ranking_counts_every_relevant_memory_and_only_the_first_hit_for_mrr() {
        use super::metrics::{Ranker, score};

        let query = [1., 0.];
        let memories = [
            [1., 0.],
            [3., 1.],
            [0., 1.],
            [-1., 0.],
            [2., 2.],
            [1., 2.],
            [1., 3.],
            [1., 4.],
            [1., 5.],
            [1., 6.],
            [1., 7.],
        ];
        let docs = memories.map(Vec::from);
        let ranks = Ranker::new(&docs).rank(&query);
        assert_eq!(&ranks[..5], &[0, 1, 4, 5, 6]);
        let several = score(&ranks, &[1, 6, 3]);
        assert_eq!(several.recall_1, 0.);
        assert_eq!(several.recall_5, 2. / 3.);
        assert_eq!(several.mrr_10, 0.5);
        assert_eq!(score(&ranks, &[3]).mrr_10, 0.);
        assert_eq!(score(&ranks, &[0]).recall_1, 1.);
    }

    #[test]
    fn paired_interval_weights_constant_category_differences_equally() {
        use super::metrics::paired_interval;

        assert_eq!(paired_interval(&[vec![0.5], vec![0.0; 3]]), [0.25, 0.25]);
    }

    #[test]
    fn paired_interval_spans_zero_for_symmetric_differences() {
        use super::metrics::paired_interval;

        let [lower, upper] = paired_interval(&[vec![-0.5, 0.5]]);
        assert!(lower < 0.0 && upper > 0.0, "[{lower}, {upper}]");
    }

    #[test]
    fn synthetic_corpus_has_judgments_in_each_direction_and_no_contact_data() {
        let (memories, queries) = load().unwrap();
        let by_id: BTreeMap<_, _> = memories.iter().map(|m| (m.id.as_str(), m)).collect();
        assert_eq!(by_id.len(), memories.len(), "duplicate memory ID");
        assert!(memories.len() >= 150);
        let private = Regex::new(
            r"(?ix) [\w.+-]+@[\w.-]+\.[a-z]{2,} | https?://[^\s]+ | (?:^|\W)(?:\d{1,3}\.){3}\d{1,3}(?:$|\W) | (?:^|\s)(?:~/|/(?:Users|home)/|[a-z]:\\Users\\) | (?:^|\W)(?:\+?\d[ ().-]*){8,}\d(?:$|\W)",
        )
        .unwrap();
        for (id, text) in memories
            .iter()
            .map(|m| (&m.id, &m.text))
            .chain(queries.iter().map(|q| (&q.id, &q.text)))
        {
            assert!(!text.trim().is_empty(), "{id}: empty text");
            assert!(!private.is_match(text), "{id}: contact or host data");
        }
        let mut ids = HashSet::new();
        let mut counts = BTreeMap::new();
        for q in &queries {
            assert!(ids.insert(&q.id), "{}: duplicate query ID", q.id);
            let (query_lang, answer_lang) = match q.category {
                Category::ExactTerm | Category::Paraphrase => (q.lang, q.lang),
                Category::DeToEn => (Lang::De, Lang::En),
                Category::EnToDe => (Lang::En, Lang::De),
            };
            assert_eq!(q.lang, query_lang, "{}: wrong query language", q.id);
            assert!(!q.relevant.is_empty(), "{}: no judgments", q.id);
            let mut answers = HashSet::new();
            let mut has_answer_in_language = false;
            for id in &q.relevant {
                assert!(answers.insert(id), "{}: duplicate judgment", q.id);
                let m = by_id
                    .get(id.as_str())
                    .unwrap_or_else(|| panic!("{}: missing memory {id}", q.id));
                has_answer_in_language |= m.lang == answer_lang;
                if query_lang == answer_lang {
                    assert_eq!(m.lang, answer_lang, "{}: wrong answer language", q.id);
                }
                if q.category == Category::ExactTerm {
                    assert!(
                        m.text.split('`').skip(1).step_by(2).any(|term| q
                            .text
                            .split(|c: char| !c.is_ascii_alphanumeric() && !"_-=".contains(c))
                            .any(|word| word == term)),
                        "{}: no shared literal identifier in {id}",
                        q.id
                    );
                }
            }
            assert!(
                has_answer_in_language,
                "{}: no answer in {answer_lang:?}",
                q.id
            );
            if query_lang != answer_lang {
                assert!(
                    memories.iter().any(|m| m.lang == query_lang
                        && m.id[..2] == q.id[..2]
                        && !answers.contains(&m.id)),
                    "{}: no same-language near miss in this topic",
                    q.id
                );
            }
            *counts.entry((q.category, q.lang)).or_insert(0) += 1;
        }
        for cat in [Category::ExactTerm, Category::Paraphrase] {
            assert!(counts[&(cat, Lang::De)] >= 15);
            assert_eq!(counts[&(cat, Lang::De)], counts[&(cat, Lang::En)]);
        }
        assert!(counts[&(Category::DeToEn, Lang::De)] >= 30);
        assert!(counts[&(Category::EnToDe, Lang::En)] >= 30);
    }
}
