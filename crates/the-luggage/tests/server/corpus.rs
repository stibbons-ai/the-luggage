use std::{
    collections::BTreeMap,
    thread,
    time::{Duration, Instant},
};

use serde::{Deserialize, de::DeserializeOwned};
use serde_json::json;

use super::support::{Fixture, Server};

const MEMORIES: &str = include_str!("../../../../corpus/retrieval/v1/memories.jsonl");
const QUERIES: &str = include_str!("../../../../corpus/retrieval/v1/queries.jsonl");

#[derive(Deserialize)]
struct Memory<'a> {
    id: &'a str,
    text: String,
}

#[derive(Deserialize)]
struct Query {
    id: String,
    category: String,
    text: String,
    relevant: Vec<String>,
}

fn queries() -> Vec<Query> {
    rows(QUERIES)
}

fn rows<T: DeserializeOwned>(input: &str) -> Vec<T> {
    input
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

fn ingest(server: &Server) -> (BTreeMap<&'static str, String>, Vec<String>) {
    let deadline = Instant::now() + Duration::from_secs(60);
    let memories = MEMORIES
        .lines()
        .map(|line| serde_json::from_str::<Memory>(line).unwrap())
        .map(|memory| (memory.id, memory.text))
        .collect::<BTreeMap<_, _>>();
    let sources: Vec<_> = memories
        .iter()
        .map(|(key, text)| json!({"key": key, "content": text}))
        .collect();
    let jobs = sources
        .chunks(luggage_application::MAX_JOB_SOURCES)
        .enumerate()
        .map(|(batch, sources)| {
            let args = json!({"request_id":format!("corpus-{batch}"), "sources":sources});
            loop {
                let reply = server.tool("luggage_ingest", args.clone());
                let content = &reply["result"]["structuredContent"];
                if let Some(id) = content["job_id"].as_str() {
                    break id.to_owned();
                }
                let error = &content["error"];
                if error["cause"] != "storage_busy" || error["effect"] != "not_applied" {
                    panic!("{reply}");
                }
                thread::sleep(
                    deadline
                        .saturating_duration_since(Instant::now())
                        .min(Duration::from_millis(50)),
                );
                assert!(Instant::now() < deadline, "{reply}");
            }
        })
        .collect();
    (memories, jobs)
}

fn keys(server: &Server, query: &str, mode: &str) -> Vec<String> {
    let reply = server.tool("luggage_search", json!({"query":query,"mode":mode}));
    let data = &reply["result"]["structuredContent"];
    assert_eq!(data["mode"], mode, "{reply}");
    assert!(data["degraded"].is_null(), "{reply}");
    data["hits"]
        .as_array()
        .unwrap()
        .iter()
        .map(|hit| hit["source"]["key"].as_str().unwrap().to_owned())
        .collect()
}

#[test]
fn exact_identifiers_find_all_labeled_memories() {
    let fixture = Fixture::new();
    let server = fixture.start();
    let (memories, jobs) = ingest(&server);
    for id in jobs {
        server.ready(&id);
    }
    let mut count = 0;
    for query in queries()
        .into_iter()
        .filter(|query| query.category == "exact_term")
    {
        let identifier = memories[query.relevant[0].as_str()]
            .split('`')
            .skip(1)
            .step_by(2)
            .find(|identifier| query.text.contains(identifier))
            .unwrap_or_else(|| panic!("{} has no shared identifier", query.id));
        let found = keys(&server, identifier, "lexical");
        assert!(
            query.relevant.iter().all(|id| found.contains(id)),
            "{}: expected {:?}, got {found:?}",
            query.id,
            query.relevant
        );
        count += 1;
    }
    assert_eq!(count, 30);
}

#[test]
#[ignore = "requires isolated Ollama with pinned Qwen and Qdrant 1.21; set both LUGGAGE_TEST_*_URL variables"]
fn hybrid_retrieval_corpus_v1() {
    let peer = |name| {
        let url = std::env::var(name)
            .unwrap_or_else(|_| panic!("{name} must point to an isolated loopback peer"));
        let port = reqwest::Url::parse(&url).unwrap().port().unwrap();
        assert!(!matches!(port, 11434 | 6333));
        url
    };
    let fixture = Fixture::with_peers(
        &peer("LUGGAGE_TEST_OLLAMA_URL"),
        &peer("LUGGAGE_TEST_QDRANT_URL"),
    );
    let server = fixture.start();
    let (_, jobs) = ingest(&server);
    let deadline = Instant::now() + Duration::from_secs(240);
    for job in jobs {
        loop {
            let reply = server.tool("luggage_job", json!({"job_id":job}));
            let status = &reply["result"]["structuredContent"];
            if status["state"] == "succeeded" {
                break;
            }
            assert_eq!(status["semantic"], "pending", "{reply}");
            assert!(
                Instant::now() < deadline,
                "corpus indexing deadline: {reply}"
            );
            thread::sleep(Duration::from_millis(100));
        }
    }
    let mut scores = BTreeMap::<_, [f64; 4]>::new();
    let queries = queries();
    assert_eq!(queries.len(), 120);
    for query in &queries {
        for (index, mode) in ["hybrid", "semantic"].into_iter().enumerate() {
            let found = keys(&server, &query.text, mode);
            let top = &found[..found.len().min(5)];
            let missed: Vec<_> = query
                .relevant
                .iter()
                .filter(|id| !top.contains(id))
                .collect();
            if !missed.is_empty() {
                println!(
                    "{mode} {} {} misses {missed:?}; top 5 {top:?}",
                    query.category, query.id
                );
            }
            let row = scores.entry(query.category.as_str()).or_default();
            row[index * 2] += 1.0 - missed.len() as f64 / query.relevant.len() as f64;
            row[index * 2 + 1] += found
                .iter()
                .position(|id| query.relevant.contains(id))
                .map_or(0.0, |rank| 1.0 / (rank + 1) as f64);
        }
    }
    let mut macro_scores = [0.0; 4];
    let mut failures = Vec::new();
    for (category, threshold) in [
        ("exact_term", 0.95),
        ("paraphrase", 0.95),
        ("de_to_en", 0.70),
        ("en_to_de", 0.85),
    ] {
        let count = queries
            .iter()
            .filter(|query| query.category == category)
            .count();
        assert_eq!(count, 30);
        let [hybrid_recall, hybrid_mrr, semantic_recall, semantic_mrr] =
            scores[category].map(|s| s / count as f64);
        println!(
            "{category}: hybrid R@5 {hybrid_recall:.4}, MRR@10 {hybrid_mrr:.4}; semantic R@5 {semantic_recall:.4}, MRR@10 {semantic_mrr:.4}"
        );
        if hybrid_recall < threshold {
            failures.push(format!(
                "{category} Recall@5 {hybrid_recall:.4} < {threshold}"
            ));
        }
        for (sum, category_score) in
            macro_scores
                .iter_mut()
                .zip([hybrid_recall, hybrid_mrr, semantic_recall, semantic_mrr])
        {
            *sum += category_score / 4.0;
        }
    }
    let [hybrid_recall, hybrid_mrr, semantic_recall, semantic_mrr] = macro_scores;
    println!(
        "macro: hybrid R@5 {hybrid_recall:.4}, MRR@10 {hybrid_mrr:.4}; semantic R@5 {semantic_recall:.4}, MRR@10 {semantic_mrr:.4}"
    );
    if hybrid_mrr + 0.01 < semantic_mrr {
        failures.push(format!(
            "hybrid MRR@10 {hybrid_mrr:.4} is > 0.01 below semantic {semantic_mrr:.4}"
        ));
    }
    assert!(failures.is_empty(), "{}", failures.join("; "));
}
