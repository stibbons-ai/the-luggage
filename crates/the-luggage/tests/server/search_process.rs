use axum::{
    http::{Method, StatusCode},
    routing::any,
};

use super::*;
use crate::{
    search_cases::Cli,
    support::{assert_attributed, tool_request},
};

const SEARCH_QUERY: &str = "private-needle";
const NO_PEER: &str = "http://127.0.0.1:0";

fn origin(listener: &TcpListener) -> String {
    format!("http://{}", listener.local_addr().unwrap())
}

fn search_reply(server: &Server, mode: &str) -> Value {
    server.tool(
        "luggage_search",
        json!({"query":SEARCH_QUERY,"mode":mode,"source":"private-note"}),
    )["result"]["structuredContent"]
        .clone()
}

fn expect_degraded(reply: &Value, cause: &str) -> Value {
    assert_eq!(reply["mode"], "hybrid", "{reply}");
    assert_eq!(reply["hits"].as_array().unwrap().len(), 1);
    assert_eq!(reply["hits"][0]["match_methods"], json!(["lexical"]));
    assert_eq!(
        reply["degraded"],
        json!({"code":"semantic_search_unavailable","cause":cause,"retryability":"retryable"})
    );
    let mut fields = reply["degraded"].clone();
    fields["operation"] = json!("search");
    fields["effect"] = json!("not_applied");
    fields
}

fn requests(server: &Server, modes: &[&str]) -> Vec<reqwest::blocking::RequestBuilder> {
    modes
        .iter()
        .map(|mode| {
            server
                .request(reqwest::Method::POST, "/mcp")
                .json(&tool_request(
                    "luggage_search",
                    json!({"query":SEARCH_QUERY,"mode":mode,"source":"private-note"}),
                ))
        })
        .collect()
}

fn launch(
    request: reqwest::blocking::RequestBuilder,
) -> thread::JoinHandle<(reqwest::Result<Value>, Duration)> {
    thread::spawn(move || {
        let started = Instant::now();
        let response = request.send().and_then(|response| response.json());
        (response, started.elapsed())
    })
}

#[test]
fn hybrid_combines_meaning_and_lexical_hits_without_writing() {
    let (fixture, embeddings, vectors) = local_pair();
    let (_ollama, _) = ollama(embeddings, None);
    let points = Arc::new(Points::default());
    let _qdrant = qdrant(vectors, points.clone());
    let mut server = fixture.start();
    let text = format!("{SEARCH_QUERY} {}", " varied passage ".repeat(3100));
    let job = submit(
        &server,
        "hybrid",
        &[("both", &text), ("meaning", "A related thought.")],
    );
    succeeded(&server, &job);
    // Finish workflow bookkeeping before observing the vault for search writes.
    server.terminate();
    let server = fixture.start();
    let before = points.saved.lock().unwrap().clone();
    assert!(
        before
            .values()
            .filter(|point| point["source_key"] == "both")
            .count()
            > 1
    );
    let db = Connection::open(&fixture.vault).unwrap();
    let version = || {
        db.pragma_query_value(None, "data_version", |row| row.get::<_, i64>(0))
            .unwrap()
    };
    let initial_version = version();

    let data =
        server.tool("luggage_search", json!({"query":SEARCH_QUERY}))["result"]["structuredContent"]
            .clone();
    assert_eq!(data["mode"], "hybrid", "{data}");
    assert!(data["degraded"].is_null());
    let hits = data["hits"].as_array().unwrap();
    assert_eq!(hits.len(), 2);
    assert_eq!(hits[0]["source"]["key"], "both");
    assert_eq!(hits[0]["match_methods"], json!(["lexical", "semantic"]));
    assert_eq!(hits[1]["source"]["key"], "meaning");
    assert_eq!(hits[1]["match_methods"], json!(["semantic"]));
    assert_eq!(hits[1]["excerpt"], "A related thought.");
    assert!(!data.to_string().contains("private-peer-body"));

    let semantic = server.tool(
        "luggage_search",
        json!({"query":SEARCH_QUERY,"mode":"semantic","source":"meaning"}),
    );
    let hits = semantic["result"]["structuredContent"]["hits"]
        .as_array()
        .unwrap();
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0]["source"]["key"], "meaning");
    assert_eq!(*points.saved.lock().unwrap(), before);
    assert_eq!(version(), initial_version, "search committed a vault write");
}

#[test]
fn search_names_each_peer_failure_and_does_not_create_the_collection() {
    let (fixture, embeddings, vectors) = local_pair();
    let online_ollama = origin(&embeddings);
    let online_vectors = origin(&vectors);
    let (_ollama, _) = ollama(embeddings, None);
    let _qdrant = qdrant(vectors, Arc::new(Points::default()));
    let mut server = fixture.start();
    let id = submit(
        &server,
        "seed",
        &[("private-note", "private-needle private-content")],
    );
    succeeded(&server, &id);
    server.terminate();

    let embeddings = bind("127.0.0.1:0");
    let vectors = bind("127.0.0.1:0");
    let missing = bind("127.0.0.1:0");
    let stalled_ollama = origin(&embeddings);
    let stalled_vectors = origin(&vectors);
    let missing_collection = origin(&missing);
    let (entered, consumed) = mpsc::channel();
    let (_stalled_ollama, _) = ollama(embeddings, Some(entered));
    let _stalled_vectors = Peer::serve(
        vectors,
        Router::new().fallback(|| async { pending::<StatusCode>().await }),
    );
    let (observed, methods) = mpsc::channel();
    let _missing = Peer::serve(
        missing,
        Router::new().fallback(any(move |method: Method| {
            let observed = observed.clone();
            async move {
                observed.send(method).unwrap();
                (StatusCode::NOT_FOUND, "private-peer-body")
            }
        })),
    );
    for (embedding_url, vector_url, cause) in [
        (NO_PEER, online_vectors.as_str(), "embedding_connect"),
        (online_ollama.as_str(), NO_PEER, "vector_connect"),
        (&stalled_ollama, &online_vectors, "embedding_timeout"),
        (&online_ollama, &stalled_vectors, "vector_timeout"),
        (
            &online_ollama,
            &missing_collection,
            "vector_collection_missing",
        ),
    ] {
        fixture.set_peers(embedding_url, vector_url);
        let mut server = fixture.start();
        let replies: Vec<_> = requests(&server, &["hybrid", "semantic"])
            .into_iter()
            .map(launch)
            .collect::<Vec<_>>()
            .into_iter()
            .map(|call| {
                let (reply, elapsed) = call.join().unwrap();
                let reply = reply.unwrap();
                assert!(elapsed < Duration::from_secs(10), "{reply}");
                reply["result"]["structuredContent"].clone()
            })
            .collect();
        let expected = expect_degraded(&replies[0], cause);
        assert_eq!(replies[1]["error"], expected);
        let mut events = vec![expected.clone(), expected.clone()];
        if cause == "vector_collection_missing" {
            let cli = Cli::new(&fixture, &server);
            let semantic = cli.search(
                SEARCH_QUERY,
                &["--mode", "semantic", "--source", "private-note", "--json"],
            );
            assert_eq!(semantic.status.code(), Some(1));
            assert_eq!(
                serde_json::from_slice::<Value>(&semantic.stdout).unwrap(),
                replies[1]
            );
            let hybrid = cli.search(SEARCH_QUERY, &["--source", "private-note"]);
            assert!(hybrid.status.success());
            let text = String::from_utf8(hybrid.stdout).unwrap();
            assert!(text.contains("Degraded:") && text.contains(cause), "{text}");
            println!("degraded example: {}", replies[0]);
            events.extend([expected.clone(), expected]);
        }
        server.terminate();
        assert_attributed(&server.seen, &events);
    }
    assert_eq!(consumed.try_iter().count(), 2);
    assert_eq!(methods.try_iter().collect::<Vec<_>>(), vec![Method::GET; 4]);
}

#[test]
fn minimum_budget_fits_an_empty_degraded_envelope_with_a_maximal_name() {
    use luggage_application::Embedder;

    let (fixture, embeddings, _vectors) = local_pair();
    let config = fixture.path().join("server.toml");
    let vault = "\"\\".repeat(64);
    let text = fs::read_to_string(&config)
        .unwrap()
        .replace("[vaults.work]", &format!("[vaults.'{vault}']"));
    fs::write(&config, text).unwrap();
    let _ollama = Peer::serve(
        embeddings,
        Router::new().route("/api/tags", get(ollama_tags)).route(
            "/api/embed",
            post(|| async { Json(json!({"embeddings":[[0.0]]})) }),
        ),
    );
    let server = fixture.start();
    let original = format!("needle {}", "龘🧑‍🎨⿰ä".repeat(300));
    let source = "\"\\".repeat(512);
    let id = submit(&server, "seed", &[(&source, &original)]);
    server.ready(&id);
    let reply = server.tool("luggage_search", json!({"query":"needle","max_tokens":512}));
    let data = &reply["result"]["structuredContent"];
    assert_eq!(data["vault"], vault, "{reply}");
    assert_eq!(data["degraded"]["cause"], "embedding_vector_dimensions");
    assert_eq!(data["hits"], json!([]));
    assert_eq!(data["omitted_hits"], 1);
    let text = reply["result"]["content"][0]["text"].as_str().unwrap();
    assert_eq!(serde_json::from_str::<Value>(text).unwrap(), *data);
    assert!(
        luggage_ollama::Ollama::new(NO_PEER)
            .unwrap()
            .count_tokens(text)
            .unwrap()
            <= 512
    );
}

#[test]
fn eight_stalled_hybrid_calls_leave_other_operations_live_and_restart_cleanly() {
    let (fixture, embeddings, vectors) = local_pair();
    let online_ollama = origin(&embeddings);
    let online_vectors = origin(&vectors);
    let (_ollama, _) = ollama(embeddings, None);
    let _qdrant = qdrant(vectors, Arc::new(Points::default()));
    let mut server = fixture.start();
    let job = submit(
        &server,
        "seed",
        &[("private-note", "private-needle private-content")],
    );
    succeeded(&server, &job);
    server.terminate();

    let embeddings = bind("127.0.0.1:0");
    fixture.set_peers(&origin(&embeddings), &online_vectors);
    let (entered, observed) = mpsc::channel();
    let (_stalled, _) = ollama(embeddings, Some(entered));
    let mut server = fixture.start();
    let launch_eight = |server: &Server| {
        requests(server, &["hybrid"; 8])
            .into_iter()
            .map(launch)
            .collect::<Vec<_>>()
    };
    let reached = || {
        let limit = Instant::now() + WAIT;
        let mut queries = 0;
        while queries < 8 {
            let (_, inputs) = observed
                .recv_timeout(limit.saturating_duration_since(Instant::now()))
                .unwrap();
            queries += usize::from(inputs[0].starts_with(luggage_ollama::model().query_prefix()));
        }
    };

    let calls = launch_eight(&server);
    reached();
    let start = Instant::now();
    assert_eq!(
        search_reply(&server, "lexical")["hits"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    assert_eq!(status(&server, &job)["state"], "succeeded");
    let extra = submit(
        &server,
        "overlap",
        &[("new-note", "new acceptance while search is stalled")],
    );
    assert!(
        start.elapsed() < Duration::from_secs(4),
        "unrelated requests waited for the peers"
    );
    assert_eq!(server.ready(&extra)["lexical"], "ready");
    let mut expected = Vec::new();
    for call in calls {
        let (reply, elapsed) = call.join().unwrap();
        let reply = reply.unwrap();
        expected.push(expect_degraded(
            &reply["result"]["structuredContent"],
            "embedding_timeout",
        ));
        assert!(elapsed < Duration::from_secs(10), "{reply}");
    }
    for _ in 0..8 {
        server.wait_for_cause("embedding_timeout");
    }
    // During this wave grace expires before any search peer returns.
    let calls = launch_eight(&server);
    reached();
    let start = Instant::now();
    server.terminate();
    assert!(start.elapsed() < Duration::from_secs(6));
    for call in calls {
        let _ = call.join().unwrap();
    }
    assert_attributed(&server.seen, &expected);

    let server = fixture.start();
    let calls = launch_eight(&server);
    reached();
    server.kill_and_logs();
    for call in calls {
        let _ = call.join().unwrap();
    }
    fixture.set_peers(&online_ollama, &online_vectors);
    let server = fixture.start();
    succeeded(&server, &extra);
    let after = search_reply(&server, "hybrid");
    assert!(after["degraded"].is_null(), "{after}");
    assert_eq!(
        after["hits"][0]["match_methods"],
        json!(["lexical", "semantic"])
    );
}
