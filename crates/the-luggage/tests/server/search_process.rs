use axum::{
    http::{Method, StatusCode},
    routing::any,
};
use tokio::io::{AsyncBufReadExt, BufReader};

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

fn disconnecting_peer(path: String) -> (String, Peer, mpsc::Receiver<()>) {
    let listener = bind("127.0.0.1:0");
    let url = origin(&listener);
    let (observed, requests) = mpsc::channel();
    let peer = Peer::run(listener, move |listener| async move {
        loop {
            let (stream, _) = listener.accept().await.unwrap();
            let mut reader = BufReader::new(stream);
            let mut line = String::new();
            reader.read_line(&mut line).await.unwrap();
            let mut fields = line.split_whitespace();
            assert_eq!(fields.next(), Some("GET"), "{line:?}");
            assert_eq!(fields.next(), Some(path.as_str()), "{line:?}");
            loop {
                line.clear();
                assert_ne!(reader.read_line(&mut line).await.unwrap(), 0);
                if line == "\r\n" {
                    break;
                }
            }
            drop(reader);
            observed.send(()).unwrap();
        }
    });
    (url, peer, requests)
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
    let hits = reply["hits"].as_array().unwrap();
    assert!(!hits.is_empty());
    assert!(
        hits.iter()
            .all(|hit| hit["match_methods"] == json!(["lexical"]))
    );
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

    let (vault, _) = luggage_sqlite::SqliteStore::open(
        &fixture.vault,
        luggage_domain::VaultName::new("work".into()).unwrap(),
        luggage_ollama::model(),
    )
    .unwrap();
    let (dropped_ollama, ollama_peer, tags) = disconnecting_peer("/api/tags".into());
    let (dropped_vectors, vector_peer, collections) =
        disconnecting_peer(format!("/collections/luggage-{}", vault.vault_id()));
    drop(vault);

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
        (&dropped_ollama, &online_vectors, "embedding_transport"),
        (&online_ollama, &dropped_vectors, "vector_transport"),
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
        let cli = Cli::new(&fixture, &server);
        let calls = requests(&server, &["hybrid", "semantic"])
            .into_iter()
            .map(launch)
            .collect::<Vec<_>>();
        let replies = thread::scope(|scope| {
            let cli = &cli;
            let cli_calls = ["hybrid", "semantic"].map(|mode| {
                scope.spawn(move || {
                    cli.search(
                        SEARCH_QUERY,
                        &["--mode", mode, "--source", "private-note", "--json"],
                    )
                })
            });
            let replies = calls
                .into_iter()
                .map(|call| {
                    let (reply, elapsed) = call.join().unwrap();
                    let reply = reply.unwrap();
                    assert!(elapsed < Duration::from_secs(10), "{reply}");
                    reply["result"]["structuredContent"].clone()
                })
                .collect::<Vec<_>>();
            for (index, call) in cli_calls.into_iter().enumerate() {
                let output = call.join().unwrap();
                assert_eq!(
                    output.status.code(),
                    Some(index as i32),
                    "{cause}: {output:?}"
                );
                assert!(output.stderr.is_empty());
                assert_eq!(
                    serde_json::from_slice::<Value>(&output.stdout).unwrap(),
                    replies[index]
                );
            }
            replies
        });
        let expected = expect_degraded(&replies[0], cause);
        assert_eq!(replies[1]["error"], expected);
        assert!(!replies[0].to_string().contains("private-peer-body"));
        assert!(!replies[1].to_string().contains("private-"));
        let mut events = vec![expected.clone(); 4];
        if cause == "vector_collection_missing" {
            let hybrid = cli.search(SEARCH_QUERY, &["--source", "private-note"]);
            assert!(hybrid.status.success());
            let text = String::from_utf8(hybrid.stdout).unwrap();
            assert!(text.contains("Degraded:") && text.contains(cause), "{text}");
            events.push(expected);
        }
        server.terminate();
        assert_attributed(&server.seen, &events);
    }
    drop((ollama_peer, vector_peer));
    assert_eq!(tags.into_iter().count(), 4);
    assert_eq!(collections.into_iter().count(), 4);
    assert_eq!(consumed.try_iter().count(), 4);
    assert_eq!(methods.try_iter().collect::<Vec<_>>(), vec![Method::GET; 5]);
}

#[test]
fn search_peer_reply_failures_keep_their_cause_on_mcp_and_cli() {
    use axum::http::Uri;

    let (fixture, embeddings, vectors) = local_pair();
    let (_ollama, _) = ollama(embeddings, None);
    let _qdrant = qdrant(vectors, Arc::new(Points::default()));
    let mut server = fixture.start();
    succeeded(
        &server,
        &submit(&server, "seed", &[("private-note", SEARCH_QUERY)]),
    );
    server.terminate();

    let embeddings = bind("127.0.0.1:0");
    let vectors = bind("127.0.0.1:0");
    fixture.set_peers(&origin(&embeddings), &origin(&vectors));
    let model = luggage_ollama::model();
    let tag = json!({"name":model.name(),"digest":model.digest()});
    let tags = json!({"models":[tag]});
    let embedding = json!({"embeddings":[vector()]});
    let collection = |size, distance| {
        json!({"status":"ok","result":{"config":{"params":{
            "vectors":{"size":size,"distance":distance}
        }}}})
    };
    let config = collection(model.dimensions(), "Cosine");
    type Fault = (&'static str, StatusCode, String);
    let fault = Arc::new(Mutex::new(None::<Fault>));
    let router = |defaults: Vec<(&'static str, Value)>| {
        let fault = fault.clone();
        Router::new().fallback(move |method: Method, uri: Uri| {
            let fault = fault.clone();
            let defaults = defaults.clone();
            async move {
                let route = if uri.path().starts_with("/api/") {
                    uri.path()
                } else if method == Method::GET {
                    "collection"
                } else {
                    assert!(uri.path().ends_with("/points/query"), "{uri}");
                    "query"
                };
                if let Some((_, status, body)) = fault
                    .lock()
                    .unwrap()
                    .as_ref()
                    .filter(|(at, ..)| *at == route)
                {
                    return (*status, body.clone());
                }
                (
                    StatusCode::OK,
                    defaults
                        .iter()
                        .find(|(at, _)| *at == route)
                        .unwrap()
                        .1
                        .to_string(),
                )
            }
        })
    };
    let _embeddings = Peer::serve(
        embeddings,
        router(vec![("/api/tags", tags), ("/api/embed", embedding.clone())]),
    );
    let _vectors = Peer::serve(vectors, router(vec![("collection", config)]));
    let mut server = fixture.start();
    let cli = Cli::new(&fixture, &server);
    let mut events = Vec::new();
    let ok = StatusCode::OK;
    let unavailable = StatusCode::SERVICE_UNAVAILABLE;
    let invalid_point = json!({"id":"private-invalid-id"});
    let valid_point = json!({"id":"00000000-0000-4000-8000-000000000001"});
    let page = |points: Vec<Value>| json!({"status":"ok","result":{"points":points}});
    let marker = || "private-peer-body".to_owned();
    for (route, status, body, cause) in [
        (
            "/api/tags",
            ok,
            json!({"models":[]}).to_string(),
            "embedding_model_missing",
        ),
        (
            "/api/tags",
            ok,
            json!({"models":[tag, tag]}).to_string(),
            "embedding_reply_invalid",
        ),
        (
            "/api/tags",
            ok,
            json!({"models":[{"name":model.name(),"digest":"private-digest"}]}).to_string(),
            "embedding_digest_mismatch",
        ),
        (
            "/api/embed",
            ok,
            json!({"embeddings":[]}).to_string(),
            "embedding_vector_count",
        ),
        (
            "/api/embed",
            ok,
            json!({"embeddings":[[0.0]]}).to_string(),
            "embedding_vector_dimensions",
        ),
        (
            "/api/embed",
            ok,
            format!(
                r#"{{"embeddings":[[1e100,{}]]}}"#,
                vec!["0"; model.dimensions() as usize - 1].join(",")
            ),
            "embedding_vector_non_finite",
        ),
        ("/api/embed", unavailable, marker(), "embedding_http"),
        (
            "/api/embed",
            StatusCode::PAYLOAD_TOO_LARGE,
            marker(),
            "embedding_context_limit",
        ),
        (
            "/api/embed",
            StatusCode::INTERNAL_SERVER_ERROR,
            marker(),
            "embedding_input_refused",
        ),
        (
            "/api/embed",
            ok,
            r#"{"embeddings":[["#.into(),
            "embedding_reply_truncated",
        ),
        (
            "/api/embed",
            ok,
            marker().repeat(100_000),
            "embedding_reply_too_large",
        ),
        (
            "collection",
            ok,
            collection(2, "Cosine").to_string(),
            "vector_collection_mismatch",
        ),
        (
            "collection",
            ok,
            collection(model.dimensions(), "Euclid").to_string(),
            "vector_collection_mismatch",
        ),
        (
            "query",
            StatusCode::NOT_FOUND,
            marker(),
            "vector_collection_missing",
        ),
        (
            "query",
            StatusCode::GATEWAY_TIMEOUT,
            marker(),
            "vector_timeout",
        ),
        ("query", unavailable, marker(), "vector_http"),
        ("query", ok, marker(), "vector_reply_invalid"),
        (
            "query",
            ok,
            r#"{"status":"ok","result":{"points":["#.into(),
            "vector_reply_truncated",
        ),
        (
            "query",
            ok,
            marker().repeat(20_000),
            "vector_reply_too_large",
        ),
        (
            "query",
            ok,
            page(vec![valid_point; 65]).to_string(),
            "vector_reply_invalid",
        ),
        (
            "query",
            ok,
            page(vec![invalid_point]).to_string(),
            "vector_reply_invalid",
        ),
    ] {
        *fault.lock().unwrap() = Some((route, status, body));
        let hybrid = search_reply(&server, "hybrid");
        let expected = expect_degraded(&hybrid, cause);
        let semantic = search_reply(&server, "semantic");
        assert_eq!(semantic["error"], expected, "{route} {cause}");
        assert!(!hybrid.to_string().contains("private-peer-body"));
        assert!(!semantic.to_string().contains("private-"));
        if !events.contains(&expected) {
            for (mode, reply, status) in [("hybrid", hybrid, 0), ("semantic", semantic, 1)] {
                let output = cli.search(
                    SEARCH_QUERY,
                    &["--mode", mode, "--source", "private-note", "--json"],
                );
                assert_eq!(
                    output.status.code(),
                    Some(status),
                    "{cause} {mode}: {output:?}"
                );
                assert!(output.stderr.is_empty());
                assert_eq!(
                    serde_json::from_slice::<Value>(&output.stdout).unwrap(),
                    reply,
                    "{cause} {mode}"
                );
                events.push(expected.clone());
            }
        }
        events.extend([expected.clone(), expected]);
    }
    server.terminate();
    assert_attributed(&server.seen, &events);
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
    let section = format!(
        "# {}\n\n{}{SEARCH_QUERY} {}\n\n",
        "a ".repeat(110),
        "padding ".repeat(55),
        "needle text ".repeat(42)
    );
    let job = submit(&server, "seed", &[("private-note", &section.repeat(50))]);
    succeeded(&server, &job);
    server.terminate();

    let embeddings = bind("127.0.0.1:0");
    fixture.set_peers(&origin(&embeddings), &online_vectors);
    let (entered, observed) = mpsc::channel();
    let (_stalled, _) = ollama(embeddings, Some(entered));
    let mut server = fixture.start();
    let launch_full = |server: &Server| {
        launch(server.request(reqwest::Method::POST, "/mcp").json(&tool_request(
        "luggage_search",
        json!({"query":SEARCH_QUERY,"mode":"hybrid","source":"private-note","limit":50,"max_tokens":16384}),
    )))
    };
    let launch_eight = |server: &Server| (0..8).map(|_| launch_full(server)).collect::<Vec<_>>();
    let full_result = |reply, elapsed: Duration, group| {
        let reply: Value = reply;
        let content = &reply["result"]["structuredContent"];
        assert_eq!(
            content["hits"].as_array().map(Vec::len),
            Some(50),
            "{content}"
        );
        assert_eq!(content["omitted_hits"], 0);
        eprintln!(
            "cold {group}: {:.1} ms after peer deadline",
            (elapsed.as_secs_f64() - 9.) * 1000.
        );
        assert!(elapsed < Duration::from_secs(10), "{content}");
        expect_degraded(content, "embedding_timeout")
    };
    let solo = launch_full(&server);
    observed.recv_timeout(WAIT).unwrap();
    let (reply, elapsed) = solo.join().unwrap();
    let expected = full_result(reply.unwrap(), elapsed, "solo");
    server.terminate();
    assert_attributed(&server.seen, &[expected]);
    let mut server = fixture.start();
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
    let mut expected = Vec::new();
    for call in calls {
        let (reply, elapsed) = call.join().unwrap();
        expected.push(full_result(reply.unwrap(), elapsed, "eight"));
    }
    for _ in 0..8 {
        server.wait_for_cause("embedding_timeout");
    }

    // During this wave, unrelated work can progress and grace expires before the search peers return.
    let calls = launch_eight(&server);
    reached();
    let start = Instant::now();
    assert_eq!(
        search_reply(&server, "lexical")["hits"]
            .as_array()
            .unwrap()
            .len(),
        10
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
