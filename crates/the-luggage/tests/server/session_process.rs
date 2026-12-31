use sha2::{Digest, Sha256};

use super::*;

#[test]
fn growing_sessions_reuse_points_and_search_both_parts() {
    let (fixture, embeddings, index) = local_pair();
    let (_ollama, embeds) = ollama(embeddings, None);
    let points = Arc::new(Points::default());
    let _qdrant = qdrant(index, points.clone());
    let server = fixture.start();
    let cli = crate::search_cases::Cli::new(&fixture, &server);
    let ingest = |request, source| {
        let reply = server.tool(
            "luggage_ingest",
            json!({"request_id":request,"sources":[source]}),
        );
        let receipt = &reply["result"]["structuredContent"];
        let id = receipt["job_id"]
            .as_str()
            .unwrap_or_else(|| panic!("{reply}"));
        succeeded(&server, id)
    };
    for (key, header, user, assistant, tool) in [
        (
            "omp:walkthrough",
            Some(json!({"type":"session","version":3,"id":"walkthrough"})),
            json!({"type":"message","message":{"role":"user","content":"needle firstround"}}),
            json!({"type":"message","message":{"role":"assistant","content":[{"type":"text","text":"needle secondround"},{"type":"toolCall","id":"unindexedtool"}]}}),
            json!({"type":"message","message":{"role":"toolResult","content":"unindexedtool"}}),
        ),
        (
            "claude-code:walkthrough",
            None,
            json!({"type":"user","sessionId":"walkthrough","message":{"role":"user","content":"needle firstround"}}),
            json!({"type":"assistant","sessionId":"walkthrough","message":{"role":"assistant","content":"needle secondround"}}),
            json!({"type":"user","sessionId":"walkthrough","message":{"role":"user","content":[{"type":"tool_result","content":"unindexedtool"}]}}),
        ),
    ] {
        let lines = if let Some(header) = header {
            format!("{header}\n{user}\n{tool}\n")
        } else {
            format!("{user}\n{tool}\n")
        };
        let submit = |suffix, content: &str| {
            let receipt = ingest(
                format!("{key}-{suffix}"),
                json!({"type":"session","content":content}),
            );
            assert_eq!(receipt["sources"][0]["key"], key);
            assert_eq!(receipt["sources"][0]["bytes"], content.len());
            let hash = luggage_domain::ContentHash::new(Sha256::digest(content.as_bytes()).into());
            assert_eq!(receipt["sources"][0]["sha256"], hash.to_string());
            receipt
        };
        let first = submit("first", &lines);
        let saved = points.saved.lock().unwrap().clone();
        let before = embeds.lock().unwrap().len();
        let writes = points.upserts.load(Relaxed);
        let next = format!("{lines}{assistant}\n");
        let second = submit("grown", &next);
        assert_eq!(points.upserts.load(Relaxed), writes + 1);
        let grown = points.saved.lock().unwrap().clone();
        {
            let puts = points.put_ids.lock().unwrap();
            let [id] = puts[writes].as_slice() else {
                panic!("expected exactly one extension point: {:?}", puts[writes]);
            };
            assert!(!saved.contains_key(id));
            assert!(grown.contains_key(id));
        }
        assert_eq!(grown.len(), saved.len() + 1);
        assert!(saved.iter().all(|(id, point)| grown.get(id) == Some(point)));
        {
            let embeds = embeds.lock().unwrap();
            assert_eq!(embeds.len(), before + 1);
            assert_eq!(embeds[before].len(), 1);
            assert!(embeds[before][0].ends_with("needle secondround"));
        }
        submit("stale", &lines);
        if key.starts_with("omp:") {
            submit(
                "retitle",
                &format!("{{\"type\":\"title\",\"title\":\"later\"}}\n{next}"),
            );
        }
        assert_eq!(points.upserts.load(Relaxed), writes + 1);
        assert_eq!(embeds.lock().unwrap().len(), before + 1);

        let search = |query, mode| {
            server.tool(
                "luggage_search",
                json!({"query":query,"mode":mode,"source_type":"session","source":key}),
            )["result"]["structuredContent"]
                .clone()
        };
        assert_eq!(search("unindexedtool", "lexical")["hits"], json!([]));
        let response = cli.search("needle", &["--mode", "lexical", "--source", key, "--json"]);
        assert!(response.status.success(), "{response:?}");
        assert_eq!(
            serde_json::from_slice::<Value>(&response.stdout).unwrap()["hits"],
            search("needle", "lexical")["hits"]
        );
        for mode in ["lexical", "semantic"] {
            let data = search("needle", mode);
            let hits = data["hits"].as_array().unwrap_or_else(|| panic!("{data}"));
            assert_eq!(hits.len(), 2, "{data}");
            for (snippet, receipt) in [
                ("needle firstround", &first),
                ("needle secondround", &second),
            ] {
                let hit = hits
                    .iter()
                    .find(|hit| hit["excerpt"] == snippet)
                    .unwrap_or_else(|| panic!("{data}"));
                assert_eq!(hit["source"]["key"], key);
                assert_eq!(hit["source"]["type"], "session");
                assert_eq!(hit["source"]["sha256"], receipt["sources"][0]["sha256"]);
                assert_eq!(hit["recorded_at_unix_ms"], receipt["accepted_at_unix_ms"]);
                assert_eq!(hit["position"], 0);
                assert!(hit["heading"].is_null());
            }
        }
        let cli = job(
            server.address.port(),
            second["job_id"].as_str().unwrap(),
            true,
        );
        assert!(cli.status.success(), "{cli:?}");
        assert_eq!(
            serde_json::from_slice::<Value>(&cli.stdout).unwrap(),
            second
        );
    }

    let markdown = "{\"type\":\"session\",\"version\":3,\"id\":\"lookalike\"}\n";
    ingest(
        "stored-markdown".into(),
        json!({"type":"markdown","key":"json-looking-note","content":markdown}),
    );
    let reply = server.tool("luggage_search", json!({"query":"lookalike","mode":"lexical","source":"json-looking-note","source_type":"markdown"}));
    assert_eq!(
        reply["result"]["structuredContent"]["hits"][0]["excerpt"],
        markdown
    );
    server.stop_and_logs();
}
