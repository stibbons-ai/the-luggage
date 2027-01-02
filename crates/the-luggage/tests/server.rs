#[path = "server/corpus.rs"]
mod corpus;
#[path = "server/paths.rs"]
mod paths;
#[path = "server/peer.rs"]
mod peer;
#[path = "server/refusals.rs"]
mod refusals;
#[path = "server/resilience.rs"]
mod resilience;
#[path = "server/search.rs"]
mod search_cases;
#[path = "server/semantic.rs"]
mod semantic;
#[path = "server/session.rs"]
mod session;
mod support;

#[test]
fn search_defaults_to_hybrid_and_accepts_explicit_modes() {
    let fixture = Fixture::new();
    let server = fixture.start();
    for mode in [None, Some("hybrid"), Some("lexical"), Some("semantic")] {
        let mut args = json!({"query":"needle"});
        if let Some(mode) = mode {
            args["mode"] = json!(mode);
        }
        let reply = server.tool("luggage_search", args);
        assert_eq!(
            reply["result"]["structuredContent"],
            json!({"schema_version":1, "vault":"work", "mode":mode.unwrap_or("hybrid"),
                "degraded":null, "hits":[], "omitted_hits":0})
        );
    }
}

use std::{
    fs,
    io::{Read, Write},
    net::{TcpListener, TcpStream},
    process::Command,
    time::{Duration, Instant},
};

use serde_json::{Value, json};
use support::{Fixture, TOKEN};

fn receipt_identity(receipt: &Value) -> Value {
    let mut identity = receipt.clone();
    identity.as_object_mut().unwrap().remove("lexical");
    for source in identity["sources"].as_array_mut().unwrap() {
        source.as_object_mut().unwrap().remove("lexical");
    }
    identity
}

#[test]
fn ingestion_enforces_the_advertised_source_limit_before_writing() {
    let fixture = Fixture::new();
    let server = fixture.start();
    let sources = (0..17)
        .map(|i| json!({"key": format!("note-{i}"), "content": "text"}))
        .collect::<Vec<_>>();
    let submit = |sources: &[Value]| {
        server.tool(
            "luggage_ingest",
            json!({
                "request_id": "batch",
                "sources": sources,
            }),
        )
    };
    let rejected = submit(&sources);
    let error = &rejected["result"]["structuredContent"]["error"];
    assert_eq!(
        *error,
        json!({
            "code": "invalid_request", "operation": "ingest", "cause": "too_many_sources",
            "retryability": "permanent", "effect": "not_applied", "request_id": "batch",
        })
    );
    // Reusing the request ID with corrected input proves rejection did not commit custody.
    let accepted = submit(&sources[..16]);
    let job = &accepted["result"]["structuredContent"];
    assert_eq!(job["state"], "accepted");
    assert_eq!(job["sources"].as_array().unwrap().len(), 16);
    server.ready(job["job_id"].as_str().unwrap());
    support::assert_attributed(&server.stop_and_logs(), std::slice::from_ref(error));
}

#[test]
fn concurrent_searches_answer_with_a_large_match_dense_memory() {
    let fixture = Fixture::new();
    let server = fixture.start();
    let dense = "y ".repeat(4 * 1024 * 1024);
    let body = support::tool_request(
        "luggage_ingest",
        json!({
            "request_id": "large-search",
            "sources": [
                {"key": "dense", "content": dense},
                {"key": "other", "content": "otherword"},
            ],
        }),
    );
    let deadline = Instant::now() + Duration::from_secs(60);
    let mut remaining = deadline.saturating_duration_since(Instant::now());
    let job = loop {
        let reply: Value = server
            .request(reqwest::Method::POST, "/mcp")
            .timeout(remaining.min(Duration::from_secs(15)))
            .json(&body)
            .send()
            .unwrap()
            .json()
            .unwrap();
        let content = &reply["result"]["structuredContent"];
        if let Some(job) = content["job_id"].as_str() {
            break job.to_owned();
        }
        let error = &content["error"];
        remaining = deadline.saturating_duration_since(Instant::now());
        assert!(
            !remaining.is_zero()
                && (error["effect"] == "unknown" || error["retryability"] == "retryable"),
            "{reply}"
        );
    };
    server.ready(&job);
    let search = |query| {
        server
            .request(reqwest::Method::POST, "/mcp")
            .json(&support::tool_request(
                "luggage_search",
                json!({"query": query, "mode": "lexical"}),
            ))
    };
    let (dense_request, other_request) = (search("y"), search("otherword"));
    let send = |request: reqwest::blocking::RequestBuilder| {
        let reply: Value = request.send().unwrap().json().unwrap();
        assert_eq!(
            reply["result"]["structuredContent"]["hits"]
                .as_array()
                .map(Vec::len),
            Some(1),
            "{reply}"
        );
        reply
    };
    let (dense_hit, other_hit) = std::thread::scope(|scope| {
        let frequent = scope.spawn(|| send(dense_request));
        let other = send(other_request);
        (frequent.join().unwrap(), other)
    });
    assert_eq!(
        dense_hit["result"]["structuredContent"]["hits"][0]["excerpt"],
        dense[..512]
    );
    assert_eq!(
        other_hit["result"]["structuredContent"]["hits"][0]["excerpt"],
        "otherword"
    );
}

#[test]
fn cli_search_matches_mcp_with_verbatim_content_and_validates_queries() {
    let fixture = Fixture::new();
    let server = fixture.start();
    let heading = format!("{TOKEN}\u{1b}[31m");
    let original = format!("# {heading}\nBilingual Grüße\u{1b}[0m --json --config\n");
    let receipt = server.tool(
        "luggage_ingest",
        json!({
            "request_id": "find-markdown", "sources": [{"key":"example", "content":original}]
        }),
    );
    let receipt = &receipt["result"]["structuredContent"];
    let job_id = receipt["job_id"].as_str().unwrap();
    let status = server.ready(job_id);
    assert_eq!(status["state"], "accepted");
    assert_eq!(status["lexical"], "ready");
    assert_eq!(status["sources"][0]["lexical"], "ready");

    let client = fixture.path().join("search.toml");
    fs::write(
        &client,
        format!(
            "url='http://{}/mcp'\ntoken_env='LUGGAGE_TEST_TOKEN'\n",
            server.address
        ),
    )
    .unwrap();
    let cli = |query: &str, json: bool| {
        let mut command = Command::new(env!("CARGO_BIN_EXE_luggage"));
        command.arg("search");
        if query.starts_with("--") {
            command.arg("--");
        }
        command
            .args([query, "--mode", "lexical", "--config"])
            .arg(&client)
            .env("LUGGAGE_TEST_TOKEN", TOKEN);
        if json {
            command.arg("--json");
        }
        support::run::output(&mut command)
    };
    let reply = server.tool(
        "luggage_search",
        json!({"query":"Gru\u{308}ße", "mode":"lexical"}),
    );
    let expected = json!({"schema_version":1,"vault":"work","mode":"lexical","degraded":null,"omitted_hits":0,"hits":[{
        "source":{"key":"example","sha256":status["sources"][0]["sha256"],"type":"markdown"},
        "recorded_at_unix_ms":status["accepted_at_unix_ms"],
        "heading":heading,"position":0,"excerpt":original,"match_methods":["lexical"]
    }]});
    assert_eq!(reply["result"]["structuredContent"], expected);
    let output = cli("Gru\u{308}ße", true);
    assert!(output.status.success(), "{output:?}");
    assert_eq!(
        serde_json::from_slice::<Value>(&output.stdout).unwrap(),
        expected
    );
    let output = cli("Grüße", false);
    assert!(output.status.success(), "{output:?}");
    assert!(!output.stdout.contains(&0x1b));
    assert!(String::from_utf8_lossy(&output.stdout).contains(&format!("{TOKEN}\\u{{1b}}[31m")));
    let max_multibyte = "ü".repeat(2048);
    let output = cli(&max_multibyte, true);
    assert!(output.status.success(), "{output:?}");
    let reply = server.tool(
        "luggage_search",
        json!({"query":max_multibyte,"mode":"lexical"}),
    );
    assert_eq!(reply["result"]["structuredContent"]["hits"], json!([]));
    assert_eq!(
        serde_json::from_slice::<Value>(&output.stdout).unwrap(),
        reply["result"]["structuredContent"]
    );
    let private = format!("{TOKEN}{}", "x".repeat(4097));
    let oversized_multibyte = "ü".repeat(2049);
    let mut errors = Vec::new();
    for query in [" \t", &private, &oversized_multibyte] {
        let output = cli(query, true);
        let reply = server.tool("luggage_search", json!({"query":query,"mode":"lexical"}));
        assert_eq!(output.status.code(), Some(1));
        assert_eq!(
            serde_json::from_slice::<Value>(&output.stdout).unwrap(),
            reply["result"]["structuredContent"]
        );
        assert_eq!(
            reply["result"]["structuredContent"]["error"]["cause"],
            "invalid_search_query"
        );
        errors.push(reply["result"]["structuredContent"]["error"].clone());
    }
    for args in [
        json!({"query":"x","mode":"unknown"}),
        json!({"query":"x","mode":null}),
        json!({"query":"x","mode":{"lexical":null}}),
        json!({"query":"nul\0","mode":"lexical"}),
    ] {
        let cause = if args["mode"] == "lexical" {
            "invalid_search_query"
        } else {
            "invalid_tool_arguments"
        };
        let reply = server.tool("luggage_search", args);
        assert_eq!(reply["result"]["isError"], true, "{reply}");
        assert_eq!(
            reply["result"]["structuredContent"]["error"]["cause"],
            cause
        );
        assert_eq!(
            reply["result"]["structuredContent"]["error"]["operation"],
            "search"
        );
        errors.push(reply["result"]["structuredContent"]["error"].clone());
    }
    for query in ["--json", "--config"] {
        let reply = server.tool("luggage_search", json!({"query":query,"mode":"lexical"}));
        assert_eq!(reply["result"]["structuredContent"], expected);
        let output = cli(query, true);
        assert!(output.status.success(), "{query}: {output:?}");
        assert_eq!(
            serde_json::from_slice::<Value>(&output.stdout).unwrap(),
            expected
        );
    }
    let db = rusqlite::Connection::open(&fixture.vault).unwrap();
    let first_hash = &expected["hits"][0]["source"]["sha256"];
    for (request, content, count, reused) in [
        ("unchanged", original.as_str(), 1, true),
        ("changed", "Grüße revised", 2, false),
        ("reverted", original.as_str(), 2, true),
    ] {
        let reply = server.tool(
            "luggage_ingest",
            json!({
                "request_id": request, "sources": [{"key":"example", "content":content}]
            }),
        );
        let job = reply["result"]["structuredContent"]["job_id"]
            .as_str()
            .unwrap();
        let status = server.ready(job);
        let hash = &status["sources"][0]["sha256"];
        assert_eq!(hash == first_hash, reused);
        let revisions: i64 = db
            .query_row("SELECT count(*) FROM revisions", [], |row| row.get(0))
            .unwrap();
        assert_eq!(revisions, count);
        let reply = server.tool("luggage_search", json!({"query":"Grüße","mode":"lexical"}));
        let result = &reply["result"]["structuredContent"];
        assert_eq!(result["hits"].as_array().unwrap().len(), 1);
        assert_eq!(&result["hits"][0]["source"]["sha256"], hash);
        let cli = cli("Grüße", true);
        assert!(cli.status.success(), "{cli:?}");
        assert_eq!(
            serde_json::from_slice::<Value>(&cli.stdout).unwrap(),
            *result
        );
    }
    let logs = server.stop_and_logs();
    support::assert_attributed(&logs, &errors);
    assert!(
        !logs
            .iter()
            .any(|line| line.contains(TOKEN) || line.contains("Bilingual"))
    );
}

#[test]
fn cli_job_matches_mcp_and_ignores_environment_proxy() {
    let fixture = Fixture::new();
    let server = fixture.start();
    let result = server.tool(
        "luggage_ingest",
        json!({
            "request_id": "cli-demo", "sources": [{"key":"example", "content":"cli original"}]
        }),
    );
    let id = result["result"]["structuredContent"]["job_id"]
        .as_str()
        .unwrap();
    let client = fixture.path().join("client.toml");
    fs::write(
        &client,
        format!(
            "url='http://{}/mcp'\ntoken_env='LUGGAGE_TEST_TOKEN'\n",
            server.address
        ),
    )
    .unwrap();
    let proxy_listener = TcpListener::bind("127.0.0.1:0").unwrap();
    proxy_listener.set_nonblocking(true).unwrap();
    let proxy = format!("http://{}", proxy_listener.local_addr().unwrap());
    let run = |id: &str, json: bool, token: &str| {
        let mut command = Command::new(env!("CARGO_BIN_EXE_luggage"));
        command.args(["job", id, "--config"]).arg(&client);
        if json {
            command.arg("--json");
        }
        command
            .env("LUGGAGE_TEST_TOKEN", token)
            .env("HTTP_PROXY", &proxy)
            .env("http_proxy", &proxy)
            .env("ALL_PROXY", &proxy)
            .env_remove("NO_PROXY")
            .env_remove("no_proxy");
        support::run::output(&mut command)
    };
    for (id, exit) in [(id, 0), ("absent", 1), ("bad id", 1)] {
        let tool = server.tool("luggage_job", json!({"job_id":id}));
        let cli = run(id, true, TOKEN);
        assert_eq!(cli.status.code(), Some(exit), "{cli:?}");
        assert!(cli.stderr.is_empty(), "{cli:?}");
        let actual: Value = serde_json::from_slice(&cli.stdout).unwrap();
        let expected = &tool["result"]["structuredContent"];
        if exit == 0 {
            assert_eq!(receipt_identity(&actual), receipt_identity(expected));
        } else {
            assert_eq!(&actual, expected);
        }
    }
    let text = run(id, false, TOKEN);
    assert!(text.status.success());
    let output = std::str::from_utf8(&text.stdout).unwrap();
    assert!(output.contains(id) && output.contains("accepted") && output.contains("example"));
    let text_error = run("absent", false, TOKEN);
    assert_eq!(text_error.status.code(), Some(1));
    assert!(text_error.stdout.is_empty());
    assert!(
        std::str::from_utf8(&text_error.stderr)
            .unwrap()
            .contains("job_not_found")
    );
    let auth_error = run(id, true, "wrong-client-token");
    assert_eq!(auth_error.status.code(), Some(1));
    let refused = server
        .post("/mcp", Some("Bearer wrong-client-token"), json!({}))
        .json::<Value>()
        .unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&auth_error.stdout).unwrap(),
        refused
    );
    assert_eq!(
        proxy_listener.accept().unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
}

#[test]
fn bearer_is_required_on_every_path_before_body_read() {
    let fixture = Fixture::new();
    let server = fixture.start();
    assert!(server.address.ip().is_loopback());
    assert!(fixture.vault.is_file());
    let mut errors = Vec::new();
    let correct_token_wrong_scheme = format!("Basic {TOKEN}");
    for path in ["/mcp", "/unknown"] {
        for auth in [
            None,
            Some("Bearer private-wrong"),
            Some("Basic private-credentials"),
            Some(correct_token_wrong_scheme.as_str()),
            Some("Bearer private-two words"),
        ] {
            let response = server.post(path, auth, json!({}));
            assert_eq!(response.status(), 401);
            assert_eq!(response.headers()["www-authenticate"], "Bearer");
            let error = response.json::<Value>().unwrap()["error"].take();
            assert_eq!(error["code"], "unauthorized");
            errors.push(error);
        }
        let duplicate = server
            .request(reqwest::Method::POST, path)
            .header("authorization", "Bearer private-duplicate")
            .json(&json!({}))
            .send()
            .unwrap();
        assert_eq!(duplicate.status(), 401);
        assert_eq!(duplicate.headers()["www-authenticate"], "Bearer");
        let error = duplicate.json::<Value>().unwrap()["error"].take();
        assert_eq!(error["code"], "unauthorized");
        errors.push(error);

        let mut unfinished = TcpStream::connect(server.address).unwrap();
        unfinished
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        write!(unfinished, "POST {path} HTTP/1.1\r\nHost: {}\r\nContent-Length: 4096\r\nConnection: close\r\n\r\n{{", server.address).unwrap();
        let mut response = String::new();
        unfinished.read_to_string(&mut response).unwrap();
        assert!(response.starts_with("HTTP/1.1 401 "), "{response}");
        let (_, body) = response.split_once("\r\n\r\n").unwrap();
        let error = serde_json::from_str::<Value>(body).unwrap()["error"].take();
        assert_eq!(error["code"], "unauthorized");
        errors.push(error);
    }
    let result = server.tool("luggage_job", json!({"job_id": "missing"}));
    assert_eq!(
        result["result"]["structuredContent"]["error"]["code"], "job_not_found",
        "{result}"
    );
    errors.push(result["result"]["structuredContent"]["error"].clone());
    support::assert_attributed(&server.stop_and_logs(), &errors);
}

#[test]
fn job_lookup_failures_fingerprint_private_ids() {
    let fixture = Fixture::new();
    let server = fixture.start();
    let ids = [TOKEN, "/private/source.md"];
    let errors = ids.map(|id| {
        let reply = server.tool("luggage_job", json!({"job_id": id}));
        let error = &reply["result"]["structuredContent"]["error"];
        assert_eq!(error["code"], "job_not_found");
        assert_eq!(error["job_id"], id);
        error.clone()
    });
    let logs = server.stop_and_logs();
    assert!(
        !logs
            .iter()
            .any(|line| ids.iter().any(|id| line.contains(id))),
        "raw job ID in failure log"
    );
    support::assert_attributed(&logs, &errors);
    let fingerprints = logs
        .iter()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .filter_map(|event| event["fields"]["job_id_sha256"].as_str().map(str::to_owned))
        .collect::<Vec<_>>();
    assert_eq!(
        fingerprints,
        [
            "93d38068b4dd09b01387d18a357ce7cb979682c718bf84d96f6f35c2c05d3829",
            "ad0c6b0f52c4e510b149ad733bf6e001b74ce513392614f1a982520e7ba023ca",
        ]
    );
}

#[test]
fn mcp_handshake_advertises_tools_and_acknowledges_initialized() {
    let fixture = Fixture::new();
    let server = fixture.start();
    let auth = format!("Bearer {TOKEN}");
    let initialized = server.post("/mcp", Some(&auth), json!({
        "jsonrpc": "2.0", "id": "handshake", "method": "initialize",
        "params": {"protocolVersion": "2025-03-26", "capabilities": {}, "clientInfo": {"name": "test", "version": "1"}},
    }));
    assert_eq!(initialized.status(), 200);
    let reply: Value = initialized.json().unwrap();
    assert_eq!(reply["id"], "handshake");
    assert!(
        reply["result"]["capabilities"]["tools"].is_object(),
        "{reply}"
    );
    let ack = server.post(
        "/mcp",
        Some(&auth),
        json!({
            "jsonrpc": "2.0", "method": "notifications/initialized",
        }),
    );
    assert_eq!(ack.status(), 202);
    assert!(ack.bytes().unwrap().is_empty());
    support::assert_attributed(&server.stop_and_logs(), &[]);
}

#[test]
fn unknown_tool_arguments_are_refused_without_writes() {
    let fixture = Fixture::new();
    let server = fixture.start();
    let errors = [
        ("luggage_ingest", json!({
            "request_id": "extra-top-level", "sources": [{"key":"note","content":"original"}], "vault": "other",
        })),
        ("luggage_ingest", json!({
            "request_id": "extra-in-source", "sources": [{"key":"note","content":"original","extra": true}],
        })),
        ("luggage_ingest", json!({
            "request_id": "unknown-source-type", "sources": [{"type":"sesion","key":"note","content":"original"}],
        })),
        ("luggage_job", json!({"job_id": "missing", "extra": true})),
    ].map(|(tool, args)| {
        let reply = server.tool(tool, args);
        assert_eq!(reply["result"]["isError"], true, "{reply}");
        let error = reply["result"]["structuredContent"]["error"].clone();
        assert_eq!(error["cause"], "invalid_tool_arguments", "{reply}");
        error
    });
    let db = rusqlite::Connection::open(&fixture.vault).unwrap();
    let rows: u32 = db
        .query_row(
            "SELECT (SELECT count(*) FROM jobs) + (SELECT count(*) FROM sources)",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(rows, 0);
    support::assert_attributed(&server.stop_and_logs(), &errors);
}

#[test]
fn tools_list_exposes_all_input_schemas() {
    let fixture = Fixture::new();
    let server = fixture.start();
    let reply: Value = server
        .post(
            "/mcp",
            Some(&format!("Bearer {TOKEN}")),
            json!({"jsonrpc":"2.0", "id":1, "method":"tools/list"}),
        )
        .json()
        .unwrap();
    let tools = reply["result"]["tools"].as_array().unwrap();
    assert_eq!(tools.len(), 3);
    let schemas = tools
        .iter()
        .map(|tool| (tool["name"].as_str().unwrap(), &tool["inputSchema"]))
        .collect::<std::collections::BTreeMap<_, _>>();
    assert_eq!(
        *schemas["luggage_ingest"],
        json!({
            "type":"object", "required":["request_id","sources"], "additionalProperties":false,
            "properties":{
                "request_id":{"type":"string"},
                "sources":{"type":"array","minItems":1,"maxItems":16,"items":{
                    "type":"object","required":["content"],"additionalProperties":false,
                    "properties":{"type":{"type":"string","enum":["markdown","session"],"default":"markdown"},
                                  "key":{"type":"string"},"content":{"type":"string"}},
                    "if":{"required":["type"],"properties":{"type":{"const":"session"}}},
                    "then":{"not":{"required":["key"]}},
                    "else":{"required":["key"]}
                }}
            }
        })
    );
    assert_eq!(
        *schemas["luggage_job"],
        json!({
            "type":"object","required":["job_id"],"additionalProperties":false,
            "properties":{"job_id":{"type":"string"},"retry_failed":{"type":"boolean","default":false}}
        })
    );
    assert_eq!(
        *schemas["luggage_search"],
        json!({
            "type":"object","required":["query"],"additionalProperties":false,
            "properties":{
                "query":{"type":"string","minLength":1,"maxLength":4096},
                "mode":{"type":"string","default":"hybrid","enum":["hybrid","lexical","semantic"]},
                "limit":{"type":"integer","minimum":1,"maximum":50,"default":10},
                "max_tokens":{"type":"integer","minimum":512,"maximum":16384,"default":4096},
                "source":{"type":"string","minLength":1,"maxLength":1024},
                "source_type":{"type":"string","enum":["markdown","session"]},
                "recorded_from_unix_ms":{"type":"integer","minimum":0,"maximum":i64::MAX},
                "recorded_until_unix_ms":{"type":"integer","minimum":1,"maximum":i64::MAX},
            }
        })
    );
}

#[test]
fn negotiated_stateless_mcp_discovers_tools_and_matches_legacy_receipts() {
    const VERSION: &str = "2026-07-28";
    let fixture = Fixture::new();
    let server = fixture.start();
    let negotiated = |mut query: Value| {
        let mut request = server
            .request(reqwest::Method::POST, "/mcp")
            .header("MCP-Protocol-Version", VERSION)
            .header("Mcp-Method", query["method"].as_str().unwrap());
        if let Some(name) = query["params"]["name"].as_str() {
            request = request.header("Mcp-Name", name);
        }
        query["params"]["_meta"] = json!({
            "io.modelcontextprotocol/protocolVersion": VERSION,
            "io.modelcontextprotocol/clientInfo": {"name": "test", "version": "1"},
            "io.modelcontextprotocol/clientCapabilities": {}
        });
        let response = request.json(&query).send().unwrap();
        let status = response.status();
        let mut reply: Value = response.json().unwrap();
        assert_eq!(status, 200, "{reply}");
        assert_eq!(reply["jsonrpc"], "2.0", "{reply}");
        assert_eq!(reply["id"], query["id"], "{reply}");
        assert!(reply["result"].is_object(), "{reply}");
        reply["result"].take()
    };

    let discover = negotiated(json!({"jsonrpc":"2.0", "id":1, "method":"server/discover"}));
    assert!(
        discover["supportedVersions"]
            .as_array()
            .unwrap()
            .contains(&json!(VERSION)),
        "{discover}"
    );
    assert!(discover["capabilities"]["tools"].is_object(), "{discover}");
    let list = negotiated(json!({"jsonrpc":"2.0", "id":2, "method":"tools/list"}));
    let mut names = list["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|tool| tool["name"].as_str().unwrap())
        .collect::<Vec<_>>();
    names.sort_unstable();
    assert_eq!(names, ["luggage_ingest", "luggage_job", "luggage_search"]);

    let source = json!({
        "request_id": "negotiated-replay", "sources": [{"key":"example", "content":"original"}]
    });
    let accepted = negotiated(support::tool_request("luggage_ingest", source.clone()));
    assert_ne!(accepted["isError"], true, "{accepted}");
    let receipt = &accepted["structuredContent"];
    assert_eq!(receipt["state"], "accepted", "{accepted}");
    assert_eq!(receipt["request_id"], "negotiated-replay", "{accepted}");
    assert_eq!(
        receipt_identity(receipt),
        receipt_identity(&server.tool("luggage_ingest", source)["result"]["structuredContent"])
    );
    let lookup = json!({"job_id": receipt["job_id"].as_str().unwrap()});
    let found = negotiated(support::tool_request("luggage_job", lookup.clone()));
    assert_ne!(found["isError"], true, "{found}");
    assert_eq!(
        receipt_identity(&found["structuredContent"]),
        receipt_identity(receipt)
    );
    assert_eq!(
        receipt_identity(&server.tool("luggage_job", lookup)["result"]["structuredContent"]),
        receipt_identity(receipt)
    );

    let missing = json!({"job_id": "private-negotiated-missing"});
    let refused = negotiated(support::tool_request("luggage_job", missing.clone()));
    let legacy = server.tool("luggage_job", missing);
    assert_eq!(refused["isError"], true, "{refused}");
    assert_eq!(legacy["result"]["isError"], true, "{legacy}");
    assert_eq!(
        refused["structuredContent"],
        legacy["result"]["structuredContent"]
    );
    let error = &refused["structuredContent"]["error"];
    assert_eq!(error["code"], "job_not_found");
    assert_eq!(error["job_id"], "private-negotiated-missing");
    support::assert_attributed(&server.stop_and_logs(), &[error.clone(), error.clone()]);
}

#[test]
fn server_accepts_original_above_sdk_default_body_limit() {
    let fixture = Fixture::new();
    let server = fixture.start();
    let bytes = 4 * 1024 * 1024 + 1;
    let reply = server.tool(
        "luggage_ingest",
        json!({
            "request_id":"large-original",
            "sources":[{"key":"large","content":"x".repeat(bytes)}]
        }),
    );
    let receipt = &reply["result"]["structuredContent"];
    assert_eq!(receipt["state"], "accepted", "{reply}");
    assert_eq!(receipt["sources"][0]["bytes"], bytes);
}

#[test]
fn mcp_replay_conflict_and_validation_have_safe_attribution() {
    let fixture = Fixture::new();
    let server = fixture.start();
    let submit = |content| {
        server.tool("luggage_ingest", json!({"request_id": "retry", "sources": [{"key": "private-source-key", "content": content}]}))
    };
    let job = submit("private-original");
    assert_eq!(
        job["result"]["structuredContent"]["state"], "accepted",
        "{job}"
    );
    assert_eq!(
        receipt_identity(&submit("private-original")["result"]["structuredContent"]),
        receipt_identity(&job["result"]["structuredContent"]),
    );
    let mut errors = Vec::new();
    let conflict = submit("private-changed");
    errors.push(conflict["result"]["structuredContent"]["error"].clone());
    assert_eq!(conflict["result"]["isError"], true);
    assert_eq!(
        conflict["result"]["structuredContent"]["error"]["code"],
        "request_conflict"
    );
    for malformed in [
        json!({"request_id": "retry", "sources": [{"key": "private-source-key", "content": ["private-value"]}]}),
        json!(["private-value"]),
        json!("private-value"),
        Value::Null,
    ] {
        let response = server.tool("luggage_ingest", malformed);
        assert_eq!(response["result"]["isError"], true, "{response}");
        assert_eq!(
            response["result"]["structuredContent"]["error"]["code"],
            "invalid_request"
        );
        assert!(!response.to_string().contains("private-"));
        errors.push(response["result"]["structuredContent"]["error"].clone());
    }
    assert_eq!(errors[0]["cause"], "source_set_changed");
    support::assert_attributed(&server.stop_and_logs(), &errors);
}
