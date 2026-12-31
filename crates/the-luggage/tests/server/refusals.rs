use std::io::{BufReader, Read, Write};

use reqwest::Method;
use rusqlite::Connection;
use serde_json::{Value, json};

use super::{
    resilience::{raw, status},
    support::{Fixture, TOKEN, assert_attributed, job, search},
};

pub(super) fn refusal(mut stream: BufReader<std::net::TcpStream>) -> (u16, Value) {
    let status = status(&mut stream);
    let mut body = String::new();
    stream.read_to_string(&mut body).unwrap();
    (status, serde_json::from_str(&body).unwrap())
}

#[test]
fn refusals_have_one_matching_event_and_leak_nothing() {
    let fixture = Fixture::new();
    let server = fixture.start();
    let mut errors = Vec::new();
    for (request, status, cause) in [
        (
            server.request(Method::POST, "/private-path"),
            404,
            "unknown_path",
        ),
        (
            server
                .request(Method::POST, "/mcp")
                .header("host", "private-host.example"),
            403,
            "host_not_allowed",
        ),
        (
            server
                .request(Method::POST, "/mcp")
                .header("origin", "http://private-origin.example"),
            403,
            "origin_not_allowed",
        ),
        (
            server
                .request(Method::POST, "/mcp")
                .header("origin", "private-malformed-origin"),
            403,
            "origin_not_allowed",
        ),
        (
            server.request(Method::POST, "/mcp").header(
                "origin",
                reqwest::header::HeaderValue::from_bytes(b"\xff").unwrap(),
            ),
            403,
            "origin_not_allowed",
        ),
        (
            server.request(Method::GET, "/mcp"),
            405,
            "method_not_allowed",
        ),
        (
            server.request(Method::PUT, "/mcp"),
            405,
            "method_not_allowed",
        ),
        (
            server
                .request(Method::POST, "/mcp")
                .headers(reqwest::header::HeaderMap::from_iter([(
                    reqwest::header::ACCEPT,
                    reqwest::header::HeaderValue::from_static("text/plain"),
                )])),
            406,
            "not_acceptable",
        ),
        (
            server
                .request(Method::POST, "/mcp")
                .header("content-type", "text/plain"),
            415,
            "unsupported_media_type",
        ),
    ] {
        let response = request.json(&json!({"private-body": 1})).send().unwrap();
        assert_eq!(response.status(), status);
        assert_eq!(response.headers().contains_key("allow"), status == 405);
        let error = response.json::<Value>().unwrap()["error"].take();
        assert_eq!(error["code"], "invalid_request");
        assert_eq!(error["cause"], cause);
        assert_eq!(error["retryability"], "permanent", "{cause}");
        assert_eq!(error["effect"], "not_applied", "{cause}");
        errors.push(error);
    }

    for (framing, body, status, code, cause) in [
        (
            "Content-Length: 33554433\r\n",
            "",
            413,
            "payload_too_large",
            "body_limit",
        ),
        (
            "Transfer-Encoding: chunked\r\n",
            "private-chunk\r\n",
            400,
            "invalid_request",
            "body_unreadable",
        ),
    ] {
        let mut stream = raw(&server, framing);
        stream.get_mut().write_all(body.as_bytes()).unwrap();
        let (actual, mut reply) = refusal(stream);
        let error = reply["error"].take();
        assert_eq!(actual, status);
        assert_eq!(error["code"], code);
        assert_eq!(error["cause"], cause);
        assert_eq!(error["retryability"], "permanent", "{cause}");
        assert_eq!(error["effect"], "not_applied", "{cause}");
        errors.push(error);
    }

    let unknown = server.tool("private-tool", json!({"private-argument": 1}));
    assert_eq!(unknown["result"]["isError"], true, "{unknown}");
    let error = unknown["result"]["structuredContent"]["error"].clone();
    assert_eq!(error["cause"], "unknown_tool");
    errors.push(error);
    assert!(
        !errors
            .iter()
            .any(|error| error.to_string().contains("private-"))
    );
    assert_attributed(&server.stop_and_logs(), &errors);
}

#[test]
fn protocol_errors_have_one_matching_event_and_never_echo_input() {
    let fixture = Fixture::new();
    let server = fixture.start();
    let mut errors = Vec::new();
    let mut causes = Vec::new();
    for (body, id, cause, version) in [
        (
            r#"{"jsonrpc":"2.0","id":"abc","method":"private-method","params":{"key":"private-arg"}}"#,
            json!("abc"),
            "mcp_method_not_found",
            None,
        ),
        (
            r#"{"jsonrpc":"2.0","id":42,"method":"private-malformed""#,
            Value::Null,
            "mcp_parse_error",
            None,
        ),
        (
            r#"[{"jsonrpc":"2.0","id":42,"method":"private-batch"}]"#,
            Value::Null,
            "mcp_invalid_request",
            None,
        ),
        (
            r#"{"jsonrpc":"2.0","id":42,"method":"server/discover","params":{}}"#,
            json!(42),
            "mcp_invalid_params",
            None,
        ),
        (
            r#"{"jsonrpc":"2.0","id":42,"method":"tools/list","params":{"_meta":{"io.modelcontextprotocol/clientCapabilities":{},"io.modelcontextprotocol/protocolVersion":"2025-03-26"}}}"#,
            json!(42),
            "mcp_header_mismatch",
            None,
        ),
        (
            r#"{"jsonrpc":"2.0","id":42,"method":"tools/list","params":{"_meta":{"io.modelcontextprotocol/clientCapabilities":{},"io.modelcontextprotocol/protocolVersion":"2099-01-01"}}}"#,
            json!(42),
            "mcp_unsupported_protocol_version",
            Some("2099-01-01"),
        ),
        (
            r#"{"jsonrpc":"2.0","id":42,"method":"tools/call","params":{"name":"luggage_job","arguments":"private-arguments"}}"#,
            json!(42),
            "invalid_tool_arguments",
            None,
        ),
        (
            r#"{"jsonrpc":"2.0","id":42,"method":"tools/call","params":{"name":"luggage_job","arguments":{"job_id":"missing","retry_failed":true},"requestState":false}}"#,
            json!(42),
            "invalid_tool_arguments",
            None,
        ),
    ] {
        let mut request = server
            .request(Method::POST, "/mcp")
            .header("content-type", "application/json");
        if let Some(version) = version {
            request = request
                .header("MCP-Protocol-Version", version)
                .header("Mcp-Method", "tools/list");
        }
        let response = request.body(body).send().unwrap();
        if cause == "invalid_tool_arguments" {
            assert_eq!(response.status(), 200);
        }
        let text = response.text().unwrap();
        assert!(!text.contains("private-"), "{text}");
        let mut reply: Value = serde_json::from_str(&text).unwrap();
        assert_eq!(reply["jsonrpc"], "2.0", "{text}");
        assert_eq!(reply.get("id"), Some(&id), "{text}");
        let error = if cause == "invalid_tool_arguments" {
            assert_eq!(reply["result"]["isError"], true, "{text}");
            reply["result"]["structuredContent"]["error"].take()
        } else {
            match cause {
                "mcp_header_mismatch" => assert_eq!(reply["error"]["code"], -32020, "{text}"),
                "mcp_unsupported_protocol_version" => {
                    assert_eq!(reply["error"]["code"], -32022, "{text}");
                }
                _ => {}
            }
            reply["error"]["data"]["error"].take()
        };
        assert_eq!(error["code"], "invalid_request", "{text}");
        assert_eq!(error["retryability"], "permanent", "{text}");
        assert_eq!(error["effect"], "not_applied", "{text}");
        if cause == "invalid_tool_arguments" {
            let operation = if body.contains("retry_failed") {
                "retry"
            } else {
                "job"
            };
            assert_eq!(error["operation"], operation, "{text}");
        }
        errors.push(error);
        causes.push(cause);
    }
    assert_attributed(&server.stop_and_logs(), &errors);
    assert_eq!(
        errors
            .iter()
            .map(|error| error["cause"].as_str().unwrap())
            .collect::<Vec<_>>(),
        causes
    );
}

#[test]
fn missing_tool_metadata_remains_a_protocol_refusal() {
    let fixture = Fixture::new();
    let server = fixture.start();
    let mut errors = Vec::new();
    for (id, meta) in [
        ("missing-meta", None),
        (
            "missing-capabilities",
            Some(json!({"io.modelcontextprotocol/protocolVersion": "2026-07-28"})),
        ),
    ] {
        let mut query = super::support::tool_request("luggage_job", json!({"job_id": "missing"}));
        query["id"] = json!(id);
        if let Some(meta) = meta {
            query["params"]["_meta"] = meta;
        }
        let response = server
            .request(Method::POST, "/mcp")
            .header("MCP-Protocol-Version", "2026-07-28")
            .header("Mcp-Method", "tools/call")
            .header("Mcp-Name", "luggage_job")
            .json(&query)
            .send()
            .unwrap();
        let status = response.status();
        let reply: Value = response.json().unwrap();
        assert_eq!(status, 400, "{reply}");
        assert_eq!(reply["id"], id);
        assert_eq!(reply["error"]["code"], -32602);
        let error = reply["error"]["data"]["error"].clone();
        assert_eq!(
            error,
            json!({
                "code": "invalid_request", "operation": "mcp",
                "cause": "mcp_invalid_params", "retryability": "permanent", "effect": "not_applied"
            })
        );
        errors.push(error);
    }
    assert_attributed(&server.stop_and_logs(), &errors);
}

#[test]
fn full_small_pool_and_shutdown_refuse_uploads_with_their_own_cause() {
    let fixture = Fixture::new();
    let mut server = fixture.start();
    let framing = "Content-Length: 100\r\nExpect: 100-continue\r\n";
    let stalled = (0..32)
        .map(|_| {
            let mut stream = raw(&server, framing);
            assert_eq!(status(&mut stream), 100);
            stream
        })
        .collect::<Vec<_>>();
    let (code, full) = refusal(raw(&server, framing));
    assert_eq!(
        (code, &full["error"]["cause"]),
        (503, &json!("body_pool_full"))
    );
    assert_eq!(full["error"]["code"], "overloaded");
    assert_eq!(full["error"]["retryability"], "retryable", "body_pool_full");
    assert_eq!(full["error"]["effect"], "not_applied", "body_pool_full");
    let mut errors = vec![full["error"].clone()];
    let cli = job(server.address.port(), "missing", true);
    assert_eq!(cli.status.code(), Some(1));
    assert_eq!(serde_json::from_slice::<Value>(&cli.stdout).unwrap(), full);
    errors.push(full["error"].clone());
    server.signal_term();
    for stream in stalled {
        let (code, mut reply) = refusal(stream);
        let stopping = reply["error"].take();
        assert_eq!((code, &stopping["cause"]), (503, &json!("server_stopping")));
        assert_eq!(stopping["retryability"], "retryable", "server_stopping");
        assert_eq!(stopping["effect"], "not_applied", "server_stopping");
        errors.push(stopping);
    }
    server.wait_for_shutdown();
    assert_attributed(&server.seen, &errors);
}

#[test]
fn configured_host_is_added_to_defaults() {
    let fixture = Fixture::new();
    let path = fixture.path().join("server.toml");
    let config = std::fs::read_to_string(&path).unwrap();
    std::fs::write(
        &path,
        format!("allowed_hosts = ['luggage.example.com']\n{config}"),
    )
    .unwrap();
    let server = fixture.start();
    let query = super::support::tool_request("luggage_job", json!({"job_id": "missing"}));
    let proxy = server
        .request(Method::POST, "/mcp")
        .header("host", "luggage.example.com")
        .json(&query)
        .send()
        .unwrap();
    assert_eq!(proxy.status(), 200);
    let unlisted = server
        .request(Method::POST, "/mcp")
        .header("host", "unlisted.example.com")
        .json(&query)
        .send()
        .unwrap();
    assert_eq!(unlisted.status(), 403);
    assert_eq!(
        unlisted.json::<Value>().unwrap()["error"]["cause"],
        "host_not_allowed"
    );
    let cli = job(server.address.port(), "missing", true);
    assert_eq!(cli.status.code(), Some(1));
    let body: Value = serde_json::from_slice(&cli.stdout).unwrap();
    assert_eq!(body["error"]["code"], "job_not_found");
}

#[test]
fn cli_preserves_http_host_refusal() {
    let fixture = Fixture::new();
    let server = fixture.start();
    // The local CLI only uses loopback hosts. Substitute a proxy Host on the way to the real server.
    let forwarded = server
        .request(Method::POST, "/mcp")
        .header("host", "unlisted.example.com");
    let (observed, reply) = std::sync::mpsc::channel();
    let port = super::peer::serve_call(move |call| {
        let response = forwarded.json(&call).send().unwrap();
        let status = response.status().as_u16();
        let body = response.text().unwrap();
        observed
            .send((status, serde_json::from_str::<Value>(&body).unwrap()))
            .unwrap();
        (status, body)
    });
    let cli = job(port, "missing", true);
    let (status, body) = reply
        .recv_timeout(std::time::Duration::from_secs(2))
        .unwrap();
    assert_eq!(status, 403);
    assert_eq!(cli.status.code(), Some(1));
    assert_eq!(serde_json::from_slice::<Value>(&cli.stdout).unwrap(), body);
}

#[test]
fn cli_preserves_wrong_path_refusal() {
    let fixture = Fixture::new();
    let server = fixture.start();
    let response = server
        .request(Method::POST, "/wrong")
        .json(&json!({}))
        .send()
        .unwrap();
    assert_eq!(response.status(), 404);
    let cli = super::support::job_at(&format!("http://{}/wrong", server.address), "missing", true);
    assert_eq!(cli.status.code(), Some(1));
    assert_eq!(
        serde_json::from_slice::<Value>(&cli.stdout).unwrap(),
        response.json::<Value>().unwrap()
    );
}

#[test]
fn read_failures_keep_distinct_causes_over_mcp_and_cli() {
    let fixture = Fixture::new();
    let mut server = fixture.start();
    let ingest = |request, content| {
        let accepted = server.tool(
            "luggage_ingest",
            json!({"request_id": request, "sources": [{"key": "private-key", "content": content}]}),
        );
        accepted["result"]["structuredContent"]["job_id"]
            .as_str()
            .unwrap()
            .to_owned()
    };
    let first = ingest("read-first", "private-text");
    let second = ingest("read-second", "private-revised");
    // Extraction must not meet the damage below: an unreadable job stops the server.
    server.ready(&first);
    server.ready(&second);
    server.wait_for_cause("vector_connect");
    let db = Connection::open(&fixture.vault).unwrap();
    db.execute_batch(
        "PRAGMA foreign_keys=OFF; INSERT INTO sources(key, type) VALUES ('other', 'markdown');",
    )
    .unwrap();
    assert_eq!(
        db.execute(
            "INSERT INTO job_revisions(job_id, source_id, revision_id)
             SELECT ?1, s.id, j.revision_id FROM job_revisions j
             JOIN sources s ON s.key='other' WHERE j.job_id=?2",
            [&second, &first],
        )
        .unwrap(),
        1
    );
    let mut errors = Vec::new();
    let mut assert_failure = |id: &str, cause: &str| {
        let tool = server.tool("luggage_job", json!({"job_id": id}));
        assert_eq!(tool["result"]["isError"], true, "{tool}");
        assert!(!tool.to_string().contains("diagnostic_code"), "{tool}");
        let tool = &tool["result"]["structuredContent"];
        assert_eq!(
            tool["error"],
            json!({
                "code": "storage_failed", "operation": "job", "cause": cause,
                "retryability": "permanent", "effect": "not_applied", "job_id": id,
            })
        );
        let cli = job(server.address.port(), id, true);
        assert_eq!(cli.status.code(), Some(1));
        assert_eq!(serde_json::from_slice::<Value>(&cli.stdout).unwrap(), *tool);
        errors.extend([tool["error"].clone(), tool["error"].clone()]);
    };
    assert_failure(&second, "storage_corrupt");
    db.execute_batch("DELETE FROM job_revisions").unwrap();
    assert_failure(&first, "storage_corrupt");
    db.execute_batch("ALTER TABLE sources RENAME TO moved")
        .unwrap();
    assert_failure(&first, "storage_other");
    let logs = server.stop_and_logs();
    assert_attributed(&logs, &errors);
    let diagnostics = super::support::foreground_failures(&logs)
        .map(|fields| fields.get("diagnostic_code").cloned())
        .collect::<Vec<_>>();
    let sql_error = Some(json!(rusqlite::ffi::SQLITE_ERROR));
    assert_eq!(
        diagnostics,
        [None, None, None, None, sql_error.clone(), sql_error]
    );
}

#[test]
fn oversize_search_phrase_agrees_over_mcp_and_cli_without_echoes() {
    let fixture = Fixture::new();
    let server = fixture.start();
    let query = "private-query-".repeat(33);
    let reply = server.tool("luggage_search", json!({"query":query,"mode":"lexical"}));
    assert_eq!(reply["result"]["isError"], true, "{reply}");
    let tool = &reply["result"]["structuredContent"];
    assert_eq!(
        tool["error"],
        json!({
            "code":"invalid_request", "operation":"search", "cause":"search_term_too_long",
            "retryability":"permanent", "effect":"not_applied"
        })
    );
    let cli = search(server.address.port(), &query, TOKEN);
    assert_eq!(cli.status.code(), Some(1), "{cli:?}");
    assert!(cli.stderr.is_empty());
    assert_eq!(serde_json::from_slice::<Value>(&cli.stdout).unwrap(), *tool);
    let logs = server.stop_and_logs();
    assert_attributed(&logs, &[tool["error"].clone(), tool["error"].clone()]);
}

#[test]
fn search_storage_failures_agree_over_mcp_and_cli_without_echoes() {
    let fixture = Fixture::new();
    let mut server = fixture.start();
    let accepted = server.tool("luggage_ingest", json!({
        "request_id": "find", "sources": [{"key":"private-key","content":"# private-heading\nprivate-query"}]
    }));
    server.ready(
        accepted["result"]["structuredContent"]["job_id"]
            .as_str()
            .unwrap(),
    );
    server.wait_for_cause("vector_connect");
    let db = Connection::open(&fixture.vault).unwrap();
    let mut errors = Vec::new();
    for (sql, cause) in [
        ("DELETE FROM memories", "storage_corrupt"),
        ("ALTER TABLE memories RENAME TO displaced", "storage_other"),
    ] {
        db.execute_batch(sql).unwrap();
        let reply = server.tool(
            "luggage_search",
            json!({"query":"private-query","mode":"lexical"}),
        );
        assert_eq!(reply["result"]["isError"], true, "{reply}");
        let tool = &reply["result"]["structuredContent"];
        assert_eq!(
            tool["error"],
            json!({
                "code":"storage_failed", "operation":"search", "cause":cause,
                "retryability":"permanent", "effect":"not_applied"
            })
        );
        let cli = search(server.address.port(), "private-query", TOKEN);
        assert_eq!(cli.status.code(), Some(1), "{cli:?}");
        assert!(cli.stderr.is_empty());
        assert_eq!(serde_json::from_slice::<Value>(&cli.stdout).unwrap(), *tool);
        errors.extend([tool["error"].clone(), tool["error"].clone()]);
    }
    let logs = server.stop_and_logs();
    assert_attributed(&logs, &errors);
    for marker in ["private-query", "private-heading", "private-key", TOKEN] {
        assert!(!logs.iter().any(|line| line.contains(marker)), "{logs:?}");
    }
    let diagnostic = super::support::foreground_failures(&logs)
        .map(|fields| fields["diagnostic_code"].as_i64())
        .collect::<Vec<_>>();
    let corrupt = Some(i64::from(rusqlite::ffi::SQLITE_CORRUPT_VTAB));
    let sql = Some(i64::from(rusqlite::ffi::SQLITE_ERROR));
    assert_eq!(diagnostic, [corrupt, corrupt, sql, sql]);
}

#[test]
fn invalid_identifiers_are_refused_without_a_write_or_an_echo() {
    let fixture = Fixture::new();
    let server = fixture.start();
    let ingest = |request: &str, key: &str| {
        (
            "luggage_ingest",
            json!({"request_id": request, "sources": [{"key": key, "content": "private-text"}]}),
        )
    };
    let lookup = |id: &str| ("luggage_job", json!({"job_id": id}));
    let long = format!("private-{}", "x".repeat(121));
    let long_key = format!("private-{}", "x".repeat(1017));
    let mut errors = Vec::new();
    for ((tool, arguments), cause) in [
        (ingest("", "private-key"), "invalid_request_id"),
        (ingest("private- id", "private-key"), "invalid_request_id"),
        (ingest("private-é", "private-key"), "invalid_request_id"),
        (ingest(&long, "private-key"), "invalid_request_id"),
        (ingest("valid", ""), "invalid_source_key"),
        (ingest("valid", "private-\n"), "invalid_source_key"),
        (ingest("valid", &long_key), "invalid_source_key"),
        (lookup(""), "invalid_job_id"),
        (lookup("private-\t"), "invalid_job_id"),
        (lookup(&long), "invalid_job_id"),
    ] {
        let reply = server.tool(tool, arguments);
        assert_eq!(reply["result"]["isError"], true, "{reply}");
        let error = reply["result"]["structuredContent"]["error"].clone();
        assert_eq!(error["code"], "invalid_request");
        assert_eq!(error["cause"], cause);
        assert_eq!(
            error["request_id"].as_str(),
            (cause == "invalid_source_key").then_some("valid")
        );
        assert!(!reply.to_string().contains("private-"), "{reply}");
        errors.push(error);
    }
    let db = Connection::open(&fixture.vault).unwrap();
    let rows: u32 = db
        .query_row(
            "SELECT (SELECT count(*) FROM jobs) + (SELECT count(*) FROM sources)",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(rows, 0);
    let (tool, arguments) = ingest(&"r".repeat(128), &"k".repeat(1024));
    let accepted = server.tool(tool, arguments);
    assert_eq!(accepted["result"]["structuredContent"]["state"], "accepted");
    assert!(!accepted.to_string().contains(TOKEN));
    assert_attributed(&server.stop_and_logs(), &errors);
}
