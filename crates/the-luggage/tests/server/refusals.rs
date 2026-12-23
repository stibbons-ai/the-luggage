use std::io::{BufReader, Read, Write};

use reqwest::Method;
use rusqlite::Connection;
use serde_json::{Value, json};

use super::{
    resilience::{raw, status},
    support::{Fixture, TOKEN, assert_attributed, job},
};

fn refusal(mut stream: BufReader<std::net::TcpStream>) -> (u16, Value) {
    let status = status(&mut stream);
    let mut body = String::new();
    stream.read_to_string(&mut body).unwrap();
    let mut reply = serde_json::from_str::<Value>(&body).unwrap();
    (status, reply["error"].take())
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
            "mcp_request_rejected",
        ),
        (
            server
                .request(Method::POST, "/mcp")
                .header("origin", "http://private-origin.example"),
            403,
            "mcp_request_rejected",
        ),
        (
            server.request(Method::GET, "/mcp"),
            405,
            "mcp_request_rejected",
        ),
        (
            server.request(Method::PUT, "/mcp"),
            405,
            "mcp_request_rejected",
        ),
    ] {
        let response = request.json(&json!({"private-body": 1})).send().unwrap();
        assert_eq!(response.status(), status);
        assert_eq!(response.headers().contains_key("allow"), status == 405);
        let error = response.json::<Value>().unwrap()["error"].take();
        assert_eq!(error["code"], "invalid_request");
        assert_eq!(error["cause"], cause);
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
        let (actual, error) = refusal(stream);
        assert_eq!(actual, status);
        assert_eq!(error["code"], code);
        assert_eq!(error["cause"], cause);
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
fn full_small_pool_and_shutdown_refuse_uploads_with_their_own_cause() {
    let fixture = Fixture::new();
    let mut server = fixture.start();
    let framing = "Content-Length: 100\r\nExpect: 100-continue\r\n";
    let stalled = (0..8)
        .map(|_| {
            let mut stream = raw(&server, framing);
            assert_eq!(status(&mut stream), 100);
            stream
        })
        .collect::<Vec<_>>();
    let (code, full) = refusal(raw(&server, framing));
    assert_eq!((code, &full["cause"]), (503, &json!("body_pool_full")));
    assert_eq!(full["code"], "overloaded");
    let mut errors = vec![full];
    server.signal_term();
    for stream in stalled {
        let (code, stopping) = refusal(stream);
        assert_eq!((code, &stopping["cause"]), (503, &json!("server_stopping")));
        errors.push(stopping);
    }
    server.wait_for_shutdown();
    assert_attributed(&server.seen, &errors);
}

#[test]
fn read_failures_keep_distinct_causes_over_mcp_and_cli() {
    let fixture = Fixture::new();
    let server = fixture.start();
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
    let db = Connection::open(&fixture.vault).unwrap();
    assert_eq!(
        db.execute(
            "INSERT INTO job_revisions SELECT ?1, revision_id FROM job_revisions WHERE job_id=?2",
            [&second, &first],
        )
        .unwrap(),
        1
    );
    let mut errors = Vec::new();
    let mut assert_failure = |id: &str, cause: &str| {
        let tool = server.tool("luggage_job", json!({"job_id": id}));
        assert_eq!(tool["result"]["isError"], true, "{tool}");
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
    assert_attributed(&server.stop_and_logs(), &errors);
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
