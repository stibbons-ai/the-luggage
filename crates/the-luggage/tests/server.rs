mod support;

use std::{
    io::{Read, Write},
    net::TcpStream,
    time::Duration,
};

use serde_json::{Value, json};
use support::{Fixture, TOKEN};

#[test]
fn bearer_is_required_on_every_path_before_body_read() {
    let fixture = Fixture::new();
    let server = fixture.start();
    assert!(server.address.ip().is_loopback());
    assert!(fixture.vault.is_file());
    for path in ["/mcp", "/unknown"] {
        for auth in [
            None,
            Some("Bearer wrong"),
            Some("Broken bearer"),
            Some("Bearer two words"),
        ] {
            let response = server.post(path, auth, json!({}));
            assert_eq!(response.status(), 401);
            assert_eq!(response.headers()["www-authenticate"], "Bearer");
            assert_eq!(
                response.json::<Value>().unwrap()["error"]["code"],
                "unauthorized"
            );
        }
        let mut unfinished = TcpStream::connect(server.address).unwrap();
        unfinished
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        write!(unfinished, "POST {path} HTTP/1.1\r\nHost: {}\r\nContent-Length: 4096\r\nConnection: close\r\n\r\n{{", server.address).unwrap();
        let mut response = [0; 128];
        let size = unfinished.read(&mut response).unwrap();
        assert!(
            std::str::from_utf8(&response[..size])
                .unwrap()
                .starts_with("HTTP/1.1 401")
        );
    }
    let result = server.tool("luggage_job", json!({"job_id": "missing"}));
    assert_eq!(
        result["result"]["structuredContent"]["error"]["code"], "job_not_found",
        "{result}"
    );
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
    assert_eq!(submit("private-original"), job);
    let conflict = submit("private-changed");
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
    }
    let logs = server.kill_and_logs();
    let failures = logs
        .iter()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .filter(|event| event["fields"]["message"] == "operation_failed")
        .collect::<Vec<_>>();
    assert_eq!(failures.len(), 5, "{logs:?}");
    let mut ids = std::collections::BTreeSet::new();
    for failure in &failures {
        assert!(ids.insert(failure["fields"]["correlation_id"].as_str().unwrap()));
    }
    assert_eq!(
        failures
            .iter()
            .filter(|event| event["fields"]["cause"] == "source_set_changed")
            .count(),
        1
    );
    for secret in [
        TOKEN,
        "private-source-key",
        "private-original",
        "private-changed",
        "private-value",
    ] {
        assert!(
            !logs.iter().any(|line| line.contains(secret)),
            "redaction failed: {logs:?}"
        );
    }
}
