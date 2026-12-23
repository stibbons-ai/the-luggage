#[path = "server/resilience.rs"]
mod resilience;
mod support;

use std::{
    fs,
    io::{Read, Write},
    net::{TcpListener, TcpStream},
    process::Command,
    time::Duration,
};

use serde_json::{Value, json};
use support::{Fixture, TOKEN};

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
            .env_remove("no_proxy")
            .output()
            .unwrap()
    };
    for (id, exit) in [(id, 0), ("absent", 1), ("bad id", 1)] {
        let tool = server.tool("luggage_job", json!({"job_id":id}));
        let cli = run(id, true, TOKEN);
        assert_eq!(cli.status.code(), Some(exit), "{cli:?}");
        assert!(cli.stderr.is_empty(), "{cli:?}");
        assert_eq!(
            serde_json::from_slice::<Value>(&cli.stdout).unwrap(),
            tool["result"]["structuredContent"]
        );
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
