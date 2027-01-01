use std::{
    fs,
    io::{BufRead, BufReader, Read, Write},
    net::TcpListener,
    process::Command,
    thread,
    time::Duration,
};

use serde_json::{Value, json};

use super::support::{Fixture, job_with_token, lookup, run, search, search_in_mode};

const MARKER: &str = "Private-Marker";

#[test]
fn serve_and_job_load_default_configs_from_home() {
    let fixture = Fixture::new();
    let home = fixture.path();
    let configs = home.join(".config/luggage");
    fs::create_dir_all(&configs).unwrap();
    fs::copy(home.join("server.toml"), configs.join("server.toml")).unwrap();

    let mut command = Command::new(env!("CARGO_BIN_EXE_luggage"));
    let server = Fixture::start_with(command.arg("serve").env("HOME", home));
    assert_ne!(server.address.port(), 7414);
    assert!(fixture.vault.is_file());
    fs::write(
        configs.join("client.toml"),
        format!(
            "url='http://{}/mcp'\ntoken_file='{}'\n",
            server.address,
            home.join("token").display()
        ),
    )
    .unwrap();

    let mut command = Command::new(env!("CARGO_BIN_EXE_luggage"));
    let output = run::output(command.args(["job", "absent", "--json"]).env("HOME", home));
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    assert!(output.stderr.is_empty(), "{output:?}");
    let reply: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(reply["error"]["code"], "job_not_found", "{reply}");
    assert_eq!(reply["error"]["job_id"], "absent", "{reply}");
    super::support::assert_attributed(&server.stop_and_logs(), &[reply["error"].clone()]);
}

/// Serve exactly one tools/call, with the supplied raw response body.
fn peer(status: u16, body: String) -> u16 {
    serve_call(move |_| (status, body))
}

pub(super) fn serve_call(reply: impl FnOnce(Value) -> (u16, String) + Send + 'static) -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    thread::spawn(move || {
        let (stream, _) = listener.accept().unwrap();
        let mut reader = BufReader::new(stream);
        let request = read_call(&mut reader);
        assert_eq!(request["id"], 1);
        let (status, body) = reply(request);
        write!(
            reader.get_mut(),
            "HTTP/1.1 {status} Status\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        ).unwrap();
    });
    port
}

pub(super) fn read_call(reader: &mut BufReader<std::net::TcpStream>) -> Value {
    reader
        .get_mut()
        .set_read_timeout(Some(Duration::from_secs(3)))
        .unwrap();
    let mut line = String::new();
    reader.read_line(&mut line).unwrap();
    assert!(line.starts_with("POST "), "{line:?}");
    let mut length = 0;
    loop {
        line.clear();
        assert_ne!(reader.read_line(&mut line).unwrap(), 0);
        if line == "\r\n" {
            break;
        }
        if let Some(value) = line.to_ascii_lowercase().strip_prefix("content-length:") {
            length = value.trim().parse().unwrap();
        }
    }
    let mut body = vec![0; length];
    reader.read_exact(&mut body).unwrap();
    let call: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(call["method"], "tools/call");
    let tool = call["params"]["name"].as_str().unwrap();
    assert!(
        ["luggage_job", "luggage_search", "luggage_ingest"].contains(&tool),
        "{tool}"
    );
    call
}

fn envelope(mut reply: Value) -> Value {
    reply["jsonrpc"] = json!("2.0");
    reply["id"] = json!(1);
    reply
}

fn structured(is_error: bool, value: &Value) -> Value {
    json!({"result": {"content": [], "isError": is_error, "structuredContent": value}})
}

fn protocol(data: &Value) -> Value {
    json!({"error": {"code": -32603, "message": MARKER, "data": data}})
}

fn receipt() -> Value {
    json!({
        "schema_version": 1, "job_id": "missing", "request_id": "request", "vault": "work",
        "state": "accepted", "lexical": "pending", "semantic": "pending", "accepted_at_unix_ms": 1,
        "sources": [{"key": "a", "sha256": "ab".repeat(32), "bytes": 3, "lexical": "pending", "semantic": "pending"}],
    })
}

fn failure() -> Value {
    json!({"schema_version": 1, "error": {
        "code": "storage_failed", "operation": "job", "cause": "storage_io",
        "retryability": "retryable", "effect": "not_applied", "job_id": "missing",
    }})
}

fn with(mut value: Value, pointer: &str, replacement: Value) -> Value {
    *value.pointer_mut(pointer).unwrap() = replacement;
    value
}

fn without(mut value: Value, parent: &str, field: &str) -> Value {
    let parent = value.pointer_mut(parent).unwrap().as_object_mut().unwrap();
    assert!(parent.remove(field).is_some());
    value
}

#[test]
fn retry_cli_distinguishes_undecoded_replies_from_refusals() {
    use super::support::retry_job;

    let call = |status, body| {
        let port = serve_call(move |request| {
            assert_eq!(
                request["params"]["arguments"],
                json!({"job_id":"missing","retry_failed":true})
            );
            (status, body)
        });
        let result = retry_job(port, "missing");
        assert_eq!(result.status.code(), Some(1));
        serde_json::from_slice::<Value>(&result.stdout).unwrap()["error"].clone()
    };
    for status in [200, 400, 503] {
        let error = call(status, String::new());
        assert_eq!(error["operation"], "retry");
        assert_eq!(error["effect"], "unknown");
    }
    let mut decoded = failure();
    decoded["error"]["operation"] = json!("retry");
    assert_eq!(
        call(200, envelope(structured(true, &decoded)).to_string()),
        decoded["error"]
    );
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let (send, received) = std::sync::mpsc::channel();
    let dropped = thread::spawn(move || {
        let (stream, _) = listener.accept().unwrap();
        send.send(read_call(&mut BufReader::new(stream))).unwrap();
    });
    let disconnected = retry_job(port, "missing");
    assert_eq!(disconnected.status.code(), Some(1));
    assert_eq!(
        received
            .recv_timeout(std::time::Duration::from_secs(3))
            .unwrap()["params"]["arguments"],
        json!({"job_id":"missing","retry_failed":true})
    );
    dropped.join().unwrap();
    let error = &serde_json::from_slice::<Value>(&disconnected.stdout).unwrap()["error"];
    assert_eq!(error["operation"], "retry");
    assert_eq!(error["cause"], "mcp_transport_failed");
    assert_eq!(error["effect"], "unknown");
    let refused = retry_job(0, "missing");
    let error = &serde_json::from_slice::<Value>(&refused.stdout).unwrap()["error"];
    assert_eq!(error["operation"], "retry");
    assert_eq!(error["cause"], "server_unreachable");
    assert_eq!(error["effect"], "not_applied");
}

#[test]
fn transport_failures_keep_their_http_status() {
    for (port, code, operation, cause) in [
        (
            peer(503, String::new()),
            "overloaded",
            "http",
            "server_unavailable",
        ),
        (
            peer(500, String::new()),
            "transport_failed",
            "job",
            "mcp_transport_failed",
        ),
        (0, "transport_failed", "job", "server_unreachable"),
    ] {
        let output = lookup(port, true);
        assert_eq!(output.status.code(), Some(1));
        assert_eq!(
            serde_json::from_slice::<Value>(&output.stdout).unwrap(),
            json!({"schema_version": 1, "error": {
                "code": code, "operation": operation, "cause": cause,
                "retryability": "retryable", "effect": "not_applied",
            }})
        );
    }
}

#[test]
fn malformed_replies_are_refused_without_echoing_them() {
    let source = "/sources/0";
    let receipts = [
        json!({"schema_version": 1, "job_id": "missing", "state": "accepted"}),
        without(receipt(), "", "request_id"),
        without(receipt(), "", "vault"),
        without(receipt(), "", "accepted_at_unix_ms"),
        without(receipt(), "", "sources"),
        without(receipt(), "", "lexical"),
        without(receipt(), source, "lexical"),
        without(receipt(), "", "semantic"),
        without(receipt(), source, "semantic"),
        with(receipt(), "/semantic", json!("ready")),
        with(receipt(), "/sources/0/semantic", json!(MARKER)),
        with(receipt(), "/state", json!("succeeded")),
        with(receipt(), "/lexical", json!("ready")),
        with(receipt(), "/sources/0/lexical", json!(MARKER)),
        without(receipt(), source, "sha256"),
        with(receipt(), "/schema_version", json!(2)),
        with(receipt(), "/state", json!(MARKER)),
        with(receipt(), "/job_id", json!(MARKER)),
        with(receipt(), "/request_id", json!(format!("{MARKER} "))),
        with(receipt(), "/vault", json!(format!("{MARKER}\n"))),
        with(receipt(), "/accepted_at_unix_ms", json!(MARKER)),
        with(receipt(), "/sources", json!([])),
        with(receipt(), "/sources/0/key", json!(format!("{MARKER}\n"))),
        with(receipt(), "/sources/0/sha256", json!(MARKER)),
        with(receipt(), "/sources/0/sha256", json!("AB".repeat(32))),
        with(receipt(), "/sources/0/bytes", json!(-1)),
        failure(),
        json!(MARKER),
    ];
    let failures = [
        json!({"schema_version": 1, "error": {}}),
        json!({"schema_version": 1, "error": MARKER}),
        without(failure(), "/error", "effect"),
        with(failure(), "/schema_version", json!(2)),
        with(failure(), "/error/code", json!(MARKER)),
        with(failure(), "/error/operation", json!(MARKER)),
        with(failure(), "/error/cause", json!(MARKER)),
        with(failure(), "/error/cause", json!("")),
        with(failure(), "/error/cause", json!("a".repeat(65))),
        with(failure(), "/error/retryability", json!(MARKER)),
        with(failure(), "/error/effect", json!(MARKER)),
        with(failure(), "/error/job_id", json!(MARKER)),
        json!(MARKER),
        Value::Null,
        receipt(),
    ];
    let calls = receipts
        .iter()
        .map(|value| structured(false, value))
        .chain(failures.iter().map(|value| structured(true, value)))
        .chain(failures.iter().map(protocol))
        .map(envelope)
        .chain([
            with(envelope(structured(false, &receipt())), "/id", json!(2)),
            with(
                envelope(structured(false, &receipt())),
                "/jsonrpc",
                json!("1.0"),
            ),
            envelope(json!({"result": MARKER})),
            envelope(json!({"error": MARKER})),
        ]);
    for call in calls
        .map(|value| value.to_string())
        .chain([MARKER.to_owned()])
    {
        for json in [true, false] {
            let output = lookup(peer(200, call.clone()), json);
            let text = format!(
                "{}{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
            assert_eq!(output.status.code(), Some(1), "{call}: {text}");
            assert!(text.contains("invalid_server_response"), "{call}: {text}");
            assert!(!text.contains(MARKER), "{call}: {text}");
        }
    }
}

#[test]
fn client_accepts_success_only_for_consistent_source_readiness() {
    let mut reply = receipt();
    for field in [
        "/lexical",
        "/semantic",
        "/sources/0/lexical",
        "/sources/0/semantic",
    ] {
        reply = with(reply, field, json!("ready"));
    }
    let wrongly_accepted = envelope(structured(false, &reply)).to_string();
    let output = lookup(peer(200, wrongly_accepted), true);
    assert_eq!(output.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&output.stdout).contains("invalid_server_response"));

    let succeeded = with(reply, "/state", json!("succeeded"));
    let body = envelope(structured(false, &succeeded)).to_string();
    let output = lookup(peer(200, body.clone()), true);
    assert!(output.status.success());
    assert_eq!(
        serde_json::from_slice::<Value>(&output.stdout).unwrap(),
        succeeded
    );
    let output = lookup(peer(200, body), false);
    assert!(output.status.success());
    let text = String::from_utf8_lossy(&output.stdout);
    assert!(
        text.contains("succeeded") && text.matches("semantic: ready").count() == 2,
        "{text}"
    );
}

#[test]
fn client_checks_each_source_readiness_pair_and_prints_mixed_readiness() {
    for (lexical, semantic, accepted) in [
        ("pending", "pending", true),
        ("pending", "ready", false),
        ("pending", "failed", false),
        ("ready", "pending", true),
        ("ready", "ready", true),
        ("ready", "failed", true),
        ("failed", "pending", false),
        ("failed", "ready", false),
        ("failed", "failed", true),
    ] {
        let mut reply = receipt();
        reply["sources"][0]["lexical"] = json!(lexical);
        reply["sources"][0]["semantic"] = json!(semantic);
        reply["lexical"] = json!(lexical);
        reply["semantic"] = json!(semantic);
        reply["state"] = json!(match (lexical, semantic) {
            ("ready", "ready") => "succeeded",
            ("ready" | "failed", "failed") => "failed",
            _ => "accepted",
        });
        let output = lookup(
            peer(200, envelope(structured(false, &reply)).to_string()),
            true,
        );
        let value: Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(
            output.status.success(),
            accepted,
            "{lexical}/{semantic}: {value}"
        );
        if accepted {
            assert_eq!(value, reply);
        } else {
            assert_eq!(value["error"]["cause"], "invalid_server_response");
        }
    }

    let mut mixed = receipt();
    mixed["lexical"] = json!("ready");
    mixed["sources"][0]["lexical"] = json!("ready");
    let mut second = mixed["sources"][0].clone();
    second["key"] = json!("b");
    second["semantic"] = json!("ready");
    mixed["sources"].as_array_mut().unwrap().push(second);
    let output = lookup(
        peer(200, envelope(structured(false, &mixed)).to_string()),
        false,
    );
    assert!(output.status.success(), "{output:?}");
    let rendered = String::from_utf8(output.stdout).unwrap();
    let lines: Vec<_> = rendered.lines().collect();
    assert!(
        lines[0].starts_with("Job missing: accepted in work")
            && lines[0].ends_with("(lexical: ready; semantic: pending)"),
        "{rendered}"
    );
    assert!(
        lines.iter().any(|line| line.starts_with("  a (")
            && line.ends_with("lexical: ready; semantic: pending)")),
        "{rendered}"
    );
    assert!(
        lines
            .iter()
            .any(|line| line.starts_with("  b (")
                && line.ends_with("lexical: ready; semantic: ready)")),
        "{rendered}"
    );
}

#[test]
fn duplicate_receipt_source_keys_are_refused_in_both_output_modes() {
    for hash in ["ab".repeat(32), "cd".repeat(32)] {
        let reply = with(
            receipt(),
            "/sources",
            json!([
                {"key": "a", "sha256": "ab".repeat(32), "bytes": 3, "lexical": "pending", "semantic": "pending"},
                {"key": "z", "sha256": "ab".repeat(32), "bytes": 3, "lexical": "pending", "semantic": "pending"},
                {"key": "a", "sha256": hash, "bytes": 3, "lexical": "pending", "semantic": "pending"},
            ]),
        );
        let body = envelope(structured(false, &reply)).to_string();
        for json in [true, false] {
            let output = lookup(peer(200, body.clone()), json);
            assert_eq!(output.status.code(), Some(1), "{output:?}");
            if json {
                let error: Value = serde_json::from_slice(&output.stdout).unwrap();
                assert_eq!(error["error"]["cause"], "invalid_server_response");
            } else {
                assert!(output.stdout.is_empty());
                assert!(
                    String::from_utf8_lossy(&output.stderr).contains("invalid_server_response")
                );
            }
        }
    }
}

#[test]
fn peer_controlled_fields_cannot_echo_the_bearer() {
    let hex = "f9".repeat(32);
    let mut cases = Vec::new();
    for (field, token, value) in [
        (
            "/request_id",
            "sample_bearer",
            json!("prefix_sample_bearer_suffix"),
        ),
        ("/vault", "sample_bearer", json!("sample_bearer")),
        ("/sources/0/key", "sample_bearer", json!("sample_bearer")),
        ("/sources/0/sha256", hex.as_str(), json!(hex)),
        ("/accepted_at_unix_ms", "9312", json!(9312)),
        ("/sources/0/bytes", "9312", json!(9312)),
    ] {
        let data = with(receipt(), field, value);
        cases.push((field, token, 200, envelope(structured(false, &data))));
    }
    for (field, token, value) in [
        ("request_id", "sample_bearer", "prefix_sample_bearer"),
        ("operation", "sample_bearer", "sample_bearer"),
        ("cause", hex.as_str(), hex.as_str()),
    ] {
        let mut data = failure();
        data["error"][field] = json!(value);
        cases.extend([
            (field, token, 403, data.clone()),
            (field, token, 200, envelope(protocol(&data))),
            (field, token, 200, envelope(structured(true, &data))),
            (field, token, 503, envelope(protocol(&data))),
        ]);
    }

    let mut failures = Vec::new();
    for (field, token, status, body) in cases {
        for json in [true, false] {
            let port = peer(status, body.to_string());
            let output = job_with_token(
                &format!("http://127.0.0.1:{port}/mcp"),
                "missing",
                json,
                token,
            );
            let stdout = String::from_utf8_lossy(&output.stdout);
            let stderr = String::from_utf8_lossy(&output.stderr);
            let cause = if status == 503 {
                "server_unavailable"
            } else {
                "invalid_server_response"
            };
            if output.status.code() != Some(1)
                || stdout.contains(token)
                || stderr.contains(token)
                || !(if json { stdout } else { stderr }).contains(cause)
            {
                failures.push((field, status, json));
            }
        }
    }
    for token in ["accepted", "missing"] {
        let port = peer(200, envelope(structured(false, &receipt())).to_string());
        let output = job_with_token(
            &format!("http://127.0.0.1:{port}/mcp"),
            "missing",
            true,
            token,
        );
        assert!(output.status.success());
        assert_eq!(
            serde_json::from_slice::<Value>(&output.stdout).unwrap(),
            receipt()
        );
    }
    assert!(failures.is_empty(), "reflections not refused: {failures:?}");
}

#[test]
fn rpc_shape_is_enforced_before_accepting_http_or_tool_replies() {
    let accepted = envelope(structured(false, &receipt()));
    let failed = envelope(protocol(&failure()));
    let tool_failure = envelope(structured(true, &failure()));
    let mut both = failed.clone();
    both["result"] = accepted["result"].clone();
    let mut wrong_version = failure();
    wrong_version["jsonrpc"] = json!("1.0");
    let cases = [
        (
            "foreign id",
            503,
            with(failed.clone(), "/id", json!(999)).to_string(),
        ),
        (
            "duplicate id",
            200,
            accepted
                .to_string()
                .replacen("\"id\":1", "\"id\":999,\"id\":1", 1),
        ),
        ("wrong protocol version", 503, wrong_version.to_string()),
        (
            "null protocol version",
            503,
            with(wrong_version, "/jsonrpc", Value::Null).to_string(),
        ),
        ("both result and error", 503, both.to_string()),
        ("result and null error", 200, {
            let mut payload = accepted.clone();
            payload["error"] = Value::Null;
            payload.to_string()
        }),
        (
            "duplicate receipt member",
            200,
            accepted.to_string().replacen(
                "\"schema_version\":1",
                "\"schema_version\":9,\"schema_version\":1",
                1,
            ),
        ),
        (
            "duplicate RPC failure member",
            503,
            failed.to_string().replacen(
                "\"cause\":\"storage_io\"",
                "\"cause\":\"wrong\",\"cause\":\"storage_io\"",
                1,
            ),
        ),
        (
            "duplicate tool failure member",
            200,
            tool_failure.to_string().replacen(
                "\"cause\":\"storage_io\"",
                "\"cause\":\"wrong\",\"cause\":\"storage_io\"",
                1,
            ),
        ),
        (
            "duplicate HTTP failure member",
            503,
            failure().to_string().replacen(
                "\"cause\":\"storage_io\"",
                "\"cause\":\"wrong\",\"cause\":\"storage_io\"",
                1,
            ),
        ),
        ("success with error status", 503, accepted.to_string()),
    ];
    let mut failures = Vec::new();
    for (case, status, body) in cases {
        let output = lookup(peer(status, body), true);
        let reply: Value = serde_json::from_slice(&output.stdout).unwrap();
        let cause = if status == 503 {
            "server_unavailable"
        } else {
            "invalid_server_response"
        };
        if output.status.code() != Some(1) || reply["error"]["cause"] != cause {
            failures.push((case, reply));
        }
    }
    assert!(
        failures.is_empty(),
        "wrong response decisions: {failures:?}"
    );
}

#[test]
fn additive_reply_fields_are_dropped() {
    let mut accepted = receipt();
    accepted["later"] = json!(MARKER);
    accepted["sources"][0]["later"] = json!(MARKER);
    let mut failed = failure();
    failed["error"]["later"] = json!(MARKER);
    for (status, call, exit, expected) in [
        (200, structured(false, &accepted), 0, receipt()),
        (200, structured(true, &failed), 1, failure()),
        (200, protocol(&failed), 1, failure()),
        (500, protocol(&failed), 1, failure()),
    ] {
        let output = lookup(peer(status, envelope(call).to_string()), true);
        assert_eq!(output.status.code(), Some(exit));
        assert_eq!(
            serde_json::from_slice::<Value>(&output.stdout).unwrap(),
            expected
        );
    }
}

#[test]
fn invalid_degradation_and_match_method_combinations_are_refused() {
    let degraded = json!({"code":"semantic_search_unavailable","cause":"embedding_connect","retryability":"retryable"});
    let hit = json!({"source":{"key":"notes","sha256":"ab".repeat(32),"type":"markdown"},
        "heading":null,"position":0,"recorded_at_unix_ms":1,"excerpt":"passage","match_methods":["lexical"]});
    for (mode, degradation, path, value) in [
        (
            "hybrid",
            degraded.clone(),
            "/degraded/code",
            json!("internal"),
        ),
        (
            "hybrid",
            degraded.clone(),
            "/degraded/cause",
            json!("not an identifier"),
        ),
        (
            "hybrid",
            degraded.clone(),
            "/degraded/retryability",
            json!("maybe"),
        ),
        (
            "lexical",
            Value::Null,
            "/hits/0/match_methods",
            json!(["semantic"]),
        ),
        (
            "semantic",
            Value::Null,
            "/hits/0/match_methods",
            json!(["lexical"]),
        ),
        (
            "semantic",
            Value::Null,
            "/hits/0/match_methods",
            json!(["semantic", "semantic"]),
        ),
        (
            "hybrid",
            degraded,
            "/hits/0/match_methods",
            json!(["semantic"]),
        ),
    ] {
        let mut reply = json!({"schema_version":1,"vault":"work","mode":mode,
            "degraded":degradation,"hits":[hit],"omitted_hits":0});
        *reply.pointer_mut(path).unwrap() = value;
        let port = peer(200, envelope(structured(false, &reply)).to_string());
        let output = search_in_mode(port, "text", "token", mode);
        assert_eq!(output.status.code(), Some(1), "{mode} {path}: {output:?}");
        let failure: Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(
            failure["error"]["cause"], "invalid_server_response",
            "{mode} {path}"
        );
    }
}

#[test]
fn malformed_or_bearer_echoing_search_replies_are_refused() {
    let token = "cafe";
    let hit = json!({"source": {"key": "a", "sha256": "ab".repeat(32), "type":"markdown"}, "heading": null,
        "position": 0, "recorded_at_unix_ms":1, "excerpt": "text", "match_methods": ["lexical"]});
    let good = json!({"schema_version": 1, "vault": "work", "mode": "lexical",
        "degraded":null, "hits": [hit], "omitted_hits":0});
    for (path, value, valid) in [
        ("/hits/0/heading", json!("x".repeat(512)), true),
        ("/hits/0/heading", json!("x".repeat(513)), false),
        ("/hits/0/excerpt", json!("x".repeat(512)), true),
        ("/hits/0/excerpt", json!("x".repeat(513)), false),
        ("/hits/0/excerpt", json!(format!("private-{token}")), true),
        ("/hits/0/heading", json!(format!("private-{token}")), true),
        ("/hits/0/source/type", json!("unknown"), false),
        ("/hits/0/source/type", json!("session"), true),
        ("/hits/0/recorded_at_unix_ms", json!(-1), false),
        ("/omitted_hits", json!(10), false),
        ("/omitted_hits", json!(9), true),
        (
            "/degraded",
            json!({"code":"semantic_search_unavailable","cause":"embedding_connect","retryability":"retryable"}),
            false,
        ),
        ("/schema_version", json!(2), false),
        ("/mode", json!("hybrid"), false),
        ("/vault", json!(" "), false),
        ("/vault", json!(format!("private-{token}")), false),
        ("/hits/0/source/key", json!("bad\nkey"), false),
        (
            "/hits/0/source/key",
            json!(format!("private-{token}")),
            false,
        ),
        ("/hits/0/source/sha256", json!("zz".repeat(32)), false),
        ("/hits/0/source/sha256", json!(token.repeat(16)), false),
        ("/hits/0/position", json!(-1), false),
        ("/hits/0/position", json!("0"), false),
        ("/hits/0/excerpt", json!(""), false),
        ("/hits/0/match_methods", json!([]), false),
        ("/hits/0/match_methods", json!(["hybrid"]), false),
        (
            "/hits/0/match_methods",
            json!(["lexical", "lexical"]),
            false,
        ),
        ("/hits", json!([&hit, &hit]), false),
        (
            "/hits",
            json!(
                (0..11)
                    .map(|position| {
                        let mut next = hit.clone();
                        next["position"] = json!(position);
                        next
                    })
                    .collect::<Vec<_>>()
            ),
            false,
        ),
    ] {
        let mut reply = good.clone();
        *reply.pointer_mut(path).unwrap() = value;
        let port = peer(200, envelope(structured(false, &reply)).to_string());
        let output = search(port, "text", token);
        assert_eq!(
            output.status.code(),
            Some(i32::from(!valid)),
            "{path}: {output:?}"
        );
        let printed: Value = serde_json::from_slice(&output.stdout).unwrap();
        if valid {
            assert_eq!(printed, reply);
        } else {
            assert_eq!(
                printed["error"]["cause"], "invalid_server_response",
                "{path}"
            );
            assert!(output.stderr.is_empty());
            assert!(!printed.to_string().contains(token));
        }
    }
}
