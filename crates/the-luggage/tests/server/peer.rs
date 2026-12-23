use std::{
    io::{BufRead, BufReader, Read, Write},
    net::TcpListener,
    thread,
    time::{Duration, Instant},
};

use serde_json::{Value, json};

use super::support::lookup;

const MARKER: &str = "Private-Marker";

/// Answers every POST on its own connection. `call` is the body of the tool reply without its ID.
fn peer(init_status: u16, call_status: u16, call: Value, mut exchanges: usize) -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let port = listener.local_addr().unwrap().port();
    thread::spawn(move || {
        let deadline = Instant::now() + Duration::from_secs(5);
        while exchanges > 0 && Instant::now() < deadline {
            let stream = match listener.accept() {
                Ok((stream, _)) => stream,
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                    thread::sleep(Duration::from_millis(1));
                    continue;
                }
                Err(error) => panic!("accept: {error}"),
            };
            stream.set_nonblocking(false).unwrap();
            stream
                .set_write_timeout(Some(Duration::from_secs(2)))
                .unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(2)))
                .unwrap();
            let mut reader = BufReader::new(stream);
            let mut length = 0;
            let mut line = String::new();
            while reader.read_line(&mut line).is_ok_and(|size| size > 2) {
                if let Some(value) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                    length = value.trim().parse().unwrap();
                }
                line.clear();
            }
            let mut body = vec![0; length];
            if reader.read_exact(&mut body).is_err() {
                continue;
            }
            let request = serde_json::from_slice::<Value>(&body).unwrap_or_default();
            let (status, mut reply) = match request["method"].as_str() {
                Some("initialize") => (
                    init_status,
                    json!({"result": {
                        "protocolVersion": request["params"]["protocolVersion"],
                        "capabilities": {},
                        "serverInfo": {"name": "peer", "version": "1"},
                    }}),
                ),
                Some("tools/call") => (call_status, call.clone()),
                _ => (202, Value::Null),
            };
            if request["method"] == "tools/call" || status == 503 {
                exchanges -= 1;
            }
            let mut text = String::new();
            if status == 200 {
                reply["jsonrpc"] = json!("2.0");
                reply["id"] = request["id"].clone();
                text = reply.to_string();
            }
            let _ = write!(
                reader.get_mut(),
                "HTTP/1.1 {status} Status\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{text}",
                text.len()
            );
        }
    });
    port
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
        "state": "accepted", "accepted_at_unix_ms": 1,
        "sources": [{"key": "a", "sha256": "ab".repeat(32), "bytes": 3}],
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
fn transport_failures_keep_their_http_status() {
    let closed = {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.local_addr().unwrap().port()
    };
    for (port, code, operation, cause) in [
        (
            peer(503, 200, Value::Null, 1),
            "overloaded",
            "http",
            "server_unavailable",
        ),
        (
            peer(200, 503, Value::Null, 1),
            "overloaded",
            "http",
            "server_unavailable",
        ),
        (closed, "transport_failed", "job", "server_unreachable"),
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
        .chain(failures.iter().map(protocol));
    for call in calls {
        let port = peer(200, 200, call.clone(), 2);
        for json in [true, false] {
            let output = lookup(port, json);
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
fn duplicate_receipt_source_keys_are_refused_in_both_output_modes() {
    for hash in ["ab".repeat(32), "cd".repeat(32)] {
        let reply = with(
            receipt(),
            "/sources",
            json!([
                {"key": "a", "sha256": "ab".repeat(32), "bytes": 3},
                {"key": "z", "sha256": "ab".repeat(32), "bytes": 3},
                {"key": "a", "sha256": hash, "bytes": 3},
            ]),
        );
        let port = peer(200, 200, structured(false, &reply), 2);
        for json in [true, false] {
            let output = lookup(port, json);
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
fn additive_reply_fields_are_dropped() {
    let mut accepted = receipt();
    accepted["later"] = json!(MARKER);
    accepted["sources"][0]["later"] = json!(MARKER);
    let mut failed = failure();
    failed["error"]["later"] = json!(MARKER);
    for (call, exit, expected) in [
        (structured(false, &accepted), 0, receipt()),
        (structured(true, &failed), 1, failure()),
        (protocol(&failed), 1, failure()),
    ] {
        let output = lookup(peer(200, 200, call, 1), true);
        assert_eq!(output.status.code(), Some(exit));
        assert_eq!(
            serde_json::from_slice::<Value>(&output.stdout).unwrap(),
            expected
        );
    }
}
