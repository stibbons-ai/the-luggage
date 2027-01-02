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

fn ingest_peer(
    count: usize,
    mut respond: impl FnMut(usize, &Value) -> (u16, Value) + Send + 'static,
) -> (std::net::SocketAddr, std::sync::mpsc::Receiver<Value>) {
    let listener = run::with_spawn_lock(|| TcpListener::bind("127.0.0.1:0").unwrap());
    let address = listener.local_addr().unwrap();
    let (send, calls) = std::sync::mpsc::channel();
    thread::spawn(move || {
        for index in 0..count {
            let (socket, _) = listener.accept().unwrap();
            let mut socket = BufReader::new(socket);
            let request = read_call(&mut socket);
            let (status, reply) = respond(index, &request);
            send.send(request).unwrap();
            let body = reply.to_string();
            let (body, length) = if reply.is_null() {
                ("{", 20) // 200 dropped partway through its body
            } else {
                (body.as_str(), body.len())
            };
            write!(socket.get_mut(), "HTTP/1.1 {status} Status\r\nContent-Type: application/json\r\nContent-Length: {length}\r\nConnection: close\r\n\r\n{body}").unwrap();
        }
    });
    (address, calls)
}

fn ingest_reply(reply: &Value) -> (u16, Value) {
    (
        200,
        envelope(structured(reply.get("error").is_some(), reply)),
    )
}

fn path_preview(change: Value) -> (u16, Value) {
    ingest_reply(&json!({"schema_version":1,"vault":"work","change":change}))
}

fn path_receipt(request: &Value) -> Value {
    let mut reply = receipt();
    reply["request_id"] = request["params"]["arguments"]["request_id"].clone();
    reply
}

#[test]
fn ingest_stalled_submissions_stop_at_retry_deadline() {
    use std::{io::ErrorKind, process::Stdio, sync::mpsc, time::Instant};

    use crate::paths::{cli, client_config};

    let fixture = Fixture::new();
    let note = fixture.path().join("note.md");
    fs::write(&note, "synthetic").unwrap();
    let listener = run::with_spawn_lock(|| TcpListener::bind("127.0.0.1:0").unwrap());
    listener.set_nonblocking(true).unwrap();
    let config = client_config(&fixture, listener.local_addr().unwrap(), "token");

    let (stop, stopped) = mpsc::channel::<()>();
    let peer = thread::spawn(move || {
        let deadline = Instant::now() + Duration::from_secs(43);
        let mut calls = Vec::new();
        let mut held = Vec::new();
        while Instant::now() < deadline {
            let socket = match listener.accept() {
                Ok((socket, _)) => socket,
                Err(error) if error.kind() == ErrorKind::WouldBlock => {
                    if stopped.recv_timeout(Duration::from_millis(5))
                        != Err(mpsc::RecvTimeoutError::Timeout)
                    {
                        break;
                    }
                    continue;
                }
                Err(error) => panic!("accept: {error}"),
            };
            socket.set_nonblocking(false).unwrap();
            let mut socket = BufReader::new(socket);
            calls.push(read_call(&mut socket));
            if calls.len() == 1 {
                socket
                    .get_mut()
                    .set_write_timeout(Some(Duration::from_secs(3)))
                    .unwrap();
                let (status, reply) = path_preview(Value::Null);
                let body = reply.to_string();
                write!(socket.get_mut(), "HTTP/1.1 {status} Status\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).unwrap();
            } else {
                held.push(socket);
            }
        }
        calls
    });

    let started = Instant::now();
    let mut child = run::spawn(
        cli(&fixture, &config, &note, &["--no-wait"])
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped()),
    );
    run::wait(&mut child, Duration::from_secs(40));
    let elapsed = started.elapsed();
    let output = child.wait_with_output().unwrap();
    drop(stop);
    let calls = peer.join().unwrap();

    assert!(
        (Duration::from_secs(29)..=Duration::from_secs(34)).contains(&elapsed),
        "CLI ended after {elapsed:?}, {} calls: {output:?}",
        calls.len()
    );
    let [preflight, first, second, third] = calls.as_slice() else {
        panic!("expected preflight and three submissions, got {calls:?}");
    };
    assert_eq!(preflight["params"]["arguments"]["dry_run"], true);
    let args = &first["params"]["arguments"];
    assert_eq!(args["path"], json!(note.canonicalize().unwrap()));
    assert_eq!(args["dry_run"], false);
    assert_eq!(second["params"]["arguments"], *args);
    assert_eq!(third["params"]["arguments"], *args);

    assert_eq!(output.status.code(), Some(1), "{output:?}");
    let reply: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(reply["jobs"], json!([]), "{reply}");
    assert_eq!(reply["error"]["cause"], "client_deadline", "{reply}");
    assert_eq!(reply["error"]["effect"], "unknown", "{reply}");
    assert_eq!(reply["error"]["request_id"], args["request_id"], "{reply}");
}

#[test]
fn ingest_observation_retries_overload() {
    use crate::paths::{cli, client_config, result};

    let fixture = Fixture::new();
    let note = fixture.path().join("note.md");
    fs::write(&note, "synthetic").unwrap();
    let mut receipt = Value::Null;
    let (address, _calls) = ingest_peer(4, move |index, request| match index {
        0 => path_preview(Value::Null),
        1 => {
            receipt = path_receipt(request);
            ingest_reply(&receipt)
        }
        2 => (
            503,
            json!({"schema_version":1,"error":{
                "code":"overloaded","operation":"http","cause":"body_pool_full",
                "retryability":"retryable","effect":"not_applied"
            }}),
        ),
        _ => {
            receipt["state"] = json!("succeeded");
            receipt["lexical"] = json!("ready");
            receipt["semantic"] = json!("ready");
            receipt["sources"][0]["lexical"] = json!("ready");
            receipt["sources"][0]["semantic"] = json!("ready");
            ingest_reply(&receipt)
        }
    });
    let config = client_config(&fixture, address, "token");
    let reply = result(&mut cli(&fixture, &config, &note, &[]), 0);
    assert_eq!(reply["state"], "succeeded", "{reply}");
}

#[test]
fn ingest_readable_output_reports_dry_run_counts() {
    use crate::paths::client_config;

    let fixture = Fixture::new();
    let root = fixture.path().join("notes");
    fs::create_dir(&root).unwrap();
    for name in ["a.md", "b.md", "c.md"] {
        fs::write(root.join(name), "synthetic").unwrap();
    }
    let (address, _calls) = ingest_peer(4, |index, _| {
        let changes = [None, Some("new"), Some("new"), Some("modified")];
        path_preview(json!(changes[index]))
    });
    let config = client_config(&fixture, address, "token");
    let output = run::output(
        Command::new(env!("CARGO_BIN_EXE_luggage"))
            .arg("ingest")
            .arg(&root)
            .args(["--dry-run", "--config"])
            .arg(config)
            .env("HOME", fixture.path())
            .env_remove("XDG_CONFIG_HOME"),
    );
    assert_eq!(output.status.code(), Some(0), "{output:?}");
    let stdout = String::from_utf8(output.stdout).unwrap();
    assert!(
        stdout
            .lines()
            .any(|line| line == "Dry run: 2 new, 1 modified, 0 unchanged"),
        "{stdout}"
    );
}

#[test]
fn ingest_readable_output_reports_state_and_escapes_job_path() {
    use crate::paths::client_config;

    let fixture = Fixture::new();
    let note = fixture.path().join("line\nbreak.md");
    fs::write(&note, "synthetic").unwrap();
    let (address, _calls) = ingest_peer(2, |index, request| match index {
        0 => path_preview(Value::Null),
        _ => ingest_reply(&path_receipt(request)),
    });
    let config = client_config(&fixture, address, "token");
    let output = run::output(
        Command::new(env!("CARGO_BIN_EXE_luggage"))
            .arg("ingest")
            .arg(note.canonicalize().unwrap())
            .args(["--no-wait", "--config"])
            .arg(config)
            .env("HOME", fixture.path())
            .env_remove("XDG_CONFIG_HOME"),
    );
    assert_eq!(output.status.code(), Some(3), "{output:?}");
    let stdout = String::from_utf8(output.stdout).unwrap();
    let path = format!(
        "  {}/line\\nbreak.md",
        fixture.path().canonicalize().unwrap().display()
    );
    assert!(
        stdout.lines().any(|line| line == "Ingestion: accepted"),
        "{stdout}"
    );
    assert!(stdout.lines().any(|line| line == path), "{stdout}");
}

#[test]
fn ingest_readable_output_reports_counts_receipt_and_refusal() {
    use crate::paths::client_config;

    let fixture = Fixture::new();
    let root = fixture.path().join("notes");
    fs::create_dir(&root).unwrap();
    for name in ["accepted.md", "refused.jsonl", "excluded.txt"] {
        fs::write(root.join(name), "synthetic").unwrap();
    }
    let job = receipt();
    let job_id = job["job_id"].as_str().unwrap();
    let (address, calls) = ingest_peer(3, |index, request| {
        if index == 0 {
            path_preview(Value::Null)
        } else if request["params"]["arguments"]["path"]
            .as_str()
            .unwrap()
            .ends_with("/refused.jsonl")
        {
            ingest_reply(&path_failure(
                "source_conflict",
                "session_prefix_mismatch",
                "permanent",
                "not_applied",
            ))
        } else {
            ingest_reply(&path_receipt(request))
        }
    });
    let config = client_config(&fixture, address, "token");
    let output = run::output(
        Command::new(env!("CARGO_BIN_EXE_luggage"))
            .arg("ingest")
            .arg(&root)
            .args(["--no-wait", "--config"])
            .arg(config)
            .env("HOME", fixture.path())
            .env_remove("XDG_CONFIG_HOME"),
    );
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    let refused = (0..3)
        .map(|_| calls.recv_timeout(Duration::from_secs(2)).unwrap())
        .find(|call| {
            call["params"]["arguments"]["path"]
                .as_str()
                .unwrap()
                .ends_with("/refused.jsonl")
        })
        .unwrap();
    let id = refused["params"]["arguments"]["request_id"]
        .as_str()
        .unwrap();
    let stdout = String::from_utf8(output.stdout).unwrap();
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(
        stdout
            .lines()
            .any(|line| line == "Vault work: 3 discovered, 1 excluded"),
        "{stdout}"
    );
    assert!(
        stdout.contains(&format!("Job {job_id}: accepted")),
        "{stdout}"
    );
    assert!(
        stderr.contains("source_conflict (session_prefix_mismatch,"),
        "{stderr}"
    );
    assert!(stderr.contains(&format!("request_id: {id}")), "{stderr}");
}

#[test]
fn ingest_observation_keeps_last_valid_receipt_on_immutable_field_changes() {
    use crate::paths::{cli, client_config, result};

    let fixture = Fixture::new();
    let note = fixture.path().join("note.md");
    fs::write(&note, "synthetic").unwrap();
    let mut extra_source = receipt()["sources"][0].clone();
    extra_source["key"] = json!("another");
    for (field, value) in [
        ("/accepted_at_unix_ms", json!(2)),
        ("/sources/0/key", json!("different")),
        ("/sources/0/sha256", json!("cd".repeat(32))),
        ("/sources/0/bytes", json!(4)),
        ("/sources", json!([receipt()["sources"][0], extra_source])),
    ] {
        let mut original = Value::Null;
        let (address, calls) = ingest_peer(3, move |index, request| match index {
            0 => path_preview(Value::Null),
            1 => {
                original = path_receipt(request);
                ingest_reply(&original)
            }
            _ => {
                assert_eq!(request["params"]["arguments"]["job_id"], original["job_id"]);
                let mut changed = with(original.clone(), field, value.clone());
                changed["state"] = json!("succeeded");
                changed["lexical"] = json!("ready");
                changed["semantic"] = json!("ready");
                for source in changed["sources"].as_array_mut().unwrap() {
                    source["lexical"] = json!("ready");
                    source["semantic"] = json!("ready");
                }
                ingest_reply(&changed)
            }
        });
        let config = client_config(&fixture, address, "token");
        let reply = result(&mut cli(&fixture, &config, &note, &[]), 3);
        let sent: Vec<_> = (0..3)
            .map(|_| calls.recv_timeout(Duration::from_secs(2)).unwrap())
            .collect();
        assert_eq!(
            reply["jobs"][0]["receipt"],
            path_receipt(&sent[1]),
            "{field}"
        );
        assert_eq!(reply["state"], "accepted", "{field}");
        assert_eq!(
            reply["error"]["cause"], "invalid_server_response",
            "{field}"
        );
    }
}

#[test]
fn ingest_uncertain_writes_keep_the_original_request_id() {
    use crate::paths::{cli, client_config, result};

    let fixture = Fixture::new();
    let note = fixture.path().join("note.md");
    fs::write(&note, "synthetic").unwrap();
    for scenario in ["truncated", "wrong_vault", "invalid_reply"] {
        let lost_response = scenario == "truncated";
        let count = if lost_response { 3 } else { 2 };
        let (address, calls) = ingest_peer(count, move |index, request| match index {
            0 => path_preview(Value::Null),
            1 if lost_response => (200, Value::Null),
            1 if scenario == "invalid_reply" => (200, json!({})),
            1 => ingest_reply(&with(path_receipt(request), "/vault", json!("wrong"))),
            _ => (
                401,
                json!({"schema_version":1,"error":{
                    "code":"unauthorized","operation":"http","cause":"invalid_bearer",
                    "retryability":"permanent","effect":"not_applied"
                }}),
            ),
        });
        let config = client_config(&fixture, address, "token");
        let reply = result(&mut cli(&fixture, &config, &note, &["--no-wait"]), 1);
        let sent: Vec<_> = (0..count)
            .map(|_| calls.recv_timeout(Duration::from_secs(2)).unwrap())
            .collect();
        let id = &sent[1]["params"]["arguments"]["request_id"];
        assert_ne!(*id, sent[0]["params"]["arguments"]["request_id"]);
        assert_eq!(reply["error"]["effect"], "unknown");
        assert_eq!(reply["error"]["request_id"], *id);
        assert_eq!(
            reply["error"]["cause"],
            if lost_response {
                "invalid_bearer"
            } else {
                "invalid_server_response"
            }
        );
        assert_eq!(reply["jobs"], json!([]));
        if lost_response {
            assert_eq!(
                sent[2]["params"]["arguments"],
                sent[1]["params"]["arguments"]
            );
        }
    }
}

fn path_failure(code: &str, cause: &str, retryability: &str, effect: &str) -> Value {
    json!({"schema_version":1,"error":{
        "code":code,"operation":"ingest","cause":cause,"retryability":retryability,"effect":effect
    }})
}

#[test]
fn ingest_distinguishes_fatal_stops_refusals_and_pending_acceptance() {
    use crate::paths::{cli, client_config, result};

    let fixture = Fixture::new();
    let root = fixture.path().join("notes");
    fs::create_dir(&root).unwrap();
    let paths = ["a.md", "b.md", "c.md"].map(|name| root.join(name));
    for path in &paths {
        fs::write(path, "synthetic").unwrap();
    }
    for (steps, expected_jobs, expected_refusals, fatal, flags) in [
        (
            &["fatal"][..],
            0,
            &[][..],
            Some("storage_other"),
            &["--no-wait"][..],
        ),
        (
            &["accept", "fatal"][..],
            1,
            &[][..],
            Some("storage_other"),
            &["--no-wait"][..],
        ),
        (
            &["accept", "fatal"][..],
            1,
            &[][..],
            Some("storage_other"),
            &[][..],
        ),
        (
            &["accept", "conflict", "size"][..],
            1,
            &["source_conflict", "payload_too_large"][..],
            None,
            &["--no-wait"][..],
        ),
        (
            &["conflict", "size", "accept"][..],
            1,
            &["source_conflict", "payload_too_large"][..],
            None,
            &["--no-wait"][..],
        ),
        (
            &["applied"][..],
            0,
            &[][..],
            Some("write_completed"),
            &["--no-wait"][..],
        ),
    ] {
        let count = steps.len() + 1;
        let (address, calls) = ingest_peer(count, move |index, request| {
            if index == 0 {
                return path_preview(Value::Null);
            }
            ingest_reply(&match steps[index - 1] {
                "accept" => path_receipt(request),
                "conflict" => path_failure(
                    "source_conflict",
                    "session_prefix_mismatch",
                    "permanent",
                    "not_applied",
                ),
                "size" => path_failure(
                    "payload_too_large",
                    "path_too_large",
                    "permanent",
                    "not_applied",
                ),
                "applied" => {
                    path_failure("storage_failed", "write_completed", "retryable", "applied")
                }
                _ => path_failure(
                    "storage_failed",
                    "storage_other",
                    "permanent",
                    "not_applied",
                ),
            })
        });
        let config = client_config(&fixture, address, "token");
        let reply = result(&mut cli(&fixture, &config, &root, flags), 1);
        let sent: Vec<_> = (0..count)
            .map(|_| calls.recv_timeout(Duration::from_secs(2)).unwrap())
            .collect();
        assert!(
            sent.iter()
                .all(|call| call["params"]["name"] == "luggage_ingest")
        );
        for (request, wanted) in sent[1..].iter().zip(&paths) {
            assert_eq!(
                request["params"]["arguments"]["path"],
                json!(wanted.canonicalize().unwrap())
            );
        }
        let jobs = reply["jobs"].as_array().unwrap();
        assert_eq!(jobs.len(), expected_jobs, "{reply}");
        for (index, _) in steps
            .iter()
            .enumerate()
            .filter(|(_, action)| **action == "accept")
        {
            assert_eq!(jobs[0]["receipt"], path_receipt(&sent[index + 1]));
        }
        assert_eq!(
            reply["state"],
            if expected_jobs == 0 {
                "nothing_accepted"
            } else {
                "accepted"
            }
        );
        let refused: Vec<_> = reply["refused"]
            .as_array()
            .unwrap()
            .iter()
            .map(|entry| entry["error"]["code"].as_str().unwrap())
            .collect();
        assert_eq!(refused, expected_refusals);
        let mut refusals = reply["refused"].as_array().unwrap().iter();
        for (step, request) in steps.iter().zip(&sent[1..]) {
            if matches!(*step, "conflict" | "size") {
                assert_eq!(
                    refusals.next().unwrap()["error"]["request_id"],
                    request["params"]["arguments"]["request_id"]
                );
            }
        }
        assert_eq!(reply["error"]["cause"].as_str(), fatal);
        if fatal.is_some() {
            assert_eq!(
                reply["error"]["request_id"],
                sent.last().unwrap()["params"]["arguments"]["request_id"]
            );
        }
        if steps == ["applied"] {
            assert_eq!(reply["error"]["effect"], "applied");
        }
    }
}

#[test]
fn ingest_readable_applied_error_reports_the_sent_id_without_replaying() {
    use crate::paths::client_config;

    let fixture = Fixture::new();
    let note = fixture.path().join("note.md");
    fs::write(&note, "synthetic").unwrap();
    let (address, calls) = ingest_peer(2, |index, _| {
        if index == 0 {
            path_preview(Value::Null)
        } else {
            ingest_reply(&path_failure(
                "storage_failed",
                "write_completed",
                "retryable",
                "applied",
            ))
        }
    });
    let config = client_config(&fixture, address, "token");
    let output = run::output(
        Command::new(env!("CARGO_BIN_EXE_luggage"))
            .arg("ingest")
            .arg(&note)
            .args(["--no-wait", "--config"])
            .arg(config),
    );
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    calls.recv_timeout(Duration::from_secs(2)).unwrap();
    let sent = calls.recv_timeout(Duration::from_secs(2)).unwrap();
    let id = sent["params"]["arguments"]["request_id"].as_str().unwrap();
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(
        stderr.contains("write_completed, retryable, applied"),
        "{stderr}"
    );
    assert!(stderr.contains(&format!("request_id: {id}")), "{stderr}");
    assert!(calls.try_recv().is_err());
}

#[test]
fn ingest_dry_run_replays_request_without_unknown_effect() {
    use crate::paths::{cli, client_config, result};

    let fixture = Fixture::new();
    let note = fixture.path().join("note.md");
    fs::write(&note, "synthetic").unwrap();
    let (address, calls) = ingest_peer(3, |index, _| match index {
        0 => path_preview(Value::Null),
        1 => (200, Value::Null),
        _ => (
            401,
            with(
                path_failure("unauthorized", "invalid_bearer", "permanent", "not_applied"),
                "/error/operation",
                json!("http"),
            ),
        ),
    });
    let config = client_config(&fixture, address, "token");
    let reply = result(&mut cli(&fixture, &config, &note, &["--dry-run"]), 1);
    let first = calls.recv_timeout(Duration::from_secs(2)).unwrap();
    let attempted = calls.recv_timeout(Duration::from_secs(2)).unwrap();
    assert_eq!(
        calls.recv_timeout(Duration::from_secs(2)).unwrap(),
        attempted
    );
    assert_ne!(
        first["params"]["arguments"]["request_id"],
        attempted["params"]["arguments"]["request_id"]
    );
    assert_eq!(reply["error"]["effect"], "not_applied", "{reply}");
    assert_eq!(reply["error"]["cause"], "invalid_bearer");
    assert_eq!(reply["new"], 0);
}

#[test]
fn ingest_dry_run_rejects_mismatched_vault() {
    use crate::paths::{cli, client_config, result};

    let fixture = Fixture::new();
    let note = fixture.path().join("note.md");
    fs::write(&note, "synthetic").unwrap();
    let (address, _calls) = ingest_peer(2, |index, _| {
        if index == 0 {
            path_preview(Value::Null)
        } else {
            ingest_reply(&json!({"schema_version":1,"vault":"another","change":"new"}))
        }
    });
    let config = client_config(&fixture, address, "token");
    let reply = result(&mut cli(&fixture, &config, &note, &["--dry-run"]), 1);
    assert_eq!(reply["error"]["effect"], "not_applied", "{reply}");
    assert_eq!(reply["error"]["cause"], "invalid_server_response");
    assert_eq!(reply["new"], 0);
}

#[test]
fn ingest_readable_output_escapes_paths_and_bad_targets_fail_before_the_peer() {
    use crate::paths::{cli, client_config, result};
    use std::{ffi::OsStr, os::unix::ffi::OsStrExt, path::Path};

    let fixture = Fixture::new();
    let note = fixture.path().join("private-line\nbreak.md");
    fs::write(&note, "synthetic").unwrap();
    let (address, calls) = ingest_peer(2, |index, _| match index {
        0 => path_preview(Value::Null),
        _ => ingest_reply(&path_failure(
            "source_conflict",
            "session_prefix_mismatch",
            "permanent",
            "not_applied",
        )),
    });
    let config = client_config(&fixture, address, "token");

    for args in [
        ["--dry-run", "--dry-run"].as_slice(),
        &["--unknown"],
        &["--config"],
    ] {
        let output = run::output(
            Command::new(env!("CARGO_BIN_EXE_luggage"))
                .arg("ingest")
                .arg(&note)
                .args(args),
        );
        assert_eq!(output.status.code(), Some(2), "{output:?}");
    }
    for (path, cause) in [
        (fixture.path().join("missing.md"), "path_unresolvable"),
        (
            Path::new(OsStr::from_bytes(b"invalid-\xff.md")).to_owned(),
            "path_not_utf8",
        ),
    ] {
        let reply = result(&mut cli(&fixture, &config, &path, &["--dry-run"]), 1);
        assert_eq!(reply["error"]["cause"], cause);
    }
    let output = run::output(
        Command::new(env!("CARGO_BIN_EXE_luggage"))
            .arg("ingest")
            .arg(&note)
            .args(["--no-wait", "--config"])
            .arg(&config),
    );
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    let stdout = String::from_utf8(output.stdout).unwrap();
    assert!(
        stdout.contains("private-line\\nbreak.md: refused"),
        "{stdout}"
    );
    assert!(!stdout.contains("private-line\nbreak.md"), "{stdout}");
    for _ in 0..2 {
        calls.recv_timeout(Duration::from_secs(2)).unwrap();
    }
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

#[test]
fn ingest_refusal_after_a_lost_reply_stops_with_unknown_effect() {
    use crate::paths::{cli, client_config};

    let fixture = Fixture::new();
    let root = fixture.path().join("notes");
    fs::create_dir(&root).unwrap();
    fs::write(root.join("a.jsonl"), "synthetic").unwrap();
    fs::write(root.join("b.md"), "synthetic").unwrap();
    let calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let seen = calls.clone();
    let (address, _calls) = ingest_peer(4, move |index, request| {
        seen.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        match index {
            0 => path_preview(Value::Null),
            1 => (200, Value::Null),
            2 => ingest_reply(&path_failure(
                "invalid_request",
                "unsupported_session_format",
                "permanent",
                "not_applied",
            )),
            _ => {
                let mut receipt = path_receipt(request);
                receipt["state"] = json!("succeeded");
                receipt["lexical"] = json!("ready");
                receipt["semantic"] = json!("ready");
                receipt["sources"][0]["lexical"] = json!("ready");
                receipt["sources"][0]["semantic"] = json!("ready");
                ingest_reply(&receipt)
            }
        }
    });
    let config = client_config(&fixture, address, "token");
    let output = run::output(&mut cli(&fixture, &config, &root, &["--no-wait"]));
    assert_eq!(output.status.code(), Some(1));
    let reply: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(reply["error"]["effect"], "unknown");
    assert_eq!(reply["jobs"], json!([]));
    assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 3);
}
