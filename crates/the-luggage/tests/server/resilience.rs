use std::{
    fs,
    io::{BufRead, BufReader, Read, Write},
    net::{SocketAddr, TcpListener, TcpStream},
    os::unix::process::ExitStatusExt,
    process::{Command, Stdio},
    sync::mpsc,
    thread,
    time::{Duration, Instant, SystemTime},
};

use rusqlite::Connection;
use serde_json::{Value, json};

use super::{
    receipt_identity,
    refusals::refusal,
    support::{Fixture, Server, TOKEN, lookup, run, tool_request},
};

pub(super) fn raw(server: &Server, framing: &str) -> BufReader<TcpStream> {
    upload(server, framing, true)
}

fn upload(server: &Server, framing: &str, authorized: bool) -> BufReader<TcpStream> {
    let mut stream = TcpStream::connect_timeout(&server.address, Duration::from_secs(2)).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(3)))
        .unwrap();
    stream
        .set_write_timeout(Some(Duration::from_secs(3)))
        .unwrap();
    let authorization = if authorized {
        format!("Authorization: Bearer {TOKEN}\r\n")
    } else {
        String::new()
    };
    write!(stream, "POST /mcp HTTP/1.1\r\nHost: {}\r\n{authorization}Accept: application/json, text/event-stream\r\nContent-Type: application/json\r\nConnection: close\r\n{framing}\r\n", server.address).unwrap();
    BufReader::new(stream)
}

pub(super) fn status(stream: &mut BufReader<TcpStream>) -> u16 {
    let mut line = String::new();
    stream.read_line(&mut line).unwrap();
    let code = line
        .split_whitespace()
        .nth(1)
        .unwrap_or_default()
        .parse()
        .unwrap_or_else(|_| panic!("expected HTTP status line, got {line:?}"));
    loop {
        line.clear();
        assert_ne!(stream.read_line(&mut line).unwrap(), 0);
        if line == "\r\n" {
            break;
        }
    }
    code
}

fn input(request: &str) -> Value {
    json!({"request_id":request,"sources":[{"key":"example","content":"original: Grüße\n"}]})
}

fn lose_committed_response(server: &Server, request: &str) {
    let body = tool_request("luggage_ingest", input(request)).to_string();
    let mut stream = raw(server, &format!("Content-Length: {}\r\n", body.len()));
    stream.get_mut().write_all(body.as_bytes()).unwrap();
    // Headers follow commit. Never consume the receipt or its job ID.
    assert_eq!(status(&mut stream), 200);
}

fn assert_start_refused(fixture: &Fixture, error: Value) {
    let output = run::output(&mut fixture.command());
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    let stderr = String::from_utf8(output.stderr).unwrap();
    let logs = stderr.lines().map(str::to_owned).collect::<Vec<_>>();
    super::support::assert_attributed(&logs, &[error]);
    assert!(!stderr.contains("server_ready"), "{stderr}");
}

#[test]
fn second_server_cannot_take_live_vault_work() {
    let fixture = Fixture::new();
    let server = fixture.start();
    let db = Connection::open(&fixture.vault).unwrap();
    let submit = |args| {
        let reply = server.tool("luggage_ingest", args);
        let job = &reply["result"]["structuredContent"];
        assert_eq!(job["state"], "accepted", "{reply}");
        job["job_id"].as_str().unwrap().to_owned()
    };
    let seed = submit(json!({
        "request_id": "seed-revision",
        "sources": [{"key":"note", "content":"Original Markdown"}],
    }));
    server.ready(&seed);
    let revision = || -> (String, Option<String>, Option<String>, i64, i64) {
        db.query_row(
            "SELECT status, executor_id, queue_name, recovery_attempts, updated_at
             FROM workflow_status WHERE workflow_uuid='revision-1'",
            [],
            |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                ))
            },
        )
        .unwrap()
    };
    // Readiness precedes Durare's final checkpoint. Let the live executor finish first.
    let deadline = Instant::now() + Duration::from_secs(30);
    while revision().0 != "SUCCESS" {
        assert!(Instant::now() < deadline, "seed workflow did not finish");
        thread::sleep(Duration::from_millis(20));
    }
    assert_eq!(db.execute(
        "UPDATE workflow_status SET status='PENDING', executor_id='local', queue_name=NULL WHERE workflow_uuid='revision-1'",
        [],
    ).unwrap(), 1);
    let pending = revision();
    // Hold starts rather than rely on a backlog that might drain before the refusals.
    db.execute_batch(
        "CREATE TRIGGER hold_start BEFORE INSERT ON workflow_status
         BEGIN SELECT RAISE(ABORT, 'hold start'); END;",
    )
    .unwrap();

    let backlog = submit(input("backlog"));
    let other = Fixture::new();
    let config = fixture.path().join("server.toml");
    let text = fs::read_to_string(&config).unwrap();
    fs::write(other.path().join("server.toml"), &text).unwrap();
    fs::write(
        config,
        text.replace("127.0.0.1:0", &server.address.to_string()),
    )
    .unwrap();
    for contender in [&fixture, &other] {
        assert_start_refused(
            contender,
            json!({
                "code": "storage_failed", "operation": "open_vault", "cause": "vault_in_use",
                "retryability": "retryable", "effect": "not_applied",
            }),
        );
        assert_eq!(revision(), pending, "refused server changed revision-1");
        let reply = server.tool("luggage_job", json!({"job_id": backlog}));
        assert_eq!(reply["result"]["structuredContent"]["lexical"], "pending");
    }
    db.execute_batch("DROP TRIGGER hold_start").unwrap();
    server.ready(&backlog);
    server.ready(&submit(input("after-refusal")));
}

#[test]
fn taken_port_does_not_initialize_durare() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let fixture = Fixture::new();
    let config = fixture.path().join("server.toml");
    let text = fs::read_to_string(&config)
        .unwrap()
        .replace("127.0.0.1:0", &listener.local_addr().unwrap().to_string());
    fs::write(config, text).unwrap();

    assert_start_refused(
        &fixture,
        json!({
            "code": "internal", "operation": "serve", "cause": "listen_failed",
            "retryability": "permanent", "effect": "not_applied",
        }),
    );
    let db = Connection::open(&fixture.vault).unwrap();
    let exists: bool = db
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='workflow_status')",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert!(!exists, "Durare initialized before binding the listener");
}

#[test]
fn lost_ack_and_sigkill_preserve_one_job_and_original_bytes() {
    let fixture = Fixture::new();
    let mut server = fixture.start();
    lose_committed_response(&server, "proved-commit");
    let db = Connection::open(&fixture.vault).unwrap();
    let before: String = db
        .query_row(
            "SELECT id FROM jobs WHERE request_id='proved-commit'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    let original: Vec<u8> = db
        .query_row("SELECT original FROM originals", [], |row| row.get(0))
        .unwrap();
    assert_eq!(original, "original: Grüße\n".as_bytes());
    drop(db);
    server.child.kill().unwrap();
    assert_eq!(
        run::wait(&mut server.child, Duration::from_secs(2)).signal(),
        Some(9)
    );
    drop(server);
    let server = fixture.start();
    let job = server.tool("luggage_job", json!({"job_id":before}));
    let job = &job["result"]["structuredContent"];
    assert_eq!(job["state"], "accepted");
    assert_eq!(
        receipt_identity(
            &server.tool("luggage_ingest", input("proved-commit"))["result"]["structuredContent"]
        ),
        receipt_identity(job)
    );
    let db = Connection::open(&fixture.vault).unwrap();
    assert_eq!(
        db.query_row("SELECT original FROM originals", [], |row| row
            .get::<_, Vec<u8>>(0))
            .unwrap(),
        original
    );
}

#[test]
fn receipt_reports_the_configured_vault_and_acceptance_time() {
    let fixture = Fixture::new();
    let config = fixture.path().join("server.toml");
    let text = fs::read_to_string(&config)
        .unwrap()
        .replace("[vaults.work]", "[vaults.receipts]");
    fs::write(config, text).unwrap();
    let server = fixture.start();

    let now = || i64::try_from(SystemTime::UNIX_EPOCH.elapsed().unwrap().as_millis()).unwrap();
    let before = now();
    let reply = server.tool("luggage_ingest", input("time"));
    let after = now();
    let receipt = &reply["result"]["structuredContent"];
    assert_eq!(receipt["vault"], "receipts", "{reply}");
    let accepted = receipt["accepted_at_unix_ms"].as_i64().unwrap();
    assert!((before - 1..=after).contains(&accepted), "{receipt}");
}

#[test]
fn vault_creation_is_logged_once_and_not_on_reopen() {
    let fixture = Fixture::new();
    let creation_events = |logs: Vec<String>| {
        logs.iter()
            .filter(|line| {
                serde_json::from_str::<Value>(line).unwrap()["fields"]["message"] == "vault_created"
            })
            .count()
    };
    assert_eq!(creation_events(fixture.start().stop_and_logs()), 1);
    assert_eq!(creation_events(fixture.start().stop_and_logs()), 0);
}

#[test]
fn overlapping_submissions_status_reads_and_cli_succeed() {
    fn parallel<T: Send>(call: impl Fn(usize) -> T + Sync) -> Vec<T> {
        let start = std::sync::Barrier::new(8);
        thread::scope(|scope| {
            let start = &start;
            let call = &call;
            (0..8)
                .map(|index| {
                    scope.spawn(move || {
                        start.wait();
                        call(index)
                    })
                })
                .collect::<Vec<_>>()
                .into_iter()
                .map(|call| call.join().unwrap())
                .collect()
        })
    }

    let fixture = Fixture::new();
    let server = fixture.start();
    let port = server.address.port();
    let client = reqwest::blocking::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(8))
        .build()
        .unwrap();
    let url = format!("http://{}/mcp", server.address);
    let tool = |name, args| {
        client
            .post(&url)
            .bearer_auth(TOKEN)
            .header("accept", "application/json, text/event-stream")
            .json(&tool_request(name, args))
            .send()
            .unwrap()
            .json::<Value>()
            .unwrap()
    };
    let submit = |id: &str| {
        let reply = tool("luggage_ingest", input(id));
        let receipt = &reply["result"]["structuredContent"];
        assert_eq!(receipt["state"], "accepted", "{reply}");
        receipt.clone()
    };
    let distinct = parallel(|i| submit(&format!("parallel-{i}")));
    assert_eq!(
        distinct
            .iter()
            .map(|job| job["job_id"].as_str().unwrap())
            .collect::<std::collections::BTreeSet<_>>()
            .len(),
        8
    );
    let same = parallel(|_| submit("shared"));
    let identity = receipt_identity(&same[0]);
    assert!(same.iter().all(|job| receipt_identity(job) == identity));

    parallel(|i| {
        let expected = &distinct[i];
        let reply = tool("luggage_job", json!({"job_id": expected["job_id"]}));
        assert_eq!(
            receipt_identity(&reply["result"]["structuredContent"]),
            receipt_identity(expected)
        );
    });
    parallel(|i| {
        let expected = &distinct[i];
        let cli = super::support::job(port, expected["job_id"].as_str().unwrap(), true);
        assert!(cli.status.success(), "{cli:?}");
        assert_eq!(
            receipt_identity(&serde_json::from_slice::<Value>(&cli.stdout).unwrap()),
            receipt_identity(expected)
        );
    });
}

#[test]
fn locked_vault_returns_no_acceptance_but_status_still_works() {
    let fixture = Fixture::new();
    let server = fixture.start();
    let accepted =
        server.tool("luggage_ingest", input("first"))["result"]["structuredContent"].clone();
    let db = Connection::open(&fixture.vault).unwrap();
    db.execute_batch("BEGIN IMMEDIATE").unwrap();
    assert_eq!(
        receipt_identity(
            &server.tool("luggage_job", json!({"job_id":accepted["job_id"]}))["result"]["structuredContent"]
        ),
        receipt_identity(&accepted)
    );
    let failed = server.tool("luggage_ingest", input("blocked"));
    assert_eq!(failed["result"]["isError"], true);
    assert_eq!(
        failed["result"]["structuredContent"]["error"],
        json!({"code":"storage_failed", "operation":"ingest", "cause":"storage_busy", "retryability":"retryable", "effect":"not_applied", "request_id":"blocked"})
    );
    assert_eq!(
        db.query_row("SELECT count(*) FROM jobs", [], |row| row.get::<_, u32>(0))
            .unwrap(),
        1
    );
}

#[test]
fn stalled_large_uploads_leave_small_requests_and_sigterm_responsive() {
    let fixture = Fixture::new();
    let mut server = fixture.start();
    let first =
        server.tool("luggage_ingest", input("first"))["result"]["structuredContent"].clone();
    let framing = "Content-Length: 131072\r\nExpect: 100-continue\r\n";
    let mut a = raw(&server, framing);
    let mut b = raw(&server, framing);
    assert_eq!(status(&mut a), 100);
    assert_eq!(status(&mut b), 100);
    assert_eq!(status(&mut raw(&server, framing)), 503);
    assert_eq!(
        receipt_identity(
            &server.tool("luggage_job", json!({"job_id":first["job_id"]}))["result"]["structuredContent"]
        ),
        receipt_identity(&first)
    );
    assert_eq!(
        server.tool("luggage_ingest", input("second"))["result"]["structuredContent"]["state"],
        "accepted"
    );
    server.terminate();
    drop((a, b));
}

#[test]
fn early_refusals_close_unread_bodies_but_allow_empty_request_reuse() {
    let fixture = Fixture::new();
    let server = fixture.start();
    let connect = || {
        let stream = TcpStream::connect_timeout(&server.address, Duration::from_secs(2)).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        stream
            .set_write_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        BufReader::new(stream)
    };
    for (length, authorized, code) in [(100, false, 401), (33554433, true, 413)] {
        let mut stream = connect();
        let auth = if authorized {
            format!("Authorization: Bearer {TOKEN}\r\n")
        } else {
            String::new()
        };
        write!(
            stream.get_mut(),
            "POST /mcp HTTP/1.1\r\nHost: {}\r\n{auth}Content-Length: {length}\r\nExpect: 100-continue\r\n\r\n",
            server.address,
        )
        .unwrap();
        let mut reply = String::new();
        stream.read_to_string(&mut reply).unwrap(); // EOF with no body sent.
        let (headers, _) = reply.split_once("\r\n\r\n").unwrap();
        assert!(headers.starts_with(&format!("HTTP/1.1 {code} ")), "{reply}");
        assert!(
            headers
                .lines()
                .any(|line| line.eq_ignore_ascii_case("connection: close")),
            "{reply}"
        );
    }

    let mut stream = connect();
    for _ in 0..2 {
        write!(
            stream.get_mut(),
            "POST /mcp HTTP/1.1\r\nHost: {}\r\nContent-Length: 0\r\n\r\n",
            server.address,
        )
        .unwrap();
        let mut line = String::new();
        stream.read_line(&mut line).unwrap();
        assert!(line.starts_with("HTTP/1.1 401 "), "{line}");
        let mut length = None;
        loop {
            line.clear();
            assert_ne!(stream.read_line(&mut line).unwrap(), 0);
            if line == "\r\n" {
                break;
            }
            assert!(!line.eq_ignore_ascii_case("connection: close\r\n"));
            if let Some(value) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                length = Some(value.trim().parse().unwrap());
            }
        }
        stream.read_exact(&mut vec![0; length.unwrap()]).unwrap();
    }
}

#[test]
fn write_before_read_gets_complete_upload_refusals() {
    let fixture = Fixture::new();
    let server = fixture.start();
    let data = vec![b'x'; 1024 * 1024];
    let send = |mib, authorized, code, cause, retryability| {
        let framing = format!("Content-Length: {}\r\n", mib * data.len());
        let mut stream = upload(&server, &framing, authorized);
        for _ in 0..mib {
            stream.get_mut().write_all(&data).unwrap();
        }
        stream
            .get_mut()
            .shutdown(std::net::Shutdown::Write)
            .unwrap();
        assert_eq!(status(&mut stream), code);
        let mut body = String::new();
        stream.read_to_string(&mut body).unwrap();
        let reply: Value = serde_json::from_str(&body).unwrap();
        assert_eq!(reply["error"]["cause"], cause);
        assert_eq!(reply["error"]["retryability"], retryability, "{cause}");
        assert_eq!(reply["error"]["effect"], "not_applied", "{cause}");
    };
    send(5, false, 401, "invalid_bearer", "permanent");
    send(40, true, 413, "body_limit", "permanent");
    let held = "Content-Length: 131072\r\nExpect: 100-continue\r\n";
    let (mut first, mut second) = (raw(&server, held), raw(&server, held));
    assert_eq!(status(&mut first), 100);
    assert_eq!(status(&mut second), 100);
    send(1, true, 503, "body_pool_full", "retryable");
}

#[test]
fn lingering_refusal_does_not_hold_slots_or_delay_shutdown_to_the_cutoff() {
    let fixture = Fixture::new();
    let mut server = fixture.start();
    let large = "Content-Length: 131072\r\nExpect: 100-continue\r\n";
    let (mut first, mut second) = (raw(&server, large), raw(&server, large));
    assert_eq!(status(&mut first), 100);
    assert_eq!(status(&mut second), 100);
    let mut refused = raw(&server, large);
    assert_eq!(status(&mut refused), 503);
    let mut reply = String::new();
    refused.read_to_string(&mut reply).unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(&reply).unwrap()["error"]["cause"],
        "body_pool_full"
    );
    // After FIN, leave the refused client's write side open with an unfinished body.
    refused.get_mut().write_all(b"still uploading").unwrap();

    let payload = vec![b' '; 131072];
    for mut held in [first, second] {
        held.get_mut().write_all(&payload).unwrap();
        assert_eq!(status(&mut held), 400);
        held.read_to_end(&mut Vec::new()).unwrap();
    }
    let (mut first, mut second) = (raw(&server, large), raw(&server, large));
    assert_eq!(status(&mut first), 100);
    assert_eq!(status(&mut second), 100);
    drop((first, second));
    let accepted = server.tool("luggage_ingest", input("overlap"));
    let job = &accepted["result"]["structuredContent"];
    assert_eq!(job["state"], "accepted");
    assert_eq!(
        receipt_identity(
            &server.tool("luggage_job", json!({"job_id": job["job_id"]}))["result"]["structuredContent"]
        ),
        receipt_identity(job)
    );
    let mut idle = BufReader::new(TcpStream::connect(server.address).unwrap());
    idle.get_mut()
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    write!(
        idle.get_mut(),
        "POST /mcp HTTP/1.1\r\nHost: {}\r\nContent-Length: 0\r\n\r\n",
        server.address
    )
    .unwrap();
    assert_eq!(status(&mut idle), 401);

    let started = Instant::now();
    server.terminate();
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "{:?}",
        server.seen
    );
    assert!(
        !server
            .seen
            .iter()
            .any(|line| line.contains("shutdown_deadline")),
        "{:?}",
        server.seen
    );
    drop((idle, refused));
}

#[test]
fn chunked_uploads_are_accepted_through_the_large_body_pool() {
    let fixture = Fixture::new();
    let server = fixture.start();
    let chunked = "Transfer-Encoding: chunked\r\nExpect: 100-continue\r\n";

    let mut arguments = input("chunked");
    arguments["sources"][0]["content"] = "x".repeat(128 * 1024).into();
    let body = json!({"jsonrpc":"2.0","id":1,"method":"tools/call",
        "params":{"name":"luggage_ingest","arguments":arguments}})
    .to_string();
    let mut upload = raw(&server, chunked);
    assert_eq!(status(&mut upload), 100);
    write!(upload.get_mut(), "{:x}\r\n{body}\r\n0\r\n\r\n", body.len()).unwrap();
    assert_eq!(status(&mut upload), 200);
    let mut reply = String::new();
    upload.read_to_string(&mut reply).unwrap();
    let reply: Value = serde_json::from_str(&reply).unwrap();
    assert_eq!(reply["result"]["structuredContent"]["state"], "accepted");

    let (mut first, mut second) = (raw(&server, chunked), raw(&server, chunked));
    assert_eq!(status(&mut first), 100);
    assert_eq!(status(&mut second), 100);
    for framing in [
        chunked,
        "Content-Length: 131072\r\nExpect: 100-continue\r\n",
    ] {
        let (code, full) = refusal(raw(&server, framing));
        assert_eq!(
            (code, &full["error"]["cause"]),
            (503, &json!("body_pool_full"))
        );
    }
}

#[test]
fn declared_and_chunked_uploads_over_limit_are_refused() {
    let fixture = Fixture::new();
    let server = fixture.start();
    assert_eq!(
        status(&mut raw(&server, "Content-Length: 33554433\r\n")),
        413
    );
    let mut stream = raw(
        &server,
        "Transfer-Encoding: chunked\r\nExpect: 100-continue\r\n",
    );
    assert_eq!(status(&mut stream), 100);
    let data = vec![b'x'; 1024 * 1024];
    for _ in 0..32 {
        stream.get_mut().write_all(b"100000\r\n").unwrap();
        stream.get_mut().write_all(&data).unwrap();
        stream.get_mut().write_all(b"\r\n").unwrap();
    }
    stream.get_mut().write_all(b"1\r\nx\r\n").unwrap();
    stream
        .get_mut()
        .shutdown(std::net::Shutdown::Write)
        .unwrap();
    let (status, reply) = refusal(stream);
    assert_eq!(status, 413);
    assert_eq!(reply["error"]["cause"], "body_limit");
    assert_eq!(reply["error"]["retryability"], "permanent");
    assert_eq!(reply["error"]["effect"], "not_applied");
}

#[test]
fn occupied_listen_port_has_one_attributed_startup_failure() {
    let fixture = Fixture::new();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let config = fixture.path().join("server.toml");
    let text = fs::read_to_string(&config)
        .unwrap()
        .replace("127.0.0.1:0", &listener.local_addr().unwrap().to_string());
    fs::write(config, text).unwrap();

    let result = run::output(&mut fixture.command());
    assert_eq!(result.status.code(), Some(1), "{result:?}");
    let logs = String::from_utf8(result.stderr)
        .unwrap()
        .lines()
        .map(str::to_owned)
        .collect::<Vec<_>>();
    super::support::assert_attributed(
        &logs,
        &[json!({
            "code": "internal", "operation": "serve", "cause": "listen_failed",
            "retryability": "permanent", "effect": "not_applied",
        })],
    );
}

#[test]
fn undrained_server_stderr_does_not_block_requests_or_shutdown() {
    let fixture = Fixture::new();
    let mut child = run::spawn(fixture.command().stderr(Stdio::piped()));
    let mut stderr = BufReader::new(child.stderr.take().unwrap());
    let (ready, address) = mpsc::channel();
    thread::spawn(move || {
        let addr = BufRead::lines(&mut stderr)
            .map_while(Result::ok)
            .find_map(|line| {
                let event: Value = serde_json::from_str(&line).ok()?;
                if event["fields"]["message"] != "server_ready" {
                    return None;
                }
                event["fields"]["listen"]
                    .as_str()?
                    .parse::<SocketAddr>()
                    .ok()
            });
        if let Some(addr) = addr {
            let _ = ready.send((addr, stderr));
        }
    });
    let (addr, _undrained_stderr) =
        address
            .recv_timeout(Duration::from_secs(8))
            .unwrap_or_else(|error| {
                let _ = child.kill();
                let status = child.wait().unwrap();
                panic!("server did not start: {error}; child exited with {status}");
            });

    let result = std::panic::catch_unwind(|| {
        let http = reqwest::blocking::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(1))
            .build()
            .unwrap();
        let url = format!("http://{addr}/mcp");
        for _ in 0..768 {
            let response = http
                .post(&url)
                .header("connection", "close")
                .send()
                .expect("stderr must not block request workers");
            assert_eq!(response.status(), 401);
            let _: Value = response.json().unwrap();
        }
        let response = http
            .post(&url)
            .bearer_auth(TOKEN)
            .header("accept", "application/json, text/event-stream")
            .json(&tool_request("luggage_job", json!({"job_id":"missing"})))
            .send()
            .unwrap();
        let reply: Value = response.json().unwrap();
        assert_eq!(
            reply["result"]["structuredContent"]["error"]["code"],
            "job_not_found"
        );
        let pid = child.id().to_string();
        let killed = run::output(Command::new("/bin/kill").args(["-TERM", &pid]));
        assert!(killed.status.success());
    });
    if let Err(panic) = result {
        let _ = child.kill();
        child.wait().unwrap();
        std::panic::resume_unwind(panic);
    }
    let status = run::wait(&mut child, Duration::from_secs(6));
    assert!(status.success(), "{status}");
}

fn seed_revision(fixture: &Fixture) -> (Connection, String) {
    let server = fixture.start();
    let reply = server.tool(
        "luggage_ingest",
        json!({
            "request_id": "seed-revision",
            "sources": [{"key":"note", "content":"Original Markdown"}],
        }),
    );
    let job = reply["result"]["structuredContent"]["job_id"]
        .as_str()
        .unwrap()
        .to_owned();
    server.ready(&job);
    server.stop_and_logs();
    (Connection::open(&fixture.vault).unwrap(), job)
}

#[test]
fn native_recovery_claim_failure_abandons_shipped_binary() {
    let fixture = Fixture::new();
    let (db, _) = seed_revision(&fixture);
    assert_eq!(db.execute(
        "UPDATE workflow_status SET status='PENDING', executor_id='local', queue_name=NULL WHERE workflow_uuid='revision-1'",
        [],
    ).unwrap(), 1);
    db.execute_batch(
        "CREATE TRIGGER reject_claim BEFORE UPDATE OF recovery_attempts ON workflow_status
        WHEN OLD.workflow_uuid='revision-1'
        BEGIN SELECT RAISE(ABORT, 'private-claim-marker'); END;",
    )
    .unwrap();
    let output = run::output(&mut fixture.command());
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    let stderr = String::from_utf8(output.stderr).unwrap();
    let logs = stderr.lines().map(str::to_owned).collect::<Vec<_>>();
    super::support::assert_attributed(
        &logs,
        &[json!({
            "code": "internal", "operation": "serve", "cause": "workflow_abandoned",
            "retryability": "permanent", "effect": "not_applied",
        })],
    );
    assert!(!stderr.contains("revision-1"), "{stderr}");
}

#[test]
fn startup_failure_flushes_a_complete_log_event() {
    let fixture = Fixture::new();
    fs::write(
        fixture.path().join("server.toml"),
        "private-config = 'private-value'",
    )
    .unwrap();
    let output = run::output(&mut fixture.command());
    assert_eq!(output.status.code(), Some(1));
    let event: Value = serde_json::from_slice(&output.stderr).unwrap();
    assert_eq!(event["fields"]["cause"], "invalid_config");
    assert!(!String::from_utf8_lossy(&output.stderr).contains("private-"));

    let fixture = Fixture::new();
    let (db, job) = seed_revision(&fixture);
    db.execute_batch(
        "UPDATE revisions SET lexical='pending', semantic='pending' WHERE id=1;
        UPDATE workflow_status SET status='INCOMPATIBLE' WHERE workflow_uuid='revision-1';",
    )
    .unwrap();
    let output = run::output(&mut fixture.command());
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    let stderr = String::from_utf8(output.stderr).unwrap();
    let logs = stderr.lines().map(str::to_owned).collect::<Vec<_>>();
    super::support::assert_attributed(
        &logs,
        &[json!({
            "code": "internal", "operation": "serve", "cause": "workflow_state_incompatible",
            "retryability": "permanent", "effect": "unknown", "job_id": job,
        })],
    );
    let fields = logs
        .iter()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .map(|mut event| event["fields"].take())
        .find(|fields| fields["message"] == "operation_failed")
        .unwrap();
    assert_eq!(
        fields["revision_id_sha256"],
        "6b86b273ff34fce19d6b804eff5a3f5747ada4eaa22f1d49c01e52ddb7875b4b"
    );
    assert!(fields.get("revision_id").is_none());
    assert!(
        !stderr.contains(&job) && !stderr.contains("revision-1"),
        "{stderr}"
    );
}

#[test]
fn cli_times_out_when_the_peer_never_replies() {
    let peer = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = peer.local_addr().unwrap().port();
    let peer = thread::spawn(move || {
        let (stream, _) = peer.accept().unwrap();
        let mut reader = BufReader::new(stream);
        let call = super::peer::read_call(&mut reader);
        assert_eq!(call["params"]["arguments"]["job_id"], "missing");
        reader
            .get_mut()
            .set_read_timeout(Some(Duration::from_secs(15)))
            .unwrap();
        assert_eq!(reader.read(&mut [0]).unwrap(), 0);
    });
    let started = Instant::now();
    let result = lookup(port, true);
    assert!(
        (Duration::from_secs(12)..Duration::from_millis(14_500)).contains(&started.elapsed()),
        "{result:?}"
    );
    peer.join().unwrap();
    assert_eq!(result.status.code(), Some(1));
    let value = serde_json::from_slice::<Value>(&result.stdout).unwrap();
    assert_eq!(value["error"]["code"], "deadline_exceeded");
    assert_eq!(value["error"]["cause"], "client_deadline");
    assert_eq!(value["error"]["effect"], "unknown");
}

#[test]
fn cli_does_not_follow_redirects_even_to_loopback() {
    let peer = TcpListener::bind("127.0.0.1:0").unwrap();
    let target = TcpListener::bind("127.0.0.1:0").unwrap();
    target.set_nonblocking(true).unwrap();
    let source = peer.local_addr().unwrap().port();
    let location = format!("http://{}/mcp", target.local_addr().unwrap());
    let (observed, reply) = std::sync::mpsc::channel();
    peer.set_nonblocking(true).unwrap();
    let server = thread::spawn(move || {
        let deadline = Instant::now() + Duration::from_secs(3);
        let stream = loop {
            match peer.accept() {
                Ok((stream, _)) => break stream,
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                    assert!(Instant::now() < deadline, "CLI did not connect");
                    thread::sleep(Duration::from_millis(5));
                }
                Err(error) => panic!("accept: {error}"),
            }
        };
        stream.set_nonblocking(false).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        let mut reader = BufReader::new(stream);
        let mut line = String::new();
        loop {
            line.clear();
            assert_ne!(reader.read_line(&mut line).unwrap(), 0);
            if line == "\r\n" {
                break;
            }
        }
        write!(reader.get_mut(), "HTTP/1.1 307 Temporary Redirect\r\nLocation: {location}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").unwrap();
        observed.send(()).unwrap();
    });
    let result = lookup(source, true);
    reply.recv_timeout(Duration::from_secs(1)).unwrap();
    server.join().unwrap();
    assert_eq!(result.status.code(), Some(1));
    assert_eq!(
        target.accept().unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
    assert!(!String::from_utf8_lossy(&result.stdout).contains(TOKEN));
}
