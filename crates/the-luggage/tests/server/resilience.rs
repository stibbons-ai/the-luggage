use std::{
    fs,
    io::{BufRead, BufReader, Read, Write},
    net::{SocketAddr, TcpListener, TcpStream},
    os::unix::process::ExitStatusExt,
    process::{Command, Stdio},
    sync::mpsc,
    thread,
    time::{Duration, Instant},
};

use rusqlite::Connection;
use serde_json::{Value, json};

use super::support::{Fixture, Server, TOKEN, lookup, run, tool_request};

pub(super) fn raw(server: &Server, framing: &str) -> BufReader<TcpStream> {
    let mut stream = TcpStream::connect_timeout(&server.address, Duration::from_secs(2)).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(3)))
        .unwrap();
    stream
        .set_write_timeout(Some(Duration::from_secs(3)))
        .unwrap();
    write!(stream, "POST /mcp HTTP/1.1\r\nHost: {}\r\nAuthorization: Bearer {TOKEN}\r\nAccept: application/json, text/event-stream\r\nContent-Type: application/json\r\nConnection: close\r\n{framing}\r\n", server.address).unwrap();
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

fn lost_response(server: &Server, request: &str, observe_commit: bool) {
    let body = tool_request("luggage_ingest", input(request)).to_string();
    let mut stream = raw(server, &format!("Content-Length: {}\r\n", body.len()));
    stream.get_mut().write_all(body.as_bytes()).unwrap();
    if observe_commit {
        // Headers follow commit. Never consume the receipt or its job ID.
        assert_eq!(status(&mut stream), 200);
    }
}

#[test]
fn lost_ack_and_sigkill_preserve_one_job_and_original_bytes() {
    let fixture = Fixture::new();
    let mut server = fixture.start();
    lost_response(&server, "proved-commit", true);
    let db = Connection::open(&fixture.vault).unwrap();
    let before: String = db
        .query_row(
            "SELECT id FROM jobs WHERE request_id='proved-commit'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    let original: Vec<u8> = db
        .query_row("SELECT original FROM revisions", [], |row| row.get(0))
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
        server.tool("luggage_ingest", input("proved-commit"))["result"]["structuredContent"],
        *job
    );
    let db = Connection::open(&fixture.vault).unwrap();
    assert_eq!(
        db.query_row("SELECT original FROM revisions", [], |row| row
            .get::<_, Vec<u8>>(0))
            .unwrap(),
        original
    );
    drop(db);

    let db = Connection::open(&fixture.vault).unwrap();
    db.execute_batch("BEGIN IMMEDIATE").unwrap();
    drop(start_blocked_write(&server, "immediate-disconnect"));
    db.execute_batch("ROLLBACK").unwrap();
    let deadline = Instant::now() + Duration::from_secs(3);
    let committed = loop {
        use rusqlite::OptionalExtension;
        if let Some(id) = db
            .query_row(
                "SELECT id FROM jobs WHERE request_id='immediate-disconnect'",
                [],
                |row| row.get::<_, String>(0),
            )
            .optional()
            .unwrap()
        {
            break id;
        }
        assert!(
            Instant::now() < deadline,
            "disconnect prevented the original commit"
        );
        thread::sleep(Duration::from_millis(5));
    };
    assert_eq!(
        server.tool("luggage_ingest", input("immediate-disconnect"))["result"]["structuredContent"]
            ["job_id"],
        committed
    );
    assert_eq!(
        db.query_row("SELECT count(*) FROM jobs", [], |row| row.get::<_, u32>(0))
            .unwrap(),
        2
    );
    assert_eq!(
        db.query_row("SELECT count(*) FROM revisions", [], |row| row
            .get::<_, u32>(0))
            .unwrap(),
        1
    );
}

fn start_blocked_write(server: &Server, request: &str) -> BufReader<TcpStream> {
    let body = tool_request("luggage_ingest", input(request)).to_string();
    let mut stream = raw(
        server,
        &format!("Content-Length: {}\r\nExpect: 100-continue\r\n", body.len()),
    );
    assert_eq!(status(&mut stream), 100);
    stream.get_mut().write_all(body.as_bytes()).unwrap();
    // An empty submission never waits for the store, so it is refused as "full" only
    // while the write above holds the slot.
    thread::sleep(Duration::from_millis(20));
    let deadline = Instant::now() + Duration::from_millis(500);
    loop {
        let probe = server.tool(
            "luggage_ingest",
            json!({"request_id": "probe", "sources": []}),
        );
        if probe["result"]["structuredContent"]["error"]["cause"] == "operation_pool_full" {
            return stream;
        }
        assert!(Instant::now() < deadline, "write was not dispatched");
    }
}

#[test]
fn shutdown_drains_dispatched_ingestion_and_preserves_its_decision() {
    for release in [true, false] {
        let fixture = Fixture::new();
        let mut server = fixture.start();
        let db = Connection::open(&fixture.vault).unwrap();
        db.execute_batch("BEGIN IMMEDIATE").unwrap();
        let mut stream = start_blocked_write(&server, "during-shutdown");
        server.signal_term();
        if release {
            let deadline = Instant::now() + Duration::from_millis(500);
            while TcpStream::connect_timeout(&server.address, Duration::from_millis(20)).is_ok() {
                assert!(Instant::now() < deadline, "listener did not stop");
                thread::yield_now();
            }
            db.execute_batch("ROLLBACK").unwrap();
        }
        let mut response = String::new();
        stream.read_to_string(&mut response).unwrap();
        server.wait_for_shutdown();
        if !release {
            db.execute_batch("ROLLBACK").unwrap();
        }
        let jobs = db
            .prepare("SELECT id FROM jobs")
            .unwrap()
            .query_map([], |row| row.get::<_, String>(0))
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        if release {
            assert_eq!(jobs.len(), 1);
            let (_, body) = response.split_once("\r\n\r\n").unwrap();
            let reply: Value = serde_json::from_str(body).unwrap();
            assert_eq!(
                reply["result"]["structuredContent"]["job_id"], jobs[0],
                "{response}"
            );
        } else {
            assert!(jobs.is_empty());
            if let Some((_, body)) = response.split_once("\r\n\r\n") {
                let reply: Value = serde_json::from_str(body).unwrap();
                assert_ne!(
                    reply["error"]["cause"], "mcp_request_rejected",
                    "{response}"
                );
            }
        }
    }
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
        server.tool("luggage_job", json!({"job_id":accepted["job_id"]}))["result"]["structuredContent"],
        accepted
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
        server.tool("luggage_job", json!({"job_id":first["job_id"]}))["result"]["structuredContent"],
        first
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
    assert_eq!(status(&mut stream), 413);
}

#[test]
fn undrained_server_stderr_does_not_block_requests_or_shutdown() {
    let fixture = Fixture::new();
    let mut child = fixture.command().stderr(Stdio::piped()).spawn().unwrap();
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
