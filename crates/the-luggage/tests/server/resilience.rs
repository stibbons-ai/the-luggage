use std::{
    fs,
    io::{BufRead, BufReader, Write},
    net::{TcpListener, TcpStream},
    os::unix::process::ExitStatusExt,
    process::{Command, Output},
    thread,
    time::{Duration, Instant},
};

use rusqlite::Connection;
use serde_json::{Value, json};

use super::support::{Fixture, Server, TOKEN, tool_request};

fn raw(server: &Server, framing: &str) -> BufReader<TcpStream> {
    let mut stream = TcpStream::connect(server.address).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(3)))
        .unwrap();
    stream
        .set_write_timeout(Some(Duration::from_secs(3)))
        .unwrap();
    write!(stream, "POST /mcp HTTP/1.1\r\nHost: {}\r\nAuthorization: Bearer {TOKEN}\r\nAccept: application/json, text/event-stream\r\nContent-Type: application/json\r\nConnection: close\r\n{framing}\r\n", server.address).unwrap();
    BufReader::new(stream)
}

fn status(stream: &mut BufReader<TcpStream>) -> u16 {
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

fn lookup(port: u16) -> Output {
    let fixture = Fixture::new();
    let path = fixture.path().join("client.toml");
    fs::write(
        &path,
        format!("url='http://127.0.0.1:{port}/mcp'\ntoken_env='LUGGAGE_TEST_TOKEN'\n"),
    )
    .unwrap();
    Command::new(env!("CARGO_BIN_EXE_luggage"))
        .args(["job", "missing", "--json", "--config"])
        .arg(path)
        .env("LUGGAGE_TEST_TOKEN", TOKEN)
        .output()
        .unwrap()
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
    assert_eq!(server.child.wait().unwrap().signal(), Some(9));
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

    lost_response(&server, "immediate-disconnect", false);
    let deadline = Instant::now() + Duration::from_secs(4);
    let replay = loop {
        let response = server.tool("luggage_ingest", input("immediate-disconnect"));
        let result = &response["result"]["structuredContent"];
        if result["error"]["code"] != "overloaded" {
            break result.clone();
        }
        assert!(Instant::now() < deadline, "writer did not release its slot");
    };
    assert_eq!(replay["state"], "accepted", "{replay}");
    assert_eq!(
        server.tool("luggage_ingest", input("immediate-disconnect"))["result"]["structuredContent"],
        replay
    );
    let db = Connection::open(&fixture.vault).unwrap();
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
fn cli_times_out_when_the_peer_never_replies() {
    let peer = TcpListener::bind("127.0.0.1:0").unwrap();
    let started = Instant::now();
    let result = lookup(peer.local_addr().unwrap().port());
    assert!(started.elapsed() < Duration::from_secs(4), "{result:?}");
    peer.set_nonblocking(true).unwrap();
    assert!(peer.accept().is_ok());
    assert_eq!(result.status.code(), Some(1));
    let value = serde_json::from_slice::<Value>(&result.stdout).unwrap();
    assert_eq!(value["error"]["code"], "deadline_exceeded");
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
    let server = thread::spawn(move || {
        let (stream, _) = peer.accept().unwrap();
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
    let result = lookup(source);
    reply.recv_timeout(Duration::from_secs(1)).unwrap();
    server.join().unwrap();
    assert_eq!(result.status.code(), Some(1));
    assert_eq!(
        target.accept().unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
    assert!(!String::from_utf8_lossy(&result.stdout).contains(TOKEN));
}
