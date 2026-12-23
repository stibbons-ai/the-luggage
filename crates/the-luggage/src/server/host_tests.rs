use std::{
    fs,
    io::{BufRead, BufReader, Read, Write},
    net::{SocketAddr, TcpStream},
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    sync::mpsc,
    thread,
    time::Instant,
};

use luggage_application::{PreparedSource, StoreError};
use luggage_domain::{AcceptedJob, VaultName};
use rusqlite::Connection;

use super::*;

#[path = "../../tests/support/run.rs"]
mod child_process;

const CHILD_VAULT: &str = "LUGGAGE_HOST_TEST_VAULT";
const TOKEN: &str = "test-host-token";
const MARKER: &str = "private-panic-payload";

enum Fault {
    Panic,
    Stall,
}

struct FaultStore(SqliteStore, Fault);

impl IngestionStore for FaultStore {
    fn submit(
        &self,
        request: &RequestId,
        job: &JobId,
        sources: &[PreparedSource],
    ) -> Result<AcceptedJob, StoreError> {
        if request.as_str() == "fault" {
            match self.1 {
                Fault::Panic => panic!("{MARKER}"),
                Fault::Stall => {
                    tracing::info!("test_store_entered");
                    thread::sleep(Duration::from_secs(30));
                }
            }
        }
        self.0.submit(request, job, sources)
    }

    fn job(&self, job: &JobId) -> Result<AcceptedJob, StoreError> {
        self.0.job(job)
    }
}

struct Host {
    child: Child,
    address: SocketAddr,
    logs: mpsc::Receiver<String>,
    seen: Vec<String>,
    stdout: tempfile::NamedTempFile,
}

impl Host {
    // Re-exec the current test: the child owns the global hook and signal handlers.
    fn start(case: &str, path: &Path, fault: Fault) -> Option<Self> {
        if let Some(path) = std::env::var_os(CHILD_VAULT) {
            let _log = logging::init();
            let (store, _) =
                SqliteStore::open(&PathBuf::from(path), VaultName::new("work".into()).unwrap())
                    .unwrap();
            host(
                "127.0.0.1:0".parse().unwrap(),
                None,
                Sha256::digest(TOKEN).into(),
                FaultStore(store, fault),
            )
            .unwrap();
            return None;
        }
        let stdout = tempfile::NamedTempFile::new().unwrap();
        let mut child = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", case, "--nocapture"])
            .env(CHILD_VAULT, path)
            .stdout(stdout.reopen().unwrap())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let stderr = child.stderr.take().unwrap();
        let (send, logs) = mpsc::channel();
        thread::spawn(move || {
            for line in BufReader::new(stderr).lines().map_while(Result::ok) {
                if send.send(line).is_err() {
                    break;
                }
            }
        });
        let mut host = Self {
            child,
            address: "127.0.0.1:0".parse().unwrap(),
            logs,
            seen: Vec::new(),
            stdout,
        };
        host.address = host.event("server_ready")["listen"]
            .as_str()
            .unwrap()
            .parse()
            .unwrap();
        Some(host)
    }

    fn event(&mut self, message: &str) -> Value {
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            let line = self
                .logs
                .recv_timeout(deadline.saturating_duration_since(Instant::now()))
                .unwrap_or_else(|error| panic!("missing {message}: {error}; {:?}", self.seen));
            let fields = serde_json::from_str::<Value>(&line).unwrap_or_default()["fields"].take();
            self.seen.push(line);
            if fields["message"] == message {
                return fields;
            }
        }
    }

    fn submit(&self, id: &str) -> TcpStream {
        let payload = json!({"jsonrpc":"2.0","id":1,"method":"tools/call","params":{
            "name":"luggage_ingest","arguments":{"request_id":id,"sources":[{"key":"note","content":"original"}]}
        }}).to_string();
        let mut stream = TcpStream::connect_timeout(&self.address, Duration::from_secs(2)).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(3)))
            .unwrap();
        stream
            .set_write_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        write!(stream, "POST /mcp HTTP/1.1\r\nHost: {}\r\nAuthorization: Bearer {TOKEN}\r\nAccept: application/json, text/event-stream\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{payload}", self.address, payload.len()).unwrap();
        stream
    }

    fn terminate(&mut self, limit: Duration) -> Duration {
        let start = Instant::now();
        let signal = child_process::output(
            Command::new("/bin/kill").args(["-TERM", &self.child.id().to_string()]),
        );
        assert!(signal.status.success(), "{signal:?}");
        let status = child_process::wait(&mut self.child, limit.saturating_sub(start.elapsed()));
        let elapsed = start.elapsed();
        self.seen.extend(self.logs.iter());
        assert!(status.success(), "{:?}", self.seen);
        elapsed
    }
}

impl Drop for Host {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn receipt(mut stream: TcpStream) -> Value {
    let mut reply = String::new();
    stream.read_to_string(&mut reply).unwrap();
    assert!(reply.starts_with("HTTP/1.1 200 "), "{reply}");
    assert!(!reply.contains(MARKER), "{reply}");
    let (_, body) = reply.split_once("\r\n\r\n").unwrap();
    serde_json::from_str::<Value>(body).unwrap()["result"]["structuredContent"].take()
}

#[test]
fn panicked_writer_is_redacted_attributed_and_releases_slot() {
    let dir = tempfile::tempdir().unwrap();
    let Some(mut host) = Host::start(
        "server::host_tests::panicked_writer_is_redacted_attributed_and_releases_slot",
        &dir.path().join("vault"),
        Fault::Panic,
    ) else {
        return;
    };
    let error = receipt(host.submit("fault"))["error"].take();
    assert_eq!(
        error,
        json!({"code":"internal", "operation":"ingest", "cause":"blocking_task_failed", "retryability":"permanent", "effect":"unknown", "request_id":"fault"})
    );
    assert_eq!(receipt(host.submit("next"))["state"], "accepted");
    host.terminate(Duration::from_secs(3));

    let stderr = host.seen.join("\n");
    assert!(!stderr.contains(MARKER), "{stderr}");
    assert!(
        !fs::read_to_string(host.stdout.path())
            .unwrap()
            .contains(MARKER)
    );
    let events = host
        .seen
        .iter()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .map(|mut event| event["fields"].take())
        .collect::<Vec<_>>();
    let panics = events
        .iter()
        .filter(|fields| fields["message"] == "panicked")
        .collect::<Vec<_>>();
    assert_eq!(panics.len(), 1, "{stderr}");
    assert!(panics[0]["line"].is_number(), "{stderr}");
    let failures = events
        .iter()
        .filter(|fields| fields["message"] == "operation_failed")
        .collect::<Vec<_>>();
    assert_eq!(failures.len(), 1, "{stderr}");
    let correlation = Uuid::parse_str(failures[0]["correlation_id"].as_str().unwrap()).unwrap();
    assert!(!correlation.is_nil(), "{stderr}");
    for key in ["code", "operation", "cause", "retryability", "effect"] {
        assert_eq!(failures[0][key], error[key], "{stderr}");
    }
}

#[test]
fn shutdown_exits_at_hard_cutoff_without_a_decision_or_job() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("vault");
    let Some(mut host) = Host::start(
        "server::host_tests::shutdown_exits_at_hard_cutoff_without_a_decision_or_job",
        &path,
        Fault::Stall,
    ) else {
        return;
    };
    let mut stream = host.submit("fault");
    host.event("test_store_entered");
    let elapsed = host.terminate(Duration::from_secs(7));
    assert!(
        (Duration::from_secs(4)..=Duration::from_secs(7)).contains(&elapsed),
        "{elapsed:?}"
    );
    let mut byte = [0];
    assert_eq!(
        stream.read(&mut byte).unwrap(),
        0,
        "peer received a decision"
    );
    let db = Connection::open(path).unwrap();
    assert_eq!(
        db.query_row("SELECT count(*) FROM jobs", [], |row| row.get::<_, u32>(0))
            .unwrap(),
        0
    );
}
