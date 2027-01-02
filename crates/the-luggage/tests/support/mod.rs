pub mod run;

use std::{
    fs,
    io::{BufRead, BufReader},
    net::SocketAddr,
    path::{Path, PathBuf},
    process::{Child, Command, Output, Stdio},
    sync::mpsc,
    thread,
    time::{Duration, Instant},
};

use reqwest::blocking::{Client, RequestBuilder, Response};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

pub const TOKEN: &str = "test-bearer-9312";
const BINARY: &str = env!("CARGO_BIN_EXE_luggage");

pub struct Fixture {
    root: tempfile::TempDir,
    pub vault: PathBuf,
}

impl Fixture {
    pub fn new() -> Self {
        Self::with_peers("http://127.0.0.1:0", "http://127.0.0.1:0")
    }

    pub fn with_peers(ollama: &str, qdrant: &str) -> Self {
        let root = tempfile::tempdir().unwrap();
        let token = root.path().join("token");
        let vault = root.path().join("vault.sqlite");
        fs::write(&token, format!("{TOKEN}\n")).unwrap();
        let fixture = Self { root, vault };
        fixture.set_peers(ollama, qdrant);
        fixture
    }

    pub fn set_peers(&self, ollama: &str, qdrant: &str) {
        fs::write(
            self.path().join("server.toml"),
            format!(
                "listen = '127.0.0.1:0'\ntoken_file = '{}'\nollama_url = '{ollama}'\nqdrant_url = '{qdrant}'\n[vaults.work]\npath = '{}'\n",
                self.path().join("token").display(),
                self.vault.display()
            ),
        )
        .unwrap();
    }

    pub fn path(&self) -> &Path {
        self.root.path()
    }

    pub fn command(&self) -> Command {
        let mut command = Command::new(BINARY);
        command
            .args(["serve", "--config"])
            .arg(self.path().join("server.toml"));
        command
    }

    pub fn start(&self) -> Server {
        Self::start_with(&mut self.command())
    }

    pub fn start_with(command: &mut Command) -> Server {
        Self::start_observed(command, |_| ())
    }

    pub fn start_observed(command: &mut Command, spawned: impl FnOnce(u32)) -> Server {
        let mut child = run::spawn(command.stdout(Stdio::null()).stderr(Stdio::piped()));
        spawned(child.id());
        let stderr = child.stderr.take().unwrap();
        let (send, logs) = mpsc::channel();
        thread::spawn(move || {
            for line in BufReader::new(stderr).lines().map_while(Result::ok) {
                if send.send(line).is_err() {
                    break;
                }
            }
        });
        let mut seen = Vec::new();
        let deadline = Instant::now() + Duration::from_secs(32);
        let address = loop {
            let line = match logs.recv_timeout(deadline.saturating_duration_since(Instant::now())) {
                Ok(line) => line,
                Err(error) => {
                    let _ = child.kill();
                    let _ = child.wait();
                    panic!("server did not start: {error}; logs: {seen:?}");
                }
            };
            let ready = serde_json::from_str::<Value>(&line).ok().and_then(|value| {
                (value["fields"]["message"] == "server_ready")
                    .then(|| value["fields"]["listen"].as_str().unwrap().parse().unwrap())
            });
            seen.push(line);
            if let Some(address) = ready {
                break address;
            }
        };
        let client = Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(15))
            .build()
            .unwrap();
        Server {
            child,
            address,
            client,
            logs,
            seen,
        }
    }
}

/// Looks up a job with the real CLI against the server on `port`.
pub fn job(port: u16, id: &str, json: bool) -> Output {
    job_at(&format!("http://127.0.0.1:{port}/mcp"), id, json)
}

pub fn retry_job(port: u16, id: &str) -> Output {
    client(
        &format!("http://127.0.0.1:{port}/mcp"),
        "job",
        id,
        true,
        TOKEN,
        &["--retry-failed"],
    )
}

pub fn job_at(url: &str, id: &str, json: bool) -> Output {
    job_with_token(url, id, json, TOKEN)
}

pub fn job_with_token(url: &str, id: &str, json: bool, token: &str) -> Output {
    client(url, "job", id, json, token, &[])
}

pub fn search(port: u16, query: &str, token: &str) -> Output {
    search_in_mode(port, query, token, "lexical")
}

pub fn search_in_mode(port: u16, query: &str, token: &str, mode: &str) -> Output {
    client(
        &format!("http://127.0.0.1:{port}/mcp"),
        "search",
        query,
        true,
        token,
        &["--mode", mode],
    )
}

fn client(
    url: &str,
    operation: &str,
    input: &str,
    json: bool,
    token: &str,
    flags: &[&str],
) -> Output {
    let dir = tempfile::tempdir().unwrap();
    let config = dir.path().join("client.toml");
    fs::write(
        &config,
        format!("url='{url}'\ntoken_env='LUGGAGE_TEST_TOKEN'\n"),
    )
    .unwrap();
    let mut command = Command::new(BINARY);
    command
        .args([operation, input, "--config"])
        .arg(config)
        .args(flags)
        .env("LUGGAGE_TEST_TOKEN", token);
    if json {
        command.arg("--json");
    }
    run::output(&mut command)
}

pub fn lookup(port: u16, json: bool) -> Output {
    job(port, "missing", json)
}

pub fn foreground_failures(logs: &[String]) -> impl Iterator<Item = Value> + '_ {
    logs.iter()
        .filter_map(|line| {
            serde_json::from_str::<Value>(line)
                .ok()?
                .get_mut("fields")
                .map(Value::take)
        })
        .filter(|fields| {
            fields["message"] == "operation_failed"
                && !matches!(
                    fields["operation"].as_str(),
                    Some("semantic" | "embed" | "vector_missing" | "vector_upsert")
                )
        })
}

/// Requires exactly one foreground event per error, in order, with the same decision and correlation.
pub fn assert_attributed(logs: &[String], errors: &[Value]) {
    let events = foreground_failures(logs).collect::<Vec<_>>();
    assert_eq!(events.len(), errors.len(), "{logs:?}");
    let mut correlations = std::collections::BTreeSet::new();
    for (event, error) in events.iter().zip(errors) {
        for field in ["code", "operation", "cause", "retryability", "effect"] {
            assert!(error[field].is_string(), "{error}");
            assert_eq!(event[field], error[field], "{event} {error}");
        }
        for field in ["request_id", "job_id"] {
            assert!(event.get(field).is_none());
            let fingerprint = format!("{field}_sha256");
            if let Some(id) = error[field].as_str() {
                let expected: String = Sha256::digest(id.as_bytes())
                    .iter()
                    .map(|byte| format!("{byte:02x}"))
                    .collect();
                assert_eq!(event[&fingerprint], expected, "{event} {error}");
            } else {
                assert!(error.get(field).is_none());
                assert!(event.get(&fingerprint).is_none(), "{event}");
            }
        }
        assert!(correlations.insert(event["correlation_id"].as_str().unwrap()));
    }
    assert!(
        !logs
            .iter()
            .any(|line| line.contains(TOKEN) || line.contains("private-")),
        "{logs:?}"
    );
}

pub struct Server {
    pub child: Child,
    pub address: SocketAddr,
    client: Client,
    logs: mpsc::Receiver<String>,
    pub seen: Vec<String>,
}

impl Server {
    pub fn request(&self, method: reqwest::Method, path: &str) -> RequestBuilder {
        self.client
            .request(method, format!("http://{}{path}", self.address))
            .header("accept", "application/json, text/event-stream")
            .bearer_auth(TOKEN)
    }

    pub fn post(&self, path: &str, bearer: Option<&str>, body: Value) -> Response {
        let mut request = self
            .client
            .post(format!("http://{}{path}", self.address))
            .header("accept", "application/json, text/event-stream")
            .json(&body);
        if let Some(bearer) = bearer {
            request = request.header("authorization", bearer);
        }
        request.send().unwrap()
    }

    pub fn tool(&self, name: &str, arguments: Value) -> Value {
        self.post(
            "/mcp",
            Some(&format!("Bearer {TOKEN}")),
            tool_request(name, arguments),
        )
        .json()
        .unwrap()
    }

    /// Polls the job until its sources are searchable.
    pub fn ready(&self, job_id: &str) -> Value {
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            let reply = self.tool("luggage_job", json!({"job_id": job_id}));
            let status = &reply["result"]["structuredContent"];
            match status["lexical"].as_str() {
                Some("ready") => return status.clone(),
                Some("pending") => assert!(Instant::now() < deadline, "{reply}"),
                _ => panic!("{reply}"),
            }
            thread::sleep(Duration::from_millis(20));
        }
    }

    pub fn wait_for_cause(&mut self, cause: &str) -> Value {
        let deadline = Instant::now() + Duration::from_secs(8);
        loop {
            let line = self
                .logs
                .recv_timeout(deadline.saturating_duration_since(Instant::now()))
                .unwrap_or_else(|error| panic!("missing {cause}: {error}; logs: {:?}", self.seen));
            let fields = serde_json::from_str::<Value>(&line).unwrap()["fields"].clone();
            self.seen.push(line);
            if fields["cause"] == cause {
                return fields;
            }
        }
    }

    pub fn signal_term(&self) {
        let pid = self.child.id().to_string();
        let killed = run::output(Command::new("/bin/kill").args(["-TERM", &pid]));
        assert!(killed.status.success());
    }

    pub fn terminate(&mut self) {
        self.signal_term();
        self.wait_for_shutdown();
    }

    pub fn wait_for_shutdown(&mut self) {
        self.drain_logs();
        let status = run::wait(&mut self.child, Duration::from_secs(6));
        assert!(status.success(), "{:?}", self.seen);
    }

    fn drain_logs(&mut self) {
        let start = Instant::now();
        loop {
            let remaining = Duration::from_secs(6).saturating_sub(start.elapsed());
            match self.logs.recv_timeout(remaining) {
                Ok(line) => self.seen.push(line),
                Err(mpsc::RecvTimeoutError::Disconnected) => break,
                Err(mpsc::RecvTimeoutError::Timeout) => {
                    panic!("server stderr did not close: {:?}", self.seen)
                }
            }
        }
    }

    pub fn kill_and_logs(mut self) -> Vec<String> {
        self.child.kill().unwrap();
        assert!(!run::wait(&mut self.child, Duration::from_secs(6)).success());
        self.drain_logs();
        std::mem::take(&mut self.seen)
    }

    /// SIGTERM flushes the log buffer; SIGKILL would lose its tail.
    pub fn stop_and_logs(mut self) -> Vec<String> {
        self.terminate();
        std::mem::take(&mut self.seen)
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

pub fn tool_request(name: &str, arguments: Value) -> Value {
    json!({"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": name, "arguments": arguments}})
}
