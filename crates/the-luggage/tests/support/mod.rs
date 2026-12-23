use std::{
    fs,
    io::{BufRead, BufReader},
    net::SocketAddr,
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    sync::mpsc,
    thread,
    time::{Duration, Instant},
};

use reqwest::blocking::{Client, Response};
use serde_json::{Value, json};

pub const TOKEN: &str = "test-bearer-9312";
const BINARY: &str = env!("CARGO_BIN_EXE_luggage");

pub struct Fixture {
    root: tempfile::TempDir,
    pub vault: PathBuf,
}

impl Fixture {
    pub fn new() -> Self {
        let root = tempfile::tempdir().unwrap();
        let token = root.path().join("token");
        let vault = root.path().join("vault.sqlite");
        fs::write(&token, format!("{TOKEN}\n")).unwrap();
        fs::write(
            root.path().join("server.toml"),
            format!(
                "listen = '127.0.0.1:0'\ntoken_file = '{}'\n[vaults.work]\npath = '{}'\n",
                token.display(),
                vault.display()
            ),
        )
        .unwrap();
        Self { root, vault }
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
        let mut child = self
            .command()
            .stdout(Stdio::null())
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
        let mut seen = Vec::new();
        let address = loop {
            let line = match logs.recv_timeout(Duration::from_secs(8)) {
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
            .timeout(Duration::from_secs(4))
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

pub struct Server {
    pub child: Child,
    pub address: SocketAddr,
    client: Client,
    logs: mpsc::Receiver<String>,
    seen: Vec<String>,
}

impl Server {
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

    pub fn signal_term(&self) {
        assert!(
            Command::new("/bin/kill")
                .args(["-TERM", &self.child.id().to_string()])
                .status()
                .unwrap()
                .success()
        );
    }

    pub fn terminate(&mut self) {
        self.signal_term();
        self.wait_for_shutdown();
    }

    pub fn wait_for_shutdown(&mut self) {
        let start = Instant::now();
        loop {
            let remaining = Duration::from_secs(6).saturating_sub(start.elapsed());
            match self.logs.recv_timeout(remaining) {
                Ok(line) => self.seen.push(line),
                Err(mpsc::RecvTimeoutError::Disconnected) => break,
                Err(mpsc::RecvTimeoutError::Timeout) => {
                    panic!("SIGTERM deadline exceeded: {:?}", self.seen)
                }
            }
        }
        assert!(self.child.wait().unwrap().success(), "{:?}", self.seen);
    }

    pub fn kill_and_logs(mut self) -> Vec<String> {
        self.child.kill().unwrap();
        self.child.wait().unwrap();
        self.seen.extend(self.logs.iter());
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
