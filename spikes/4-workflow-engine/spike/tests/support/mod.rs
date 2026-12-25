use axum::{Json, Router, extract::State, routing::post};
use contract::{JobId, Memory, Point, Revision, RevisionId, Status, Submission};
use reqwest::{
    StatusCode,
    blocking::{Client, Response},
};
use rusqlite::Connection;
use serde::de::DeserializeOwned;
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    io::{BufRead, BufReader, PipeReader, Write},
    net::{SocketAddr, TcpListener, TcpStream},
    path::{Path, PathBuf},
    process::{Child, Command, ExitStatus, Stdio},
    sync::{Arc, Mutex, OnceLock, mpsc},
    thread,
    time::{Duration, Instant},
};
use tempfile::TempDir;
use tokio::sync::watch;

pub const WAIT: Duration = Duration::from_secs(8);
pub const SENTINEL: [f32; 3] = [0.31285667, -0.87219334, 0.66675377];
pub const ENGINES: [&str; 2] = ["pipeline", "durare"];

pub fn eventually<T>(limit: Duration, mut f: impl FnMut() -> Option<T>) -> T {
    let deadline = Instant::now() + limit;
    while Instant::now() < deadline {
        let value = f();
        if Instant::now() < deadline
            && let Some(value) = value
        {
            return value;
        }
        thread::sleep(Duration::from_millis(12));
    }
    panic!("condition did not converge in {limit:?}");
}

struct Process(Child);

impl Process {
    fn wait(&mut self, deadline: Duration) -> ExitStatus {
        eventually(deadline, || self.0.try_wait().unwrap())
    }
}

impl Drop for Process {
    fn drop(&mut self) {
        if self.0.try_wait().ok().flatten().is_none() {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
}

pub struct Builds {
    _dir: TempDir,
    pub base: PathBuf,
    pub rebuilt: PathBuf,
    pub changed: PathBuf,
    pub changed_rebuilt: PathBuf,
}

pub fn builds() -> &'static Builds {
    static BUILDS: OnceLock<Builds> = OnceLock::new();
    BUILDS.get_or_init(|| {
        let dir = tempfile::tempdir().unwrap();
        let base = dir.path().join("base");
        fs::copy(env!("CARGO_BIN_EXE_spike"), &base).unwrap();
        let compile = |feature| {
            let log = tempfile::tempfile().unwrap();
            let mut child = Process(
                Command::new(env!("CARGO"))
                    .current_dir(env!("CARGO_MANIFEST_DIR"))
                    .args([
                        "build",
                        "--locked",
                        "--bin",
                        "spike",
                        "--features",
                        feature,
                        "--message-format=json",
                    ])
                    .stdout(log.try_clone().unwrap())
                    .spawn()
                    .unwrap(),
            );
            assert!(child.wait(Duration::from_secs(180)).success());
            let mut log = BufReader::new(log);
            use std::io::{Seek, SeekFrom};
            log.seek(SeekFrom::Start(0)).unwrap();
            let artifact = log
                .lines()
                .map_while(Result::ok)
                .filter_map(|line| serde_json::from_str::<serde_json::Value>(&line).ok())
                .find_map(|value| value["executable"].as_str().map(str::to_owned))
                .unwrap();
            let destination = dir.path().join(feature);
            fs::copy(artifact, &destination).unwrap();
            destination
        };
        let rebuilt = compile("rebuilt");
        let changed = compile("changed");
        let changed_rebuilt = compile("changed-rebuilt");
        let hash = |path: &Path| {
            let out = Command::new("shasum")
                .args(["-a", "256"])
                .arg(path)
                .output()
                .unwrap();
            assert!(out.status.success());
            String::from_utf8(out.stdout)
                .unwrap()
                .split_whitespace()
                .next()
                .unwrap()
                .to_owned()
        };
        let hashes = [&base, &rebuilt, &changed, &changed_rebuilt].map(|p| hash(p));
        assert_eq!(hashes.iter().collect::<BTreeSet<_>>().len(), 4);
        eprintln!("binary SHA-256 (base/rebuilt/changed/changed-rebuilt): {hashes:?}");
        Builds {
            _dir: dir,
            base,
            rebuilt,
            changed,
            changed_rebuilt,
        }
    })
}

pub struct Server {
    process: Process,
    events: mpsc::Receiver<String>,
    diagnostics: mpsc::Receiver<String>,
    pub address: SocketAddr,
    pub version: String,
    durare: bool,
    client: Client,
}

impl Server {
    pub fn start(
        binary: &Path,
        db: &Path,
        engine: &str,
        embed: SocketAddr,
        vector: SocketAddr,
        args: &[&str],
    ) -> Self {
        Self::start_with_deadline(binary, db, engine, embed, vector, args, WAIT)
    }

    pub fn start_with_deadline(
        binary: &Path,
        db: &Path,
        engine: &str,
        embed: SocketAddr,
        vector: SocketAddr,
        args: &[&str],
        startup_deadline: Duration,
    ) -> Self {
        let child = Self::command(binary, db, engine, embed, vector, args)
            .spawn()
            .unwrap();
        Self::wait_until_ready(child, engine, startup_deadline)
    }

    pub fn command(
        binary: &Path,
        db: &Path,
        engine: &str,
        embed: SocketAddr,
        vector: SocketAddr,
        args: &[&str],
    ) -> Command {
        let mut command = Command::new(binary);
        command
            .args(["--engine", engine, "--db"])
            .arg(db)
            .args([
                "--embedder",
                &format!("http://{embed}/embed"),
                "--vectors",
                &format!("http://{vector}/upsert"),
            ])
            .args(args)
            .env_remove("DBOS__APPVERSION")
            .env_remove("DBOS__VMID")
            .env_remove("HTTP_PROXY")
            .env_remove("http_proxy")
            .env_remove("ALL_PROXY")
            .env_remove("all_proxy")
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        command
    }

    pub fn reject_start(mut command: Command, diagnostic: &str) {
        use std::io::Read as _;

        let mut process = Process(command.spawn().unwrap());
        assert_eq!(process.wait(WAIT).code(), Some(1));
        let mut stdout = String::new();
        let mut stderr = String::new();
        process
            .0
            .stdout
            .take()
            .unwrap()
            .read_to_string(&mut stdout)
            .unwrap();
        process
            .0
            .stderr
            .take()
            .unwrap()
            .read_to_string(&mut stderr)
            .unwrap();
        assert!(
            !stdout.lines().any(|line| line.starts_with("ready ")),
            "{stdout}"
        );
        assert!(stderr.contains(diagnostic), "{stderr}");
    }

    pub fn wait_until_ready(child: Child, engine: &str, startup_deadline: Duration) -> Self {
        let mut process = Process(child);
        let (send_ready, readiness) = mpsc::channel();
        let mut send_ready = Some(send_ready);
        let events = lines(process.0.stdout.take().unwrap(), move |line| {
            if line.starts_with("ready ")
                && let Some(send) = send_ready.take()
            {
                let _ = send.send(line);
                None
            } else {
                Some(line)
            }
        });
        let diagnostics = Self::read_diagnostics(&mut process);
        let ready = readiness
            .recv_timeout(startup_deadline)
            .expect("server did not print 'ready'");
        Self::from_ready(process, events, diagnostics, &ready, engine)
    }

    pub fn wait_until_ready_without_draining_stdout(
        child: Child,
        stdout: &PipeReader,
        engine: &str,
    ) -> Self {
        let mut process = Process(child);
        let diagnostics = Self::read_diagnostics(&mut process);
        let mut stdout = BufReader::new(stdout);
        let mut line = String::new();
        eventually(WAIT, || {
            loop {
                match stdout.read_line(&mut line) {
                    Ok(0) => panic!("server exited before 'ready'"),
                    Ok(_) if line.starts_with("ready ") => return Some(()),
                    Ok(_) => line.clear(),
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => return None,
                    Err(e) => panic!("{e}"),
                }
            }
        });
        Self::from_ready(process, mpsc::channel().1, diagnostics, &line, engine)
    }

    fn read_diagnostics(process: &mut Process) -> mpsc::Receiver<String> {
        match process.0.stderr.take() {
            Some(stderr) => lines(stderr, |line| {
                eprintln!("{line}");
                Some(line)
            }),
            None => mpsc::channel().1,
        }
    }

    fn from_ready(
        process: Process,
        events: mpsc::Receiver<String>,
        diagnostics: mpsc::Receiver<String>,
        ready: &str,
        engine: &str,
    ) -> Self {
        let address = ready.split_whitespace().nth(1).unwrap().parse().unwrap();
        let version = ready.split("version=").nth(1).unwrap().into();
        let client = Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(2))
            .build()
            .unwrap();
        Self {
            process,
            events,
            diagnostics,
            address,
            version,
            durare: engine == "durare",
            client,
        }
    }

    pub fn at(&self, marker: &str) {
        receive(&self.events, |line| {
            line.strip_prefix("at ") == Some(marker)
        });
    }

    pub fn diagnostic(&self, message: &str) {
        receive(&self.diagnostics, |line| line == message);
    }

    pub fn kill(mut self) {
        use std::os::unix::process::ExitStatusExt;
        self.process.0.kill().unwrap();
        assert_eq!(self.process.wait(WAIT).signal(), Some(libc::SIGKILL));
    }

    pub fn wait_for_exit(mut self, deadline: Duration, diagnostic: Option<&str>) -> ExitStatus {
        let status = self.process.wait(deadline);
        if let Some(diagnostic) = diagnostic {
            receive(&self.diagnostics, |line| line.contains(diagnostic));
        }
        status
    }

    pub fn terminate(mut self) {
        let start = Instant::now();
        // Child is still owned and has not been reaped, so its PID cannot be reused.
        assert_eq!(
            unsafe { libc::kill(self.process.0.id() as i32, libc::SIGTERM) },
            0
        );
        assert!(self.process.wait(Duration::from_secs(2)).success());
        let elapsed = start.elapsed();
        assert!(elapsed < Duration::from_secs(2), "{elapsed:?}");
        eprintln!("SIGTERM exit: {elapsed:?}");
    }

    fn url(&self, path: &str) -> String {
        format!("http://{}{path}", self.address)
    }

    pub fn send(&self, input: &Submission) -> Response {
        self.client
            .post(self.url("/submit"))
            .json(input)
            .send()
            .unwrap()
    }

    pub fn send_unacknowledged(&self, input: &Submission) -> TcpStream {
        let mut stream = TcpStream::connect_timeout(&self.address, WAIT).unwrap();
        stream.set_write_timeout(Some(WAIT)).unwrap();
        let body = serde_json::to_string(input).unwrap();
        write!(stream, "POST /submit HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}", body.len()).unwrap();
        stream
    }

    pub fn accepted(&self, input: &Submission) -> JobId {
        decode(self.send(input))
    }

    pub fn status_response(&self, job: u32) -> Response {
        self.client
            .get(self.url(&format!("/status/{job}")))
            .send()
            .unwrap()
    }

    pub fn status(&self, job: u32) -> Status {
        decode(self.status_response(job))
    }

    pub fn search(&self, deadline: Duration) -> reqwest::Result<Vec<Memory>> {
        self.client
            .get(self.url("/search?q=verbatim"))
            .timeout(deadline)
            .send()?
            .error_for_status()?
            .json()
    }

    pub fn assert_missing(&self, job: u32) {
        assert_eq!(self.status_response(job).status(), StatusCode::NOT_FOUND);
    }
}

fn lines(
    reader: impl std::io::Read + Send + 'static,
    route: impl FnMut(String) -> Option<String> + Send + 'static,
) -> mpsc::Receiver<String> {
    let (send, receive) = mpsc::channel();
    thread::spawn(move || {
        for line in BufReader::new(reader)
            .lines()
            .map_while(Result::ok)
            .filter_map(route)
        {
            if send.send(line).is_err() {
                break;
            }
        }
    });
    receive
}

fn receive(rx: &mpsc::Receiver<String>, predicate: impl Fn(&str) -> bool) -> String {
    let deadline = Instant::now() + WAIT;
    let mut seen = Vec::new();
    loop {
        let line = rx
            .recv_timeout(deadline.saturating_duration_since(Instant::now()))
            .unwrap_or_else(|e| panic!("expected event: {e}; saw {seen:?}"));
        if predicate(&line) {
            return line;
        }
        seen.push(line);
    }
}

fn decode<T: DeserializeOwned>(response: Response) -> T {
    let status = response.status();
    let text = response.text().unwrap();
    assert!(status.is_success(), "{status}: {text}");
    serde_json::from_str(&text).unwrap_or_else(|e| panic!("{e}: {text}"))
}

pub fn submission(job: u32, ids: &[u32]) -> Submission {
    Submission {
        request: JobId(job.try_into().unwrap()),
        revisions: ids
            .iter()
            .map(|&id| Revision {
                id: RevisionId(id.try_into().unwrap()),
                original: format!("{id} verbatim first\n{id} verbatim second\n{id} verbatim third"),
            })
            .collect(),
    }
}

pub fn db(path: &Path) -> Connection {
    let c = Connection::open(path).unwrap();
    c.busy_timeout(Duration::from_secs(1)).unwrap();
    c
}

pub fn workflow_states(path: &Path) -> BTreeMap<String, String> {
    db(path)
        .prepare("SELECT workflow_uuid,status FROM workflow_status")
        .unwrap()
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
}

pub fn successful_workflows(path: &Path, jobs: &[u32], revisions: &[u32]) {
    let expected = jobs
        .iter()
        .map(|id| format!("job-{id}"))
        .chain(revisions.iter().map(|id| format!("revision-{id}")))
        .collect::<BTreeSet<_>>();
    eventually(WAIT, || {
        let actual = workflow_states(path);
        let mut ordinary = BTreeSet::new();
        let mut attempts = BTreeMap::<u32, u64>::new();
        for workflow in actual.keys() {
            if let Some(rest) = workflow.strip_prefix("publish-") {
                let (rev, attempt) = rest.split_once('-').unwrap();
                let rev = rev.parse().unwrap();
                assert!(revisions.contains(&rev), "{actual:?}");
                let next = attempts.entry(rev).or_default();
                assert_eq!(attempt, format!("{next:020}"), "{actual:?}");
                *next += 1;
            } else {
                assert!(expected.contains(workflow), "{actual:?}");
                ordinary.insert(workflow.clone());
            }
        }
        (ordinary == expected
            && attempts.len() == revisions.len()
            && actual.values().all(|status| status == "SUCCESS"))
        .then_some(())
    });
}

pub fn job_ids(path: &Path) -> Vec<u32> {
    db(path)
        .prepare("SELECT id FROM jobs ORDER BY id")
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
}

pub fn complete(server: &Server, path: &Path, store: &Fake, job: u32, expected: &[u32]) {
    complete_with_deadline(server, path, store, job, expected, WAIT);
}

pub fn complete_with_deadline(
    server: &Server,
    path: &Path,
    store: &Fake,
    job: u32,
    expected: &[u32],
    deadline: Duration,
) {
    let ids = expected
        .iter()
        .map(|&id| RevisionId(id.try_into().unwrap()))
        .collect::<Vec<_>>();
    let status = eventually(deadline, || {
        let status = server.status(job);
        assert!(status.failed.is_empty(), "{status:?}");
        status.complete().then_some(status)
    });
    assert_eq!(status.expected, ids);
    assert_eq!(status.indexed, ids);
    assert_eq!(status.lexical, ids);
    if server.durare {
        successful_workflows(path, &job_ids(path), expected);
    }
    let conn = db(path);
    let mut stmt = conn
        .prepare("SELECT id, original, stage FROM revisions ORDER BY id")
        .unwrap();
    let revisions = stmt
        .query_map([], |r| {
            Ok((
                r.get::<_, u32>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, i64>(2)?,
            ))
        })
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    let expected_contents = submission(job, expected)
        .revisions
        .into_iter()
        .map(|r| (r.id.0.get(), r.original, 3))
        .collect::<Vec<_>>();
    assert_eq!(revisions, expected_contents);
    let mut stmt = conn
        .prepare("SELECT id,revision,text FROM memories ORDER BY id")
        .unwrap();
    let memories = stmt
        .query_map([], |r| {
            Ok((
                r.get::<_, u64>(0)?,
                r.get::<_, u32>(1)?,
                r.get::<_, String>(2)?,
            ))
        })
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    let wanted = expected
        .iter()
        .flat_map(|&id| {
            [("first", 0), ("second", 1), ("third", 2)].map(move |(word, slot)| {
                (
                    u64::from(id) * 10 + slot,
                    id,
                    format!("{id} verbatim {word}"),
                )
            })
        })
        .collect::<Vec<_>>();
    assert_eq!(memories, wanted);
    let points = store.state.points.lock().unwrap();
    assert_eq!(
        points.keys().copied().collect::<Vec<_>>(),
        wanted.iter().map(|m| m.0).collect::<Vec<_>>()
    );
    for (id, _, _) in wanted {
        assert_eq!(
            points[&id],
            [SENTINEL[0], SENTINEL[1], SENTINEL[2], id as f32]
        );
    }
}

#[derive(Default)]
pub struct PeerState {
    pub points: Mutex<BTreeMap<u64, Vec<f32>>>,
    pub writes: Mutex<BTreeMap<u64, usize>>,
    pub embeds: Mutex<Vec<String>>,
}

#[derive(Clone, Copy, PartialEq)]
pub enum Hold {
    None,
    EmbedFirst,
    EmbedTwo,
    UpsertFirst,
    UpsertTwo,
}

pub struct Fake {
    pub addr: SocketAddr,
    pub state: Arc<PeerState>,
    hold: watch::Sender<Hold>,
    replies: watch::Sender<Replies>,
    stop: tokio_util::sync::CancellationToken,
    thread: Option<thread::JoinHandle<()>>,
}

#[derive(Clone)]
struct Peer {
    state: Arc<PeerState>,
    hold: watch::Receiver<Hold>,
    replies: watch::Receiver<Replies>,
}

struct Replies {
    malformed: bool,
    failing_revisions: Vec<u32>,
    publication: StatusCode,
    grpc: tonic::Code,
}

impl Fake {
    pub fn new(hold: Hold) -> Self {
        Self::start(TcpListener::bind("127.0.0.1:0").unwrap(), hold)
    }

    pub fn start(listener: TcpListener, hold: Hold) -> Self {
        let addr = listener.local_addr().unwrap();
        listener.set_nonblocking(true).unwrap();
        let (hold, rx) = watch::channel(hold);
        let (replies, reply) = watch::channel(Replies {
            malformed: false,
            failing_revisions: vec![],
            publication: StatusCode::NO_CONTENT,
            grpc: tonic::Code::Unavailable,
        });
        let state = Arc::new(PeerState::default());
        let peer = Peer {
            state: state.clone(),
            hold: rx,
            replies: reply,
        };
        let stop = tokio_util::sync::CancellationToken::new();
        let cancel = stop.clone();
        let thread = thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            runtime.block_on(async {
                let listener = tokio::net::TcpListener::from_std(listener).unwrap();
                let router = Router::new()
                    .route("/embed", post(embed))
                    .route("/upsert", post(upsert))
                    .route("/qdrant.Points/Upsert", post(grpc_upsert))
                    .with_state(peer);
                tokio::select! { _ = cancel.cancelled() => {}, result = axum::serve(listener, router) => result.unwrap() }
            });
        });
        Self {
            addr,
            state,
            hold,
            replies,
            stop,
            thread: Some(thread),
        }
    }

    pub fn hold(&self, hold: Hold) {
        self.hold.send_replace(hold);
    }

    pub fn release(&self) {
        self.hold(Hold::None);
    }

    pub fn fail_embeddings_for(&self, revisions: &[u32]) {
        self.replies
            .send_modify(|reply| reply.failing_revisions = revisions.to_vec());
    }

    pub fn malformed_embedding(&self) {
        self.replies.send_modify(|reply| reply.malformed = true);
    }

    pub fn publication_reply(&self, code: StatusCode) {
        self.replies.send_modify(|reply| reply.publication = code);
    }

    pub fn grpc_reply(&self, code: tonic::Code) {
        self.replies.send_modify(|reply| reply.grpc = code);
    }

    pub fn embedding(&self) {
        self.embedding_for(1);
    }

    pub fn embedding_for(&self, id: u32) {
        let expected = format!("{id} verbatim first");
        eventually(WAIT, || {
            self.state
                .embeds
                .lock()
                .unwrap()
                .iter()
                .any(|text| text == &expected)
                .then_some(())
        });
    }

    pub fn applied(&self, id: u64) {
        eventually(WAIT, || {
            self.state
                .points
                .lock()
                .unwrap()
                .contains_key(&id)
                .then_some(())
        });
    }
}

impl Drop for Fake {
    fn drop(&mut self) {
        self.stop.cancel();
        self.thread.take().unwrap().join().unwrap();
    }
}

async fn embed(State(mut peer): State<Peer>, text: String) -> axum::response::Response {
    use axum::response::IntoResponse;
    let first = text == "1 verbatim first";
    let second = text == "2 verbatim first";
    let mut words = text.split_whitespace();
    let revision: u32 = words.next().unwrap().parse().unwrap();
    assert_eq!(words.next(), Some("verbatim"));
    let slot = match words.next().unwrap() {
        "first" => 0,
        "second" => 1,
        "third" => 2,
        unexpected => panic!("unexpected text: {unexpected}"),
    };
    peer.state.embeds.lock().unwrap().push(text);
    peer.hold
        .wait_for(|h| match h {
            Hold::EmbedFirst => !first,
            Hold::EmbedTwo => !first && !second,
            _ => true,
        })
        .await
        .unwrap();
    if peer.replies.borrow().failing_revisions.contains(&revision) {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    }
    if peer.replies.borrow().malformed {
        return "not a vector".into_response();
    }
    let mut vector = SENTINEL.to_vec();
    vector.push((revision * 10 + slot) as f32);
    Json(vector).into_response()
}

async fn upsert(State(mut peer): State<Peer>, Json(points): Json<Vec<Point>>) -> StatusCode {
    let code = peer.replies.borrow().publication;
    if code != StatusCode::NO_CONTENT {
        return code;
    }
    let first = points.iter().any(|point| point.id == 10);
    let second = points.iter().any(|point| point.id == 20);
    for p in points {
        *peer.state.writes.lock().unwrap().entry(p.id).or_default() += 1;
        peer.state.points.lock().unwrap().insert(p.id, p.vector);
    }
    peer.hold
        .wait_for(|h| match h {
            Hold::UpsertFirst => !first,
            Hold::UpsertTwo => !first && !second,
            _ => true,
        })
        .await
        .unwrap();
    StatusCode::NO_CONTENT
}

async fn grpc_upsert(State(peer): State<Peer>) -> axum::response::Response {
    tonic::Status::new(peer.replies.borrow().grpc, "fake Qdrant response").into_http()
}
