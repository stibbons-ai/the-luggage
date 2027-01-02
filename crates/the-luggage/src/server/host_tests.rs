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

use luggage_application::{
    EmbedError, Embedder, PreparedSource, RankedMemory, SemanticMemory, SemanticStoreError,
    StoreError, VectorMatch,
};
use luggage_domain::{
    AcceptedJob, ContentHash, Memory, MemoryId, RevisionId, SearchFilters, SearchHit, SearchLimit,
    SearchQuery, VaultName,
};
use rusqlite::Connection;

use super::*;

#[path = "../../tests/support/run.rs"]
mod child_process;

#[path = "host_workflows.rs"]
mod workflows;

const CHILD_VAULT: &str = "LUGGAGE_HOST_TEST_VAULT";
const CHILD_CLEAN: &str = "LUGGAGE_HOST_TEST_CLEAN";
const CHILD_DIAGNOSTIC: &str = "LUGGAGE_HOST_TEST_DIAGNOSTIC";
const TOKEN: &str = "test-host-token";
const PATH_TOKEN: &str = "test-host-path-token";
const MARKER: &str = "private-panic-payload";

enum Fault {
    Clean,
    Panic,
    Stall,
    Committed,
    ExtractionHold,
    SearchHold,
    PathRead,
    ExpiredSearches(std::sync::atomic::AtomicUsize),
    ExhaustSearchPeerTime,
    EngineDiagnostic,
    Startup,
    Reconcile,
    ReconciliationPanic,
    ExtractionFailures(std::sync::Barrier, std::sync::atomic::AtomicBool),
}

fn hold(message: &'static str) {
    tracing::info!("{message}");
    std::io::stdin().read_exact(&mut [0]).unwrap();
}

struct FaultStore(SqliteStore, Fault);

impl IngestionStore for FaultStore {
    fn preview(
        &self,
        request: &RequestId,
        source: &PreparedSource,
    ) -> Result<luggage_application::SourceChange, StoreError> {
        self.0.preview(request, source)
    }

    fn submit(
        &self,
        request: &RequestId,
        job: &JobId,
        sources: &[PreparedSource],
    ) -> Result<AcceptedJob, StoreError> {
        if request.as_str() == "fault" {
            match self.1 {
                Fault::Panic => panic!("{MARKER}"),
                Fault::Stall => hold("test_store_entered"),
                Fault::EngineDiagnostic => {
                    hold("test_diagnostic_entered");
                    let message = std::env::var(CHILD_DIAGNOSTIC).unwrap();
                    tracing::error!(target: "durare::engine", details = MARKER, "{message}");
                }
                _ => (),
            }
        }
        let accepted = self.0.submit(request, job, sources)?;
        if matches!(self.1, Fault::Committed) {
            hold("test_vault_committed");
        }
        Ok(accepted)
    }

    fn job(&self, job: &JobId) -> Result<AcceptedJob, StoreError> {
        if matches!(self.1, Fault::Stall) && job.as_str().starts_with("stalled-read-") {
            tracing::info!("test_store_entered");
            std::io::stdin().read_exact(&mut [0]).unwrap();
        }
        self.0.job(job)
    }

    fn retry_failed(
        &self,
        job: &JobId,
    ) -> Result<(AcceptedJob, Vec<luggage_application::RevisionAttempt>), StoreError> {
        if job.as_str() == RETRY_FAULT_JOB {
            match self.1 {
                Fault::Panic => panic!("{MARKER}"),
                Fault::Stall => hold("test_store_entered"),
                _ => (),
            }
        }
        self.0.retry_failed(job)
    }
}

impl ExtractionStore for FaultStore {
    fn unfinished_jobs(&self) -> Result<Vec<JobId>, StoreError> {
        if matches!(self.1, Fault::Reconcile) {
            hold("test_reconciliation_entered");
        }
        self.0.unfinished_jobs()
    }

    fn job_revisions(&self, job: &JobId) -> Result<Vec<RevisionId>, StoreError> {
        self.0.job_revisions(job)
    }

    fn revision_job(&self, id: RevisionId) -> Result<Option<JobId>, StoreError> {
        self.0.revision_job(id)
    }

    fn revision_is_pending(&self, id: RevisionId) -> Result<bool, StoreError> {
        if matches!(self.1, Fault::ReconciliationPanic) {
            panic!("{MARKER}");
        }
        self.0.revision_is_pending(id)
    }

    fn revision_retries(&self, id: RevisionId) -> Result<u64, StoreError> {
        self.0.revision_retries(id)
    }

    fn pending_original(
        &self,
        attempt: luggage_application::RevisionAttempt,
    ) -> Result<Option<luggage_application::OriginalPart>, StoreError> {
        if matches!(self.1, Fault::ExtractionHold) && attempt.id.get() == 2 {
            hold("test_extraction_entered");
        }
        if let Fault::ExtractionFailures(barrier, _) = &self.1 {
            barrier.wait();
            return self.0.pending_original(attempt).map(|part| {
                part.map(|mut part| {
                    part.body = vec![0xff];
                    part
                })
            });
        }
        self.0.pending_original(attempt)
    }

    fn complete_revision(
        &self,
        attempt: luggage_application::RevisionAttempt,
        memories: &[Memory<'_>],
    ) -> Result<(), StoreError> {
        self.0.complete_revision(attempt, memories)
    }

    fn fail_revision(
        &self,
        attempt: luggage_application::RevisionAttempt,
    ) -> Result<(), StoreError> {
        if let Fault::ExtractionFailures(_, failed) = &self.1
            && attempt.id.get() == 1
            && !failed.swap(true, std::sync::atomic::Ordering::Relaxed)
        {
            return Err(StoreError::extract(luggage_application::StoreFailure::Full));
        }
        self.0.fail_revision(attempt)
    }
}

impl SemanticStore for FaultStore {
    fn pending_memory(
        &self,
        id: RevisionId,
        position: u64,
        offset: usize,
        max_bytes: usize,
    ) -> Result<Option<SemanticMemory>, SemanticStoreError> {
        self.0.pending_memory(id, position, offset, max_bytes)
    }

    fn mark_semantic_ready(
        &self,
        id: luggage_application::RevisionAttempt,
    ) -> Result<(), SemanticStoreError> {
        self.0.mark_semantic_ready(id)
    }

    fn mark_semantic_failed(
        &self,
        id: luggage_application::RevisionAttempt,
    ) -> Result<(), SemanticStoreError> {
        self.0.mark_semantic_failed(id)
    }

    fn semantic_is_pending(&self, id: RevisionId) -> Result<bool, SemanticStoreError> {
        self.0.semantic_is_pending(id)
    }

    fn has_ready_memories(&self) -> Result<bool, SemanticStoreError> {
        self.0.has_ready_memories()
    }
}

struct HostEmbedder;

impl Embedder for HostEmbedder {
    fn embed_query(&self, input: &str, deadline: Instant) -> Result<Vec<f32>, EmbedError> {
        if Instant::now() >= deadline {
            return Err(EmbedError::DeadlineElapsed);
        }
        Ok(self.embed(&[input])?.pop().expect("singleton"))
    }

    fn count_tokens(&self, input: &str) -> Result<usize, EmbedError> {
        Ok(input.len())
    }

    fn embed(&self, inputs: &[&str]) -> Result<Vec<Vec<f32>>, EmbedError> {
        Ok(vec![
            vec![0.1; luggage_ollama::model().dimensions() as usize];
            inputs.len()
        ])
    }
}

impl SearchStore for FaultStore {
    fn vault_name(&self) -> &VaultName {
        self.0.vault_name()
    }

    fn semantic_scope(
        &self,
        filters: &SearchFilters,
        deadline: Instant,
    ) -> Result<Vec<ContentHash>, StoreError> {
        if matches!(self.1, Fault::ExhaustSearchPeerTime) {
            thread::sleep(
                (deadline - Duration::from_secs(1)).saturating_duration_since(Instant::now()),
            );
        }
        self.0.semantic_scope(filters, deadline)
    }

    fn resolve_chunks(
        &self,
        chunks: &[VectorMatch],
        filters: &SearchFilters,
        deadline: Instant,
    ) -> Result<Vec<Option<MemoryId>>, StoreError> {
        self.0.resolve_chunks(chunks, filters, deadline)
    }

    fn search_hits(
        &self,
        query: &SearchQuery,
        filters: &SearchFilters,
        ranked: &[RankedMemory],
        limit: SearchLimit,
        deadline: Instant,
    ) -> Result<Vec<SearchHit>, StoreError> {
        self.0.search_hits(query, filters, ranked, limit, deadline)
    }

    fn lexical_candidates(
        &self,
        query: &SearchQuery,
        filters: &SearchFilters,
        deadline: Instant,
    ) -> Result<Vec<MemoryId>, StoreError> {
        if matches!(self.1, Fault::SearchHold) {
            hold("test_search_entered");
        }
        let deadline = match &self.1 {
            Fault::ExpiredSearches(remaining)
                if remaining
                    .try_update(
                        std::sync::atomic::Ordering::Relaxed,
                        std::sync::atomic::Ordering::Relaxed,
                        |count| count.checked_sub(1),
                    )
                    .is_ok() =>
            {
                let now = Instant::now();
                assert!(
                    deadline <= now + Duration::from_secs(10),
                    "search deadline exceeds the tool's 10 s budget"
                );
                now
            }
            _ => deadline,
        };
        self.0.lexical_candidates(query, filters, deadline)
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
            let abandoned = CancellationToken::new();
            let _log = logging::init(abandoned.clone());
            let path = PathBuf::from(path);
            let (store, _) = SqliteStore::open(
                &path,
                VaultName::new("work".into()).unwrap(),
                luggage_ollama::model(),
            )
            .unwrap();
            let fault = if std::env::var_os(CHILD_CLEAN).is_some() {
                Fault::Clean
            } else {
                fault
            };
            if matches!(fault, Fault::Startup) {
                hold("test_vault_verified");
            }
            let (path, identity) = store.location();
            let vault = (path.to_owned(), identity);
            let peers = Arc::new(SemanticPeers::new(
                HostEmbedder,
                luggage_contracts::FakeVectorStore::default(),
                luggage_ollama::model(),
            ));
            let paths = matches!(fault, Fault::PathRead).then(|| {
                crate::server_path::STALL_READ.store(true, std::sync::atomic::Ordering::Relaxed);
                (
                    Sha256::digest(PATH_TOKEN).into(),
                    ApprovedRoots(vec![path.parent().unwrap().to_owned()].into()),
                )
            });
            if let Err(error) = host(
                "127.0.0.1:0".parse().unwrap(),
                None,
                Credentials {
                    main: Sha256::digest(TOKEN).into(),
                    paths,
                },
                FaultStore(store, fault),
                vault,
                &peers,
                abandoned,
            ) {
                wire::log_failure(Uuid::new_v4(), &error);
                drop(_log);
                std::process::exit(1);
            }
            return None;
        }
        let mut host = Self::spawn(case, path, |_| ());
        host.await_ready();
        Some(host)
    }

    fn spawn(case: &str, path: &Path, configure: impl FnOnce(&mut Command)) -> Self {
        let stdout = tempfile::NamedTempFile::new().unwrap();
        let mut command = Command::new(std::env::current_exe().unwrap());
        command
            .args(["--exact", case, "--nocapture"])
            .env(CHILD_VAULT, path)
            .stdin(Stdio::piped())
            .stdout(stdout.reopen().unwrap())
            .stderr(Stdio::piped());
        configure(&mut command);
        let mut child = child_process::spawn(&mut command);
        let stderr = child.stderr.take().unwrap();
        let (send, logs) = mpsc::channel();
        thread::spawn(move || {
            for line in BufReader::new(stderr).lines().map_while(Result::ok) {
                if send.send(line).is_err() {
                    break;
                }
            }
        });
        Self {
            child,
            address: "127.0.0.1:0".parse().unwrap(),
            logs,
            seen: Vec::new(),
            stdout,
        }
    }

    fn await_ready(&mut self) {
        self.address = self.event("server_ready")["listen"]
            .as_str()
            .unwrap()
            .parse()
            .unwrap();
    }

    fn event(&mut self, message: &str) -> Value {
        self.event_matching(&[message])
    }

    fn event_matching(&mut self, messages: &[&str]) -> Value {
        let deadline = Instant::now() + Duration::from_secs(32);
        loop {
            let line = self
                .logs
                .recv_timeout(deadline.saturating_duration_since(Instant::now()))
                .unwrap_or_else(|error| panic!("missing {messages:?}: {error}; {:?}", self.seen));
            let fields = serde_json::from_str::<Value>(&line).unwrap_or_default()["fields"].take();
            self.seen.push(line);
            if fields["message"]
                .as_str()
                .is_some_and(|message| messages.contains(&message))
            {
                return fields;
            }
        }
    }

    fn submit(&self, id: &str) -> TcpStream {
        self.tool(
            "luggage_ingest",
            json!({
                "request_id":id,"sources":[{"key":"note","content":"original"}]
            }),
        )
    }

    fn tool(&self, name: &str, arguments: Value) -> TcpStream {
        self.tool_as(TOKEN, name, arguments)
    }

    fn tool_as(&self, token: &str, name: &str, arguments: Value) -> TcpStream {
        self.framed_tool(token, name, arguments, false, 0)
    }

    fn framed_tool(
        &self,
        token: &str,
        name: &str,
        arguments: Value,
        chunked: bool,
        padding: usize,
    ) -> TcpStream {
        let mut payload = json!({"jsonrpc":"2.0","id":1,"method":"tools/call","params":{
            "name": name, "arguments": arguments
        }})
        .to_string();
        payload.extend(std::iter::repeat_n(' ', padding));
        let mut stream = TcpStream::connect_timeout(&self.address, Duration::from_secs(2)).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(3)))
            .unwrap();
        stream
            .set_write_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        write!(stream, "POST /mcp HTTP/1.1\r\nHost: {}\r\nAuthorization: Bearer {token}\r\nAccept: application/json, text/event-stream\r\nContent-Type: application/json\r\nConnection: close\r\n", self.address).unwrap();
        if chunked {
            write!(
                stream,
                "Transfer-Encoding: chunked\r\n\r\n{:x}\r\n{payload}\r\n0\r\n\r\n",
                payload.len()
            )
            .unwrap();
        } else {
            write!(stream, "Content-Length: {}\r\n\r\n{payload}", payload.len()).unwrap();
        }
        stream
    }

    fn release(&mut self) {
        self.child.stdin.as_mut().unwrap().write_all(b"x").unwrap();
    }

    fn signal_term(&self) {
        let signal = child_process::output(
            Command::new("/bin/kill").args(["-TERM", &self.child.id().to_string()]),
        );
        assert!(signal.status.success(), "{signal:?}");
    }

    fn terminate(&mut self, limit: Duration) -> Duration {
        let start = Instant::now();
        self.signal_term();
        self.finish(limit.saturating_sub(start.elapsed())) - start
    }

    fn finish(&mut self, limit: Duration) -> Instant {
        let status = child_process::wait(&mut self.child, limit);
        let exited = Instant::now();
        self.seen.extend(self.logs.iter());
        assert!(status.success(), "{:?}", self.seen);
        exited
    }
}

impl Drop for Host {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn response(mut stream: TcpStream) -> String {
    let mut reply = String::new();
    stream.read_to_string(&mut reply).unwrap();
    assert!(reply.starts_with("HTTP/1.1 200 "), "{reply}");
    assert!(!reply.contains(MARKER), "{reply}");
    let (_, body) = reply.split_once("\r\n\r\n").unwrap();
    body.to_owned()
}

fn receipt(stream: TcpStream) -> Value {
    serde_json::from_str::<Value>(&response(stream)).unwrap()["result"]["structuredContent"].take()
}

const RETRY_FAULT_JOB: &str = "test-private-retry";

fn retry_fault(host: &Host) -> TcpStream {
    host.tool(
        "luggage_job",
        json!({"job_id": RETRY_FAULT_JOB, "retry_failed": true}),
    )
}

fn retry_error(stream: TcpStream, code: &str, cause: &str, retryability: &str) -> Value {
    let reply = response(stream);
    let error =
        serde_json::from_str::<Value>(&reply).unwrap()["result"]["structuredContent"]["error"]
            .take();
    assert_eq!(
        error,
        json!({"code":code, "operation":"retry", "cause":cause, "retryability":retryability, "effect":"unknown", "job_id":RETRY_FAULT_JOB})
    );
    assert_eq!(
        crate::client::tests::decoded_job_error(reply.as_bytes(), true, RETRY_FAULT_JOB, TOKEN),
        error
    );
    error
}

fn assert_retry_attributed(logs: &[String], error: &Value) {
    let events = logs
        .iter()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .map(|mut line| line["fields"].take())
        .filter(|fields| fields["message"] == "operation_failed" && fields["operation"] == "retry")
        .collect::<Vec<_>>();
    assert_eq!(events.len(), 1, "{logs:?}");
    assert!(Uuid::parse_str(events[0]["correlation_id"].as_str().unwrap()).is_ok());
    for key in ["code", "operation", "cause", "retryability", "effect"] {
        assert_eq!(events[0][key], error[key]);
    }
    assert_eq!(
        events[0]["job_id_sha256"],
        ContentHash::new(Sha256::digest(RETRY_FAULT_JOB.as_bytes()).into()).to_string()
    );
    assert!(events[0].get("job_id").is_none());
    assert!(
        !logs
            .iter()
            .any(|line| line.contains(RETRY_FAULT_JOB) || line.contains(MARKER))
    );
}

#[test]
fn revision_job_lookup_obeys_store_contract() {
    let root = tempfile::tempdir().unwrap();
    let (store, _) = SqliteStore::open(
        &root.path().join("vault"),
        VaultName::new("work".into()).unwrap(),
        luggage_contracts::model(),
    )
    .unwrap();
    let store = FaultStore(store, Fault::Clean);
    luggage_contracts::revision_job_contract(&store, &store);
    luggage_contracts::retry_contract(&store, &store);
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
    let retry = retry_error(
        retry_fault(&host),
        "internal",
        "blocking_task_failed",
        "permanent",
    );
    assert_eq!(receipt(host.submit("next"))["state"], "accepted");
    host.terminate(Duration::from_secs(3));
    assert_retry_attributed(&host.seen, &retry);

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
    assert_eq!(panics.len(), 2, "{stderr}");
    for panic in panics {
        assert!(panic["line"].is_number(), "{stderr}");
        assert_eq!(panic["file"], "host_tests.rs", "{stderr}");
    }
    let failures = events
        .iter()
        .filter(|fields| fields["message"] == "operation_failed" && fields["operation"] == "ingest")
        .collect::<Vec<_>>();
    assert_eq!(failures.len(), 1, "{stderr}");
    let correlation = Uuid::parse_str(failures[0]["correlation_id"].as_str().unwrap()).unwrap();
    assert!(!correlation.is_nil(), "{stderr}");
    for key in ["code", "operation", "cause", "retryability", "effect"] {
        assert_eq!(failures[0][key], error[key], "{stderr}");
    }
    assert_eq!(
        failures[0]["request_id_sha256"],
        "f1c562eae32f9cc2a97dc9d768b89d1b3f937a2a95e812e94bdc033a075d7a1f",
        "{stderr}"
    );
    for absent in ["request_id", "job_id", "job_id_sha256"] {
        assert!(failures[0].get(absent).is_none(), "{stderr}");
    }
}

#[test]
fn held_path_read_leaves_content_status_and_search_live_and_shutdown_bounded() {
    let dir = tempfile::tempdir().unwrap();
    let Some(mut host) = Host::start(
        "server::host_tests::held_path_read_leaves_content_status_and_search_live_and_shutdown_bounded",
        &dir.path().join("vault"),
        Fault::PathRead,
    ) else {
        return;
    };
    let path = dir.path().join("private-held.md");
    fs::write(&path, "private-held-content").unwrap();
    let invalid = receipt(host.tool_as(
        PATH_TOKEN,
        "luggage_ingest",
        json!({"request_id":"private invalid","path":path}),
    ));
    assert_eq!(invalid["error"]["cause"], "invalid_request_id");
    assert_eq!(invalid["error"]["effect"], "not_applied");
    let pending = host.framed_tool(
        PATH_TOKEN,
        "luggage_ingest",
        json!({"request_id":"held","path":path}),
        true,
        0,
    );
    host.event("test_path_read_entered");
    let queued = host.framed_tool(
        PATH_TOKEN,
        "luggage_ingest",
        json!({"request_id":"queued","path":path}),
        true,
        0,
    );
    host.event("test_operation_waiting");
    let supplied = |token, id, key| {
        receipt(host.tool_as(
        token,
        "luggage_ingest",
        json!({"request_id":id,"sources":[{"key":key,"content":format!("original\n\n{}", " ".repeat(SMALL_BODY))}]}),
    ))
    };
    let accepted = supplied(TOKEN, "overlap", "note");
    assert_eq!(
        supplied(PATH_TOKEN, "local-overlap", "other")["request_id"],
        "local-overlap"
    );
    let oversized = receipt(host.framed_tool(
        PATH_TOKEN,
        "luggage_ingest",
        json!({"request_id":"padded","path":path}),
        false,
        SMALL_BODY,
    ));
    assert_eq!(
        oversized["error"],
        json!({
            "code":"payload_too_large","operation":"ingest","cause":"path_body_too_large",
            "retryability":"permanent","effect":"not_applied","request_id":"padded"
        })
    );
    let job = &accepted["job_id"];
    let deadline = Instant::now() + Duration::from_secs(3);
    loop {
        let status = receipt(host.tool("luggage_job", json!({"job_id":job})));
        if status["lexical"] == "ready" {
            break;
        }
        assert_eq!(status["lexical"], "pending");
        assert!(Instant::now() < deadline, "{status}");
        thread::sleep(Duration::from_millis(20));
    }
    let search = receipt(host.tool(
        "luggage_search",
        json!({"query":"original","mode":"lexical"}),
    ));
    let hit = &search["hits"][0];
    assert!(hit["excerpt"].as_str().unwrap().starts_with("original"));
    assert!(host.terminate(Duration::from_secs(8)) < Duration::from_secs(7));
    assert!(
        host.seen
            .iter()
            .any(|line| line.contains("shutdown_deadline"))
    );
    assert!(!host.seen.iter().any(|line| line.contains("private-held")));
    assert_eq!(
        host.seen
            .iter()
            .filter(|line| line.contains("path_body_too_large"))
            .count(),
        1
    );
    drop((pending, queued));
}

#[test]
fn held_search_leaves_status_and_ingestion_responsive() {
    let case = "server::host_tests::held_search_leaves_status_and_ingestion_responsive";
    let dir = tempfile::tempdir().unwrap();
    let Some(mut host) = Host::start(case, &dir.path().join("vault"), Fault::SearchHold) else {
        return;
    };
    let accepted = receipt(host.submit("seed"));
    let job = &accepted["job_id"];
    let search = host.tool(
        "luggage_search",
        json!({"query": "original", "mode": "lexical"}),
    );
    host.event("test_search_entered");
    assert_eq!(
        receipt(host.tool("luggage_job", json!({"job_id": job})))["state"],
        "accepted"
    );
    assert_eq!(receipt(host.submit("overlap"))["state"], "accepted");
    host.release();
    assert!(receipt(search)["hits"].is_array());
    host.terminate(Duration::from_secs(3));
}

#[test]
fn stalled_write_bounds_admission_and_leaves_status_responsive() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("vault");
    let Some(mut host) = Host::start(
        "server::host_tests::stalled_write_bounds_admission_and_leaves_status_responsive",
        &path,
        Fault::Stall,
    ) else {
        return;
    };
    let accepted = receipt(host.submit("first"));
    let running = host.submit("fault");
    host.event("test_store_entered");
    let mut queued = Vec::new();
    for index in 0..7 {
        let stream = host.submit(&format!("queued-{index}"));
        host.event("test_operation_waiting");
        stream
            .set_read_timeout(Some(Duration::from_secs(13)))
            .unwrap();
        queued.push(stream);
    }
    let assert_overloaded = |error: &Value, id: &str, cause: &str| {
        assert_eq!(
            *error,
            json!({
                "code":"overloaded", "operation":"ingest", "cause":cause,
                "retryability":"retryable", "effect":"not_applied", "request_id":id,
            })
        );
    };
    assert_overloaded(
        &receipt(host.submit("ninth"))["error"],
        "ninth",
        "operation_pool_full",
    );
    let retry = receipt(host.tool(
        "luggage_job",
        json!({"job_id": accepted["job_id"], "retry_failed":true}),
    ));
    assert_eq!(
        retry["error"],
        json!({
            "code":"overloaded", "operation":"retry", "cause":"operation_pool_full",
            "retryability":"retryable", "effect":"not_applied", "job_id":accepted["job_id"],
        })
    );
    assert_eq!(
        receipt(host.tool("luggage_job", json!({"job_id": accepted["job_id"]}))),
        accepted
    );

    for (index, stream) in queued.into_iter().enumerate() {
        assert_overloaded(
            &receipt(stream)["error"],
            &format!("queued-{index}"),
            "operation_wait_deadline",
        );
    }
    running
        .set_read_timeout(Some(Duration::from_secs(3)))
        .unwrap();
    assert_eq!(receipt(running)["error"]["effect"], "unknown");
    host.release();
    host.terminate(Duration::from_secs(5));
    let jobs: u32 = Connection::open(path)
        .unwrap()
        .query_row("SELECT count(*) FROM jobs", [], |row| row.get(0))
        .unwrap();
    assert_eq!(jobs, 2, "only the first and running submissions may write");
}

#[test]
fn stalled_retry_reports_unknown_and_releases_slot_after_store_returns() {
    let dir = tempfile::tempdir().unwrap();
    let Some(mut host) = Host::start(
        "server::host_tests::stalled_retry_reports_unknown_and_releases_slot_after_store_returns",
        &dir.path().join("vault"),
        Fault::Stall,
    ) else {
        return;
    };
    let stream = retry_fault(&host);
    host.event("test_store_entered");
    stream
        .set_read_timeout(Some(Duration::from_secs(13)))
        .unwrap();
    let accepted = receipt(host.tool("luggage_job", json!({"job_id":"missing"})));
    assert_eq!(accepted["error"]["code"], "job_not_found");
    let retry = retry_error(
        stream,
        "deadline_exceeded",
        "operation_deadline",
        "retryable",
    );
    host.release();
    assert_eq!(receipt(host.submit("next"))["state"], "accepted");
    host.terminate(Duration::from_secs(3));
    assert_retry_attributed(&host.seen, &retry);
}

#[test]
fn stalled_read_reports_not_applied_and_bounds_admission() {
    let dir = tempfile::tempdir().unwrap();
    let Some(mut host) = Host::start(
        "server::host_tests::stalled_read_reports_not_applied_and_bounds_admission",
        &dir.path().join("vault"),
        Fault::Stall,
    ) else {
        return;
    };
    let read = |host: &Host, index| {
        let stream = host.tool(
            "luggage_job",
            json!({"job_id": format!("stalled-read-{index}")}),
        );
        stream
            .set_read_timeout(Some(Duration::from_secs(13)))
            .unwrap();
        stream
    };
    let running = read(&host, 0);
    host.event("test_store_entered");
    let queued = (1..8)
        .map(|index| {
            let stream = read(&host, index);
            assert_eq!(host.event("test_operation_waiting")["operation"], "job");
            stream
        })
        .collect::<Vec<_>>();
    let check = |stream, index, code, cause| {
        assert_eq!(
            receipt(stream)["error"],
            json!({
                "code": code, "operation": "job", "cause": cause, "retryability": "retryable",
                "effect": "not_applied", "job_id": format!("stalled-read-{index}"),
            })
        );
    };
    let ninth = read(&host, 8);
    ninth
        .set_read_timeout(Some(Duration::from_secs(3)))
        .unwrap();
    check(ninth, 8, "overloaded", "operation_pool_full");
    assert_eq!(receipt(host.submit("while-reading"))["state"], "accepted");
    check(running, 0, "deadline_exceeded", "operation_deadline");
    for (index, stream) in (1..8).zip(queued) {
        check(stream, index, "overloaded", "operation_wait_deadline");
    }
    host.release();
    host.terminate(Duration::from_secs(5));
}

#[test]
fn disconnect_cancels_waiter_but_preserves_dispatched_write() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("vault");
    let Some(mut host) = Host::start(
        "server::host_tests::disconnect_cancels_waiter_but_preserves_dispatched_write",
        &path,
        Fault::Stall,
    ) else {
        return;
    };
    let running = host.submit("fault");
    host.event("test_store_entered");
    let waiting = host.submit("disconnected");
    host.event("test_operation_waiting");
    drop(waiting);
    let error = host.event("operation_failed");
    assert_eq!(error["cause"], "caller_disconnected");
    assert_eq!(error["effect"], "not_applied");

    drop(running);
    host.signal_term();
    host.event("test_shutdown_started");
    host.release();
    host.finish(Duration::from_secs(5));

    let db = Connection::open(path).unwrap();
    let (id, original): (String, Vec<u8>) = db
        .query_row(
            "SELECT request_id, original FROM jobs CROSS JOIN originals",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!(id, "fault");
    assert_eq!(original, b"original");
    assert_eq!(
        db.query_row("SELECT count(*) FROM jobs", [], |row| row.get::<_, u32>(0))
            .unwrap(),
        1
    );
}

#[test]
fn shutdown_drains_dispatched_ingestion_and_preserves_its_decision() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("vault");
    let Some(mut host) = Host::start(
        "server::host_tests::shutdown_drains_dispatched_ingestion_and_preserves_its_decision",
        &path,
        Fault::Stall,
    ) else {
        return;
    };
    let running = host.submit("fault");
    host.event("test_store_entered");
    let waiting = host.submit("waiting");
    host.event("test_operation_waiting");
    host.signal_term();
    host.event("test_shutdown_started");
    host.release();
    let running = receipt(running);
    let waiting = receipt(waiting);
    host.finish(Duration::from_secs(5));
    let db = Connection::open(path).unwrap();
    for (id, job) in [("fault", running), ("waiting", waiting)] {
        let stored: String = db
            .query_row("SELECT id FROM jobs WHERE request_id=?1", [id], |row| {
                row.get(0)
            })
            .unwrap();
        assert_eq!(job["job_id"], stored);
        assert_eq!(job["state"], "accepted");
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
    let mut waiting = host.submit("waiting");
    host.event("test_operation_waiting");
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
    assert_eq!(
        waiting.read(&mut byte).unwrap(),
        0,
        "waiter received a decision"
    );
    let db = Connection::open(path).unwrap();
    assert_eq!(
        db.query_row("SELECT count(*) FROM jobs", [], |row| row.get::<_, u32>(0))
            .unwrap(),
        0
    );
}
