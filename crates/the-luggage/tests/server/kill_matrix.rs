use std::os::unix::process::ExitStatusExt;
use std::{
    io,
    process::ExitStatus,
    task::{Context, Poll},
};

use axum::{
    body::{Body, Bytes},
    response::{IntoResponse, Response},
};
use rusqlite::OptionalExtension;

use super::super::support::tool_request;
use super::*;

const PAGES: usize = 18;
const DEADLINE: Duration = Duration::from_secs(12);
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Window {
    Acceptance = 1,
    Accepted,
    Parent,
    Fanout,
    ExtractionOpen,
    ExtractionCommitted,
    StartSemantic,
    Embedding,
    BeforeUpsert,
    AfterUpsert,
    SecondBatch,
    ReadinessOpen,
    ReadinessCommitted,
    IndexCheckpointed,
    ExtractionFailed,
    ExtractionRetryReset,
    ExtractionRetryRuns,
    IndexFailed,
    IndexRetryReset,
    IndexRetryRuns,
    ReplacementOpen,
    ReplacementCommitted,
    Repeated,
    ExtractionPrefix,
}

impl Window {
    fn pages(self) -> usize {
        if self == Self::ExtractionPrefix {
            1001
        } else {
            PAGES
        }
    }

    fn retry(self) -> bool {
        matches!(
            self,
            Self::ExtractionRetryReset
                | Self::ExtractionRetryRuns
                | Self::IndexRetryReset
                | Self::IndexRetryRuns
        )
    }

    fn index_retry(self) -> bool {
        matches!(self, Self::IndexRetryReset | Self::IndexRetryRuns)
    }

    fn replacement(self) -> bool {
        matches!(self, Self::ReplacementOpen | Self::ReplacementCommitted)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Hold {
    Sql(&'static str, &'static str),
    Embed,
    Upsert(usize),
    LostReply,
}
use Hold::*;

// SQL predicates refer to the first revision of the current submission ($r).
const WINDOWS: [(Window, &str, Hold); 23] = [
    (
        Window::Acceptance,
        "acceptance open",
        Sql("AFTER INSERT ON job_revisions", "NEW.revision_id=$next"),
    ),
    (
        Window::Accepted,
        "accepted, parent absent",
        Sql(
            "BEFORE INSERT ON workflow_status",
            "NEW.workflow_uuid='job-' || (SELECT id FROM jobs WHERE request_id='$request')",
        ),
    ),
    (
        Window::Parent,
        "parent stored, first child absent",
        Sql(
            "BEFORE INSERT ON workflow_status",
            "NEW.workflow_uuid='revision-$r'",
        ),
    ),
    (
        Window::Fanout,
        "first child checkpointed, second checkpoint and third child absent",
        Sql(
            "BEFORE INSERT ON operation_outputs",
            "NEW.child_workflow_id='revision-$next'",
        ),
    ),
    (
        Window::ExtractionOpen,
        "extraction open",
        Sql(
            "AFTER UPDATE OF lexical ON revisions",
            "NEW.id=$r AND NEW.lexical='ready'",
        ),
    ),
    (
        Window::ExtractionCommitted,
        "extraction committed, step absent",
        Sql(
            "BEFORE INSERT ON operation_outputs",
            "NEW.workflow_uuid='revision-$r' AND NEW.function_name='extract-revision'",
        ),
    ),
    (
        Window::StartSemantic,
        "extraction checkpointed, semantic child absent",
        Sql(
            "BEFORE INSERT ON workflow_status",
            "NEW.workflow_uuid='semantic-$r'",
        ),
    ),
    (Window::Embedding, "embedding in flight", Embed),
    (
        Window::BeforeUpsert,
        "upsert in flight before persistence",
        Upsert(1),
    ),
    (
        Window::AfterUpsert,
        "upsert persisted, reply lost",
        LostReply,
    ),
    (
        Window::SecondBatch,
        "first batch confirmed, final upsert in flight",
        Upsert(2),
    ),
    (
        Window::ReadinessOpen,
        "readiness open",
        Sql(
            "AFTER UPDATE OF semantic ON revisions",
            "NEW.id=$r AND NEW.semantic='ready'",
        ),
    ),
    (
        Window::ReadinessCommitted,
        "readiness committed, step absent",
        Sql(
            "BEFORE INSERT ON operation_outputs",
            "NEW.workflow_uuid='semantic-$r' AND NEW.function_name='index-revision'",
        ),
    ),
    (
        Window::IndexCheckpointed,
        "index step checkpointed, workflow unfinished",
        Sql(
            "BEFORE UPDATE OF status ON workflow_status",
            "NEW.workflow_uuid='semantic-$r' AND NEW.status='SUCCESS'",
        ),
    ),
    (
        Window::ExtractionFailed,
        "extraction failure committed, step absent",
        Sql(
            "BEFORE INSERT ON operation_outputs",
            "NEW.workflow_uuid='revision-$r' AND NEW.function_name='extract-revision'",
        ),
    ),
    (
        Window::ExtractionRetryReset,
        "retry committed, run absent",
        Sql(
            "BEFORE INSERT ON workflow_status",
            "NEW.workflow_uuid='revision-$r-retry-1'",
        ),
    ),
    (
        Window::ExtractionRetryRuns,
        "retry embedding in flight",
        Embed,
    ),
    (
        Window::IndexFailed,
        "indexing failure committed, step absent",
        Sql(
            "BEFORE INSERT ON operation_outputs",
            "NEW.workflow_uuid='semantic-$r' AND NEW.function_name='index-revision'",
        ),
    ),
    (
        Window::IndexRetryReset,
        "indexing retry committed, run absent",
        Sql(
            "BEFORE INSERT ON workflow_status",
            "NEW.workflow_uuid='revision-$r-retry-1'",
        ),
    ),
    (
        Window::IndexRetryRuns,
        "indexing retry embedding in flight",
        Embed,
    ),
    (
        Window::ReplacementOpen,
        "replacement extraction open",
        Sql(
            "AFTER UPDATE OF lexical ON revisions",
            "NEW.id=$r AND NEW.lexical='ready'",
        ),
    ),
    (
        Window::ReplacementCommitted,
        "replacement extraction committed, step absent",
        Sql(
            "BEFORE INSERT ON operation_outputs",
            "NEW.workflow_uuid='revision-$r' AND NEW.function_name='extract-revision'",
        ),
    ),
    (
        Window::ExtractionPrefix,
        "first extraction batch committed, next batch open",
        Sql(
            "BEFORE INSERT ON memories",
            "NEW.revision_id=$r AND NEW.position=1000",
        ),
    ),
];

#[derive(Default)]
struct PeerState {
    points: Mutex<BTreeMap<String, Value>>,
    calls: Mutex<Vec<Call>>,
    gate: Mutex<Option<Gate>>,
    refuse_embed: Mutex<Option<String>>,
}

#[derive(Debug)]
enum Call {
    Embed(Vec<String>),
    Lookup(Vec<String>),
    Upsert(Vec<String>),
}

struct Gate {
    key: String,
    hold: Hold,
    entered: mpsc::Sender<oneshot::Sender<()>>,
}

impl Gate {
    async fn pause(self) -> bool {
        let (release, held) = oneshot::channel();
        self.entered.send(release).unwrap();
        held.await.is_ok()
    }
}

impl PeerState {
    fn arm(&self, key: &str, hold: Hold) -> mpsc::Receiver<oneshot::Sender<()>> {
        let (entered, receive) = mpsc::channel();
        assert!(
            self.gate
                .lock()
                .unwrap()
                .replace(Gate {
                    key: key.to_owned(),
                    hold,
                    entered
                })
                .is_none()
        );
        receive
    }

    fn take_gate(&self, hold: Hold, matches_target: impl FnOnce(&str) -> bool) -> Option<Gate> {
        let mut gate = self.gate.lock().unwrap();
        if gate
            .as_ref()
            .is_some_and(|g| g.hold == hold && matches_target(&g.key))
        {
            return gate.take();
        }
        None
    }

    fn point_count(&self, key: &str) -> usize {
        self.points
            .lock()
            .unwrap()
            .values()
            .filter(|p| p["source_key"] == key)
            .count()
    }

    fn points_for(&self, key: &str) -> BTreeMap<String, Value> {
        self.points
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, p)| p["source_key"] == key)
            .map(|(id, p)| (id.clone(), p.clone()))
            .collect()
    }
}

// The response has no successful body, even though the full PUT was persisted.
struct LostBody;

impl http_body::Body for LostBody {
    type Data = Bytes;
    type Error = io::Error;

    fn poll_frame(
        self: std::pin::Pin<&mut Self>,
        _: &mut Context<'_>,
    ) -> Poll<Option<Result<http_body::Frame<Bytes>, io::Error>>> {
        Poll::Ready(Some(Err(io::Error::from(io::ErrorKind::ConnectionReset))))
    }
}

fn serve_peers(ollama: TcpListener, qdrant: TcpListener, peer: Arc<PeerState>) -> [Peer; 2] {
    let embedding = Router::new()
        .route("/api/tags", get(ollama_tags))
        .route(
            "/api/embed",
            post(
                |State(peer): State<Arc<PeerState>>, Json(body): Json<Value>| async move {
                    let inputs: Vec<String> =
                        serde_json::from_value(body["input"].clone()).unwrap();
                    let count = inputs.len();
                    let gate =
                        peer.take_gate(Embed, |key| inputs.iter().any(|text| text.contains(key)));
                    let refused = peer
                        .refuse_embed
                        .lock()
                        .unwrap()
                        .as_ref()
                        .is_some_and(|text| inputs.iter().any(|input| input.contains(text)));
                    // Count the request before notifying the killer: disconnect can drop this handler.
                    peer.calls.lock().unwrap().push(Call::Embed(inputs));
                    if let Some(gate) = gate
                        && !gate.pause().await
                    {
                        return Response::new(Body::new(LostBody));
                    }
                    if refused {
                        return (
                            axum::http::StatusCode::BAD_REQUEST,
                            Json(json!({"error":"input refused"})),
                        )
                            .into_response();
                    }
                    Json(json!({"embeddings":vec![vector(); count]})).into_response()
                },
            ),
        )
        .with_state(peer.clone());
    let index =
        Router::new()
            .route(
                "/collections/{collection}",
                get(|| async {
                    Json(result(
                        json!({"config":{"params":{"vectors":{"size":2560,"distance":"Cosine"}}}}),
                    ))
                }),
            )
            .route(
                "/collections/{collection}/points",
                post(
                    |State(peer): State<Arc<PeerState>>, Json(body): Json<Value>| async move {
                        let ids: Vec<String> = serde_json::from_value(body["ids"].clone()).unwrap();
                        let found: Vec<_> = {
                            let points = peer.points.lock().unwrap();
                            ids.iter()
                                .filter(|id| points.contains_key(*id))
                                .map(|id| json!({"id":id}))
                                .collect()
                        };
                        peer.calls.lock().unwrap().push(Call::Lookup(ids));
                        Json(result(json!(found)))
                    },
                )
                .put(
                    |State(peer): State<Arc<PeerState>>, Json(body): Json<Value>| async move {
                        let batch = body["points"].as_array().unwrap();
                        let key = batch[0]["payload"]["source_key"].as_str().unwrap();
                        assert!(batch.iter().all(|p| p["payload"]["source_key"] == key));
                        assert!(batch.iter().all(|p| {
                            p["vector"].as_array().is_some_and(|v| {
                                v.len() == luggage_ollama::model().dimensions() as usize
                                    && v.iter().all(Value::is_number)
                            })
                        }));
                        let ids: Vec<_> = batch
                            .iter()
                            .map(|p| p["id"].as_str().unwrap().to_owned())
                            .collect();
                        peer.calls.lock().unwrap().push(Call::Upsert(ids));
                        let batch_no = usize::from(peer.point_count(key) != 0) + 1;
                        if let Some(gate) = peer.take_gate(Upsert(batch_no), |target| target == key)
                            && !gate.pause().await
                        {
                            return Response::new(Body::new(LostBody));
                        }
                        {
                            let mut points = peer.points.lock().unwrap();
                            points.extend(batch.iter().map(|p| {
                                (p["id"].as_str().unwrap().to_owned(), p["payload"].clone())
                            }));
                        }
                        if let Some(gate) = peer.take_gate(LostReply, |target| target == key) {
                            gate.pause().await;
                            return Response::new(Body::new(LostBody));
                        }
                        Json(result(json!({"status":"completed"}))).into_response()
                    },
                ),
            )
            .with_state(peer);
    [Peer::serve(ollama, embedding), Peer::serve(qdrant, index)]
}

struct Vault {
    db: Connection,
    peer: Arc<PeerState>,
    fixture: Fixture,
    _peers: [Peer; 2],
}

impl Vault {
    fn start() -> (Self, Server) {
        let (fixture, ollama, qdrant) = local_pair();
        let peer = Arc::new(PeerState::default());
        let peers = serve_peers(ollama, qdrant, peer.clone());
        let server = fixture.start();
        let db = Connection::open(&fixture.vault).unwrap();
        db.busy_timeout(Duration::from_secs(3)).unwrap();
        db.execute_batch(
            "CREATE VIRTUAL TABLE temp.tokens USING fts5vocab(main, memory_fts, instance)",
        )
        .unwrap();
        (
            Self {
                db,
                peer,
                fixture,
                _peers: peers,
            },
            server,
        )
    }
}

fn rows<T>(
    db: &Connection,
    sql: &str,
    map: impl FnMut(&rusqlite::Row<'_>) -> rusqlite::Result<T>,
) -> Vec<T> {
    db.prepare(sql)
        .unwrap()
        .query_map([], map)
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

fn count(db: &Connection, sql: &str) -> i64 {
    db.query_row(sql, [], |row| row.get(0)).unwrap()
}

fn until<T>(why: &str, mut observe: impl FnMut() -> Option<T>) -> T {
    let deadline = Instant::now() + DEADLINE;
    loop {
        if let Some(value) = observe() {
            return value;
        }
        assert!(Instant::now() < deadline, "{why}");
        thread::sleep(Duration::from_millis(5));
    }
}

#[derive(Debug, PartialEq)]
struct Snapshot {
    memories: Vec<(i64, i64, Option<String>, String)>,
    tokens: Vec<(i64, i64, String, i64)>,
    points: BTreeMap<String, Value>,
    sources: Value,
}

struct Case {
    window: Window,
    revision: i64,
    key: String,
    good: String,
    body: String,
    request: String,
}

impl Case {
    fn new(db: &Connection, window: Window) -> Self {
        let n = window as usize;
        let key = format!("target-{n:02}");
        let good = format!("witness-{n:02}");
        let mut body: String = (0..window.pages())
            .map(|p| format!("# Section {p}\n\n{key} note {p}\n\n"))
            .collect();
        if window.replacement() {
            body.push_str(&format!("currentedition{n}\n"));
        }
        Self {
            window,
            revision: count(db, "SELECT coalesce(max(id),0)+1 FROM revisions")
                + i64::from(window.replacement()),
            key,
            good,
            body,
            request: format!("matrix-{n}"),
        }
    }

    fn third(&self) -> Option<String> {
        (self.window == Window::Fanout).then(|| format!("z-{}", self.good))
    }

    fn input(&self) -> Value {
        let mut sources = vec![
            json!({"key":self.key,"content":self.body}),
            json!({"key":self.good,"content":self.good}),
        ];
        if let Some(key) = self.third() {
            sources.push(json!({"key":key,"content":key}));
        }
        json!({"request_id":self.request,"sources":sources})
    }

    fn submit(&self, server: &Server) -> String {
        let reply = server.tool("luggage_ingest", self.input());
        reply["result"]["structuredContent"]["job_id"]
            .as_str()
            .unwrap_or_else(|| panic!("{reply}"))
            .to_owned()
    }

    fn job(&self, db: &Connection) -> Option<String> {
        db.query_row(
            "SELECT id FROM jobs WHERE request_id=?",
            [&self.request],
            |row| row.get(0),
        )
        .optional()
        .unwrap()
    }

    fn target_rows(&self, db: &Connection, sql: &str) -> i64 {
        count(db, &sql.replace("$r", &self.revision.to_string()))
    }

    fn workflow(db: &Connection, id: &str) -> Option<String> {
        db.query_row(
            "SELECT status FROM workflow_status WHERE workflow_uuid=?",
            [id],
            |r| r.get(0),
        )
        .optional()
        .unwrap()
    }

    fn has_step(db: &Connection, id: &str, step: &str) -> bool {
        db.query_row("SELECT EXISTS(SELECT 1 FROM operation_outputs WHERE workflow_uuid=? AND function_name=?)", [id, step], |r| r.get(0)).unwrap()
    }

    fn members(&self, db: &Connection) -> Vec<i64> {
        rows(
            db,
            &format!(
                "SELECT jr.revision_id FROM job_revisions jr JOIN jobs j ON j.id=jr.job_id WHERE j.request_id='{}' ORDER BY jr.revision_id",
                self.request
            ),
            |r| r.get(0),
        )
    }

    fn marker(&self) -> String {
        format!("matrix-uncommitted-{}-in-trigger", self.request)
    }

    fn arm_sql(&self, db: &Connection, action: &str, when: &str) {
        let when = when
            .replace("$next", &(self.revision + 1).to_string())
            .replace("$request", &self.request)
            .replace("$r", &self.revision.to_string());
        // The trigger definition itself must not write the marker into the WAL.
        let marker = self
            .marker()
            .bytes()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>();
        db.execute_batch(&format!(
            "CREATE TABLE matrix_signal (marker BLOB);
            CREATE TRIGGER matrix_hold {action} WHEN {when}
            BEGIN
                INSERT INTO matrix_signal
                SELECT CAST(zeroblob(8192) || X'{marker}' || zeroblob(1048576) AS BLOB)
                FROM (VALUES (1),(2),(3),(4),(5),(6),(7),(8));
                SELECT max(n) FROM (WITH RECURSIVE ticks(n) AS (VALUES(0) UNION ALL
                    SELECT n+1 FROM ticks WHERE n<1000000000) SELECT n FROM ticks);
            END;"
        ))
        .unwrap();
    }

    fn refuse(&self, db: &Connection) {
        db.execute_batch(&format!(
            "CREATE TRIGGER matrix_refuse BEFORE INSERT ON memories WHEN NEW.revision_id={}
            BEGIN SELECT RAISE(ABORT, 'matrix extraction refusal'); END;",
            self.revision
        ))
        .unwrap();
    }

    fn old_content(&self) -> String {
        format!("oldedition{}", self.window as usize)
    }

    fn assert_replacement_search(&self, server: &Server, committed: bool) {
        let old = self.old_content();
        if committed {
            let reply = server.tool("luggage_search", json!({"mode":"lexical","query":old}));
            assert_eq!(
                reply["result"]["structuredContent"]["hits"],
                json!([]),
                "{reply}"
            );
            let current = format!("currentedition{}", self.window as usize);
            let reply = server.tool("luggage_search", json!({"mode":"lexical","query":current}));
            let hits = reply["result"]["structuredContent"]["hits"]
                .as_array()
                .unwrap();
            assert_eq!(hits.len(), 1, "{reply}");
            assert!(
                hits[0]["excerpt"].as_str().unwrap().contains(&current),
                "{reply}"
            );
        } else {
            assert_lexical(server, &old, &old);
        }
    }

    fn snapshot(&self, vault: &Vault, server: &Server, id: &str, killed: bool) -> Snapshot {
        let Vault { db, peer, .. } = vault;
        let receipt = terminal(server, id);
        let extraction_failed = self.window == Window::ExtractionFailed;
        let indexing_failed = self.window == Window::IndexFailed;
        assert_eq!(
            receipt["state"],
            if extraction_failed || indexing_failed {
                "partially_succeeded"
            } else {
                "succeeded"
            }
        );
        if indexing_failed {
            assert_eq!(receipt["sources"][0]["lexical"], "ready");
            assert_eq!(receipt["sources"][0]["semantic"], "failed");
            assert_eq!(receipt["sources"][1]["semantic"], "ready");
        }
        let third = self.third();
        let retries: &[&str] = if !self.window.retry() {
            &[]
        } else if killed && self.window == Window::IndexRetryReset {
            // Startup repairs the pending semantic child directly; extraction is already ready.
            &["semantic"]
        } else {
            &["revision", "semantic"]
        };
        self.finished(db, id, retries);
        if killed && self.window == Window::IndexRetryReset {
            assert!(Self::workflow(db, &format!("revision-{}-retry-1", self.revision)).is_none());
        }
        let end = self.revision + 1 + i64::from(third.is_some());
        assert_eq!(self.members(db), (self.revision..=end).collect::<Vec<_>>());
        let start = self.revision - i64::from(self.window.replacement());
        let old = self.old_content();
        let mut expected_originals = vec![self.body.as_bytes(), self.good.as_bytes()];
        if self.window.replacement() {
            expected_originals.insert(0, old.as_bytes());
        }
        if let Some(key) = &third {
            expected_originals.push(key.as_bytes());
        }
        let originals = rows(
            db,
            &format!(
                "SELECT o.original FROM originals o WHERE revision_id BETWEEN {} AND {} ORDER BY revision_id",
                start, end
            ),
            |r| r.get::<_, Vec<u8>>(0),
        );
        assert_eq!(originals, expected_originals);
        let filter = format!("m.revision_id BETWEEN {start} AND {end}");
        // Normalize to the target revision so isolated and rolling lanes compare directly.
        let relative = format!("m.revision_id-{}", self.revision);
        let memories = rows(
            db,
            &format!(
                "SELECT {relative},m.position,m.heading,m.body FROM memories m WHERE {filter} ORDER BY 1,2"
            ),
            |r| {
                Ok((
                    r.get(0)?,
                    r.get(1)?,
                    r.get::<_, Option<String>>(2)?,
                    r.get(3)?,
                ))
            },
        );
        let tokens = rows(
            db,
            &format!(
                "SELECT {relative},m.position,t.term,t.offset FROM tokens t JOIN memories m ON m.id=t.doc WHERE {filter} ORDER BY 1,2,4,3"
            ),
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        );
        db.execute_batch("INSERT INTO memory_fts(memory_fts,rank) VALUES('integrity-check',1)")
            .unwrap();
        let target = peer.points_for(&self.key);
        let good = peer.points_for(&self.good);
        let third_points = third
            .as_ref()
            .map_or_else(BTreeMap::new, |key| peer.points_for(key));
        assert_eq!(good.len(), 1);
        assert_eq!(third_points.len(), usize::from(third.is_some()));
        let target_points = if extraction_failed {
            0
        } else if indexing_failed {
            16
        } else {
            self.window.pages()
        };
        assert_eq!(
            target.len(),
            target_points + usize::from(self.window.replacement())
        );
        let target_memory_count = if extraction_failed {
            0
        } else {
            self.window.pages()
        };
        assert_eq!(
            memories.len(),
            target_memory_count
                + 1
                + usize::from(third.is_some())
                + usize::from(self.window.replacement())
        );
        assert_eq!(memories.last().unwrap().2, None);
        if self.window.replacement() {
            assert_eq!(memories[0], (-1, 0, None, old));
            self.assert_replacement_search(server, true);
        }
        for (position, (_, _, heading, _)) in memories.iter().filter(|row| row.0 == 0).enumerate() {
            assert_eq!(
                heading.as_deref(),
                Some(format!("Section {position}").as_str())
            );
        }
        assert_eq!(
            self.target_rows(
                db,
                "SELECT count(*) FROM sources WHERE active_revision_id=$r"
            ),
            i64::from(!extraction_failed)
        );
        Snapshot {
            memories,
            tokens,
            points: target.into_iter().chain(good).chain(third_points).collect(),
            sources: receipt["sources"].clone(),
        }
    }

    fn finished(&self, db: &Connection, job: &str, retries: &[&str]) {
        let mut ids = vec![format!("job-{job}")];
        for prefix in ["revision", "semantic"] {
            ids.extend([
                format!("{prefix}-{}", self.revision),
                format!("{prefix}-{}", self.revision + 1),
            ]);
            if self.third().is_some() {
                ids.push(format!("{prefix}-{}", self.revision + 2));
            }
        }
        ids.extend(
            retries
                .iter()
                .map(|prefix| format!("{prefix}-{}-retry-1", self.revision)),
        );
        until(&format!("workflows did not finish: {ids:?}"), || {
            ids.iter()
                .all(|id| Self::workflow(db, id).as_deref() == Some("SUCCESS"))
                .then_some(())
        });
    }

    fn partial(&self, db: &Connection, server: &Server, id: &str) {
        let receipt = terminal(server, id);
        assert_eq!(receipt["state"], "partially_succeeded");
        assert_eq!(receipt["sources"][0]["key"], self.key);
        assert_eq!(
            receipt["sources"][0]["lexical"],
            if self.window.index_retry() {
                "ready"
            } else {
                "failed"
            }
        );
        assert_eq!(receipt["sources"][0]["semantic"], "failed");
        assert_eq!(receipt["sources"][1]["key"], self.good);
        assert_eq!(receipt["sources"][1]["semantic"], "ready");
        self.finished(db, id, &[]);
    }

    fn retry(&self, server: &Server, id: &str) {
        let reply = server.tool("luggage_job", json!({"job_id":id,"retry_failed":true}));
        assert_eq!(
            reply["result"]["structuredContent"]["state"], "accepted",
            "{reply}"
        );
    }

    // Same predicates on both sides of SIGKILL: an uncommitted successor is not visible.
    fn at_boundary(&self, vault: &Vault, window: Window) -> bool {
        let Vault { db, peer, .. } = vault;
        let job = self.job(db);
        let r = self.revision;
        let revision = format!("revision-{r}");
        let semantic = format!("semantic-{r}");
        let semantic_attempt = if self.window.retry() {
            format!("{semantic}-retry-1")
        } else {
            semantic.clone()
        };
        if window == Window::Acceptance {
            return job.is_none()
                && ["originals", "job_revisions"].iter().all(|table| {
                    self.target_rows(
                        db,
                        &format!("SELECT count(*) FROM {table} WHERE revision_id >= $r"),
                    ) == 0
                })
                && self.target_rows(db, "SELECT count(*) FROM revisions WHERE id >= $r") == 0;
        }
        let Some(job) = job else { return false };
        let parent = format!("job-{job}");
        let lexical = |state: &str| {
            self.target_rows(
                db,
                &format!("SELECT count(*) FROM revisions WHERE id=$r AND lexical='{state}'"),
            ) == 1
        };
        let indexed = |state: &str| {
            self.target_rows(
                db,
                &format!("SELECT count(*) FROM revisions WHERE id=$r AND semantic='{state}'"),
            ) == 1
        };
        let checkpoints = || {
            count(
                db,
                &format!(
                    "SELECT count(*) FROM operation_outputs WHERE workflow_uuid='{parent}' AND child_workflow_id IS NOT NULL"
                ),
            )
        };
        let points = || peer.point_count(&self.key);
        let mems = || self.target_rows(db, "SELECT count(*) FROM memories WHERE revision_id=$r");
        let active = || {
            self.target_rows(
                db,
                "SELECT count(*) FROM sources WHERE active_revision_id=$r",
            )
        };
        let extracted =
            || lexical("ready") && mems() == self.window.pages() as i64 && active() == 1;
        let indexing = || {
            extracted()
                && indexed("pending")
                && Self::workflow(db, &semantic_attempt).as_deref() == Some("PENDING")
                && !Self::has_step(db, &semantic_attempt, "index-revision")
        };
        let retries = || self.target_rows(db, "SELECT retries FROM revisions WHERE id=$r");
        match window {
            Window::Accepted => {
                self.members(db) == [r, r + 1]
                    && lexical("pending")
                    && Self::workflow(db, &parent).is_none()
            }
            Window::Parent => {
                Self::workflow(db, &parent).as_deref() == Some("PENDING")
                    && checkpoints() == 0
                    && Self::workflow(db, &revision).is_none()
            }
            Window::Fanout => {
                Self::workflow(db, &parent).as_deref() == Some("PENDING")
                    && checkpoints() == 1
                    && Self::workflow(db, &revision).is_some()
                    && Self::workflow(db, &format!("revision-{}", r + 1)).is_some()
                    && Self::workflow(db, &format!("revision-{}", r + 2)).is_none()
                    && count(
                        db,
                        &format!(
                            "SELECT count(*) FROM operation_outputs WHERE workflow_uuid='{parent}' AND child_workflow_id='{revision}'"
                        ),
                    ) == 1
            }
            Window::ExtractionOpen | Window::ReplacementOpen => {
                Self::workflow(db, &revision).as_deref() == Some("PENDING")
                    && lexical("pending")
                    && indexed("pending")
                    && mems() == 0
                    && active() == 0
                    && !Self::has_step(db, &revision, "extract-revision")
                    && (window != Window::ReplacementOpen
                        || self.target_rows(
                            db,
                            "SELECT count(*) FROM sources WHERE active_revision_id=$r-1",
                        ) == 1)
            }
            Window::ExtractionPrefix => {
                lexical("pending")
                    && indexed("pending")
                    && mems() == 1000
                    && active() == 0
                    && !Self::has_step(db, &revision, "extract-revision")
            }
            Window::ExtractionCommitted | Window::ReplacementCommitted => {
                extracted()
                    && indexed("pending")
                    && !Self::has_step(db, &revision, "extract-revision")
            }
            Window::StartSemantic => {
                extracted()
                    && Self::has_step(db, &revision, "extract-revision")
                    && Self::workflow(db, &semantic).is_none()
            }
            Window::Embedding | Window::BeforeUpsert => indexing() && points() == 0,
            Window::AfterUpsert | Window::SecondBatch => indexing() && points() == 16,
            Window::ReadinessOpen => indexing() && points() == PAGES,
            Window::ReadinessCommitted | Window::IndexCheckpointed => {
                extracted()
                    && indexed("ready")
                    && points() == PAGES
                    && Self::workflow(db, &semantic).as_deref() == Some("PENDING")
                    && Self::has_step(db, &semantic, "index-revision")
                        == (window == Window::IndexCheckpointed)
            }
            Window::ExtractionFailed => {
                lexical("failed")
                    && indexed("failed")
                    && mems() == 0
                    && points() == 0
                    && !Self::has_step(db, &revision, "extract-revision")
            }
            Window::IndexFailed => {
                extracted()
                    && indexed("failed")
                    && points() == 16
                    && Self::workflow(db, &semantic).as_deref() == Some("PENDING")
                    && !Self::has_step(db, &semantic, "index-revision")
                    && self.target_rows(
                        db,
                        "SELECT count(*) FROM revisions WHERE id=$r+1 AND semantic='ready'",
                    ) == 1
            }
            Window::ExtractionRetryReset | Window::IndexRetryReset => {
                retries() == 1
                    && indexed("pending")
                    && (if window.index_retry() {
                        extracted() && points() == 16
                    } else {
                        lexical("pending") && mems() == 0
                    })
                    && Self::workflow(db, &format!("{revision}-retry-1")).is_none()
            }
            Window::ExtractionRetryRuns | Window::IndexRetryRuns => {
                retries() == 1
                    && indexing()
                    && points() == (if window.index_retry() { 16 } else { 0 })
                    && Self::has_step(db, &format!("{revision}-retry-1"), "extract-revision")
            }
            Window::Acceptance | Window::Repeated => unreachable!(),
        }
    }
}

fn recovery(
    vault: &Vault,
    mut server: Server,
    case: &Case,
    hold: Option<Hold>,
) -> (Server, Snapshot) {
    let Vault {
        db, peer, fixture, ..
    } = vault;
    let window = case.window;
    let old_points = window.replacement().then(|| {
        let id = submit(
            &server,
            &format!("old-{}", case.request),
            &[(&case.key, &case.old_content())],
        );
        succeeded(&server, &id);
        case.assert_replacement_search(&server, false);
        let points = peer.points_for(&case.key);
        assert_eq!(points.len(), 1);
        points
    });
    let extraction_refusal = matches!(
        window,
        Window::ExtractionFailed | Window::ExtractionRetryReset | Window::ExtractionRetryRuns
    );
    if extraction_refusal {
        case.refuse(db);
    }
    if window == Window::IndexFailed || window.index_retry() {
        *peer.refuse_embed.lock().unwrap() = Some(format!("{} note 16", case.key));
    }
    let prior = window.retry().then(|| {
        let id = case.submit(&server);
        case.partial(db, &server, &id);
        if extraction_refusal {
            db.execute_batch("DROP TRIGGER matrix_refuse").unwrap();
        }
        (id, peer.points_for(&case.good))
    });
    let memory_ids = || {
        rows(
            db,
            &format!(
                "SELECT id FROM memories WHERE revision_id={} ORDER BY position",
                case.revision
            ),
            |row| row.get::<_, i64>(0),
        )
    };
    let index_retry = window.index_retry().then(|| {
        *peer.refuse_embed.lock().unwrap() = None;
        let points = peer.points_for(&case.key);
        assert_eq!(points.len(), 16);
        let memories = memory_ids();
        assert_eq!(memories.len(), PAGES);
        (points, memories, peer.calls.lock().unwrap().len())
    });
    let mut entered = None;
    if let Some(hold) = hold {
        match hold {
            Sql(action, when) => case.arm_sql(db, action, when),
            _ => entered = Some(peer.arm(&case.key, hold)),
        }
    }
    let mut interrupted = None;
    let mut prefix = None;
    let id = if let Some((id, _)) = &prior {
        case.retry(&server, id);
        Some(id.clone())
    } else if window == Window::Acceptance && hold.is_some() {
        let request = server
            .request(reqwest::Method::POST, "/mcp")
            .json(&tool_request("luggage_ingest", case.input()));
        interrupted = Some(thread::spawn(move || request.send()));
        None
    } else {
        Some(case.submit(&server))
    };
    let id = if let Some(hold) = hold {
        let mut boundary = if window == Window::Repeated {
            Window::Accepted
        } else {
            window
        };
        let mut hold = hold;
        let mut kills = 0;
        loop {
            let release = match hold {
                Sql(..) => {
                    let mut wal = fixture.vault.clone().into_os_string();
                    wal.push("-wal");
                    let marker = case.marker();
                    // Only the trigger inserts this marker, which spills before commit.
                    until("held SQLite trigger did not spill its WAL marker", || {
                        let found = fs::read(&wal).is_ok_and(|bytes| {
                            let marker = marker.as_bytes();
                            const CHUNK: usize = 4096;
                            bytes.chunks(CHUNK).enumerate().any(|(page, chunk)| {
                                chunk.contains(&marker[0])
                                    && chunk.iter().enumerate().any(|(offset, byte)| {
                                        *byte == marker[0]
                                            && bytes[page * CHUNK + offset..].starts_with(marker)
                                    })
                            })
                        });
                        (found && case.at_boundary(vault, boundary)).then_some(())
                    });
                    None
                }
                _ => Some(entered.take().unwrap().recv_timeout(DEADLINE).unwrap()),
            };
            assert!(case.at_boundary(vault, boundary), "wrong pre-kill state");
            if window == Window::ExtractionPrefix {
                prefix = Some(memory_ids());
            }
            if window.replacement() {
                case.assert_replacement_search(&server, window == Window::ReplacementCommitted);
                assert_eq!(Some(peer.points_for(&case.key)), old_points);
            }
            server.child.kill().unwrap();
            let killed: ExitStatus = run::wait(&mut server.child, Duration::from_secs(3));
            assert_eq!(killed.signal(), Some(9));
            assert!(case.at_boundary(vault, boundary), "wrong post-kill state");
            if window.replacement() {
                assert_eq!(Some(peer.points_for(&case.key)), old_points);
            }
            if matches!(hold, Sql(..)) {
                db.execute_batch("DROP TRIGGER matrix_hold; DROP TABLE matrix_signal")
                    .unwrap();
            }
            // Dropping the release cancels pre-write/embedding requests, not a persisted PUT.
            drop(release);
            kills += 1;
            if window != Window::Repeated || boundary == Window::AfterUpsert {
                break;
            }
            (boundary, hold) = if boundary == Window::Accepted {
                (Window::Embedding, Embed)
            } else {
                (Window::AfterUpsert, LostReply)
            };
            entered = Some(peer.arm(&case.key, hold));
            server = fixture.start();
        }
        assert_eq!(kills, if window == Window::Repeated { 3 } else { 1 });
        if window == Window::ExtractionFailed {
            db.execute_batch("DROP TRIGGER matrix_refuse").unwrap();
        }
        db.execute_batch("INSERT INTO memory_fts(memory_fts,rank) VALUES('integrity-check',1)")
            .unwrap();
        if let Some(interrupted) = interrupted {
            let _ = interrupted.join().unwrap();
        }
        if prefix.is_some() {
            db.execute_batch(&format!(
                "CREATE TRIGGER matrix_refuse_prefix BEFORE INSERT ON memories
                 WHEN NEW.revision_id={} AND NEW.position<1000
                 BEGIN SELECT RAISE(ABORT, 'committed prefix was reinserted'); END;",
                case.revision,
            ))
            .unwrap();
        }
        server = fixture.start();
        id.unwrap_or_else(|| {
            assert!(case.job(db).is_none());
            case.submit(&server)
        })
    } else {
        id.unwrap()
    };
    let snapshot = case.snapshot(vault, &server, &id, hold.is_some());
    if let Some(prefix) = prefix {
        assert_eq!(&memory_ids()[..prefix.len()], prefix);
        db.execute_batch("DROP TRIGGER matrix_refuse_prefix")
            .unwrap();
    }
    if window == Window::ExtractionFailed && hold.is_none() {
        db.execute_batch("DROP TRIGGER matrix_refuse").unwrap();
    }
    if window == Window::IndexFailed {
        *peer.refuse_embed.lock().unwrap() = None;
        assert_calls(peer, &case.good, 1, 1, 1);
    }
    if window == Window::ExtractionFailed {
        // The witness may have stored its point but not its vault readiness at SIGKILL.
        let [embed, lookup, upsert] = call_counts(peer, &case.good);
        assert_eq!((embed, upsert), (1, 1));
        assert!((1..=1 + usize::from(hold.is_some())).contains(&lookup));
    }
    if window.retry() {
        assert_calls(peer, &case.good, 1, 1, 1);
    }
    if let Some((points, memories, from)) = index_retry {
        assert_eq!(memory_ids(), memories);
        assert_retry_reused_batch(peer, &case.key, &points, from, hold == Some(Embed));
    }
    if let Some(old) = old_points {
        for (id, payload) in old {
            assert_eq!(snapshot.points.get(&id), Some(&payload));
        }
        assert_calls(peer, &case.key, 3, 3, 3);
    }
    if window == Window::Repeated && hold.is_some() {
        // The first kill preceded fan-out. The second interrupted the first embed;
        // the third stored its point batch before recovery confirmed it by lookup.
        assert_calls(peer, &case.key, 3, 4, 2);
        // The independently scheduled witness can be interrupted by either later kill.
        let [embed, lookup, upsert] = call_counts(peer, &case.good);
        assert!((1..=3).contains(&lookup), "witness lookups: {lookup}");
        assert!((1..=lookup).contains(&embed), "witness embeds: {embed}");
        assert!((1..=embed).contains(&upsert), "witness upserts: {upsert}");
    }
    if let Some((_, points)) = prior {
        assert_eq!(peer.points_for(&case.good), points);
    }
    if hold == Some(LostReply) {
        assert_reconciled(peer, &case.key);
    }
    (server, snapshot)
}

fn call_counts(peer: &PeerState, key: &str) -> [usize; 3] {
    let points = peer.points.lock().unwrap();
    let calls = peer.calls.lock().unwrap();
    let mut counts = [0; 3];
    for call in &*calls {
        let ids = match call {
            Call::Embed(inputs) => {
                counts[0] += usize::from(inputs.iter().any(|input| input.contains(key)));
                continue;
            }
            Call::Lookup(ids) => (1, ids),
            Call::Upsert(ids) => (2, ids),
        };
        counts[ids.0] += usize::from(
            ids.1
                .iter()
                .any(|id| points.get(id).is_some_and(|p| p["source_key"] == key)),
        );
    }
    counts
}

fn assert_calls(peer: &PeerState, key: &str, embed: usize, lookup: usize, upsert: usize) {
    assert_eq!(
        call_counts(peer, key),
        [embed, lookup, upsert],
        "{key}: embed/lookup/upsert"
    );
}

fn assert_retry_reused_batch(
    peer: &PeerState,
    key: &str,
    confirmed: &BTreeMap<String, Value>,
    from: usize,
    interrupted: bool,
) {
    let points = peer.points_for(key);
    for (id, payload) in confirmed {
        assert_eq!(points.get(id), Some(payload));
    }
    let calls = peer.calls.lock().unwrap();
    let mut lookups = [0; 2];
    let mut embeds = 0;
    let mut upserts = 0;
    for call in &calls[from..] {
        match call {
            Call::Lookup(ids) if ids.iter().any(|id| points.contains_key(id)) => {
                let first = ids.iter().all(|id| confirmed.contains_key(id));
                assert_eq!(ids.len(), if first { 16 } else { PAGES - 16 });
                assert!(first || ids.iter().all(|id| !confirmed.contains_key(id)));
                lookups[usize::from(!first)] += 1;
            }
            Call::Embed(inputs) if inputs.iter().any(|input| input.contains(key)) => {
                assert_eq!(inputs.len(), PAGES - 16, "retry embedded a confirmed batch");
                assert!(
                    inputs.iter().all(|input| {
                        (16..PAGES).any(|n| input.contains(&format!("{key} note {n}")))
                    }),
                    "retry embedded a confirmed input: {inputs:?}"
                );
                embeds += 1;
            }
            Call::Upsert(ids) if ids.iter().any(|id| points.contains_key(id)) => {
                assert_eq!(ids.len(), PAGES - 16);
                assert!(
                    ids.iter().all(|id| !confirmed.contains_key(id)),
                    "retry rewrote a confirmed point"
                );
                upserts += 1;
            }
            _ => {}
        }
    }
    let attempts = 1 + usize::from(interrupted);
    assert_eq!((lookups, embeds, upserts), ([attempts; 2], attempts, 1));
}

fn assert_reconciled(peer: &PeerState, key: &str) {
    assert_calls(peer, key, 2, 3, 2);
    let points = peer.points.lock().unwrap();
    let calls = peer.calls.lock().unwrap();
    let target = |ids: &[String]| {
        ids.iter()
            .any(|id| points.get(id).is_some_and(|p| p["source_key"] == key))
    };
    let batches = calls
        .iter()
        .filter_map(|call| match call {
            Call::Lookup(ids) if target(ids) => Some(("lookup", ids)),
            Call::Upsert(ids) if target(ids) => Some(("write", ids)),
            _ => None,
        })
        .collect::<Vec<_>>();
    let [
        first_lookup,
        first_write,
        confirmation,
        last_lookup,
        last_write,
    ] = batches.as_slice()
    else {
        panic!("{batches:?}")
    };
    assert_eq!(
        (*first_lookup, *confirmation),
        (("lookup", first_write.1), ("lookup", first_write.1))
    );
    assert_eq!(*last_lookup, ("lookup", last_write.1));
    assert_eq!((first_write.0, last_write.0), ("write", "write"));
    assert_eq!((first_write.1.len(), last_write.1.len()), (16, PAGES - 16));

    let inputs = calls
        .iter()
        .filter_map(|call| match call {
            Call::Embed(inputs) => Some(inputs),
            _ => None,
        })
        .flatten()
        .filter(|input| input.contains(key))
        .collect::<Vec<_>>();
    assert_eq!(inputs.len(), PAGES);
    assert_eq!(
        inputs
            .into_iter()
            .collect::<std::collections::BTreeSet<_>>()
            .len(),
        PAGES
    );
}

fn assert_no_unexpected_rows(vault: &Vault, snapshots: &[Snapshot]) {
    assert_eq!(
        count(&vault.db, "SELECT count(*) FROM memories") as usize,
        snapshots.iter().map(|s| s.memories.len()).sum::<usize>()
    );
    assert_eq!(
        vault.peer.points.lock().unwrap().len(),
        snapshots.iter().map(|s| s.points.len()).sum::<usize>()
    );
}

fn ordered_lane(kill: bool) -> Vec<Snapshot> {
    let (vault, mut server) = Vault::start();
    let mut cases = Vec::new();
    let mut jobs = 0;
    for (window, name, hold) in WINDOWS.into_iter().chain([(
        Window::Repeated,
        "same job interrupted three times",
        WINDOWS[1].2,
    )]) {
        let n = window as usize;
        eprintln!(
            "{} window {n}: {name}",
            if kill { "rolling" } else { "control" }
        );
        let case = Case::new(&vault.db, window);
        let (resumed, observed) = recovery(&vault, server, &case, kill.then_some(hold));
        server = resumed;
        jobs += 1 + i64::from(window.replacement());
        assert_eq!(count(&vault.db, "SELECT count(*) FROM jobs"), jobs);
        cases.push((case, observed));
    }
    let final_state: Vec<_> = cases
        .into_iter()
        .map(|(case, observed)| {
            let id = case.job(&vault.db).unwrap();
            assert_eq!(
                case.snapshot(&vault, &server, &id, kill),
                observed,
                "later work changed {}",
                case.request
            );
            observed
        })
        .collect();
    assert_no_unexpected_rows(&vault, &final_state);
    server.terminate();
    final_state
}

fn isolated_lane() -> Vec<Snapshot> {
    WINDOWS
        .into_iter()
        .map(|(window, name, hold)| {
            let n = window as usize;
            eprintln!("isolated window {n}: {name}");
            let (isolated, server) = Vault::start();
            let case = Case::new(&isolated.db, window);
            let (mut resumed, actual) = recovery(&isolated, server, &case, Some(hold));
            assert_eq!(
                count(&isolated.db, "SELECT count(*) FROM jobs"),
                1 + i64::from(window.replacement())
            );
            assert_no_unexpected_rows(&isolated, std::slice::from_ref(&actual));
            resumed.terminate();
            actual
        })
        .collect()
}

#[test]
fn ingestion_kill_matrix() {
    let (mut expected, mut rolling, isolated) = thread::scope(|scope| {
        let rolling = scope.spawn(|| ordered_lane(true));
        let isolated = scope.spawn(isolated_lane);
        (
            ordered_lane(false),
            rolling.join().unwrap(),
            isolated.join().unwrap(),
        )
    });
    assert_eq!(
        rolling.pop().unwrap(),
        expected.pop().unwrap(),
        "same job interrupted three times"
    );
    for (i, ((expected, rolling), isolated)) in
        expected.into_iter().zip(rolling).zip(isolated).enumerate()
    {
        let n = i + 1;
        assert_eq!(rolling, expected, "window {n} in sequence");
        assert_eq!(isolated, expected, "window {n} isolated");
    }
}

fn submit_session(server: &Server, request: &str, content: &str) -> String {
    let reply = server.tool(
        "luggage_ingest",
        json!({"request_id":request,"sources":[{"type":"session","content":content}]}),
    );
    let receipt = &reply["result"]["structuredContent"];
    assert_eq!(receipt["state"], "accepted", "{reply}");
    receipt["job_id"].as_str().unwrap().to_owned()
}

#[test]
fn retrying_a_session_extension_repairs_the_failed_earlier_part() {
    let (vault, server) = Vault::start();
    let key = "omp:retry-session";
    let original = concat!(
        "{\"type\":\"session\",\"version\":3,\"id\":\"retry-session\"}\n",
        "{\"type\":\"message\",\"message\":{\"role\":\"user\",\"content\":\"needle firstpart\"}}\n",
    );
    *vault.peer.refuse_embed.lock().unwrap() = Some("needle firstpart".into());
    let first = submit_session(&server, "retry-first", original);
    assert_eq!(super::terminal(&server, &first)["state"], "failed");
    let next = format!(
        "{original}{{\"type\":\"message\",\"message\":{{\"role\":\"assistant\",\"content\":\"needle laterpart\"}}}}\n"
    );
    let extension = submit_session(&server, "retry-extension", &next);
    assert_eq!(super::terminal(&server, &extension)["state"], "failed");
    let before = vault.peer.points_for(key);
    assert_eq!(before.len(), 1);
    let writes_before = vault.peer.calls.lock().unwrap().len();

    *vault.peer.refuse_embed.lock().unwrap() = None;
    let reply = server.tool(
        "luggage_job",
        json!({"job_id":extension,"retry_failed":true}),
    );
    assert_eq!(
        reply["result"]["structuredContent"]["state"], "accepted",
        "{reply}"
    );
    succeeded(&server, &extension);
    succeeded(&server, &first);

    let after = vault.peer.points_for(key);
    assert_eq!(after.len(), 2);
    assert!(
        before
            .iter()
            .all(|(id, point)| after.get(id) == Some(point))
    );
    {
        let calls = vault.peer.calls.lock().unwrap();
        let puts = calls[writes_before..]
            .iter()
            .filter_map(|call| match call {
                Call::Upsert(ids) => Some(ids.as_slice()),
                _ => None,
            })
            .collect::<Vec<_>>();
        let [[id]] = puts.as_slice() else {
            panic!("{puts:?}")
        };
        assert!(!before.contains_key(id));
        assert!(after.contains_key(id));
    }
    assert_eq!(count(&vault.db, "SELECT count(*) FROM memories"), 2);
    let reply = server.tool(
        "luggage_search",
        json!({"query":"needle","mode":"lexical","source":key}),
    );
    let hits = reply["result"]["structuredContent"]["hits"]
        .as_array()
        .unwrap();
    assert_eq!(hits.len(), 2);
    for excerpt in ["needle firstpart", "needle laterpart"] {
        assert_eq!(
            hits.iter().filter(|hit| hit["excerpt"] == excerpt).count(),
            1
        );
    }
    server.stop_and_logs();
}

#[test]
fn session_extension_survives_sigkill_after_the_point_was_written() {
    let (vault, mut server) = Vault::start();
    let key = "omp:kill-session";
    let header = json!({"type":"session","version":3,"id":"kill-session"});
    let first = json!({"type":"message","message":{"role":"user","content":"needle before crash"}});
    let next =
        json!({"type":"message","message":{"role":"assistant","content":"needle after crash"}});
    let original = format!("{header}\n{first}\n");
    let first_job = submit_session(&server, "crash-first", &original);
    succeeded(&server, &first_job);
    let prefix = vault.peer.points_for(key);
    assert_eq!(prefix.len(), 1);
    let held = vault.peer.arm(key, LostReply);
    let extension = submit_session(&server, "crash-extension", &format!("{original}{next}\n"));
    let release = held.recv_timeout(DEADLINE).unwrap();
    let receipt = status(&server, &extension);
    assert_eq!(
        (receipt["lexical"].as_str(), receipt["semantic"].as_str()),
        (Some("ready"), Some("pending"))
    );
    let hits = |server: &Server| {
        let result = server.tool(
            "luggage_search",
            json!({"query":"needle","mode":"lexical","source_type":"session","source":key}),
        );
        let mut excerpts = result["result"]["structuredContent"]["hits"]
            .as_array()
            .unwrap()
            .iter()
            .map(|hit| hit["excerpt"].as_str().unwrap().to_owned())
            .collect::<Vec<_>>();
        excerpts.sort_unstable();
        excerpts
    };
    let expected = ["needle after crash", "needle before crash"];
    assert_eq!(hits(&server), expected);
    assert_eq!(vault.peer.point_count(key), 2);
    server.child.kill().unwrap();
    assert_eq!(
        run::wait(&mut server.child, Duration::from_secs(3)).signal(),
        Some(9)
    );
    drop(release);

    let server = vault.fixture.start();
    succeeded(&server, &extension);
    assert_eq!(hits(&server), expected);
    assert_eq!(vault.peer.point_count(key), 2);
    let grown = vault.peer.points_for(key);
    assert!(
        prefix
            .iter()
            .all(|(id, point)| grown.get(id) == Some(point))
    );
    {
        let calls = vault.peer.calls.lock().unwrap();
        let puts = calls
            .iter()
            .filter_map(|call| match call {
                Call::Upsert(ids) => Some(ids.as_slice()),
                _ => None,
            })
            .collect::<Vec<_>>();
        let [[first], [next]] = puts.as_slice() else {
            panic!("{puts:?}")
        };
        assert!(prefix.contains_key(first));
        assert!(!prefix.contains_key(next));
        assert!(grown.contains_key(next));
    }
    assert_calls(&vault.peer, key, 2, 3, 2);
    assert_eq!(count(&vault.db, "SELECT count(*) FROM memories"), 2);
    assert_eq!(count(&vault.db, "SELECT count(*) FROM originals"), 2);
    vault
        .db
        .execute_batch("INSERT INTO memory_fts(memory_fts,rank) VALUES('integrity-check',1)")
        .unwrap();
    server.stop_and_logs();
}

#[test]
fn indexing_retry_reuses_confirmed_batch() {
    let (vault, server) = Vault::start();
    let case = Case::new(&vault.db, Window::IndexRetryReset);
    let (mut server, snapshot) = recovery(&vault, server, &case, None);
    assert_no_unexpected_rows(&vault, &[snapshot]);
    server.terminate();
}

#[test]
fn lost_vector_reply_is_reconciled_without_restart() {
    let (vault, server) = Vault::start();
    let case = Case::new(&vault.db, Window::AfterUpsert);
    let receive = vault.peer.arm(&case.key, LostReply);
    let id = case.submit(&server);
    let release = receive.recv_timeout(DEADLINE).unwrap();
    assert!(case.at_boundary(&vault, Window::AfterUpsert));
    release.send(()).unwrap();
    case.snapshot(&vault, &server, &id, false);
    assert_reconciled(&vault.peer, &case.key);
    let logs = server.stop_and_logs();
    let failures = logs
        .iter()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .filter(|event| event["fields"]["operation"] == "vector_upsert")
        .collect::<Vec<_>>();
    assert_eq!(failures.len(), 1, "{logs:?}");
    assert_eq!(failures[0]["fields"]["effect"], "unknown");
}
