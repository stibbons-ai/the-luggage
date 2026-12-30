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
const REPEATED: usize = WINDOWS.len() + 1;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Hold {
    Sql(&'static str, &'static str),
    Embed,
    Upsert(usize),
    LostReply,
}
use Hold::*;

// SQL predicates refer to the first revision of the current submission ($r).
const WINDOWS: [(&str, Hold); 17] = [
    (
        "acceptance open",
        Sql("AFTER INSERT ON job_revisions", "NEW.revision_id=$next"),
    ),
    (
        "accepted, parent absent",
        Sql(
            "BEFORE INSERT ON workflow_status",
            "NEW.workflow_uuid='job-' || (SELECT id FROM jobs WHERE request_id='$request')",
        ),
    ),
    (
        "parent stored, first child absent",
        Sql(
            "BEFORE INSERT ON workflow_status",
            "NEW.workflow_uuid='revision-$r'",
        ),
    ),
    (
        "first child checkpointed, second checkpoint absent",
        Sql(
            "BEFORE INSERT ON operation_outputs",
            "NEW.child_workflow_id='revision-$next'",
        ),
    ),
    (
        "extraction open",
        Sql(
            "AFTER UPDATE OF lexical ON revisions",
            "NEW.id=$r AND NEW.lexical='ready'",
        ),
    ),
    (
        "extraction committed, step absent",
        Sql(
            "BEFORE INSERT ON operation_outputs",
            "NEW.workflow_uuid='revision-$r' AND NEW.function_name='extract-revision'",
        ),
    ),
    (
        "extraction checkpointed, semantic child absent",
        Sql(
            "BEFORE INSERT ON workflow_status",
            "NEW.workflow_uuid='semantic-$r'",
        ),
    ),
    ("embedding in flight", Embed),
    ("upsert in flight before persistence", Upsert(1)),
    ("upsert persisted, reply lost", LostReply),
    ("first batch confirmed, final upsert in flight", Upsert(2)),
    (
        "readiness open",
        Sql(
            "AFTER UPDATE OF semantic ON revisions",
            "NEW.id=$r AND NEW.semantic='ready'",
        ),
    ),
    (
        "readiness committed, step absent",
        Sql(
            "BEFORE INSERT ON operation_outputs",
            "NEW.workflow_uuid='semantic-$r' AND NEW.function_name='index-revision'",
        ),
    ),
    (
        "index step checkpointed, workflow unfinished",
        Sql(
            "BEFORE UPDATE OF status ON workflow_status",
            "NEW.workflow_uuid='semantic-$r' AND NEW.status='SUCCESS'",
        ),
    ),
    (
        "failure committed, step absent",
        Sql(
            "BEFORE INSERT ON operation_outputs",
            "NEW.workflow_uuid='revision-$r' AND NEW.function_name='extract-revision'",
        ),
    ),
    (
        "retry committed, run absent",
        Sql(
            "BEFORE INSERT ON workflow_status",
            "NEW.workflow_uuid='revision-$r-retry-1'",
        ),
    ),
    ("retry embedding in flight", Embed),
];

#[derive(Default)]
struct PeerState {
    points: Mutex<BTreeMap<String, Value>>,
    calls: Mutex<Vec<Call>>,
    gate: Mutex<Option<Gate>>,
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

    async fn pause(&self, hold: Hold, matches_target: impl FnOnce(&str) -> bool) -> Option<bool> {
        let gate = {
            let mut gate = self.gate.lock().unwrap();
            if !gate
                .as_ref()
                .is_some_and(|g| g.hold == hold && matches_target(&g.key))
            {
                return None;
            }
            gate.take().unwrap()
        };
        let (release, held) = oneshot::channel();
        gate.entered.send(release).unwrap();
        Some(held.await.is_ok())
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
                    let permitted = peer
                        .pause(Embed, |key| inputs.iter().any(|text| text.contains(key)))
                        .await;
                    peer.calls.lock().unwrap().push(Call::Embed(inputs));
                    if permitted == Some(false) {
                        return Response::new(Body::new(LostBody));
                    }
                    Json(json!({"embeddings":vec![vector(); count]})).into_response()
                },
            ),
        )
        .with_state(peer.clone());
    let index = Router::new()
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
                    if peer.pause(Upsert(batch_no), |target| target == key).await == Some(false) {
                        return Response::new(Body::new(LostBody));
                    }
                    {
                        let mut points = peer.points.lock().unwrap();
                        points.extend(
                            batch.iter().map(|p| {
                                (p["id"].as_str().unwrap().to_owned(), p["payload"].clone())
                            }),
                        );
                    }
                    if peer
                        .pause(LostReply, |target| target == key)
                        .await
                        .is_some()
                    {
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
    n: usize,
    revision: i64,
    key: String,
    good: String,
    body: String,
    request: String,
}

impl Case {
    fn new(db: &Connection, n: usize) -> Self {
        let key = format!("target-{n:02}");
        let good = format!("witness-{n:02}");
        let body = (0..PAGES)
            .map(|p| format!("# Section {p}\n\n{key} note {p}\n\n"))
            .collect();
        Self {
            n,
            revision: count(db, "SELECT coalesce(max(id),0)+1 FROM revisions"),
            key,
            good,
            body,
            request: format!("matrix-{n}"),
        }
    }

    fn input(&self) -> Value {
        json!({"request_id":self.request,"sources":[{"key":self.key,"content":self.body},{"key":self.good,"content":self.good}]})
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

    fn snapshot(&self, vault: &Vault, server: &Server, id: &str) -> Snapshot {
        let Vault { db, peer, .. } = vault;
        let terminal = terminal(server, id);
        assert_eq!(
            terminal["state"],
            if self.n == 15 {
                "partially_succeeded"
            } else {
                "succeeded"
            }
        );
        self.finished(db, id, (16..=17).contains(&self.n));
        assert_eq!(self.members(db), [self.revision, self.revision + 1]);
        let originals = rows(
            db,
            &format!(
                "SELECT o.original FROM originals o WHERE revision_id BETWEEN {} AND {} ORDER BY revision_id",
                self.revision,
                self.revision + 1
            ),
            |r| r.get::<_, Vec<u8>>(0),
        );
        assert_eq!(originals, [self.body.as_bytes(), self.good.as_bytes()]);
        let filter = format!(
            "m.revision_id BETWEEN {} AND {}",
            self.revision,
            self.revision + 1
        );
        let memories = rows(
            db,
            &format!(
                "SELECT m.revision_id,m.position,m.heading,m.body FROM memories m WHERE {filter} ORDER BY 1,2"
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
                "SELECT m.revision_id,m.position,t.term,t.offset FROM tokens t JOIN memories m ON m.id=t.doc WHERE {filter} ORDER BY 1,2,4,3"
            ),
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        );
        db.execute_batch("INSERT INTO memory_fts(memory_fts,rank) VALUES('integrity-check',1)")
            .unwrap();
        let target = peer.points_for(&self.key);
        let good = peer.points_for(&self.good);
        assert_eq!(good.len(), 1);
        assert_eq!(target.len(), if self.n == 15 { 0 } else { PAGES });
        assert_eq!(memories.len(), target.len() + good.len());
        assert_eq!(memories.last().unwrap().2, None);
        for (position, (_, _, heading, _)) in memories[..target.len()].iter().enumerate() {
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
            i64::from(self.n != 15)
        );
        Snapshot {
            memories,
            tokens,
            points: target.into_iter().chain(good).collect(),
            sources: terminal["sources"].clone(),
        }
    }

    fn finished(&self, db: &Connection, job: &str, retried: bool) {
        let mut ids = vec![format!("job-{job}")];
        for prefix in ["revision", "semantic"] {
            ids.extend([
                format!("{prefix}-{}", self.revision),
                format!("{prefix}-{}", self.revision + 1),
            ]);
            if retried {
                ids.push(format!("{prefix}-{}-retry-1", self.revision));
            }
        }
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
        assert_eq!(receipt["sources"][0]["lexical"], "failed");
        assert_eq!(receipt["sources"][0]["semantic"], "failed");
        assert_eq!(receipt["sources"][1]["key"], self.good);
        assert_eq!(receipt["sources"][1]["semantic"], "ready");
        self.finished(db, id, false);
        db.execute_batch("DROP TRIGGER matrix_refuse").unwrap();
    }

    fn retry(&self, server: &Server, id: &str) {
        let reply = server.tool("luggage_job", json!({"job_id":id,"retry_failed":true}));
        assert_eq!(
            reply["result"]["structuredContent"]["state"], "accepted",
            "{reply}"
        );
    }

    // Same predicates on both sides of SIGKILL: an uncommitted successor is not visible.
    fn at_boundary(&self, vault: &Vault, window: usize) -> bool {
        let Vault { db, peer, .. } = vault;
        let job = self.job(db);
        let r = self.revision;
        let revision = format!("revision-{r}");
        let semantic = format!("semantic-{r}");
        let semantic_attempt = if self.n == 17 {
            format!("{semantic}-retry-1")
        } else {
            semantic.clone()
        };
        if window == 1 {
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
        let extracted = || lexical("ready") && mems() == PAGES as i64 && active() == 1;
        let indexing = || {
            extracted()
                && indexed("pending")
                && Self::workflow(db, &semantic_attempt).as_deref() == Some("PENDING")
                && !Self::has_step(db, &semantic_attempt, "index-revision")
        };
        let retries = || self.target_rows(db, "SELECT retries FROM revisions WHERE id=$r");
        match window {
            2 => {
                self.members(db) == [r, r + 1]
                    && lexical("pending")
                    && Self::workflow(db, &parent).is_none()
            }
            3 => {
                Self::workflow(db, &parent).as_deref() == Some("PENDING")
                    && checkpoints() == 0
                    && Self::workflow(db, &revision).is_none()
            }
            4 => {
                Self::workflow(db, &parent).as_deref() == Some("PENDING")
                    && checkpoints() == 1
                    && Self::workflow(db, &revision).is_some()
                    && Self::workflow(db, &format!("revision-{}", r + 1)).is_some()
                    && count(
                        db,
                        &format!(
                            "SELECT count(*) FROM operation_outputs WHERE workflow_uuid='{parent}' AND child_workflow_id='{revision}'"
                        ),
                    ) == 1
            }
            5 => {
                Self::workflow(db, &revision).as_deref() == Some("PENDING")
                    && lexical("pending")
                    && indexed("pending")
                    && mems() == 0
                    && active() == 0
                    && !Self::has_step(db, &revision, "extract-revision")
            }
            6 => {
                extracted()
                    && indexed("pending")
                    && !Self::has_step(db, &revision, "extract-revision")
            }
            7 => {
                extracted()
                    && Self::has_step(db, &revision, "extract-revision")
                    && Self::workflow(db, &semantic).is_none()
            }
            8 | 9 => indexing() && points() == 0,
            10 | 11 => indexing() && points() == 16,
            12 => indexing() && points() == PAGES,
            13 | 14 => {
                extracted()
                    && indexed("ready")
                    && points() == PAGES
                    && Self::workflow(db, &semantic).as_deref() == Some("PENDING")
                    && Self::has_step(db, &semantic, "index-revision") == (self.n == 14)
            }
            15 => {
                lexical("failed")
                    && indexed("failed")
                    && mems() == 0
                    && points() == 0
                    && !Self::has_step(db, &revision, "extract-revision")
            }
            16 => {
                retries() == 1
                    && lexical("pending")
                    && indexed("pending")
                    && mems() == 0
                    && Self::workflow(db, &format!("{revision}-retry-1")).is_none()
            }
            17 => {
                retries() == 1
                    && indexing()
                    && points() == 0
                    && Self::has_step(db, &format!("{revision}-retry-1"), "extract-revision")
            }
            _ => unreachable!(),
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
    let retry = (16..=17).contains(&case.n);
    if (15..=17).contains(&case.n) {
        case.refuse(db);
    }
    let prior = retry.then(|| {
        let id = case.submit(&server);
        case.partial(db, &server, &id);
        (id, peer.points_for(&case.good))
    });
    let mut entered = None;
    if let Some(hold) = hold {
        match hold {
            Sql(action, when) => case.arm_sql(db, action, when),
            _ => entered = Some(peer.arm(&case.key, hold)),
        }
    }
    let mut interrupted = None;
    let id = if let Some((id, _)) = &prior {
        case.retry(&server, id);
        Some(id.clone())
    } else if case.n == 1 && hold.is_some() {
        let request = server
            .request(reqwest::Method::POST, "/mcp")
            .json(&tool_request("luggage_ingest", case.input()));
        interrupted = Some(thread::spawn(move || request.send()));
        None
    } else {
        Some(case.submit(&server))
    };
    let id = if let Some(hold) = hold {
        let mut window = if case.n == REPEATED { 2 } else { case.n };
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
                        (found && case.at_boundary(vault, window)).then_some(())
                    });
                    None
                }
                _ => Some(entered.take().unwrap().recv_timeout(DEADLINE).unwrap()),
            };
            assert!(case.at_boundary(vault, window), "wrong pre-kill state");
            server.child.kill().unwrap();
            let killed: ExitStatus = run::wait(&mut server.child, Duration::from_secs(3));
            assert_eq!(killed.signal(), Some(9));
            assert!(case.at_boundary(vault, window), "wrong post-kill state");
            if matches!(hold, Sql(..)) {
                db.execute_batch("DROP TRIGGER matrix_hold; DROP TABLE matrix_signal")
                    .unwrap();
            }
            // Dropping the release cancels pre-write/embedding requests, not a persisted PUT.
            drop(release);
            kills += 1;
            if case.n != REPEATED || window == 10 {
                break;
            }
            (window, hold) = if window == 2 {
                (8, Embed)
            } else {
                (10, LostReply)
            };
            entered = Some(peer.arm(&case.key, hold));
            server = fixture.start();
        }
        assert_eq!(kills, if case.n == REPEATED { 3 } else { 1 });
        if case.n == 15 {
            db.execute_batch("DROP TRIGGER matrix_refuse").unwrap();
        }
        db.execute_batch("INSERT INTO memory_fts(memory_fts,rank) VALUES('integrity-check',1)")
            .unwrap();
        if let Some(interrupted) = interrupted {
            let _ = interrupted.join().unwrap();
        }
        server = fixture.start();
        id.unwrap_or_else(|| {
            assert!(case.job(db).is_none());
            case.submit(&server)
        })
    } else {
        id.unwrap()
    };
    let snapshot = case.snapshot(vault, &server, &id);
    if case.n == 15 && hold.is_none() {
        db.execute_batch("DROP TRIGGER matrix_refuse").unwrap();
    }
    if (15..=17).contains(&case.n) {
        assert_calls(peer, &case.good, 1, 1, 1);
    }
    if let Some((_, points)) = prior {
        assert_eq!(peer.points_for(&case.good), points);
    }
    if hold == Some(LostReply) {
        assert_reconciled(peer, &case.key);
    }
    (server, snapshot)
}

fn assert_calls(peer: &PeerState, key: &str, embed: usize, lookup: usize, upsert: usize) {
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
    assert_eq!(
        counts,
        [embed, lookup, upsert],
        "{key}: embed/lookup/upsert"
    );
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
    for (i, (name, hold)) in WINDOWS
        .into_iter()
        .chain([("same job interrupted three times", WINDOWS[1].1)])
        .enumerate()
    {
        let n = i + 1;
        eprintln!(
            "{} window {n}: {name}",
            if kill { "rolling" } else { "control" }
        );
        let case = Case::new(&vault.db, n);
        let (resumed, observed) = recovery(&vault, server, &case, kill.then_some(hold));
        server = resumed;
        assert_eq!(count(&vault.db, "SELECT count(*) FROM jobs"), n as i64);
        cases.push((case, observed));
    }
    let final_state: Vec<_> = cases
        .into_iter()
        .map(|(case, observed)| {
            let id = case.job(&vault.db).unwrap();
            assert_eq!(
                case.snapshot(&vault, &server, &id),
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
        .enumerate()
        .map(|(i, (name, hold))| {
            let n = i + 1;
            eprintln!("isolated window {n}: {name}");
            let (isolated, server) = Vault::start();
            let case = Case::new(&isolated.db, n);
            let (mut resumed, actual) = recovery(&isolated, server, &case, Some(hold));
            assert_eq!(count(&isolated.db, "SELECT count(*) FROM jobs"), 1);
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
    for (i, ((mut expected, rolling), isolated)) in
        expected.into_iter().zip(rolling).zip(isolated).enumerate()
    {
        let n = i + 1;
        assert_eq!(rolling, expected, "window {n} in sequence");
        // Fresh vaults start at revision 1; the control retains all earlier jobs.
        let shift = (2 * i) as i64;
        for (r, ..) in &mut expected.memories {
            *r -= shift;
        }
        for (r, ..) in &mut expected.tokens {
            *r -= shift;
        }
        assert_eq!(isolated, expected, "window {n} isolated");
    }
}

#[test]
fn lost_vector_reply_is_reconciled_without_restart() {
    let (vault, server) = Vault::start();
    let case = Case::new(&vault.db, 10);
    let receive = vault.peer.arm(&case.key, LostReply);
    let id = case.submit(&server);
    let release = receive.recv_timeout(DEADLINE).unwrap();
    assert!(case.at_boundary(&vault, 10));
    release.send(()).unwrap();
    case.snapshot(&vault, &server, &id);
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
