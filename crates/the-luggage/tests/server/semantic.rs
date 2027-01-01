#[path = "kill_matrix.rs"]
mod kill_matrix;
#[path = "path_process.rs"]
mod path_process;
#[path = "search_process.rs"]
mod search_process;
#[path = "session_process.rs"]
mod session_process;

use std::{
    collections::BTreeMap,
    fs,
    future::pending,
    net::{TcpListener, ToSocketAddrs},
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering::Relaxed},
        mpsc,
    },
    thread,
    time::{Duration, Instant},
};

use axum::{
    Json, Router,
    extract::State,
    routing::{get, post},
};
use rusqlite::Connection;
use serde_json::{Value, json};
use tokio::sync::{Notify, oneshot};

use super::support::{Fixture, Server, job, retry_job, run};

const WAIT: Duration = Duration::from_secs(8);
const MARKER: [f32; 4] = [0.127534, 0.872466, -0.343419, 0.905371];

fn vector() -> Vec<f32> {
    MARKER
        .into_iter()
        .cycle()
        .take(luggage_ollama::model().dimensions() as usize)
        .collect()
}

struct Peer(Option<oneshot::Sender<()>>, Option<thread::JoinHandle<()>>);

impl Peer {
    fn serve(listener: TcpListener, router: Router) -> Self {
        Self::run(listener, |listener| async move {
            axum::serve(listener, router).await.unwrap();
        })
    }

    fn run<F>(
        listener: TcpListener,
        serve: impl FnOnce(tokio::net::TcpListener) -> F + Send + 'static,
    ) -> Self
    where
        F: Future<Output = ()>,
    {
        listener.set_nonblocking(true).unwrap();
        let (stop, closed) = oneshot::channel();
        Self(
            Some(stop),
            Some(thread::spawn(move || {
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap()
                    .block_on(async {
                        let listener = tokio::net::TcpListener::from_std(listener).unwrap();
                        tokio::select! {
                            _ = closed => (),
                            () = serve(listener) => (),
                        }
                    });
            })),
        )
    }
}

impl Drop for Peer {
    fn drop(&mut self) {
        drop(self.0.take());
        self.1.take().unwrap().join().unwrap();
    }
}

fn bind(address: impl ToSocketAddrs) -> TcpListener {
    run::with_spawn_lock(|| TcpListener::bind(address).unwrap())
}

fn local_pair() -> (Fixture, TcpListener, TcpListener) {
    let ollama = bind("127.0.0.1:0");
    let qdrant = bind("127.0.0.1:0");
    let fixture = Fixture::with_peers(
        &format!("http://{}", ollama.local_addr().unwrap()),
        &format!("http://{}", qdrant.local_addr().unwrap()),
    );
    (fixture, ollama, qdrant)
}

type Entered = (Instant, Vec<String>);
type Embeddings = Arc<Mutex<Vec<Vec<String>>>>;

async fn ollama_tags() -> Json<Value> {
    let model = luggage_ollama::model();
    Json(json!({"models":[{"name":model.name(),"digest":model.digest()}]}))
}

fn ollama(listener: TcpListener, stall: Option<mpsc::Sender<Entered>>) -> (Peer, Embeddings) {
    let embeds = Embeddings::default();
    let router = Router::new().route("/api/tags", get(ollama_tags)).route(
        "/api/embed",
        post({
            let embeds = embeds.clone();
            move |Json(body): Json<Value>| async move {
                assert_eq!(body["truncate"], false);
                assert_eq!(body["options"]["num_ctx"], 32768);
                let inputs: Vec<String> = serde_json::from_value(body["input"].clone()).unwrap();
                let count = inputs.len();
                if let Some(stall) = stall {
                    stall.send((Instant::now(), inputs)).unwrap();
                    pending::<()>().await;
                } else {
                    embeds.lock().unwrap().push(inputs);
                }
                Json(json!({"embeddings":vec![vector(); count]}))
            }
        }),
    );
    (Peer::serve(listener, router), embeds)
}

#[derive(Default)]
struct Points {
    saved: Mutex<BTreeMap<String, Value>>,
    upserts: AtomicUsize,
    put_ids: Mutex<Vec<Vec<String>>>,
    writes: Option<mpsc::Sender<HeldWrite>>,
    ack_first: bool,
    lookup: Option<(mpsc::Sender<()>, Notify)>,
}

struct HeldWrite {
    entry: Entered,
    release: oneshot::Sender<()>,
}

fn qdrant(listener: TcpListener, state: Arc<Points>) -> Peer {
    let router = Router::new()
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
                |State(state): State<Arc<Points>>, Json(body): Json<Value>| async move {
                    let found: Vec<_> = {
                        let saved = state.saved.lock().unwrap();
                        body["ids"]
                            .as_array()
                            .unwrap()
                            .iter()
                            .filter(|id| saved.contains_key(id.as_str().unwrap()))
                            .map(|id| json!({"id":id}))
                            .collect()
                    };
                    if !found.is_empty()
                        && let Some((entered, release)) = &state.lookup
                    {
                        entered.send(()).unwrap();
                        release.notified().await;
                    }
                    Json(result(Value::Array(found)))
                },
            )
            .put(
                |State(state): State<Arc<Points>>, Json(body): Json<Value>| async move {
                    let n = state.upserts.fetch_add(1, Relaxed);
                    let points = body["points"].as_array().unwrap();
                    for point in points {
                        let vector = point["vector"].as_array().unwrap();
                        assert_eq!(vector.len(), 2560);
                        for (value, marker) in vector.iter().zip(MARKER) {
                            assert_eq!(value.as_f64().unwrap() as f32, marker);
                        }
                    }
                    let ids: Vec<_> = points
                        .iter()
                        .map(|p| p["id"].as_str().unwrap().to_owned())
                        .collect();
                    let held = state.writes.as_ref().map(|entered| {
                        let (release, held) = oneshot::channel();
                        entered
                            .send(HeldWrite {
                                entry: (Instant::now(), ids.clone()),
                                release,
                            })
                            .unwrap();
                        held
                    });
                    state.put_ids.lock().unwrap().push(ids);
                    if let Some(held) = held
                        && held.await.is_err()
                    {
                        return Json(result(json!({"status":"wait_timeout"})));
                    }
                    let mut saved = state.saved.lock().unwrap();
                    for point in points {
                        saved.insert(
                            point["id"].as_str().unwrap().to_owned(),
                            point["payload"].clone(),
                        );
                    }
                    let status = if state.ack_first && n == 0 {
                        "acknowledged"
                    } else {
                        "completed"
                    };
                    Json(result(json!({"status":status})))
                },
            ),
        )
        .route("/collections/{collection}/points/query", post(vector_query))
        .with_state(state);
    Peer::serve(listener, router)
}

async fn vector_query(State(state): State<Arc<Points>>, Json(body): Json<Value>) -> Json<Value> {
    let saved = state.saved.lock().unwrap();
    let filter = &body["filter"];
    let matches = |condition: &Value, payload: &Value| {
        let field = &payload[condition["key"].as_str().unwrap()];
        if let Some(values) = condition["match"]["any"].as_array() {
            values.contains(field)
        } else {
            *field == condition["match"]["value"]
        }
    };
    let points: Vec<_> = saved
        .iter()
        .filter(|(id, payload)| {
            filter["must"]
                .as_array()
                .unwrap()
                .iter()
                .all(|c| matches(c, payload))
                && !filter["must_not"].as_array().unwrap().iter().any(|c| {
                    c["must"]
                        .as_array()
                        .is_some_and(|cs| cs.iter().all(|c| matches(c, payload)))
                        || c["has_id"]
                            .as_array()
                            .is_some_and(|ids| ids.contains(&json!(id)))
                })
        })
        .take(body["limit"].as_u64().unwrap() as usize)
        .map(|(id, payload)| {
            let mut payload = payload.clone();
            payload["text"] = json!("private-peer-body");
            json!({"id":id,"payload":payload})
        })
        .collect();
    Json(result(json!({"points":points})))
}

fn result(value: Value) -> Value {
    json!({"status":"ok","result":value})
}

fn submit(server: &Server, request: &str, sources: &[(&str, &str)]) -> String {
    let sources: Vec<_> = sources
        .iter()
        .map(|(key, content)| json!({"key":key,"content":content}))
        .collect();
    let reply = server.tool(
        "luggage_ingest",
        json!({"request_id":request,"sources":sources}),
    );
    let accepted = &reply["result"]["structuredContent"];
    assert_eq!(accepted["state"], "accepted", "{reply}");
    accepted["job_id"].as_str().unwrap().to_owned()
}

fn status(server: &Server, id: &str) -> Value {
    server.tool("luggage_job", json!({"job_id":id}))["result"]["structuredContent"].clone()
}

fn succeeded(server: &Server, id: &str) -> Value {
    let deadline = Instant::now() + WAIT;
    loop {
        let receipt = status(server, id);
        if receipt["state"] == "succeeded" {
            assert_eq!(receipt["lexical"], "ready");
            assert_eq!(receipt["semantic"], "ready");
            assert!(
                receipt["sources"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .all(|source| source["semantic"] == "ready")
            );
            return receipt;
        }
        assert_eq!(receipt["semantic"], "pending", "{receipt}");
        assert!(Instant::now() < deadline, "{receipt}");
        thread::sleep(Duration::from_millis(20));
    }
}

fn assert_lexical(server: &Server, query: &str, body: &str) {
    let reply = server.tool("luggage_search", json!({"mode":"lexical","query":query}));
    assert_eq!(
        reply["result"]["structuredContent"]["hits"][0]["excerpt"], body,
        "{reply}"
    );
}

fn vector_markers(data: &[u8]) -> (bool, bool) {
    let bytes = MARKER.map(f32::to_le_bytes);
    let bytes = bytes.as_flattened();
    let text = b"0.127534,0.872466,-0.343419,0.905371";
    let stripped: Vec<_> = data
        .iter()
        .copied()
        .filter(|byte| !byte.is_ascii_whitespace())
        .collect();
    (
        data.windows(bytes.len()).any(|window| window == bytes),
        stripped.windows(text.len()).any(|window| window == text),
    )
}

fn assert_no_vector(data: &[u8]) {
    assert_eq!(vector_markers(data), (false, false));
}

#[test]
fn vector_scanner_detects_binary_and_json_in_scratch_vault() {
    let fixture = Fixture::new();
    let server = fixture.start();
    let db = Connection::open(&fixture.vault).unwrap();
    db.execute_batch("CREATE TABLE scanner_positive(value)")
        .unwrap();
    let bytes = MARKER.map(f32::to_le_bytes);
    db.execute(
        "INSERT INTO scanner_positive VALUES (?1)",
        [bytes.as_flattened()],
    )
    .unwrap();
    db.execute_batch("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    db.execute(
        "INSERT INTO scanner_positive VALUES (?1)",
        [serde_json::to_string(&MARKER).unwrap()],
    )
    .unwrap();
    assert_eq!(
        vector_markers(&fs::read(&fixture.vault).unwrap()),
        (true, false)
    );
    assert!(vector_markers(&fs::read(fixture.vault.with_extension("sqlite-wal")).unwrap()).1);
    assert!(vector_markers(format!("{MARKER:?}").as_bytes()).1);
    assert!(vector_markers(format!("{MARKER:#?}").as_bytes()).1);
    server.stop_and_logs();
}

fn assert_vector_absent(fixture: &Fixture) {
    for path in [&fixture.vault, &fixture.vault.with_extension("sqlite-wal")] {
        assert_no_vector(&fs::read(path).unwrap());
    }
    let db = Connection::open(&fixture.vault).unwrap();
    for table in ["workflow_status", "operation_outputs"] {
        let mut stmt = db.prepare(&format!("SELECT * FROM {table}")).unwrap();
        let columns = stmt.column_count();
        let mut rows = stmt.query([]).unwrap();
        while let Some(row) = rows.next().unwrap() {
            for i in 0..columns {
                match row.get_ref(i).unwrap() {
                    rusqlite::types::ValueRef::Text(data)
                    | rusqlite::types::ValueRef::Blob(data) => assert_no_vector(data),
                    _ => (),
                }
            }
        }
    }
}

#[test]
fn saved_but_unconfirmed_upsert_needs_lookup_before_ready() {
    let (fixture, embeddings, index) = local_pair();
    let (_ollama, embeds) = ollama(embeddings, None);
    let (write_entered, writes) = mpsc::channel();
    let (lookup_entered, lookups) = mpsc::channel();
    let points = Arc::new(Points {
        writes: Some(write_entered),
        lookup: Some((lookup_entered, Notify::new())),
        ack_first: true,
        ..Points::default()
    });
    let _qdrant = qdrant(index, points.clone());
    let mut server = fixture.start();
    let id = submit(
        &server,
        "held",
        &[("private-source", "private-content needle")],
    );
    let held = writes.recv_timeout(WAIT).unwrap();
    assert_eq!(status(&server, &id)["semantic"], "pending");
    assert_eq!(status(&server, &id)["state"], "accepted");
    assert_vector_absent(&fixture);
    held.release.send(()).unwrap();
    let failure = server.wait_for_cause("vector_acknowledged_only");
    assert_eq!(failure["code"], "vector_store_failed");
    assert_eq!(failure["operation"], "vector_upsert");
    assert_eq!(failure["effect"], "unknown");
    assert!(failure["revision_id_sha256"].is_string());
    lookups.recv_timeout(WAIT).unwrap();
    assert_eq!(points.saved.lock().unwrap().len(), 1);
    let receipt = status(&server, &id);
    assert_eq!(receipt["lexical"], "ready");
    assert_eq!(receipt["semantic"], "pending");
    assert_eq!(receipt["state"], "accepted");
    points.lookup.as_ref().unwrap().1.notify_one();
    let ready = succeeded(&server, &id);
    assert_eq!(embeds.lock().unwrap().len(), 1);
    assert_eq!(points.upserts.load(Relaxed), 1);
    let cli = job(server.address.port(), &id, true);
    assert!(cli.status.success(), "{cli:?}");
    assert_eq!(serde_json::from_slice::<Value>(&cli.stdout).unwrap(), ready);
    assert_vector_absent(&fixture);
    let logs = server.stop_and_logs();
    for line in &logs {
        assert!(!line.contains("private-"), "{line}");
    }
    assert_no_vector(logs.join("\n").as_bytes());

    let db = Connection::open(&fixture.vault).unwrap();
    let checkpoint_exists: bool = db
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM workflow_status w
             JOIN operation_outputs o ON o.workflow_uuid=w.workflow_uuid
             WHERE w.workflow_uuid LIKE 'semantic-%' AND o.function_name='index-revision')",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert!(
        checkpoint_exists,
        "semantic workflow did not checkpoint indexing"
    );
    let non_unit: i64 = db
        .query_row(
            "SELECT
             (SELECT count(*) FROM operation_outputs WHERE coalesce(output,'__DBOS_NIL')<>'__DBOS_NIL' OR error IS NOT NULL) +
             (SELECT count(*) FROM workflow_status WHERE coalesce(output,'__DBOS_NIL')<>'__DBOS_NIL' OR error IS NOT NULL)",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(non_unit, 0, "workflow stored a non-unit output or error");
}

#[test]
fn retries_only_failed_sources_over_mcp_and_cli() {
    use axum::{http::StatusCode, response::IntoResponse};

    let (fixture, embeddings, index) = local_pair();
    let refusals = Arc::new([AtomicUsize::new(16), AtomicUsize::new(16)]);
    let calls = Embeddings::default();
    let _ollama = Peer::serve(
        embeddings,
        Router::new().route("/api/tags", get(ollama_tags)).route(
            "/api/embed",
            post({
                let calls = calls.clone();
                let refusals = refusals.clone();
                move |Json(body): Json<Value>| {
                    let calls = calls.clone();
                    let refusals = refusals.clone();
                    async move {
                        let inputs: Vec<String> =
                            serde_json::from_value(body["input"].clone()).unwrap();
                        let count = inputs.len();
                        let refused = ["refusal needle one", "refusal needle two"]
                            .iter()
                            .zip(refusals.iter())
                            .any(|(&needle, remaining)| {
                                inputs.iter().any(|text| text.contains(needle))
                                    && remaining
                                        .try_update(Relaxed, Relaxed, |n| n.checked_sub(1))
                                        .is_ok()
                            });
                        calls.lock().unwrap().push(inputs);
                        if refused {
                            (StatusCode::BAD_REQUEST, r#"{"error":"refused"}"#).into_response()
                        } else {
                            Json(json!({"embeddings":vec![vector(); count]})).into_response()
                        }
                    }
                }
            }),
        ),
    );
    let points = Arc::new(Points::default());
    let _qdrant = qdrant(index, points.clone());
    let mut server = fixture.start();
    let id = submit(
        &server,
        "partial",
        &[
            ("bad-one", "refusal needle one"),
            ("bad-two", "refusal needle two"),
            ("good", "good needle"),
        ],
    );
    let failure = terminal(&server, &id);
    assert_eq!(failure["state"], "partially_succeeded");
    for (i, key) in ["bad-one", "bad-two"].into_iter().enumerate() {
        assert_eq!(failure["sources"][i]["key"], key);
        assert_eq!(failure["sources"][i]["lexical"], "ready");
        assert_eq!(failure["sources"][i]["semantic"], "failed");
        assert_eq!(refusals[i].load(Relaxed), 0);
    }
    assert_eq!(failure["sources"][2]["key"], "good");
    assert_eq!(failure["sources"][2]["semantic"], "ready");
    let cli = job(server.address.port(), &id, true);
    assert!(cli.status.success(), "{cli:?}");
    assert_eq!(
        serde_json::from_slice::<Value>(&cli.stdout).unwrap(),
        failure
    );
    assert_eq!(submit_failed_again(&server, &id), failure);

    let db = Connection::open(&fixture.vault).unwrap();
    db.busy_timeout(WAIT).unwrap();
    let workflow_ids = |sql: &str| {
        db.prepare(sql)
            .unwrap()
            .query_map([], |row| row.get::<_, String>(0))
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap()
    };
    let expected = workflow_ids(
        "SELECT 'revision-' || r.id || '-retry-1' FROM revisions r
         JOIN sources s ON r.source_id=s.id WHERE s.key IN ('bad-one', 'bad-two') ORDER BY 1",
    );
    assert_eq!(expected.len(), 2);
    db.execute_batch(
        "CREATE TABLE retry_starts(id TEXT PRIMARY KEY);
         CREATE TRIGGER hold_start BEFORE INSERT ON workflow_status
         WHEN NEW.workflow_uuid LIKE 'revision-%-retry-1'
         BEGIN
             INSERT OR IGNORE INTO retry_starts VALUES (NEW.workflow_uuid);
             SELECT CASE WHEN changes()=1 THEN RAISE(FAIL, 'hold start') END;
         END;",
    )
    .unwrap();
    let cli = retry_job(server.address.port(), &id);
    assert!(cli.status.success(), "{cli:?}");
    let reset: Value = serde_json::from_slice(&cli.stdout).unwrap();
    assert_eq!(reset["state"], "accepted");
    for i in 0..2 {
        assert_eq!(reset["sources"][i]["semantic"], "pending");
    }
    assert_eq!(reset["sources"][2], failure["sources"][2]);
    let deadline = Instant::now() + WAIT;
    loop {
        let attempted = workflow_ids("SELECT id FROM retry_starts ORDER BY id");
        if attempted == expected {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "expected both retry starts {expected:?}, saw {attempted:?}"
        );
        thread::sleep(Duration::from_millis(10));
    }
    db.execute_batch("DROP TRIGGER hold_start").unwrap();
    let ready = succeeded(&server, &id);
    let repeated = server.tool("luggage_job", json!({"job_id":id,"retry_failed":true}));
    assert_eq!(repeated["result"]["structuredContent"], ready);
    assert_eq!(
        workflow_ids(
            "SELECT workflow_uuid FROM workflow_status
             WHERE workflow_uuid LIKE 'revision-%-retry-%' ORDER BY workflow_uuid",
        ),
        expected
    );
    assert_eq!(points.upserts.load(Relaxed), 3);
    let calls = calls.lock().unwrap();
    assert_eq!(
        calls
            .iter()
            .flatten()
            .filter(|s| s.contains("good needle"))
            .count(),
        1
    );
    for needle in ["refusal needle one", "refusal needle two"] {
        assert_eq!(
            calls
                .iter()
                .flatten()
                .filter(|s| s.contains(needle))
                .count(),
            17
        );
    }
    server.terminate();
}

fn terminal(server: &Server, id: &str) -> Value {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let receipt = status(server, id);
        if receipt["state"] != "accepted" {
            return receipt;
        }
        assert!(Instant::now() < deadline, "{receipt}");
        thread::sleep(Duration::from_millis(20));
    }
}

fn submit_failed_again(server: &Server, id: &str) -> Value {
    let accepted = server.tool(
        "luggage_ingest",
        json!({
            "request_id":"partial",
            "sources":[
                {"key":"bad-one","content":"refusal needle one"},
                {"key":"bad-two","content":"refusal needle two"},
                {"key":"good","content":"good needle"}
            ]
        }),
    );
    let receipt = accepted["result"]["structuredContent"].clone();
    assert_eq!(receipt["job_id"], id);
    receipt
}

#[test]
fn retry_failed_extraction_uses_retained_original() {
    let (fixture, embeddings, index) = local_pair();
    let (_ollama, embeds) = ollama(embeddings, None);
    let points = Arc::new(Points::default());
    let _qdrant = qdrant(index, points.clone());
    let mut server = fixture.start();
    let db = Connection::open(&fixture.vault).unwrap();
    db.execute_batch(
        "CREATE TRIGGER refuse BEFORE INSERT ON memories
        WHEN NEW.body='recovered needle' BEGIN SELECT RAISE(ABORT, 'refused'); END;",
    )
    .unwrap();
    let id = submit(&server, "failed-extract", &[("note", "recovered needle")]);
    let receipt = terminal(&server, &id);
    assert_eq!(receipt["state"], "failed");
    assert_eq!(receipt["sources"][0]["lexical"], "failed");
    assert_eq!(receipt["sources"][0]["semantic"], "failed");
    assert!(embeds.lock().unwrap().is_empty());
    let cli = job(server.address.port(), &id, true);
    assert!(cli.status.success(), "{cli:?}");
    assert_eq!(
        serde_json::from_slice::<Value>(&cli.stdout).unwrap(),
        receipt
    );
    db.execute_batch(
        "DROP TRIGGER refuse;
        CREATE TRIGGER hold_start BEFORE INSERT ON workflow_status
        WHEN NEW.workflow_uuid LIKE '%-retry-%' OR NEW.name='jobs'
        BEGIN SELECT RAISE(ABORT, 'hold start'); END;",
    )
    .unwrap();
    let request =
        super::support::tool_request("luggage_job", json!({"job_id":id,"retry_failed":true}));
    // Do not read the committed reply. Recover the decision through a lookup.
    drop(
        server
            .request(reqwest::Method::POST, "/mcp")
            .json(&request)
            .send()
            .unwrap(),
    );
    server.wait_for_cause("workflow_start_failed");
    let reset = status(&server, &id);
    assert_eq!(reset["state"], "accepted");
    assert_eq!(reset["sources"][0]["lexical"], "pending");
    assert_eq!(reset["sources"][0]["semantic"], "pending");
    let shared = submit(&server, "shared-retry", &[("note", "recovered needle")]);
    let repeated = server.tool("luggage_job", json!({"job_id":id,"retry_failed":true}));
    assert_eq!(repeated["result"]["structuredContent"], reset);
    server.kill_and_logs();
    assert_eq!(db.query_row("SELECT count(*) FROM workflow_status WHERE workflow_uuid LIKE '%-retry-%' OR workflow_uuid=?1",
        [format!("job-{shared}")], |row| row.get::<_, u64>(0)).unwrap(), 0);
    db.execute_batch("DROP TRIGGER hold_start").unwrap();
    let mut server = fixture.start();
    succeeded(&server, &id);
    succeeded(&server, &shared);
    assert_lexical(&server, "recovered", "recovered needle");
    assert_eq!(embeds.lock().unwrap().len(), 1);
    assert_eq!(points.upserts.load(Relaxed), 1);
    server.terminate();
}

#[test]
fn retry_validates_flags_and_missing_jobs_without_resetting_failures() {
    use std::process::Command;

    let fixture = Fixture::new();
    let server = fixture.start();
    let db = Connection::open(&fixture.vault).unwrap();
    db.execute_batch(
        "CREATE TRIGGER refuse BEFORE INSERT ON memories BEGIN SELECT RAISE(ABORT, 'refused'); END;",
    ).unwrap();
    let id = submit(&server, "retry-validation", &[("note", "needle")]);
    let failed = terminal(&server, &id);
    assert_eq!(failed["state"], "failed");
    let lookup = server.tool("luggage_job", json!({"job_id":id,"retry_failed":false}));
    assert_eq!(lookup["result"]["structuredContent"], failed);
    for (args, cause, operation) in [
        (
            json!({"job_id":id,"retry_failed":"true"}),
            "invalid_tool_arguments",
            "job",
        ),
        (
            json!({"job_id":format!("{id} "),"retry_failed":true}),
            "invalid_job_id",
            "retry",
        ),
    ] {
        let reply = server.tool("luggage_job", args);
        assert_eq!(reply["result"]["isError"], true, "{reply}");
        let error = &reply["result"]["structuredContent"]["error"];
        assert_eq!(error["cause"], cause, "{reply}");
        assert_eq!(error["operation"], operation, "{reply}");
    }
    let missing = server.tool(
        "luggage_job",
        json!({"job_id":"missing","retry_failed":true}),
    );
    let cli = retry_job(server.address.port(), "missing");
    assert_eq!(cli.status.code(), Some(1));
    let response = &missing["result"]["structuredContent"];
    assert_eq!(
        serde_json::from_slice::<Value>(&cli.stdout).unwrap(),
        *response
    );
    assert_eq!(response["error"]["code"], "job_not_found");
    assert_eq!(response["error"]["operation"], "retry");
    assert_eq!(response["error"]["effect"], "not_applied");
    let invalid = retry_job(server.address.port(), &format!("{id} "));
    assert_eq!(invalid.status.code(), Some(1));
    let invalid = serde_json::from_slice::<Value>(&invalid.stdout).unwrap();
    assert_eq!(invalid["error"]["cause"], "invalid_job_id");
    assert_eq!(invalid["error"]["operation"], "retry");
    for args in [
        ["job", id.as_str(), "--retry-failed", "--retry-failed"].as_slice(),
        ["search", "needle", "--retry-failed"].as_slice(),
    ] {
        let cli = run::output(Command::new(env!("CARGO_BIN_EXE_luggage")).args(args));
        assert_eq!(cli.status.code(), Some(2), "{cli:?}");
    }
    assert_eq!(status(&server, &id), failed);
    assert_eq!(
        db.query_row("SELECT retries FROM revisions", [], |row| row
            .get::<_, i64>(0))
            .unwrap(),
        0
    );
}

#[test]
fn retry_commit_refusal_agrees_over_mcp_and_cli() {
    use super::support::{assert_attributed, foreground_failures};

    let fixture = Fixture::new();
    let server = fixture.start();
    let db = Connection::open(&fixture.vault).unwrap();
    db.execute_batch(
        "CREATE TRIGGER refuse BEFORE INSERT ON memories
        BEGIN SELECT RAISE(ABORT, 'refused'); END;",
    )
    .unwrap();
    let id = submit(&server, "commit-refusal", &[("note", "needle")]);
    let failed = terminal(&server, &id);
    assert_eq!(failed["state"], "failed");
    db.execute_batch(
        "CREATE TABLE retry_parent (id INTEGER PRIMARY KEY);
         CREATE TABLE retry_deferred (id INTEGER REFERENCES retry_parent(id) DEFERRABLE INITIALLY DEFERRED);
         CREATE TRIGGER refuse_retry_commit AFTER UPDATE OF retries ON revisions
         BEGIN INSERT INTO retry_deferred VALUES (1); END;",
    ).unwrap();
    let mcp = server.tool("luggage_job", json!({"job_id":id,"retry_failed":true}));
    assert_eq!(mcp["result"]["isError"], true);
    let response = &mcp["result"]["structuredContent"];
    assert_eq!(
        response["error"],
        json!({
            "code":"storage_failed", "operation":"retry", "cause":"storage_constraint",
            "effect":"unknown", "retryability":"retryable", "job_id":id,
        })
    );
    let cli = retry_job(server.address.port(), &id);
    assert_eq!(cli.status.code(), Some(1));
    assert_eq!(
        serde_json::from_slice::<Value>(&cli.stdout).unwrap(),
        *response
    );
    assert_eq!(status(&server, &id), failed);
    assert_eq!(
        db.query_row("SELECT retries FROM revisions", [], |row| row
            .get::<_, u64>(0))
            .unwrap(),
        0
    );
    let logs = server.stop_and_logs();
    let retries = logs
        .into_iter()
        .filter(|line| {
            serde_json::from_str::<Value>(line).unwrap()["fields"]["operation"] == "retry"
        })
        .collect::<Vec<_>>();
    let diagnostic = json!(rusqlite::ffi::SQLITE_CONSTRAINT_FOREIGNKEY);
    assert_eq!(
        foreground_failures(&retries)
            .map(|fields| fields["diagnostic_code"].clone())
            .collect::<Vec<_>>(),
        [diagnostic.clone(), diagnostic]
    );
    let error = response["error"].clone();
    assert_attributed(&retries, &[error.clone(), error]);
}

#[test]
fn retry_start_keeps_trying_without_restart_and_advances_generation() {
    live_retry_start(false);
}

#[test]
fn retry_start_logs_each_alternating_failure_once() {
    live_retry_start(true);
}

fn live_retry_start(alternating: bool) {
    use sha2::{Digest, Sha256};

    let (fixture, embeddings, index) = local_pair();
    let (_ollama, embeds) = ollama(embeddings, None);
    let points = Arc::new(Points::default());
    let _qdrant = qdrant(index, points.clone());
    let server = fixture.start();
    let db = Connection::open(&fixture.vault).unwrap();
    db.busy_timeout(WAIT).unwrap();
    db.execute_batch(&format!(
        "CREATE TRIGGER refuse BEFORE INSERT ON memories
         BEGIN SELECT RAISE(ABORT, 'refused'); END;
         CREATE TABLE retry_starts(n INTEGER);
         INSERT INTO retry_starts VALUES (0);
         CREATE TABLE invalid_start(n INTEGER CHECK(n=0));
         CREATE TRIGGER hold_start BEFORE INSERT ON workflow_status
         WHEN NEW.workflow_uuid LIKE 'revision-%-retry-1'
         BEGIN
             UPDATE retry_starts SET n=n+1;
             INSERT OR FAIL INTO invalid_start SELECT 1 WHERE {alternating} AND (SELECT n FROM retry_starts)=2;
             SELECT RAISE(FAIL, 'private-schedule-marker');
         END;",
    )).unwrap();
    let id = submit(&server, "live-retry", &[("note", "retry needle")]);
    assert_eq!(terminal(&server, &id)["state"], "failed");
    let retry = || {
        let reply = server.tool("luggage_job", json!({"job_id":id,"retry_failed":true}));
        assert_eq!(
            reply["result"]["structuredContent"]["state"], "accepted",
            "{reply}"
        );
    };
    retry();
    let deadline = Instant::now() + WAIT;
    while db
        .query_row("SELECT n FROM retry_starts", [], |row| row.get::<_, i64>(0))
        .unwrap()
        < 3
    {
        assert!(Instant::now() < deadline, "retry stopped scheduling");
        thread::sleep(Duration::from_millis(10));
    }
    db.execute_batch("DROP TRIGGER hold_start").unwrap();
    assert_eq!(terminal(&server, &id)["state"], "failed");
    db.execute_batch("DROP TRIGGER refuse").unwrap();
    retry();
    succeeded(&server, &id);
    assert_eq!(
        db.query_row("SELECT retries FROM revisions", [], |row| row
            .get::<_, i64>(0))
            .unwrap(),
        2
    );
    assert_eq!(db.query_row("SELECT count(*) FROM workflow_status WHERE workflow_uuid IN ('revision-1-retry-1', 'revision-1-retry-2', 'semantic-1-retry-2')", [], |row| row.get::<_, i64>(0)).unwrap(), 3);
    assert_eq!(embeds.lock().unwrap().len(), 1);
    assert_eq!(points.upserts.load(Relaxed), 1);

    let logs = server.stop_and_logs().join("\n");
    assert!(!logs.contains("private-schedule-marker"));
    assert!(!logs.contains(&id));
    let failures = logs
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap()["fields"].take())
        .filter(|fields| fields["operation"] == "schedule")
        .collect::<Vec<_>>();
    let hash = |value: &str| {
        luggage_domain::ContentHash::new(Sha256::digest(value.as_bytes()).into()).to_string()
    };
    let expected = [
        rusqlite::ffi::SQLITE_CONSTRAINT_TRIGGER,
        rusqlite::ffi::SQLITE_CONSTRAINT_CHECK,
    ];
    let expected = &expected[..1 + usize::from(alternating)];
    assert_eq!(failures.len(), expected.len(), "{failures:?}");
    for (event, &code) in failures.iter().zip(expected) {
        assert_eq!(event["cause"], "workflow_start_failed");
        assert_eq!(event["diagnostic_code"], code);
        assert_eq!(event["job_id_sha256"], hash(&id));
        assert_eq!(event["revision_id_sha256"], hash("1"));
    }
}

#[test]
fn incompatible_pending_work_blocks_the_process_until_version_matches() {
    incompatible_workflow_blocks_process(false);
}

#[test]
fn incompatible_error_with_pending_extraction_blocks_the_process_until_version_matches() {
    incompatible_workflow_blocks_process(true);
}

fn incompatible_workflow_blocks_process(finished_with_pending_work: bool) {
    use sha2::{Digest, Sha256};

    let (fixture, embeddings, index) = local_pair();
    let embedding_addr = embeddings.local_addr().unwrap();
    let (entered, calls) = mpsc::channel();
    let stalled = ollama(embeddings, Some(entered)).0;
    let points = Arc::new(Points::default());
    let index_addr = index.local_addr().unwrap();
    let _qdrant = qdrant(index, points.clone());
    let mut server = fixture.start();
    let db = Connection::open(&fixture.vault).unwrap();
    db.busy_timeout(WAIT).unwrap();
    if finished_with_pending_work {
        db.execute_batch(
            "CREATE TRIGGER refuse_memories BEFORE INSERT ON memories
             BEGIN SELECT RAISE(ABORT, 'cannot insert memory'); END;
             CREATE TRIGGER refuse_failure BEFORE UPDATE OF lexical ON revisions
             BEGIN SELECT RAISE(ABORT, 'cannot record failure'); END;",
        )
        .unwrap();
    }
    let id = submit(&server, "version", &[("note", "still pending")]);
    let (name, status) = if finished_with_pending_work {
        assert_eq!(run::wait(&mut server.child, WAIT).code(), Some(1));
        db.execute_batch("DROP TRIGGER refuse_memories; DROP TRIGGER refuse_failure")
            .unwrap();
        ("extraction", "ERROR")
    } else {
        calls.recv_timeout(WAIT).unwrap();
        server.kill_and_logs();
        ("semantic", "PENDING")
    };
    drop(stalled);
    assert_eq!(
        db.execute(
            "UPDATE workflow_status SET application_version='other' WHERE name=?1 AND status=?2",
            [name, status],
        )
        .unwrap(),
        1
    );
    let snapshot = || {
        [
            "workflow_status ORDER BY workflow_uuid",
            "operation_outputs ORDER BY workflow_uuid, function_id",
            "jobs ORDER BY id",
            "job_revisions ORDER BY job_id, source_id",
            "sources ORDER BY id",
            "originals ORDER BY revision_id",
            "revisions ORDER BY id",
            "memories ORDER BY id",
        ]
        .map(|table| {
            let mut query = db.prepare(&format!("SELECT * FROM {table}")).unwrap();
            let columns = query.column_count();
            query
                .query_map([], |row| {
                    (0..columns)
                        .map(|i| row.get::<_, rusqlite::types::Value>(i))
                        .collect::<Result<Vec<_>, _>>()
                })
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap()
        })
    };
    let before = snapshot();
    let probe = bind("127.0.0.1:0");
    let probe_url = format!("http://{}", probe.local_addr().unwrap());
    let peer_calls = Arc::new(AtomicUsize::new(0));
    let calls = peer_calls.clone();
    let _probe = Peer::serve(
        probe,
        Router::new().fallback(move || {
            calls.fetch_add(1, Relaxed);
            async { axum::http::StatusCode::SERVICE_UNAVAILABLE }
        }),
    );
    fixture.set_peers(&probe_url, &probe_url);
    let refused = run::output(&mut fixture.command());
    assert_eq!(refused.status.code(), Some(1), "{refused:?}");
    assert_eq!(snapshot(), before);
    assert_eq!(peer_calls.load(Relaxed), 0);
    fixture.set_peers(
        &format!("http://{embedding_addr}"),
        &format!("http://{index_addr}"),
    );
    let stderr = String::from_utf8(refused.stderr).unwrap();
    let failures = stderr
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
        .filter(|event| event["fields"]["cause"] == "workflow_identity_incompatible")
        .collect::<Vec<_>>();
    assert_eq!(failures.len(), 1, "{stderr}");
    assert_eq!(
        failures[0]["fields"]["job_id_sha256"],
        luggage_domain::ContentHash::new(Sha256::digest(id.as_bytes()).into()).to_string()
    );
    assert_eq!(
        failures[0]["fields"]["revision_id_sha256"],
        luggage_domain::ContentHash::new(Sha256::digest(b"1").into()).to_string()
    );
    assert!(!stderr.contains(&id));
    let states: (String, String) = db
        .query_row("SELECT lexical, semantic FROM revisions", [], |row| {
            Ok((row.get(0)?, row.get(1)?))
        })
        .unwrap();
    assert_eq!(
        (&*states.0, &*states.1),
        (
            if finished_with_pending_work {
                "pending"
            } else {
                "ready"
            },
            "pending"
        )
    );
    assert_eq!(
        db.execute(
            "UPDATE workflow_status SET application_version='luggage-v1' WHERE name=?1 AND status=?2 AND application_version='other'",
            [name, status],
        )
        .unwrap(),
        1
    );
    let (_ollama, embeds) = ollama(bind(embedding_addr), None);
    let mut server = fixture.start();
    succeeded(&server, &id);
    assert_eq!(embeds.lock().unwrap().len(), 1);
    assert_eq!(points.upserts.load(Relaxed), 1);
    server.terminate();
}

#[test]
fn ollama_refusal_text_never_reaches_diagnostics_or_receipts() {
    use axum::{http::StatusCode, response::IntoResponse};

    let (fixture, embeddings, index) = local_pair();
    let attempts = Arc::new(AtomicUsize::new(0));
    let calls = attempts.clone();
    let _ollama = Peer::serve(
        embeddings,
        Router::new().route("/api/tags", get(ollama_tags)).route(
            "/api/embed",
            post(move || {
                let attempt = calls.fetch_add(1, Relaxed);
                async move {
                    if matches!(attempt, 0 | 2) {
                        return (
                            StatusCode::BAD_REQUEST,
                            r#"{"error":"private-body \"with escapes\""}"#,
                        )
                            .into_response();
                    }
                    Json(json!({"embeddings":[vector()]})).into_response()
                }
            }),
        ),
    );
    let _qdrant = qdrant(index, Arc::new(Points::default()));
    let mut server = fixture.start();
    let id = submit(&server, "redaction", &[("note", "needle")]);
    let failure = server.wait_for_cause("embedding_input_refused");
    assert_eq!(failure["retryability"], "retryable");
    assert_eq!(failure["effect"], "not_applied");
    let ready = succeeded(&server, &id);
    assert!(!ready.to_string().contains("private-body"));
    let cli = job(server.address.port(), &id, true);
    assert!(cli.status.success(), "{cli:?}");
    assert!(!String::from_utf8_lossy(&cli.stdout).contains("private-body"));
    assert_eq!(attempts.load(Relaxed), 4);
    for line in server.stop_and_logs() {
        assert!(!line.contains("private-body"), "{line}");
    }
}

#[test]
fn outage_of_each_or_both_peers_does_not_block_lexical_and_recovers_live() {
    for (embedding_down, vector_down) in [(true, false), (false, true), (true, true)] {
        let (fixture, embeddings, index) = local_pair();
        let embedding_addr = embeddings.local_addr().unwrap();
        let index_addr = index.local_addr().unwrap();
        let (embeddings, index) = run::with_spawn_lock(|| {
            (
                (!embedding_down).then_some(embeddings),
                (!vector_down).then_some(index),
            )
        });
        let points = Arc::new(Points::default());
        let mut embed_peer = embeddings.map(|listener| ollama(listener, None).0);
        let mut vector_peer = index.map(|listener| qdrant(listener, points.clone()));
        let mut server = fixture.start();
        let id = submit(
            &server,
            "outage",
            &[("de", "Grüße aus Köln"), ("en", "English needle")],
        );
        assert_eq!(server.ready(&id)["state"], "accepted");
        assert_lexical(&server, "Grüße", "Grüße aus Köln");
        let cause = if vector_down {
            "vector_connect"
        } else {
            "embedding_connect"
        };
        let failure = server.wait_for_cause(cause);
        assert!(failure["revision_id_sha256"].is_string());
        if vector_peer.is_none() {
            vector_peer = Some(qdrant(bind(index_addr), points.clone()));
        }
        if embedding_down {
            if vector_down {
                server.wait_for_cause("embedding_connect");
                assert_eq!(status(&server, &id)["semantic"], "pending");
            }
            embed_peer = Some(ollama(bind(embedding_addr), None).0);
        }
        succeeded(&server, &id);
        assert_eq!(points.saved.lock().unwrap().len(), 2);
        server.terminate();
        drop((embed_peer, vector_peer));
    }
}

#[test]
fn sigkill_during_both_outages_recovers_after_restart() {
    let (fixture, embeddings, index) = local_pair();
    let embedding_addr = embeddings.local_addr().unwrap();
    let index_addr = index.local_addr().unwrap();
    run::with_spawn_lock(|| drop((embeddings, index)));
    let mut server = fixture.start();
    let id = submit(
        &server,
        "restart",
        &[("de", "Zug fährt"), ("en", "Railway travels")],
    );
    assert_eq!(server.ready(&id)["semantic"], "pending");
    server.wait_for_cause("vector_connect");
    server.child.kill().unwrap();
    assert!(!server.child.wait().unwrap().success());

    let mut resumed = fixture.start();
    let pending = status(&resumed, &id);
    assert_eq!(pending["state"], "accepted");
    assert_eq!(pending["lexical"], "ready");
    assert_eq!(pending["semantic"], "pending");
    assert_lexical(&resumed, "Zug", "Zug fährt");

    let points = Arc::new(Points::default());
    let _qdrant = qdrant(bind(index_addr), points.clone());
    resumed.wait_for_cause("embedding_connect");
    assert_eq!(status(&resumed, &id)["semantic"], "pending");
    let (_ollama, _) = ollama(bind(embedding_addr), None);
    succeeded(&resumed, &id);
    resumed.terminate();
    assert_eq!(points.saved.lock().unwrap().len(), 2);
}

#[test]
fn two_stalled_semantic_calls_leave_extraction_search_and_shutdown_running() {
    for stall_embeddings in [true, false] {
        let (fixture, embeddings, index) = local_pair();
        let (enter, embeds) = mpsc::channel();
        let (_ollama, _) = ollama(embeddings, stall_embeddings.then_some(enter));
        let (enter, upserts) = mpsc::channel();
        let points = Arc::new(Points {
            writes: (!stall_embeddings).then_some(enter),
            ..Points::default()
        });
        let _qdrant = qdrant(index, points.clone());
        let mut server = fixture.start();
        let old = submit(
            &server,
            "old",
            &["a", "b", "e", "f", "g", "h", "i", "j"].map(|key| (key, "old note")),
        );
        let mut held = Vec::new();
        let mut entered = |wait| {
            if stall_embeddings {
                embeds.recv_timeout(wait).unwrap()
            } else {
                let write = upserts.recv_timeout(wait).unwrap();
                held.push(write.release);
                write.entry
            }
        };
        let (first, first_ids) = entered(WAIT);
        // Qdrant's shorter deadline is three seconds: a single retrying worker cannot pass.
        let overlap_deadline = first + Duration::from_secs(2);
        let (second, second_ids) =
            entered(overlap_deadline.saturating_duration_since(Instant::now()));
        assert!(second < overlap_deadline);
        assert!(
            first_ids.iter().all(|id| !second_ids.contains(id)),
            "{first_ids:?} {second_ids:?}"
        );
        let no_third = Duration::from_millis(200);
        let third = if stall_embeddings {
            embeds.recv_timeout(no_third).map(|_| ())
        } else {
            upserts.recv_timeout(no_third).map(|_| ())
        };
        assert_eq!(third, Err(mpsc::RecvTimeoutError::Timeout));
        let next = submit(&server, "next", &[("c", "fresh needle"), ("d", "fourth")]);
        assert_eq!(server.ready(&next)["state"], "accepted");
        assert_lexical(&server, "needle", "fresh needle");
        let third = if stall_embeddings {
            embeds.try_recv().map(|_| ())
        } else {
            upserts.try_recv().map(|_| ())
        };
        assert_eq!(third, Err(mpsc::TryRecvError::Empty));
        assert_eq!(status(&server, &old)["semantic"], "pending");
        let start = Instant::now();
        server.terminate();
        assert!(start.elapsed() < Duration::from_millis(2500));
        assert!(points.saved.lock().unwrap().is_empty());
    }
}

#[test]
fn sigkill_after_confirmed_upsert_reuses_points_without_reembedding() {
    let (fixture, embeddings, index) = local_pair();
    let (_ollama, embeds) = ollama(embeddings, None);
    let points = Arc::new(Points::default());
    let _qdrant = qdrant(index, points.clone());
    let mut server = fixture.start();
    let db = Connection::open(&fixture.vault).unwrap();
    db.execute_batch(
        "CREATE TRIGGER reject_ready BEFORE UPDATE OF semantic ON revisions
        WHEN NEW.semantic='ready' BEGIN SELECT RAISE(FAIL, 'test veto'); END;",
    )
    .unwrap();
    let id = submit(&server, "after-upsert", &[("private-source", "needle")]);
    let event = server.wait_for_cause("storage_constraint");
    assert_eq!(event["operation"], "semantic");
    assert_eq!(status(&server, &id)["semantic"], "pending");
    assert_eq!(points.upserts.load(Relaxed), 1);
    let original = points.saved.lock().unwrap().clone();
    assert_eq!(original.len(), 1);
    let payload = original.values().next().unwrap();
    assert_eq!(
        payload,
        &json!({"source_key":"private-source", "revision_hash":server.ready(&id)["sources"][0]["sha256"], "position":0,"start":0,"end":6})
    );
    assert_vector_absent(&fixture);
    assert_no_vector(server.kill_and_logs().join("\n").as_bytes());
    assert_vector_absent(&fixture);
    db.execute_batch("DROP TRIGGER reject_ready").unwrap();
    let resumed = fixture.start();
    succeeded(&resumed, &id);
    assert_eq!(*points.saved.lock().unwrap(), original);
    assert_eq!(points.upserts.load(Relaxed), 1);
    assert_eq!(embeds.lock().unwrap().len(), 1);
    assert_vector_absent(&fixture);
    assert_no_vector(resumed.stop_and_logs().join("\n").as_bytes());
}

#[test]
fn shared_revision_replays_partial_batch_and_waits_for_the_final_upsert() {
    let (fixture, embeddings, index) = local_pair();
    let (_ollama, embeds) = ollama(embeddings, None);
    let (entered, writes) = mpsc::channel();
    let points = Arc::new(Points {
        writes: Some(entered),
        ..Points::default()
    });
    let _qdrant = qdrant(index, points.clone());
    let server = fixture.start();
    let body: String = (0..18)
        .map(|i| format!("# Heading {i}\n\nnote {i}\n\n"))
        .collect();
    let shared = &[("shared", body.as_str())];
    let first_job = submit(&server, "first", shared);
    let second_job = submit(&server, "second", shared);
    assert_ne!(first_job, second_job);
    let first = writes.recv_timeout(WAIT).unwrap();
    assert_eq!(first.entry.1.len(), 16);
    first.release.send(()).unwrap();
    let interrupted = writes.recv_timeout(WAIT).unwrap();
    assert_eq!(interrupted.entry.1.len(), 2);
    let original = points.saved.lock().unwrap().clone();
    assert_eq!(original.len(), 16);
    for id in [&first_job, &second_job] {
        assert_eq!(status(&server, id)["semantic"], "pending");
    }
    assert!(original.values().all(|p| p["start"] == 0));
    server.kill_and_logs();
    drop(interrupted.release);

    let resumed = fixture.start();
    let last = writes.recv_timeout(WAIT).unwrap();
    assert_eq!(interrupted.entry.1, last.entry.1);
    assert_eq!(*points.saved.lock().unwrap(), original);
    {
        let embeds = embeds.lock().unwrap();
        assert_eq!(embeds.len(), 3);
        assert_eq!(embeds[0].len(), 16);
        assert_eq!(embeds[1].len(), 2);
        assert_eq!(embeds[2], embeds[1]);
    }
    for id in [&first_job, &second_job] {
        let receipt = status(&resumed, id);
        assert_eq!(receipt["lexical"], "ready");
        assert_eq!(receipt["semantic"], "pending");
        assert_eq!(receipt["state"], "accepted");
    }
    last.release.send(()).unwrap();
    for id in [&first_job, &second_job] {
        succeeded(&resumed, id);
    }
    let saved = points.saved.lock().unwrap();
    assert_eq!(saved.len(), 18);
    assert!(original.iter().all(|(id, payload)| &saved[id] == payload));
    drop(saved);
    resumed.stop_and_logs();
}

#[test]
#[ignore = "requires isolated Qdrant 1.21.0; set LUGGAGE_TEST_QDRANT_URL"]
fn stores_semantic_points_through_real_qdrant() {
    let embeddings = bind("127.0.0.1:0");
    let qdrant = std::env::var("LUGGAGE_TEST_QDRANT_URL").expect("isolated Qdrant required");
    let fixture = Fixture::with_peers(
        &format!("http://{}", embeddings.local_addr().unwrap()),
        &qdrant,
    );
    let (_ollama, _) = ollama(embeddings, None);
    let mut server = fixture.start();
    let id = submit(
        &server,
        "qdrant",
        &[("fixture", "Qdrant confirms this vector")],
    );
    succeeded(&server, &id);
    server.terminate();
    let (vault, _) = luggage_sqlite::SqliteStore::open(
        &fixture.vault,
        luggage_domain::VaultName::new("work".into()).unwrap(),
        luggage_ollama::model(),
    )
    .unwrap();
    let reply = reqwest::blocking::Client::builder()
        .no_proxy()
        .timeout(WAIT)
        .build()
        .unwrap()
        .post(format!(
            "{}/collections/luggage-{}/points/scroll",
            qdrant.trim_end_matches('/'),
            vault.vault_id()
        ))
        .json(&json!({"with_payload":true,"with_vector":false}))
        .send()
        .unwrap()
        .error_for_status()
        .unwrap()
        .json::<Value>()
        .unwrap();
    let points = reply["result"]["points"].as_array().unwrap();
    assert_eq!(points.len(), 1);
    assert_eq!(points[0]["payload"]["source_key"], "fixture");
    assert_eq!(points[0]["payload"].as_object().unwrap().len(), 5);
}
