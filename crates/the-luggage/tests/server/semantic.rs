use std::{
    collections::BTreeMap,
    fs,
    future::pending,
    net::{SocketAddr, TcpListener},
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

use super::support::{Fixture, Server, job};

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
    fn serve(address: SocketAddr, router: Router) -> Self {
        let listener = TcpListener::bind(address).unwrap();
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
                            result = axum::serve(listener, router) => result.unwrap(),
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

fn local_pair() -> (SocketAddr, SocketAddr) {
    let bind = || TcpListener::bind("127.0.0.1:0").unwrap();
    let (a, b) = (bind(), bind());
    (a.local_addr().unwrap(), b.local_addr().unwrap())
}

fn fixture_for(ollama: SocketAddr, qdrant: SocketAddr) -> Fixture {
    Fixture::with_peers(&format!("http://{ollama}"), &format!("http://{qdrant}"))
}

fn ollama(address: SocketAddr, stall: Option<mpsc::Sender<()>>) -> (Peer, Arc<AtomicUsize>) {
    let embeds = Arc::new(AtomicUsize::new(0));
    let router = Router::new()
        .route("/api/tags", get(|| async {
            let model = luggage_ollama::model();
            Json(json!({"models":[{"name":model.name(),"digest":model.digest()}]}))
        }))
        .route("/api/embed", post({
            let embeds = embeds.clone();
            move |Json(body): Json<Value>| async move {
                assert_eq!(body["truncate"], false);
                assert_eq!(body["options"]["num_ctx"], 32768);
                embeds.fetch_add(1, Relaxed);
                if let Some(stall) = stall {
                    stall.send(()).unwrap();
                    pending::<()>().await;
                }
                Json(json!({"embeddings":vec![vector(); body["input"].as_array().unwrap().len()]}))
            }
        }));
    (Peer::serve(address, router), embeds)
}

#[derive(Default)]
struct Points {
    saved: Mutex<BTreeMap<String, Value>>,
    upserts: AtomicUsize,
    gate: Option<(mpsc::Sender<usize>, Notify)>,
}

fn qdrant(address: SocketAddr, state: Arc<Points>) -> Peer {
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
                    let saved = state.saved.lock().unwrap();
                    Json(result(Value::Array(
                        body["ids"]
                            .as_array()
                            .unwrap()
                            .iter()
                            .filter(|id| saved.contains_key(id.as_str().unwrap()))
                            .map(|id| json!({"id":id}))
                            .collect(),
                    )))
                },
            )
            .put(
                |State(state): State<Arc<Points>>, Json(body): Json<Value>| async move {
                    let n = state.upserts.fetch_add(1, Relaxed);
                    if let Some((entered, release)) = &state.gate {
                        entered.send(n).unwrap();
                        release.notified().await;
                        if n == 0 {
                            return Json(result(json!({"status":"acknowledged"})));
                        }
                    }
                    let mut saved = state.saved.lock().unwrap();
                    for point in body["points"].as_array().unwrap() {
                        assert_eq!(point["vector"].as_array().unwrap().len(), 2560);
                        saved.insert(
                            point["id"].as_str().unwrap().to_owned(),
                            point["payload"].clone(),
                        );
                    }
                    Json(result(json!({"status":"completed"})))
                },
            ),
        )
        .with_state(state);
    Peer::serve(address, router)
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

fn assert_vector_absent(fixture: &Fixture) {
    let bytes = MARKER
        .into_iter()
        .flat_map(f32::to_le_bytes)
        .collect::<Vec<_>>();
    let json = serde_json::to_string(&MARKER).unwrap();
    let text = &json.as_bytes()[1..json.len() - 1];
    let check = |data: &[u8]| {
        assert!(!data.windows(bytes.len()).any(|window| window == bytes));
        assert!(!data.windows(text.len()).any(|window| window == text));
    };
    for path in [&fixture.vault, &fixture.vault.with_extension("sqlite-wal")] {
        check(&fs::read(path).unwrap());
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
                    | rusqlite::types::ValueRef::Blob(data) => check(data),
                    _ => (),
                }
            }
        }
    }
}

#[test]
fn held_acknowledged_and_completed_upserts_have_distinct_readiness() {
    let (embeddings, index) = local_pair();
    let (_ollama, _) = ollama(embeddings, None);
    let (enter, attempts) = mpsc::channel();
    let points = Arc::new(Points {
        gate: Some((enter, Notify::new())),
        ..Points::default()
    });
    let _qdrant = qdrant(index, points.clone());
    let fixture = fixture_for(embeddings, index);
    let mut server = fixture.start();
    let id = submit(
        &server,
        "held",
        &[("private-source", "private-content needle")],
    );
    let release = &points.gate.as_ref().unwrap().1;
    assert_eq!(attempts.recv_timeout(WAIT).unwrap(), 0);
    assert_eq!(status(&server, &id)["semantic"], "pending");
    assert_eq!(status(&server, &id)["state"], "accepted");
    assert_vector_absent(&fixture);
    release.notify_one();
    let failure = server.wait_for_cause("vector_acknowledged_only");
    assert_eq!(failure["code"], "vector_store_failed");
    assert_eq!(failure["operation"], "vector_upsert");
    assert_eq!(failure["effect"], "unknown");
    assert!(failure["revision_id_sha256"].is_string());
    assert_eq!(attempts.recv_timeout(WAIT).unwrap(), 1);
    let receipt = status(&server, &id);
    assert_eq!(receipt["lexical"], "ready");
    assert_eq!(receipt["semantic"], "pending");
    assert_eq!(receipt["state"], "accepted");
    release.notify_one();
    let ready = succeeded(&server, &id);
    let cli = job(server.address.port(), &id, true);
    assert!(cli.status.success(), "{cli:?}");
    assert_eq!(serde_json::from_slice::<Value>(&cli.stdout).unwrap(), ready);
    assert_vector_absent(&fixture);
    assert!(
        !server
            .stop_and_logs()
            .iter()
            .any(|line| line.contains("private-"))
    );
}

#[test]
fn outage_of_each_or_both_peers_does_not_block_lexical_and_recovers_live() {
    for (embedding_down, vector_down) in [(true, false), (false, true), (true, true)] {
        let (embeddings, index) = local_pair();
        let points = Arc::new(Points::default());
        let mut embed_peer = (!embedding_down).then(|| ollama(embeddings, None).0);
        let mut vector_peer = (!vector_down).then(|| qdrant(index, points.clone()));
        let fixture = fixture_for(embeddings, index);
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
            vector_peer = Some(qdrant(index, points.clone()));
        }
        if embedding_down {
            if vector_down {
                server.wait_for_cause("embedding_connect");
                assert_eq!(status(&server, &id)["semantic"], "pending");
            }
            embed_peer = Some(ollama(embeddings, None).0);
        }
        succeeded(&server, &id);
        assert_eq!(points.saved.lock().unwrap().len(), 2);
        server.terminate();
        drop((embed_peer, vector_peer));
    }
}

#[test]
fn sigkill_during_both_outages_recovers_after_restart() {
    let (embeddings, index) = local_pair();
    let fixture = fixture_for(embeddings, index);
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
    let _qdrant = qdrant(index, points.clone());
    resumed.wait_for_cause("embedding_connect");
    assert_eq!(status(&resumed, &id)["semantic"], "pending");
    let (_ollama, _) = ollama(embeddings, None);
    succeeded(&resumed, &id);
    resumed.terminate();
    assert_eq!(points.saved.lock().unwrap().len(), 2);
}

#[test]
fn two_stalled_semantic_calls_leave_extraction_search_and_shutdown_running() {
    for stall_embeddings in [true, false] {
        let (embeddings, index) = local_pair();
        let (enter, embeds) = mpsc::channel();
        let (_ollama, _) = ollama(embeddings, stall_embeddings.then_some(enter));
        let (enter, upserts) = mpsc::channel();
        let points = Arc::new(Points {
            gate: (!stall_embeddings).then_some((enter, Notify::new())),
            ..Points::default()
        });
        let _qdrant = qdrant(index, points.clone());
        let fixture = fixture_for(embeddings, index);
        let mut server = fixture.start();
        let old = submit(&server, "old", &[("a", "one"), ("b", "two")]);
        for _ in 0..2 {
            if stall_embeddings {
                embeds.recv_timeout(WAIT).unwrap();
            } else {
                upserts.recv_timeout(WAIT).unwrap();
            }
        }
        let next = submit(&server, "next", &[("c", "fresh needle"), ("d", "fourth")]);
        assert_eq!(server.ready(&next)["state"], "accepted");
        assert_lexical(&server, "needle", "fresh needle");
        assert_eq!(status(&server, &old)["semantic"], "pending");
        let start = Instant::now();
        server.terminate();
        assert!(start.elapsed() < Duration::from_millis(2500));
        assert!(points.saved.lock().unwrap().is_empty());
    }
}

#[test]
fn sigkill_after_confirmed_upsert_reuses_points_without_reembedding() {
    let (embeddings, index) = local_pair();
    let (_ollama, embeds) = ollama(embeddings, None);
    let points = Arc::new(Points::default());
    let _qdrant = qdrant(index, points.clone());
    let fixture = fixture_for(embeddings, index);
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
    server.child.kill().unwrap();
    assert!(!server.child.wait().unwrap().success());
    db.execute_batch("DROP TRIGGER reject_ready").unwrap();
    let mut resumed = fixture.start();
    succeeded(&resumed, &id);
    assert_eq!(*points.saved.lock().unwrap(), original);
    assert_eq!(points.upserts.load(Relaxed), 1);
    assert_eq!(embeds.load(Relaxed), 1);
    assert_vector_absent(&fixture);
    resumed.terminate();
}

#[test]
#[ignore = "requires isolated Qdrant 1.21.0; set LUGGAGE_TEST_QDRANT_URL"]
fn stores_semantic_points_through_real_qdrant() {
    let (embeddings, _) = local_pair();
    let (_ollama, _) = ollama(embeddings, None);
    let qdrant = std::env::var("LUGGAGE_TEST_QDRANT_URL").expect("isolated Qdrant required");
    let fixture = Fixture::with_peers(&format!("http://{embeddings}"), &qdrant);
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
