use std::{
    io::Write,
    net::TcpListener,
    sync::{Barrier, mpsc},
    thread,
    time::{Duration, Instant},
};

use luggage_application::{
    IndexBatch, IndexCursor, Indexing, Point, PointId, PointPayload, VaultId, VectorError,
    VectorReadError, VectorSearch, VectorStore,
};
use luggage_contracts::{
    FakeEmbedder, FakeSemanticStore,
    http::{serve_once, serve_raw_once},
    model, vector_search_contract, vector_store_contract,
};
use luggage_domain::{ContentHash, DomainError, EffectStatus, RevisionId, SourceKey};
use luggage_local_http::{LocalHttp, Method};
use luggage_qdrant::Qdrant;
use serde_json::{Value, json};

#[test]
fn search_without_collection_never_writes_or_dials_after_deadline() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let adapter = Qdrant::new(
        &format!("http://{}", listener.local_addr().unwrap()),
        VaultId::random(),
        2,
    )
    .unwrap();
    let hashes = [ContentHash::new([2; 32])];
    let query = || VectorSearch {
        vector: &[1., 0.],
        revision_hashes: &hashes,
        source: None,
        exact: false,
        excluded_memories: &[],
        excluded_points: &[],
    };
    listener.set_nonblocking(true).unwrap();
    assert_eq!(
        adapter.search(query(), Instant::now()).unwrap_err(),
        VectorError::DeadlineElapsed
    );
    assert_eq!(
        listener.accept().unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
    listener.set_nonblocking(false).unwrap();
    thread::scope(|scope| {
        let server = scope.spawn(|| {
            serve_once(&listener, |request| {
                assert!(request.line.starts_with("GET /collections/luggage-"));
                (404, "".into())
            })
        });
        let error = adapter
            .search(query(), Instant::now() + Duration::from_secs(2))
            .unwrap_err();
        assert_eq!(error, VectorError::CollectionMissing);
        assert_eq!(error.search_failure().effect, EffectStatus::NotApplied);
        server.join().unwrap();
        assert_eq!(
            listener.accept().unwrap_err().kind(),
            std::io::ErrorKind::WouldBlock
        );
    });
}

#[test]
fn search_deadline_bounds_a_stalled_collection_response() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let vault = VaultId::random();
    let adapter = Qdrant::new(
        &format!("http://{}", listener.local_addr().unwrap()),
        vault,
        2,
    )
    .unwrap();
    let query = VectorSearch {
        vector: &[1., 0.],
        revision_hashes: &[ContentHash::new([2; 32])],
        source: None,
        exact: false,
        excluded_memories: &[],
        excluded_points: &[],
    };
    thread::scope(|scope| {
        let (release, stalled) = mpsc::channel::<()>();
        let server = scope.spawn(move || {
            serve_raw_once(&listener, |request, _socket| {
                assert_eq!(
                    request.line.trim_end(),
                    format!("GET /collections/luggage-{vault} HTTP/1.1")
                );
                assert!(matches!(
                    stalled.recv_timeout(Duration::from_secs(5)),
                    Err(mpsc::RecvTimeoutError::Disconnected)
                ));
            });
        });
        let start = Instant::now();
        let result = adapter.search(query, start + Duration::from_millis(500));
        let elapsed = start.elapsed();
        drop(release);
        server.join().unwrap();
        assert_eq!(result.unwrap_err(), VectorError::Timeout);
        assert!(
            elapsed < Duration::from_millis(1500),
            "elapsed: {elapsed:?}"
        );
    });
}

#[test]
fn search_deadline_bounds_a_stalled_query_response() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let vault = VaultId::random();
    let adapter = Qdrant::new(
        &format!("http://{}", listener.local_addr().unwrap()),
        vault,
        2,
    )
    .unwrap();
    thread::scope(|scope| {
        let (release, stalled) = mpsc::channel::<()>();
        scope.spawn(move || {
            collection_step(&listener, vault, "GET", 200);
            serve_raw_once(&listener, |request, _| {
                assert_eq!(
                    request.line.trim_end(),
                    format!("POST /collections/luggage-{vault}/points/query HTTP/1.1")
                );
                let body: Value = serde_json::from_slice(&request.body).unwrap();
                assert_eq!(body["params"]["exact"], true);
                assert!(matches!(
                    stalled.recv_timeout(Duration::from_secs(2)),
                    Err(mpsc::RecvTimeoutError::Disconnected)
                ));
            });
        });
        let result = adapter.search(
            VectorSearch {
                vector: &[1., 0.],
                revision_hashes: &[ContentHash::new([2; 32])],
                source: None,
                exact: true,
                excluded_memories: &[],
                excluded_points: &[],
            },
            Instant::now() + Duration::from_millis(500),
        );
        drop(release);
        assert_eq!(result.unwrap_err(), VectorError::Timeout);
    });
}

#[test]
#[ignore = "requires isolated Qdrant 1.21.0; set LUGGAGE_TEST_QDRANT_URL"]
fn real_qdrant_contract() {
    let url = std::env::var("LUGGAGE_TEST_QDRANT_URL").expect("isolated Qdrant required");
    let vault = VaultId::random();
    let store = Qdrant::new(&url, vault, 2).unwrap();
    let peer = Qdrant::new(&url, vault, 2).unwrap();
    let barrier = Barrier::new(2);
    let create = |store: &Qdrant| {
        barrier.wait();
        let result = store.missing(&[]);
        assert!(
            matches!(
                result,
                Ok(_)
                    | Err(VectorReadError {
                        error: VectorError::CollectionCreating,
                        effect: EffectStatus::NotApplied,
                    })
            ),
            "{result:?}"
        );
    };
    thread::scope(|scope| {
        scope.spawn(|| create(&peer));
        create(&store);
    });
    let _ = peer.missing(&[]).unwrap();
    let http = LocalHttp::new(&url).unwrap();
    let collection = format!("/collections/luggage-{vault}");
    vector_store_contract(
        &store,
        2,
        || {
            let reply = http
                .request(
                    Method::POST,
                    &format!("{collection}/points/count"),
                    None,
                    Some(br#"{"exact":true}"#.to_vec()),
                    Duration::from_secs(3),
                    4096,
                )
                .unwrap();
            assert_eq!(reply.status, 200);
            serde_json::from_slice::<Value>(&reply.body).unwrap()["result"]["count"]
                .as_u64()
                .unwrap() as usize
        },
        || {
            let reply = http
                .request(
                    Method::DELETE,
                    &collection,
                    None,
                    None,
                    Duration::from_secs(3),
                    4096,
                )
                .unwrap();
            assert_eq!(reply.status, 200);
        },
    );
    vector_search_contract(&Qdrant::new(&url, VaultId::random(), 2).unwrap());
    let hashes = [ContentHash::new([2; 32])];
    let request = |vector| VectorSearch {
        vector,
        revision_hashes: &hashes,
        source: None,
        exact: false,
        excluded_memories: &[],
        excluded_points: &[],
    };
    assert_eq!(
        Qdrant::new(&url, vault, 3)
            .unwrap()
            .search(
                request(&[0., 1., 0.]),
                Instant::now() + Duration::from_secs(3)
            )
            .unwrap_err(),
        VectorError::CollectionMismatch,
    );

    let fresh_vault = VaultId::random();
    let fresh = Qdrant::new(&url, fresh_vault, 2).unwrap();
    let id = PointId::parse("00000000-0000-8000-8000-000000000001").unwrap();
    assert_eq!(fresh.missing(&[id]).unwrap().ids, [id]);
    let raw = |method, path: &str, query, body: Value| {
        let reply = http
            .request(
                method,
                &format!("/collections/luggage-{fresh_vault}/points{path}"),
                query,
                Some(serde_json::to_vec(&body).unwrap()),
                Duration::from_secs(3),
                4096,
            )
            .unwrap();
        assert_eq!(reply.status, 200);
        serde_json::from_slice::<Value>(&reply.body).unwrap()
    };
    let written = raw(
        Method::PUT,
        "",
        Some("wait=false"),
        json!({"points":[{
            "id":id.to_string(), "vector":[1.0,0.0], "payload":{"source_key":"pending"}
        }]}),
    );
    assert_eq!(written["result"]["status"], "acknowledged");
    let deadline = Instant::now() + Duration::from_secs(3);
    while !fresh.missing(&[id]).unwrap().ids.is_empty() {
        assert!(
            Instant::now() < deadline,
            "acknowledged point did not become visible"
        );
        thread::sleep(Duration::from_millis(10));
    }
    let found = raw(
        Method::POST,
        "/query",
        None,
        json!({"query":[1.0,0.0],"limit":1}),
    );
    assert_eq!(found["result"]["points"][0]["id"], id.to_string());
    let wrong_dimensions = http
        .request(
            Method::POST,
            &format!("/collections/luggage-{fresh_vault}/points/query"),
            None,
            Some(br#"{"query":[1.0,0.0,0.0],"limit":1}"#.to_vec()),
            Duration::from_secs(3),
            4096,
        )
        .unwrap();
    assert_eq!(wrong_dimensions.status, 400);
    assert_eq!(
        Qdrant::new(&url, vault, 3).unwrap().missing(&[]),
        Err(VectorError::CollectionMismatch.into())
    );
}

#[test]
fn maps_upsert_reply_transport_errors_to_unknown_effect() {
    let point = Point {
        id: PointId::parse("00000000-0000-8000-8000-000000000001").unwrap(),
        payload: PointPayload {
            key: SourceKey::new("notes".into()).unwrap(),
            hash: ContentHash::new([0xab; 32]),
            position: 0,
            start: 0,
            end: 4,
        },
        vector: vec![1.0, 0.0],
    };
    for (reply, expected) in [
        (None, VectorError::Timeout),
        (
            Some("HTTP/1.1 200 OK\r\nContent-Length: 262145\r\n\r\n"),
            VectorError::ReplyTooLarge,
        ),
        (
            Some("HTTP/1.1 200 OK\r\nContent-Length: 10\r\n\r\n{"),
            VectorError::ReplyTruncated,
        ),
    ] {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let vault = VaultId::random();
        let adapter = Qdrant::new(
            &format!("http://{}", listener.local_addr().unwrap()),
            vault,
            2,
        )
        .unwrap();
        thread::scope(|scope| {
            let (release, held) = mpsc::channel::<()>();
            scope.spawn(move || {
                serve_raw_once(&listener, |request, mut socket| {
                    assert_eq!(
                        request.line.trim_end(),
                        format!(
                            "PUT /collections/luggage-{vault}/points?wait=true&timeout=2 HTTP/1.1"
                        )
                    );
                    if let Some(reply) = reply {
                        socket.write_all(reply.as_bytes()).unwrap();
                    } else {
                        let _ = held.recv_timeout(Duration::from_secs(5));
                    }
                });
            });
            let result = adapter.upsert(std::slice::from_ref(&point));
            drop(release);
            assert_eq!(result, Err(expected));
            assert_eq!(
                DomainError::from(result.unwrap_err()).effect,
                EffectStatus::Unknown
            );
        });
    }
}

#[test]
fn rejects_unconfirmed_upserts_without_exposing_reply() {
    for (http_status, status, error) in [
        (200, "acknowledged", VectorError::Acknowledged),
        (200, "wait_timeout", VectorError::WaitTimeout),
        (504, "private body", VectorError::WaitTimeout),
        (200, "surprise", VectorError::ReplyInvalid),
    ] {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let vault = VaultId::random();
        thread::scope(|scope| {
            scope.spawn(move || serve_once(&listener, |request| {
                assert_eq!(request.line.trim_end(), format!("PUT /collections/luggage-{vault}/points?wait=true&timeout=2 HTTP/1.1"));
                let request: Value = serde_json::from_slice(&request.body).unwrap();
                assert_eq!(request["points"][0]["payload"], json!({
                    "source_key":"notes", "revision_hash":"ab".repeat(32), "position":2, "start":10, "end":20,
                }));
                (http_status, json!({"status":"ok", "result":{"status":status}}).to_string())
            }));
            let store = Qdrant::new(&url, vault, 2).unwrap();
            let point = Point {
                id: PointId::parse("00000000-0000-8000-8000-000000000001").unwrap(),
                payload: PointPayload {
                    key: SourceKey::new("notes".into()).unwrap(),
                    hash: ContentHash::new([0xab; 32]),
                    position: 2,
                    start: 10,
                    end: 20,
                },
                vector: vec![1.0, 0.0],
            };
            assert_eq!(store.upsert(&[point]), Err(error));
        });
    }
}

#[test]
fn collection_absence_is_counted_once_even_when_creation_ack_is_lost() {
    const CONFIG: &str = r#"{"status":"ok","result":{"config":{"params":{"vectors":{"size":2,"distance":"Cosine"}}}}}"#;
    const EMPTY: &str = r#"{"status":"ok","result":[]}"#;
    for (case, script, first_result, final_losses) in [
        (
            "created",
            vec![
                ("GET", 404, ""),
                ("GET", 404, ""),
                ("PUT", 200, ""),
                ("GET", 200, CONFIG),
                ("POST", 200, EMPTY),
            ],
            Ok(1),
            1,
        ),
        (
            "lost creation reply",
            vec![("GET", 404, ""), ("GET", 404, ""), ("PUT", 0, "")],
            Err((VectorError::Transport, EffectStatus::Unknown)),
            1,
        ),
        (
            "creation HTTP failure",
            vec![("GET", 404, ""), ("GET", 404, ""), ("PUT", 500, "")],
            Err((VectorError::Http, EffectStatus::Unknown)),
            1,
        ),
        (
            "created but check failed",
            vec![
                ("GET", 404, ""),
                ("GET", 404, ""),
                ("PUT", 200, ""),
                ("GET", 500, ""),
            ],
            Err((VectorError::Http, EffectStatus::Applied)),
            1,
        ),
        (
            "created but point lookup failed",
            vec![
                ("GET", 404, ""),
                ("GET", 404, ""),
                ("PUT", 200, ""),
                ("GET", 200, CONFIG),
                ("POST", 500, ""),
            ],
            Err((VectorError::Http, EffectStatus::Applied)),
            1,
        ),
        (
            "another creator still creating",
            vec![
                ("GET", 404, ""),
                ("GET", 404, ""),
                ("PUT", 409, ""),
                ("GET", 404, ""),
            ],
            Err((VectorError::CollectionCreating, EffectStatus::NotApplied)),
            1,
        ),
        (
            "another creator finished",
            vec![("GET", 404, ""), ("GET", 200, CONFIG), ("POST", 200, EMPTY)],
            Ok(0),
            0,
        ),
        (
            "first check failed",
            vec![("GET", 500, "")],
            Err((VectorError::Http, EffectStatus::NotApplied)),
            0,
        ),
        (
            "point lookup on existing collection failed",
            vec![("GET", 200, CONFIG), ("POST", 500, "")],
            Err((VectorError::Http, EffectStatus::NotApplied)),
            0,
        ),
    ] {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let vault = VaultId::random();
        let store = Qdrant::new(
            &format!("http://{}", listener.local_addr().unwrap()),
            vault,
            2,
        )
        .unwrap();
        let id = PointId::parse("00000000-0000-8000-8000-000000000001").unwrap();
        thread::scope(|scope| {
            let server = scope.spawn(|| {
                for (method, status, body) in script.into_iter().chain([("GET", 200, CONFIG), ("POST", 200, EMPTY)]) {
                    serve_raw_once(&listener, |request, mut socket| {
                        let suffix = match method {
                            "PUT" => "?timeout=2",
                            "POST" => "/points",
                            _ => "",
                        };
                        assert_eq!(request.line.trim_end(), format!("{method} /collections/luggage-{vault}{suffix} HTTP/1.1"));
                        if status != 0 {
                            write!(socket, "HTTP/1.1 {status} test\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}", body.len()).unwrap();
                        }
                    });
                }
            });
            let first = store.missing(&[id]);
            let second = store.missing(&[id]).unwrap();
            assert_eq!(
                (second.ids, second.losses),
                (vec![id], final_losses),
                "{case}"
            );
            server.join().unwrap();
            match first_result {
                Ok(losses) => {
                    let first = first.unwrap();
                    assert_eq!((first.ids, first.losses), (vec![id], losses), "{case}");
                }
                Err((error, effect)) => {
                    let diagnostic = DomainError::from(first.unwrap_err());
                    assert_eq!(
                        diagnostic.cause,
                        DomainError::from(VectorReadError::from(error)).cause,
                        "{case}"
                    );
                    assert_eq!(diagnostic.effect, effect, "{case}");
                }
            }
        });
    }
}

const COLLECTION_CONFIG: &str =
    r#"{"status":"ok","result":{"config":{"params":{"vectors":{"size":2,"distance":"Cosine"}}}}}"#;
const EMPTY_LOOKUP: &str = r#"{"status":"ok","result":[]}"#;

fn collection_step(listener: &TcpListener, vault: VaultId, method: &str, status: u16) {
    serve_once(listener, |request| {
        let query = if method == "PUT" { "?timeout=2" } else { "" };
        assert_eq!(
            request.line.trim_end(),
            format!("{method} /collections/luggage-{vault}{query} HTTP/1.1")
        );
        let body = if (method, status) == ("GET", 200) {
            COLLECTION_CONFIG
        } else {
            ""
        };
        (status, body.into())
    });
}

fn recreate_collection(listener: &TcpListener, vault: VaultId) {
    for (method, status) in [("GET", 404), ("GET", 404), ("PUT", 200), ("GET", 200)] {
        collection_step(listener, vault, method, status);
    }
}

#[test]
fn replacement_during_final_qdrant_lookup_restarts_indexing() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let vault = VaultId::random();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let vectors = Qdrant::new(&url, vault, 2).unwrap();
    let store = FakeSemanticStore::default();
    let revision = RevisionId::new(1).unwrap();
    store.pending(revision, format!("{}tail", "x".repeat(3000)));
    let embed = FakeEmbedder::default();
    let indexing = Indexing::new(&store, &embed, &vectors, model());
    let (held, post_pending) = mpsc::channel();
    let (recreated, release_post) = mpsc::channel();

    thread::scope(|scope| {
        let server = scope.spawn(move || {
            let lookup = |body: &[u8]| {
                let request: Value = serde_json::from_slice(body).unwrap();
                let ids = request["ids"].as_array().unwrap();
                assert_eq!(ids.len(), 1);
                ids[0].as_str().unwrap().to_owned()
            };
            let post = |found: String| {
                let mut id = String::new();
                serve_once(&listener, |request| {
                    assert_eq!(request.line.trim_end(), format!("POST /collections/luggage-{vault}/points HTTP/1.1"));
                    id = lookup(&request.body);
                    (200, found)
                });
                id
            };
            let write = |id: &str, start| {
                serve_once(&listener, |request| {
                    assert_eq!(request.line.trim_end(), format!("PUT /collections/luggage-{vault}/points?wait=true&timeout=2 HTTP/1.1"));
                    let body: Value = serde_json::from_slice(&request.body).unwrap();
                    let points = body["points"].as_array().unwrap();
                    assert_eq!(points.len(), 1);
                    assert_eq!(points[0]["id"], id);
                    assert_eq!(points[0]["payload"]["start"], start);
                    (200, r#"{"status":"ok","result":{"status":"completed"}}"#.into())
                });
            };

            collection_step(&listener, vault, "GET", 200);
            let first = post(EMPTY_LOOKUP.into());
            write(&first, 0);

            collection_step(&listener, vault, "GET", 200);
            let mut last = String::new();
            serve_raw_once(&listener, |request, mut socket| {
                assert_eq!(request.line.trim_end(), format!("POST /collections/luggage-{vault}/points HTTP/1.1"));
                last = lookup(&request.body);
                assert_ne!(first, last);
                held.send(()).unwrap();
                recreate_collection(&listener, vault);
                release_post.recv_timeout(Duration::from_secs(3)).unwrap();
                write!(socket, "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{EMPTY_LOOKUP}", EMPTY_LOOKUP.len()).unwrap();
            });
            write(&last, 1502);
            collection_step(&listener, vault, "GET", 200);

            collection_step(&listener, vault, "GET", 200);
            assert_eq!(post(EMPTY_LOOKUP.into()), first);
            write(&first, 0);
            collection_step(&listener, vault, "GET", 200);
            assert_eq!(post(json!({"status":"ok","result":[{"id":last}]}).to_string()), last);
            collection_step(&listener, vault, "GET", 200);
        });
        let start = IndexCursor::default();
        let run = |cursor| indexing.index_batch(revision, cursor, |_| Ok(())).unwrap();
        let IndexBatch::More(last) = run(start) else {
            panic!("expected two batches");
        };
        let vectors = &vectors;
        let concurrent = scope.spawn(move || {
            post_pending.recv_timeout(Duration::from_secs(3)).unwrap();
            assert_eq!(vectors.missing(&[]).unwrap().losses, 1);
            recreated.send(()).unwrap();
        });
        let result = run(last);
        concurrent.join().unwrap();
        assert_eq!(result, IndexBatch::More(start));
        let IndexBatch::More(last) = run(start) else {
            panic!("expected two replay batches");
        };
        assert_eq!(run(last), IndexBatch::Done);
        server.join().unwrap();
    });
}

#[test]
fn known_limit_recreation_by_an_independent_qdrant_instance_is_not_observed() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let vault = VaultId::random();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let a = Qdrant::new(&url, vault, 2).unwrap();
    let b = Qdrant::new(&url, vault, 2).unwrap();
    thread::scope(|scope| {
        scope.spawn(|| {
            collection_step(&listener, vault, "GET", 200);
            recreate_collection(&listener, vault);
            collection_step(&listener, vault, "GET", 200);
        });
        let before = a.missing(&[]).unwrap();
        assert_eq!(before.losses, 0);
        assert_eq!(b.missing(&[]).unwrap().losses, 1);
        assert_eq!(a.missing(&[]).unwrap(), before);
    });
}

#[test]
fn rejects_incompatible_collections_and_invalid_lookups() {
    const ID: &str = "00000000-0000-8000-8000-000000000001";
    let config = |distance| {
        json!({"status":"ok","result":{"config":{"params":{"vectors":{"size":2,"distance":distance}}}}}).to_string()
    };
    let point = |id| json!({"id":id});
    let lookup = |result: Vec<Value>| json!({"status":"ok","result":result}).to_string();
    for (script, expected) in [
        (
            vec![("GET", 200, config("Dot"))],
            VectorError::CollectionMismatch,
        ),
        (
            vec![
                ("GET", 404, "".into()),
                ("GET", 404, "".into()),
                ("PUT", 409, "".into()),
                ("GET", 404, "".into()),
            ],
            VectorError::CollectionCreating,
        ),
        (
            vec![
                ("GET", 404, "".into()),
                ("GET", 404, "".into()),
                ("PUT", 409, "".into()),
                ("GET", 500, "".into()),
            ],
            VectorError::CollectionCreating,
        ),
        (
            vec![
                ("GET", 200, config("Cosine")),
                ("POST", 200, lookup(vec![point("bad-id")])),
            ],
            VectorError::ReplyInvalid,
        ),
        (
            vec![
                ("GET", 200, config("Cosine")),
                (
                    "POST",
                    200,
                    lookup(vec![point("00000000-0000-8000-8000-000000000002")]),
                ),
            ],
            VectorError::ReplyInvalid,
        ),
        (
            vec![
                ("GET", 200, config("Cosine")),
                ("POST", 200, lookup(vec![point(ID), point(ID)])),
            ],
            VectorError::ReplyInvalid,
        ),
        (
            vec![("GET", 200, config("Cosine")), ("POST", 504, "".into())],
            VectorError::Http,
        ),
        (
            vec![
                ("GET", 200, config("Cosine")),
                ("POST", 200, r#"{"status":"error","result":[]}"#.into()),
            ],
            VectorError::ReplyInvalid,
        ),
    ] {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let vault = VaultId::random();
        let peer = Qdrant::new(
            &format!("http://{}", listener.local_addr().unwrap()),
            vault,
            2,
        )
        .unwrap();
        thread::scope(|scope| {
            let listener = &listener;
            let server = scope.spawn(move || {
                for (method, status, body) in script {
                    serve_once(listener, |request| {
                        let suffix = match method {
                            "PUT" => "?timeout=2",
                            "POST" => "/points",
                            _ => "",
                        };
                        assert_eq!(
                            request.line.trim_end(),
                            format!("{method} /collections/luggage-{vault}{suffix} HTTP/1.1")
                        );
                        (status, body)
                    });
                }
            });
            assert_eq!(
                peer.missing(&[PointId::parse(ID).unwrap()]),
                Err(expected.into())
            );
            server.join().unwrap();
            assert_eq!(
                listener.accept().unwrap_err().kind(),
                std::io::ErrorKind::WouldBlock
            );
        });
    }
}
