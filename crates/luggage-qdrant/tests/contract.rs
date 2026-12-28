use std::{net::TcpListener, sync::Barrier, thread, time::Duration};

use luggage_application::{
    Point, PointId, PointPayload, VaultId, VectorError, VectorReadError, VectorStore,
};
use luggage_contracts::{http::serve_once, vector_store_contract};
use luggage_domain::{ContentHash, SourceKey};
use luggage_local_http::{LocalHttp, Method};
use luggage_qdrant::Qdrant;
use serde_json::{Value, json};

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
                Ok(_) | Err(VectorReadError(VectorError::CollectionCreating))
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
    vector_store_contract(&store, 2, || {
        let reply = http
            .request(
                Method::POST,
                &format!("/collections/luggage-{vault}/points/count"),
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
    });
    let fresh = Qdrant::new(&url, VaultId::random(), 2).unwrap();
    let id = PointId::parse("00000000-0000-8000-8000-000000000001").unwrap();
    assert_eq!(fresh.missing(&[id]).unwrap(), [id]);
    assert_eq!(
        Qdrant::new(&url, vault, 3).unwrap().missing(&[]),
        Err(VectorError::CollectionMismatch.into())
    );
}

#[test]
fn rejects_unconfirmed_upserts_without_exposing_reply() {
    for (status, error) in [
        ("acknowledged", VectorError::Acknowledged),
        ("wait_timeout", VectorError::WaitTimeout),
        ("surprise", VectorError::ReplyInvalid),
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
                (200, json!({"status":"ok", "result":{"status":status}}).to_string())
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
