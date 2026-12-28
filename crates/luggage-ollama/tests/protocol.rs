use std::{net::TcpListener, thread};

use luggage_application::EmbedError;
use luggage_contracts::http::serve_once;
use luggage_ollama::{Ollama, model};
use serde_json::{Value, json};

fn tags(digest: &str) -> String {
    json!({"models": [{"name": model().name(), "digest": digest}]}).to_string()
}

#[test]
#[ignore = "requires isolated Ollama with the pinned qwen3-embedding:4b model"]
fn real_ollama_http() {
    let url = std::env::var("LUGGAGE_TEST_OLLAMA_URL").expect("isolated Ollama required");
    let adapter = Ollama::new(&url).unwrap();
    let vectors = adapter
        .embed(&["Grüße aus Köln", "An English sentence about luggage"])
        .unwrap();
    assert_eq!(vectors.len(), 2);
    assert!(
        vectors
            .iter()
            .all(|vector| vector.len() == 2560 && vector.iter().all(|value| value.is_finite()))
    );
    assert_ne!(vectors[0], vectors[1]);
    let too_large = " a".repeat(33_000);
    assert_eq!(
        adapter.embed(&[&too_large]).unwrap_err(),
        EmbedError::ContextLimit
    );
}

#[test]
fn refuses_wrong_digest_before_sending_input() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    thread::scope(|scope| {
        scope.spawn(move || {
            serve_once(&listener, |request| {
                assert_eq!(request.line.trim_end(), "GET /api/tags HTTP/1.1");
                (200, tags(&"0".repeat(64)))
            })
        });
        assert_eq!(
            Ollama::new(&url).unwrap().embed(&["private"]).unwrap_err(),
            EmbedError::ModelDigest
        );
    });
}

#[test]
fn distinguishes_refused_inputs_from_outages_and_overflow() {
    for (failure, outcomes, expected) in [
        (
            "cannot embed",
            vec![(500, "fail"), (500, "fail")],
            EmbedError::Http,
        ),
        (
            "cannot embed",
            vec![(400, "refused"), (200, "ok"), (200, "ok"), (400, "refused")],
            EmbedError::InputRefused,
        ),
        (
            "the input length exceeds the context length",
            vec![(400, "overflow"), (200, "ok")],
            EmbedError::ContextLimit,
        ),
    ] {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        thread::scope(|scope| {
            scope.spawn(move || {
                for (index, (status, kind)) in outcomes.into_iter().enumerate() {
                    serve_once(&listener, |request| {
                        assert_eq!(request.line.trim_end(), "GET /api/tags HTTP/1.1");
                        (200, tags(model().digest().strip_prefix("sha256:").unwrap()))
                    });
                    serve_once(&listener, |request| {
                        assert_eq!(request.line.trim_end(), "POST /api/embed HTTP/1.1");
                        let input: Value = serde_json::from_slice(&request.body).unwrap();
                        assert_eq!(input["truncate"], false);
                        assert_eq!(input["options"]["num_ctx"], 32768);
                        if index == 0 {
                            assert_eq!(input["input"], json!(["good", "refused"]));
                        }
                        if index == 2 {
                            assert_eq!(input["input"], json!(["good"]));
                        }
                        if index == 3 {
                            assert_eq!(input["input"], json!(["refused"]));
                        }
                        let reply = if kind == "ok" {
                            json!({"embeddings":[vec![0.1; model().dimensions() as usize]]})
                        } else {
                            json!({"error":failure})
                        };
                        (status, reply.to_string())
                    });
                }
            });
            assert_eq!(
                Ollama::new(&url)
                    .unwrap()
                    .embed(&["good", "refused"])
                    .unwrap_err(),
                expected
            );
        });
    }
}

#[test]
fn wrong_dimensions_and_truncated_json_stay_retryable() {
    for (reply, expected) in [
        ("{\"embeddings\":[[1.0]]}", EmbedError::VectorDimensions),
        ("{\"embeddings\":[", EmbedError::ReplyTruncated),
    ] {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        thread::scope(|scope| {
            scope.spawn(move || {
                serve_once(&listener, |_| (200, tags(model().digest())));
                serve_once(&listener, |_| (200, reply.into()));
            });
            assert_eq!(
                Ollama::new(&url).unwrap().embed(&["text"]).unwrap_err(),
                expected
            );
        });
    }
}
