use std::{
    io::Write,
    net::TcpListener,
    sync::mpsc,
    thread,
    time::{Duration, Instant},
};

use luggage_application::{EmbedError, Embedder};
use luggage_contracts::{
    embedder_contract,
    http::{serve_once, serve_raw_once},
};
use luggage_ollama::{Ollama, model};
use serde_json::{Value, json};

#[test]
fn query_skips_expired_calls_and_does_not_probe_one_refusal() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let adapter = Ollama::new(&format!("http://{}", listener.local_addr().unwrap())).unwrap();
    listener.set_nonblocking(true).unwrap();
    assert_eq!(
        adapter.embed_query("private", Instant::now()),
        Err(EmbedError::DeadlineElapsed)
    );
    assert_eq!(
        listener.accept().unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
    listener.set_nonblocking(false).unwrap();
    thread::scope(|scope| {
        let server = scope.spawn(|| {
            serve_once(&listener, |request| {
                assert_eq!(request.line.trim_end(), "GET /api/tags HTTP/1.1");
                (200, tags(model().digest()))
            });
            serve_once(&listener, |request| {
                let body: Value = serde_json::from_slice(&request.body).unwrap();
                assert_eq!(body["input"], json!(["private"]));
                assert_eq!(body["truncate"], false);
                (413, "".into())
            });
        });
        assert_eq!(
            adapter.embed_query("private", Instant::now() + Duration::from_secs(2)),
            Err(EmbedError::ContextLimit),
        );
        server.join().unwrap();
        assert_eq!(
            listener.accept().unwrap_err().kind(),
            std::io::ErrorKind::WouldBlock
        );
    });
}

#[test]
fn query_deadline_bounds_a_stalled_tags_response() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let adapter = Ollama::new(&format!("http://{}", listener.local_addr().unwrap())).unwrap();
    thread::scope(|scope| {
        let (release, stalled) = mpsc::channel::<()>();
        let server = scope.spawn(move || {
            serve_raw_once(&listener, |request, _socket| {
                assert_eq!(request.line.trim_end(), "GET /api/tags HTTP/1.1");
                assert!(matches!(
                    stalled.recv_timeout(Duration::from_secs(5)),
                    Err(mpsc::RecvTimeoutError::Disconnected)
                ));
            });
        });
        let start = Instant::now();
        let result = adapter.embed_query("private", start + Duration::from_millis(500));
        let elapsed = start.elapsed();
        drop(release);
        server.join().unwrap();
        assert_eq!(result, Err(EmbedError::Timeout));
        assert!(
            elapsed < Duration::from_millis(1500),
            "elapsed: {elapsed:?}"
        );
    });
}

#[test]
fn query_deadline_bounds_a_stalled_embed_response() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let adapter = Ollama::new(&format!("http://{}", listener.local_addr().unwrap())).unwrap();
    thread::scope(|scope| {
        let (release, stalled) = mpsc::channel::<()>();
        scope.spawn(move || {
            serve_once(&listener, |_| (200, tags(model().digest())));
            serve_raw_once(&listener, |request, _| {
                assert_eq!(request.line.trim_end(), "POST /api/embed HTTP/1.1");
                assert!(matches!(
                    stalled.recv_timeout(Duration::from_secs(2)),
                    Err(mpsc::RecvTimeoutError::Disconnected)
                ));
            });
        });
        let result = adapter.embed_query("private", Instant::now() + Duration::from_millis(500));
        drop(release);
        assert_eq!(result, Err(EmbedError::Timeout));
    });
}

fn tags(digest: &str) -> String {
    json!({"models": [{"name": model().name(), "digest": digest}]}).to_string()
}

#[test]
fn accepts_escaped_unrelated_tag_fields() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let adapter = Ollama::new(&format!("http://{}", listener.local_addr().unwrap())).unwrap();
    thread::scope(|scope| {
        scope.spawn(move || {
            serve_once(&listener, |_| (200, format!(
                r#"{{"models":[{{"name":"other\"\\\u006d","digest":"other\u0031"}},{{"name":"{}","digest":"{}"}}]}}"#,
                model().name(), model().digest()
            )));
            serve_once(&listener, |_| (200, json!({"embeddings":[vec![0.1; model().dimensions() as usize]]}).to_string()));
        });
        assert_eq!(adapter.embed(&["text"]).unwrap()[0][0], 0.1);
    });
}

#[test]
fn model_matches_adr_0032() {
    let model = model();
    assert_eq!(model.name(), "qwen3-embedding:4b");
    assert_eq!(
        model.digest(),
        "sha256:df5bd2e3c74cd8d069d21dc038f1b359fcdc9458fce1c99bd43c9eb1518ff907"
    );
    assert_eq!(model.dimensions(), 2560);
    assert_eq!(model.document_prefix(), "");
    assert_eq!(
        model.query_prefix(),
        "Instruct: Given a search query, retrieve relevant passages that answer the query\nQuery:"
    );
}

#[test]
fn maps_tag_reply_transport_errors() {
    for (reply, expected) in [
        (None, EmbedError::Timeout),
        (
            Some("HTTP/1.1 200 OK\r\nContent-Length: 1048577\r\n\r\n"),
            EmbedError::ReplyTooLarge,
        ),
        (
            Some("HTTP/1.1 200 OK\r\nContent-Length: 10\r\n\r\n{"),
            EmbedError::ReplyTruncated,
        ),
    ] {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let adapter = Ollama::new(&format!("http://{}", listener.local_addr().unwrap())).unwrap();
        thread::scope(|scope| {
            let (release, held) = mpsc::channel::<()>();
            scope.spawn(move || {
                serve_raw_once(&listener, |request, mut socket| {
                    assert_eq!(request.line.trim_end(), "GET /api/tags HTTP/1.1");
                    if let Some(reply) = reply {
                        socket.write_all(reply.as_bytes()).unwrap();
                    } else {
                        let _ = held.recv_timeout(Duration::from_secs(5));
                    }
                });
            });
            let result = adapter.embed(&["text"]);
            drop(release);
            assert_eq!(result, Err(expected));
        });
    }
}

#[test]
fn pinned_tokenizer_counts_complete_inputs() {
    // Measured independently with tokenizers 1.0.0 and the pinned tokenizer.json.
    let adapter = Ollama::new("http://127.0.0.1:1").unwrap();
    for (input, expected) in [
        ("Grüße aus Köln.".into(), 7),
        ("Gru\u{308}ße aus Ko\u{308}ln.".into(), 7),
        ("fn main() { println!(\"hello\"); }".into(), 10),
        ("🧳🏳️‍🌈👨🏽‍💻".into(), 13),
        ("a<|endoftext|>b".into(), 4),
        (" ".repeat(8192), 65),
    ] {
        assert_eq!(adapter.count_tokens(&input).unwrap(), expected);
    }
    assert_eq!(adapter.count_tokens(&" ".repeat(65536)).unwrap(), 513);
    assert_eq!(
        adapter.count_tokens(&" ".repeat(65537)),
        Err(EmbedError::Tokenizer)
    );
}

#[test]
fn stand_in_obeys_embedder_contract() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let adapter = Ollama::new(&format!("http://{}", listener.local_addr().unwrap())).unwrap();
    thread::scope(|scope| {
        scope.spawn(move || {
            for _ in 0..5 {
                serve_once(&listener, |_| (200, tags(model().digest())));
                serve_once(&listener, |request| {
                    let body: Value = serde_json::from_slice(&request.body).unwrap();
                    let vectors: Vec<_> = body["input"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(|input| {
                            let value = if input.as_str().unwrap().starts_with("Grüße") {
                                0.1
                            } else {
                                0.2
                            };
                            vec![value; model().dimensions() as usize]
                        })
                        .collect();
                    (200, json!({"embeddings":vectors}).to_string())
                });
            }
        });
        embedder_contract(&adapter, model().dimensions() as usize);
    });
}

#[test]
#[ignore = "requires isolated Ollama with the pinned qwen3-embedding:4b model"]
fn real_ollama_http() {
    let url = std::env::var("LUGGAGE_TEST_OLLAMA_URL").expect("isolated Ollama required");
    let adapter = Ollama::new(&url).unwrap();
    embedder_contract(&adapter, model().dimensions() as usize);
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
fn query_gets_a_turn_before_each_background_post_without_starving_fallback() {
    use std::net::TcpStream;

    fn reply(mut socket: TcpStream, body: &str) {
        write!(
            socket,
            "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        )
        .unwrap();
    }

    for held_stage in [Some(0), Some(1), Some(2), None] {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let adapter = Ollama::new(&format!("http://{}", listener.local_addr().unwrap())).unwrap();
        let valid_tags = tags(model().digest());
        let vector = vec![0.1; model().dimensions() as usize];
        let embedded = json!({"embeddings":[&vector]}).to_string();
        let batch = json!({"embeddings":[&vector, &vector]}).to_string();
        let normal_batch = held_stage == Some(0);
        let requests = [
            json!(["first", "second"]),
            json!(["test"]),
            json!(["first"]),
            json!(["second"]),
        ];
        thread::scope(|scope| {
            let adapter = &adapter;
            let indexing = scope.spawn(|| adapter.embed(&["first", "second"]));
            let (query_now, start_query) = mpsc::channel();
            let query = scope.spawn(move || {
                start_query.recv_timeout(Duration::from_secs(5)).unwrap();
                adapter.embed_query("query", Instant::now() + Duration::from_secs(15))
            });
            let mut held_query = None;
            for (stage, expected) in requests
                .into_iter()
                .take(if normal_batch { 1 } else { 4 })
                .enumerate()
            {
                if held_stage == Some(stage) || (stage == 0 && held_stage.is_none()) {
                    // Pause indexing's model check until the real query has entered the peer.
                    let index_tags = take_tags(&listener);
                    query_now.send(()).unwrap();
                    let query_tags = take_tags(&listener);
                    held_query = Some(if held_stage.is_some() {
                        query_tags
                    } else {
                        reply(query_tags, &valid_tags);
                        let mut socket = None;
                        serve_raw_once(&listener, |request, conn| {
                            let body: Value = serde_json::from_slice(&request.body).unwrap();
                            assert_eq!(body["input"], json!(["query"]));
                            socket = Some(conn);
                        });
                        socket.unwrap()
                    });
                    reply(index_tags, &valid_tags);
                } else {
                    reply(take_tags(&listener), &valid_tags);
                }

                let respond = |request: luggage_contracts::http::Request| {
                    let body: Value = serde_json::from_slice(&request.body).unwrap();
                    if body["input"] == json!(["query"]) {
                        (true, (200, embedded.clone()))
                    } else {
                        assert_eq!(body["input"], expected);
                        (
                            false,
                            if normal_batch {
                                (200, batch.clone())
                            } else if stage == 0 {
                                (413, String::new())
                            } else {
                                (200, embedded.clone())
                            },
                        )
                    }
                };
                if held_stage == Some(stage) {
                    let (arrived, arrival) = mpsc::channel();
                    let listener = &listener;
                    let respond = &respond;
                    thread::scope(|scope| {
                        let post = scope.spawn(move || {
                            let mut query_first = false;
                            serve_once(listener, |request| {
                                let (query, response) = respond(request);
                                query_first = query;
                                arrived.send(query).unwrap();
                                response
                            });
                            serve_once(listener, |request| {
                                let (query, response) = respond(request);
                                assert_ne!(query, query_first);
                                response
                            });
                        });
                        let early = arrival.recv_timeout(Duration::from_millis(150)).ok();
                        reply(held_query.take().unwrap(), &valid_tags);
                        post.join().unwrap();
                        assert!(
                            early.unwrap_or_else(|| arrival.recv().unwrap()),
                            "indexing POST at stage {stage} passed the held query"
                        );
                    });
                } else {
                    serve_once(&listener, |request| respond(request).1);
                }
            }
            assert_eq!(indexing.join().unwrap().unwrap().len(), 2);
            if let Some(socket) = held_query {
                reply(socket, &embedded);
            }
            query.join().unwrap().unwrap();
        });
    }

    fn take_tags(listener: &TcpListener) -> TcpStream {
        let mut connection = None;
        serve_raw_once(listener, |request, socket| {
            assert_eq!(request.line.trim_end(), "GET /api/tags HTTP/1.1");
            connection = Some(socket);
        });
        connection.unwrap()
    }
}

#[test]
fn successful_fallback_preserves_input_order_and_excludes_probe() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let adapter = Ollama::new(&format!("http://{}", listener.local_addr().unwrap())).unwrap();
    let dimensions = model().dimensions() as usize;
    thread::scope(|scope| {
        scope.spawn(move || {
            for (inputs, value) in [
                (json!(["first", "second"]), None),
                (json!(["test"]), Some(0.1_f32)),
                (json!(["first"]), Some(0.2)),
                (json!(["second"]), Some(0.3)),
            ] {
                serve_once(&listener, |request| {
                    assert_eq!(request.line.trim_end(), "GET /api/tags HTTP/1.1");
                    (200, tags(model().digest()))
                });
                serve_once(&listener, |request| {
                    assert_eq!(request.line.trim_end(), "POST /api/embed HTTP/1.1");
                    let body: Value = serde_json::from_slice(&request.body).unwrap();
                    assert_eq!(body["input"], inputs);
                    match value {
                        Some(value) => (
                            200,
                            json!({"embeddings": [vec![value; dimensions]]}).to_string(),
                        ),
                        None => (413, String::new()),
                    }
                });
            }
        });
        let vectors = adapter.embed(&["first", "second"]).unwrap();
        assert_eq!(vectors.len(), 2);
        for (vector, expected) in vectors.iter().zip([0.2, 0.3]) {
            assert!(
                vector
                    .iter()
                    .copied()
                    .eq(std::iter::repeat_n(expected, dimensions)),
                "expected {dimensions} components of {expected}; first is {:?}",
                vector.first()
            );
        }
    });
}

#[test]
fn distinguishes_refused_inputs_from_outages_and_overflow() {
    for (outcomes, expected) in [
        (vec![(503, "fail")], EmbedError::Http),
        (vec![(429, "fail")], EmbedError::Http),
        (vec![(500, "fail"), (500, "fail")], EmbedError::Http),
        (
            vec![(500, "fail"), (200, "ok"), (503, "fail")],
            EmbedError::Http,
        ),
        (
            vec![(500, "fail"), (200, "ok"), (500, "fail")],
            EmbedError::InputRefused,
        ),
        (
            vec![(400, "fail"), (200, "ok"), (200, "ok"), (400, "fail")],
            EmbedError::InputRefused,
        ),
        (
            vec![
                (400, "overflow"),
                (200, "ok"),
                (200, "ok"),
                (400, "overflow"),
            ],
            EmbedError::ContextLimit,
        ),
        (
            vec![(413, "fail"), (200, "ok"), (413, "fail")],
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
                        assert_eq!(input["model"], model().name());
                        assert_eq!(input["truncate"], false);
                        assert_eq!(input["options"]["num_ctx"], 32768);
                        if index == 0 {
                            assert_eq!(input["input"], json!(["good", "refused"]));
                        }
                        if index == 1 {
                            assert_eq!(input["input"], json!(["test"]));
                        }
                        if index == 2 {
                            assert_eq!(input["input"], json!(["good"]));
                        }
                        if index == 3 {
                            assert_eq!(input["input"], json!(["refused"]));
                        }
                        let reply = match (status, kind) {
                            (200, "ok") => {
                                json!({"embeddings":[vec![0.1; model().dimensions() as usize]]})
                                    .to_string()
                            }
                            (400, "overflow") => {
                                r#"{"error":"the input length exceeds the context \u006cength"}"#
                                    .into()
                            }
                            (400, _) => r#"{"error":"private text \"not for logs\""}"#.into(),
                            _ => "private text, not JSON".into(),
                        };
                        (status, reply)
                    });
                }
            });
            let error = Ollama::new(&url)
                .unwrap()
                .embed(&["good", "refused"])
                .unwrap_err();
            assert_eq!(error, expected);
            let safe = luggage_domain::DomainError::from(error).to_string();
            assert!(!safe.contains("private text") && !safe.contains("exceeds the context"));
        });
    }
}

#[test]
fn invalid_tags_and_vectors_stop_the_embed_protocol() {
    let overflow_value = format!(
        "{{\"embeddings\":[[1e40,{}]]}}",
        "0,".repeat(model().dimensions() as usize - 2) + "0"
    );
    let valid_tags = || ("GET /api/tags", 200, tags(model().digest()));
    let embed_reply = |body: &str| ("POST /api/embed", 200, body.to_owned());
    let bad_request = |body: &str| vec![valid_tags(), ("POST /api/embed", 400, body.to_owned())];
    let duplicate = json!({"models":[
        {"name":model().name(),"digest":model().digest()},
        {"name":model().name(),"digest":model().digest()}
    ]});
    for (script, expected) in [
        (
            vec![("GET /api/tags", 200, r#"{"models":[]}"#.into())],
            EmbedError::ModelMissing,
        ),
        (
            vec![("GET /api/tags", 200, duplicate.to_string())],
            EmbedError::ReplyInvalid,
        ),
        (
            vec![
                valid_tags(),
                ("POST /api/embed", 500, "private".into()),
                ("GET /api/tags", 200, tags(&"0".repeat(64))),
            ],
            EmbedError::ModelDigest,
        ),
        (bad_request("private"), EmbedError::ReplyInvalid),
        (bad_request(r#"["x"]"#), EmbedError::ReplyInvalid),
        (bad_request(r#"["x","y"]"#), EmbedError::ReplyInvalid),
        (
            vec![valid_tags(), embed_reply(r#"{"embeddings":[]}"#)],
            EmbedError::VectorCount,
        ),
        (
            vec![valid_tags(), embed_reply(r#"{"embeddings":[[1.0]]}"#)],
            EmbedError::VectorDimensions,
        ),
        (
            vec![valid_tags(), embed_reply(r#"{"embeddings":["#)],
            EmbedError::ReplyTruncated,
        ),
        (
            vec![valid_tags(), embed_reply(&overflow_value)],
            EmbedError::VectorNonFinite,
        ),
    ] {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        thread::scope(|scope| {
            let listener = &listener;
            let server = scope.spawn(move || {
                for (line, status, body) in script {
                    serve_once(listener, |request| {
                        assert_eq!(request.line.trim_end(), format!("{line} HTTP/1.1"));
                        (status, body)
                    });
                }
            });
            assert_eq!(
                Ollama::new(&url).unwrap().embed(&["text"]).unwrap_err(),
                expected
            );
            server.join().unwrap();
            assert_eq!(
                listener.accept().unwrap_err().kind(),
                std::io::ErrorKind::WouldBlock
            );
        });
    }
}
