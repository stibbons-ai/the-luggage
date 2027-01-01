use std::{path::Path, process::Stdio};

use super::*;
use crate::paths::{LOCAL, cli, client_config, enable, local_tool, result as cli_result};

const SESSION: &str = concat!(
    "{\"type\":\"session\",\"version\":3,\"id\":\"local-example\"}\n",
    "{\"type\":\"message\",\"message\":{\"role\":\"user\",\"content\":\"synthetic session\"}}\n",
);

type OriginalParts = (Vec<u8>, Vec<u8>);

fn contents(db: &Connection) -> (u64, u64, Vec<OriginalParts>) {
    let rows = |table| {
        db.query_row(&format!("SELECT count(*) FROM {table}"), [], |row| {
            row.get::<_, u64>(0)
        })
        .unwrap()
    };
    let mut statement = db
        .prepare("SELECT head, original FROM originals ORDER BY revision_id")
        .unwrap();
    let originals = statement
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    (rows("jobs"), rows("workflow_status"), originals)
}

#[test]
fn cli_dry_run_and_successful_replay_do_not_confuse_acceptance_with_success() {
    let (fixture, embeddings, index) = local_pair();
    let (_ollama, _) = ollama(embeddings, None);
    let _qdrant = qdrant(index, Arc::new(Points::default()));
    let root = fixture.path().join("approved");
    fs::create_dir(&root).unwrap();
    fs::write(root.join("stable.MD"), "stable synthetic note").unwrap();
    fs::write(root.join("changed.md"), "earlier synthetic note").unwrap();
    fs::write(root.join("session.JSONL"), SESSION).unwrap();
    enable(&fixture, &root);
    let server = fixture.start();
    let path = client_config(&fixture, server.address, "local-token");
    let run = |target: &Path, flags: &[&str], code| {
        cli_result(&mut cli(&fixture, &path, target, flags), code)
    };
    let db = Connection::open(&fixture.vault).unwrap();
    let initial = contents(&db);
    assert_eq!(initial, (0, 0, Vec::new()));
    assert_eq!(
        run(&root, &["--dry-run"], 0),
        json!({
            "schema_version":1,"dry_run":true,"vault":"work","discovered":3,"excluded":0,"new":3,
            "modified":0,"unchanged":0,"refused":[]
        })
    );
    assert_eq!(contents(&db), initial);

    let first = run(&root, &[], 0);
    let replayed = run(&root, &[], 0);
    for batch in [&first, &replayed] {
        assert_eq!(batch["state"], "succeeded");
        let jobs = batch["jobs"].as_array().unwrap();
        assert_eq!(jobs.len(), 3);
        assert!(
            jobs.iter()
                .all(|job| job["receipt"]["state"] == "succeeded")
        );
        assert!(
            jobs.iter()
                .any(|job| job["receipt"]["sources"][0]["key"] == "omp:local-example")
        );
    }
    let one = &first["jobs"][0]["receipt"];
    let two = &replayed["jobs"][0]["receipt"];
    assert_ne!(one["job_id"], two["job_id"]);
    assert_eq!(one["sources"][0]["sha256"], two["sources"][0]["sha256"]);

    fs::write(root.join("changed.md"), "later synthetic note").unwrap();
    fs::write(root.join("new.markdown"), "new synthetic note").unwrap();
    fs::write(root.join("unsupported.jsonl"), "{\"type\":\"unknown\"}\n").unwrap();
    fs::write(root.join("private-incomplete.jsonl"), SESSION.trim_end()).unwrap();
    fs::write(root.join("noise.txt"), "not a source").unwrap();
    let before = contents(&db);
    let dry = run(&root, &["--dry-run"], 1);
    assert_eq!(dry["vault"], "work");
    assert_eq!(dry["discovered"], 7);
    assert_eq!(dry["excluded"], 2);
    assert_eq!(dry["new"], 1);
    assert_eq!(dry["modified"], 1);
    assert_eq!(dry["unchanged"], 2);
    assert_eq!(dry["refused"].as_array().unwrap().len(), 1);
    assert_eq!(
        dry["refused"][0]["error"]["cause"],
        "incomplete_session_record"
    );
    assert_eq!(contents(&db), before);

    let real = run(&root, &[], 1);
    assert_eq!(real["state"], "partially_succeeded");
    assert_eq!(real["discovered"], 7);
    assert_eq!(real["excluded"], 2);
    assert_eq!(real["jobs"].as_array().unwrap().len(), 4);
    assert_eq!(real["refused"].as_array().unwrap().len(), 1);
    assert_eq!(
        real["refused"][0]["error"]["cause"],
        dry["refused"][0]["error"]["cause"]
    );
    let empty = run(&root.join("noise.txt"), &[], 1);
    assert_eq!(empty["state"], "nothing_accepted");
    assert_eq!(empty["discovered"], 1);
    assert_eq!(empty["excluded"], 1);
    let usage = run::output(&mut cli(
        &fixture,
        &path,
        &root,
        &["--dry-run", "--no-wait"],
    ));
    assert_eq!(usage.status.code(), Some(2));
    assert!(usage.stdout.is_empty());

    let logs = server.stop_and_logs();
    let events = crate::support::foreground_failures(&logs).collect::<Vec<_>>();
    assert_eq!(
        events
            .iter()
            .map(|event| event["cause"].as_str().unwrap())
            .collect::<Vec<_>>(),
        [
            "incomplete_session_record",
            "unsupported_session_format",
            "incomplete_session_record",
            "unsupported_session_format"
        ]
    );
    // Exclusions don't print errors; check that each still has exactly one private attribution.
    let expected = [
        dry["refused"][0]["error"].clone(),
        real["refused"][0]["error"].clone(),
    ];
    let refusals = logs
        .iter()
        .filter(|line| !line.contains("unsupported_session_format"))
        .cloned()
        .collect::<Vec<_>>();
    crate::support::assert_attributed(&refusals, &expected);
    assert!(
        !logs
            .iter()
            .any(|line| line.contains("private-incomplete") || line.contains(LOCAL))
    );
}

fn observation_proxy(server: &Server) -> (Peer, std::net::SocketAddr, mpsc::Receiver<String>) {
    let listener = bind("127.0.0.1:0");
    let address = listener.local_addr().unwrap();
    let upstream = format!("http://{}/mcp", server.address);
    let (send, polls) = mpsc::channel();
    let http = reqwest::Client::builder().no_proxy().build().unwrap();
    let router = Router::new().route(
        "/mcp",
        post(move |Json(body): Json<Value>| async move {
            use axum::{http::StatusCode, response::IntoResponse};
            let observed = body["params"]["arguments"]["job_id"]
                .as_str()
                .map(str::to_owned);
            match http
                .post(&upstream)
                .bearer_auth(LOCAL)
                .header("accept", "application/json, text/event-stream")
                .header("content-type", "application/json")
                .body(body.to_string())
                .send()
                .await
            {
                Ok(response) => {
                    let code = response.status();
                    let data: Value =
                        serde_json::from_slice(&response.bytes().await.unwrap()).unwrap();
                    if let Some(id) = observed {
                        assert_eq!(data["result"]["structuredContent"]["state"], "accepted");
                        let _ = send.send(id);
                    }
                    (code, Json(data)).into_response()
                }
                Err(_) => StatusCode::BAD_GATEWAY.into_response(),
            }
        }),
    );
    (Peer::serve(listener, router), address, polls)
}

#[test]
fn observation_disconnect_does_not_cancel_and_an_unreachable_server_exits_three() {
    for kill_cli in [true, false] {
        let (fixture, embeddings, index) = local_pair();
        let (_ollama, _) = ollama(embeddings, None);
        let (send, writes) = mpsc::channel();
        let _qdrant = qdrant(
            index,
            Arc::new(Points {
                writes: Some(send),
                ..Points::default()
            }),
        );
        let root = fixture.path().join("approved");
        fs::create_dir(&root).unwrap();
        fs::write(root.join("note.md"), "persisted after disconnect").unwrap();
        enable(&fixture, &root);
        let mut server = fixture.start();
        let (proxy, address, polls) = observation_proxy(&server);
        let config = client_config(&fixture, address, "local-token");
        let mut child = run::spawn(
            cli(&fixture, &config, &root, &[])
                .stdout(Stdio::piped())
                .stderr(Stdio::piped()),
        );
        let id = polls.recv_timeout(WAIT).unwrap();
        let held = writes.recv_timeout(WAIT).unwrap();
        if kill_cli {
            child.kill().unwrap();
            assert!(!child.wait().unwrap().success());
            drop(proxy);
            held.release.send(()).unwrap();
            succeeded(&server, &id);
        } else {
            server.terminate();
            let exit = run::wait(&mut child, Duration::from_secs(37));
            let output = child.wait_with_output().unwrap();
            assert_eq!(exit.code(), Some(3), "{output:?}");
            let reply: Value = serde_json::from_slice(&output.stdout).unwrap();
            assert_eq!(reply["jobs"][0]["receipt"]["job_id"], id);
            assert_eq!(reply["state"], "accepted");
            assert_eq!(reply["error"]["code"], "transport_failed");
        }
    }
}

#[test]
fn failed_job_is_not_retried_or_reported_as_success() {
    let (fixture, embeddings, index) = local_pair();
    let (_ollama, _) = ollama(embeddings, None);
    let _qdrant = qdrant(index, Arc::new(Points::default()));
    let root = fixture.path().join("approved");
    fs::create_dir(&root).unwrap();
    let note = root.join("note.md");
    fs::write(&note, "synthetic failure").unwrap();
    enable(&fixture, &root);
    let server = fixture.start();
    let accepted = local_tool(&server, json!({"request_id":"seed","path":note}));
    succeeded(&server, accepted["job_id"].as_str().unwrap());
    let db = Connection::open(&fixture.vault).unwrap();
    // Supply a persisted failure from an earlier attempt, not a new workflow fault.
    assert_eq!(
        db.execute("UPDATE revisions SET semantic='failed'", [])
            .unwrap(),
        1
    );
    let config = client_config(&fixture, server.address, "local-token");
    let reply = cli_result(&mut cli(&fixture, &config, &root, &[]), 1);
    assert_eq!(reply["state"], "failed");
    assert_eq!(
        reply["jobs"][0]["receipt"]["sources"][0]["semantic"],
        "failed"
    );
}
