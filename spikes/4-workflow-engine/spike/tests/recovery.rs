mod support;

use reqwest::StatusCode;
use rusqlite::types::ValueRef;
use std::{
    fs,
    io::{Read, Write},
    net::{TcpListener, TcpStream},
    path::Path,
    time::{Duration, Instant},
};
use support::*;

#[test]
fn exact_sets_request_replay_and_conflict() {
    for engine in ENGINES {
        let fake = Fake::new(Hold::None);
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("vault.db");
        let server = Server::start(&builds().base, &path, engine, fake.addr, fake.addr, &[]);
        for (job, ids) in [(1, vec![1]), (2, vec![4, 3, 2]), (3, vec![5, 6, 7, 8, 9])] {
            let input = submission(job, &ids);
            assert_eq!(server.accepted(&input), input.request);
            let mut reversed = ids.clone();
            reversed.reverse();
            assert_eq!(server.accepted(&submission(job, &reversed)), input.request);
            let mut changed = submission(job, &ids);
            changed.revisions[0].original.push('!');
            assert_eq!(server.send(&changed).status(), StatusCode::CONFLICT);
            assert_eq!(
                server.send(&submission(job, &[99])).status(),
                StatusCode::CONFLICT
            );
            let mut want = ids
                .into_iter()
                .map(|id| contract::RevisionId(id.try_into().unwrap()))
                .collect::<Vec<_>>();
            want.sort_unstable();
            let actual = eventually(WAIT, || {
                let s = server.status(job);
                s.complete().then_some(s)
            });
            assert_eq!(actual.indexed, want);
        }
        let all: Vec<_> = (1..=9).collect();
        assert_eq!(server.accepted(&submission(4, &all)).0.get(), 4);
        complete(&server, &path, &fake, 4, &all);
        assert_eq!(
            fake.state.writes.lock().unwrap().values().sum::<usize>(),
            27
        );
        if engine == "durare" {
            let conn = db(&path);
            eventually(WAIT, || {
                let mut stmt = conn
                    .prepare(
                        "SELECT workflow_uuid,status FROM workflow_status ORDER BY workflow_uuid",
                    )
                    .unwrap();
                let rows = stmt
                    .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))
                    .unwrap()
                    .collect::<rusqlite::Result<Vec<_>>>()
                    .unwrap();
                assert_eq!(
                    rows.iter().map(|(id, _)| id.clone()).collect::<Vec<_>>(),
                    all.iter()
                        .map(|id| format!("revision-{id}"))
                        .collect::<Vec<_>>()
                );
                rows.iter()
                    .all(|(_, status)| status == "SUCCESS")
                    .then_some(())
            });
        }
        server.terminate();
    }
}

#[test]
fn kill_at_each_commit_and_effect_then_rebuild() {
    let builds = builds();
    let boundaries = [
        "accept.before",
        "accept.after",
        "extract.before",
        "extract.after",
        "embed.0.before",
        "embed.0.after",
        "upsert.0.before",
        "upsert.0.after",
        "embed.1.before",
        "embed.1.after",
        "upsert.1.before",
        "upsert.1.after",
        "embed.2.before",
        "embed.2.after",
        "upsert.2.before",
        "upsert.2.after",
        "publish.before",
        "publish.after",
        "indexed.before",
        "indexed.after",
    ];
    for engine in ENGINES {
        let extra: &[&str] = if engine == "durare" {
            &[
                "enqueue.before",
                "enqueue.after",
                "terminal.before",
                "terminal.after",
            ]
        } else {
            &[]
        };
        for (case, marker) in boundaries
            .into_iter()
            .chain(extra.iter().copied())
            .enumerate()
        {
            eprintln!("{engine} SIGKILL {marker}");
            let ids: &[u32] = if marker.starts_with("embed") || marker.starts_with("upsert") {
                match case % 3 {
                    0 => &[1],
                    1 => &[3, 2, 1],
                    _ => &[1, 2, 3, 4, 5],
                }
            } else {
                &[1]
            };
            let input = submission(1, ids);
            let fake = Fake::new(Hold::None);
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("vault.db");
            let server = Server::start(
                &builds.base,
                &path,
                engine,
                fake.addr,
                fake.addr,
                &["--fault", marker],
            );
            let _request = if marker.starts_with("accept") || marker.starts_with("enqueue") {
                Some(server.send_unacknowledged(&input))
            } else {
                assert_eq!(server.accepted(&input), input.request);
                None
            };
            if marker == "terminal.after" {
                // The engine owns its terminal status commit; observe the committed row, not a workflow-body hook.
                eventually(WAIT, || {
                    (db(&path)
                        .query_row(
                            "SELECT count(*) FROM workflow_status WHERE status='SUCCESS'",
                            [],
                            |r| r.get::<_, u32>(0),
                        )
                        .unwrap()
                        == ids.len() as u32)
                        .then_some(())
                });
            } else {
                server.at(marker);
            }
            server.kill();
            assert_no_vectors(&path);
            let restarted =
                Server::start(&builds.rebuilt, &path, engine, fake.addr, fake.addr, &[]);
            if marker == "accept.before" {
                restarted.assert_missing(1);
                assert_eq!(restarted.accepted(&input), input.request);
            } else if engine == "durare" && matches!(marker, "accept.after" | "enqueue.before") {
                // Negative result: durable originals and jobs do not create Durare work.
                assert_gap(&restarted, &path);
                assert_eq!(restarted.accepted(&input), input.request);
            }
            let mut wanted = ids.to_vec();
            wanted.sort_unstable();
            complete(&restarted, &path, &fake, 1, &wanted);
            assert_no_vectors(&path);
            restarted.terminate();
        }
    }
}

fn assert_gap(server: &Server, path: &Path) {
    let status = server.status(1);
    assert_eq!(status.expected.len(), 1);
    assert!(status.indexed.is_empty());
    let count: u32 = db(path)
        .query_row("SELECT count(*) FROM workflow_status", [], |r| r.get(0))
        .unwrap();
    assert_eq!(
        count, 0,
        "Durare cannot recover a revision which was never queued"
    );
}

#[test]
fn durare_acceptance_can_partially_enqueue() {
    let fake = Fake::new(Hold::None);
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("vault.db");
    let b = builds();
    let server = Server::start(
        &b.base,
        &path,
        "durare",
        fake.addr,
        fake.addr,
        &["--fault", "enqueue.after"],
    );
    let input = submission(1, &[3, 2, 1]);
    let _request = server.send_unacknowledged(&input);
    server.at("enqueue.after");
    server.kill();
    let restarted = Server::start(&b.rebuilt, &path, "durare", fake.addr, fake.addr, &[]);
    let partial = eventually(WAIT, || {
        let s = restarted.status(1);
        (!s.indexed.is_empty()).then_some(s)
    });
    assert_eq!(
        partial,
        contract::Status {
            expected: submission(1, &[1, 2, 3])
                .revisions
                .into_iter()
                .map(|r| r.id)
                .collect(),
            lexical: vec![contract::RevisionId(3.try_into().unwrap())],
            indexed: vec![contract::RevisionId(3.try_into().unwrap())],
            failed: vec![]
        }
    );
    assert_eq!(
        db(&path)
            .query_row("SELECT count(*) FROM workflow_status", [], |r| r
                .get::<_, u32>(0))
            .unwrap(),
        1
    );
    assert_eq!(restarted.accepted(&input), input.request);
    complete(&restarted, &path, &fake, 1, &[1, 2, 3]);
}

#[test]
fn apply_upsert_lose_acknowledgement_then_recover() {
    for engine in ENGINES {
        let b = builds();
        let fake = Fake::new(Hold::UpsertFirst);
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("vault.db");
        let args = ["--deadline-ms", "6000"];
        let old = Server::start(&b.base, &path, engine, fake.addr, fake.addr, &args);
        old.accepted(&submission(1, &[1]));
        fake.applied(10);
        assert!(!old.status(1).complete());
        old.kill();
        assert_no_vectors(&path);
        fake.release();
        let new = Server::start(&b.rebuilt, &path, engine, fake.addr, fake.addr, &[]);
        complete(&new, &path, &fake, 1, &[1]);
        assert_eq!(
            *fake.state.writes.lock().unwrap(),
            [(10, 2), (11, 1), (12, 1)].into()
        );
    }
}

#[test]
fn upgrade_retains_or_visibly_rejects_unfinished_history() {
    let b = builds();
    for (engine, version, changes) in [
        ("pipeline", "pinned", true),
        ("durare", "default", false),
        ("durare", "pinned", true),
        ("durare", "unpatched", true),
    ] {
        let fake = Fake::new(Hold::None);
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("vault.db");
        let old = Server::start(
            &b.base,
            &path,
            engine,
            fake.addr,
            fake.addr,
            &["--version", version, "--fault", "embed.0.after"],
        );
        old.accepted(&submission(1, &[1]));
        old.at("embed.0.after");
        let version_before = old.version.clone();
        old.kill();
        assert_no_vectors(&path);
        let new = Server::start(
            if changes { &b.changed } else { &b.rebuilt },
            &path,
            engine,
            fake.addr,
            fake.addr,
            &["--version", version],
        );
        match (engine, version) {
            ("durare", "default") => {
                assert_ne!(version_before, new.version);
                new.accepted(&submission(2, &[2]));
                eventually(WAIT, || new.status(2).complete().then_some(()));
                let old_status = new.status(1);
                assert!(old_status.indexed.is_empty() && old_status.failed.is_empty());
                let state: (String, String) = db(&path).query_row("SELECT status,application_version FROM workflow_status WHERE workflow_uuid='revision-1'", [], |r| Ok((r.get(0)?, r.get(1)?))).unwrap();
                assert_eq!(state, ("PENDING".into(), version_before));
            }
            ("durare", "unpatched") => {
                assert_eq!(version_before, new.version);
                eventually(WAIT, || (!new.status(1).failed.is_empty()).then_some(()));
                let state: (String, String) = db(&path)
                    .query_row(
                        "SELECT status,error FROM workflow_status WHERE workflow_uuid='revision-1'",
                        [],
                        |r| Ok((r.get(0)?, r.get(1)?)),
                    )
                    .unwrap();
                assert_eq!(state.0, "ERROR");
                assert!(
                    state.1.contains("check-source-v2") && state.1.contains("extract"),
                    "{state:?}"
                );
                assert!(fake.state.points.lock().unwrap().is_empty());
            }
            _ => {
                complete(&new, &path, &fake, 1, &[1]);
                new.accepted(&submission(2, &[2]));
                new.at("changed.after");
                eventually(WAIT, || new.status(2).complete().then_some(()));
                if engine == "durare" {
                    let conn = db(&path);
                    for (id, count) in [(1, 0), (2, 1)] {
                        assert_eq!(conn.query_row("SELECT count(*) FROM operation_outputs WHERE workflow_uuid=? AND function_name='check-source-v2'", [format!("revision-{id}")], |r| r.get::<_, u32>(0)).unwrap(), count);
                    }
                } else {
                    let conn = db(&path);
                    for (id, version) in [(1, 1), (2, 2)] {
                        assert_eq!(
                            conn.query_row("SELECT version FROM revisions WHERE id=?", [id], |r| r
                                .get::<_, u32>(0))
                                .unwrap(),
                            version
                        );
                    }
                }
            }
        }
    }
}

#[test]
fn crash_at_retry_and_upgrade_checkpoints() {
    let b = builds();
    for engine in ENGINES {
        for marker in ["retry.before", "retry.after"] {
            let fake = Fake::new(Hold::None);
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("vault.db");
            let socket = TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = socket.local_addr().unwrap();
            drop(socket);
            let old = Server::start(
                &b.base,
                &path,
                engine,
                addr,
                fake.addr,
                &["--fault", marker],
            );
            old.accepted(&submission(1, &[1]));
            old.at(marker);
            old.kill();
            let new = Server::start(&b.rebuilt, &path, engine, fake.addr, fake.addr, &[]);
            complete(&new, &path, &fake, 1, &[1]);
        }
        let markers: &[&str] = if engine == "durare" {
            &[
                "patch.before",
                "patch.after",
                "changed.before",
                "changed.after",
            ]
        } else {
            &["changed.before", "changed.after"]
        };
        for marker in markers {
            let fake = Fake::new(Hold::None);
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("vault.db");
            let old = Server::start(
                &b.changed,
                &path,
                engine,
                fake.addr,
                fake.addr,
                &["--fault", marker],
            );
            old.accepted(&submission(1, &[1]));
            old.at(marker);
            old.kill();
            let new = Server::start(&b.changed, &path, engine, fake.addr, fake.addr, &[]);
            complete(&new, &path, &fake, 1, &[1]);
        }
    }
}

fn vector_encodings() -> Vec<Vec<u8>> {
    let mut encodings = Vec::new();
    for value in SENTINEL {
        let serialized: f64 = value.to_string().parse().unwrap();
        encodings.extend([
            serialized.to_le_bytes().to_vec(),
            serialized.to_be_bytes().to_vec(),
        ]);
        encodings.extend([
            value.to_le_bytes().to_vec(),
            value.to_be_bytes().to_vec(),
            f64::from(value).to_le_bytes().to_vec(),
            f64::from(value).to_be_bytes().to_vec(),
            value.to_string().into_bytes(),
            f64::from(value).to_string().into_bytes(),
        ]);
    }
    encodings
}

fn contains(bytes: &[u8], needle: &[u8]) -> bool {
    bytes.windows(needle.len()).any(|window| window == needle)
}

fn scan(path: &Path) -> Vec<(String, Vec<u8>)> {
    let mut sections = vec![("database".into(), fs::read(path).unwrap())];
    for suffix in ["-wal", "-journal"] {
        match fs::read(format!("{}{suffix}", path.display())) {
            Ok(bytes) => sections.push((suffix.into(), bytes)),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => (),
            Err(e) => panic!("{suffix}: {e}"),
        }
    }
    let conn = db(path);
    let mut stmt = conn
        .prepare("SELECT name FROM sqlite_schema WHERE type='table'")
        .unwrap();
    let tables = stmt
        .query_map([], |r| r.get::<_, String>(0))
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    for table in tables {
        let mut stmt = conn
            .prepare(&format!("SELECT * FROM \"{}\"", table.replace('"', "\"\"")))
            .unwrap();
        let n = stmt.column_count();
        let mut rows = stmt.query([]).unwrap();
        while let Some(row) = rows.next().unwrap() {
            for i in 0..n {
                let bytes = match row.get_ref(i).unwrap() {
                    ValueRef::Text(s) | ValueRef::Blob(s) => s.to_vec(),
                    ValueRef::Real(v) => v.to_be_bytes().to_vec(),
                    _ => continue,
                };
                sections.push((table.clone(), bytes));
            }
        }
    }
    sections
}

fn assert_no_vectors(path: &Path) {
    let encodings = vector_encodings();
    for (where_, bytes) in scan(path) {
        for needle in &encodings {
            assert!(
                !contains(&bytes, needle),
                "sentinel {needle:x?} persisted in {where_}"
            );
        }
    }
}

#[test]
fn vector_scanner_positive_control_covers_database_wal_and_rows() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("control.db");
    let conn = db(&path);
    conn.execute_batch("PRAGMA journal_mode=WAL; CREATE TABLE positive(v BLOB);")
        .unwrap();
    let needles = vector_encodings();
    for needle in &needles {
        conn.execute("INSERT INTO positive VALUES (?)", [needle])
            .unwrap();
    }
    let sections = scan(&path);
    for needle in &needles {
        assert!(
            sections
                .iter()
                .any(|(name, bytes)| name == "-wal" && contains(bytes, needle))
        );
        assert!(
            sections
                .iter()
                .any(|(name, bytes)| name == "positive" && contains(bytes, needle))
        );
    }
    conn.execute_batch("PRAGMA wal_checkpoint(TRUNCATE);")
        .unwrap();
    let sections = scan(&path);
    for needle in &needles {
        assert!(contains(&sections[0].1, needle));
    }
}

#[test]
fn refused_connections_outlast_retry_series_and_recover_without_restart() {
    for engine in ENGINES {
        let b = builds();
        let vector = Fake::new(Hold::None);
        let socket = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = socket.local_addr().unwrap();
        drop(socket);
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("vault.db");
        let server = Server::start(&b.base, &path, engine, addr, vector.addr, &[]);
        server.accepted(&submission(1, &[1]));
        for _ in 0..6 {
            server.at("retry.after");
        }
        let status = server.status(1);
        assert_eq!(status.lexical, status.expected);
        assert!(status.indexed.is_empty() && status.failed.is_empty());
        assert!(vector.state.points.lock().unwrap().is_empty());
        let _embed = Fake::start(TcpListener::bind(addr).unwrap(), Hold::None);
        complete(&server, &path, &vector, 1, &[1]);
    }
}

#[test]
fn overlap_search_status_submit_and_ingestion_while_embedder_stalls() {
    for engine in ENGINES {
        let fake = Fake::new(Hold::EmbedFirst);
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("vault.db");
        let s = Server::start(
            &builds().base,
            &path,
            engine,
            fake.addr,
            fake.addr,
            &["--deadline-ms", "6000"],
        );
        s.accepted(&submission(1, &[1]));
        fake.embedding();
        let start = Instant::now();
        assert_eq!(
            s.search(Duration::from_secs(2))
                .unwrap()
                .iter()
                .map(|m| m.id)
                .collect::<Vec<_>>(),
            [10, 11, 12]
        );
        let search = start.elapsed();
        let start = Instant::now();
        assert!(!s.status(1).complete());
        let status = start.elapsed();
        let start = Instant::now();
        s.accepted(&submission(2, &[2, 3, 4, 5]));
        eprintln!(
            "{engine} during stalled embedding: search {search:?}, status {status:?}, submit {:?}",
            start.elapsed()
        );
        eventually(Duration::from_secs(4), || {
            assert!(!s.search(Duration::from_secs(2)).unwrap().is_empty());
            s.status(2).complete().then_some(())
        });
        assert!(!s.status(1).complete());
        fake.release();
        s.accepted(&submission(3, &[1, 2, 3, 4, 5]));
        complete(&s, &path, &fake, 3, &[1, 2, 3, 4, 5]);
    }
}

#[test]
fn naive_synchronous_port_call_starves_single_thread_executor() {
    let fake = Fake::new(Hold::EmbedFirst);
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("vault.db");
    let server = Server::start(
        &builds().base,
        &path,
        "pipeline",
        fake.addr,
        fake.addr,
        &["--deadline-ms", "6000", "--naive", "true"],
    );
    server.accepted(&submission(1, &[1]));
    fake.embedding();
    let error = server.search(Duration::from_millis(250)).unwrap_err();
    assert!(error.is_timeout(), "{error}");
    fake.release();
    complete(&server, &path, &fake, 1, &[1]);
}

#[test]
fn sigterm_bounds_shutdown_with_outbound_and_partial_inbound_peers() {
    let b = builds();
    for engine in ENGINES {
        for held in [Hold::EmbedFirst, Hold::UpsertFirst] {
            let fake = Fake::new(held);
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("vault.db");
            let old = Server::start(
                &b.base,
                &path,
                engine,
                fake.addr,
                fake.addr,
                &["--deadline-ms", "30000"],
            );
            old.accepted(&submission(1, &[1]));
            match held {
                Hold::EmbedFirst => fake.embedding(),
                Hold::UpsertFirst => fake.applied(10),
                Hold::None => unreachable!(),
            }
            let mut half = TcpStream::connect_timeout(&old.address, WAIT).unwrap();
            half.set_read_timeout(Some(WAIT)).unwrap();
            half.set_write_timeout(Some(WAIT)).unwrap();
            // Confirm the connection is in the HTTP server before leaving the next request body incomplete.
            half.write_all(b"GET /status/1 HTTP/1.1\r\nHost: localhost\r\n\r\n")
                .unwrap();
            let mut response = [0; 1024];
            let n = half.read(&mut response).unwrap();
            assert!(response[..n].starts_with(b"HTTP/1.1 200"));
            half.write_all(b"POST /submit HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: 100\r\n\r\n{").unwrap();
            assert!(!old.status(1).complete());
            old.terminate();
            fake.release();
            let restarted = Server::start(&b.rebuilt, &path, engine, fake.addr, fake.addr, &[]);
            complete(&restarted, &path, &fake, 1, &[1]);
        }
    }
}

#[test]
fn qdrant_client_deadline_and_shutdown_with_tcp_blackhole() {
    let b = builds();
    for engine in ENGINES {
        let fake = Fake::new(Hold::None);
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("vault.db");
        for deadline in ["400", "30000"] {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            listener.set_nonblocking(true).unwrap();
            let url = format!("http://{}", listener.local_addr().unwrap());
            let s = Server::start(
                &b.base,
                &path,
                engine,
                fake.addr,
                fake.addr,
                &["--qdrant", &url, "--deadline-ms", deadline],
            );
            s.accepted(&submission(1, &[1]));
            let stream = eventually(WAIT, || match listener.accept() {
                Ok((stream, _)) => Some(stream),
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => None,
                Err(e) => panic!("{e}"),
            });
            assert!(!s.status(1).complete());
            assert_eq!(s.search(Duration::from_secs(2)).unwrap().len(), 3);
            if deadline == "400" {
                let start = Instant::now();
                s.at("peer.deadline");
                assert!(start.elapsed() < Duration::from_secs(2));
                eprintln!(
                    "{engine} real Qdrant deadline after TCP accept: {:?}",
                    start.elapsed()
                );
            }
            s.terminate();
            drop(stream);
        }
        let restarted = Server::start(&b.rebuilt, &path, engine, fake.addr, fake.addr, &[]);
        complete(&restarted, &path, &fake, 1, &[1]);
    }
}
