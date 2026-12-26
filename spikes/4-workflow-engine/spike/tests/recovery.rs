mod support;

use base64::{Engine as _, engine::general_purpose::STANDARD};
use reqwest::StatusCode;
use rusqlite::types::ValueRef;
use std::{
    fs,
    io::{ErrorKind, PipeWriter, Read, Write, pipe},
    net::{TcpListener, TcpStream},
    os::fd::AsRawFd,
    path::Path,
    time::{Duration, Instant},
};
use support::*;

fn start_fixture(dir: &Path, script: &str) -> Server {
    use std::os::unix::fs::PermissionsExt;

    let binary = dir.join("server");
    fs::write(&binary, script).unwrap();
    fs::set_permissions(&binary, fs::Permissions::from_mode(0o700)).unwrap();
    let unused = "127.0.0.1:9".parse().unwrap();
    Server::start(
        &binary,
        &dir.join("vault.db"),
        "pipeline",
        unused,
        unused,
        &[],
    )
}

#[test]
fn server_preserves_marker_order_across_readiness() {
    let dir = tempfile::tempdir().unwrap();
    let server = start_fixture(
        dir.path(),
        "#!/bin/sh\n\
         echo 'at startup.marker'\n\
         echo 'at startup.second'\n\
         echo 'ready 127.0.0.1:9876 version=fixture'\n\
         echo 'at startup.third'\n\
         exec /bin/sleep 30\n",
    );
    server.at("startup.marker");
    server.at("startup.second");
    server.at("startup.third");
}

#[test]
#[should_panic(expected = "server did not print 'ready': Disconnected")]
fn server_reports_exit_before_readiness() {
    let dir = tempfile::tempdir().unwrap();
    start_fixture(dir.path(), "#!/bin/sh\nexit 1\n");
}

#[test]
fn exact_sets_request_replay_and_conflict() {
    for engine in ENGINES {
        let fake = Fake::new(Hold::None);
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("vault.db");
        let server = Server::start(
            &builds().base,
            &path,
            engine,
            fake.addr,
            fake.addr,
            &["--deadline-ms", "6000"],
        );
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
        assert_eq!(job_ids(&path), [1, 2, 3, 4]);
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
                "parent.before",
                "parent.after",
                "child.0.before",
                "child.0.after",
                "child.1.before",
                "child.1.after",
                "child.2.before",
                "child.2.after",
                "child.3.before",
                "child.3.after",
                "child.4.before",
                "child.4.after",
                "publication-start.before",
                "publication-start.after",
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
            let ids: &[u32] = if marker.starts_with("child") {
                if case % 2 == 0 {
                    &[1, 2, 3, 4, 5]
                } else {
                    &[5, 4, 3, 2, 1]
                }
            } else if marker.starts_with("embed") || marker.starts_with("upsert") {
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
            let child_holds_writer =
                engine == "durare" && matches!(marker, "extract.before" | "indexed.before");
            let _request = if ["accept", "parent", "child"]
                .iter()
                .any(|prefix| marker.starts_with(prefix))
                || child_holds_writer
            {
                Some(server.send_unacknowledged(&input))
            } else {
                assert_eq!(server.accepted(&input), input.request);
                None
            };
            if marker == "terminal.after" {
                successful_workflows(&path, &[1], ids);
            } else {
                server.at(marker);
            }
            if child_holds_writer {
                // A held child transaction may block the job's terminal write, not custody.
                assert_eq!(job_ids(&path), [1]);
            }
            server.kill();
            assert_no_vectors(&path);
            let restarted =
                Server::start(&builds.rebuilt, &path, engine, fake.addr, fake.addr, &[]);
            if marker == "parent.before" || engine == "pipeline" && marker == "accept.before" {
                restarted.assert_missing(1);
                assert!(job_ids(&path).is_empty());
                if engine == "durare" {
                    assert!(workflow_states(&path).is_empty());
                }
                assert_eq!(restarted.accepted(&input), input.request);
            }
            assert_eq!(
                eventually(WAIT, || {
                    let jobs = job_ids(&path);
                    (!jobs.is_empty()).then_some(jobs)
                }),
                [1]
            );
            let mut wanted = ids.to_vec();
            wanted.sort_unstable();
            complete(&restarted, &path, &fake, 1, &wanted);
            assert_no_vectors(&path);
            restarted.terminate();
        }
    }
}

#[test]
fn durare_recovers_partial_fanout_without_client() {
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
        &["--fault", "child.0.after"],
    );
    let input = submission(1, &[3, 2, 1]);
    let _request = server.send_unacknowledged(&input);
    server.at("child.0.after");
    server.kill();
    let restarted = Server::start(&b.rebuilt, &path, "durare", fake.addr, fake.addr, &[]);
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
        let new = Server::start(&b.rebuilt, &path, engine, fake.addr, fake.addr, &args);
        complete(&new, &path, &fake, 1, &[1]);
        assert_no_vectors(&path);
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
        let marker = if version == "unpatched" {
            "extract.after"
        } else {
            "embed.0.after"
        };
        let fake = Fake::new(Hold::None);
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("vault.db");
        let old = Server::start(
            &b.base,
            &path,
            engine,
            fake.addr,
            fake.addr,
            &["--version", version, "--fault", marker],
        );
        old.accepted(&submission(1, &[1]));
        old.at(marker);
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
                let state: (String, String) = db(&path).query_row("SELECT status,application_version FROM workflow_status WHERE workflow_uuid='publish-1-00000000000000000000'", [], |r| Ok((r.get(0)?, r.get(1)?))).unwrap();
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
fn durare_recovers_parent_and_revision_past_default_cap() {
    for (marker, workflow, ids) in [
        ("child.0.before", "job-1", &[1, 2][..]),
        ("extract.before", "revision-1", &[1][..]),
        ("publish.before", "publish-1-00000000000000000000", &[1][..]),
    ] {
        let peers = Fake::new(Hold::None);
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("vault.db");
        let b = builds();
        let old = Server::start(
            &b.base,
            &path,
            "durare",
            peers.addr,
            peers.addr,
            &["--fault", marker],
        );
        let _request = old.send_unacknowledged(&submission(1, ids));
        old.at(marker);
        old.kill();
        assert_eq!(db(&path).execute(
            "UPDATE workflow_status SET recovery_attempts=101 WHERE workflow_uuid=? AND status='PENDING'",
            [workflow],
        ).unwrap(), 1);
        let new = Server::start(&b.rebuilt, &path, "durare", peers.addr, peers.addr, &[]);
        complete(&new, &path, &peers, 1, ids);
    }
}

#[test]
fn durare_terminal_job_fails_only_unscheduled_revisions() {
    let peers = Fake::new(Hold::None);
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("vault.db");
    let b = builds();
    let server = Server::start(&b.base, &path, "durare", peers.addr, peers.addr, &[]);
    server.accepted(&submission(1, &[1]));
    complete(&server, &path, &peers, 1, &[1]);
    server.terminate();
    let old = Server::start(
        &b.base,
        &path,
        "durare",
        peers.addr,
        peers.addr,
        &["--fault", "child.0.before"],
    );
    let input = submission(2, &[1, 2]);
    let _request = old.send_unacknowledged(&input);
    old.at("child.0.before");
    old.kill();
    assert_eq!(db(&path).execute(
        "UPDATE workflow_status SET status='ERROR' WHERE workflow_uuid='job-2' AND status='PENDING'",
        [],
    ).unwrap(), 1);
    let new = Server::start(&b.rebuilt, &path, "durare", peers.addr, peers.addr, &[]);
    let status = new.status(2);
    let ids = input
        .revisions
        .into_iter()
        .map(|r| r.id)
        .collect::<Vec<_>>();
    assert_eq!(status.expected, ids);
    assert_eq!(status.indexed, ids[..1]);
    assert_eq!(status.lexical, ids[..1]);
    assert_eq!(status.failed, ids[1..]);
    assert!(!status.complete());
}

#[test]
fn durare_upgrades_unfinished_parent_and_child() {
    let b = builds();
    for marker in ["child.0.after", "embed.0.after"] {
        let fake = Fake::new(Hold::None);
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("vault.db");
        let old = Server::start(
            &b.base,
            &path,
            "durare",
            fake.addr,
            fake.addr,
            &["--fault", marker],
        );
        let input = submission(1, &[5, 4, 3, 2, 1]);
        let _request = old.send_unacknowledged(&input);
        old.at(marker);
        if marker == "embed.0.after" {
            eventually(WAIT, || {
                let rows = workflow_states(&path);
                let embeds = fake.state.embeds.lock().unwrap();
                // Either publication worker can reach the hold first.
                let paused = input.revisions.iter().any(|r| {
                    let first_line = r.original.lines().next().unwrap();
                    embeds.iter().any(|text| text == first_line)
                        && rows
                            .get(&format!("publish-{}-00000000000000000000", r.id.0))
                            .map(String::as_str)
                            == Some("PENDING")
                });
                (rows.get("job-1").map(String::as_str) == Some("SUCCESS") && paused).then_some(())
            });
        } else {
            assert_eq!(workflow_states(&path)["job-1"], "PENDING");
        }
        old.kill();
        let new = Server::start(&b.changed, &path, "durare", fake.addr, fake.addr, &[]);
        complete(&new, &path, &fake, 1, &[1, 2, 3, 4, 5]);
        assert_no_vectors(&path);
    }
}

#[test]
fn incompatible_replay_after_indexing_is_not_complete() {
    let b = builds();
    let fake = Fake::new(Hold::None);
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("vault.db");
    let old = Server::start(
        &b.base,
        &path,
        "durare",
        fake.addr,
        fake.addr,
        &["--fault", "terminal.before"],
    );
    old.accepted(&submission(1, &[1]));
    old.at("terminal.before");
    assert_eq!(
        workflow_states(&path)["publish-1-00000000000000000000"],
        "PENDING"
    );
    let pending = old.status(1);
    assert!(pending.indexed.is_empty(), "{pending:?}");
    assert!(!pending.complete(), "{pending:?}");
    old.kill();
    let new = Server::start(
        &b.changed,
        &path,
        "durare",
        fake.addr,
        fake.addr,
        &["--version", "unpatched"],
    );
    let state = eventually(WAIT, || {
        let status = new.status(1);
        (!status.failed.is_empty()).then_some(status)
    });
    assert_eq!(state.failed, state.expected);
    assert!(!state.complete(), "{state:?}");
    assert!(state.indexed.is_empty(), "{state:?}");
}

fn first_embedding_request(listener: &TcpListener) -> TcpStream {
    listener.set_nonblocking(true).unwrap();
    let mut connection = eventually(WAIT, || match listener.accept() {
        Ok((socket, _)) => Some(socket),
        Err(e) if e.kind() == ErrorKind::WouldBlock => None,
        Err(e) => panic!("{e}"),
    });
    connection.set_nonblocking(false).unwrap();
    connection.set_read_timeout(Some(WAIT)).unwrap();
    let mut request = Vec::new();
    while !request.ends_with(b"1 verbatim first") {
        let mut byte = [0];
        connection.read_exact(&mut byte).unwrap();
        request.push(byte[0]);
    }
    connection
}

fn interrupt_embedding(mut connection: TcpStream, reply: &str) {
    write!(
        connection,
        "HTTP/1.1 200 OK\r\nConnection: close\r\n{reply}"
    )
    .unwrap();
}

#[test]
fn truncated_embeddings_recover_without_restart() {
    for engine in ENGINES {
        for (name, reply) in [
            ("length", "Content-Length: 13\r\n\r\n[0.31"),
            ("chunked", "Transfer-Encoding: chunked\r\n\r\nD\r\n[0.31"),
            ("close-delimited", "\r\n[0.31"),
            ("intact-length", "Content-Length: 4\r\n\r\n[0.1"),
        ] {
            let peers = Fake::new(Hold::None);
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("vault.db");
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let s = Server::start(
                Path::new(env!("CARGO_BIN_EXE_spike")),
                &path,
                engine,
                listener.local_addr().unwrap(),
                peers.addr,
                &["--deadline-ms", "6000"],
            );
            s.accepted(&submission(1, &[1]));
            interrupt_embedding(first_embedding_request(&listener), reply);
            let recovered = Fake::start(listener, Hold::None);
            let status = eventually(WAIT, || {
                let status = s.status(1);
                assert!(status.failed.is_empty(), "{engine}/{name}: {status:?}");
                status.complete().then_some(status)
            });
            assert_eq!(status.indexed, status.expected, "{engine}/{name}");
            assert_eq!(recovered.state.embeds.lock().unwrap().len(), 3);
            complete(&s, &path, &peers, 1, &[1]);
        }
    }
}

fn set_nonblocking(pipe: &impl AsRawFd, enabled: bool) {
    let fd = pipe.as_raw_fd();
    // Both fcntl operations use an owned, live pipe descriptor.
    let flags = unsafe { libc::fcntl(fd, libc::F_GETFL) };
    assert_ne!(flags, -1, "{}", std::io::Error::last_os_error());
    let flags = (flags & !libc::O_NONBLOCK) | if enabled { libc::O_NONBLOCK } else { 0 };
    assert_eq!(
        unsafe { libc::fcntl(fd, libc::F_SETFL, flags) },
        0,
        "{}",
        std::io::Error::last_os_error()
    );
}

fn fill_pipe(mut writer: &PipeWriter, blocking: bool) {
    set_nonblocking(writer, true);
    for bytes in [&[0; 4096][..], &[0][..]] {
        loop {
            match writer.write(bytes) {
                Ok(n) => assert_ne!(n, 0),
                Err(e) if e.kind() == ErrorKind::WouldBlock => break,
                Err(e) => panic!("{e}"),
            }
        }
    }
    set_nonblocking(writer, !blocking);
}

#[derive(Clone, Copy, Debug)]
enum PipeFault {
    FullNonblocking,
    Closed,
    FullBlocking,
}

#[test]
fn publication_retry_completes_despite_stdout_fault() {
    retry_with_faulted_stdout(false);
}

#[test]
fn unfinished_publication_resumes_after_stdout_fault() {
    retry_with_faulted_stdout(true);
}

fn retry_with_faulted_stdout(unfinished: bool) {
    let binary = Path::new(env!("CARGO_BIN_EXE_spike"));
    for engine in ["durare", "pipeline"] {
        for fault in [
            PipeFault::FullNonblocking,
            PipeFault::Closed,
            PipeFault::FullBlocking,
        ] {
            let peers = Fake::new(Hold::None);
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("vault.db");
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let embed = listener.local_addr().unwrap();
            let (reader, writer) = pipe().unwrap();
            set_nonblocking(&reader, true);
            let child = Server::command(
                binary,
                &path,
                engine,
                embed,
                peers.addr,
                &["--deadline-ms", "6000"],
            )
            .stdout(writer.try_clone().unwrap())
            .spawn()
            .unwrap();
            let s = Server::wait_until_ready_without_draining_stdout(child, &reader, engine);
            s.accepted(&submission(1, &[1]));
            let first = first_embedding_request(&listener);
            let _undrained = match fault {
                PipeFault::Closed => {
                    drop(reader);
                    None
                }
                PipeFault::FullNonblocking | PipeFault::FullBlocking => {
                    fill_pipe(&writer, matches!(fault, PipeFault::FullBlocking));
                    Some(reader)
                }
            };
            let truncate =
                |request| interrupt_embedding(request, "Content-Length: 13\r\n\r\n[0.31");
            truncate(first);
            if unfinished {
                truncate(first_embedding_request(&listener));
                let stalled = first_embedding_request(&listener);
                let status = s.status(1);
                assert_eq!(status.lexical, status.expected, "{engine}/{fault:?}");
                assert!(
                    status.failed.is_empty() && status.indexed.is_empty(),
                    "{status:?}"
                );
                s.terminate();
                drop(stalled);
            } else {
                let recovered = Fake::start(listener, Hold::None);
                complete(&s, &path, &peers, 1, &[1]);
                s.terminate();
                drop(recovered);
            }
            let restarted = Server::start(binary, &path, engine, peers.addr, peers.addr, &[]);
            complete(&restarted, &path, &peers, 1, &[1]);
        }
    }
}

#[test]
fn publication_retry_completes_despite_blocked_stderr() {
    let binary = Path::new(env!("CARGO_BIN_EXE_spike"));
    for engine in ENGINES {
        let peers = Fake::new(Hold::None);
        peers.publication_reply(StatusCode::SERVICE_UNAVAILABLE);
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("vault.db");
        let (_undrained, writer) = pipe().unwrap();
        fill_pipe(&writer, true);
        let child = Server::command(binary, &path, engine, peers.addr, peers.addr, &[])
            .stderr(writer)
            .spawn()
            .unwrap();
        let s = Server::wait_until_ready(child, engine, WAIT);
        s.accepted(&submission(1, &[1]));
        eventually(WAIT, || {
            let embeds = peers.state.embeds.lock().unwrap();
            (embeds
                .iter()
                .filter(|text| *text == "1 verbatim first")
                .count()
                >= 2)
                .then_some(())
        });
        peers.publication_reply(StatusCode::NO_CONTENT);
        complete(&s, &path, &peers, 1, &[1]);
        s.terminate();
    }
}

#[test]
fn records_terminal_outcomes_with_closed_stderr() {
    let binary = Path::new(env!("CARGO_BIN_EXE_spike"));
    let engine = "durare";
    for fault in ["peer", "sqlite"] {
        let peers = Fake::new(Hold::None);
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("vault.db");
        let s = Server::start(
            binary,
            &path,
            engine,
            peers.addr,
            peers.addr,
            &["--fault", "embed.0.before"],
        );
        s.accepted(&submission(1, &[1]));
        s.at("embed.0.before");
        s.kill();
        if fault == "peer" {
            peers.publication_reply(StatusCode::BAD_REQUEST);
        } else {
            db(&path)
                .execute("UPDATE revisions SET original=x'FF' WHERE id=1", [])
                .unwrap();
        }
        let mut child = Server::command(binary, &path, engine, peers.addr, peers.addr, &[])
            .spawn()
            .unwrap();
        drop(child.stderr.take());
        let s = Server::wait_until_ready(child, engine, WAIT);
        eventually(WAIT, || {
            let status = s.status(1);
            (status.failed == status.expected && !status.expected.is_empty()).then_some(())
        });
        assert!(
            peers.state.points.lock().unwrap().is_empty(),
            "{engine}/{fault}"
        );
    }
}

#[test]
fn failure_commits_survive_kill_without_publication() {
    let b = builds();
    for (engine, unsupported) in [("pipeline", false), ("pipeline", true), ("durare", false)] {
        for marker in ["fail.before", "fail.after"] {
            let peers = Fake::new(Hold::None);
            if !unsupported {
                peers.malformed_embedding();
            }
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("vault.db");
            if unsupported {
                let seed = Server::start(
                    &b.base,
                    &path,
                    engine,
                    peers.addr,
                    peers.addr,
                    &["--fault", "extract.before"],
                );
                seed.accepted(&submission(1, &[1]));
                seed.at("extract.before");
                seed.kill();
                db(&path)
                    .execute("UPDATE revisions SET version=99 WHERE id=1", [])
                    .unwrap();
            }
            let old = Server::start(
                &b.changed,
                &path,
                engine,
                peers.addr,
                peers.addr,
                &["--fault", marker],
            );
            let _request = if engine == "durare" && marker == "fail.before" {
                Some(old.send_unacknowledged(&submission(1, &[1])))
            } else {
                if !unsupported {
                    old.accepted(&submission(1, &[1]));
                }
                None
            };
            old.at(marker);
            assert_eq!(job_ids(&path), [1]);
            old.kill();
            assert_no_vectors(&path);
            let new = Server::start(
                &b.changed_rebuilt,
                &path,
                engine,
                peers.addr,
                peers.addr,
                &[],
            );
            assert_failed(&new, 1);
            let stage: i64 = db(&path)
                .query_row("SELECT stage FROM revisions WHERE id=1", [], |r| r.get(0))
                .unwrap();
            assert_eq!(stage, -1);
            if engine == "durare" {
                eventually(WAIT, || {
                    (workflow_states(&path)
                        .get("publish-1-00000000000000000000")
                        .map(String::as_str)
                        == Some("ERROR"))
                    .then_some(())
                });
            }
            new.terminate();
            if unsupported {
                assert!(peers.state.embeds.lock().unwrap().is_empty());
            }
            assert!(peers.state.points.lock().unwrap().is_empty());
            assert_no_vectors(&path);
        }
    }
}

fn assert_failed(server: &Server, job: u32) {
    let state = eventually(WAIT, || {
        let status = server.status(job);
        (status.failed == status.expected).then_some(status)
    });
    assert!(state.indexed.is_empty());
    assert!(!state.complete());
}

#[test]
fn crash_at_retry_and_upgrade_checkpoints() {
    let b = builds();
    for engine in ENGINES {
        let retries = if engine == "durare" {
            &["retry.before", "retry.after", "retry.delayed"][..]
        } else {
            &["retry.before", "retry.after"][..]
        };
        for &marker in retries {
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
            if marker == "retry.delayed" {
                assert_eq!(
                    workflow_states(&path)["publish-1-00000000000000000001"],
                    "DELAYED"
                );
            }
            assert_no_vectors(&path);
            let new = Server::start(&b.rebuilt, &path, engine, fake.addr, fake.addr, &[]);
            complete(&new, &path, &fake, 1, &[1]);
            assert_no_vectors(&path);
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
        for &marker in markers {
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
            let input = submission(1, &[1]);
            old.accepted(&input);
            old.at(marker);
            assert_eq!(job_ids(&path), [1]);
            old.kill();
            let new = Server::start(&b.changed_rebuilt, &path, engine, fake.addr, fake.addr, &[]);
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

fn base64_vector_encodings() -> Vec<Vec<u8>> {
    SENTINEL
        .into_iter()
        .flat_map(|value| {
            [value.to_string(), f64::from(value).to_string()]
                .into_iter()
                .flat_map(|decimal| {
                    (0..3).map(move |prefix| {
                        let encoded = STANDARD.encode(format!("{:prefix$}{decimal}", ""));
                        // Retain only complete byte triplets inside the number.
                        encoded.as_bytes()[prefix.div_ceil(3) * 4..(prefix + decimal.len()) / 3 * 4]
                            .to_vec()
                    })
                })
        })
        .collect()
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
        let columns = stmt
            .column_names()
            .into_iter()
            .map(str::to_owned)
            .collect::<Vec<_>>();
        let mut rows = stmt.query([]).unwrap();
        while let Some(row) = rows.next().unwrap() {
            let encoded = row
                .get::<_, Option<String>>("serialization")
                .ok()
                .flatten()
                .as_deref()
                == Some("DBOS_JSON");
            for (i, column) in columns.iter().enumerate() {
                let bytes = match row.get_ref(i).unwrap() {
                    ValueRef::Text(s) | ValueRef::Blob(s) => s.to_vec(),
                    ValueRef::Real(v) => v.to_be_bytes().to_vec(),
                    _ => continue,
                };
                if encoded
                    && matches!(
                        column.as_str(),
                        "inputs" | "output" | "error" | "value" | "message"
                    )
                    && bytes != b"__DBOS_NIL"
                {
                    match STANDARD.decode(&bytes) {
                        Ok(decoded) => sections.push((format!("{table} decoded"), decoded)),
                        // Durare also writes plain text and prefixed JSON errors.
                        Err(_) if column == "error" => (),
                        Err(e) => panic!("{table}.{column}: {e}"),
                    }
                }
                sections.push((table.clone(), bytes));
            }
        }
    }
    sections
}

fn assert_no_vectors(path: &Path) {
    let mut encodings = vector_encodings();
    encodings.extend(base64_vector_encodings());
    for (where_, bytes) in scan(path) {
        for needle in &encodings {
            assert!(
                !contains(&bytes, needle),
                "sentinel {needle:x?} persisted in {where_}"
            );
        }
    }
}

#[tokio::test]
async fn vector_scanner_detects_a_checkpoint_written_by_durare() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("control.db");
    let provider = durare::SqliteProvider::connect(&format!("sqlite://{}", path.display()))
        .await
        .unwrap();
    let mut builder = durare::DurableEngine::builder(std::sync::Arc::new(provider));
    builder.register("vector-control", |ctx, (): ()| async move {
        ctx.step("vector-control", || async {
            Ok(SENTINEL.into_iter().map(f64::from).collect::<Vec<_>>())
        })
        .await?;
        Ok(())
    });
    let engine = builder.build().await.unwrap();
    engine.launch().await.unwrap();
    engine
        .start::<_, ()>("vector-control", &(), durare::WorkflowOptions::default())
        .await
        .unwrap()
        .result()
        .await
        .unwrap();
    let detects = |sections: &[(String, Vec<u8>)], name: &str, needles: &[Vec<u8>]| {
        sections.iter().any(|(label, bytes)| {
            label == name && needles.iter().any(|needle| contains(bytes, needle))
        })
    };
    let sections = scan(&path);
    let base64 = base64_vector_encodings();
    assert!(
        detects(&sections, "operation_outputs decoded", &vector_encodings()),
        "Durare step output is invisible"
    );
    assert!(
        detects(&sections, "-wal", &base64),
        "Durare WAL payload is invisible"
    );
    db(&path)
        .execute_batch("PRAGMA wal_checkpoint(TRUNCATE)")
        .unwrap();
    assert!(
        detects(&scan(&path), "database", &base64),
        "Durare database payload is invisible"
    );
    engine.shutdown(Duration::from_millis(250)).await.unwrap();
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
fn transient_revisions_do_not_block_healthy_publication_or_extraction() {
    for engine in ENGINES {
        let peers = Fake::new(Hold::None);
        peers.fail_embeddings_for(&[1, 2]);
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("vault.db");
        let s = Server::start(&builds().base, &path, engine, peers.addr, peers.addr, &[]);
        let input = submission(1, &[5, 2, 1, 3, 4]);
        s.accepted(&input);
        peers.embedding_for(1);
        peers.embedding_for(2);
        let ids = |values: &[u32]| {
            values
                .iter()
                .map(|&id| contract::RevisionId(id.try_into().unwrap()))
                .collect::<Vec<_>>()
        };
        let observed = eventually(WAIT, || {
            let state = s.status(1);
            assert!(state.failed.is_empty(), "{engine}: {state:?}");
            (state.lexical == ids(&[1, 2, 3, 4, 5]) && state.indexed == ids(&[3, 4, 5]))
                .then_some(state)
        });
        assert_eq!(observed.expected, ids(&[1, 2, 3, 4, 5]));
        assert_eq!(
            peers
                .state
                .points
                .lock()
                .unwrap()
                .keys()
                .copied()
                .collect::<Vec<_>>(),
            [30, 31, 32, 40, 41, 42, 50, 51, 52]
        );
        assert_no_vectors(&path);
        peers.fail_embeddings_for(&[]);
        complete(&s, &path, &peers, 1, &[1, 2, 3, 4, 5]);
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
        let ids = [1, 2, 3, 4, 5, 6, 7, 8];
        server.accepted(&submission(1, &ids));
        for _ in 0..6 {
            server.at("retry.after");
        }
        let status = eventually(WAIT, || {
            let status = server.status(1);
            (status.lexical == status.expected).then_some(status)
        });
        assert_eq!(
            status.lexical,
            submission(1, &ids)
                .revisions
                .into_iter()
                .map(|r| r.id)
                .collect::<Vec<_>>()
        );
        assert!(status.indexed.is_empty() && status.failed.is_empty());
        assert!(vector.state.points.lock().unwrap().is_empty());
        assert_no_vectors(&path);
        let _embed = Fake::start(TcpListener::bind(addr).unwrap(), Hold::None);
        complete(&server, &path, &vector, 1, &ids);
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
fn both_stalled_revision_slots_leave_acceptance_search_and_status_responsive() {
    for engine in ENGINES {
        let peers = Fake::new(Hold::EmbedTwo);
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("vault.db");
        let s = Server::start(
            &builds().base,
            &path,
            engine,
            peers.addr,
            peers.addr,
            &["--deadline-ms", "30000"],
        );
        s.accepted(&submission(1, &[2, 1]));
        peers.embedding_for(1);
        peers.embedding_for(2);
        let start = Instant::now();
        assert_eq!(
            s.search(Duration::from_secs(2))
                .unwrap()
                .iter()
                .map(|m| m.id)
                .collect::<Vec<_>>(),
            [10, 11, 12, 20, 21, 22]
        );
        let waiting = s.status(1);
        assert!(waiting.indexed.is_empty() && waiting.failed.is_empty());
        s.accepted(&submission(2, &[5, 4, 3]));
        assert!(start.elapsed() < Duration::from_secs(2));
        let queued = s.status(2);
        assert_eq!(
            queued.expected,
            submission(2, &[3, 4, 5])
                .revisions
                .iter()
                .map(|r| r.id)
                .collect::<Vec<_>>()
        );
        if engine == "durare" {
            eventually(WAIT, || {
                let status = s.status(2);
                assert!(
                    status.indexed.is_empty() && status.failed.is_empty(),
                    "{status:?}"
                );
                (status.lexical == queued.expected).then_some(())
            });
        } else {
            assert!(queued.lexical.is_empty());
        }
        peers.release();
        s.accepted(&submission(3, &[1, 2, 3, 4, 5]));
        complete(&s, &path, &peers, 3, &[1, 2, 3, 4, 5]);
    }
}

#[test]
fn search_and_status_have_capacity_when_submit_is_saturated() {
    for engine in ENGINES {
        let peers = Fake::new(Hold::None);
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("vault.db");
        let b = builds();
        let seed = Server::start(&b.base, &path, engine, peers.addr, peers.addr, &[]);
        seed.accepted(&submission(1, &[1]));
        complete(&seed, &path, &peers, 1, &[1]);
        seed.terminate();

        let marker = if engine == "pipeline" {
            "accept.after"
        } else {
            "parent.before"
        };
        let server = Server::start(
            &b.base,
            &path,
            engine,
            peers.addr,
            peers.addr,
            &["--fault", marker],
        );
        let _requests = (2..=5)
            .map(|id| server.send_unacknowledged(&submission(id, &[1])))
            .collect::<Vec<_>>();
        for _ in 0..4 {
            server.at(marker);
        }
        let rejected = server.send(&submission(6, &[6]));
        assert_eq!(
            rejected.status(),
            StatusCode::SERVICE_UNAVAILABLE,
            "{engine}"
        );
        let e = rejected.json::<contract::Error>().unwrap();
        assert!(
            e.retryable && matches!(e.effect, contract::Effect::NotApplied),
            "{engine}: {e:?}"
        );
        assert!(server.status(1).complete());
        assert_eq!(
            server
                .search(WAIT)
                .unwrap()
                .iter()
                .map(|m| m.id)
                .collect::<Vec<_>>(),
            [10, 11, 12]
        );
        server.kill();

        let healthy = Server::start(&b.rebuilt, &path, engine, peers.addr, peers.addr, &[]);
        let start = std::sync::Barrier::new(5);
        let client = reqwest::blocking::Client::builder()
            .no_proxy()
            .timeout(WAIT)
            .build()
            .unwrap();
        let url = format!("http://{}/submit", healthy.address);
        std::thread::scope(|scope| {
            let start = &start;
            for id in 10..14 {
                let (client, url) = (&client, &url);
                scope.spawn(move || {
                    start.wait();
                    for request in 0..8 {
                        let input = submission(id * 10 + request, &[id]);
                        let response = client.post(url).json(&input).send().unwrap();
                        assert_eq!(response.json::<contract::JobId>().unwrap(), input.request);
                    }
                });
            }
            start.wait();
            for _ in 0..24 {
                assert!(healthy.status(1).complete());
                assert!(healthy.search(WAIT).unwrap().iter().any(|m| m.id == 10));
            }
        });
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
        for held in [Hold::EmbedTwo, Hold::UpsertTwo] {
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
            old.accepted(&submission(1, &[1, 2]));
            if held == Hold::EmbedTwo {
                fake.embedding_for(1);
                fake.embedding_for(2);
            } else {
                fake.applied(10);
                fake.applied(20);
            }
            let mut half = TcpStream::connect_timeout(&old.address, WAIT).unwrap();
            half.set_read_timeout(Some(WAIT)).unwrap();
            half.set_write_timeout(Some(WAIT)).unwrap();
            half.write_all(b"POST /submit HTTP/1.1\r\nHost: localhost\r\nExpect: 100-continue\r\nContent-Type: application/json\r\nContent-Length: 100\r\n\r\n").unwrap();
            let mut response = [0; b"HTTP/1.1 100 Continue\r\n\r\n".len()];
            half.read_exact(&mut response).unwrap();
            assert_eq!(&response, b"HTTP/1.1 100 Continue\r\n\r\n");
            half.write_all(b"{").unwrap();
            assert!(!old.status(1).complete());
            old.terminate();
            fake.release();
            let restarted = Server::start(&b.rebuilt, &path, engine, fake.addr, fake.addr, &[]);
            complete(&restarted, &path, &fake, 1, &[1, 2]);
            assert_eq!(job_ids(&path), [1]);
        }
    }
}

#[test]
fn durare_submit_deadline_and_shutdown_leave_durable_parent() {
    let b = builds();
    for marker in ["accept.before", "child.1.before"] {
        let fake = Fake::new(Hold::None);
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("vault.db");
        let old = Server::start(
            &b.base,
            &path,
            "durare",
            fake.addr,
            fake.addr,
            &["--fault", marker],
        );
        let input = submission(1, &[3, 2, 1]);
        let response = old.send(&input);
        assert_eq!(response.status(), StatusCode::GATEWAY_TIMEOUT, "{marker}");
        let error = response.json::<contract::Error>().unwrap();
        assert_eq!(error.cause, contract::Cause::Deadline, "{marker}");
        assert!(
            error.retryable && matches!(error.effect, contract::Effect::Unknown),
            "{marker}: {error:?}"
        );
        old.at(marker);
        if marker == "child.1.before" {
            assert_eq!(job_ids(&path), [1]);
            let rows = workflow_states(&path);
            assert!(rows.contains_key("revision-1"), "{rows:?}");
            assert!(!rows.contains_key("revision-2"), "{rows:?}");
        }
        let retry = old.send_unacknowledged(&input);
        old.terminate();
        drop(retry);
        let restarted = Server::start(&b.rebuilt, &path, "durare", fake.addr, fake.addr, &[]);
        eventually(WAIT, || (!job_ids(&path).is_empty()).then_some(()));
        assert_eq!(job_ids(&path), [1]);
        complete(&restarted, &path, &fake, 1, &[1, 2, 3]);
        restarted.accepted(&input);
    }
}

#[test]
#[should_panic(expected = "condition did not converge")]
fn late_success_is_not_within_deadline() {
    eventually(Duration::from_millis(5), || {
        std::thread::sleep(Duration::from_millis(20));
        Some(())
    });
}

#[test]
fn pipeline_counts_claim_until_committed_task_is_joined() {
    let b = builds();
    let peers = Fake::new(Hold::None);
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("vault.db");
    let s = Server::start(
        &b.base,
        &path,
        "pipeline",
        peers.addr,
        peers.addr,
        &["--fault", "indexed.after", "--deadline-ms", "30000"],
    );
    s.accepted(&submission(1, &[1]));
    s.at("indexed.after");
    peers.hold(Hold::EmbedTwo);
    s.accepted(&submission(2, &[2, 3]));
    peers.embedding_for(2);
    let end = Instant::now() + Duration::from_millis(250);
    while Instant::now() < end {
        let status = s.status(2);
        assert_eq!(
            status.lexical,
            [submission(2, &[2]).revisions[0].id],
            "{status:?}"
        );
        std::thread::sleep(Duration::from_millis(12));
    }
    s.kill();
    peers.release();
    let s = Server::start(&b.rebuilt, &path, "pipeline", peers.addr, peers.addr, &[]);
    s.accepted(&submission(3, &[1, 2, 3]));
    complete(&s, &path, &peers, 3, &[1, 2, 3]);
}

#[test]
fn validation_and_conflict_leave_no_partial_job() {
    fn rejected(response: reqwest::blocking::Response, status: StatusCode, cause: contract::Cause) {
        assert_eq!(response.status(), status);
        let error: contract::Error = response.json().unwrap();
        assert_eq!(error.cause, cause);
        assert!(matches!(error.effect, contract::Effect::NotApplied));
        assert!(!error.retryable);
    }

    for engine in ENGINES {
        let fake = Fake::new(Hold::None);
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("vault.db");
        let s = Server::start(&builds().base, &path, engine, fake.addr, fake.addr, &[]);
        s.accepted(&submission(1, &[5]));
        let mut wrong_count = submission(2, &[1]);
        wrong_count.revisions[0].original = "one\ntwo".into();
        let mut empty_line = submission(2, &[1]);
        empty_line.revisions[0].original = "one\n\nthree".into();
        for bad in [
            submission(2, &[]),
            wrong_count,
            empty_line,
            submission(2, &[1, 1]),
        ] {
            rejected(
                s.send(&bad),
                StatusCode::BAD_REQUEST,
                contract::Cause::Invalid,
            );
        }
        let mut bad = submission(2, &[1, 5]);
        bad.revisions[1].original.push('!');
        for _ in 0..2 {
            rejected(
                s.send(&bad),
                StatusCode::CONFLICT,
                contract::Cause::Conflict,
            );
        }
        s.assert_missing(2);
        let conn = db(&path);
        for (table, count) in [("jobs", 1), ("job_revisions", 1), ("revisions", 1)] {
            let actual: u32 = conn
                .query_row(&format!("SELECT count(*) FROM {table}"), [], |r| r.get(0))
                .unwrap();
            assert_eq!(actual, count, "{table}");
        }
        if engine == "durare" {
            rejected(
                s.send(&submission(2, &[1, 5])),
                StatusCode::CONFLICT,
                contract::Cause::Conflict,
            );
        } else {
            s.accepted(&submission(2, &[1, 5]));
        }
        s.accepted(&submission(3, &[1, 5]));

        let client = reqwest::blocking::Client::builder()
            .no_proxy()
            .timeout(WAIT)
            .build()
            .unwrap();
        let url = format!("http://{}/submit", s.address);
        let gate = std::sync::Barrier::new(2);
        let request = |revision| {
            gate.wait();
            client
                .post(&url)
                .json(&submission(4, &[revision]))
                .send()
                .unwrap()
        };
        let (left, right) = std::thread::scope(|scope| {
            let left = scope.spawn(|| request(6));
            let right = request(7);
            (left.join().unwrap(), right)
        });
        let winner = if left.status() == StatusCode::OK {
            rejected(right, StatusCode::CONFLICT, contract::Cause::Conflict);
            6
        } else {
            assert_eq!(right.status(), StatusCode::OK);
            rejected(left, StatusCode::CONFLICT, contract::Cause::Conflict);
            7
        };
        assert_eq!(
            s.status(4).expected,
            submission(4, &[winner])
                .revisions
                .iter()
                .map(|r| r.id)
                .collect::<Vec<_>>()
        );
        assert_eq!(
            job_ids(&path),
            if engine == "durare" {
                vec![1, 3, 4]
            } else {
                vec![1, 2, 3, 4]
            }
        );
    }
}

#[test]
fn publication_resumes_after_sqlite_cannot_open() {
    for engine in ENGINES {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("vault.db");
        let fault = path.with_extension("publish.cantopen");
        fs::write(&fault, []).unwrap();
        let peers = Fake::new(Hold::None);
        let s = Server::start(
            &builds().base,
            &path,
            engine,
            peers.addr,
            peers.addr,
            &["--fault", "publish.cantopen"],
        );
        s.accepted(&submission(1, &[1, 2]));
        s.at("publish.cantopen");
        fs::remove_file(fault).unwrap();
        complete(&s, &path, &peers, 1, &[1, 2]);
    }
}

#[test]
fn pipeline_resumes_after_sqlite_write_lock() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("vault.db");
    let peers = Fake::new(Hold::EmbedFirst);
    let s = Server::start(
        &builds().base,
        &path,
        "pipeline",
        peers.addr,
        peers.addr,
        &["--deadline-ms", "30000"],
    );
    s.accepted(&submission(1, &[1]));
    peers.embedding_for(1);
    let conn = db(&path);
    conn.execute_batch("BEGIN IMMEDIATE").unwrap();
    peers.release();
    s.diagnostic("SQLite: database is locked");
    s.diagnostic("SQLite: database is locked");
    conn.execute_batch("ROLLBACK").unwrap();
    complete(&s, &path, &peers, 1, &[1]);
}

#[test]
fn durare_rolls_back_and_requeues_environmental_body_failure() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("vault.db");
    let fault = path.with_extension("extract.cantopen");
    fs::write(&fault, []).unwrap();
    let peers = Fake::new(Hold::None);
    let s = Server::start(
        &builds().base,
        &path,
        "durare",
        peers.addr,
        peers.addr,
        &["--fault", "extract.cantopen"],
    );
    s.accepted(&submission(1, &[1]));
    s.at("extract.cantopen");
    let status = s.status(1);
    assert!(
        status.lexical.is_empty() && status.failed.is_empty(),
        "{status:?}"
    );
    fs::remove_file(fault).unwrap();
    complete(&s, &path, &peers, 1, &[1]);
    let claims: i32 = db(&path)
        .query_row(
            "SELECT recovery_attempts FROM workflow_status WHERE workflow_uuid = 'revision-1'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert!(claims > 0, "Durare did not reclaim the queued extraction");
}

#[test]
fn durare_exits_when_launch_recovery_cannot_claim() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("vault.db");
    let peers = Fake::new(Hold::EmbedTwo);
    let b = builds();
    let args = ["--deadline-ms", "30000"];
    let ids = [1, 2];
    let s = Server::start(&b.base, &path, "durare", peers.addr, peers.addr, &args);
    s.accepted(&submission(1, &ids));
    for id in ids {
        peers.embedding_for(id);
    }
    let status = s.status(1);
    assert_eq!(status.lexical, status.expected);
    assert!(
        status.indexed.is_empty() && status.failed.is_empty(),
        "{status:?}"
    );
    s.kill();

    let conn = db(&path);
    conn.execute_batch("BEGIN IMMEDIATE").unwrap();
    let s = Server::start_with_deadline(
        &b.rebuilt,
        &path,
        "durare",
        peers.addr,
        peers.addr,
        &args,
        Duration::from_secs(40),
    );
    let status = s.wait_for_exit(Duration::from_secs(15), Some("recover-on-launch failed"));
    assert_eq!(status.code(), Some(1), "{status}");
    conn.execute_batch("ROLLBACK").unwrap();
    peers.release();

    let s = Server::start(&b.rebuilt, &path, "durare", peers.addr, peers.addr, &args);
    complete(&s, &path, &peers, 1, &ids);
}

#[test]
fn durare_healthy_job_needs_no_recovery_claims() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("vault.db");
    let peers = Fake::new(Hold::None);
    let s = Server::start(
        Path::new(env!("CARGO_BIN_EXE_spike")),
        &path,
        "durare",
        peers.addr,
        peers.addr,
        &["--deadline-ms", "6000"],
    );
    let ids = (1..=200).collect::<Vec<_>>();
    let start = Instant::now();
    let response = s.send(&submission(1, &ids));
    assert!(
        matches!(
            response.status(),
            StatusCode::OK | StatusCode::GATEWAY_TIMEOUT
        ),
        "{response:?}"
    );
    complete_with_deadline(&s, &path, &peers, 1, &ids, Duration::from_secs(25));
    let claims: i64 = db(&path)
        .query_row(
            "SELECT count(*) FROM workflow_status WHERE recovery_attempts != 0",
            [],
            |row| row.get(0),
        )
        .unwrap();
    eprintln!(
        "200 healthy Durare revisions: {:?}, {claims} workflows reclaimed",
        start.elapsed()
    );
    assert_eq!(claims, 0, "healthy workflows went through crash recovery");
}

#[test]
fn durare_exits_after_exhausting_recovery_claims() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("vault.db");
    let peers = Fake::new(Hold::EmbedFirst);
    let s = Server::start(
        &builds().base,
        &path,
        "durare",
        peers.addr,
        peers.addr,
        &["--deadline-ms", "30000"],
    );
    s.accepted(&submission(1, &[1]));
    peers.embedding_for(1);
    let conn = db(&path);
    conn.execute_batch("BEGIN IMMEDIATE").unwrap();
    peers.release();
    let start = Instant::now();
    let status = s.wait_for_exit(
        Duration::from_secs(90),
        Some("recovery claim retries exhausted"),
    );
    assert_eq!(status.code(), Some(1), "{status}");
    eprintln!(
        "Durare exited under the write lock after {:?}",
        start.elapsed()
    );
    conn.execute_batch("ROLLBACK").unwrap();

    let s = Server::start(
        &builds().rebuilt,
        &path,
        "durare",
        peers.addr,
        peers.addr,
        &[],
    );
    complete(&s, &path, &peers, 1, &[1]);
}

#[test]
fn durare_exits_after_losing_recovery_claim() {
    lose_recovery_claim(None);
}

#[test]
fn durare_exits_after_losing_recovery_claim_with_closed_stderr() {
    lose_recovery_claim(Some(PipeFault::Closed));
}

#[test]
fn durare_exits_after_losing_recovery_claim_with_blocked_stderr() {
    lose_recovery_claim(Some(PipeFault::FullBlocking));
}

fn lose_recovery_claim(fault: Option<PipeFault>) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("vault.db");
    fs::write(path.with_extension("extract.cantopen"), []).unwrap();
    let peers = Fake::new(Hold::None);
    let (binary, rebuilt) = if fault.is_some() {
        let binary = Path::new(env!("CARGO_BIN_EXE_spike"));
        (binary, binary)
    } else {
        (&*builds().base, &*builds().rebuilt)
    };
    let mut command = Server::command(
        binary,
        &path,
        "durare",
        peers.addr,
        peers.addr,
        &["--fault", "extract.cantopen"],
    );
    let undrained = match fault {
        Some(PipeFault::FullBlocking | PipeFault::FullNonblocking) => {
            let (reader, writer) = pipe().unwrap();
            fill_pipe(&writer, matches!(fault, Some(PipeFault::FullBlocking)));
            command.stderr(writer);
            Some(reader)
        }
        None | Some(PipeFault::Closed) => None,
    };
    let mut child = command.spawn().unwrap();
    if matches!(fault, Some(PipeFault::Closed)) {
        drop(child.stderr.take());
    }
    let s = Server::wait_until_ready(child, "durare", WAIT);
    let conn = db(&path);
    // Force a zero-row claim update, not a lost acknowledgement.
    conn.execute_batch(
        "CREATE TRIGGER lose BEFORE UPDATE OF recovery_attempts ON workflow_status
         WHEN OLD.workflow_uuid='revision-1' BEGIN SELECT RAISE(IGNORE); END",
    )
    .unwrap();
    let _request = s.send_unacknowledged(&submission(1, &[1]));
    let bound = if undrained.is_some() {
        Duration::from_secs(2)
    } else {
        WAIT
    };
    let status = s.wait_for_exit(
        bound,
        fault.is_none().then_some("recovery generation changed"),
    );
    assert_eq!(status.code(), Some(1), "{status}");
    drop(undrained);
    conn.execute_batch("DROP TRIGGER lose").unwrap();

    let s = Server::start(rebuilt, &path, "durare", peers.addr, peers.addr, &[]);
    complete(&s, &path, &peers, 1, &[1]);
}

#[test]
fn durare_refuses_start_with_overridden_recovery_identity() {
    let binary = Path::new(env!("CARGO_BIN_EXE_spike"));
    for (key, expected) in [("DBOS__APPVERSION", "luggage-v1"), ("DBOS__VMID", "local")] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("vault.db");
        let peers = Fake::new(Hold::EmbedFirst);
        let s = Server::start(binary, &path, "durare", peers.addr, peers.addr, &[]);
        s.accepted(&submission(1, &[1]));
        peers.embedding_for(1);
        assert!(s.status(1).indexed.is_empty());
        s.kill();

        let mut command = Server::command(binary, &path, "durare", peers.addr, peers.addr, &[]);
        command.env(key, "override");
        Server::reject_start(
            command,
            &format!("{key}: expected {expected}, resolved override"),
        );
        peers.release();
        let s = Server::start(binary, &path, "durare", peers.addr, peers.addr, &[]);
        complete(&s, &path, &peers, 1, &[1]);
    }
}

#[test]
fn contract_normal_dependencies_stay_runtime_independent() {
    let out = std::process::Command::new(env!("CARGO"))
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .args([
            "tree",
            "--locked",
            "-p",
            "contract",
            "-e",
            "normal",
            "--all-features",
            "--target",
            "all",
            "--prefix",
            "none",
            "--format",
            "{p}",
        ])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let tree = String::from_utf8(out.stdout).unwrap();
    let allowed = [
        "contract",
        "serde",
        "serde_core",
        "serde_derive",
        "proc-macro2",
        "quote",
        "syn",
        "unicode-ident",
    ];
    let names = tree
        .lines()
        .map(|line| line.split_whitespace().next().unwrap())
        .collect::<std::collections::BTreeSet<_>>();
    assert!(names.contains("serde"), "{tree}");
    let unexpected: Vec<_> = names
        .into_iter()
        .filter(|name| !allowed.contains(name))
        .collect();
    assert!(
        unexpected.is_empty(),
        "unexpected contract dependencies: {unexpected:?}"
    );
}

#[test]
fn another_job_completes_while_batch_acceptance_is_held() {
    for engine in ENGINES {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("vault.db");
        let peers = Fake::new(Hold::None);
        let marker = if engine == "durare" {
            "child.1.after"
        } else {
            "accept.batch.after"
        };
        let s = Server::start(
            &builds().base,
            &path,
            engine,
            peers.addr,
            peers.addr,
            &["--fault", marker],
        );
        let _batch = s.send_unacknowledged(&submission(1, &[1, 2, 3]));
        s.at(marker);
        let small = submission(2, &[4]);
        let response = s.send(&small);
        assert_eq!(response.status(), StatusCode::OK, "{engine}");
        assert_eq!(response.json::<contract::JobId>().unwrap(), small.request);
        let status = eventually(WAIT, || {
            let status = s.status(2);
            assert!(status.failed.is_empty(), "{engine}: {status:?}");
            status.complete().then_some(status)
        });
        let expected = [small.revisions[0].id];
        assert_eq!(status.expected, expected);
        assert_eq!(status.lexical, expected);
        assert_eq!(status.indexed, expected);
        assert_eq!(
            peers
                .state
                .points
                .lock()
                .unwrap()
                .range(40..50)
                .map(|(&id, _)| id)
                .collect::<Vec<_>>(),
            [40, 41, 42]
        );
    }
}

#[test]
fn poisoned_local_transactions_do_not_starve_later_revisions() {
    for engine in ENGINES {
        let peers = Fake::new(Hold::None);
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("vault.db");
        let s = Server::start(&builds().base, &path, engine, peers.addr, peers.addr, &[]);
        db(&path).execute_batch("CREATE TRIGGER poison BEFORE INSERT ON memories WHEN NEW.revision IN (1,2) BEGIN SELECT RAISE(ABORT, 'poisoned local write'); END;").unwrap();
        s.accepted(&submission(1, &[1, 2]));
        s.accepted(&submission(2, &[3]));
        eventually(WAIT, || s.status(2).complete().then_some(()));
        assert_failed(&s, 1);
        assert_eq!(
            s.search(WAIT)
                .unwrap()
                .iter()
                .map(|m| m.id)
                .collect::<Vec<_>>(),
            [30, 31, 32]
        );
        assert_eq!(
            peers
                .state
                .points
                .lock()
                .unwrap()
                .keys()
                .copied()
                .collect::<Vec<_>>(),
            [30, 31, 32]
        );
        if engine == "durare" {
            eventually(WAIT, || {
                let rows = workflow_states(&path);
                (rows.values().filter(|s| *s == "ERROR").count() == 2
                    && rows.get("revision-3").map(String::as_str) == Some("SUCCESS"))
                .then_some(())
            });
        }
    }
}

#[test]
fn pipeline_recovers_dispatch_after_due_query_failure() {
    let peers = Fake::new(Hold::None);
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("vault.db");
    let s = Server::start(
        &builds().base,
        &path,
        "pipeline",
        peers.addr,
        peers.addr,
        &[],
    );
    let conn = db(&path);
    conn.execute("ALTER TABLE revisions RENAME TO hidden_revisions", [])
        .unwrap();
    s.diagnostic("pipeline could not read due revisions: Storage (Unknown, retryable=false)");
    conn.execute("ALTER TABLE hidden_revisions RENAME TO revisions", [])
        .unwrap();
    s.accepted(&submission(1, &[1]));
    complete(&s, &path, &peers, 1, &[1]);
}

#[test]
fn publication_requires_completed_ack_and_preserves_outcome() {
    for engine in ENGINES {
        for (code, diagnostic) in [
            (
                StatusCode::ACCEPTED,
                "upsert: Unavailable (Unknown, retryable=true)",
            ),
            (
                StatusCode::BAD_REQUEST,
                "upsert: Invalid (NotApplied, retryable=false)",
            ),
            (
                StatusCode::SERVICE_UNAVAILABLE,
                "upsert: Unavailable (Unknown, retryable=true)",
            ),
        ] {
            let peers = Fake::new(Hold::None);
            peers.publication_reply(code);
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("vault.db");
            let s = Server::start(&builds().base, &path, engine, peers.addr, peers.addr, &[]);
            s.accepted(&submission(1, &[1]));
            s.diagnostic(diagnostic);
            let pending = s.status(1);
            assert_eq!(pending.expected, pending.lexical);
            assert!(pending.indexed.is_empty() && !pending.complete());
            assert!(peers.state.points.lock().unwrap().is_empty());
            if code == StatusCode::BAD_REQUEST {
                assert_failed(&s, 1);
                s.terminate();
                let new = Server::start(
                    &builds().rebuilt,
                    &path,
                    engine,
                    peers.addr,
                    peers.addr,
                    &[],
                );
                assert_failed(&new, 1);
                assert!(peers.state.points.lock().unwrap().is_empty());
            } else {
                s.at("retry.after");
                assert!(s.status(1).failed.is_empty());
                peers.publication_reply(StatusCode::NO_CONTENT);
                complete(&s, &path, &peers, 1, &[1]);
            }
        }
    }
}

#[test]
fn qdrant_status_preserves_retryability_effect_and_readiness() {
    for engine in ENGINES {
        for (code, diagnostic, retry) in [
            (
                tonic::Code::InvalidArgument,
                "upsert: Invalid (NotApplied, retryable=false)",
                false,
            ),
            (
                tonic::Code::Unavailable,
                "upsert: Unavailable (Unknown, retryable=true)",
                true,
            ),
        ] {
            let peers = Fake::new(Hold::None);
            peers.grpc_reply(code);
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("vault.db");
            let url = format!("http://{}", peers.addr);
            let s = Server::start(
                &builds().base,
                &path,
                engine,
                peers.addr,
                peers.addr,
                &["--qdrant", &url],
            );
            s.accepted(&submission(1, &[1]));
            s.diagnostic(diagnostic);
            if retry {
                s.at("retry.after");
                let pending = s.status(1);
                assert!(pending.failed.is_empty() && pending.indexed.is_empty());
                assert_eq!(pending.expected, pending.lexical);
                s.terminate();
                let new = Server::start(
                    &builds().rebuilt,
                    &path,
                    engine,
                    peers.addr,
                    peers.addr,
                    &[],
                );
                complete(&new, &path, &peers, 1, &[1]);
            } else {
                assert_failed(&s, 1);
            }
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
