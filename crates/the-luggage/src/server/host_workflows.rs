use super::*;

fn note(id: &str, sources: &[(&str, &str)]) -> Value {
    json!({"request_id": id, "sources": sources.iter()
        .map(|(key, content)| json!({"key": key, "content": content})).collect::<Vec<_>>()})
}

fn search(host: &Host, query: &str) -> Vec<Value> {
    receipt(host.tool("luggage_search", json!({"query": query, "mode": "lexical"})))["hits"]
        .as_array()
        .unwrap()
        .clone()
}

fn ready(host: &Host, job: &Value) -> Value {
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let status = receipt(host.tool("luggage_job", json!({"job_id": job})));
        match status["lexical"].as_str() {
            Some("ready") => return status,
            Some("pending") => assert!(Instant::now() < deadline, "{status}"),
            _ => panic!("{status}"),
        }
        thread::sleep(Duration::from_millis(20));
    }
}

fn restart(case: &str, path: &Path) -> Host {
    let mut host = Host::spawn(case, path, |command| {
        command.env(CHILD_CLEAN, "1");
    });
    host.await_ready();
    host
}

fn kill(mut host: Host) {
    host.child.kill().unwrap();
    host.child.wait().unwrap();
}

fn memories(path: &Path) -> Vec<(i64, i64, String)> {
    Connection::open(path)
        .unwrap()
        .prepare("SELECT revision_id, position, body FROM memories ORDER BY revision_id, position")
        .unwrap()
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

const SOURCES: &[(&str, &str)] = &[
    ("a", "# One\nharbour alpha\n# Two\nharbour beta\n"),
    ("b", "# Three\nharbour gamma\n"),
    ("c", "harbour delta\n"),
];

fn exact() -> Vec<(i64, i64, String)> {
    [
        (1, 0, "# One\nharbour alpha\n"),
        (1, 1, "# Two\nharbour beta\n"),
        (2, 0, "# Three\nharbour gamma\n"),
        (3, 0, "harbour delta\n"),
    ]
    .map(|(revision, position, body)| (revision, position, body.to_owned()))
    .into()
}

fn recovers_after_kill(case: &str, fault: Fault, event: &str) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("vault");
    let Some(mut host) = Host::start(case, &path, fault) else {
        return;
    };
    let _reply = host.tool("luggage_ingest", note("batch", SOURCES));
    host.event(event);
    kill(host);
    let job: String = Connection::open(&path)
        .unwrap()
        .query_row("SELECT id FROM jobs WHERE request_id='batch'", [], |row| {
            row.get(0)
        })
        .unwrap();
    let mut host = restart(case, &path);
    ready(&host, &json!(job));
    let replay = receipt(host.tool("luggage_ingest", note("batch", SOURCES)));
    assert_eq!(replay["job_id"], job);
    assert_eq!(replay["lexical"], "ready");
    assert_eq!(search(&host, "harbour").len(), 4);
    host.terminate(Duration::from_secs(4));
    assert_eq!(memories(&path), exact());
}

#[test]
fn kill_between_acceptance_and_workflow_start_recovers() {
    recovers_after_kill(
        "server::host_tests::workflows::kill_between_acceptance_and_workflow_start_recovers",
        Fault::Committed,
        "test_vault_committed",
    );
}

#[test]
fn kill_during_fan_out_recovers() {
    let case = "server::host_tests::workflows::kill_during_fan_out_recovers";
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("vault");
    let Some(host) = Host::start(case, &path, Fault::Clean) else {
        return;
    };
    let db = Connection::open(&path).unwrap();
    // Stall the second child checkpoint in SQLite, leaving the first visible to readers.
    db.execute_batch("CREATE TRIGGER stall_fan_out BEFORE INSERT ON operation_outputs
        WHEN NEW.child_workflow_id = 'revision-2' BEGIN
            SELECT max(n) FROM (
                WITH RECURSIVE ticks(n) AS (VALUES(0) UNION ALL SELECT n+1 FROM ticks WHERE n<1000000000)
                SELECT n FROM ticks
            );
        END;").unwrap();
    let job = receipt(host.tool("luggage_ingest", note("batch", SOURCES)))["job_id"].take();
    let parent = format!("job-{}", job.as_str().unwrap());
    let deadline = Instant::now() + Duration::from_secs(8);
    loop {
        let checkpointed: i64 = db.query_row(
            "SELECT count(*) FROM operation_outputs WHERE workflow_uuid=?1 AND child_workflow_id IS NOT NULL",
            [&parent], |row| row.get(0)
        ).unwrap();
        if checkpointed > 0 {
            assert_eq!(checkpointed, 1);
            break;
        }
        assert!(
            Instant::now() < deadline,
            "parent did not checkpoint first child"
        );
        thread::sleep(Duration::from_millis(5));
    }
    kill(host);
    db.execute_batch("DROP TRIGGER stall_fan_out").unwrap();
    let mut host = restart(case, &path);
    ready(&host, &job);
    assert_eq!(search(&host, "harbour").len(), 4);
    host.terminate(Duration::from_secs(4));
    assert_eq!(memories(&path), exact());
}

#[test]
fn kill_between_extraction_commit_and_checkpoint_recovers() {
    recovers_after_kill(
        "server::host_tests::workflows::kill_between_extraction_commit_and_checkpoint_recovers",
        Fault::ExtractionCommitted,
        "test_extraction_committed",
    );
}

#[test]
fn held_extraction_leaves_search_status_and_submission_useful() {
    let case =
        "server::host_tests::workflows::held_extraction_leaves_search_status_and_submission_useful";
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("vault");
    let Some(mut host) = Host::start(case, &path, Fault::ExtractionHold) else {
        return;
    };
    let first = receipt(host.tool("luggage_ingest", note("first", &[("a", "findable one")])));
    ready(&host, &first["job_id"]);
    let held = receipt(host.tool("luggage_ingest", note("held", &[("b", "findable two")])));
    host.event("test_extraction_entered");
    assert_eq!(search(&host, "findable").len(), 1);
    let third = receipt(host.tool("luggage_ingest", note("third", &[("c", "findable three")])));
    ready(&host, &third["job_id"]);
    assert_eq!(search(&host, "findable").len(), 2);
    let status = receipt(host.tool("luggage_job", json!({"job_id": held["job_id"]})));
    assert_eq!(status["lexical"], "pending");
    // A blocked extraction must not hold up a clean stop, and the next start finishes it.
    assert!(host.terminate(Duration::from_secs(4)) < Duration::from_secs(3));
    let host = restart(case, &path);
    ready(&host, &held["job_id"]);
    assert_eq!(search(&host, "findable").len(), 3);
}

#[test]
fn locked_vault_bounds_startup_and_shutdown() {
    let case = "server::host_tests::workflows::locked_vault_bounds_startup_and_shutdown";
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("vault");
    if std::env::var_os(CHILD_VAULT).is_some() {
        Host::start(case, &path, Fault::Startup);
        return;
    }
    let mut host = Host::spawn(case, &path, |_| ());
    host.event("test_vault_verified");
    let lock = Connection::open(&path).unwrap();
    lock.execute_batch("BEGIN IMMEDIATE").unwrap();
    host.release();
    let status = child_process::wait(&mut host.child, Duration::from_secs(8));
    host.seen.extend(host.logs.iter());
    assert_eq!(status.code(), Some(1), "{:?}", host.seen);
    let failures = host
        .seen
        .iter()
        .filter(|line| line.contains("operation_failed"))
        .collect::<Vec<_>>();
    assert_eq!(failures.len(), 1, "{:?}", host.seen);
    assert!(
        failures[0].contains("\"cause\":\"workflow_"),
        "{failures:?}"
    );
    lock.execute_batch("ROLLBACK").unwrap();

    let mut host = restart(case, &path);
    lock.execute_batch("BEGIN IMMEDIATE").unwrap();
    assert!(host.terminate(Duration::from_secs(4)) < Duration::from_secs(3));
}

#[test]
fn receipt_does_not_wait_for_a_locked_engine() {
    let case = "server::host_tests::workflows::receipt_does_not_wait_for_a_locked_engine";
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("vault");
    let Some(mut host) = Host::start(case, &path, Fault::Committed) else {
        return;
    };
    let reply = host.tool("luggage_ingest", note("batch", SOURCES));
    host.event("test_vault_committed");
    // The vault is committed; every engine write from here on is locked out.
    let lock = Connection::open(&path).unwrap();
    lock.execute_batch("BEGIN IMMEDIATE").unwrap();
    let start = Instant::now();
    host.release();
    let job = receipt(reply);
    assert!(
        start.elapsed() < Duration::from_secs(1),
        "{:?}",
        start.elapsed()
    );
    assert_eq!(job["lexical"], "pending");
    let failure = host.event("operation_failed");
    assert_eq!(failure["cause"], "workflow_start_failed");
    assert_eq!(failure["diagnostic_code"], rusqlite::ffi::SQLITE_BUSY);
    lock.execute_batch("ROLLBACK").unwrap();
    // The adapter keeps retrying the one start in process.
    ready(&host, &job["job_id"]);
    host.terminate(Duration::from_secs(4));
    let starts = host
        .seen
        .iter()
        .filter(|line| line.contains("workflow_start_failed"))
        .count();
    assert_eq!(starts, 1, "{:?}", host.seen);
    assert_eq!(memories(&path), exact());
}

#[test]
fn engine_abandonment_exits_non_zero_without_leaking() {
    let case = "server::host_tests::workflows::engine_abandonment_exits_non_zero_without_leaking";
    let dir = tempfile::tempdir().unwrap();
    if std::env::var_os(CHILD_VAULT).is_some() {
        Host::start(case, dir.path(), Fault::EngineDiagnostic);
        return;
    }
    for (index, (message, abandoned)) in [
        ("recover-on-launch failed", true),
        ("workflow parked; explicit resume required", true),
        ("workflow parked: exceeded max recovery attempts", true),
        ("recovery generation changed; no dispatch; an unfinished unowned row requires explicit recovery", true),
        ("recovery claim retries exhausted; unfinished row requires explicit recovery after storage repair", true),
        ("could not observe the authoritative outcome; no recovery scheduled", true),
        ("workflow panicked; parking without automatic body retries", true),
        ("dequeue failed; backing off", false),
    ].into_iter().enumerate() {
        let mut host = Host::spawn(case, &dir.path().join(format!("vault-{index}")), |command| {
            command.env(CHILD_DIAGNOSTIC, message);
        });
        host.await_ready();
        let _reply = host.submit("fault");
        host.event("test_diagnostic_entered");
        if abandoned {
            // Abandonment wins over an operator stop that arrives with it.
            host.release();
            host.event("workflow_abandoned");
            host.signal_term();
        } else {
            host.release();
            host.event("workflow_engine_event");
            host.signal_term();
        }
        let status = child_process::wait(&mut host.child, Duration::from_secs(7));
        host.seen.extend(host.logs.iter());
        assert_eq!(status.code(), Some(i32::from(abandoned)), "{message}: {:?}", host.seen);
        let failures = host.seen.iter().filter(|line| line.contains("operation_failed")).count();
        assert_eq!(failures, usize::from(abandoned), "{message}: {:?}", host.seen);
        assert!(!host.seen.iter().any(|line| line.contains(MARKER) || line.contains(message)), "{:?}", host.seen);
    }
}
