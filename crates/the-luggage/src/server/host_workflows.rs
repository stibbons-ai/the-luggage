use super::*;

#[test]
fn symlink_retarget_after_verification_does_not_redirect_durare() {
    let case = "server::host_tests::workflows::symlink_retarget_after_verification_does_not_redirect_durare";
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("configured");
    if std::env::var_os(CHILD_VAULT).is_some() {
        Host::start(case, &path, Fault::Startup);
        return;
    }
    let verified = dir.path().join("verified");
    let other = dir.path().join("other");
    for vault in [&verified, &other] {
        SqliteStore::open(
            vault,
            VaultName::new("work".into()).unwrap(),
            luggage_ollama::model(),
        )
        .unwrap();
    }
    let original = fs::read(&other).unwrap();
    std::os::unix::fs::symlink(&verified, &path).unwrap();
    let mut host = Host::spawn(case, &path, |_| ());
    host.event("test_vault_verified");
    let next = dir.path().join("next");
    std::os::unix::fs::symlink(&other, &next).unwrap();
    fs::rename(next, &path).unwrap();
    host.release();
    host.await_ready();
    let job = receipt(host.submit("verified"));
    ready(&host, &job["job_id"]);
    let db = Connection::open(&verified).unwrap();
    wait_for_workflow_success(&db, &format!("job-{}", job["job_id"].as_str().unwrap()), 1);
    host.terminate(Duration::from_secs(3));
    assert_eq!(fs::read(other).unwrap(), original);
    assert!(!dir.path().join("other-wal").exists());
}

#[test]
fn sigterm_during_reconciliation_exits_successfully() {
    let case = "server::host_tests::workflows::sigterm_during_reconciliation_exits_successfully";
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("vault");
    if std::env::var_os(CHILD_VAULT).is_some() {
        Host::start(case, &path, Fault::Reconcile);
        return;
    }
    let mut host = Host::spawn(case, &path, |_| ());
    host.event("test_reconciliation_entered");
    host.terminate(Duration::from_secs(3));
    assert!(
        !host
            .seen
            .iter()
            .any(|line| line.contains("operation_failed") || line.contains("server_ready"))
    );
}

#[test]
fn reconciliation_panic_is_redacted_and_attributed_to_job_and_revision() {
    let case = "server::host_tests::workflows::reconciliation_panic_is_redacted_and_attributed_to_job_and_revision";
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("vault");
    let Some(mut host) = Host::start(case, &path, Fault::ReconciliationPanic) else {
        return;
    };
    let revision = 7_294_816_352_937_405_i64;
    let db = Connection::open(&path).unwrap();
    db.execute(
        "INSERT INTO sqlite_sequence(name, seq) VALUES ('revisions', ?1)",
        [revision - 1],
    )
    .unwrap();
    let job = receipt(host.tool("luggage_ingest", note("seed", &[("a", " \n")])))["job_id"].take();
    ready(&host, &job);
    host.terminate(Duration::from_secs(3));

    // Leave a terminal workflow for a pending revision with no memories.
    let workflow = format!("revision-{revision}");
    assert_eq!(
        db.execute(
            "UPDATE workflow_status SET status='SUCCESS' WHERE workflow_uuid=?1",
            [&workflow],
        )
        .unwrap(),
        1
    );
    db.execute_batch(
        "UPDATE sources SET active_revision_id=NULL;
         UPDATE revisions SET lexical='pending', semantic='pending';",
    )
    .unwrap();
    drop(db);

    let mut host = Host::spawn(case, &path, |_| ());
    let status = child_process::wait(&mut host.child, Duration::from_secs(4));
    host.seen.extend(host.logs.iter());
    assert_eq!(status.code(), Some(1), "{:?}", host.seen);
    let events = host
        .seen
        .iter()
        .map(|line| serde_json::from_str::<Value>(line).unwrap()["fields"].take())
        .collect::<Vec<_>>();
    let failures = events
        .iter()
        .filter(|fields| fields["message"] == "operation_failed")
        .collect::<Vec<_>>();
    assert_eq!(failures.len(), 1, "{events:?}");
    let job = job.as_str().unwrap();
    let revision = revision.to_string();
    let fingerprint = |id: &str| {
        luggage_domain::ContentHash::new(Sha256::digest(id.as_bytes()).into()).to_string()
    };
    let failure = failures[0];
    assert_eq!(failure["cause"], "workflow_reconciliation_task_failed");
    assert_eq!(failure["code"], "internal");
    assert_eq!(failure["operation"], "serve");
    assert_eq!(failure["retryability"], "permanent");
    assert_eq!(failure["effect"], "unknown");
    assert_eq!(failure["job_id_sha256"], fingerprint(job));
    assert_eq!(failure["revision_id_sha256"], fingerprint(&revision));
    assert_eq!(
        events
            .iter()
            .filter(|fields| fields["message"] == "panicked")
            .count(),
        1
    );
    for output in [
        host.seen.join("\n"),
        fs::read_to_string(host.stdout.path()).unwrap(),
    ] {
        for private in [MARKER, job, &revision] {
            assert!(!output.contains(private), "{output}");
        }
    }
}

#[test]
fn extraction_failures_are_attributed_by_revision_and_stage() {
    let case =
        "server::host_tests::workflows::extraction_failures_are_attributed_by_revision_and_stage";
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("vault");
    let Some(mut host) = Host::start(
        case,
        &path,
        Fault::ExtractionFailures(
            std::sync::Barrier::new(2),
            std::sync::atomic::AtomicBool::new(false),
        ),
    ) else {
        return;
    };
    let accepted = receipt(host.tool(
        "luggage_ingest",
        note("failures", &[("a", MARKER), ("b", TOKEN)]),
    ));
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let status = receipt(host.tool("luggage_job", json!({"job_id": accepted["job_id"]})));
        if status["lexical"] == "failed" {
            assert!(
                status["sources"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .all(|source| source["lexical"] == "failed")
            );
            break;
        }
        assert!(Instant::now() < deadline, "{status}");
        thread::sleep(Duration::from_millis(20));
    }
    assert!(search(&host, MARKER).is_empty());
    host.terminate(Duration::from_secs(3));
    assert!(
        !host
            .seen
            .iter()
            .any(|line| line.contains(MARKER) || line.contains(TOKEN))
    );
    let mut actual = host
        .seen
        .iter()
        .filter_map(|line| {
            let event: Value = serde_json::from_str(line).unwrap();
            let fields = &event["fields"];
            (fields["message"] == "operation_failed").then(|| {
                assert!(fields.get("revision_id").is_none());
                (
                    fields["operation"].as_str().unwrap().to_owned(),
                    fields["cause"].as_str().unwrap().to_owned(),
                    fields["revision_id_sha256"].as_str().unwrap().to_owned(),
                )
            })
        })
        .collect::<Vec<_>>();
    actual.sort_unstable();
    let fingerprint = |id: &str| {
        luggage_domain::ContentHash::new(Sha256::digest(id.as_bytes()).into()).to_string()
    };
    let mut expected = [
        (
            "extract".into(),
            "invalid_original_utf8".into(),
            fingerprint("1"),
        ),
        (
            "extract".into(),
            "invalid_original_utf8".into(),
            fingerprint("2"),
        ),
        (
            "fail_revision".into(),
            "storage_full".into(),
            fingerprint("1"),
        ),
    ];
    expected.sort_unstable();
    assert_eq!(actual, expected);
}

#[test]
fn native_recovery_claim_failure_abandons_process_without_leaking() {
    let case = "server::host_tests::workflows::native_recovery_claim_failure_abandons_process_without_leaking";
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("vault");
    let Some(mut host) = Host::start(case, &path, Fault::Clean) else {
        return;
    };
    let job = receipt(host.submit("seed"));
    ready(&host, &job["job_id"]);
    let db = Connection::open(&path).unwrap();
    wait_for_workflow_success(&db, &format!("job-{}", job["job_id"].as_str().unwrap()), 1);
    host.terminate(Duration::from_secs(4));
    db.execute_batch(&format!("
        UPDATE workflow_status SET status='PENDING', executor_id='local', queue_name=NULL WHERE workflow_uuid='revision-1';
        CREATE TRIGGER reject_claim BEFORE UPDATE OF recovery_attempts ON workflow_status
        WHEN OLD.workflow_uuid='revision-1' BEGIN SELECT RAISE(ABORT, '{MARKER}'); END;
    ")).unwrap();
    let mut host = Host::spawn(case, &path, |_| ());
    let status = child_process::wait(&mut host.child, Duration::from_secs(4));
    host.seen.extend(host.logs.iter());
    assert_eq!(status.code(), Some(1), "{:?}", host.seen);
    let events = host
        .seen
        .iter()
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(
        events
            .iter()
            .filter(|event| event["target"] == "durare::engine"
                && event["fields"]["message"] == "workflow_abandoned")
            .count(),
        1
    );
    let failures = events
        .iter()
        .filter(|event| event["fields"]["message"] == "operation_failed")
        .collect::<Vec<_>>();
    assert_eq!(failures.len(), 1);
    assert_eq!(failures[0]["fields"]["cause"], "workflow_abandoned");
    assert!(!host.seen.iter().any(|line| line.contains(MARKER)
        || line.contains("revision-1")
        || line.contains("recover-on-launch failed")));
}

#[test]
fn identity_environment_overrides_are_refused() {
    let case = "server::host_tests::workflows::identity_environment_overrides_are_refused";
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("vault");
    if std::env::var_os(CHILD_VAULT).is_some() {
        Host::start(case, &path, Fault::Clean);
        return;
    }
    for variable in ["DBOS__APPVERSION", "DBOS__VMID"] {
        let mut host = Host::spawn(case, &path, |command| {
            command.env(variable, MARKER);
        });
        let status = child_process::wait(&mut host.child, Duration::from_secs(3));
        host.seen.extend(host.logs.iter());
        assert_eq!(status.code(), Some(1), "{:?}", host.seen);
        let failures = host
            .seen
            .iter()
            .filter(|line| line.contains("operation_failed"))
            .collect::<Vec<_>>();
        assert_eq!(failures.len(), 1);
        assert!(failures[0].contains("\"cause\":\"workflow_identity_changed\""));
        assert!(
            !host
                .seen
                .iter()
                .any(|line| line.contains(MARKER) || line.contains("server_ready"))
        );
    }
}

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

const CLI_CONFIG: &str = "LUGGAGE_HOST_TEST_CLI_CONFIG";
const CLI_MODE: &str = "LUGGAGE_HOST_TEST_CLI_MODE";
const PRIVATE_QUERY: &str = "private-needle";

fn reexec_search_cli() {
    if let Some(config) = std::env::var_os(CLI_CONFIG) {
        std::process::exit(
            if crate::search(
                &PRIVATE_QUERY.into(),
                &[
                    "--config".into(),
                    config,
                    "--json".into(),
                    "--mode".into(),
                    std::env::var_os(CLI_MODE).unwrap(),
                ],
            ) == std::process::ExitCode::SUCCESS
            {
                0
            } else {
                1
            },
        );
    }
}

#[test]
fn expired_search_agrees_over_mcp_and_cli_and_leaves_connection_usable() {
    const CASE: &str = "server::host_tests::workflows::expired_search_agrees_over_mcp_and_cli_and_leaves_connection_usable";

    reexec_search_cli();
    let dir = tempfile::tempdir().unwrap();
    let Some(mut host) = Host::start(
        CASE,
        &dir.path().join("vault"),
        Fault::ExpiredSearches(2.into()),
    ) else {
        return;
    };
    let accepted = receipt(host.tool("luggage_ingest", note("ready", &[("note", PRIVATE_QUERY)])));
    ready(&host, &accepted["job_id"]);
    let mcp = receipt(host.tool(
        "luggage_search",
        json!({"query": PRIVATE_QUERY, "mode":"lexical"}),
    ));
    assert_eq!(
        mcp["error"],
        json!({
            "code":"deadline_exceeded", "operation":"search", "cause":"operation_deadline",
            "retryability":"retryable", "effect":"not_applied"
        })
    );

    let config = search_cli_config(dir.path(), host.address);
    assert_eq!(search_cli(CASE, &config, "lexical", 1), mcp);

    let hits = search(&host, PRIVATE_QUERY);
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0]["excerpt"], PRIVATE_QUERY);
    host.terminate(Duration::from_secs(3));
    assert_search_failures(&host, &mcp["error"], 2);
}

#[test]
fn exhausted_search_peer_time_agrees_over_mcp_and_cli_without_blaming_peers() {
    const CASE: &str = "server::host_tests::workflows::exhausted_search_peer_time_agrees_over_mcp_and_cli_without_blaming_peers";

    reexec_search_cli();
    let dir = tempfile::tempdir().unwrap();
    let Some(mut host) = Host::start(
        CASE,
        &dir.path().join("vault"),
        Fault::ExhaustSearchPeerTime,
    ) else {
        return;
    };
    let accepted = receipt(host.tool("luggage_ingest", note("ready", &[("note", PRIVATE_QUERY)])));
    ready(&host, &accepted["job_id"]);
    let config = search_cli_config(dir.path(), host.address);
    let [hybrid, semantic] = ["hybrid", "semantic"].map(|mode| {
        let stream = host.tool(
            "luggage_search",
            json!({"query": PRIVATE_QUERY, "mode":mode}),
        );
        stream
            .set_read_timeout(Some(Duration::from_secs(12)))
            .unwrap();
        stream
    });
    let (hybrid, semantic) = thread::scope(|scope| {
        let cli_hybrid = scope.spawn(|| search_cli(CASE, &config, "hybrid", 0));
        let cli_semantic = scope.spawn(|| search_cli(CASE, &config, "semantic", 1));
        let hybrid = receipt(hybrid);
        let semantic = receipt(semantic);
        assert_eq!(cli_hybrid.join().unwrap(), hybrid);
        assert_eq!(cli_semantic.join().unwrap(), semantic);
        (hybrid, semantic)
    });

    assert_eq!(hybrid["mode"], "hybrid");
    assert_eq!(hybrid["hits"].as_array().unwrap().len(), 1);
    assert_eq!(hybrid["hits"][0]["excerpt"], PRIVATE_QUERY);
    assert_eq!(hybrid["hits"][0]["match_methods"], json!(["lexical"]));
    assert_eq!(
        hybrid["degraded"],
        json!({
            "code":"semantic_search_unavailable", "cause":"search_time_exhausted",
            "retryability":"retryable"
        })
    );
    assert_eq!(
        semantic["error"],
        json!({
            "code":"semantic_search_unavailable", "operation":"search", "cause":"search_time_exhausted",
            "retryability":"retryable", "effect":"not_applied"
        })
    );
    host.terminate(Duration::from_secs(3));
    assert_search_failures(&host, &semantic["error"], 4);
}

fn search_cli_config(dir: &Path, address: SocketAddr) -> PathBuf {
    let config = dir.join("client.toml");
    let token = dir.join("token");
    fs::write(&token, TOKEN).unwrap();
    fs::write(
        &config,
        format!(
            "url='http://{address}/mcp'\ntoken_file='{}'\n",
            token.display()
        ),
    )
    .unwrap();
    config
}

fn search_cli(case: &str, config: &Path, mode: &str, exit_code: i32) -> Value {
    let cli = child_process::output(
        Command::new(std::env::current_exe().unwrap())
            .args(["--exact", case, "--nocapture"])
            .env(CLI_CONFIG, config)
            .env(CLI_MODE, mode),
    );
    assert_eq!(cli.status.code(), Some(exit_code), "{cli:?}");
    assert!(cli.stderr.is_empty(), "{cli:?}");
    let stdout = std::str::from_utf8(&cli.stdout).unwrap();
    let cli_json = stdout.lines().find(|line| line.starts_with('{')).unwrap();
    serde_json::from_str(cli_json).unwrap()
}

fn assert_search_failures(host: &Host, error: &Value, count: usize) {
    let mut correlations = std::collections::BTreeSet::new();
    for event in host
        .seen
        .iter()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
    {
        let fields = &event["fields"];
        if fields["message"] != "operation_failed" {
            continue;
        }
        assert!(
            correlations
                .insert(Uuid::parse_str(fields["correlation_id"].as_str().unwrap()).unwrap())
        );
        for (key, value) in error.as_object().unwrap() {
            assert_eq!(fields[key], *value, "{fields}");
        }
        assert!(fields.get("diagnostic_code").is_none(), "{fields}");
    }
    assert_eq!(correlations.len(), count, "{:?}", host.seen);
    assert!(
        !host
            .seen
            .iter()
            .any(|line| line.contains(PRIVATE_QUERY) || line.contains(TOKEN)),
        "{:?}",
        host.seen
    );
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

fn workflow_status(db: &Connection, id: &str) -> String {
    db.query_row(
        "SELECT status FROM workflow_status WHERE workflow_uuid=?1",
        [id],
        |row| row.get(0),
    )
    .unwrap()
}

fn checkpoints(db: &Connection, id: &str) -> Vec<(String, Option<String>)> {
    db.prepare("SELECT function_name, child_workflow_id FROM operation_outputs WHERE workflow_uuid=?1 ORDER BY function_id")
        .unwrap().query_map([id], |row| Ok((row.get(0)?, row.get(1)?)))
        .unwrap().collect::<Result<_, _>>().unwrap()
}

fn wait_for_workflow_success(db: &Connection, parent: &str, children: usize) {
    let ids = (1..=children)
        .map(|id| format!("revision-{id}"))
        .collect::<Vec<_>>();
    let deadline = Instant::now() + Duration::from_secs(5);
    while !std::iter::once(parent)
        .chain(ids.iter().map(String::as_str))
        .all(|id| {
            db.query_row(
                "SELECT status FROM workflow_status WHERE workflow_uuid=?1",
                [id],
                |row| row.get::<_, String>(0),
            )
            .is_ok_and(|status| status == "SUCCESS")
        })
    {
        assert!(
            Instant::now() < deadline,
            "native workflows did not all reach SUCCESS: {parent}"
        );
        thread::sleep(Duration::from_millis(20));
    }
    assert_eq!(
        checkpoints(db, parent)
            .into_iter()
            .filter_map(|(_, child)| child)
            .collect::<Vec<_>>(),
        ids
    );
    for (index, id) in ids.iter().enumerate() {
        assert_eq!(
            checkpoints(db, id),
            [
                ("extract-revision".into(), None),
                ("semantic".into(), Some(format!("semantic-{}", index + 1))),
            ]
        );
    }
}

fn recovers_after_kill(case: &str, fault: Fault, event: &str) {
    let check_native = matches!(fault, Fault::ExtractionCommitted);
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("vault");
    let Some(mut host) = Host::start(case, &path, fault) else {
        return;
    };
    let _reply = host.tool("luggage_ingest", note("batch", SOURCES));
    host.event(event);
    kill(host);
    let db = Connection::open(&path).unwrap();
    let job: String = db
        .query_row("SELECT id FROM jobs WHERE request_id='batch'", [], |row| {
            row.get(0)
        })
        .unwrap();
    if check_native {
        assert_eq!(workflow_status(&db, "revision-1"), "PENDING");
        assert!(checkpoints(&db, "revision-1").is_empty());
        assert_eq!(
            memories(&path)[0].0,
            1,
            "vault commit preceded the checkpoint"
        );
    }
    let mut host = restart(case, &path);
    ready(&host, &json!(job));
    if check_native {
        wait_for_workflow_success(&db, &format!("job-{job}"), SOURCES.len());
    }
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
    assert_eq!(workflow_status(&db, &parent), "PENDING");
    assert_eq!(
        checkpoints(&db, &parent)
            .into_iter()
            .filter_map(|(_, child)| child)
            .collect::<Vec<_>>(),
        ["revision-1"]
    );
    db.execute_batch("DROP TRIGGER stall_fan_out").unwrap();
    let mut host = restart(case, &path);
    ready(&host, &job);
    wait_for_workflow_success(&db, &parent, SOURCES.len());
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
    let shared = receipt(host.tool("luggage_ingest", note("shared", &[("b", "findable two")])));
    assert_ne!(shared["job_id"], held["job_id"]);
    assert_eq!(shared["lexical"], "pending");
    assert_eq!(search(&host, "findable").len(), 1);
    let third = receipt(host.tool("luggage_ingest", note("third", &[("c", "findable three")])));
    ready(&host, &third["job_id"]);
    assert_eq!(search(&host, "findable").len(), 2);
    let status = receipt(host.tool("luggage_job", json!({"job_id": held["job_id"]})));
    assert_eq!(status["lexical"], "pending");
    let db = Connection::open(&path).unwrap();
    let parents =
        [&held, &shared].map(|receipt| format!("job-{}", receipt["job_id"].as_str().unwrap()));
    let deadline = Instant::now() + Duration::from_secs(3);
    while !parents.iter().all(|id| {
        checkpoints(&db, id)
            .iter()
            .any(|(_, child)| child.as_deref() == Some("revision-2"))
    }) {
        assert!(
            Instant::now() < deadline,
            "both jobs must start the same held revision"
        );
        thread::sleep(Duration::from_millis(20));
    }
    assert_eq!(workflow_status(&db, "revision-2"), "PENDING");
    assert!(checkpoints(&db, "revision-2").is_empty());
    // A blocked extraction must not hold up a clean stop, and the next start finishes it.
    assert!(host.terminate(Duration::from_secs(4)) < Duration::from_secs(3));
    let host = restart(case, &path);
    ready(&host, &held["job_id"]);
    ready(&host, &shared["job_id"]);
    let hits = search(&host, "findable");
    assert_eq!(hits.len(), 3);
    assert_eq!(
        hits.iter()
            .filter(|hit| hit["source"]["key"] == "b")
            .count(),
        1
    );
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
    let status = child_process::wait(&mut host.child, Duration::from_secs(32));
    host.seen.extend(host.logs.iter());
    assert_eq!(status.code(), Some(1), "{:?}", host.seen);
    let failures = host
        .seen
        .iter()
        .filter(|line| line.contains("operation_failed"))
        .collect::<Vec<_>>();
    assert_eq!(failures.len(), 1, "{:?}", host.seen);
    assert!(
        failures[0].contains("\"cause\":\"workflow_build_failed\""),
        "{failures:?}"
    );
    lock.execute_batch("ROLLBACK").unwrap();

    let mut host = restart(case, &path);
    lock.execute_batch("BEGIN IMMEDIATE").unwrap();
    assert!(host.terminate(Duration::from_secs(4)) < Duration::from_secs(3));
}

#[test]
fn server_keeps_vault_lock_until_process_exit() {
    const CASE: &str = "server::host_tests::workflows::server_keeps_vault_lock_until_process_exit";
    if let Some(path) = std::env::var_os(CHILD_VAULT) {
        let abandoned = CancellationToken::new();
        let log = logging::init(abandoned.clone());
        let config = ServerConfig {
            listen: "127.0.0.1:0".parse().unwrap(),
            allowed_hosts: None,
            token: TOKEN.into(),
            vault: VaultName::new("work".into()).unwrap(),
            vault_path: path.into(),
            ollama_url: "http://127.0.0.1:0".parse().unwrap(),
            qdrant_url: "http://127.0.0.1:0".parse().unwrap(),
        };
        if let Err(error) = serve(config, abandoned) {
            wire::log_failure(Uuid::new_v4(), &error);
            drop(log);
            std::process::exit(1);
        }
        // Hold the real post-serve, pre-exit window open without racing the log deadline.
        hold("test_serve_returned");
        return;
    }

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("vault");
    let mut first = Host::spawn(CASE, &path, |_| ());
    first.await_ready();
    let db = Connection::open(&path).unwrap();
    db.execute_batch(
        "CREATE TRIGGER hold_start BEFORE INSERT ON workflow_status
         BEGIN SELECT RAISE(ABORT, 'hold start'); END;",
    )
    .unwrap();

    let accepted = receipt(first.tool("luggage_ingest", note("shutdown", SOURCES)));
    assert_eq!(accepted["state"], "accepted", "{accepted}");
    assert_eq!(accepted["lexical"], "pending", "{accepted}");
    assert_eq!(
        first.event("operation_failed")["cause"],
        "workflow_start_failed"
    );
    db.execute_batch("BEGIN IMMEDIATE; DROP TRIGGER hold_start;")
        .unwrap();
    let blocked = first.event("operation_failed");
    assert_eq!(blocked["cause"], "workflow_start_failed", "{blocked}");
    assert_eq!(
        blocked["diagnostic_code"],
        rusqlite::ffi::SQLITE_BUSY,
        "{blocked}"
    );

    first.signal_term();
    first.event("test_serve_returned");
    assert!(first.child.try_wait().unwrap().is_none());
    db.execute_batch("COMMIT").unwrap();

    let mut contender = Host::spawn(CASE, &path, |_| ());
    let event = contender.event_matching(&["server_ready", "operation_failed"]);
    first.release();
    first.finish(Duration::from_secs(3));
    assert_ne!(
        event["message"], "server_ready",
        "contender admitted before first process exited"
    );
    assert_eq!(event["cause"], "vault_in_use", "{event}");
    assert_eq!(
        child_process::wait(&mut contender.child, Duration::from_secs(3)).code(),
        Some(1)
    );

    let mut recovered = restart(CASE, &path);
    ready(&recovered, &accepted["job_id"]);
    assert_eq!(memories(&path), exact());
    recovered.signal_term();
    recovered.event("test_serve_returned");
    recovered.release();
    recovered.finish(Duration::from_secs(3));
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
