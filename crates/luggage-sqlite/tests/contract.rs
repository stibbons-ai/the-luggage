use std::{fs, path::Path, sync::Barrier, thread, time::SystemTime};

use luggage_application::{Ingestion, IngestionStore, WorkflowStart};
use luggage_domain::{
    AcceptedJob, EffectStatus, ErrorCode, JobId, RequestId, Retryability, SourceKey, VaultName,
};
use luggage_sqlite::SqliteStore;
use rusqlite::Connection;

fn ingestion(store: SqliteStore) -> Ingestion<SqliteStore, impl WorkflowStart> {
    Ingestion::new(store, luggage_contracts::NoWorkflowStart)
}

fn open(path: &Path) -> SqliteStore {
    SqliteStore::open(
        path,
        VaultName::new("work".into()).unwrap(),
        luggage_contracts::model(),
    )
    .unwrap()
    .0
}

#[test]
fn server_lock_is_exclusive_through_a_symlink_and_released_on_drop() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("vault");
    let alias = dir.path().join("alias");
    let first = open(&path);
    std::os::unix::fs::symlink(&path, &alias).unwrap();
    assert!(!dir.path().join("vault.lock").exists());
    let lock = first.lock().unwrap();
    drop(first);
    for path in [&path, &alias] {
        let error = open(path).lock().unwrap_err();
        assert_eq!(
            (
                error.code,
                error.operation,
                error.cause,
                error.retryability,
                error.effect
            ),
            (
                ErrorCode::StorageFailed,
                "open_vault",
                "vault_in_use",
                Retryability::Retryable,
                EffectStatus::NotApplied
            ),
        );
    }
    drop(lock);
    open(&alias).lock().unwrap();
}

#[test]
fn server_lock_file_error_is_not_contention() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir.path().join("vault"));
    fs::create_dir(dir.path().join("vault.lock")).unwrap();
    let error = store.lock().unwrap_err();
    assert_eq!(
        (
            error.code,
            error.operation,
            error.cause,
            error.retryability,
            error.effect
        ),
        (
            ErrorCode::StorageFailed,
            "open_vault",
            "vault_file_io",
            Retryability::Permanent,
            EffectStatus::NotApplied
        ),
    );
}

fn submit<S: IngestionStore>(
    app: &Ingestion<S, impl WorkflowStart>,
    id: &str,
    sources: &[(&str, &[u8])],
) -> Result<AcceptedJob, luggage_domain::DomainError> {
    app.submit(
        RequestId::new(id.into()).unwrap(),
        sources
            .iter()
            .map(|(key, content)| (SourceKey::new((*key).into()).unwrap(), content.to_vec()))
            .collect(),
    )
}

fn replay_contract<S: IngestionStore>(app: &Ingestion<S, impl WorkflowStart>) -> AcceptedJob {
    let now = || i64::try_from(SystemTime::UNIX_EPOCH.elapsed().unwrap().as_millis()).unwrap();
    let before = now();
    let original = submit(app, "req", &[("a", b"abc"), ("b", &[0, 255])]).unwrap();
    assert_eq!(original.vault.as_str(), "work");
    assert!(
        (before - 1..=now()).contains(&original.accepted_at_unix_ms),
        "{original:?}"
    );
    assert_eq!(
        original.sources[0].hash.to_string(),
        "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
    );
    assert_eq!(
        submit(app, "req", &[("b", &[0, 255]), ("a", b"abc")]).unwrap(),
        original
    );
    for changed in [
        vec![("a", &b"changed"[..]), ("b", &[0, 255][..])],
        vec![("aa", &b"abc"[..]), ("b", &[0, 255][..])],
        vec![("a", &b"abc"[..])],
        vec![("a", &b"abc"[..]), ("b", &[0, 255][..]), ("c", &b"new"[..])],
    ] {
        let error = submit(app, "req", &changed).unwrap_err();
        assert_eq!(
            (error.code.as_str(), error.effect),
            ("request_conflict", EffectStatus::NotApplied)
        );
        assert_eq!(app.job(original.job_id.clone()).unwrap(), original);
    }
    let second = submit(app, "req-two", &[("a", b"abc"), ("b", &[0, 255])]).unwrap();
    assert_ne!(second.job_id, original.job_id);
    original
}

#[test]
fn replay_and_revision_contract_survive_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("vault.sqlite");
    let original = replay_contract(&ingestion(open(&path)));
    let app = ingestion(open(&path));
    assert_eq!(app.job(original.job_id.clone()).unwrap(), original);
    let db = Connection::open(&path).unwrap();
    let revisions = db
        .prepare("SELECT original, hash FROM revisions r JOIN originals o ON o.revision_id=r.id ORDER BY source_id")
        .unwrap()
        .query_map([], |row| {
            Ok((row.get::<_, Vec<u8>>(0)?, row.get::<_, Vec<u8>>(1)?))
        })
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(
        revisions,
        [
            (
                b"abc".to_vec(),
                original.sources[0].hash.as_bytes().to_vec(),
            ),
            (vec![0, 255], original.sources[1].hash.as_bytes().to_vec(),)
        ]
    );
}

fn job_sequence(db: &Connection, job: &AcceptedJob) -> i64 {
    db.query_row(
        "SELECT sequence FROM jobs WHERE id=?1",
        [job.job_id.as_str()],
        |row| row.get(0),
    )
    .unwrap()
}

#[test]
fn job_sequence_increases_when_acceptance_times_stall_or_decrease() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("vault");
    let app = ingestion(open(&path));
    let db = Connection::open(&path).unwrap();
    db.execute_batch(
        "CREATE TRIGGER set_time AFTER INSERT ON jobs BEGIN
            UPDATE jobs SET accepted_at_unix_ms =
                CASE new.request_id WHEN 'last' THEN 99 ELSE 100 END WHERE id=new.id;
        END;",
    )
    .unwrap();

    db.execute_batch(
        "INSERT INTO jobs(id, request_id, accepted_at_unix_ms) VALUES ('seed', 'seed', 0)",
    )
    .unwrap();
    let high = 1_i64 << 62;
    assert_eq!(
        db.execute(
            "UPDATE sqlite_sequence SET seq=?1 WHERE name='jobs'",
            [high]
        )
        .unwrap(),
        1
    );
    let accept = |id| submit(&app, id, &[("a", b"abc")]).unwrap();
    let first = accept("first");
    let sequence = job_sequence(&db, &first);
    assert!(sequence > high, "sequence {sequence} did not exceed {high}");
    let jobs = [first, accept("second"), accept("last")];
    assert_eq!(
        jobs.each_ref().map(|job| job.accepted_at_unix_ms),
        [100, 100, 99]
    );
    let [first, second, last] = jobs.each_ref().map(|job| job_sequence(&db, job));
    assert!(first < second && second < last, "{first}, {second}, {last}");
}

#[test]
fn job_sequence_is_not_reused_after_deleting_the_newest_job() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("vault");
    let app = ingestion(open(&path));
    submit(&app, "first", &[("a", b"abc")]).unwrap();
    let newest = submit(&app, "newest", &[("a", b"abc")]).unwrap();
    drop(app);
    let db = Connection::open(&path).unwrap();
    let deleted = job_sequence(&db, &newest);
    for sql in [
        "DELETE FROM job_revisions WHERE job_id=?1",
        "DELETE FROM jobs WHERE id=?1",
    ] {
        assert_eq!(db.execute(sql, [newest.job_id.as_str()]).unwrap(), 1);
    }
    drop(db);

    let app = ingestion(open(&path));
    let next = submit(&app, "next", &[("a", b"abc")]).unwrap();
    let db = Connection::open(&path).unwrap();
    let sequence = job_sequence(&db, &next);
    assert!(
        sequence > deleted,
        "{sequence} reused or preceded {deleted}"
    );
}

#[test]
fn replay_leaves_the_job_row_and_table_counts_unchanged() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("vault");
    let app = ingestion(open(&path));
    let db = Connection::open(&path).unwrap();
    let job = submit(&app, "req", &[("a", b"abc"), ("b", b"def")]).unwrap();
    let snapshot = || -> (i64, String, String, i64, [i64; 5]) {
        db.query_row(
            "SELECT sequence, id, request_id, accepted_at_unix_ms,
                    (SELECT count(*) FROM jobs), (SELECT count(*) FROM sources),
                    (SELECT count(*) FROM revisions), (SELECT count(*) FROM job_revisions),
                    (SELECT count(*) FROM originals)
             FROM jobs WHERE id=?1",
            [job.job_id.as_str()],
            |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    [
                        row.get(4)?,
                        row.get(5)?,
                        row.get(6)?,
                        row.get(7)?,
                        row.get(8)?,
                    ],
                ))
            },
        )
        .unwrap()
    };
    let before = snapshot();
    assert_eq!(
        submit(&app, "req", &[("b", b"def"), ("a", b"abc")]).unwrap(),
        job
    );
    assert_eq!(snapshot(), before);
}

fn assert_rejects_job_membership(source_key: &str, expected_code: i32) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("vault");
    let app = ingestion(open(&path));
    let job = submit(&app, "first", &[("a", b"original")]).unwrap();
    let other = submit(&app, "second", &[("a", b"revised"), ("b", b"another")]).unwrap();
    let db = Connection::open(&path).unwrap();
    db.execute_batch("PRAGMA foreign_keys=ON").unwrap();
    let error = db
        .execute(
            "INSERT INTO job_revisions(job_id, source_id, revision_id)
             SELECT ?1, named.id, j.revision_id FROM job_revisions j
             JOIN sources owner ON owner.id=j.source_id
             JOIN sources named ON named.key=?2
             WHERE j.job_id=?3 AND owner.key='a'",
            [job.job_id.as_str(), source_key, other.job_id.as_str()],
        )
        .unwrap_err();
    assert_eq!(error.sqlite_error().unwrap().extended_code, expected_code);
    assert_eq!(app.job(job.job_id.clone()).unwrap(), job);
}

#[test]
fn job_refuses_a_second_revision_of_the_same_source() {
    assert_rejects_job_membership("a", rusqlite::ffi::SQLITE_CONSTRAINT_PRIMARYKEY);
}

#[test]
fn job_refuses_a_revision_belonging_to_another_source() {
    assert_rejects_job_membership("b", rusqlite::ffi::SQLITE_CONSTRAINT_FOREIGNKEY);
}

#[test]
fn vault_refuses_incomplete_job_entries_and_duplicate_request_ids() {
    use rusqlite::ffi::{
        SQLITE_CONSTRAINT_FOREIGNKEY, SQLITE_CONSTRAINT_NOTNULL, SQLITE_CONSTRAINT_UNIQUE,
    };

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("vault");
    let app = ingestion(open(&path));
    let job = submit(&app, "req", &[("a", b"abc")]).unwrap();
    let other = submit(&app, "other", &[("b", b"def")]).unwrap();
    let db = Connection::open(&path).unwrap();
    db.execute_batch("PRAGMA foreign_keys=ON").unwrap();
    for (sql, params, expected) in [
        (
            "INSERT INTO job_revisions(job_id, source_id, revision_id)
             SELECT ?1, source_id, NULL FROM job_revisions WHERE job_id=?2",
            [job.job_id.as_str(), other.job_id.as_str()],
            SQLITE_CONSTRAINT_NOTNULL,
        ),
        (
            "INSERT INTO job_revisions(job_id, source_id, revision_id)
             SELECT ?1, source_id, revision_id FROM job_revisions WHERE job_id=?2",
            ["unused-job", other.job_id.as_str()],
            SQLITE_CONSTRAINT_FOREIGNKEY,
        ),
        (
            "INSERT INTO jobs(id, request_id, accepted_at_unix_ms) VALUES (?1, ?2, 0)",
            ["unused-job", "req"],
            SQLITE_CONSTRAINT_UNIQUE,
        ),
    ] {
        let error = db.execute(sql, params).expect_err(sql);
        assert_eq!(
            error.sqlite_error().unwrap().extended_code,
            expected,
            "{sql}"
        );
    }
    let error = db
        .execute(
            "INSERT INTO jobs(id, request_id, accepted_at_unix_ms) VALUES (NULL, 'fresh', 0)",
            [],
        )
        .expect_err("NULL job ID");
    assert_eq!(
        error.sqlite_error().unwrap().extended_code,
        SQLITE_CONSTRAINT_NOTNULL
    );
}

#[test]
fn identical_content_keeps_each_jobs_own_sources() {
    let dir = tempfile::tempdir().unwrap();
    let app = ingestion(open(&dir.path().join("vault.sqlite")));
    let first = submit(&app, "first", &[("a", b"same"), ("b", b"same")]).unwrap();
    assert_eq!(
        first
            .sources
            .iter()
            .map(|source| source.key.as_str())
            .collect::<Vec<_>>(),
        ["a", "b"]
    );
    assert_eq!(app.job(first.job_id.clone()).unwrap(), first);

    let second = submit(&app, "second", &[("c", b"same")]).unwrap();
    assert_eq!(second.sources.len(), 1);
    assert_eq!(second.sources[0].key.as_str(), "c");
}

#[test]
fn replay_orders_reused_older_sources_by_key() {
    fn contract<S: IngestionStore>(app: &Ingestion<S, impl WorkflowStart>) {
        submit(app, "first", &[("b", b"older")]).unwrap();
        let sources = [("a", &b"new"[..]), ("b", &b"older"[..])];
        let accepted = submit(app, "second", &sources).unwrap();
        assert_eq!(submit(app, "second", &sources).unwrap(), accepted);
    }

    let dir = tempfile::tempdir().unwrap();
    contract(&ingestion(open(&dir.path().join("vault.sqlite"))));
}

#[test]
fn concurrent_first_open_and_replay_converge() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("vault.sqlite");
    let barrier = Barrier::new(2);
    let ids = thread::scope(|scope| {
        let work = || {
            barrier.wait();
            // Unwrap after the barrier: a failed open must not strand the other thread.
            let store = SqliteStore::open(
                &path,
                VaultName::new("work".into()).unwrap(),
                luggage_contracts::model(),
            );
            barrier.wait();
            let app = ingestion(store.unwrap().0);
            submit(&app, "same", &[("a", b"a")]).unwrap().job_id
        };
        let a = scope.spawn(work);
        let b = scope.spawn(work);
        [a.join().unwrap(), b.join().unwrap()]
    });
    assert_eq!(ids[0], ids[1]);
    let mode = Connection::open(&path)
        .unwrap()
        .query_row("PRAGMA journal_mode", [], |row| row.get::<_, String>(0))
        .unwrap();
    assert_eq!(mode, "wal");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            fs::metadata(path).unwrap().permissions().mode() & 0o777,
            0o600
        );
    }
}

#[test]
fn later_source_failure_rolls_back_every_original_and_job() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("vault.sqlite");
    let app = ingestion(open(&path));
    let db = Connection::open(&path).unwrap();
    db.execute_batch(
        "CREATE TRIGGER fail_second BEFORE INSERT ON originals
         WHEN EXISTS (SELECT 1 FROM revisions r JOIN sources s ON s.id=r.source_id
                      WHERE r.id=new.revision_id AND s.key='z')
         BEGIN SELECT RAISE(FAIL, 'private'); END;",
    )
    .unwrap();
    let error = submit(&app, "req", &[("a", b"abc"), ("z", b"fail")]).unwrap_err();
    assert_eq!(
        (error.cause, error.effect),
        ("storage_constraint", EffectStatus::NotApplied)
    );
    assert_eq!(
        error.diagnostic_code,
        Some(rusqlite::ffi::SQLITE_CONSTRAINT_TRIGGER)
    );
    assert_empty_ingestion_tables(&db);
    db.execute_batch("DROP TRIGGER fail_second").unwrap();
    assert!(submit(&app, "req", &[("a", b"abc")]).is_ok());
}

#[test]
fn receipt_failure_rolls_back_every_original_and_job() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("vault.sqlite");
    let app = ingestion(open(&path));
    let db = Connection::open(&path).unwrap();
    db.execute_batch(
        "CREATE TRIGGER remove_entry AFTER INSERT ON job_revisions BEGIN
             DELETE FROM job_revisions WHERE job_id = new.job_id AND source_id = new.source_id;
         END;",
    )
    .unwrap();
    let error = submit(&app, "req", &[("a", b"abc")]).unwrap_err();
    assert_eq!(
        (error.cause, error.effect),
        ("storage_corrupt", EffectStatus::NotApplied)
    );
    assert_empty_ingestion_tables(&db);
}

fn assert_empty_ingestion_tables(db: &Connection) {
    for sql in [
        "SELECT count(*) FROM sources",
        "SELECT count(*) FROM revisions",
        "SELECT count(*) FROM originals",
        "SELECT count(*) FROM jobs",
        "SELECT count(*) FROM job_revisions",
    ] {
        assert_eq!(
            db.query_row(sql, [], |row| row.get::<_, u32>(0)).unwrap(),
            0,
            "{sql}"
        );
    }
}

#[test]
fn busy_writer_does_not_prevent_reads_and_does_not_accept() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("vault.sqlite");
    let app = ingestion(open(&path));
    let first = submit(&app, "first", &[("a", b"abc")]).unwrap();
    let db = Connection::open(&path).unwrap();
    db.execute_batch("BEGIN IMMEDIATE").unwrap();
    assert_eq!(app.job(first.job_id.clone()).unwrap(), first);
    let error = submit(&app, "blocked", &[("b", b"abc")]).unwrap_err();
    assert_eq!(
        (error.cause, error.effect),
        ("storage_busy", EffectStatus::NotApplied)
    );
    assert_eq!(
        db.query_row("SELECT count(*) FROM jobs", [], |row| row.get::<_, u32>(0))
            .unwrap(),
        1
    );
    assert_eq!(
        app.job(JobId::new("missing".into()).unwrap())
            .unwrap_err()
            .code
            .as_str(),
        "job_not_found"
    );
}

#[test]
fn failure_at_real_commit_has_unknown_effect() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("vault.sqlite");
    let app = ingestion(open(&path));
    let db = Connection::open(&path).unwrap();
    db.execute_batch("CREATE TABLE parent (id INTEGER PRIMARY KEY); CREATE TABLE deferred (id INTEGER REFERENCES parent(id) DEFERRABLE INITIALLY DEFERRED); CREATE TRIGGER reject_commit AFTER INSERT ON jobs BEGIN INSERT INTO deferred VALUES (1); END;").unwrap();
    let error = submit(&app, "not-acknowledged", &[("a", b"abc")]).unwrap_err();
    assert_eq!(
        (error.cause, error.retryability.as_str(), error.effect),
        ("storage_constraint", "retryable", EffectStatus::Unknown)
    );
    assert_eq!(
        error.diagnostic_code,
        Some(rusqlite::ffi::SQLITE_CONSTRAINT_FOREIGNKEY)
    );
    db.execute_batch("DROP TRIGGER reject_commit").unwrap();
    let next = submit(&app, "next", &[("a", b"abc")]).unwrap();
    assert_eq!(
        db.query_row("SELECT request_id FROM jobs", [], |row| row
            .get::<_, String>(0))
            .unwrap(),
        next.request_id.as_str()
    );
    assert_eq!(
        db.query_row("SELECT count(*) FROM jobs", [], |row| row.get::<_, u32>(0))
            .unwrap(),
        1
    );
}

#[test]
fn receipt_byte_count_comes_from_the_stored_original() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("vault");
    let app = ingestion(open(&path));
    let job = submit(&app, "req", &[("a", "Grüße".as_bytes())]).unwrap();
    assert_eq!(job.sources[0].bytes, 7);

    let db = Connection::open(&path).unwrap();
    db.execute_batch("UPDATE originals SET original=x'616263'")
        .unwrap();
    assert_eq!(app.job(job.job_id).unwrap().sources[0].bytes, 3);
}

#[test]
fn malformed_stored_jobs_never_produce_a_receipt() {
    for sql in [
        "UPDATE jobs SET request_id=''",
        "UPDATE sources SET key=char(10)",
        "UPDATE revisions SET hash=x'00'",
        "DELETE FROM originals",
        "DELETE FROM job_revisions",
    ] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("vault");
        let app = ingestion(open(&path));
        let job = submit(&app, "req", &[("a", b"abc")]).unwrap();
        let db = Connection::open(&path).unwrap();
        db.execute_batch("PRAGMA ignore_check_constraints=ON")
            .unwrap();
        db.execute_batch(sql).unwrap();
        assert_eq!(
            app.job(job.job_id).unwrap_err().cause,
            "storage_corrupt",
            "{sql}"
        );
    }
}

#[test]
fn a_broken_entry_invalidates_the_entire_receipt() {
    let single: &[(&str, &[u8])] = &[("a", b"abc")];
    let multiple: &[(&str, &[u8])] = &[("a", b"abc"), ("b", b"def")];
    let mut failures = Vec::new();
    for sql in [
        "UPDATE job_revisions SET source_id=(SELECT id FROM sources WHERE key='other')
         WHERE source_id=(SELECT id FROM sources WHERE key='a')",
        "UPDATE revisions SET source_id=999 WHERE source_id=(SELECT id FROM sources WHERE key='a')",
        "DELETE FROM revisions WHERE source_id=(SELECT id FROM sources WHERE key='a')",
        "DELETE FROM originals WHERE revision_id=(SELECT r.id FROM revisions r JOIN sources s ON s.id=r.source_id WHERE s.key='a')",
        "DELETE FROM sources WHERE key='a'",
    ] {
        for sources in [single, multiple] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("vault");
            let app = ingestion(open(&path));
            let job = submit(&app, "req", sources).unwrap();
            let db = Connection::open(&path).unwrap();
            db.execute_batch(
                "PRAGMA foreign_keys=OFF; INSERT INTO sources(key, type) VALUES ('other', 'markdown');",
            )
            .unwrap();
            assert_eq!(db.execute(sql, []).unwrap(), 1, "{sql}");
            for (operation, result) in [
                ("lookup", app.job(job.job_id)),
                ("replay", submit(&app, "req", sources)),
            ] {
                let outcome = result
                    .map(|job| job.sources.len())
                    .map_err(|error| error.cause);
                if outcome != Err("storage_corrupt") {
                    failures.push(format!(
                        "{sql}: {operation} of {} sources returned {outcome:?}",
                        sources.len()
                    ));
                }
            }
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

#[test]
fn orphan_sidecars_are_preserved_without_creating_a_vault() {
    for suffixes in [&["-wal"][..], &["-wal", "-shm"][..], &["-journal"][..]] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("vault");
        for suffix in suffixes {
            fs::write(dir.path().join(format!("vault{suffix}")), suffix).unwrap();
        }
        let result = SqliteStore::open(
            &path,
            VaultName::new("work".into()).unwrap(),
            luggage_contracts::model(),
        );
        assert_eq!(
            result.err().map(|error| error.cause),
            Some("orphaned_vault_sidecars")
        );
        assert!(!path.exists());
        for suffix in suffixes {
            assert_eq!(
                fs::read(dir.path().join(format!("vault{suffix}"))).unwrap(),
                suffix.as_bytes()
            );
        }
    }
}

#[cfg(unix)]
#[test]
fn opens_a_symlink_to_a_vault_but_refuses_a_dangling_symlink() {
    use std::os::unix::fs::symlink;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("vault");
    let link = dir.path().join("link");
    let app = ingestion(open(&path));
    let job = submit(&app, "req", &[("a", b"abc")]).unwrap();
    symlink(&path, &link).unwrap();
    assert_eq!(ingestion(open(&link)).job(job.job_id.clone()).unwrap(), job);
    let dangling = dir.path().join("dangling");
    symlink(dir.path().join("missing"), &dangling).unwrap();
    assert_eq!(
        SqliteStore::open(
            &dangling,
            VaultName::new("work".into()).unwrap(),
            luggage_contracts::model()
        )
        .err()
        .unwrap()
        .cause,
        "vault_not_regular_file"
    );
}

fn leave_pending_wal(path: &Path) -> Connection {
    let db = Connection::open(path).unwrap();
    db.set_db_config(
        rusqlite::config::DbConfig::SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE,
        true,
    )
    .unwrap();
    db
}

#[test]
fn refuses_a_version_one_vault_without_rewriting() {
    for pending in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("vault");
        let wal = dir.path().join("vault-wal");
        let db = Connection::open(&path).unwrap();
        db.execute_batch(include_str!("fixtures/schema-v1.sql"))
            .unwrap();
        db.execute_batch(
            "PRAGMA application_id=0x4c554747;
             PRAGMA user_version=1;
             INSERT INTO vault VALUES (1, 'work', 'sqlite');
             INSERT INTO sources(key) VALUES ('a');
             INSERT INTO revisions(source_id, original, hash) VALUES (
                 1, x'616263', x'ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad'
             );
             INSERT INTO jobs(id, request_id, accepted_at_unix_ms) VALUES ('old', 'req', 0);
             INSERT INTO job_revisions(job_id, revision_id) VALUES ('old', 1);
             PRAGMA journal_mode=WAL;",
        )
        .unwrap();
        drop(db);
        let pending_bytes = pending.then(|| {
            leave_pending_wal(&path)
                .execute_batch("UPDATE jobs SET accepted_at_unix_ms=1")
                .unwrap();
            fs::remove_file(dir.path().join("vault-shm")).unwrap();
            fs::read(&wal).unwrap()
        });
        let main = fs::read(&path).unwrap();

        let error = SqliteStore::open(
            &path,
            VaultName::new("work".into()).unwrap(),
            luggage_contracts::model(),
        )
        .err()
        .expect("version 1 must be refused");
        assert_eq!(error.cause, "unsupported_vault_schema");
        assert_eq!(fs::read(path).unwrap(), main);
        if let Some(bytes) = pending_bytes {
            assert_eq!(fs::read(wal).unwrap(), bytes);
        }
        assert_eq!(
            fs::read_dir(dir.path()).unwrap().count(),
            1 + usize::from(pending)
        );
    }
}

#[test]
fn refused_wal_identities_leave_main_and_sidecars_unchanged() {
    for pending in [false, true] {
        for (foreign, cause) in [(true, "foreign_vault"), (false, "vault_identity_mismatch")] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("vault");
            if foreign {
                Connection::open(&path)
                    .unwrap()
                    .execute_batch("PRAGMA journal_mode=WAL; PRAGMA application_id=42;")
                    .unwrap();
            } else {
                drop(open(&path));
            }
            if pending {
                leave_pending_wal(&path)
                    .execute_batch("CREATE TABLE pending (id INTEGER)")
                    .unwrap();
            }
            let snapshot = || {
                std::array::from_fn::<_, 3, _>(|index| {
                    let file = dir.path().join(["vault", "vault-wal", "vault-shm"][index]);
                    match fs::read(file) {
                        Ok(bytes) => Some(bytes),
                        Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
                        Err(error) => panic!("{error}"),
                    }
                })
            };
            let before = snapshot();
            assert_eq!(
                before[1].as_ref().is_some_and(|wal| !wal.is_empty()),
                pending
            );
            if !pending {
                assert!(before[1].is_none() && before[2].is_none());
            }
            let error = SqliteStore::open(
                &path,
                VaultName::new("other".into()).unwrap(),
                luggage_contracts::model(),
            )
            .err()
            .unwrap();
            assert_eq!(error.cause, cause);
            assert!(
                snapshot() == before,
                "refusal changed main, WAL or SHM: foreign={foreign} pending={pending}"
            );
        }
    }
}

#[test]
fn uri_path_and_pending_wal_are_preserved_on_open() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("vault %?#");
    let wal = dir.path().join("vault %?#-wal");
    drop(open(&path));
    let base = fs::read(&path).unwrap();
    let app = ingestion(open(&path));
    let checkpoint_guard = leave_pending_wal(&path);
    checkpoint_guard
        .execute_batch("BEGIN; SELECT * FROM jobs")
        .unwrap();
    let job = submit(&app, "only-in-wal", &[("a", b"original")]).unwrap();
    drop(app);
    drop(checkpoint_guard);
    assert!(fs::read(&path).unwrap() == base);
    assert!(!fs::read(&wal).unwrap().is_empty());
    assert_eq!(ingestion(open(&path)).job(job.job_id.clone()).unwrap(), job);
}

fn interrupt_checkpoint(dir: &Path) -> AcceptedJob {
    let path = dir.join("vault");
    let mut main = {
        drop(open(&path));
        fs::read(&path).unwrap()
    };
    let app = ingestion(open(&path));
    let guard = leave_pending_wal(&path);
    guard.execute_batch("BEGIN; SELECT * FROM jobs").unwrap();
    let job = submit(&app, "only-in-wal", &[("a", &[42; 32 * 1024])]).unwrap();
    drop(app);
    drop(guard);
    assert!(fs::read(&path).unwrap() == main);

    let wal = fs::read(dir.join("vault-wal")).unwrap();
    let u32_be = |bytes: &[u8]| u32::from_be_bytes(bytes[..4].try_into().unwrap());
    // The WAL header gives the page size. Each frame has a 24-byte header;
    // a nonzero database size marks a commit.
    let page_size = u32_be(&wal[8..]) as usize;
    let frames = wal[32..].chunks_exact(24 + page_size);
    let last_commit = frames
        .clone()
        .rposition(|frame| u32_be(&frame[4..]) != 0)
        .unwrap();
    let page_one = frames
        .take(last_commit + 1)
        .rfind(|frame| u32_be(frame) == 1)
        .unwrap();
    main[..page_size].copy_from_slice(&page_one[24..]);
    assert!(u32_be(&main[28..]) as usize > main.len() / page_size);
    fs::write(&path, main).unwrap();

    let immutable = Connection::open_with_flags(
        format!("file:{}?immutable=1", path.display()),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_URI,
    )
    .unwrap();
    let error = immutable
        .query_row("SELECT name FROM vault", [], |row| row.get::<_, String>(0))
        .unwrap_err();
    assert_eq!(
        error.sqlite_error_code(),
        Some(rusqlite::ErrorCode::DatabaseCorrupt)
    );
    job
}

#[test]
fn opens_vault_after_interrupted_checkpoint() {
    let dir = tempfile::tempdir().unwrap();
    let job = interrupt_checkpoint(dir.path());
    let app = ingestion(open(&dir.path().join("vault")));
    assert_eq!(app.job(job.job_id.clone()).unwrap(), job);
}

#[test]
fn interrupted_checkpoint_leaves_wrong_vault_unchanged() {
    let dir = tempfile::tempdir().unwrap();
    interrupt_checkpoint(dir.path());
    let path = dir.path().join("vault");
    let wal = dir.path().join("vault-wal");
    let snapshot = || [fs::read(&path).unwrap(), fs::read(&wal).unwrap()];
    let before = snapshot();
    let error = SqliteStore::open(
        &path,
        VaultName::new("other".into()).unwrap(),
        luggage_contracts::model(),
    )
    .err()
    .unwrap();
    assert_eq!(error.cause, "vault_identity_mismatch");
    assert!(snapshot() == before);
}

#[test]
fn refuses_truncated_vault_without_wal_without_rewriting() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("vault");
    drop(open(&path));
    let mut main = fs::read(&path).unwrap();
    main.truncate(main.len() / 2);
    fs::write(&path, &main).unwrap();
    assert!(!dir.path().join("vault-wal").exists());
    let error = SqliteStore::open(
        &path,
        VaultName::new("work".into()).unwrap(),
        luggage_contracts::model(),
    )
    .err()
    .unwrap();
    assert_eq!(error.cause, "storage_corrupt");
    assert_eq!(fs::read(path).unwrap(), main);
}

#[test]
fn refuses_truncated_vault_with_partial_wal_without_rewriting() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("vault");
    let wal = dir.path().join("vault-wal");
    let app = ingestion(open(&path));
    submit(&app, "committed", &[("a", &[42; 32 * 1024])]).unwrap();
    drop(app);
    // Write a WAL frame without letting the schema check mask the truncated database.
    leave_pending_wal(&path)
        .execute_batch("PRAGMA user_version=7")
        .unwrap();
    let pending = fs::read(&wal).unwrap();
    assert!(!pending.is_empty());

    let mut main = fs::read(&path).unwrap();
    main.truncate(main.len() / 2);
    fs::write(&path, &main).unwrap();
    let immutable = Connection::open_with_flags(
        format!("file:{}?immutable=1", path.display()),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_URI,
    )
    .unwrap();
    let error = immutable
        .query_row("SELECT name FROM vault", [], |row| row.get::<_, String>(0))
        .unwrap_err();
    assert_eq!(
        error.sqlite_error_code(),
        Some(rusqlite::ErrorCode::DatabaseCorrupt)
    );
    drop(immutable);

    let error = SqliteStore::open(
        &path,
        VaultName::new("work".into()).unwrap(),
        luggage_contracts::model(),
    )
    .err()
    .expect("partial WAL cannot recover the truncated vault");
    assert_eq!(error.cause, "storage_corrupt");
    assert_eq!(fs::read(path).unwrap(), main);
    assert_eq!(fs::read(wal).unwrap(), pending);
}

#[test]
fn all_opens_succeed_during_commits_and_checkpoints() {
    const ROUNDS: usize = 50;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("vault");
    let app = ingestion(open(&path));
    let checkpoint = Connection::open(&path).unwrap();
    let start = Barrier::new(2);
    thread::scope(|scope| {
        let opener = scope.spawn(|| {
            let name = VaultName::new("work".into()).unwrap();
            (0..ROUNDS)
                .filter_map(|_| {
                    start.wait();
                    SqliteStore::open(&path, name.clone(), luggage_contracts::model())
                        .err()
                        .map(|error| error.cause)
                })
                .collect::<Vec<_>>()
        });
        let mut writes_ok = true;
        for i in 0..ROUNDS {
            start.wait();
            writes_ok &= submit(&app, &format!("req-{i}"), &[("a", &[i as u8; 8192])]).is_ok();
            writes_ok &= checkpoint
                .execute_batch("PRAGMA wal_checkpoint(PASSIVE)")
                .is_ok();
        }
        let failures = opener.join().unwrap();
        assert!(writes_ok, "submit or checkpoint failed");
        assert!(
            failures.is_empty(),
            "{} of {ROUNDS} opens failed: {failures:?}",
            failures.len()
        );
    });
}

#[test]
fn refuses_incompatible_changes_in_wal_without_changing_main_or_wal() {
    for (change, cause) in [
        ("PRAGMA user_version=1", "unsupported_vault_schema"),
        ("PRAGMA user_version=2", "unsupported_vault_schema"),
        ("PRAGMA user_version=3", "unsupported_vault_schema"),
        ("PRAGMA user_version=4", "unsupported_vault_schema"),
        ("PRAGMA user_version=5", "unsupported_vault_schema"),
        ("PRAGMA user_version=6", "unsupported_vault_schema"),
        ("PRAGMA user_version=999", "unsupported_vault_schema"),
        ("UPDATE vault SET name='other'", "vault_identity_mismatch"),
        ("PRAGMA application_id=42", "foreign_vault"),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("vault");
        let wal = dir.path().join("vault-wal");
        drop(open(&path));
        let main = fs::read(&path).unwrap();
        leave_pending_wal(&path).execute_batch(change).unwrap();
        let pending = fs::read(&wal).unwrap();
        assert!(!pending.is_empty());
        assert_eq!(
            SqliteStore::open(
                &path,
                VaultName::new("work".into()).unwrap(),
                luggage_contracts::model()
            )
            .err()
            .unwrap()
            .cause,
            cause
        );
        assert_eq!(fs::read(path).unwrap(), main);
        assert!(fs::read(wal).unwrap() == pending);
    }
}

#[test]
fn refuses_foreign_invalid_and_incompatible_files_without_rewriting() {
    let dir = tempfile::tempdir().unwrap();
    let attempt = |path: &Path, name: &str, cause: &str, diagnostic| {
        let before = fs::read(path).unwrap();
        let error = SqliteStore::open(
            path,
            VaultName::new(name.into()).unwrap(),
            luggage_contracts::model(),
        )
        .err()
        .unwrap();
        assert_eq!(error.cause, cause);
        assert_eq!(error.diagnostic_code, diagnostic);
        assert_eq!(fs::read(path).unwrap(), before);
    };
    let invalid = dir.path().join("invalid");
    fs::write(&invalid, b"not SQLite").unwrap();
    attempt(
        &invalid,
        "work",
        "storage_corrupt",
        Some(rusqlite::ffi::SQLITE_NOTADB),
    );
    let path = dir.path().join("vault.sqlite");
    drop(open(&path));
    let db = Connection::open(&path).unwrap();
    db.execute_batch("PRAGMA user_version=999").unwrap();
    drop(db);
    attempt(&path, "work", "unsupported_vault_schema", None);
    assert_eq!(
        SqliteStore::open(
            dir.path(),
            VaultName::new("work".into()).unwrap(),
            luggage_contracts::model()
        )
        .err()
        .unwrap()
        .cause,
        "vault_not_regular_file"
    );
    let missing = dir.path().join("missing/vault.sqlite");
    assert_eq!(
        SqliteStore::open(
            &missing,
            VaultName::new("work".into()).unwrap(),
            luggage_contracts::model()
        )
        .err()
        .unwrap()
        .cause,
        "vault_parent_missing"
    );
}
