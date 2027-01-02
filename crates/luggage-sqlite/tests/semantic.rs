use luggage_application::{
    ExtractionStore, Ingestion, IngestionStore, RevisionAttempt, SemanticStore, WorkflowStart,
};
use luggage_contracts::ExtractionFixture;
use luggage_contracts::{CONTRACT_TEXT, NoWorkflowStart, model, semantic_store_contract};
use luggage_domain::{
    DomainError, EffectStatus, EmbeddingModel, JobId, JobState, LexicalState, Memory, RequestId,
    RevisionId, SemanticState, SourceKey, VaultName,
};
use luggage_sqlite::SqliteStore;
use rusqlite::Connection;

fn vault() -> VaultName {
    VaultName::new("test".into()).unwrap()
}

fn submit_note(store: &std::sync::Arc<SqliteStore>, key: &str) -> (JobId, RevisionId) {
    let job = Ingestion::new(store.clone(), NoWorkflowStart)
        .submit(
            RequestId::new(key.into()).unwrap(),
            vec![(
                SourceKey::new(key.into()).unwrap(),
                CONTRACT_TEXT.as_bytes().to_vec(),
            )],
        )
        .unwrap()
        .job_id;
    let revision = store.job_revisions(&job).unwrap()[0];
    (job, revision)
}

#[test]
fn semantic_ready_and_failed_are_durable_and_update_receipts() {
    let scratch = tempfile::tempdir().unwrap();
    let path = scratch.path().join("vault");
    let store = std::sync::Arc::new(SqliteStore::open(&path, vault(), model()).unwrap().0);
    assert!(!store.has_ready_memories().unwrap());
    let (a, a_revision) = submit_note(&store, "a");
    let (b, b_revision) = submit_note(&store, "b");
    let (c, c_revision) = submit_note(&store, "c");
    let (empty, empty_revision) = submit_note(&store, "empty");
    assert!(
        !store.semantic_is_pending(a_revision).unwrap(),
        "extraction is still pending"
    );
    assert!(!store.has_ready_memories().unwrap());
    let at_limit = "ä".repeat(luggage_domain::SearchHit::MAX_HEADING_BYTES / 2);
    for (id, heading, expected) in [
        (a_revision, at_limit.clone(), Some(at_limit.as_str())),
        (b_revision, format!("{at_limit}a"), None),
    ] {
        store
            .finish_fixture(
                RevisionAttempt::first(id),
                &[Memory {
                    text: CONTRACT_TEXT.into(),
                    heading: Some(heading),
                }],
            )
            .unwrap();
        let memory = store.pending_memory(id, 0, 0, 8192).unwrap().unwrap();
        assert_eq!(memory.heading.as_deref(), expected);
    }
    store
        .fail_revision(RevisionAttempt::first(c_revision))
        .unwrap();
    store
        .finish_fixture(RevisionAttempt::first(empty_revision), &[])
        .unwrap();
    assert_eq!(
        store.unfinished_jobs(0, 128).unwrap().jobs,
        [a.clone(), b.clone()]
    );
    assert_eq!(store.job(&a).unwrap().state(), JobState::Accepted);
    assert_eq!(store.job(&empty).unwrap().state(), JobState::Succeeded);
    assert!(!store.has_ready_memories().unwrap());
    semantic_store_contract(store.as_ref(), a_revision, b_revision);
    assert!(store.unfinished_jobs(0, 128).unwrap().jobs.is_empty());
    drop(store);
    let reopened = SqliteStore::open(&path, vault(), model()).unwrap().0;
    let indexed = reopened.job(&a).unwrap();
    assert_eq!(indexed.lexical(), LexicalState::Ready);
    assert_eq!(indexed.semantic(), SemanticState::Ready);
    assert_eq!(indexed.state(), JobState::Succeeded);
    let refused = reopened.job(&b).unwrap();
    assert_eq!(refused.lexical(), LexicalState::Ready);
    assert_eq!(refused.semantic(), SemanticState::Failed);
    assert_eq!(refused.state(), JobState::Failed);
    let failed_extraction = reopened.job(&c).unwrap();
    assert_eq!(failed_extraction.lexical(), LexicalState::Failed);
    assert_eq!(failed_extraction.semantic(), SemanticState::Failed);
}

#[test]
fn unfinished_jobs_page_skips_duplicates_across_the_raw_row_limit() {
    let dir = tempfile::tempdir().unwrap();
    let (store, _) = SqliteStore::open(&dir.path().join("vault"), vault(), model()).unwrap();
    let submit = |id: &str, keys: &[&str]| {
        store
            .submit(
                &RequestId::new(id.into()).unwrap(),
                &JobId::new(id.into()).unwrap(),
                &keys
                    .iter()
                    .enumerate()
                    .map(|(index, key)| luggage_application::PreparedSource {
                        key: SourceKey::new((*key).into()).unwrap(),
                        hash: luggage_domain::ContentHash::new([index as u8; 32]),
                        content: b"needle".to_vec(),
                        kind: luggage_domain::SourceType::Markdown,
                        head_len: 0,
                        index: index as u8,
                    })
                    .collect::<Vec<_>>(),
            )
            .unwrap()
            .job_id
    };
    let first = submit("z", &["first", "second", "third"]);
    let second = submit("a", &["fourth"]);
    let third = submit("m", &["fifth"]);
    let page = store.unfinished_jobs(0, 2).unwrap();
    assert_eq!(page.jobs, [first]);
    let page = store.unfinished_jobs(page.next_after.unwrap(), 2).unwrap();
    assert_eq!(page.jobs, [second, third]);
    let page = store.unfinished_jobs(page.next_after.unwrap(), 2).unwrap();
    assert!(page.jobs.is_empty());
    assert_eq!(page.next_after, None);
}

#[test]
fn resolves_revisions_to_their_earliest_job() {
    let root = tempfile::tempdir().unwrap();
    let (store, _) = SqliteStore::open(&root.path().join("vault"), vault(), model()).unwrap();
    luggage_contracts::revision_job_contract(&store, &store);
}

#[test]
fn retries_reset_failed_stages_and_ignore_a_repeated_request() {
    let scratch = tempfile::tempdir().unwrap();
    let (store, _) = SqliteStore::open(&scratch.path().join("vault"), vault(), model()).unwrap();
    luggage_contracts::retry_contract(&store, &store);
}

#[test]
fn busy_writer_refuses_retry_without_resetting_failures() {
    let scratch = tempfile::tempdir().unwrap();
    let path = scratch.path().join("vault");
    let store = std::sync::Arc::new(SqliteStore::open(&path, vault(), model()).unwrap().0);
    let (job, revision) = submit_note(&store, "note");
    store
        .fail_revision(RevisionAttempt::first(revision))
        .unwrap();
    let failed = store.job(&job).unwrap();
    assert_eq!(failed.state(), JobState::Failed);
    let app = Ingestion::new(store.clone(), NoWorkflowStart);

    let db = Connection::open(&path).unwrap();
    db.execute_batch("BEGIN IMMEDIATE").unwrap();
    let error = app.retry_failed(job.clone()).unwrap_err();
    assert_eq!(
        (error.operation, error.cause, error.effect),
        ("retry", "storage_busy", EffectStatus::NotApplied)
    );
    assert_eq!(store.job(&job).unwrap(), failed);
    assert_eq!(store.revision_retries(revision).unwrap(), 0);

    db.execute_batch("ROLLBACK").unwrap();
    let receipt = app.retry_failed(job).unwrap();
    assert_eq!(
        (receipt.lexical(), receipt.semantic()),
        (LexicalState::Pending, SemanticState::Pending)
    );
    assert_eq!(store.revision_retries(revision).unwrap(), 1);
}

#[test]
fn retry_rolls_back_both_revisions_on_precommit_failures() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("vault");
    let store = std::sync::Arc::new(SqliteStore::open(&path, vault(), model()).unwrap().0);
    let id = Ingestion::new(store.clone(), NoWorkflowStart)
        .submit(
            RequestId::new("retry-rollback".into()).unwrap(),
            ["one", "two"]
                .map(|key| (SourceKey::new(key.into()).unwrap(), b"needle".to_vec()))
                .into(),
        )
        .unwrap()
        .job_id;
    let revisions = store.job_revisions(&id).unwrap();
    for &revision in &revisions {
        store
            .fail_revision(RevisionAttempt::first(revision))
            .unwrap();
    }
    struct RejectRetry;
    impl WorkflowStart for RejectRetry {
        fn start_job(&self, _: &JobId) {
            panic!("unexpected job start");
        }

        fn start_retries(&self, _: &JobId, _: Vec<RevisionAttempt>) {
            panic!("uncommitted retry scheduled");
        }
    }
    let retry = Ingestion::new(store.clone(), RejectRetry);
    let db = Connection::open(&path).unwrap();
    for (trigger, cause) in [
        (
            "AFTER UPDATE OF retries ON revisions WHEN NEW.id=2 BEGIN UPDATE jobs SET request_id='bad id'; END",
            "storage_corrupt",
        ),
        (
            "BEFORE UPDATE OF retries ON revisions WHEN NEW.id=2 BEGIN SELECT RAISE(ABORT,'abort second reset'); END",
            "storage_constraint",
        ),
    ] {
        db.execute_batch(&format!("CREATE TRIGGER reject_retry {trigger}"))
            .unwrap();
        let error = retry.retry_failed(id.clone()).unwrap_err();
        assert_eq!(
            (error.operation, error.effect, error.cause),
            ("retry", EffectStatus::NotApplied, cause)
        );
        let receipt = store.job(&id).unwrap();
        assert_eq!(receipt.state(), JobState::Failed);
        for (source, &revision) in receipt.sources.iter().zip(&revisions) {
            assert_eq!(store.revision_retries(revision).unwrap(), 0);
            assert_eq!(
                (source.lexical, source.semantic),
                (LexicalState::Failed, SemanticState::Failed)
            );
        }
        db.execute_batch("DROP TRIGGER reject_retry").unwrap();
    }
}

#[test]
fn schema_rejects_semantic_readiness_inconsistent_with_extraction() {
    let scratch = tempfile::tempdir().unwrap();
    let path = scratch.path().join("vault");
    let store = std::sync::Arc::new(SqliteStore::open(&path, vault(), model()).unwrap().0);
    let (job, revision) = submit_note(&store, "note");
    let db = Connection::open(path).unwrap();
    for (lexical, semantic) in [("failed", "pending"), ("pending", "ready")] {
        let error = db
            .execute(
                "UPDATE revisions SET lexical=?1, semantic=?2 WHERE id=?3",
                rusqlite::params![lexical, semantic, revision.get()],
            )
            .unwrap_err();
        assert_eq!(
            error.sqlite_error().unwrap().extended_code,
            rusqlite::ffi::SQLITE_CONSTRAINT_CHECK,
            "{lexical}/{semantic}"
        );
    }
    let receipt = store.job(&job).unwrap();
    assert_eq!(receipt.lexical(), LexicalState::Pending);
    assert_eq!(receipt.semantic(), SemanticState::Pending);
}

#[test]
fn failed_semantic_commits_report_unknown_and_can_be_replayed() {
    let scratch = tempfile::tempdir().unwrap();
    let path = scratch.path().join("vault");
    let store = std::sync::Arc::new(SqliteStore::open(&path, vault(), model()).unwrap().0);
    let db = Connection::open(path).unwrap();
    db.execute_batch(
        "CREATE TABLE deferred (revision_id INTEGER REFERENCES revisions(id) DEFERRABLE INITIALLY DEFERRED);",
    )
    .unwrap();
    for (key, state) in [
        ("ready", SemanticState::Ready),
        ("failed", SemanticState::Failed),
    ] {
        let (job, revision) = submit_note(&store, key);
        store
            .finish_fixture(
                RevisionAttempt::first(revision),
                &[Memory {
                    text: "note".into(),
                    heading: None,
                }],
            )
            .unwrap();
        db.execute_batch(
            "CREATE TRIGGER fault AFTER UPDATE OF semantic ON revisions
             BEGIN INSERT INTO deferred VALUES (-1); END;",
        )
        .unwrap();

        let mark = || {
            if state == SemanticState::Ready {
                store.mark_semantic_ready(RevisionAttempt::first(revision))
            } else {
                store.mark_semantic_failed(RevisionAttempt::first(revision))
            }
        };
        let error = DomainError::from(mark().unwrap_err());
        assert_eq!(
            (error.cause, error.effect),
            ("storage_constraint", EffectStatus::Unknown),
            "{key}"
        );
        assert_eq!(store.job(&job).unwrap().semantic(), SemanticState::Pending);

        db.execute_batch("DROP TRIGGER fault").unwrap();
        mark().unwrap();
        assert_eq!(store.job(&job).unwrap().semantic(), state);
    }
}

#[test]
fn broken_source_reference_is_not_a_completed_revision() {
    let scratch = tempfile::tempdir().unwrap();
    let path = scratch.path().join("vault");
    let store = std::sync::Arc::new(SqliteStore::open(&path, vault(), model()).unwrap().0);
    let (job, revision) = submit_note(&store, "note");
    store
        .finish_fixture(
            RevisionAttempt::first(revision),
            &[Memory {
                text: "note".into(),
                heading: None,
            }],
        )
        .unwrap();
    Connection::open(path)
        .unwrap()
        .execute("DELETE FROM originals", [])
        .unwrap();
    let error = store.pending_memory(revision, 0, 0, 1024).err().unwrap();
    assert_eq!(
        luggage_domain::DomainError::from(error).cause,
        "storage_corrupt"
    );
    let error = store
        .mark_semantic_ready(RevisionAttempt::first(revision))
        .unwrap_err();
    assert_eq!(
        luggage_domain::DomainError::from(error).cause,
        "storage_corrupt"
    );
    assert_eq!(
        luggage_domain::DomainError::from(store.job(&job).unwrap_err()).cause,
        "storage_corrupt"
    );
}

#[test]
fn refuses_other_models_and_version_three_without_rewriting() {
    let scratch = tempfile::tempdir().unwrap();
    let path = scratch.path().join("vault");
    let first = SqliteStore::open(&path, vault(), model()).unwrap().0;
    let id = first.vault_id();
    drop(first);
    let reopened = SqliteStore::open(&path, vault(), model()).unwrap().0;
    assert_eq!(reopened.vault_id(), id);
    drop(reopened);
    assert_ne!(
        SqliteStore::open(&scratch.path().join("replacement"), vault(), model())
            .unwrap()
            .0
            .vault_id(),
        id
    );
    let original = std::fs::read(&path).unwrap();
    let pin = model();
    for other in [
        EmbeddingModel::new("different:1", pin.digest(), 2, "", ""),
        EmbeddingModel::new(
            pin.name(),
            "sha256:1111111111111111111111111111111111111111111111111111111111111111",
            2,
            "",
            "",
        ),
        EmbeddingModel::new(pin.name(), pin.digest(), 3, "", ""),
        EmbeddingModel::new(pin.name(), pin.digest(), 2, "other", ""),
        EmbeddingModel::new(pin.name(), pin.digest(), 2, "", "other"),
    ] {
        let error = SqliteStore::open(&path, vault(), other.unwrap())
            .err()
            .unwrap();
        assert_eq!(error.cause, "embedding_model_mismatch");
        assert_eq!(std::fs::read(&path).unwrap(), original);
    }
    Connection::open(&path)
        .unwrap()
        .execute_batch("PRAGMA user_version=3")
        .unwrap();
    let old = std::fs::read(&path).unwrap();
    assert_eq!(
        SqliteStore::open(&path, vault(), model())
            .err()
            .unwrap()
            .cause,
        "unsupported_vault_schema"
    );
    assert_eq!(std::fs::read(&path).unwrap(), old);
}

#[test]
fn a_hole_in_memory_positions_is_corruption_not_the_end() {
    let scratch = tempfile::tempdir().unwrap();
    let path = scratch.path().join("vault");
    let store = std::sync::Arc::new(SqliteStore::open(&path, vault(), model()).unwrap().0);
    let (_, revision) = submit_note(&store, "note");
    let memory = |text: &'static str| Memory {
        text: text.into(),
        heading: None,
    };
    store
        .finish_fixture(
            RevisionAttempt::first(revision),
            &[memory("one"), memory("two")],
        )
        .unwrap();
    let db = Connection::open(path).unwrap();
    db.execute("DELETE FROM memories WHERE position=0", [])
        .unwrap();
    for offset in [0, 1] {
        let error = store
            .pending_memory(revision, 0, offset, 1024)
            .err()
            .unwrap();
        assert_eq!(DomainError::from(error).cause, "storage_corrupt");
    }
    db.execute("DELETE FROM memories", []).unwrap();
    let error = store.pending_memory(revision, 0, 1, 1024).err().unwrap();
    assert_eq!(DomainError::from(error).cause, "storage_corrupt");
}
