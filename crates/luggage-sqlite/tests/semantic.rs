use luggage_application::{ExtractionStore, Ingestion, IngestionStore, SemanticStore};
use luggage_contracts::{CONTRACT_TEXT, model, semantic_store_contract};
use luggage_domain::{
    EmbeddingModel, JobState, LexicalState, Memory, RequestId, SemanticState, SourceKey, VaultName,
};
use luggage_sqlite::SqliteStore;
use rusqlite::Connection;

fn vault() -> VaultName {
    VaultName::new("test".into()).unwrap()
}

#[test]
fn semantic_ready_and_failed_are_durable_and_update_receipts() {
    let scratch = tempfile::tempdir().unwrap();
    let path = scratch.path().join("vault");
    let store = std::sync::Arc::new(SqliteStore::open(&path, vault(), model()).unwrap().0);
    let app = Ingestion::new(store.clone(), |_: &luggage_domain::JobId| {});
    let submit = |request: &str| {
        app.submit(
            RequestId::new(request.into()).unwrap(),
            vec![(
                SourceKey::new(request.into()).unwrap(),
                CONTRACT_TEXT.as_bytes().to_vec(),
            )],
        )
        .unwrap()
        .job_id
    };
    let a = submit("a");
    let b = submit("b");
    let c = submit("c");
    let empty = submit("empty");
    let revision = |id| store.job_revisions(id).unwrap()[0];
    let (a_revision, b_revision, c_revision, empty_revision) =
        (revision(&a), revision(&b), revision(&c), revision(&empty));
    assert!(
        !store.semantic_is_pending(a_revision).unwrap(),
        "extraction is still pending"
    );
    let at_limit = "ä".repeat(luggage_domain::LexicalHit::MAX_HEADING_BYTES / 2);
    for (id, heading, expected) in [
        (a_revision, at_limit.clone(), Some(at_limit.as_str())),
        (b_revision, format!("{at_limit}a"), None),
    ] {
        store
            .complete_revision(
                id,
                &[Memory {
                    text: CONTRACT_TEXT,
                    heading: Some(heading),
                }],
            )
            .unwrap();
        let memory = store.pending_memory(id, 0, 0, 8192).unwrap().unwrap();
        assert_eq!(memory.heading.as_deref(), expected);
    }
    store.fail_revision(c_revision).unwrap();
    store.complete_revision(empty_revision, &[]).unwrap();
    assert_eq!(store.unfinished_jobs().unwrap(), [a.clone(), b.clone()]);
    assert_eq!(store.job(&a).unwrap().state(), JobState::Accepted);
    assert_eq!(store.job(&empty).unwrap().state(), JobState::Succeeded);
    semantic_store_contract(store.as_ref(), a_revision, b_revision);
    assert!(store.unfinished_jobs().unwrap().is_empty());
    drop(app);
    drop(store);
    let reopened = SqliteStore::open(&path, vault(), model()).unwrap().0;
    let indexed = reopened.job(&a).unwrap();
    assert_eq!(indexed.lexical(), LexicalState::Ready);
    assert_eq!(indexed.semantic(), SemanticState::Ready);
    assert_eq!(indexed.state(), JobState::Succeeded);
    let refused = reopened.job(&b).unwrap();
    assert_eq!(refused.lexical(), LexicalState::Ready);
    assert_eq!(refused.semantic(), SemanticState::Failed);
    assert_eq!(refused.state(), JobState::Accepted);
    let failed_extraction = reopened.job(&c).unwrap();
    assert_eq!(failed_extraction.lexical(), LexicalState::Failed);
    assert_eq!(failed_extraction.semantic(), SemanticState::Failed);
}

#[test]
fn broken_source_reference_is_not_a_completed_revision() {
    let scratch = tempfile::tempdir().unwrap();
    let path = scratch.path().join("vault");
    let store = std::sync::Arc::new(SqliteStore::open(&path, vault(), model()).unwrap().0);
    let job = Ingestion::new(store.clone(), |_: &luggage_domain::JobId| {})
        .submit(
            RequestId::new("request".into()).unwrap(),
            vec![(SourceKey::new("note".into()).unwrap(), b"note".to_vec())],
        )
        .unwrap();
    let revision = store.job_revisions(&job.job_id).unwrap()[0];
    store
        .complete_revision(
            revision,
            &[Memory {
                text: "note",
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
    let error = store.mark_semantic_ready(revision).unwrap_err();
    assert_eq!(
        luggage_domain::DomainError::from(error).cause,
        "storage_corrupt"
    );
    assert_eq!(
        luggage_domain::DomainError::from(store.job(&job.job_id).unwrap_err()).cause,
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
