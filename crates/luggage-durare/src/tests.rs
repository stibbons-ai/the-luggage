use luggage_application::{Ingestion, IngestionStore, SearchStore, StoreFailure};
use luggage_domain::{LexicalState, Memory, RequestId, SearchQuery, SourceKey, VaultName};
use luggage_markdown::Markdown;
use luggage_sqlite::SqliteStore;

use super::*;

async fn readiness(store: &SqliteStore, id: &JobId) -> LexicalState {
    timeout(Duration::from_secs(5), async {
        loop {
            let lexical = store.job(id).unwrap().lexical();
            if lexical != LexicalState::Pending {
                return lexical;
            }
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("accepted work remained pending")
}

async fn recovered(parent_state: Option<&str>, revision_state: Option<&str>) {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("vault");
    let (store, _) = SqliteStore::open(&path, VaultName::new("work".into()).unwrap()).unwrap();
    let store = Arc::new(store);
    let job = Ingestion::new(store.clone(), |_: &JobId| ())
        .submit(
            RequestId::new("request".into()).unwrap(),
            vec![(
                SourceKey::new("note".into()).unwrap(),
                b"# Title\nDurable needle\n".to_vec(),
            )],
        )
        .unwrap()
        .job_id;
    let revision = store.job_revisions(&job).unwrap()[0];
    if parent_state.is_some() || revision_state.is_some() {
        let pool = open_pool(&path, 1).await.unwrap();
        let provider = Arc::new(SqliteProvider::from_pool(pool.clone()));
        let mut builder = DurableEngine::builder(provider.clone());
        builder
            .app_version(VERSION)
            .executor_id(EXECUTOR)
            .register(JOBS, |_, _: String| async { Ok(()) })
            .register(REVISIONS, |_, _: i64| async { Ok(()) });
        for name in [JOBS, REVISIONS] {
            builder.register_queue(WorkflowQueue::new(name));
        }
        let seed = builder.build().await.unwrap();
        for (state, queue, options) in [
            (parent_state, JOBS, job_options(&job)),
            (revision_state, REVISIONS, revision_options(revision)),
        ] {
            if let Some(state) = state {
                let id = options.workflow_id.clone().unwrap();
                // The seeded row is queued but no fixture runner is launched.
                if queue == JOBS {
                    seed.start::<_, ()>(queue, job.as_str(), options)
                        .await
                        .unwrap();
                } else {
                    seed.start::<_, ()>(queue, revision.get(), options)
                        .await
                        .unwrap();
                }
                provider
                    .set_workflow_status(&id, state, None, None)
                    .await
                    .unwrap();
            }
        }
        pool.close().await;
    }
    let abandoned = CancellationToken::new();
    let workflows = Workflows::launch(path, store.clone(), Markdown, abandoned.clone(), |e| {
        panic!("{e}")
    })
    .await
    .unwrap();
    assert_eq!(readiness(&store, &job).await, LexicalState::Ready);
    let found = store
        .search(&SearchQuery::new("needle".into()).unwrap())
        .unwrap();
    assert_eq!(found.hits.len(), 1);
    assert_eq!(found.hits[0].excerpt, "# Title\nDurable needle\n");
    workflows.shutdown().await;
    assert!(!abandoned.is_cancelled());
}

#[tokio::test]
async fn starts_job_missing_after_acceptance() {
    recovered(None, None).await;
}

#[tokio::test]
async fn replaces_error_job() {
    recovered(Some(STATUS_ERROR), None).await;
}

#[tokio::test]
async fn replaces_error_revision() {
    recovered(None, Some(STATUS_ERROR)).await;
}

#[tokio::test]
async fn resumes_parked_revision() {
    recovered(None, Some(STATUS_MAX_RECOVERY_ATTEMPTS_EXCEEDED)).await;
}

#[tokio::test]
async fn replaces_successful_job_with_missing_pending_child() {
    recovered(Some(STATUS_SUCCESS), None).await;
}

#[tokio::test]
async fn replaces_successful_child_with_pending_vault_effect() {
    recovered(Some(STATUS_SUCCESS), Some(STATUS_SUCCESS)).await;
}

#[tokio::test]
async fn resumes_cancelled_revision() {
    recovered(None, Some(STATUS_CANCELLED)).await;
}

#[tokio::test]
async fn full_disk_does_not_leave_future_commits_in_a_savepoint() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("vault");
    std::fs::File::create(&path).unwrap();
    let pool = open_pool(&path, 1).await.unwrap();
    sqlx::query("CREATE TABLE original(id INTEGER PRIMARY KEY, body BLOB)")
        .execute(&pool)
        .await
        .unwrap();
    let mut connection = pool.acquire().await.unwrap();
    let pages: i64 = sqlx::query_scalar("PRAGMA page_count")
        .fetch_one(&mut *connection)
        .await
        .unwrap();
    sqlx::query(&format!("PRAGMA max_page_count={pages}"))
        .execute(&mut *connection)
        .await
        .unwrap();
    {
        use sqlx::Connection;
        let mut tx = connection.begin().await.unwrap();
        let full = sqlx::query("INSERT INTO original VALUES (1, zeroblob(1048576))")
            .execute(&mut *tx)
            .await
            .unwrap_err();
        assert_eq!(
            full.as_database_error().unwrap().code().as_deref(),
            Some("13")
        );
        assert!(tx.rollback().await.is_err(), "SQLite already rolled back");
    }
    drop(connection);
    for id in [1, 1, 2] {
        let mut tx = pool.begin().await.unwrap();
        if sqlx::query("INSERT INTO original VALUES (?, NULL)")
            .bind(id)
            .execute(&mut *tx)
            .await
            .is_ok()
        {
            tx.commit().await.unwrap();
        } else {
            tx.rollback().await.unwrap();
        }
    }
    pool.close().await;
    let reopened = open_pool(&path, 1).await.unwrap();
    let saved: Vec<i64> = sqlx::query_scalar("SELECT id FROM original ORDER BY id")
        .fetch_all(&reopened)
        .await
        .unwrap();
    assert_eq!(saved, [1, 2]);
}

/// Fails store calls in the scripted order, then behaves like the real vault.
struct Faulty {
    inner: Arc<SqliteStore>,
    revisions: Mutex<Vec<StoreFailure>>,
    complete: Mutex<Vec<StoreFailure>>,
    fail: Mutex<Vec<StoreFailure>>,
}

fn next(script: &Mutex<Vec<StoreFailure>>) -> Result<(), StoreError> {
    match script.lock().unwrap().pop() {
        Some(failure) => Err(StoreError::extract(failure)),
        None => Ok(()),
    }
}

impl ExtractionStore for Faulty {
    fn unfinished_jobs(&self) -> Result<Vec<JobId>, StoreError> {
        self.inner.unfinished_jobs()
    }
    fn job_revisions(&self, job: &JobId) -> Result<Vec<RevisionId>, StoreError> {
        next(&self.revisions)?;
        self.inner.job_revisions(job)
    }
    fn revision_is_pending(&self, id: RevisionId) -> Result<bool, StoreError> {
        self.inner.revision_is_pending(id)
    }
    fn pending_original(&self, id: RevisionId) -> Result<Option<Vec<u8>>, StoreError> {
        self.inner.pending_original(id)
    }
    fn complete_revision(&self, id: RevisionId, memories: &[Memory<'_>]) -> Result<(), StoreError> {
        next(&self.complete)?;
        self.inner.complete_revision(id, memories)
    }
    fn fail_revision(&self, id: RevisionId) -> Result<(), StoreError> {
        next(&self.fail)?;
        self.inner.fail_revision(id)
    }
}

struct Run {
    _root: tempfile::TempDir,
    path: PathBuf,
    store: Arc<SqliteStore>,
    job: JobId,
    workflows: Workflows,
    abandoned: CancellationToken,
    causes: Arc<Mutex<Vec<&'static str>>>,
}

async fn scripted(
    content: &[u8],
    revisions: Vec<StoreFailure>,
    complete: Vec<StoreFailure>,
    fail: Vec<StoreFailure>,
) -> Run {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("vault");
    let (inner, _) = SqliteStore::open(&path, VaultName::new("work".into()).unwrap()).unwrap();
    let store = Arc::new(inner);
    let faulty = Arc::new(Faulty {
        inner: store.clone(),
        revisions: Mutex::new(revisions),
        complete: Mutex::new(complete),
        fail: Mutex::new(fail),
    });
    let causes = Arc::new(Mutex::new(Vec::new()));
    let abandoned = CancellationToken::new();
    let seen = causes.clone();
    let workflows = Workflows::launch(
        path.clone(),
        faulty,
        Markdown,
        abandoned.clone(),
        move |e| seen.lock().unwrap().push(e.cause),
    )
    .await
    .unwrap();
    let job = Ingestion::new(store.clone(), workflows.start_port())
        .submit(
            RequestId::new("request".into()).unwrap(),
            vec![(SourceKey::new("note".into()).unwrap(), content.to_vec())],
        )
        .unwrap()
        .job_id;
    Run {
        _root: root,
        path,
        store,
        job,
        workflows,
        abandoned,
        causes,
    }
}

#[tokio::test]
async fn transient_failures_retry_and_log_each_cause_once() {
    use StoreFailure::{Busy, Full};
    let run = scripted(b"text", vec![Busy], vec![Busy, Full, Full, Full], vec![]).await;
    assert_eq!(readiness(&run.store, &run.job).await, LexicalState::Ready);
    run.workflows.shutdown().await;
    assert_eq!(
        *run.causes.lock().unwrap(),
        ["storage_busy", "storage_full", "storage_busy"]
    );
    assert!(!run.abandoned.is_cancelled());
}

#[tokio::test]
async fn permanent_failures_are_recorded_even_when_recording_fails_first() {
    let run = scripted(&[0xff], vec![], vec![], vec![StoreFailure::Full]).await;
    assert_eq!(readiness(&run.store, &run.job).await, LexicalState::Failed);
    run.workflows.shutdown().await;
    assert_eq!(
        *run.causes.lock().unwrap(),
        ["invalid_original_utf8", "storage_full"]
    );
    assert!(!run.abandoned.is_cancelled());
}

#[tokio::test]
async fn terminal_workflow_errors_signal_abandonment() {
    use StoreFailure::Corrupt;
    for (content, revisions, fail) in [
        (b"text".as_slice(), vec![Corrupt], vec![]),
        (&[0xff], vec![], vec![Corrupt]),
    ] {
        let run = scripted(content, revisions, vec![], fail).await;
        timeout(Duration::from_secs(5), run.abandoned.cancelled())
            .await
            .expect("a body recorded as ERROR went unnoticed");
        assert_eq!(
            run.store.job(&run.job).unwrap().lexical(),
            LexicalState::Pending
        );
        run.workflows.shutdown().await;
    }
}

#[tokio::test]
async fn shutdown_interrupts_endless_retry_and_the_next_launch_finishes() {
    let run = scripted(b"needle", vec![], vec![StoreFailure::Full; 1000], vec![]).await;
    timeout(Duration::from_secs(5), async {
        while run.causes.lock().unwrap().is_empty() {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let begun = std::time::Instant::now();
    run.workflows.shutdown().await;
    assert!(begun.elapsed() < Duration::from_secs(2));
    assert!(!run.abandoned.is_cancelled(), "a stop is not abandonment");
    let next = Workflows::launch(run.path, run.store.clone(), Markdown, run.abandoned, |e| {
        panic!("{e}")
    })
    .await
    .unwrap();
    assert_eq!(readiness(&run.store, &run.job).await, LexicalState::Ready);
    next.shutdown().await;
}
