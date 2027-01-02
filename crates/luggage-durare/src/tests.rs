use std::{
    fs,
    sync::atomic::{AtomicUsize, Ordering::Relaxed},
};

use luggage_application::{
    Ingestion, IngestionStore, ReciprocalRankFusion, Search, SearchStrategy, SemanticMemory,
    SemanticStoreError, StoreError, StoreFailure, VectorStore,
};
use luggage_contracts::{ExtractionFixture, NoWorkflowStart};
use luggage_domain::{
    LexicalState, Memory, RequestId, SearchFilters, SearchLimit, SearchQuery, SourceKey, VaultName,
};
use luggage_markdown::Markdown;
use luggage_sqlite::SqliteStore;

use super::*;

#[tokio::test]
async fn semantic_waits_for_vector_confirmation_and_then_finishes() {
    use luggage_contracts::{FakeEmbedder, FakeVectorStore};
    use luggage_domain::{JobState, SemanticState};

    let dir = tempfile::tempdir().unwrap();
    let store = open_store(&dir.path().join("vault"));
    let vectors = FakeVectorStore::default();
    let held = vectors.hold_next_upsert();
    let peers = Arc::new(SemanticPeers::new(
        FakeEmbedder::default(),
        vectors,
        luggage_contracts::model(),
    ));
    let workflows = Workflows::launch(
        location(&store),
        store.clone(),
        Markdown,
        &peers,
        CancellationToken::new(),
        |error| panic!("{error}"),
    )
    .await
    .unwrap();
    let job = Ingestion::new(store.clone(), workflows.start_port())
        .submit(
            RequestId::new("hold-vector".into()).unwrap(),
            vec![(SourceKey::new("note".into()).unwrap(), b"needle".to_vec())],
        )
        .unwrap()
        .job_id;
    held.entered.recv_timeout(Duration::from_secs(5)).unwrap();
    let receipt = store.job(&job).unwrap();
    assert_eq!(receipt.lexical(), LexicalState::Ready);
    assert_eq!(receipt.semantic(), SemanticState::Pending);
    assert_eq!(receipt.state(), JobState::Accepted);
    held.release.send(()).unwrap();
    timeout(Duration::from_secs(5), async {
        while store.job(&job).unwrap().state() != JobState::Succeeded {
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    workflows.shutdown().await;
}

#[tokio::test]
async fn lost_semantic_commit_acknowledgement_retries_the_mark_without_reembedding() {
    use luggage_application::{EmbedError, Embedder};
    use luggage_contracts::{FakeEmbedder, FakeVectorStore};
    use luggage_domain::{EffectStatus, JobState, SemanticState};

    struct CountedEmbedder(FakeEmbedder, Arc<AtomicUsize>);
    impl Embedder for CountedEmbedder {
        fn embed_query(&self, _: &str, _: std::time::Instant) -> Result<Vec<f32>, EmbedError> {
            unreachable!("indexing only")
        }

        fn count_tokens(&self, input: &str) -> Result<usize, EmbedError> {
            self.0.count_tokens(input)
        }

        fn embed(&self, inputs: &[&str]) -> Result<Vec<Vec<f32>>, EmbedError> {
            self.1.fetch_add(inputs.len(), Relaxed);
            self.0.embed(inputs)
        }
    }

    for (refused, state, job_state, expected_embeds) in [
        (None, SemanticState::Ready, JobState::Succeeded, 1),
        (
            Some("needle".into()),
            SemanticState::Failed,
            JobState::Failed,
            8,
        ),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let store = open_store(&dir.path().join("vault"));
        let faulty = Arc::new(Faulty {
            semantic_marks: Some(AtomicUsize::new(0)),
            ..Faulty::new(store.clone())
        });
        let embeds = Arc::new(AtomicUsize::new(0));
        let peers = Arc::new(SemanticPeers::new(
            CountedEmbedder(
                FakeEmbedder {
                    refused,
                    ..FakeEmbedder::default()
                },
                embeds.clone(),
            ),
            FakeVectorStore::default(),
            luggage_contracts::model(),
        ));
        let (send, mut seen) = tokio::sync::mpsc::unbounded_channel();
        let workflows = Workflows::launch(
            location(&store),
            faulty.clone(),
            Markdown,
            &peers,
            CancellationToken::new(),
            move |error| {
                if error.operation == "semantic" {
                    send.send((error.cause, error.effect)).unwrap();
                }
            },
        )
        .await
        .unwrap();
        let job = Ingestion::new(store.clone(), workflows.start_port())
            .submit(
                RequestId::new("lost-ack".into()).unwrap(),
                vec![(SourceKey::new("note".into()).unwrap(), b"needle".to_vec())],
            )
            .unwrap()
            .job_id;
        let marks = faulty.semantic_marks.as_ref().unwrap();
        timeout(Duration::from_secs(15), async {
            assert_eq!(
                seen.recv().await,
                Some(("storage_io", EffectStatus::Unknown))
            );
            assert_eq!(store.job(&job).unwrap().semantic(), state);
            while marks.load(Relaxed) < 2 {
                sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("lost acknowledgement did not retry the semantic mark");
        workflows.shutdown().await;
        let receipt = store.job(&job).unwrap();
        assert_eq!((receipt.semantic(), receipt.state()), (state, job_state));
        assert_eq!(marks.load(Relaxed), 2);
        assert_eq!(embeds.load(Relaxed), expected_embeds);
    }
}

#[tokio::test]
async fn revision_fails_on_eight_consecutive_refusals() {
    use luggage_application::{EmbedError, Embedder};
    use luggage_contracts::FakeVectorStore;
    use luggage_domain::SemanticState;
    use std::{
        collections::VecDeque,
        sync::atomic::{AtomicUsize, Ordering},
    };

    struct Script(Arc<AtomicUsize>, Mutex<VecDeque<EmbedError>>);
    impl Embedder for Script {
        fn embed_query(&self, _: &str, _: std::time::Instant) -> Result<Vec<f32>, EmbedError> {
            unreachable!("indexing only")
        }

        fn count_tokens(&self, input: &str) -> Result<usize, EmbedError> {
            Ok(input.len())
        }

        fn embed(&self, inputs: &[&str]) -> Result<Vec<Vec<f32>>, EmbedError> {
            self.0.fetch_add(1, Ordering::Relaxed);
            if let Some(error) = self.1.lock().unwrap().pop_front() {
                return Err(error);
            }
            Ok(vec![vec![1.0, 0.0]; inputs.len()])
        }
    }

    let mut interrupted = vec![EmbedError::InputRefused; 8];
    interrupted.insert(4, EmbedError::Connect);
    let mut context_limit = vec![EmbedError::InputRefused; 7];
    context_limit.push(EmbedError::ContextLimit);
    let mut cases = tokio::task::JoinSet::new();
    for (script, permanent) in [
        (vec![EmbedError::InputRefused; 7], None),
        (interrupted, None),
        (context_limit, Some("embedding_context_limit")),
        (
            vec![EmbedError::InputRefused; 8],
            Some("embedding_input_refused"),
        ),
    ]
    .into_iter()
    .chain(
        [
            EmbedError::Timeout,
            EmbedError::Transport,
            EmbedError::Http,
            EmbedError::ReplyTooLarge,
            EmbedError::ReplyTruncated,
            EmbedError::ReplyInvalid,
            EmbedError::ModelMissing,
            EmbedError::ModelDigest,
            EmbedError::VectorCount,
            EmbedError::VectorDimensions,
            EmbedError::VectorNonFinite,
            EmbedError::Tokenizer,
        ]
        .map(|error| (vec![error; 8], None)),
    ) {
        cases.spawn(async move {
            let dir = tempfile::tempdir().unwrap();
            let store = open_store(&dir.path().join("vault"));
            let expected = if permanent.is_some() {
                SemanticState::Failed
            } else {
                SemanticState::Ready
            };
            let expected_attempts = script.len() + usize::from(permanent.is_none());
            let (send, mut seen) = tokio::sync::mpsc::unbounded_channel();
            let attempts = Arc::new(AtomicUsize::new(0));
            let peers = Arc::new(SemanticPeers::new(
                Script(attempts.clone(), Mutex::new(script.into())),
                FakeVectorStore::default(),
                luggage_contracts::model(),
            ));
            let workflows = Workflows::launch(
                location(&store),
                store.clone(),
                Markdown,
                &peers,
                CancellationToken::new(),
                move |error| send.send((error.cause, error.retryability)).unwrap(),
            )
            .await
            .unwrap();
            let started = Instant::now();
            let job = Ingestion::new(store.clone(), workflows.start_port())
                .submit(
                    RequestId::new("refusal-streak".into()).unwrap(),
                    vec![(SourceKey::new("note".into()).unwrap(), b"needle".to_vec())],
                )
                .unwrap()
                .job_id;
            let actual = timeout(Duration::from_secs(30), async {
                loop {
                    let state = store.job(&job).unwrap().semantic();
                    if state != SemanticState::Pending {
                        break state;
                    }
                    sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .unwrap();
            let elapsed = started.elapsed();
            workflows.shutdown().await;
            assert_eq!(
                (actual, attempts.load(Ordering::Relaxed)),
                (expected, expected_attempts)
            );
            if let Some(cause) = permanent {
                assert!(
                    elapsed >= Duration::from_millis(6_350),
                    "{cause} reached failed state after {elapsed:?}"
                );
            }
            let mut failures = Vec::new();
            while let Ok((cause, retryability)) = seen.try_recv() {
                if retryability == luggage_domain::Retryability::Permanent {
                    failures.push(cause);
                }
            }
            assert_eq!(failures, permanent.into_iter().collect::<Vec<_>>());
        });
    }
    while let Some(result) = cases.join_next().await {
        result.unwrap();
    }
}

#[tokio::test]
async fn refused_input_fails_only_its_revision() {
    use luggage_contracts::{FakeEmbedder, FakeVectorStore};
    use luggage_domain::{JobState, SemanticState};

    let dir = tempfile::tempdir().unwrap();
    let store = open_store(&dir.path().join("vault"));
    let peers = Arc::new(SemanticPeers::new(
        FakeEmbedder {
            refused: Some("bad input".into()),
            ..FakeEmbedder::default()
        },
        FakeVectorStore::default(),
        luggage_contracts::model(),
    ));
    let (send, mut seen) = tokio::sync::mpsc::unbounded_channel();
    let workflows = Workflows::launch(
        location(&store),
        store.clone(),
        Markdown,
        &peers,
        CancellationToken::new(),
        move |error| send.send(error.cause).unwrap(),
    )
    .await
    .unwrap();
    let id = Ingestion::new(store.clone(), workflows.start_port())
        .submit(
            RequestId::new("refused".into()).unwrap(),
            [("a", "bad input"), ("b", "good note"), ("c", " \n")]
                .map(|(key, content)| {
                    (
                        SourceKey::new(key.into()).unwrap(),
                        content.as_bytes().to_vec(),
                    )
                })
                .into(),
        )
        .unwrap()
        .job_id;
    timeout(Duration::from_secs(15), async {
        assert_eq!(seen.recv().await, Some("embedding_input_refused"));
        assert_ne!(
            store.job(&id).unwrap().sources[0].semantic,
            SemanticState::Failed
        );
        loop {
            let receipt = store.job(&id).unwrap();
            if receipt.semantic() == SemanticState::Failed {
                assert_eq!(receipt.state(), JobState::PartiallySucceeded);
                assert_eq!(
                    receipt
                        .sources
                        .iter()
                        .map(|source| source.semantic)
                        .collect::<Vec<_>>(),
                    [
                        SemanticState::Failed,
                        SemanticState::Ready,
                        SemanticState::Ready
                    ],
                );
                break;
            }
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    workflows.shutdown().await;
}

#[tokio::test]
async fn unsplittable_input_fails_its_revision() {
    use luggage_application::{EmbedError, Embedder, MAX_EMBEDDING_TOKENS};
    use luggage_contracts::{FakeEmbedder, FakeVectorStore};
    use luggage_domain::{Retryability, SemanticState};

    struct OversizedInput(FakeEmbedder);

    impl Embedder for OversizedInput {
        fn embed_query(&self, _: &str, _: std::time::Instant) -> Result<Vec<f32>, EmbedError> {
            unreachable!("indexing only")
        }

        fn count_tokens(&self, input: &str) -> Result<usize, EmbedError> {
            if input.starts_with("huge") {
                Ok(MAX_EMBEDDING_TOKENS + 1)
            } else {
                self.0.count_tokens(input)
            }
        }

        fn embed(&self, inputs: &[&str]) -> Result<Vec<Vec<f32>>, EmbedError> {
            self.0.embed(inputs)
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let store = open_store(&dir.path().join("vault"));
    let peers = Arc::new(SemanticPeers::new(
        OversizedInput(FakeEmbedder::default()),
        FakeVectorStore::default(),
        luggage_contracts::model(),
    ));
    let (send, mut seen) = tokio::sync::mpsc::unbounded_channel();
    let workflows = Workflows::launch(
        location(&store),
        store.clone(),
        Markdown,
        &peers,
        CancellationToken::new(),
        move |error| send.send((error.cause, error.retryability)).unwrap(),
    )
    .await
    .unwrap();
    let job = Ingestion::new(store.clone(), workflows.start_port())
        .submit(
            RequestId::new("unsplittable".into()).unwrap(),
            vec![(SourceKey::new("huge".into()).unwrap(), b"x".to_vec())],
        )
        .unwrap()
        .job_id;
    let state = timeout(Duration::from_secs(10), async {
        loop {
            let state = store.job(&job).unwrap().semantic();
            if state != SemanticState::Pending {
                break state;
            }
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    workflows.shutdown().await;
    assert_eq!(
        state.expect("unsplittable input left the revision pending"),
        SemanticState::Failed
    );
    let mut diagnostics = Vec::new();
    while let Ok(event) = seen.try_recv() {
        diagnostics.push(event);
    }
    assert_eq!(
        diagnostics,
        [("embedding_input_unsplittable", Retryability::Permanent)]
    );
}

#[test]
fn semantic_retry_delay_caps_at_thirty_seconds() {
    let delay = (0..20).fold(Duration::from_millis(50), |delay, _| {
        work::semantic_delay(delay)
    });
    assert_eq!(delay, Duration::from_secs(30));
}

#[tokio::test]
async fn semantic_diagnostics_distinguish_read_and_write_effects() {
    use luggage_application::{
        MissingPoints, Point, PointId, VectorError, VectorReadError, VectorStore,
    };
    use luggage_contracts::FakeEmbedder;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[derive(Default)]
    struct VectorTimeouts {
        reads: AtomicUsize,
        writes: AtomicUsize,
    }

    impl VectorStore for VectorTimeouts {
        fn search(
            &self,
            _: luggage_application::VectorSearch<'_>,
            _: std::time::Instant,
        ) -> Result<Vec<luggage_application::VectorMatch>, VectorError> {
            unreachable!("indexing only")
        }

        fn missing(&self, ids: &[PointId]) -> Result<MissingPoints, VectorReadError> {
            if self.reads.fetch_add(1, Ordering::Relaxed) < 2 {
                return Err(VectorError::Timeout.into());
            }
            Ok(MissingPoints {
                ids: ids.to_vec(),
                losses: 0,
            })
        }

        fn upsert(&self, _: &[Point]) -> Result<(), VectorError> {
            if self.writes.fetch_add(1, Ordering::Relaxed) < 2 {
                return Err(VectorError::Timeout);
            }
            Ok(())
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let store = open_store(&dir.path().join("vault"));
    let peers = Arc::new(SemanticPeers::new(
        FakeEmbedder::default(),
        VectorTimeouts::default(),
        luggage_contracts::model(),
    ));
    let events = Arc::new(Mutex::new(Vec::new()));
    let recorded = events.clone();
    let workflows = Workflows::launch(
        location(&store),
        store.clone(),
        Markdown,
        &peers,
        CancellationToken::new(),
        move |error| {
            recorded
                .lock()
                .unwrap()
                .push((error.operation, error.cause, error.effect))
        },
    )
    .await
    .unwrap();
    let job = Ingestion::new(store.clone(), workflows.start_port())
        .submit(
            RequestId::new("diagnostics".into()).unwrap(),
            vec![(SourceKey::new("note".into()).unwrap(), b"needle".to_vec())],
        )
        .unwrap()
        .job_id;
    timeout(Duration::from_secs(5), async {
        while store.job(&job).unwrap().state() != luggage_domain::JobState::Succeeded {
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        *events.lock().unwrap(),
        [
            ("vector_missing", "vector_timeout", EffectStatus::NotApplied),
            ("vector_upsert", "vector_timeout", EffectStatus::Unknown),
        ]
    );
    workflows.shutdown().await;
}

#[tokio::test]
async fn empty_and_failed_extraction_finish_without_peer_calls() {
    use luggage_contracts::{FakeEmbedder, FakeVectorStore};
    use luggage_domain::SemanticState;
    use std::sync::atomic::Ordering;

    let dir = tempfile::tempdir().unwrap();
    let store = open_store(&dir.path().join("vault"));
    let embedder = FakeEmbedder::default();
    let vectors = FakeVectorStore::default();
    embedder.outage.store(true, Ordering::Relaxed);
    vectors.outage.store(true, Ordering::Relaxed);
    let peers = Arc::new(SemanticPeers::new(
        embedder,
        vectors,
        luggage_contracts::model(),
    ));
    let (send, mut seen) = tokio::sync::mpsc::unbounded_channel();
    let workflows = Workflows::launch(
        location(&store),
        store.clone(),
        Markdown,
        &peers,
        CancellationToken::new(),
        move |error| send.send(error.cause).unwrap(),
    )
    .await
    .unwrap();
    let job = Ingestion::new(store.clone(), workflows.start_port())
        .submit(
            RequestId::new("no-input".into()).unwrap(),
            [("empty", b" \n".as_slice()), ("invalid", &[0xff])]
                .map(|(key, raw)| (SourceKey::new(key.into()).unwrap(), raw.to_vec()))
                .into(),
        )
        .unwrap()
        .job_id;
    let (path, identity) = store.location();
    let pool = open_pool(path, identity, 1).await.unwrap();
    timeout(Duration::from_secs(5), async {
        loop {
            let finished: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM workflow_status WHERE name='semantic' AND status='SUCCESS'",
            )
            .fetch_one(&pool)
            .await
            .unwrap();
            if finished == 2 {
                break;
            }
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    let receipt = store.job(&job).unwrap();
    assert_eq!(receipt.sources[0].semantic, SemanticState::Ready);
    assert_eq!(receipt.sources[1].semantic, SemanticState::Failed);
    assert_eq!(seen.try_recv().unwrap(), "invalid_original_utf8");
    assert!(seen.try_recv().is_err());
    workflows.shutdown().await;
}

#[tokio::test]
async fn reconciliation_recovers_a_missing_parent_with_mixed_pending_sources() {
    use luggage_application::Extraction;
    use luggage_domain::JobState;

    for extracted in [0, 1] {
        let dir = tempfile::tempdir().unwrap();
        let store = open_store(&dir.path().join("vault"));
        let job = Ingestion::new(store.clone(), NoWorkflowStart)
            .submit(
                RequestId::new("mixed".into()).unwrap(),
                vec![
                    (
                        SourceKey::new("a".into()).unwrap(),
                        b"# Note\nfirst".to_vec(),
                    ),
                    (
                        SourceKey::new("b".into()).unwrap(),
                        b"# Note\nsecond".to_vec(),
                    ),
                ],
            )
            .unwrap()
            .job_id;
        let revisions = store.job_revisions(&job).unwrap();
        Extraction::new(store.as_ref(), &Markdown)
            .run(RevisionAttempt::first(revisions[extracted]))
            .unwrap();
        let peers = test_peers();
        let workflows = Workflows::launch(
            location(&store),
            store.clone(),
            Markdown,
            &peers,
            CancellationToken::new(),
            |error| panic!("{error}"),
        )
        .await
        .unwrap();
        let result = timeout(Duration::from_secs(5), async {
            while store.job(&job).unwrap().state() != JobState::Succeeded {
                sleep(Duration::from_millis(20)).await;
            }
        })
        .await;
        workflows.shutdown().await;
        assert!(result.is_ok(), "source {extracted} was already extracted");
    }
}

#[tokio::test]
async fn collection_loss_is_reported_once_only_if_ready_memories_exist() {
    check_collection_loss(CollectionLoss::BetweenJobs).await;
}

#[tokio::test]
async fn failed_ready_memory_query_does_not_consume_collection_loss() {
    check_collection_loss(CollectionLoss::FailedReadyMemoryQuery).await;
}

#[tokio::test]
async fn collection_losses_at_final_check_and_replay_share_one_diagnostic() {
    check_collection_loss(CollectionLoss::FinalCheckAndReplay).await;
}

enum CollectionLoss {
    BetweenJobs,
    FailedReadyMemoryQuery,
    FinalCheckAndReplay,
}

async fn check_collection_loss(case: CollectionLoss) {
    use luggage_contracts::{FakeEmbedder, FakeVectorStore};
    use luggage_domain::JobState;

    #[derive(Debug, PartialEq)]
    enum Injection {
        Disarmed,
        BeforeFinalCheck,
        BeforeReplayLookup,
        Complete,
    }

    struct Vectors {
        inner: Arc<FakeVectorStore>,
        injection: Arc<Mutex<Injection>>,
    }

    impl VectorStore for Vectors {
        fn search(
            &self,
            _: luggage_application::VectorSearch<'_>,
            _: std::time::Instant,
        ) -> Result<Vec<luggage_application::VectorMatch>, luggage_application::VectorError>
        {
            unreachable!("indexing only")
        }

        fn missing(
            &self,
            ids: &[luggage_application::PointId],
        ) -> Result<luggage_application::MissingPoints, luggage_application::VectorReadError>
        {
            let mut injection = self.injection.lock().unwrap();
            let next = match (&*injection, ids.is_empty()) {
                (Injection::BeforeFinalCheck, true) => Some(Injection::BeforeReplayLookup),
                (Injection::BeforeReplayLookup, false) => Some(Injection::Complete),
                _ => None,
            };
            if let Some(next) = next {
                self.inner.lose_collection();
                *injection = next;
            }
            self.inner.missing(ids)
        }

        fn upsert(
            &self,
            points: &[luggage_application::Point],
        ) -> Result<(), luggage_application::VectorError> {
            self.inner.upsert(points)
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let store = open_store(&dir.path().join("vault"));
    let vectors = Arc::new(FakeVectorStore::default());
    let injection = Arc::new(Mutex::new(Injection::Disarmed));
    let peers = Arc::new(SemanticPeers::new(
        FakeEmbedder::default(),
        Vectors {
            inner: vectors.clone(),
            injection: injection.clone(),
        },
        luggage_contracts::model(),
    ));
    let events = Arc::new(Mutex::new(Vec::new()));
    let recorded = events.clone();
    let faulty = Arc::new(Faulty::new(store.clone()));
    let workflows = Workflows::launch(
        location(&store),
        faulty.clone(),
        Markdown,
        &peers,
        CancellationToken::new(),
        move |error| {
            recorded.lock().unwrap().push((
                error.code,
                error.cause,
                error.effect,
                error.retryability,
            ))
        },
    )
    .await
    .unwrap();
    let app = Ingestion::new(store.clone(), workflows.start_port());
    for (request, keys) in [("first", ["a", "b"]), ("second", ["c", "d"])] {
        let job = app
            .submit(
                RequestId::new(request.into()).unwrap(),
                keys.into_iter()
                    .take(if matches!(case, CollectionLoss::BetweenJobs) {
                        keys.len()
                    } else {
                        1
                    })
                    .map(|key| {
                        (
                            SourceKey::new(key.into()).unwrap(),
                            b"# Note\nneedle".to_vec(),
                        )
                    })
                    .collect(),
            )
            .unwrap()
            .job_id;
        timeout(Duration::from_secs(5), async {
            while store.job(&job).unwrap().state() != JobState::Succeeded {
                sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
        if request == "first" {
            assert!(
                events.lock().unwrap().is_empty(),
                "first use of a new vault"
            );
            if matches!(case, CollectionLoss::FailedReadyMemoryQuery) {
                faulty
                    .ready_memory_queries
                    .lock()
                    .unwrap()
                    .push(StoreFailure::Io);
            }
            if matches!(case, CollectionLoss::FinalCheckAndReplay) {
                *injection.lock().unwrap() = Injection::BeforeFinalCheck;
            } else {
                vectors.lose_collection();
            }
        }
    }
    workflows.shutdown().await;
    if matches!(case, CollectionLoss::FinalCheckAndReplay) {
        assert_eq!(*injection.lock().unwrap(), Injection::Complete);
    }
    let mut expected = Vec::new();
    if matches!(case, CollectionLoss::FailedReadyMemoryQuery) {
        expected.push((
            ErrorCode::StorageFailed,
            "storage_io",
            EffectStatus::NotApplied,
            Retryability::Retryable,
        ));
    }
    expected.push((
        ErrorCode::VectorStoreFailed,
        "vector_collection_missing",
        EffectStatus::NotApplied,
        Retryability::Retryable,
    ));
    assert_eq!(*events.lock().unwrap(), expected);
}

fn open_store(path: &Path) -> Arc<SqliteStore> {
    Arc::new(
        SqliteStore::open(
            path,
            VaultName::new("work".into()).unwrap(),
            luggage_contracts::model(),
        )
        .unwrap()
        .0,
    )
}

fn test_peers() -> Arc<SemanticPeers> {
    Arc::new(SemanticPeers::new(
        luggage_contracts::FakeEmbedder::default(),
        luggage_contracts::FakeVectorStore::default(),
        luggage_contracts::model(),
    ))
}

fn location(store: &SqliteStore) -> (PathBuf, (u64, u64)) {
    let (path, identity) = store.location();
    (path.to_owned(), identity)
}

#[tokio::test]
async fn pool_rejects_replaced_vault_on_new_connection() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("vault");
    let store = open_store(&path);
    let (path, identity) = location(&store);
    let pool = open_pool(&path, identity, 2).await.unwrap();
    let mut held = pool.acquire().await.unwrap();
    let mut later = pool.acquire().await.unwrap();
    for connection in [&mut held, &mut later] {
        for (pragma, expected) in [
            ("synchronous", 2),
            ("fullfsync", 1),
            ("foreign_keys", 1),
            ("busy_timeout", 7000),
        ] {
            let actual: i64 = sqlx::query_scalar(&format!("PRAGMA {pragma}"))
                .fetch_one(&mut **connection)
                .await
                .unwrap();
            assert_eq!(actual, expected, "{pragma}");
        }
    }
    later.close().await.unwrap();

    let wal = dir.path().join("vault-wal");
    for suffix in ["", "-wal", "-shm"] {
        fs::rename(
            dir.path().join(format!("vault{suffix}")),
            dir.path().join(format!("displaced{suffix}")),
        )
        .unwrap();
    }
    let scratch = dir.path().join("scratch");
    let mut replacement = sqlx::SqliteConnection::connect_with(
        &SqliteConnectOptions::new()
            .filename(&scratch)
            .create_if_missing(true)
            .journal_mode(sqlx::sqlite::SqliteJournalMode::Wal),
    )
    .await
    .unwrap();
    sqlx::query("CREATE TABLE sentinel(x)")
        .execute(&mut replacement)
        .await
        .unwrap();
    // Copy before SQLite checkpoints on close; the copies have no open handles.
    fs::copy(&scratch, &path).unwrap();
    assert!(fs::copy(dir.path().join("scratch-wal"), &wal).unwrap() > 0);
    replacement.close().await.unwrap();
    let main_before = fs::read(&path).unwrap();
    let wal_before = fs::read(&wal).unwrap();

    assert!(matches!(
        pool.acquire().await,
        Err(sqlx::Error::PoolTimedOut)
    ));
    assert!(
        fs::read(&path).unwrap() == main_before,
        "replacement main file changed"
    );
    assert!(
        fs::read(&wal).expect("replacement WAL disappeared") == wal_before,
        "replacement WAL changed"
    );
    drop(held);
}

struct Held {
    entered: tokio::sync::mpsc::UnboundedSender<u8>,
    release: Mutex<std::sync::mpsc::Receiver<()>>,
}

impl Held {
    fn enter(&self, witness: u8) {
        let _ = self.entered.send(witness);
        let _ = self.release.lock().unwrap().recv();
    }
}

impl luggage_application::MemoryExtractor for Held {
    fn extract<'a>(
        &self,
        original: &'a str,
        kind: luggage_domain::SourceType,
        key: &SourceKey,
    ) -> Box<dyn Iterator<Item = Memory<'a>> + 'a> {
        self.enter(original.as_bytes()[0]);
        Markdown.extract(original, kind, key)
    }
}

#[tokio::test]
async fn only_two_revisions_extract_at_once() {
    let dir = tempfile::tempdir().unwrap();
    let store = open_store(&dir.path().join("vault"));
    let (entered, mut arrivals) = tokio::sync::mpsc::unbounded_channel();
    let (release, permits) = std::sync::mpsc::channel();
    let peers = test_peers();
    let workflows = Workflows::launch(
        location(&store),
        store.clone(),
        Held {
            entered,
            release: Mutex::new(permits),
        },
        &peers,
        CancellationToken::new(),
        |_| (),
    )
    .await
    .unwrap();
    let job = Ingestion::new(store.clone(), workflows.start_port())
        .submit(
            RequestId::new("bounded".into()).unwrap(),
            ["a", "b", "c"]
                .map(|key| (SourceKey::new(key.into()).unwrap(), key.as_bytes().to_vec()))
                .into(),
        )
        .unwrap();

    let mut seen = [0; 3];
    for arrival in &mut seen[..2] {
        *arrival = timeout(Duration::from_secs(5), arrivals.recv())
            .await
            .unwrap()
            .unwrap();
    }
    let premature = timeout(Duration::from_secs(1), arrivals.recv()).await;
    assert!(
        premature.is_err(),
        "third extraction entered before release: {premature:?}"
    );
    release.send(()).unwrap();
    seen[2] = timeout(Duration::from_secs(5), arrivals.recv())
        .await
        .unwrap()
        .unwrap();
    seen.sort_unstable();
    assert_eq!(seen, *b"abc");
    drop(release);
    assert_eq!(readiness(&store, &job.job_id).await, LexicalState::Ready);
    workflows.shutdown().await;
}

#[tokio::test]
async fn native_queues_cap_durable_claims_and_local_workers() {
    let dir = tempfile::tempdir().unwrap();
    let store = open_store(&dir.path().join("vault"));
    let peers = test_peers();
    let workflows = Workflows::launch(
        location(&store),
        store.clone(),
        Markdown,
        &peers,
        CancellationToken::new(),
        |error| panic!("{error}"),
    )
    .await
    .unwrap();
    let (path, identity) = store.location();
    let pool = open_pool(path, identity, 1).await.unwrap();
    let caps: Vec<(String, Option<i64>, i64)> =
        sqlx::query_as("SELECT name, concurrency, worker_concurrency FROM queues ORDER BY name")
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(
        caps,
        [(REVISIONS, 2), (JOBS, 1), (SEMANTIC, 2)].map(|(name, cap)| (
            name.to_owned(),
            Some(cap),
            cap
        ))
    );
    workflows.shutdown().await;
}

#[tokio::test]
async fn recovered_jobs_use_one_slot() {
    recovered_stage_uses_slots(JOBS, 1).await;
}

#[tokio::test]
async fn recovered_extractions_use_two_slots() {
    recovered_stage_uses_slots(REVISIONS, 2).await;
}

#[tokio::test]
async fn recovered_indexing_uses_two_slots() {
    recovered_stage_uses_slots(SEMANTIC, 2).await;
}

async fn recovered_stage_uses_slots(stage: &str, slots: usize) {
    use luggage_application::{EmbedError, Embedder, Extraction, MemoryExtractor};
    use luggage_contracts::FakeEmbedder;
    use luggage_domain::JobState;

    struct RecoveryExtractor(Option<Held>);
    impl MemoryExtractor for RecoveryExtractor {
        fn extract<'a>(
            &self,
            original: &'a str,
            kind: luggage_domain::SourceType,
            key: &SourceKey,
        ) -> Box<dyn Iterator<Item = Memory<'a>> + 'a> {
            match &self.0 {
                Some(held) => held.extract(original, kind, key),
                None => Markdown.extract(original, kind, key),
            }
        }
    }

    struct HeldEmbedder(Held, FakeEmbedder);
    impl Embedder for HeldEmbedder {
        fn count_tokens(&self, input: &str) -> Result<usize, EmbedError> {
            self.1.count_tokens(input)
        }

        fn embed(&self, inputs: &[&str]) -> Result<Vec<Vec<f32>>, EmbedError> {
            self.0.enter(0);
            self.1.embed(inputs)
        }

        fn embed_query(&self, _: &str, _: std::time::Instant) -> Result<Vec<f32>, EmbedError> {
            unreachable!("indexing only")
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let store = open_store(&dir.path().join("vault"));
    let (path, identity) = store.location();
    let pool = open_pool(path, identity, 1).await.unwrap();
    let (seed, _) = seed_engine(&pool).await;
    let ingestion = Ingestion::new(store.clone(), NoWorkflowStart);
    let mut jobs = Vec::new();
    for key in ["a", "b", "c"] {
        let job = ingestion
            .submit(
                RequestId::new(key.into()).unwrap(),
                vec![(SourceKey::new(key.into()).unwrap(), key.as_bytes().to_vec())],
            )
            .unwrap()
            .job_id;
        let attempt = RevisionAttempt::first(store.job_revisions(&job).unwrap()[0]);
        if stage != REVISIONS {
            Extraction::new(store.as_ref(), &Markdown)
                .run(attempt)
                .unwrap();
        }
        match stage {
            JOBS => {
                // No reconciliation member reads: the vault work is already complete.
                store.mark_semantic_ready(attempt).unwrap();
                seed.start::<_, ()>(JOBS, job.as_str(), job_options(&job))
                    .await
                    .unwrap();
            }
            REVISIONS => {
                seed.start::<_, ()>(REVISIONS, attempt.id.get(), revision_options(attempt))
                    .await
                    .unwrap();
            }
            SEMANTIC => {
                seed.start::<_, ()>(SEMANTIC, attempt.id.get(), semantic_options(attempt))
                    .await
                    .unwrap();
            }
            _ => unreachable!(),
        }
        jobs.push(job);
    }
    drop(seed);
    assert_eq!(
        sqlx::query(
            "UPDATE workflow_status SET status='PENDING', executor_id='local', queue_name=NULL"
        )
        .execute(&pool)
        .await
        .unwrap()
        .rows_affected(),
        3
    );

    let (entered, mut arrivals) = tokio::sync::mpsc::unbounded_channel();
    let (release, permits) = std::sync::mpsc::channel();
    let mut held = Some(Held {
        entered,
        release: Mutex::new(permits),
    });
    let faulty = Arc::new(Faulty {
        member_hold: if stage == JOBS { held.take() } else { None },
        ..Faulty::new(store.clone())
    });
    let peers = if stage == SEMANTIC {
        Arc::new(SemanticPeers::new(
            HeldEmbedder(held.take().unwrap(), FakeEmbedder::default()),
            luggage_contracts::FakeVectorStore::default(),
            luggage_contracts::model(),
        ))
    } else {
        test_peers()
    };
    let workflows = Workflows::launch(
        location(&store),
        faulty,
        RecoveryExtractor(held),
        &peers,
        CancellationToken::new(),
        |error| panic!("{error}"),
    )
    .await
    .unwrap();

    for _ in 0..slots {
        timeout(Duration::from_secs(5), arrivals.recv())
            .await
            .expect("recovered workflow did not enter the stage")
            .unwrap();
    }
    let premature = timeout(Duration::from_secs(1), arrivals.recv()).await;
    drop(release);
    assert!(
        premature.is_err(),
        "{stage} exceeded {slots} recovery slots"
    );
    for _ in slots..3 {
        timeout(Duration::from_secs(5), arrivals.recv())
            .await
            .expect("recovered workflow did not enter after release")
            .unwrap();
    }
    timeout(Duration::from_secs(5), async {
        while sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM workflow_status WHERE name=? AND status='SUCCESS'",
        )
        .bind(stage)
        .fetch_one(&pool)
        .await
        .unwrap()
            != 3
            || jobs
                .iter()
                .any(|job| store.job(job).unwrap().state() != JobState::Succeeded)
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("recovered workflows did not all succeed");
    workflows.shutdown().await;
}

#[tokio::test]
async fn native_job_and_extraction_claims_stay_bounded_across_restart() {
    use std::{
        io::Read,
        process::{Command, Stdio},
    };

    const BACKLOG: i64 = 6;
    const CHILD: &str = "LUGGAGE_TEST_NATIVE_CLAIM_VAULT";
    const QUEUE: &str = "LUGGAGE_TEST_NATIVE_CLAIM_QUEUE";
    if let Some(path) = std::env::var_os(CHILD) {
        let store = open_store(Path::new(&path));
        let (release, gate) = std::sync::mpsc::channel::<()>();
        let gate = Some(Mutex::new(gate));
        let (member_gate, extraction_gate) = if std::env::var(QUEUE).unwrap() == JOBS {
            (gate, None)
        } else {
            (None, gate)
        };
        std::thread::spawn(move || {
            // The parent closes stdin to drain; SIGKILL leaves durable claims untouched.
            let _ = std::io::stdin().read_exact(&mut [0]);
            drop(release);
        });
        let held = Arc::new(Faulty {
            member_gate,
            extraction_gate,
            ..Faulty::new(store.clone())
        });
        let peers = test_peers();
        let workflows = Workflows::launch(
            location(&store),
            held,
            Markdown,
            &peers,
            CancellationToken::new(),
            |error| panic!("{error}"),
        )
        .await
        .unwrap();
        timeout(Duration::from_secs(10), async {
            while !store.unfinished_jobs(0, 128).unwrap().jobs.is_empty() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("held native backlog did not drain");
        workflows.shutdown().await;
        return;
    }

    for (queue, workers) in [(JOBS, 1), (REVISIONS, 2)] {
        let root = tempfile::tempdir().unwrap();
        let store = open_store(&root.path().join("vault"));
        let (path, identity) = store.location();
        let pool = open_pool(path, identity, 1).await.unwrap();
        let (seed, _) = seed_engine(&pool).await;
        let ingestion = Ingestion::new(store.clone(), NoWorkflowStart);
        let mut jobs = Vec::new();
        for i in 0..BACKLOG {
            let key = format!("held-{i}");
            let job = ingestion
                .submit(
                    RequestId::new(key.clone()).unwrap(),
                    vec![(SourceKey::new(key).unwrap(), b"needle".to_vec())],
                )
                .unwrap()
                .job_id;
            if queue == JOBS {
                seed.start::<_, ()>(JOBS, job.as_str(), job_options(&job))
                    .await
                    .unwrap();
            } else {
                let id = store.job_revisions(&job).unwrap()[0];
                seed.start::<_, ()>(
                    REVISIONS,
                    id.get(),
                    revision_options(RevisionAttempt::first(id)),
                )
                .await
                .unwrap();
            }
            jobs.push(job);
        }
        drop(seed);

        let launch = || {
            Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "tests::native_job_and_extraction_claims_stay_bounded_across_restart",
                ])
                .env(CHILD, path)
                .env(QUEUE, queue)
                .stdin(Stdio::piped())
                .spawn()
                .unwrap()
        };
        let pool = &pool;
        let wait_for_claims = |after| async move {
            let mut observed: (i64, i64, i64) = (0, 0, 0);
            timeout(Duration::from_secs(8), async {
                loop {
                    observed = sqlx::query_as(
                        "SELECT count(*) FILTER (WHERE status='PENDING'),
                                count(*) FILTER (WHERE status='ENQUEUED'),
                                coalesce(sum(recovery_attempts), 0)
                         FROM workflow_status WHERE queue_name=?",
                    )
                    .bind(queue).fetch_one(pool).await.unwrap();
                    assert!(observed.0 <= workers, "{queue}: {observed:?}, cap {workers}");
                    if (observed.0, observed.1) == (workers, BACKLOG - workers)
                        && observed.2 >= after
                    {
                        return observed.2;
                    }
                    tokio::task::yield_now().await;
                }
            }).await.unwrap_or_else(|_| panic!(
                "{queue}: expected ({workers}, {}) with recovery count >= {after}, saw {observed:?}",
                BACKLOG - workers,
            ))
        };

        let mut child = launch();
        let before = wait_for_claims(0).await;
        child.kill().unwrap();
        assert!(!child.wait().unwrap().success());

        let mut child = launch();
        wait_for_claims(before + workers).await;
        drop(child.stdin.take());
        assert!(child.wait().unwrap().success());
        assert!(
            jobs.iter()
                .all(|job| store.job(job).unwrap().state() == luggage_domain::JobState::Succeeded)
        );
    }
}

#[tokio::test]
async fn stopped_native_dispatch_signals_abandonment() {
    let run = scripted(b"text", vec![], vec![], vec![]).await;
    assert_eq!(readiness(&run.store, &run.job).await, LexicalState::Ready);
    run.workflows.start.0.engine.deactivate();
    timeout(Duration::from_secs(1), run.abandoned.cancelled())
        .await
        .unwrap();
    run.workflows.shutdown().await;
}

#[tokio::test]
async fn panicked_start_signals_abandonment() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("vault");
    let store = open_store(&path);
    let vault = location(&store);
    let abandoned = CancellationToken::new();
    let peers = test_peers();
    let workflows = Workflows::launch(vault, store, Markdown, &peers, abandoned.clone(), |_| {
        panic!("start callback panic")
    })
    .await
    .unwrap();
    let mut db = sqlx::SqliteConnection::connect_with(&SqliteConnectOptions::new().filename(path))
        .await
        .unwrap();
    sqlx::query(
        "CREATE TRIGGER reject_start BEFORE INSERT ON workflow_status
        BEGIN SELECT RAISE(ABORT, 'start rejected'); END",
    )
    .execute(&mut db)
    .await
    .unwrap();
    workflows
        .start_port()
        .start_job(&JobId::new("panic".into()).unwrap());
    timeout(Duration::from_secs(2), abandoned.cancelled())
        .await
        .unwrap();
    assert!(workflows.start.0.starting.lock().unwrap().is_empty());
    workflows.shutdown().await;
}

#[tokio::test]
async fn semantic_store_failures_never_fail_a_revision() {
    let dir = tempfile::tempdir().unwrap();
    let store = open_store(&dir.path().join("vault"));
    let faulty = Arc::new(Faulty {
        semantic_reads: Mutex::new(vec![Some(StoreFailure::Corrupt), None]),
        ..Faulty::new(store.clone())
    });
    let (send, mut seen) = tokio::sync::mpsc::unbounded_channel();
    let abandoned = CancellationToken::new();
    let peers = test_peers();
    let workflows = Workflows::launch(
        location(&store),
        faulty,
        Markdown,
        &peers,
        abandoned.clone(),
        move |error| send.send(error.cause).unwrap(),
    )
    .await
    .unwrap();
    let id = Ingestion::new(store.clone(), workflows.start_port())
        .submit(
            RequestId::new("semantic-store-failure".into()).unwrap(),
            vec![(SourceKey::new("note".into()).unwrap(), b"needle".to_vec())],
        )
        .unwrap()
        .job_id;
    timeout(Duration::from_secs(5), async {
        assert_eq!(seen.recv().await, Some("workflow_blocking_task_failed"));
        assert_eq!(seen.recv().await, Some("storage_corrupt"));
        loop {
            let receipt = store.job(&id).unwrap();
            if receipt.state() == luggage_domain::JobState::Succeeded {
                break;
            }
            assert_eq!(receipt.semantic(), luggage_domain::SemanticState::Pending);
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    assert!(!abandoned.is_cancelled());
    workflows.shutdown().await;
}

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

async fn seed_engine(pool: &SqlitePool) -> (DurableEngine, Arc<SqliteProvider>) {
    let provider = Arc::new(SqliteProvider::from_pool(pool.clone()));
    let mut builder = DurableEngine::builder(provider.clone());
    builder
        .app_version(VERSION)
        .executor_id(EXECUTOR)
        .register(JOBS, |_, _: String| async { Ok(()) })
        .register(REVISIONS, |_, _: i64| async { Ok(()) })
        .register(SEMANTIC, |_, _: i64| async { Ok(()) });
    for name in [JOBS, REVISIONS, SEMANTIC] {
        builder.register_queue(WorkflowQueue::new(name));
    }
    (builder.build().await.unwrap(), provider)
}

#[tokio::test]
async fn reconciles_semantic_only_work_without_scheduling_extraction() {
    for state in [
        None,
        Some(STATUS_ERROR),
        Some(STATUS_SUCCESS),
        Some(STATUS_CANCELLED),
        Some(STATUS_MAX_RECOVERY_ATTEMPTS_EXCEEDED),
        Some(STATUS_PENDING),
    ] {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("vault");
        let store = open_store(&path);
        let id = Ingestion::new(store.clone(), NoWorkflowStart)
            .submit(
                RequestId::new("reconcile-semantic".into()).unwrap(),
                vec![(SourceKey::new("note".into()).unwrap(), b"needle".to_vec())],
            )
            .unwrap()
            .job_id;
        let revision = store.job_revisions(&id).unwrap()[0];
        luggage_application::Extraction::new(store.as_ref(), &Markdown)
            .run(RevisionAttempt::first(revision))
            .unwrap();
        let (path, identity) = store.location();
        let pool = open_pool(path, identity, 1).await.unwrap();
        if let Some(state) = state {
            let (engine, _) = seed_engine(&pool).await;
            engine
                .start::<_, ()>(
                    SEMANTIC,
                    revision.get(),
                    semantic_options(RevisionAttempt::first(revision)),
                )
                .await
                .unwrap();
            sqlx::query("UPDATE workflow_status SET status=?, executor_id='', queue_name=NULL")
                .bind(state)
                .execute(&pool)
                .await
                .unwrap();
        }
        let peers = test_peers();
        let workflows = Workflows::launch(
            location(&store),
            store.clone(),
            Markdown,
            &peers,
            CancellationToken::new(),
            |error| panic!("{error}"),
        )
        .await
        .unwrap();
        timeout(Duration::from_secs(5), async {
            while store.job(&id).unwrap().semantic() == luggage_domain::SemanticState::Pending {
                sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(
            store.job(&id).unwrap().state(),
            luggage_domain::JobState::Succeeded,
            "{state:?}"
        );
        let names: Vec<String> = sqlx::query_scalar("SELECT name FROM workflow_status")
            .fetch_all(&pool)
            .await
            .unwrap();
        assert_eq!(names, [SEMANTIC], "{state:?}");
        workflows.shutdown().await;
    }
}

async fn recovered(parent_state: Option<&str>, revision_state: Option<&str>) {
    seeded_recovery(parent_state, revision_state, None, None).await;
}

async fn seeded_recovery(
    parent_state: Option<&str>,
    revision_state: Option<&str>,
    mutate: Option<&str>,
    reject: Option<(&str, Option<bool>)>,
) {
    seeded_recovery_at(
        parent_state,
        revision_state,
        mutate,
        reject.map(|(cause, child)| StartupRefusal::Workflow(cause, child)),
        false,
        RecoveryProof::ParentAndChild,
    )
    .await;
}

enum StartupRefusal<'a> {
    Workflow(&'a str, Option<bool>),
    Read {
        read: ParkedRead,
        fault: Option<StoreFailure>,
        operation: &'static str,
        has_job: bool,
        has_revision: bool,
    },
}

#[derive(Clone, Copy, Debug)]
enum ParkedRead {
    JobRevisions,
    RevisionJob,
    RevisionRetries,
    RevisionIsPending,
    SemanticIsPending,
}

impl ParkedRead {
    fn script(self, faulty: &Faulty) -> &Mutex<Vec<Option<StoreFailure>>> {
        match self {
            Self::JobRevisions => &faulty.revisions,
            Self::RevisionJob => &faulty.revision_job_reads,
            Self::RevisionRetries => &faulty.retry_reads,
            Self::RevisionIsPending => &faulty.revision_pending_reads,
            Self::SemanticIsPending => &faulty.semantic_pending_reads,
        }
    }
}

enum RecoveryProof {
    ParentAndChild,
    ChildOnly,
    NativeAttempts(i64),
}

async fn seeded_recovery_at(
    parent_state: Option<&str>,
    revision_state: Option<&str>,
    mutate: Option<&str>,
    reject: Option<StartupRefusal<'_>>,
    indexing_only: bool,
    proof: RecoveryProof,
) {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("vault");
    let store = open_store(&path);
    let job = Ingestion::new(store.clone(), NoWorkflowStart)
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
    if indexing_only {
        luggage_application::Extraction::new(store.as_ref(), &Markdown)
            .run(RevisionAttempt::first(revision))
            .unwrap();
    }
    let receipt_before = store.job(&job).unwrap();
    let prelaunch_refusal = matches!(
        reject,
        Some(
            StartupRefusal::Workflow("workflow_identity_incompatible", _)
                | StartupRefusal::Read { .. }
        )
    );
    if parent_state.is_some() || revision_state.is_some() {
        let (path, identity) = store.location();
        let pool = open_pool(path, identity, 1).await.unwrap();
        let (seed, provider) = seed_engine(&pool).await;
        for (state, queue, options) in [
            (parent_state, JOBS, job_options(&job)),
            (
                revision_state,
                REVISIONS,
                revision_options(RevisionAttempt::first(revision)),
            ),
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
                // Terminal transitions normally require a claim; seed state without a runner.
                assert_eq!(
                    sqlx::query("UPDATE workflow_status SET status=? WHERE workflow_uuid=?")
                        .bind(state)
                        .bind(&id)
                        .execute(&pool)
                        .await
                        .unwrap()
                        .rows_affected(),
                    1
                );
                assert_eq!(
                    provider
                        .get_workflow_status(&id)
                        .await
                        .unwrap()
                        .unwrap()
                        .status,
                    state
                );
            }
        }
        if let Some(sql) = mutate {
            assert_eq!(
                sqlx::query(sql)
                    .execute(&pool)
                    .await
                    .unwrap()
                    .rows_affected(),
                1
            );
        }
        if prelaunch_refusal {
            sqlx::query("CREATE TABLE expected_workflows AS SELECT * FROM workflow_status")
                .execute(&pool)
                .await
                .unwrap();
        }
        pool.close().await;
    }
    let abandoned = CancellationToken::new();
    let peers = test_peers();
    let faulty = Arc::new(Faulty::new(store.clone()));
    if let Some(StartupRefusal::Read { read, fault, .. }) = &reject {
        read.script(&faulty).lock().unwrap().push(*fault);
    }
    let reports = Arc::new(AtomicUsize::new(0));
    let reported = reports.clone();
    let launch = Workflows::launch(
        location(&store),
        faulty.clone(),
        Markdown,
        &peers,
        abandoned.clone(),
        move |e| {
            reported.fetch_add(1, Relaxed);
            panic!("{e}");
        },
    )
    .await;
    if let Some(refusal) = reject {
        let error = match launch {
            Err(error) => error,
            Ok(workflows) => {
                workflows.shutdown().await;
                panic!("incompatible row launched");
            }
        };
        match refusal {
            StartupRefusal::Workflow(cause, child) => {
                assert_eq!(error.cause, cause);
                assert_eq!(error.job_id.as_ref(), child.is_some().then_some(&job));
                assert_eq!(error.revision_id, (child == Some(true)).then_some(revision));
            }
            StartupRefusal::Read {
                read,
                fault,
                operation,
                has_job,
                has_revision,
            } => {
                let cause = if fault.is_some() {
                    "storage_busy"
                } else {
                    "workflow_reconciliation_task_failed"
                };
                assert_eq!(error.cause, cause, "{read:?} cause");
                assert_eq!(error.operation, operation, "{read:?} operation");
                assert_eq!(
                    error.job_id.as_ref(),
                    has_job.then_some(&job),
                    "{read:?} job_id"
                );
                assert_eq!(
                    error.revision_id,
                    has_revision.then_some(revision),
                    "{read:?} revision_id"
                );
                assert!(
                    read.script(&faulty).lock().unwrap().is_empty(),
                    "{read:?} fault not consumed"
                );
            }
        }
        if prelaunch_refusal {
            assert_eq!(reports.load(Relaxed), 0);
            let (path, identity) = store.location();
            let pool = open_pool(path, identity, 1).await.unwrap();
            let registered: i64 = sqlx::query_scalar("SELECT count(*) FROM application_versions")
                .fetch_one(&pool)
                .await
                .unwrap();
            assert_eq!(
                registered, 0,
                "engine registered its version before refusing startup"
            );
            assert_workflow_rows_unchanged(&pool, "").await;
            assert_eq!(store.job(&job).unwrap(), receipt_before);
            assert_eq!(store.revision_retries(revision).unwrap(), 0);
            let memories: i64 = sqlx::query_scalar("SELECT count(*) FROM memories")
                .fetch_one(&pool)
                .await
                .unwrap();
            assert_eq!(memories, i64::from(indexing_only));
            pool.close().await;
        }
        return;
    }
    let workflows = launch.unwrap();
    let (path, identity) = store.location();
    let pool = open_pool(path, identity, 1).await.unwrap();
    let child = revision_options(RevisionAttempt::first(revision))
        .workflow_id
        .unwrap();
    if let RecoveryProof::NativeAttempts(attempts) = proof {
        let row: (String, i64) = timeout(Duration::from_secs(5), async {
            loop {
                let row: (String, i64) = sqlx::query_as(
                    "SELECT status, recovery_attempts FROM workflow_status WHERE workflow_uuid=?",
                )
                .bind(&child)
                .fetch_one(&pool)
                .await
                .unwrap();
                if row.0 == STATUS_SUCCESS || row.0 == STATUS_MAX_RECOVERY_ATTEMPTS_EXCEEDED {
                    return row;
                }
                sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("seeded revision neither succeeded nor parked");
        assert_eq!(
            (row.0.as_str(), row.1),
            (STATUS_SUCCESS, attempts),
            "seeded revision must recover without parking and resetting its count"
        );

        let state = timeout(Duration::from_secs(5), async {
            loop {
                let state = store.job(&job).unwrap().state();
                if state != luggage_domain::JobState::Accepted {
                    return state;
                }
                sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("recovered job remained accepted");
        assert_eq!(state, luggage_domain::JobState::Succeeded);
    }
    assert_eq!(readiness(&store, &job).await, LexicalState::Ready);
    let found = Search::new(store.as_ref(), &ReciprocalRankFusion)
        .run(
            &SearchQuery::new("needle".into()).unwrap(),
            &SearchFilters::default(),
            SearchLimit::default(),
            SearchStrategy::Lexical,
            std::time::Instant::now() + Duration::from_secs(3),
            &|_| unreachable!("lexical search cannot degrade"),
        )
        .unwrap();
    assert_eq!(found.hits.len(), 1);
    assert_eq!(found.hits[0].excerpt, "# Title\nDurable needle\n");
    let parent = job_options(&job).workflow_id.unwrap();
    // Native recovery can finish extraction before reconciliation needs a parent.
    let require_parent = matches!(proof, RecoveryProof::ParentAndChild);
    timeout(Duration::from_secs(10), async {
        loop {
            let (fan_out, extraction): (i64, i64) = sqlx::query_as(
                "SELECT count(*) FILTER (WHERE o.workflow_uuid=?1 AND o.child_workflow_id=?2),
                        count(*) FILTER (WHERE o.workflow_uuid=?2 AND o.function_name='extract-revision')
                 FROM operation_outputs o
                 JOIN workflow_status w ON w.workflow_uuid=o.workflow_uuid AND w.status='SUCCESS'
                 WHERE o.workflow_uuid IN (?1, ?2)",
            )
            .bind(&parent)
            .bind(&child)
            .fetch_one(&pool)
            .await
            .unwrap();
            if extraction == 1 && (!require_parent || fan_out == 1) {
                break;
            }
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect(if require_parent {
        "parent fan-out and extraction did not reach native SUCCESS with checkpoints"
    } else {
        "extraction did not reach native SUCCESS with its checkpoint"
    });
    pool.close().await;
    workflows.shutdown().await;
    assert!(!abandoned.is_cancelled());
}

async fn assert_workflow_rows_unchanged(pool: &SqlitePool, current_filter: &str) {
    for sql in [
        format!(
            "SELECT * FROM workflow_status {current_filter} EXCEPT SELECT * FROM expected_workflows"
        ),
        format!(
            "SELECT * FROM expected_workflows EXCEPT SELECT * FROM workflow_status {current_filter}"
        ),
    ] {
        assert!(
            sqlx::query(&sql)
                .fetch_optional(pool)
                .await
                .unwrap()
                .is_none(),
            "stored workflow rows changed: {sql}"
        );
    }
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
async fn work_recovered_past_the_engine_default_limit_still_finishes() {
    for sql in [
        "UPDATE workflow_status SET executor_id='local', recovery_attempts=100",
        "UPDATE workflow_status SET executor_id='local', recovery_attempts=100, queue_name=NULL",
    ] {
        seeded_recovery_at(
            None,
            Some(STATUS_PENDING),
            Some(sql),
            None,
            false,
            RecoveryProof::NativeAttempts(101),
        )
        .await;
    }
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
async fn restarts_missing_child_despite_parent_start_checkpoint() {
    let run = scripted(b"needle", vec![], vec![], vec![]).await;
    assert_eq!(readiness(&run.store, &run.job).await, LexicalState::Ready);
    let (path, identity) = location(&run.store);
    let pool = open_pool(&path, identity, 1).await.unwrap();
    timeout(Duration::from_secs(5), async {
        while !sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS(SELECT 1 FROM operation_outputs o
             JOIN workflow_status parent ON parent.workflow_uuid=o.workflow_uuid
             JOIN workflow_status child ON child.workflow_uuid=o.child_workflow_id
             WHERE parent.status='SUCCESS' AND child.status='SUCCESS')",
        )
        .fetch_one(&pool)
        .await
        .unwrap()
        {
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("parent did not checkpoint the child start");
    run.workflows.shutdown().await;
    // Lose the child after repair deleted it but before repair could restart it.
    for sql in [
        "UPDATE workflow_status SET status='CANCELLED' WHERE name='jobs'",
        "DELETE FROM operation_outputs WHERE workflow_uuid LIKE 'revision-%' OR workflow_uuid LIKE 'semantic-%'",
        "DELETE FROM workflow_status WHERE name IN ('extraction', 'semantic')",
        "UPDATE sources SET active_revision_id=NULL",
        "INSERT INTO memory_fts(memory_fts, rowid, body) SELECT 'delete', id, body FROM memories",
        "DELETE FROM memories",
        "UPDATE revisions SET lexical='pending', semantic='pending'",
    ] {
        sqlx::query(sql).execute(&pool).await.unwrap();
    }
    pool.close().await;

    let next = Workflows::launch(
        location(&run.store),
        run.store.clone(),
        Markdown,
        &run.peers,
        run.abandoned.clone(),
        |error| panic!("{error}"),
    )
    .await
    .unwrap();
    assert_eq!(readiness(&run.store, &run.job).await, LexicalState::Ready);
    let found = Search::new(run.store.as_ref(), &ReciprocalRankFusion)
        .run(
            &SearchQuery::new("needle".into()).unwrap(),
            &SearchFilters::default(),
            SearchLimit::default(),
            SearchStrategy::Lexical,
            std::time::Instant::now() + Duration::from_secs(3),
            &|_| unreachable!("lexical search cannot degrade"),
        )
        .unwrap();
    assert_eq!(found.hits.len(), 1);
    assert_eq!(found.hits[0].excerpt, "needle");
    next.shutdown().await;
    assert!(!run.abandoned.is_cancelled());
}

#[tokio::test]
async fn resumes_cancelled_revision() {
    recovered(None, Some(STATUS_CANCELLED)).await;
}

#[tokio::test]
async fn resumes_revision_between_native_resume_and_enqueue() {
    for (sql, proof) in [
        (
            "UPDATE workflow_status SET executor_id='', queue_name=NULL WHERE name='extraction'",
            RecoveryProof::ParentAndChild,
        ),
        (
            "UPDATE workflow_status SET executor_id='local', queue_name=NULL WHERE name='extraction'",
            RecoveryProof::ChildOnly,
        ),
    ] {
        seeded_recovery_at(None, Some(STATUS_PENDING), Some(sql), None, false, proof).await;
    }
}

#[tokio::test]
async fn repairs_retry_alongside_finished_workflows_of_another_version() {
    for status in [STATUS_SUCCESS, STATUS_ERROR] {
        retry_with_incompatible_history(status, false).await;
    }
}

#[tokio::test]
async fn repairs_retry_alongside_parked_workflows_of_another_version() {
    for status in [STATUS_CANCELLED, STATUS_MAX_RECOVERY_ATTEMPTS_EXCEEDED] {
        retry_with_incompatible_history(status, false).await;
    }
}

#[tokio::test]
async fn rejects_later_incompatible_workflow_after_skipping_terminal_history() {
    retry_with_incompatible_history(STATUS_CANCELLED, true).await;
}

async fn retry_with_incompatible_history(status: &str, reject_current: bool) {
    use luggage_application::{IndexBatch, IndexCursor, Indexing};
    use luggage_contracts::{FakeEmbedder, FakeVectorStore, model};
    use luggage_domain::JobState;

    let root = tempfile::tempdir().unwrap();
    let store = open_store(&root.path().join("vault"));
    let job = Ingestion::new(store.clone(), NoWorkflowStart)
        .submit(
            RequestId::new("mixed-history".into()).unwrap(),
            vec![
                (
                    SourceKey::new("a".into()).unwrap(),
                    b"ready needle".to_vec(),
                ),
                (
                    SourceKey::new("b".into()).unwrap(),
                    b"retry needle".to_vec(),
                ),
            ],
        )
        .unwrap()
        .job_id;
    let [ready, failed]: [RevisionId; 2] = store.job_revisions(&job).unwrap().try_into().unwrap();
    let extraction = luggage_application::Extraction::new(store.as_ref(), &Markdown);
    extraction.run(RevisionAttempt::first(ready)).unwrap();
    // The collection predates this peer, so startup should observe no absences.
    let peers = Arc::new(SemanticPeers::new(
        FakeEmbedder::default(),
        FakeVectorStore::with_existing_collection(),
        model(),
    ));
    let indexing = Indexing::new(
        store.as_ref(),
        peers.embedder.as_ref(),
        peers.vectors.as_ref(),
        peers.model,
    );
    let mut cursor = IndexCursor::default();
    while let IndexBatch::More(next) = indexing.index_batch(ready, cursor, |_| Ok(())).unwrap() {
        cursor = next;
    }
    store
        .mark_semantic_ready(RevisionAttempt::first(ready))
        .unwrap();
    extraction.run(RevisionAttempt::first(failed)).unwrap();
    store
        .mark_semantic_failed(RevisionAttempt::first(failed))
        .unwrap();
    assert_eq!(
        store.job(&job).unwrap().state(),
        JobState::PartiallySucceeded
    );

    let (path, identity) = store.location();
    let pool = open_pool(path, identity, 2).await.unwrap();
    let (seed, _) = seed_engine(&pool).await;
    seed.start::<_, ()>(JOBS, job.as_str(), job_options(&job))
        .await
        .unwrap();
    for revision in [ready, failed] {
        seed.start::<_, ()>(
            REVISIONS,
            revision.get(),
            revision_options(RevisionAttempt::first(revision)),
        )
        .await
        .unwrap();
        seed.start::<_, ()>(
            SEMANTIC,
            revision.get(),
            semantic_options(RevisionAttempt::first(revision)),
        )
        .await
        .unwrap();
    }
    sqlx::query(
        "UPDATE workflow_status SET status=?, application_version='old-version', executor_id='local'",
    )
    .bind(status)
    .execute(&pool)
    .await
    .unwrap();
    if reject_current {
        // The pending attempt sorts after a full page of finished jobs sharing a ready revision.
        let ingestion = Ingestion::new(store.clone(), NoWorkflowStart);
        for n in 1..=128 {
            let history = ingestion
                .submit(
                    RequestId::new(format!("history-{n}")).unwrap(),
                    vec![(
                        SourceKey::new("a".into()).unwrap(),
                        b"ready needle".to_vec(),
                    )],
                )
                .unwrap();
            assert_eq!(history.state(), JobState::Succeeded);
            sqlx::query(
                "INSERT INTO workflow_status (workflow_uuid, name, status, application_version, created_at, updated_at)
                 VALUES (?, 'jobs', 'SUCCESS', 'old-version', 0, 0)",
            )
            .bind(job_options(&history.job_id).workflow_id.unwrap())
            .execute(&pool)
            .await
            .unwrap();
        }
        sqlx::query("UPDATE workflow_status SET workflow_uuid=workflow_uuid || '-retry-1' WHERE workflow_uuid=?")
            .bind(attempt_id("semantic", RevisionAttempt::first(failed)))
            .execute(&pool)
            .await
            .unwrap();
    }
    sqlx::query("CREATE TABLE expected_workflows AS SELECT * FROM workflow_status")
        .execute(&pool)
        .await
        .unwrap();
    drop(seed);

    // Commit the reset without scheduling any retry work.
    let (reset, _) = store.retry_failed(&job).unwrap();
    assert_eq!(reset.state(), JobState::Accepted);
    let diagnostics = Arc::new(AtomicUsize::new(0));
    let launch = Workflows::launch(
        location(&store),
        store.clone(),
        Markdown,
        &peers,
        CancellationToken::new(),
        {
            let diagnostics = diagnostics.clone();
            move |_| {
                diagnostics.fetch_add(1, Relaxed);
            }
        },
    )
    .await;
    if reject_current {
        let error = launch.err().expect("later incompatible row launched");
        assert_eq!(error.cause, "workflow_identity_incompatible");
        assert_eq!(error.job_id.as_ref(), Some(&job));
        assert_eq!(
            error.revision_id,
            Some(failed),
            "later pending attempt was not identified"
        );
        assert_workflow_rows_unchanged(&pool, "").await;
        pool.close().await;
        return;
    }
    let workflows = launch.unwrap_or_else(|error| panic!("history blocked retry: {error:?}"));
    timeout(Duration::from_secs(5), async {
        while store.job(&job).unwrap().state() != JobState::Succeeded {
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("committed retry remained pending");
    assert_eq!(store.revision_retries(ready).unwrap(), 0);
    assert_eq!(store.revision_retries(failed).unwrap(), 1);
    workflows.shutdown().await;
    assert_eq!(diagnostics.load(Relaxed), 0);
    assert_workflow_rows_unchanged(&pool, "WHERE application_version='old-version'").await;
    pool.close().await;
}

#[tokio::test]
async fn repairs_committed_retry_without_its_parent_or_first_start() {
    use luggage_domain::JobState;

    for (old_status, old_version, extraction_failed, shared, checkpointed) in [
        (STATUS_SUCCESS, VERSION, false, false, true),
        (STATUS_SUCCESS, VERSION, false, false, false),
        (STATUS_PENDING, VERSION, true, true, false),
        (STATUS_ERROR, "old-version", true, false, false),
    ] {
        let root = tempfile::tempdir().unwrap();
        let store = open_store(&root.path().join("vault"));
        let app = Ingestion::new(store.clone(), NoWorkflowStart);
        let submit = |request: &str| {
            app.submit(
                RequestId::new(request.into()).unwrap(),
                vec![(SourceKey::new("source".into()).unwrap(), b"needle".to_vec())],
            )
            .unwrap()
            .job_id
        };
        let job = submit("first");
        let revision = store.job_revisions(&job).unwrap()[0];
        let first = RevisionAttempt::first(revision);
        if extraction_failed {
            store.fail_revision(first).unwrap();
        } else {
            luggage_application::Extraction::new(store.as_ref(), &Markdown)
                .run(first)
                .unwrap();
            store.mark_semantic_failed(first).unwrap();
        }
        let (path, identity) = store.location();
        let pool = open_pool(path, identity, 2).await.unwrap();
        let (seed, provider) = seed_engine(&pool).await;
        seed.start::<_, ()>(JOBS, job.as_str(), job_options(&job))
            .await
            .unwrap();
        seed.start::<_, ()>(REVISIONS, revision.get(), revision_options(first))
            .await
            .unwrap();
        if !extraction_failed {
            seed.start::<_, ()>(SEMANTIC, revision.get(), semantic_options(first))
                .await
                .unwrap();
        }
        sqlx::query(
            "UPDATE workflow_status SET status=CASE WHEN name='jobs' THEN 'SUCCESS' ELSE ?1 END,
             application_version=?2, executor_id='local'",
        )
        .bind(old_status)
        .bind(old_version)
        .execute(&pool)
        .await
        .unwrap();
        // A crash after the reset transaction but before its schedule call leaves no retry row.
        let (reset, attempts) = store.retry_failed(&job).unwrap();
        assert_eq!(reset.state(), JobState::Accepted);
        let retry = attempts[0];
        let retry_id = revision_options(retry).workflow_id.unwrap();
        assert!(
            provider
                .get_workflow_status(&retry_id)
                .await
                .unwrap()
                .is_none()
        );
        if checkpointed {
            seed.start::<_, ()>(REVISIONS, revision.get(), revision_options(retry))
                .await
                .unwrap();
            sqlx::query("UPDATE workflow_status SET status='PENDING',executor_id='local' WHERE workflow_uuid=?")
                .bind(&retry_id)
                .execute(&pool)
                .await
                .unwrap();
            provider
                .record_step_result(
                    &retry_id,
                    0,
                    "extract-revision",
                    Default::default(),
                    None,
                    None,
                    Some(EXECUTOR),
                )
                .await
                .unwrap();
            provider
                .record_child_workflow(
                    &retry_id,
                    1,
                    SEMANTIC,
                    &semantic_options(retry).workflow_id.unwrap(),
                )
                .await
                .unwrap();
        }
        let observer = if shared {
            submit("second")
        } else {
            job.clone()
        };
        let peers = test_peers();
        for _ in 0..2 {
            let engine = Workflows::launch(
                location(&store),
                store.clone(),
                Markdown,
                &peers,
                CancellationToken::new(),
                |error| panic!("{error}"),
            )
            .await
            .unwrap();
            timeout(Duration::from_secs(5), async {
                loop {
                    let receipt = store.job(&observer).unwrap();
                    if receipt.state() == JobState::Succeeded
                        && (!checkpointed
                            || provider
                                .get_workflow_status(&retry_id)
                                .await
                                .unwrap()
                                .unwrap()
                                .status
                                == STATUS_SUCCESS)
                    {
                        break;
                    }
                    assert!(matches!(
                        receipt.state(),
                        JobState::Accepted | JobState::Succeeded
                    ));
                    sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .unwrap();
            assert!(
                provider
                    .get_workflow_status(&retry_id)
                    .await
                    .unwrap()
                    .is_some()
                    == (extraction_failed || checkpointed)
            );
            assert!(
                provider
                    .get_workflow_status(&semantic_options(retry).workflow_id.unwrap())
                    .await
                    .unwrap()
                    .is_some()
            );
            assert_eq!(store.job(&job).unwrap().state(), JobState::Succeeded);
            if shared {
                assert!(
                    provider
                        .get_workflow_status(&job_options(&observer).workflow_id.unwrap())
                        .await
                        .unwrap()
                        .is_none()
                );
            }
            engine.shutdown().await;
        }
    }
}

#[tokio::test]
async fn replayed_semantic_attempt_does_not_index_a_newer_retry() {
    use luggage_application::{
        MissingPoints, Point, PointId, VectorError, VectorMatch, VectorReadError, VectorSearch,
    };
    use luggage_contracts::{FakeEmbedder, FakeVectorStore};
    use luggage_domain::JobState;

    #[derive(Default)]
    struct Counted(FakeVectorStore, Arc<[AtomicUsize; 2]>);
    impl VectorStore for Counted {
        fn missing(&self, ids: &[PointId]) -> Result<MissingPoints, VectorReadError> {
            self.1[0].fetch_add(1, Relaxed);
            self.0.missing(ids)
        }
        fn upsert(&self, points: &[Point]) -> Result<(), VectorError> {
            self.1[1].fetch_add(1, Relaxed);
            self.0.upsert(points)
        }
        fn search(
            &self,
            _: VectorSearch<'_>,
            _: std::time::Instant,
        ) -> Result<Vec<VectorMatch>, VectorError> {
            unreachable!("indexing only")
        }
    }

    let root = tempfile::tempdir().unwrap();
    let store = open_store(&root.path().join("vault"));
    let faulty = Arc::new(Faulty {
        retry_reads: Mutex::new(vec![Some(StoreFailure::Busy)]),
        ..Faulty::new(store.clone())
    });
    let vectors = Counted::default();
    let calls = vectors.1.clone();
    let peers = Arc::new(SemanticPeers::new(
        FakeEmbedder::default(),
        vectors,
        luggage_contracts::model(),
    ));
    let (send, mut seen) = tokio::sync::mpsc::unbounded_channel();
    let workflows = Workflows::launch(
        location(&store),
        faulty,
        Markdown,
        &peers,
        CancellationToken::new(),
        move |error| send.send((error.cause, error.revision_id)).unwrap(),
    )
    .await
    .unwrap();
    let job = Ingestion::new(store.clone(), NoWorkflowStart)
        .submit(
            RequestId::new("replay".into()).unwrap(),
            vec![(SourceKey::new("note".into()).unwrap(), b"needle".to_vec())],
        )
        .unwrap()
        .job_id;
    let revision = store.job_revisions(&job).unwrap()[0];
    let old = RevisionAttempt::first(revision);
    luggage_application::Extraction::new(store.as_ref(), &Markdown)
        .run(old)
        .unwrap();
    store.mark_semantic_failed(old).unwrap();

    let (path, identity) = location(&store);
    let pool = open_pool(&path, identity, 1).await.unwrap();
    let (seed, provider) = seed_engine(&pool).await;
    let old_id = semantic_options(old).workflow_id.unwrap();
    seed.start::<_, ()>(SEMANTIC, revision.get(), semantic_options(old))
        .await
        .unwrap();
    sqlx::query("UPDATE workflow_status SET status='CANCELLED' WHERE workflow_uuid=?")
        .bind(&old_id)
        .execute(&pool)
        .await
        .unwrap();
    let (_, attempts) = store.retry_failed(&job).unwrap();
    workflows
        .start
        .0
        .engine
        .resume_workflow_on::<()>(&old_id, SEMANTIC)
        .await
        .unwrap();
    assert_eq!(
        timeout(Duration::from_secs(5), seen.recv()).await.unwrap(),
        Some(("storage_busy", Some(revision)))
    );
    timeout(Duration::from_secs(5), async {
        while provider
            .get_workflow_status(&old_id)
            .await
            .unwrap()
            .unwrap()
            .status
            != STATUS_SUCCESS
        {
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(calls.each_ref().map(|n| n.load(Relaxed)), [0, 0]);
    assert_eq!(store.job(&job).unwrap().state(), JobState::Accepted);

    workflows.start_port().start_retries(&job, attempts);
    timeout(Duration::from_secs(5), async {
        while store.job(&job).unwrap().state() != JobState::Succeeded {
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(calls[1].load(Relaxed), 1);
    workflows.shutdown().await;
}

#[test]
fn revision_job_lookup_obeys_store_contract() {
    let root = tempfile::tempdir().unwrap();
    let store = open_store(&root.path().join("vault"));
    let faulty = Faulty::new(store.clone());
    luggage_contracts::revision_job_contract(&faulty, store.as_ref());
    luggage_contracts::retry_contract(&faulty, store.as_ref());
}

#[tokio::test]
async fn rejects_incompatible_workflow_name_or_version() {
    for status in [STATUS_CANCELLED, STATUS_MAX_RECOVERY_ATTEMPTS_EXCEEDED] {
        seeded_recovery(
            None, Some(status),
            Some("UPDATE workflow_status SET application_version='other', workflow_uuid=workflow_uuid || '-retry-2' WHERE name='extraction'"),
            Some(("workflow_identity_incompatible", Some(true))),
        ).await;
    }
    for (status, sql) in [
        (STATUS_ENQUEUED, "UPDATE workflow_status SET name='other'"),
        (STATUS_SUCCESS, "UPDATE workflow_status SET name='other'"),
        (
            STATUS_ENQUEUED,
            "UPDATE workflow_status SET name='other', workflow_uuid='semantic-1'",
        ),
    ] {
        seeded_recovery(
            None,
            Some(status),
            Some(sql),
            Some(("workflow_identity_incompatible", Some(true))),
        )
        .await;
    }
    seeded_recovery(
        Some(STATUS_SUCCESS),
        None,
        Some("UPDATE workflow_status SET name='other' WHERE name='jobs'"),
        Some(("workflow_identity_incompatible", Some(false))),
    )
    .await;
    for sql in [
        "UPDATE workflow_status SET name='other' WHERE name='jobs'",
        "UPDATE workflow_status SET application_version='other' WHERE name='jobs'",
    ] {
        seeded_recovery(
            Some(STATUS_ENQUEUED),
            None,
            Some(sql),
            Some(("workflow_identity_incompatible", Some(false))),
        )
        .await;
    }
}

#[tokio::test]
async fn attributes_incompatible_child_membership_read_failures_before_launch() {
    for sql in [
        "UPDATE workflow_status SET application_version='other' WHERE name='extraction'",
        "UPDATE workflow_status SET application_version='other', name='semantic',
         workflow_uuid=replace(workflow_uuid, 'revision-', 'semantic-') WHERE name='extraction'",
    ] {
        for (fault, operation) in [(Some(StoreFailure::Busy), "extract"), (None, "serve")] {
            seeded_recovery_at(
                None,
                Some(STATUS_ENQUEUED),
                Some(sql),
                Some(StartupRefusal::Read {
                    read: ParkedRead::RevisionJob,
                    fault,
                    operation,
                    has_job: false,
                    has_revision: true,
                }),
                false,
                RecoveryProof::ParentAndChild,
            )
            .await;
        }
    }
}

#[tokio::test]
async fn rejects_terminal_incompatible_workflows_with_pending_work() {
    for status in [
        STATUS_SUCCESS,
        STATUS_ERROR,
        STATUS_CANCELLED,
        STATUS_MAX_RECOVERY_ATTEMPTS_EXCEEDED,
    ] {
        for (indexing_only, sql) in [
            (
                false,
                "UPDATE workflow_status SET application_version='other'",
            ),
            (
                true,
                "UPDATE workflow_status SET application_version='other'",
            ),
            (
                true,
                "UPDATE workflow_status SET application_version='other', name='semantic',
                    workflow_uuid=replace(workflow_uuid, 'revision-', 'semantic-')",
            ),
        ] {
            seeded_recovery_at(
                None,
                Some(status),
                Some(sql),
                Some(StartupRefusal::Workflow(
                    "workflow_identity_incompatible",
                    Some(true),
                )),
                indexing_only,
                RecoveryProof::ParentAndChild,
            )
            .await;
        }
        seeded_recovery(
            Some(status),
            None,
            Some("UPDATE workflow_status SET application_version='other'"),
            Some(("workflow_identity_incompatible", Some(false))),
        )
        .await;
    }
}

#[tokio::test]
async fn attributes_terminal_workflow_read_failures_before_launch() {
    use ParkedRead::{JobRevisions, RevisionIsPending, RevisionRetries, SemanticIsPending};

    for (status, fault) in [
        (STATUS_SUCCESS, Some(StoreFailure::Busy)),
        (STATUS_ERROR, Some(StoreFailure::Busy)),
        (STATUS_CANCELLED, Some(StoreFailure::Busy)),
        (STATUS_SUCCESS, None),
    ] {
        let parked = Some(status);
        for (row, read, operation, has_job, has_revision) in [
            (REVISIONS, RevisionRetries, "extract", false, true),
            (REVISIONS, RevisionIsPending, "extract", false, true),
            (REVISIONS, SemanticIsPending, "semantic", false, true),
            (SEMANTIC, SemanticIsPending, "semantic", false, true),
            (JOBS, JobRevisions, "extract", true, false),
            (JOBS, RevisionRetries, "extract", true, true),
            (JOBS, RevisionIsPending, "extract", true, true),
            (JOBS, SemanticIsPending, "semantic", true, true),
        ] {
            let sql = if row == SEMANTIC {
                "UPDATE workflow_status SET application_version='other', name='semantic',
                workflow_uuid=replace(workflow_uuid, 'revision-', 'semantic-')"
            } else {
                "UPDATE workflow_status SET application_version='other'"
            };
            let indexing_only = matches!(read, SemanticIsPending);
            seeded_recovery_at(
                if row == JOBS { parked } else { None },
                if row == JOBS { None } else { parked },
                Some(sql),
                Some(StartupRefusal::Read {
                    read,
                    fault,
                    operation: if fault.is_some() { operation } else { "serve" },
                    has_job,
                    has_revision,
                }),
                indexing_only,
                RecoveryProof::ParentAndChild,
            )
            .await;
        }
    }
}

#[tokio::test]
async fn rejects_unknown_prefix_and_malformed_revision_retry_suffix() {
    seeded_recovery(
        Some(STATUS_SUCCESS),
        None,
        Some("UPDATE workflow_status SET workflow_uuid='job-bad id'"),
        Some(("workflow_identity_incompatible", None)),
    )
    .await;
    for (sql, child) in [
        ("UPDATE workflow_status SET workflow_uuid='other-1'", None),
        ("UPDATE workflow_status SET workflow_uuid=''", None),
        ("UPDATE workflow_status SET workflow_uuid=NULL", None),
        (
            "UPDATE workflow_status SET workflow_uuid='revision-01'",
            None,
        ),
        (
            "UPDATE workflow_status SET workflow_uuid='revision-+1'",
            None,
        ),
        (
            "UPDATE workflow_status SET workflow_uuid='revision-1-retry-0'",
            Some(true),
        ),
        (
            "UPDATE workflow_status SET workflow_uuid='revision-1-retry-01'",
            Some(true),
        ),
        (
            "UPDATE workflow_status SET workflow_uuid=workflow_uuid || '-retry-no'",
            Some(true),
        ),
    ] {
        seeded_recovery(
            None,
            Some(STATUS_SUCCESS),
            Some(sql),
            Some(("workflow_identity_incompatible", child)),
        )
        .await;
    }
}

fn pending_pair(store: &Arc<SqliteStore>) -> (luggage_domain::AcceptedJob, [RevisionId; 2]) {
    let receipt = Ingestion::new(store.clone(), NoWorkflowStart)
        .submit(
            RequestId::new("two-attempts".into()).unwrap(),
            ["first", "second"]
                .map(|key| (SourceKey::new(key.into()).unwrap(), b"needle".to_vec()))
                .into(),
        )
        .unwrap();
    let revisions = store
        .job_revisions(&receipt.job_id)
        .unwrap()
        .try_into()
        .unwrap();
    (receipt, revisions)
}

#[tokio::test]
async fn terminal_other_version_parent_with_only_later_member_pending_blocks() {
    let root = tempfile::tempdir().unwrap();
    let store = open_store(&root.path().join("vault"));
    let (receipt, [first, pending]) = pending_pair(&store);
    let job = receipt.job_id;
    store
        .finish_fixture(RevisionAttempt::first(first), &[])
        .unwrap();
    assert_ne!(store.job_revisions(&job).unwrap()[0], pending);
    assert!(!store.revision_is_pending(first).unwrap());
    assert!(!store.semantic_is_pending(first).unwrap());
    assert!(store.revision_is_pending(pending).unwrap());

    let (path, identity) = store.location();
    let pool = open_pool(path, identity, 1).await.unwrap();
    let (seed, _) = seed_engine(&pool).await;
    seed.start::<_, ()>(JOBS, job.as_str(), job_options(&job))
        .await
        .unwrap();
    drop(seed);
    assert_other_version_refused(&store, &pool, &job, None, STATUS_SUCCESS).await;
}

#[tokio::test]
async fn active_other_version_without_pending_work_blocks() {
    use luggage_domain::SemanticState;

    for status in [STATUS_PENDING, STATUS_ENQUEUED, STATUS_DELAYED, "UNKNOWN"] {
        for name in [JOBS, REVISIONS, SEMANTIC] {
            let root = tempfile::tempdir().unwrap();
            let store = open_store(&root.path().join("vault"));
            let (receipt, revisions) = pending_pair(&store);
            let job = receipt.job_id;
            for id in revisions {
                store
                    .finish_fixture(RevisionAttempt::first(id), &[])
                    .unwrap();
            }
            for source in store.job(&job).unwrap().sources {
                assert_eq!(
                    (source.lexical, source.semantic),
                    (LexicalState::Ready, SemanticState::Ready)
                );
            }

            let (path, identity) = store.location();
            let pool = open_pool(path, identity, 1).await.unwrap();
            let (seed, _) = seed_engine(&pool).await;
            let revision = revisions[0];
            let attempt = RevisionAttempt::first(revision);
            match name {
                JOBS => seed
                    .start::<_, ()>(name, job.as_str(), job_options(&job))
                    .await
                    .unwrap(),
                REVISIONS => seed
                    .start::<_, ()>(name, revision.get(), revision_options(attempt))
                    .await
                    .unwrap(),
                SEMANTIC => seed
                    .start::<_, ()>(name, revision.get(), semantic_options(attempt))
                    .await
                    .unwrap(),
                _ => unreachable!(),
            };
            drop(seed);
            assert_other_version_refused(
                &store,
                &pool,
                &job,
                (name != JOBS).then_some(revision),
                status,
            )
            .await;
        }
    }
}

async fn assert_other_version_refused(
    store: &Arc<SqliteStore>,
    pool: &SqlitePool,
    job: &JobId,
    revision: Option<RevisionId>,
    status: &str,
) {
    let receipt = store.job(job).unwrap();
    assert_eq!(
        sqlx::query("UPDATE workflow_status SET status=?, application_version='other'")
            .bind(status)
            .execute(pool)
            .await
            .unwrap()
            .rows_affected(),
        1
    );
    sqlx::query("CREATE TABLE expected_workflows AS SELECT * FROM workflow_status")
        .execute(pool)
        .await
        .unwrap();

    let error = match Workflows::launch(
        location(store),
        store.clone(),
        Markdown,
        &test_peers(),
        CancellationToken::new(),
        |error| panic!("{error}"),
    )
    .await
    {
        Err(error) => error,
        Ok(workflows) => {
            workflows.shutdown().await;
            panic!("incompatible {status} row launched");
        }
    };
    assert_eq!(error.cause, "workflow_identity_incompatible", "{status}");
    assert_eq!(
        (error.job_id.as_ref(), error.revision_id),
        (Some(job), revision),
        "{status}"
    );
    assert_not_launched(pool).await;
    assert_eq!(store.job(job).unwrap(), receipt);
    for id in store.job_revisions(job).unwrap() {
        assert_eq!(store.revision_retries(id).unwrap(), 0);
    }
    let memories: i64 = sqlx::query_scalar("SELECT count(*) FROM memories")
        .fetch_one(pool)
        .await
        .unwrap();
    assert_eq!(memories, 0);
}

#[tokio::test]
async fn indexing_retry_that_fails_again_is_failed_not_pending() {
    use luggage_application::{EmbedError, Embedder};
    use luggage_domain::{JobState, SemanticState};

    struct Refuses;
    impl Embedder for Refuses {
        fn embed_query(&self, _: &str, _: std::time::Instant) -> Result<Vec<f32>, EmbedError> {
            unreachable!("indexing only")
        }

        fn count_tokens(&self, input: &str) -> Result<usize, EmbedError> {
            Ok(input.len())
        }

        fn embed(&self, _: &[&str]) -> Result<Vec<Vec<f32>>, EmbedError> {
            Err(EmbedError::Unsplittable)
        }
    }

    let root = tempfile::tempdir().unwrap();
    let store = open_store(&root.path().join("vault"));
    let peers = Arc::new(SemanticPeers::new(
        Refuses,
        luggage_contracts::FakeVectorStore::default(),
        luggage_contracts::model(),
    ));
    let workflows = Workflows::launch(
        location(&store),
        store.clone(),
        Markdown,
        &peers,
        CancellationToken::new(),
        |_| {},
    )
    .await
    .unwrap();
    let app = Ingestion::new(store.clone(), workflows.start_port());
    let job = app
        .submit(
            RequestId::new("again".into()).unwrap(),
            vec![(SourceKey::new("note".into()).unwrap(), b"needle".to_vec())],
        )
        .unwrap()
        .job_id;
    let revision = store.job_revisions(&job).unwrap()[0];

    for retries in 0..=2 {
        if retries > 0 {
            let reset = app.retry_failed(job.clone()).unwrap();
            assert_eq!(reset.state(), JobState::Accepted);
            assert_eq!(reset.lexical(), LexicalState::Ready);
            assert_eq!(reset.semantic(), SemanticState::Pending);
        }
        let receipt = timeout(Duration::from_secs(10), async {
            loop {
                let receipt = store.job(&job).unwrap();
                if receipt.state() != JobState::Accepted {
                    break receipt;
                }
                sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("retry {retries} stayed accepted"));
        assert_eq!(receipt.state(), JobState::Failed);
        assert_eq!(receipt.lexical(), LexicalState::Ready);
        assert_eq!(receipt.semantic(), SemanticState::Failed);
        assert_eq!(store.revision_retries(revision).unwrap(), retries);
    }
    workflows.shutdown().await;
}

#[tokio::test]
async fn repairs_missing_first_run_and_retry_in_the_same_job() {
    let root = tempfile::tempdir().unwrap();
    let store = open_store(&root.path().join("vault"));
    let (receipt, [first, retry]) = pending_pair(&store);
    let job = receipt.job_id;
    store.fail_revision(RevisionAttempt::first(retry)).unwrap();
    store.retry_failed(&job).unwrap();
    assert_eq!(store.revision_retries(first).unwrap(), 0);
    assert_eq!(store.revision_retries(retry).unwrap(), 1);
    let peers = test_peers();
    let workflows = Workflows::launch(
        location(&store),
        store.clone(),
        Markdown,
        &peers,
        CancellationToken::new(),
        |error| panic!("{error}"),
    )
    .await
    .unwrap();
    timeout(Duration::from_secs(10), async {
        while store.job(&job).unwrap().state() != luggage_domain::JobState::Succeeded {
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("first run and retry did not both finish");
    workflows.shutdown().await;
}

async fn assert_not_launched(pool: &SqlitePool) {
    let versions: i64 = sqlx::query_scalar("SELECT count(*) FROM application_versions")
        .fetch_one(pool)
        .await
        .unwrap();
    assert_eq!(
        versions, 0,
        "engine registered a version before refusing startup"
    );
    assert_workflow_rows_unchanged(pool, "").await;
}

#[tokio::test]
async fn identity_queries_refuse_before_launch_on_schema_damage() {
    // Missing workflow_uuid breaks the NULL probe; missing name breaks only the page query.
    for column in ["workflow_uuid", "name"] {
        let root = tempfile::tempdir().unwrap();
        let store = open_store(&root.path().join("vault"));
        let (path, identity) = store.location();
        let pool = open_pool(path, identity, 1).await.unwrap();
        let (seed, _) = seed_engine(&pool).await;
        let job = JobId::new("never-run".into()).unwrap();
        seed.start::<_, ()>(JOBS, job.as_str(), job_options(&job))
            .await
            .unwrap();
        drop(seed);
        sqlx::query("CREATE TABLE expected_workflows AS SELECT * FROM workflow_status")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query(&format!(
            "ALTER TABLE workflow_status RENAME COLUMN {column} TO damaged"
        ))
        .execute(&pool)
        .await
        .unwrap();
        let error = Workflows::launch(
            location(&store),
            store.clone(),
            Markdown,
            &test_peers(),
            CancellationToken::new(),
            |error| panic!("{error}"),
        )
        .await
        .err()
        .expect("launched with damaged workflow history");
        assert_eq!(error.cause, "workflow_reconciliation_failed", "{column}");
        assert_eq!(error.operation, "serve");
        assert_eq!(error.diagnostic_code, Some(1));
        assert_eq!((error.job_id, error.revision_id), (None, None));
        assert_not_launched(&pool).await;
        pool.close().await;
    }
}

#[tokio::test]
async fn corrupt_retry_count_refuses_with_vault_attribution() {
    let root = tempfile::tempdir().unwrap();
    let store = open_store(&root.path().join("vault"));
    let (receipt, [revision, _]) = pending_pair(&store);
    let job = receipt.job_id;
    let (path, identity) = store.location();
    let pool = open_pool(path, identity, 1).await.unwrap();
    let invalid = "UPDATE revisions SET retries=-1 WHERE id=1";
    assert_eq!(
        sqlx::query(invalid)
            .execute(&pool)
            .await
            .unwrap_err()
            .as_database_error()
            .unwrap()
            .code()
            .as_deref(),
        Some("275"), // SQLITE_CONSTRAINT_CHECK
    );
    let mut db = pool.acquire().await.unwrap();
    sqlx::query("PRAGMA ignore_check_constraints=ON")
        .execute(&mut *db)
        .await
        .unwrap();
    sqlx::query(invalid).execute(&mut *db).await.unwrap();
    sqlx::query("PRAGMA ignore_check_constraints=OFF")
        .execute(&mut *db)
        .await
        .unwrap();
    drop(db);
    let error = DomainError::from(store.revision_retries(revision).unwrap_err());
    assert_eq!(error.cause, "storage_corrupt");

    let (seed, _) = seed_engine(&pool).await;
    seed.start::<_, ()>(JOBS, job.as_str(), job_options(&job))
        .await
        .unwrap();
    sqlx::query("UPDATE workflow_status SET status='SUCCESS', application_version='other'")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("CREATE TABLE expected_workflows AS SELECT * FROM workflow_status")
        .execute(&pool)
        .await
        .unwrap();
    drop(seed);
    let error = Workflows::launch(
        location(&store),
        store.clone(),
        Markdown,
        &test_peers(),
        CancellationToken::new(),
        |error| panic!("{error}"),
    )
    .await
    .err()
    .expect("corrupt retry count admitted");
    assert_eq!(
        (error.cause, error.operation),
        ("storage_corrupt", "extract")
    );
    assert_eq!(
        (error.job_id, error.revision_id),
        (Some(job), Some(revision))
    );
    assert_not_launched(&pool).await;
    pool.close().await;
}

#[tokio::test]
async fn queued_revision_with_mismatched_input_leaves_both_revisions_pending() {
    let root = tempfile::tempdir().unwrap();
    let store = open_store(&root.path().join("vault"));
    let peers = test_peers();
    let workflows = Workflows::launch(
        location(&store),
        store.clone(),
        Markdown,
        &peers,
        CancellationToken::new(),
        |_| {},
    )
    .await
    .unwrap();
    // Submit after reconciliation so only this inconsistent run can act.
    let (receipt, [first, second]) = pending_pair(&store);
    let options = revision_options(RevisionAttempt::first(first));
    let id = options.workflow_id.clone().unwrap();
    workflows
        .start
        .0
        .engine
        .start::<_, ()>(REVISIONS, second.get(), options)
        .await
        .unwrap();
    let (path, identity) = store.location();
    let pool = open_pool(path, identity, 1).await.unwrap();
    let provider = SqliteProvider::from_pool(pool.clone());
    let status = timeout(Duration::from_secs(10), async {
        loop {
            let row = provider.get_workflow_status(&id).await.unwrap().unwrap();
            if matches!(row.status.as_str(), STATUS_ERROR | STATUS_SUCCESS) {
                break row.status;
            }
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(store.job(&receipt.job_id).unwrap(), receipt);
    assert_eq!(status, STATUS_ERROR);
    workflows.shutdown().await;
    pool.close().await;
}

#[tokio::test]
async fn refuses_unversioned_enqueued_work_before_launching_engine() {
    seeded_recovery(
        Some(STATUS_ENQUEUED),
        None,
        Some("UPDATE workflow_status SET application_version=NULL"),
        Some(("workflow_identity_incompatible", Some(false))),
    )
    .await;
}

#[tokio::test]
async fn rejects_incompatible_revision_workflow_state() {
    seeded_recovery(
        None,
        Some(STATUS_ENQUEUED),
        Some("UPDATE workflow_status SET status='INCOMPATIBLE' WHERE name='extraction'"),
        Some(("workflow_state_incompatible", Some(true))),
    )
    .await;
}

#[tokio::test]
async fn full_disk_does_not_leave_future_commits_in_a_savepoint() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("vault");
    let store = open_store(&path);
    let (path, identity) = location(&store);
    drop(store);
    let pool = open_pool(&path, identity, 1).await.unwrap();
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
    let reopened = open_pool(&path, identity, 1).await.unwrap();
    let saved: Vec<i64> = sqlx::query_scalar("SELECT id FROM original ORDER BY id")
        .fetch_all(&reopened)
        .await
        .unwrap();
    assert_eq!(saved, [1, 2]);
}

/// Fails store calls in the scripted order, then behaves like the real vault.
struct Faulty {
    inner: Arc<SqliteStore>,
    revisions: Mutex<Vec<Option<StoreFailure>>>,
    complete: Mutex<Vec<StoreFailure>>,
    fail: Mutex<Vec<StoreFailure>>,
    scans: std::sync::atomic::AtomicUsize,
    scan_gate: Option<Mutex<std::sync::mpsc::Receiver<()>>>,
    member_gate: Option<Mutex<std::sync::mpsc::Receiver<()>>>,
    member_hold: Option<Held>,
    extraction_gate: Option<Mutex<std::sync::mpsc::Receiver<()>>>,
    member_delay: Duration,
    semantic_reads: Mutex<Vec<Option<StoreFailure>>>,
    retry_reads: Mutex<Vec<Option<StoreFailure>>>,
    revision_job_reads: Mutex<Vec<Option<StoreFailure>>>,
    revision_pending_reads: Mutex<Vec<Option<StoreFailure>>>,
    semantic_pending_reads: Mutex<Vec<Option<StoreFailure>>>,
    ready_memory_queries: Mutex<Vec<StoreFailure>>,
    semantic_marks: Option<AtomicUsize>,
    lost_extract_acks: Mutex<Vec<usize>>,
    observed_append_positions: Option<Mutex<Vec<usize>>>,
    cleanup_acks: Option<AtomicUsize>,
}

impl Faulty {
    fn new(inner: Arc<SqliteStore>) -> Self {
        Self {
            inner,
            revisions: Mutex::default(),
            complete: Mutex::default(),
            fail: Mutex::default(),
            scans: std::sync::atomic::AtomicUsize::new(0),
            scan_gate: None,
            member_gate: None,
            member_hold: None,
            extraction_gate: None,
            member_delay: Duration::ZERO,
            semantic_reads: Mutex::default(),
            retry_reads: Mutex::default(),
            revision_job_reads: Mutex::default(),
            revision_pending_reads: Mutex::default(),
            semantic_pending_reads: Mutex::default(),
            ready_memory_queries: Mutex::default(),
            semantic_marks: None,
            lost_extract_acks: Mutex::default(),
            observed_append_positions: None,
            cleanup_acks: None,
        }
    }

    fn acknowledge_semantic_mark(&self) -> Result<(), SemanticStoreError> {
        if let Some(marks) = &self.semantic_marks
            && marks.fetch_add(1, Relaxed) == 0
        {
            return Err(StoreError::extract_commit(StoreFailure::Io).into());
        }
        Ok(())
    }

    fn scans(&self) -> usize {
        self.scans.load(std::sync::atomic::Ordering::Relaxed)
    }
}

#[tokio::test]
async fn reconciliation_bounds_stalls_without_limiting_a_productive_pass() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("vault");
    let store = open_store(&path);
    let (path, identity) = store.location();
    let pool = open_pool(path, identity, 1).await.unwrap();
    let (engine, provider) = seed_engine(&pool).await;
    let (release, gate) = std::sync::mpsc::channel();
    let blocked = Arc::new(Faulty {
        scan_gate: Some(Mutex::new(gate)),
        ..Faulty::new(store.clone())
    });
    let started = std::time::Instant::now();
    let error = reconcile(&engine, &provider, &blocked, Duration::from_millis(120))
        .await
        .unwrap_err();
    release.send(()).unwrap();
    assert_eq!(blocked.scans(), 1);
    assert_eq!(error.cause, "workflow_startup_deadline");
    assert!(started.elapsed() < Duration::from_secs(1));
    let ingestion = Ingestion::new(store.clone(), NoWorkflowStart);
    let jobs = (0..5)
        .map(|i| {
            ingestion
                .submit(
                    RequestId::new(format!("backlog-{i}")).unwrap(),
                    vec![(
                        SourceKey::new(format!("note-{i}")).unwrap(),
                        b"needle".to_vec(),
                    )],
                )
                .unwrap()
                .job_id
        })
        .collect::<Vec<_>>();
    assert_eq!(store.unfinished_jobs(0, 128).unwrap().jobs, jobs);
    let failed = Arc::new(Faulty {
        revisions: Mutex::new(vec![Some(StoreFailure::Corrupt)]),
        ..Faulty::new(store.clone())
    });
    let error = reconcile(&engine, &provider, &failed, Duration::from_secs(1))
        .await
        .unwrap_err();
    assert_eq!(
        (error.operation, error.cause),
        ("extract", "storage_corrupt")
    );
    assert_eq!(error.job_id.as_ref(), jobs.first());
    assert_eq!(error.revision_id, None);
    let (release, gate) = std::sync::mpsc::channel();
    let blocked = Arc::new(Faulty {
        member_gate: Some(Mutex::new(gate)),
        ..Faulty::new(store.clone())
    });
    let error = reconcile(&engine, &provider, &blocked, Duration::from_secs(1))
        .await
        .unwrap_err();
    assert_eq!(error.cause, "workflow_startup_deadline");
    assert_eq!(error.job_id.as_ref(), jobs.first());
    drop(release);

    let delayed = Arc::new(Faulty {
        member_delay: Duration::from_millis(125),
        ..Faulty::new(store)
    });
    let deadline = Duration::from_millis(500);
    let started = std::time::Instant::now();
    reconcile(&engine, &provider, &delayed, deadline)
        .await
        .unwrap();
    assert!(started.elapsed() > deadline);
    let id = job_options(jobs.last().unwrap()).workflow_id.unwrap();
    assert_eq!(
        provider
            .get_workflow_status(&id)
            .await
            .unwrap()
            .unwrap()
            .status,
        STATUS_ENQUEUED
    );
}

#[tokio::test]
async fn reconciliation_repairs_jobs_beyond_a_split_page_while_earlier_work_finishes() {
    let root = tempfile::tempdir().unwrap();
    let store = open_store(&root.path().join("vault"));
    let ingestion = Ingestion::new(store.clone(), NoWorkflowStart);
    let submit = |i, rows| {
        ingestion
            .submit(
                RequestId::new(format!("page-{i}")).unwrap(),
                (0..rows)
                    .map(|j| (SourceKey::new(format!("note-{i}-{j}")).unwrap(), Vec::new()))
                    .collect(),
            )
            .unwrap()
            .job_id
    };
    let first = submit(0, 16);
    for i in 1..7 {
        submit(i, 16);
    }
    submit(7, 15);
    let split = submit(8, 2);
    let last = submit(9, 1);
    let page = store.unfinished_jobs(0, 128).unwrap();
    assert_eq!(page.jobs.last(), Some(&split));
    assert_eq!(
        store
            .unfinished_jobs(page.next_after.unwrap(), 128)
            .unwrap()
            .jobs,
        std::slice::from_ref(&last)
    );

    let (path, identity) = store.location();
    let pool = open_pool(path, identity, 1).await.unwrap();
    let (engine, provider) = seed_engine(&pool).await;
    assert!(
        provider
            .get_workflow_status(&job_options(&first).workflow_id.unwrap())
            .await
            .unwrap()
            .is_none()
    );
    // Complete the first job's empty extraction as reconciliation enqueues the split job.
    let first_revisions = store
        .job_revisions(&first)
        .unwrap()
        .iter()
        .map(|id| id.get().to_string())
        .collect::<Vec<_>>()
        .join(",");
    let split_id = job_options(&split).workflow_id.unwrap();
    sqlx::query(&format!(
        "CREATE TRIGGER finish_earlier_job AFTER INSERT ON workflow_status
         WHEN NEW.workflow_uuid='{split_id}'
         BEGIN
           UPDATE revisions SET lexical='ready', semantic='ready' WHERE id IN ({first_revisions});
           UPDATE sources SET active_revision_id=(SELECT id FROM revisions WHERE source_id=sources.id)
           WHERE id IN (SELECT source_id FROM revisions WHERE id IN ({first_revisions}));
         END;"
    )).execute(&pool).await.unwrap();

    reconcile(&engine, &provider, &store, Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(
        store.job(&first).unwrap().state(),
        luggage_domain::JobState::Succeeded
    );
    assert_eq!(
        provider
            .get_workflow_status(&job_options(&last).workflow_id.unwrap())
            .await
            .unwrap()
            .unwrap()
            .status,
        STATUS_ENQUEUED
    );
}

fn next(script: &Mutex<Vec<impl Into<Option<StoreFailure>>>>) -> Result<(), StoreError> {
    let scripted = script.lock().unwrap().pop();
    match scripted.map(Into::into) {
        Some(Some(failure)) => Err(StoreError::extract(failure)),
        Some(None) => panic!("vault read panicked"),
        None => Ok(()),
    }
}

impl ExtractionStore for Faulty {
    fn unfinished_jobs(
        &self,
        after: i64,
        limit: usize,
    ) -> Result<luggage_application::UnfinishedJobs, StoreError> {
        self.scans
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        if let Some(gate) = &self.scan_gate {
            let _ = gate.lock().unwrap().recv();
        }
        self.inner.unfinished_jobs(after, limit)
    }
    fn job_revisions(&self, job: &JobId) -> Result<Vec<RevisionId>, StoreError> {
        if let Some(hold) = &self.member_hold {
            hold.enter(0);
        }
        if let Some(gate) = &self.member_gate {
            let _ = gate.lock().unwrap().recv();
        }
        if !self.member_delay.is_zero() {
            std::thread::sleep(self.member_delay);
        }
        next(&self.revisions)?;
        self.inner.job_revisions(job)
    }
    fn revision_job(&self, id: RevisionId) -> Result<Option<JobId>, StoreError> {
        next(&self.revision_job_reads)?;
        self.inner.revision_job(id)
    }
    fn revision_is_pending(&self, id: RevisionId) -> Result<bool, StoreError> {
        next(&self.revision_pending_reads)?;
        self.inner.revision_is_pending(id)
    }
    fn revision_retries(&self, id: RevisionId) -> Result<u64, StoreError> {
        next(&self.retry_reads)?;
        self.inner.revision_retries(id)
    }
    fn pending_original(
        &self,
        attempt: RevisionAttempt,
    ) -> Result<Option<luggage_application::OriginalPart>, StoreError> {
        if let Some(gate) = &self.extraction_gate {
            let _ = gate.lock().unwrap().recv();
        }
        self.inner.pending_original(attempt)
    }
    fn append_memories(
        &self,
        id: RevisionAttempt,
        first: usize,
        memories: &[Memory<'_>],
        last: bool,
    ) -> Result<bool, StoreError> {
        next(&self.complete)?;
        if let Some(positions) = &self.observed_append_positions {
            positions.lock().unwrap().push(first);
        }
        let applied = self.inner.append_memories(id, first, memories, last)?;
        let mut faults = self.lost_extract_acks.lock().unwrap();
        if applied && faults.last() == Some(&first) {
            faults.pop();
            return Err(StoreError::extract_commit(if last {
                StoreFailure::Io
            } else {
                StoreFailure::Busy
            }));
        }
        Ok(applied)
    }
    fn fail_revision(&self, id: RevisionAttempt) -> Result<(), StoreError> {
        next(&self.fail)?;
        self.inner.fail_revision(id)?;
        if let Some(acks) = &self.cleanup_acks
            && acks.fetch_add(1, Relaxed) == 0
        {
            return Err(StoreError::extract_commit(StoreFailure::Io));
        }
        Ok(())
    }
}

impl SemanticStore for Faulty {
    fn pending_memory(
        &self,
        id: RevisionId,
        position: u64,
        offset: usize,
        max_bytes: usize,
    ) -> Result<Option<SemanticMemory>, SemanticStoreError> {
        let scripted = self.semantic_reads.lock().unwrap().pop();
        match scripted {
            Some(None) => panic!("semantic vault read panicked"),
            Some(Some(cause)) => return Err(StoreError::extract(cause).into()),
            None => (),
        }
        self.inner.pending_memory(id, position, offset, max_bytes)
    }

    fn mark_semantic_ready(&self, id: RevisionAttempt) -> Result<(), SemanticStoreError> {
        self.inner.mark_semantic_ready(id)?;
        self.acknowledge_semantic_mark()
    }

    fn mark_semantic_failed(&self, id: RevisionAttempt) -> Result<(), SemanticStoreError> {
        self.inner.mark_semantic_failed(id)?;
        self.acknowledge_semantic_mark()
    }

    fn semantic_is_pending(&self, id: RevisionId) -> Result<bool, SemanticStoreError> {
        next(&self.semantic_pending_reads)?;
        self.inner.semantic_is_pending(id)
    }

    fn has_ready_memories(&self) -> Result<bool, SemanticStoreError> {
        next(&self.ready_memory_queries)?;
        self.inner.has_ready_memories()
    }
}

type Attribution = (&'static str, Option<JobId>, Option<RevisionId>);

struct Run {
    _root: tempfile::TempDir,
    peers: Arc<SemanticPeers>,
    store: Arc<SqliteStore>,
    faulty: Arc<Faulty>,
    job: JobId,
    workflows: Workflows,
    abandoned: CancellationToken,
    diagnostics: Arc<Mutex<Vec<Attribution>>>,
}

async fn scripted(
    content: &[u8],
    revisions: Vec<StoreFailure>,
    complete: Vec<StoreFailure>,
    fail: Vec<StoreFailure>,
) -> Run {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("vault");
    let store = open_store(&path);
    let faulty = Arc::new(Faulty {
        revisions: Mutex::new(revisions.into_iter().map(Some).collect()),
        complete: Mutex::new(complete),
        fail: Mutex::new(fail),
        ..Faulty::new(store.clone())
    });
    let diagnostics = Arc::new(Mutex::new(Vec::new()));
    let abandoned = CancellationToken::new();
    let seen = diagnostics.clone();
    let peers = test_peers();
    let workflows = Workflows::launch(
        location(&store),
        faulty.clone(),
        Markdown,
        &peers,
        abandoned.clone(),
        move |e| {
            seen.lock()
                .unwrap()
                .push((e.cause, e.job_id.clone(), e.revision_id))
        },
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
        peers,
        store,
        faulty,
        job,
        workflows,
        abandoned,
        diagnostics,
    }
}

#[tokio::test]
async fn lost_middle_and_final_extraction_commits_resume_without_reinserting_prefix() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("vault");
    let store = open_store(&path);
    let faulty = Arc::new(Faulty {
        lost_extract_acks: Mutex::new(vec![2000, 1000]),
        observed_append_positions: Some(Mutex::default()),
        ..Faulty::new(store.clone())
    });
    let peers = test_peers();
    let (diagnostics, mut log) = tokio::sync::mpsc::unbounded_channel();
    let workflows = Workflows::launch(
        location(&store),
        faulty.clone(),
        Markdown,
        &peers,
        CancellationToken::new(),
        move |error| {
            let _ = diagnostics.send((error.cause, error.effect));
        },
    )
    .await
    .unwrap();
    let job = Ingestion::new(store.clone(), workflows.start_port())
        .submit(
            RequestId::new("lost-extraction-acks".into()).unwrap(),
            vec![(
                SourceKey::new("note".into()).unwrap(),
                "# A\n\nneedle\n\n".repeat(2001).into_bytes(),
            )],
        )
        .unwrap()
        .job_id;
    assert_eq!(readiness(&store, &job).await, LexicalState::Ready);
    for cause in ["storage_busy", "storage_io"] {
        assert_eq!(
            timeout(Duration::from_secs(5), log.recv()).await.unwrap(),
            Some((cause, luggage_domain::EffectStatus::Unknown))
        );
    }
    let db = open_pool(&path, location(&store).1, 1).await.unwrap();
    let counts: (i64, i64, i64) =
        sqlx::query_as("SELECT count(*), min(position), max(position) FROM memories")
            .fetch_one(&db)
            .await
            .unwrap();
    assert_eq!(counts, (2001, 0, 2000));
    let revision = store.job_revisions(&job).unwrap()[0];
    timeout(Duration::from_secs(5), async {
        while !sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS(SELECT 1 FROM workflow_status WHERE workflow_uuid=?1)",
        )
        .bind(format!("semantic-{}", revision.get()))
        .fetch_one(&db)
        .await
        .unwrap()
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(faulty.lost_extract_acks.lock().unwrap().is_empty());
    assert_eq!(
        *faulty
            .observed_append_positions
            .as_ref()
            .unwrap()
            .lock()
            .unwrap(),
        [0, 1000, 2000]
    );
    workflows.shutdown().await;
}

#[tokio::test]
async fn lost_failure_cleanup_acknowledgement_repeats_without_writing() {
    struct PanicAfterPrefix;

    impl luggage_application::MemoryExtractor for PanicAfterPrefix {
        fn extract<'a>(
            &self,
            original: &'a str,
            kind: luggage_domain::SourceType,
            key: &SourceKey,
        ) -> Box<dyn Iterator<Item = Memory<'a>> + 'a> {
            Box::new(
                Markdown
                    .extract(original, kind, key)
                    .enumerate()
                    .map(|(position, memory)| {
                        assert!(
                            position < 1000,
                            "test extraction failure after the first batch"
                        );
                        memory
                    }),
            )
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let store = open_store(&dir.path().join("vault"));
    let (path, identity) = store.location();
    let pool = open_pool(path, identity, 1).await.unwrap();
    sqlx::query(
        "CREATE TRIGGER refuse_second_failure_write BEFORE UPDATE OF lexical ON revisions
         WHEN OLD.lexical='failed'
         BEGIN SELECT RAISE(ABORT, 'a repeated cleanup must not write'); END",
    )
    .execute(&pool)
    .await
    .unwrap();

    let faulty = Arc::new(Faulty {
        cleanup_acks: Some(AtomicUsize::new(0)),
        observed_append_positions: Some(Mutex::default()),
        ..Faulty::new(store.clone())
    });
    let peers = test_peers();
    let (diagnostics, mut log) = tokio::sync::mpsc::unbounded_channel();
    let workflows = Workflows::launch(
        location(&store),
        faulty.clone(),
        PanicAfterPrefix,
        &peers,
        CancellationToken::new(),
        move |error| {
            let _ = diagnostics.send((
                error.operation,
                error.cause,
                error.effect,
                error.retryability,
            ));
        },
    )
    .await
    .unwrap();
    let job = Ingestion::new(store.clone(), workflows.start_port())
        .submit(
            RequestId::new("lost-cleanup-ack".into()).unwrap(),
            vec![(
                SourceKey::new("note".into()).unwrap(),
                "# Section\n\nneedle\n\n".repeat(1001).into_bytes(),
            )],
        )
        .unwrap()
        .job_id;
    for expected in [
        (
            "extract",
            "extractor_panicked",
            EffectStatus::NotApplied,
            Retryability::Permanent,
        ),
        (
            "fail_revision",
            "storage_io",
            EffectStatus::Unknown,
            Retryability::Retryable,
        ),
    ] {
        assert_eq!(
            timeout(Duration::from_secs(5), log.recv()).await.unwrap(),
            Some(expected)
        );
    }
    timeout(Duration::from_secs(5), async {
        while !sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS(SELECT 1 FROM workflow_status WHERE name='extraction' AND status='SUCCESS')",
        )
        .fetch_one(&pool)
        .await
        .unwrap()
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("extraction workflow did not finish repeating cleanup");
    assert_eq!(
        *faulty
            .observed_append_positions
            .as_ref()
            .unwrap()
            .lock()
            .unwrap(),
        [0],
        "the first batch must have been appended before the extractor failed"
    );
    assert_eq!(faulty.cleanup_acks.as_ref().unwrap().load(Relaxed), 2);
    assert_eq!(store.job(&job).unwrap().lexical(), LexicalState::Failed);
    let remaining: (i64, i64) = sqlx::query_as(
        "SELECT (SELECT count(*) FROM memories),
                (SELECT count(*) FROM memory_fts WHERE memory_fts MATCH 'needle')",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(
        remaining,
        (0, 0),
        "cleanup must remove memories and FTS hits"
    );
    assert!(log.try_recv().is_err(), "unexpected cleanup diagnostic");
    workflows.shutdown().await;
}

#[tokio::test]
async fn failed_extraction_checkpoint_recovers_in_the_running_engine() {
    let dir = tempfile::tempdir().unwrap();
    let store = open_store(&dir.path().join("vault"));
    let abandoned = CancellationToken::new();
    let peers = test_peers();
    let workflows = Workflows::launch(
        location(&store),
        store.clone(),
        Markdown,
        &peers,
        abandoned.clone(),
        |error| panic!("{error}"),
    )
    .await
    .unwrap();
    let (path, identity) = store.location();
    let pool = open_pool(path, identity, 1).await.unwrap();
    sqlx::query(
        "CREATE TRIGGER reject_checkpoint BEFORE INSERT ON operation_outputs
        WHEN NEW.function_name='extract-revision' BEGIN SELECT RAISE(ABORT, 'test rejection'); END",
    )
    .execute(&pool)
    .await
    .unwrap();
    let job = Ingestion::new(store.clone(), workflows.start_port())
        .submit(
            RequestId::new("recover-checkpoint".into()).unwrap(),
            vec![(SourceKey::new("note".into()).unwrap(), b"needle".to_vec())],
        )
        .unwrap()
        .job_id;
    assert_eq!(readiness(&store, &job).await, LexicalState::Ready);
    let wait_for = |condition: &'static str| {
        let pool = &pool;
        let abandoned = &abandoned;
        async move {
            let query = format!(
                "SELECT EXISTS(SELECT 1 FROM workflow_status WHERE name='extraction' AND {condition})"
            );
            timeout(Duration::from_secs(5), async {
                loop {
                    tokio::select! {
                        biased;
                        _ = abandoned.cancelled() => panic!("engine abandoned after a checkpoint error"),
                        found = sqlx::query_scalar::<_, bool>(&query).fetch_one(pool) => {
                            if found.unwrap() { break; }
                        }
                    }
                    sleep(Duration::from_millis(20)).await;
                }
            }).await.unwrap_or_else(|_| panic!("workflow never reached {condition}"));
        }
    };
    wait_for("recovery_attempts > 1").await;
    sqlx::query("DROP TRIGGER reject_checkpoint")
        .execute(&pool)
        .await
        .unwrap();
    wait_for("status='SUCCESS'").await;
    assert!(!abandoned.is_cancelled());
    workflows.shutdown().await;
}

#[tokio::test]
async fn transient_failures_retry_and_log_each_cause_once() {
    use StoreFailure::{Busy, Full};
    let run = scripted(b"text", vec![Busy], vec![Full, Busy, Full], vec![]).await;
    assert_eq!(readiness(&run.store, &run.job).await, LexicalState::Ready);
    let unsignalled = Ingestion::new(run.store.clone(), NoWorkflowStart)
        .submit(
            RequestId::new("unsignalled".into()).unwrap(),
            vec![(SourceKey::new("second".into()).unwrap(), b"second".to_vec())],
        )
        .unwrap()
        .job_id;
    // Let idle native queue polls run after the retried submission.
    sleep(Duration::from_millis(350)).await;
    run.workflows.shutdown().await;
    assert_eq!(run.faulty.scans(), 1);
    let id = run.store.job_revisions(&run.job).unwrap()[0];
    assert_eq!(
        *run.diagnostics.lock().unwrap(),
        [
            ("storage_busy", Some(run.job.clone()), None),
            ("storage_full", None, Some(id)),
            ("storage_busy", None, Some(id)),
        ]
    );
    assert!(!run.abandoned.is_cancelled());
    assert_eq!(
        run.store.job(&unsignalled).unwrap().lexical(),
        LexicalState::Pending
    );
    let restarted = Workflows::launch(
        location(&run.store),
        run.faulty.clone(),
        Markdown,
        &run.peers,
        run.abandoned.clone(),
        |error| panic!("{error}"),
    )
    .await
    .unwrap();
    assert_eq!(
        readiness(&run.store, &unsignalled).await,
        LexicalState::Ready
    );
    restarted.shutdown().await;
    assert_eq!(run.faulty.scans(), 2);
    assert!(!run.abandoned.is_cancelled());
}

#[tokio::test]
async fn permanent_failures_are_recorded_even_when_recording_fails_first() {
    let run = scripted(&[0xff], vec![], vec![], vec![StoreFailure::Full]).await;
    assert_eq!(readiness(&run.store, &run.job).await, LexicalState::Failed);
    run.workflows.shutdown().await;
    assert_eq!(
        run.diagnostics
            .lock()
            .unwrap()
            .iter()
            .map(|error| error.0)
            .collect::<Vec<_>>(),
        ["invalid_original_utf8", "storage_full"]
    );
    assert!(!run.abandoned.is_cancelled());
}

#[tokio::test]
async fn retries_start_in_order_and_unstarted_parts_recover_after_shutdown() {
    for restart in [false, true] {
        exercise_retry_backlog(restart).await;
    }
}

async fn exercise_retry_backlog(restart: bool) {
    use luggage_application::PreparedSource;
    use luggage_domain::{ContentHash, JobState, SourceType};

    let root = tempfile::tempdir().unwrap();
    let store = open_store(&root.path().join("vault"));
    let key = SourceKey::new("omp:backlog".into()).unwrap();
    let mut body = Vec::new();
    let mut jobs = Vec::new();
    for part in 1..=40 {
        body.extend_from_slice(b"needle\n");
        let job = JobId::new(format!("part-{part}")).unwrap();
        store
            .submit(
                &RequestId::new(job.as_str().into()).unwrap(),
                &job,
                &[PreparedSource {
                    key: key.clone(),
                    hash: ContentHash::new([part; 32]),
                    content: body.clone(),
                    kind: SourceType::Session,
                    head_len: 0,
                    index: 0,
                }],
            )
            .unwrap();
        let revision = store.job_revisions(&job).unwrap()[0];
        store
            .fail_revision(RevisionAttempt::first(revision))
            .unwrap();
        jobs.push(job);
    }

    let peers = test_peers();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let log = seen.clone();
    let workflows = Workflows::launch(
        location(&store),
        store.clone(),
        Markdown,
        &peers,
        CancellationToken::new(),
        move |error| {
            log.lock()
                .unwrap()
                .push((error.cause, error.job_id.clone(), error.revision_id))
        },
    )
    .await
    .unwrap();
    let (path, identity) = location(&store);
    let pool = open_pool(&path, identity, 1).await.unwrap();
    sqlx::raw_sql(
        "CREATE TABLE refused_start (id TEXT NOT NULL);
         CREATE TRIGGER reject_start BEFORE INSERT ON workflow_status
         BEGIN
             INSERT INTO refused_start VALUES (NEW.workflow_uuid);
             SELECT RAISE(FAIL, 'start rejected');
         END;",
    )
    .execute(&pool)
    .await
    .unwrap();
    let job = jobs.last().unwrap();
    Ingestion::new(store.clone(), workflows.start_port())
        .retry_failed(job.clone())
        .unwrap();
    let blocked_ids = timeout(Duration::from_secs(5), async {
        loop {
            let ids =
                sqlx::query_scalar::<_, String>("SELECT id FROM refused_start ORDER BY rowid")
                    .fetch_all(&pool)
                    .await
                    .unwrap();
            if ids.len() >= 3 {
                break ids;
            }
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    let first = store.job_revisions(&jobs[0]).unwrap()[0];
    let expected = attempt_id(
        "revision",
        RevisionAttempt {
            id: first,
            retries: 1,
        },
    );
    assert!(
        blocked_ids.iter().all(|id| id == &expected),
        "{blocked_ids:?}"
    );
    assert_eq!(
        *seen.lock().unwrap(),
        [("workflow_start_failed", Some(job.clone()), Some(first))]
    );
    assert!(
        jobs.iter()
            .all(|job| store.job(job).unwrap().state() == JobState::Accepted)
    );

    let workflows = if restart {
        workflows.shutdown().await;
        sqlx::query("DROP TRIGGER reject_start")
            .execute(&pool)
            .await
            .unwrap();
        Workflows::launch(
            location(&store),
            store.clone(),
            Markdown,
            &peers,
            CancellationToken::new(),
            |error| panic!("{error}"),
        )
        .await
        .unwrap()
    } else {
        sqlx::query("DROP TRIGGER reject_start")
            .execute(&pool)
            .await
            .unwrap();
        workflows
    };
    let completed = timeout(Duration::from_secs(20), async {
        while store.job(job).unwrap().state() != JobState::Succeeded {
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    assert!(
        completed.is_ok(),
        "retry backlog did not finish (restart={restart}): {:?}",
        store.job(job).unwrap()
    );
    assert!(
        jobs.iter()
            .all(|job| store.job(job).unwrap().state() == JobState::Succeeded)
    );
    if !restart {
        timeout(Duration::from_secs(2), async {
            while !workflows.start.0.starting.lock().unwrap().is_empty() {
                sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("successful retry batch retained reservations");
    }
    workflows.shutdown().await;
}

#[tokio::test]
async fn retry_batch_skips_a_foreign_reservation() {
    let root = tempfile::tempdir().unwrap();
    let store = open_store(&root.path().join("vault"));
    let peers = test_peers();
    let workflows = Workflows::launch(
        location(&store),
        store.clone(),
        Markdown,
        &peers,
        CancellationToken::new(),
        |error| panic!("{error}"),
    )
    .await
    .unwrap();
    let (job, revisions) = pending_pair(&store);
    for id in revisions {
        store.fail_revision(RevisionAttempt::first(id)).unwrap();
    }
    let (_, attempts) = store.retry_failed(&job.job_id).unwrap();
    let [first, second] = attempts.as_slice() else {
        panic!("expected two retry attempts");
    };
    let reserved = attempt_id("revision", *first);
    let runnable = attempt_id("revision", *second);
    let start = workflows.start_port();
    let starting = &start.0.starting;
    assert!(starting.lock().unwrap().insert(reserved.clone()));
    start.start_retries(&job.job_id, attempts);

    let (path, identity) = location(&store);
    let pool = open_pool(&path, identity, 1).await.unwrap();
    let started = timeout(Duration::from_secs(5), async {
        loop {
            let ids = sqlx::query_scalar::<_, String>(
                "SELECT workflow_uuid FROM workflow_status WHERE workflow_uuid IN (?, ?)",
            )
            .bind(&reserved)
            .bind(&runnable)
            .fetch_all(&pool)
            .await
            .unwrap();
            if ids.contains(&runnable) && !starting.lock().unwrap().contains(&runnable) {
                break ids;
            }
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("retry batch did not start past the foreign reservation");
    assert_eq!(started, [runnable]);
    assert_eq!(*starting.lock().unwrap(), BTreeSet::from([reserved]));
    workflows.shutdown().await;
}

#[tokio::test]
async fn background_failures_are_attributed_once_to_their_jobs() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("vault");
    let store = open_store(&path);
    let seen = Arc::new(Mutex::new(Vec::new()));
    let log = seen.clone();
    let faulty = Arc::new(Faulty {
        revisions: Mutex::new(vec![Some(StoreFailure::Corrupt)]),
        ..Faulty::new(store.clone())
    });
    let abandoned = CancellationToken::new();
    let peers = test_peers();
    let workflows = Workflows::launch(
        location(&store),
        faulty,
        Markdown,
        &peers,
        abandoned.clone(),
        move |error| {
            log.lock().unwrap().push((
                error.cause,
                error.operation,
                error.retryability,
                error.effect,
                error.job_id.clone(),
            ));
        },
    )
    .await
    .unwrap();
    let job = Ingestion::new(store.clone(), workflows.start_port())
        .submit(
            RequestId::new("request".into()).unwrap(),
            vec![(SourceKey::new("note".into()).unwrap(), b"text".to_vec())],
        )
        .unwrap()
        .job_id;
    timeout(Duration::from_secs(5), abandoned.cancelled())
        .await
        .unwrap();

    let (path, identity) = location(&store);
    let pool = open_pool(&path, identity, 1).await.unwrap();
    sqlx::raw_sql(
        "CREATE TABLE test_attempts (n INTEGER NOT NULL);
         INSERT INTO test_attempts VALUES (0);
         CREATE TRIGGER reject_start BEFORE INSERT ON workflow_status
         BEGIN
             UPDATE test_attempts SET n = n + 1;
             SELECT RAISE(FAIL, 'start rejected');
         END;",
    )
    .execute(&pool)
    .await
    .unwrap();
    let other = JobId::new("other".into()).unwrap();
    workflows.start_port().start_job(&other);
    // RAISE(FAIL) preserves the counter even though the workflow insert fails.
    timeout(Duration::from_secs(5), async {
        while sqlx::query_scalar::<_, i64>("SELECT n FROM test_attempts")
            .fetch_one(&pool)
            .await
            .unwrap()
            < 3
        {
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("start did not make three attempts");
    workflows.shutdown().await;
    assert_eq!(
        *seen.lock().unwrap(),
        [
            (
                "storage_corrupt",
                "extract",
                Retryability::Permanent,
                EffectStatus::NotApplied,
                Some(job)
            ),
            (
                "workflow_start_failed",
                "schedule",
                Retryability::Retryable,
                EffectStatus::Unknown,
                Some(other)
            ),
        ]
    );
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
        while run.diagnostics.lock().unwrap().is_empty() {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let begun = std::time::Instant::now();
    run.workflows.shutdown().await;
    assert!(begun.elapsed() < Duration::from_secs(2));
    assert!(!run.abandoned.is_cancelled(), "a stop is not abandonment");
    let next = Workflows::launch(
        location(&run.store),
        run.store.clone(),
        Markdown,
        &run.peers,
        run.abandoned,
        |e| panic!("{e}"),
    )
    .await
    .unwrap();
    assert_eq!(readiness(&run.store, &run.job).await, LexicalState::Ready);
    next.shutdown().await;
}
