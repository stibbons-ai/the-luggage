use luggage_application::{
    ExtractionStore, IngestionStore, PreparedSource, RevisionAttempt, SemanticStore,
};
use luggage_domain::{
    ContentHash, JobId, JobState, LexicalState, Memory, RequestId, SemanticState, SourceKey,
    SourceType,
};

pub fn preview_contract(store: &impl IngestionStore) {
    use luggage_application::SourceChange::{Modified, New, Unchanged};
    use luggage_domain::{DomainError, EffectStatus};

    let prepare = |key: &str, hash, text: &[u8], kind| PreparedSource {
        key: SourceKey::new(key.into()).unwrap(),
        hash: ContentHash::new([hash; 32]),
        content: text.to_vec(),
        kind,
        head_len: 0,
        index: 1,
    };
    let markdown = |hash| prepare("notes", hash, b"notes", SourceType::Markdown);
    let session = |hash, body: &[u8]| prepare("omp:id", hash, body, SourceType::Session);
    let submit = |id: &str, source: PreparedSource| {
        store.submit(
            &RequestId::new(id.into()).unwrap(),
            &JobId::new(id.into()).unwrap(),
            &[source],
        )
    };
    let preview = |id: &str, source: &PreparedSource| {
        store.preview(&RequestId::new(id.into()).unwrap(), source)
    };
    for _ in 0..2 {
        assert_eq!(preview("unused", &markdown(1)).unwrap(), New);
        assert_eq!(preview("unused", &session(3, b"line\n")).unwrap(), New);
    }
    submit("one", markdown(1)).unwrap();
    assert_eq!(preview("one", &markdown(1)).unwrap(), Unchanged);
    submit("two", markdown(2)).unwrap();
    for input in [
        markdown(2),
        prepare("changed-key", 1, b"notes", SourceType::Markdown),
    ] {
        let refused = DomainError::from(preview("one", &input).unwrap_err());
        let submit = DomainError::from(submit("one", input).unwrap_err());
        assert_eq!(
            (refused.code, refused.cause, refused.effect),
            (submit.code, "source_set_changed", EffectStatus::NotApplied)
        );
    }
    assert_eq!(preview("one", &markdown(1)).unwrap(), Modified);
    assert_eq!(preview("unused", &markdown(2)).unwrap(), Unchanged);
    submit("three", markdown(1)).unwrap();
    assert_eq!(preview("unused", &markdown(1)).unwrap(), Unchanged);

    let cross_type = || prepare("omp:cross-type", 7, b"line\n", SourceType::Session);
    let original = submit(
        "cross-type",
        prepare("omp:cross-type", 7, b"line\n", SourceType::Markdown),
    )
    .unwrap();
    assert_eq!(submit("cross-type", cross_type()).unwrap(), original);
    assert_eq!(preview("cross-type", &cross_type()).unwrap(), Unchanged);
    let refused = DomainError::from(preview("unused", &cross_type()).unwrap_err());
    assert_eq!(refused.cause, "source_type_mismatch");

    let original = || PreparedSource {
        head_len: b"first\n".len(),
        ..session(3, b"first\nline\n")
    };
    submit("session", original()).unwrap();
    let extension = || session(4, b"line\nmore\n");
    assert_eq!(preview("unused", &extension()).unwrap(), Modified);
    assert_eq!(preview("unused", &extension()).unwrap(), Modified);
    submit("extension", extension()).unwrap();
    let retitled = PreparedSource {
        head_len: b"later\n".len(),
        ..session(8, b"later\nline\nmore\nnext\n")
    };
    assert_eq!(preview("retitled", &retitled).unwrap(), Modified);
    submit("retitled", retitled).unwrap();
    assert_eq!(preview("session", &original()).unwrap(), Unchanged);
    for (input, cause) in [
        (session(5, b"wrong\n"), "session_prefix_mismatch"),
        (session(6, b"line\n"), "session_shorter_than_stored"),
        (
            prepare("omp:id", 3, b"line\n", SourceType::Markdown),
            "source_type_mismatch",
        ),
    ] {
        let preview = DomainError::from(preview("unused", &input).unwrap_err());
        let submit = DomainError::from(submit("refused", input).unwrap_err());
        assert_eq!(
            (
                preview.code,
                preview.cause,
                preview.effect,
                preview.source_index
            ),
            (submit.code, cause, EffectStatus::NotApplied, Some(1))
        );
        assert_eq!(preview.cause, submit.cause);
    }
}

pub fn session_custody_contract(store: &impl IngestionStore) {
    use luggage_domain::{DomainError, EffectStatus, ErrorCode, Retryability};

    let prepare = |key: &str, hash, text: &[u8], kind, index| PreparedSource {
        key: SourceKey::new(key.into()).unwrap(),
        hash: ContentHash::new([hash; 32]),
        content: text.to_vec(),
        kind,
        head_len: 0,
        index,
    };
    let session = |hash, text: &[u8]| prepare("omp:original", hash, text, SourceType::Session, 0);
    let submit = |name: &str, sources: &[PreparedSource]| {
        store
            .submit(
                &RequestId::new(name.into()).unwrap(),
                &JobId::new(name.into()).unwrap(),
                sources,
            )
            .map_err(DomainError::from)
    };
    let base = b"record\nmore\n";
    let first = submit("seed", &[session(1, base)]).unwrap();
    submit("extension", &[session(2, b"record\nmore\nnext\n")]).unwrap();
    assert_eq!(submit("seed", &[session(1, base)]).unwrap(), first);
    let conflicting_type = || prepare("omp:original", 1, base, SourceType::Markdown, 0);
    assert_eq!(
        submit("seed", &[session(3, b"edited\n")]).unwrap_err().code,
        ErrorCode::RequestConflict
    );
    for (name, cause, input) in [
        (
            "edited",
            "session_prefix_mismatch",
            session(3, b"edited\nnext\n"),
        ),
        (
            "shorter",
            "session_shorter_than_stored",
            session(4, b"record\n"),
        ),
        (
            "edited-second-part",
            "session_prefix_mismatch",
            session(6, b"record\nmore\nneat\nmore\n"),
        ),
        (
            "shorter-second-part",
            "session_shorter_than_stored",
            session(7, b"record\nmore\nne"),
        ),
        ("repurposed", "source_type_mismatch", conflicting_type()),
    ] {
        let witness = |kind| prepare(name, 5, b"witness\n", kind, 1);
        let error = submit(name, &[witness(SourceType::Markdown), input]).unwrap_err();
        assert_eq!(
            (error.code, error.cause, error.source_index),
            (ErrorCode::SourceConflict, cause, Some(0))
        );
        assert_eq!(
            (error.retryability, error.effect),
            (Retryability::Permanent, EffectStatus::NotApplied)
        );
        submit(&format!("{name}-after"), &[witness(SourceType::Session)]).unwrap();
    }
}

pub fn session_search_contract(
    store: &(impl IngestionStore + ExtractionStore + luggage_application::SearchStore),
) {
    use luggage_application::{PointId, PointPayload, RankedMemory, VectorMatch};
    use luggage_domain::{SearchFilters, SearchLimit, SearchQuery};
    use std::time::{Duration, Instant};

    let key = SourceKey::new("omp:scope".into()).unwrap();
    let submit = |name: &str, hash, content: &[u8]| {
        let job = JobId::new(name.into()).unwrap();
        let receipt = store
            .submit(
                &RequestId::new(name.into()).unwrap(),
                &job,
                &[PreparedSource {
                    key: key.clone(),
                    hash: ContentHash::new([hash; 32]),
                    content: content.to_vec(),
                    kind: SourceType::Session,
                    head_len: 0,
                    index: 0,
                }],
            )
            .unwrap();
        (
            receipt,
            RevisionAttempt::first(store.job_revisions(&job).unwrap()[0]),
        )
    };
    let (a, first) = submit("scope-first", 1, b"a\n");
    let (b, second) = submit("scope-second", 2, b"a\nb\n");
    let (c, third) = submit("scope-third", 3, b"a\nb\nc\n");
    let (d, fourth) = submit("scope-fourth", 4, b"a\nb\nc\nd\n");
    let [a, b, c, d] = [a, b, c, d].map(|receipt| receipt.sources[0].hash);
    let complete = |attempt, text: &'static str| {
        store
            .complete_revision(
                attempt,
                &[Memory {
                    text: text.into(),
                    heading: None,
                }],
            )
            .unwrap()
    };
    let markdown_job = JobId::new("scope-markdown".into()).unwrap();
    let markdown = store
        .submit(
            &RequestId::new("scope-markdown".into()).unwrap(),
            &markdown_job,
            &[PreparedSource {
                key: SourceKey::new("scope-note".into()).unwrap(),
                hash: ContentHash::new([5; 32]),
                content: b"needle note".to_vec(),
                kind: SourceType::Markdown,
                head_len: 0,
                index: 0,
            }],
        )
        .unwrap()
        .sources[0]
        .hash;
    complete(
        RevisionAttempt::first(store.job_revisions(&markdown_job).unwrap()[0]),
        "needle note",
    );
    complete(second, "needle second");
    complete(fourth, "needle fourth");
    let filters =
        SearchFilters::new(Some(key.clone()), Some(SourceType::Session), None, None).unwrap();
    let deadline = || Instant::now() + Duration::from_secs(2);
    let query = SearchQuery::new("needle".into()).unwrap();
    let chunks = [(a, 1), (b, 2), (c, 3), (d, 4)].map(|(hash, id)| VectorMatch {
        id: PointId::parse(&format!("00000000-0000-4000-8000-00000000000{id}")).unwrap(),
        payload: Some(PointPayload {
            key: key.clone(),
            hash,
            position: 0,
            start: 0,
            end: 6,
        }),
    });
    let count = || {
        store
            .lexical_candidates(&query, &filters, deadline())
            .unwrap()
            .len()
    };
    let only_markdown_is_visible = || {
        for filters in [
            SearchFilters::default(),
            SearchFilters::new(None, Some(SourceType::Markdown), None, None).unwrap(),
        ] {
            let candidates = store
                .lexical_candidates(&query, &filters, deadline())
                .unwrap();
            assert_eq!(candidates.len(), 1);
            assert_eq!(
                store.semantic_scope(&filters, deadline()).unwrap(),
                [markdown]
            );
            assert_eq!(
                store.resolve_chunks(&chunks, &filters, deadline()).unwrap(),
                [None; 4]
            );
            let hits = store
                .search_hits(
                    &query,
                    &filters,
                    &[RankedMemory {
                        id: candidates[0],
                        lexical: true,
                        semantic_start: None,
                    }],
                    SearchLimit::default(),
                    deadline(),
                )
                .unwrap();
            assert_eq!(
                hits.iter().map(|hit| hit.hash).collect::<Vec<_>>(),
                [markdown]
            );
        }
    };
    only_markdown_is_visible();
    store.fail_revision(first).unwrap();
    only_markdown_is_visible();
    let (_, attempts) = store
        .retry_failed(&JobId::new("scope-first".into()).unwrap())
        .unwrap();
    let [retry]: [_; 1] = attempts.try_into().unwrap();
    complete(retry, "needle first");

    assert_eq!(count(), 2);
    let mut scoped = store.semantic_scope(&filters, deadline()).unwrap();
    scoped.sort_by_key(|hash| *hash.as_bytes());
    assert_eq!(scoped, [a, b]);
    let hidden = store.resolve_chunks(&chunks, &filters, deadline()).unwrap();
    assert!(hidden[..2].iter().all(Option::is_some));
    assert_eq!(hidden[2..], [None, None]);

    complete(third, "needle third");
    submit("scope-stale", 1, b"a\n");
    let mut scoped = store.semantic_scope(&filters, deadline()).unwrap();
    scoped.sort_by_key(|hash| *hash.as_bytes());
    assert_eq!(scoped, [a, b, c, d]);
    assert_eq!(count(), 4);
    let ranked = store
        .resolve_chunks(&chunks, &filters, deadline())
        .unwrap()
        .into_iter()
        .map(|id| RankedMemory {
            id: id.unwrap(),
            lexical: true,
            semantic_start: Some(0),
        })
        .collect::<Vec<_>>();
    let hits = store
        .search_hits(
            &query,
            &filters,
            &ranked,
            SearchLimit::default(),
            deadline(),
        )
        .unwrap();
    assert_eq!(
        hits.iter()
            .map(|hit| (hit.hash, hit.position, hit.excerpt.as_str()))
            .collect::<Vec<_>>(),
        [
            (a, 0, "needle first"),
            (b, 0, "needle second"),
            (c, 0, "needle third"),
            (d, 0, "needle fourth")
        ]
    );
}

pub fn session_readiness_contract(store: &(impl IngestionStore + ExtractionStore + SemanticStore)) {
    let submit = |job: &str, hash, body: &[u8]| {
        let job = JobId::new(job.into()).unwrap();
        let receipt = store
            .submit(
                &RequestId::new(job.as_str().into()).unwrap(),
                &job,
                &[PreparedSource {
                    key: SourceKey::new("omp:chain".into()).unwrap(),
                    hash: ContentHash::new([hash; 32]),
                    content: body.to_vec(),
                    kind: SourceType::Session,
                    head_len: 0,
                    index: 0,
                }],
            )
            .unwrap();
        let revision = store.job_revisions(&job).unwrap()[0];
        (receipt.job_id, RevisionAttempt::first(revision))
    };
    let (a, first) = submit("first", 1, b"a\n");
    let (b, second) = submit("second", 2, b"a\nb\n");
    let (c, third) = submit("third", 3, b"a\nb\nc\n");
    let states = |job: &JobId| {
        let receipt = store.job(job).unwrap();
        (receipt.lexical(), receipt.semantic(), receipt.state())
    };
    let complete = |attempt, text: &'static str| {
        store
            .complete_revision(
                attempt,
                &[Memory {
                    text: text.into(),
                    heading: None,
                }],
            )
            .unwrap()
    };
    complete(third, "third");
    store.mark_semantic_ready(third).unwrap();
    store.fail_revision(first).unwrap();
    assert_eq!(
        states(&c),
        (
            LexicalState::Pending,
            SemanticState::Pending,
            JobState::Accepted
        )
    );
    complete(second, "second");
    assert_eq!(
        states(&b),
        (
            LexicalState::Failed,
            SemanticState::Failed,
            JobState::Failed
        )
    );
    assert_eq!(states(&c), states(&b));
    let (_, attempts) = store.retry_failed(&c).unwrap();
    let retry = RevisionAttempt {
        id: first.id,
        retries: 1,
    };
    assert_eq!(attempts, [retry]);
    assert!(store.retry_failed(&c).unwrap().1.is_empty());
    assert_eq!(states(&a), states(&c));
    complete(retry, "first");
    assert_eq!(
        states(&c),
        (
            LexicalState::Ready,
            SemanticState::Pending,
            JobState::Accepted
        )
    );
    store.mark_semantic_failed(retry).unwrap();
    assert_eq!(
        states(&c),
        (
            LexicalState::Ready,
            SemanticState::Pending,
            JobState::Accepted
        )
    );
    store.mark_semantic_ready(second).unwrap();
    assert_eq!(
        states(&c),
        (LexicalState::Ready, SemanticState::Failed, JobState::Failed)
    );
    let (_, attempts) = store.retry_failed(&c).unwrap();
    let retry = RevisionAttempt {
        id: first.id,
        retries: 2,
    };
    assert_eq!(attempts, [retry]);
    assert!(store.pending_original(retry).unwrap().is_none());
    store.mark_semantic_ready(retry).unwrap();
    assert_eq!(
        states(&c),
        (
            LexicalState::Ready,
            SemanticState::Ready,
            JobState::Succeeded
        )
    );

    let (older, fourth) = submit("fourth", 4, b"a\nb\nc\nd\n");
    let (newer, fifth) = submit("fifth", 5, b"a\nb\nc\nd\ne\n");
    store.fail_revision(fourth).unwrap();
    store.fail_revision(fifth).unwrap();
    let (_, attempts) = store.retry_failed(&older).unwrap();
    let retry = RevisionAttempt {
        id: fourth.id,
        retries: 1,
    };
    assert_eq!(attempts, [retry]);
    complete(retry, "fourth");
    store.mark_semantic_ready(retry).unwrap();
    assert_eq!(states(&older).2, JobState::Succeeded);
    assert_eq!(
        states(&newer),
        (
            LexicalState::Failed,
            SemanticState::Failed,
            JobState::Failed
        )
    );
}
