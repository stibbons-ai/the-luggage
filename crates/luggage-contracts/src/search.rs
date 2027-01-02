use std::{
    collections::HashSet,
    time::{Duration, Instant},
};

use luggage_application::{
    ExtractionStore, IngestionStore, PointId, PointPayload, PreparedSource, RankedMemory,
    SEARCH_CANDIDATES, SearchStore, SemanticStore, VectorMatch,
};
use luggage_domain::{
    ContentHash, JobId, MatchMethod, Memory, RequestId, SearchFilters, SearchLimit, SearchQuery,
    SourceKey, SourceType,
};

use crate::ExtractionFixture;

pub fn search_store_contract(
    store: &(impl IngestionStore + ExtractionStore + SearchStore + SemanticStore),
) {
    let deadline = || Instant::now() + Duration::from_secs(5);
    let submit = |request: &str, key: &str, hash| {
        let job = JobId::new(request.into()).unwrap();
        let accepted = store
            .submit(
                &RequestId::new(request.into()).unwrap(),
                &job,
                &[PreparedSource {
                    key: SourceKey::new(key.into()).unwrap(),
                    hash: ContentHash::new([hash; 32]),
                    content: vec![],
                    kind: SourceType::Markdown,
                    head_len: 0,
                    index: 0,
                }],
            )
            .unwrap();
        (
            store.job_revisions(&job).unwrap()[0],
            accepted.accepted_at_unix_ms,
        )
    };
    let (distractors, _) = submit("distractors", "a", 9);
    let (superseded, _) = submit("old", "z", 8);
    let (eligible, recorded) = submit("new", "z", 7);
    let (copy, _) = submit("copy", "other", 7);
    submit("pending", "pending", 5);
    let memory = |text: &'static str| Memory {
        text: text.into(),
        heading: None,
    };
    store
        .finish_fixture(
            luggage_application::RevisionAttempt::first(distractors),
            &(0..70)
                .map(|_| memory("needle needle needle"))
                .collect::<Vec<_>>(),
        )
        .unwrap();
    store
        .finish_fixture(
            luggage_application::RevisionAttempt::first(superseded),
            &[memory("needle")],
        )
        .unwrap();
    store
        .finish_fixture(
            luggage_application::RevisionAttempt::first(eligible),
            &[memory("é needle"), memory("unrelated")],
        )
        .unwrap();
    store
        .finish_fixture(
            luggage_application::RevisionAttempt::first(copy),
            &[memory("é needle")],
        )
        .unwrap();
    store
        .mark_semantic_failed(luggage_application::RevisionAttempt::first(eligible))
        .unwrap();
    submit("again", "z", 7);

    let source = SourceKey::new("z".into()).unwrap();
    let filters = SearchFilters::new(
        Some(source.clone()),
        Some(SourceType::Markdown),
        Some(recorded),
        Some(recorded + 1),
    )
    .unwrap();
    let query = SearchQuery::new("needle".into()).unwrap();
    let source_only = SearchFilters::new(Some(source.clone()), None, None, None).unwrap();
    let unfiltered = SearchFilters::default();
    let candidates = store
        .lexical_candidates(&query, &unfiltered, deadline())
        .unwrap();
    assert_eq!(candidates.len(), SEARCH_CANDIDATES);
    assert_eq!(
        candidates.iter().collect::<HashSet<_>>().len(),
        SEARCH_CANDIDATES
    );
    let ids = store
        .lexical_candidates(&query, &filters, deadline())
        .unwrap();
    assert_eq!(ids.len(), 1);
    assert_eq!(
        store
            .lexical_candidates(&query, &source_only, deadline())
            .unwrap(),
        ids
    );
    assert_eq!(
        store.semantic_scope(&source_only, deadline()).unwrap(),
        [ContentHash::new([7; 32])]
    );
    let scope = store.semantic_scope(&unfiltered, deadline()).unwrap();
    assert_eq!(scope.len(), 2);
    assert!(scope.contains(&ContentHash::new([7; 32])));
    assert!(scope.contains(&ContentHash::new([9; 32])));
    let chunk = |key, hash, position, start, end| VectorMatch {
        id: PointId::parse("00000000-0000-4000-8000-000000000001").unwrap(),
        payload: Some(PointPayload {
            key,
            hash: ContentHash::new([hash; 32]),
            position,
            start,
            end,
        }),
    };
    let chunks = [
        chunk(source.clone(), 7, 0, 3, 9),
        chunk(source.clone(), 7, 0, 1, 9),
        chunk(source.clone(), 7, 0, 3, 10),
        chunk(source.clone(), 7, 0, 3, 2),
        chunk(source.clone(), 7, 0, 3, 3),
        chunk(source.clone(), 7, 0, 0, 1),
        chunk(source.clone(), 7, 32, 0, 9),
        chunk(source.clone(), 8, 0, 0, 6),
        chunk(source.clone(), 6, 0, 3, 9),
        chunk(SourceKey::new("a".into()).unwrap(), 9, 0, 0, 6),
    ];
    assert_eq!(
        store.resolve_chunks(&chunks, &filters, deadline()).unwrap(),
        [
            Some(ids[0]),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None
        ]
    );
    assert_eq!(
        store
            .resolve_chunks(&chunks[7..], &source_only, deadline())
            .unwrap(),
        [None, None, None]
    );
    let other = SourceKey::new("other".into()).unwrap();
    let other_filters = SearchFilters::new(Some(other.clone()), None, None, None).unwrap();
    let other_ids = store
        .lexical_candidates(&query, &other_filters, deadline())
        .unwrap();
    assert_eq!(other_ids.len(), 1);
    assert_ne!(ids[0], other_ids[0]);
    assert_eq!(
        store
            .resolve_chunks(
                &[chunk(source.clone(), 7, 0, 3, 9), chunk(other, 7, 0, 3, 9)],
                &unfiltered,
                deadline(),
            )
            .unwrap(),
        [Some(ids[0]), Some(other_ids[0])]
    );
    let mut ranked = [RankedMemory {
        id: ids[0],
        lexical: false,
        semantic_start: Some(3),
    }];
    let limit = SearchLimit::default();
    let hits = store
        .search_hits(&query, &filters, &ranked, limit, deadline())
        .unwrap();
    let hit = &hits[0];
    assert_eq!(
        (
            hit.key.as_str(),
            hit.source_type,
            hit.recorded_at_unix_ms,
            hit.excerpt.as_str()
        ),
        ("z", SourceType::Markdown, recorded, "needle")
    );
    assert_eq!(hit.match_methods, [MatchMethod::Semantic]);
    let long_term = SearchQuery::new("a-".repeat(32) + "a").unwrap();
    let hits = store
        .search_hits(&long_term, &filters, &ranked, limit, deadline())
        .unwrap();
    assert_eq!(hits[0].excerpt, "needle");

    ranked[0].lexical = true;
    let hits = store
        .search_hits(&query, &filters, &ranked, limit, deadline())
        .unwrap();
    assert_eq!(hits[0].excerpt, "é needle");
    assert_eq!(
        hits[0].match_methods,
        [MatchMethod::Lexical, MatchMethod::Semantic]
    );
    ranked[0].lexical = false;
    assert!(
        store
            .search_hits(&query, &other_filters, &ranked, limit, deadline())
            .unwrap()
            .is_empty()
    );
    for filters in [
        SearchFilters::new(Some(source.clone()), Some(SourceType::Session), None, None).unwrap(),
        SearchFilters::new(Some(source.clone()), None, Some(recorded + 1), None).unwrap(),
        SearchFilters::new(Some(source.clone()), None, None, Some(recorded)).unwrap(),
    ] {
        assert_eq!(
            store
                .resolve_chunks(&chunks[..1], &filters, deadline())
                .unwrap(),
            [None],
            "{filters:?}"
        );
        assert!(
            store
                .lexical_candidates(&query, &filters, deadline())
                .unwrap()
                .is_empty()
        );
        assert!(
            store
                .semantic_scope(&filters, deadline())
                .unwrap()
                .is_empty()
        );
        assert!(
            store
                .search_hits(&query, &filters, &ranked, limit, deadline())
                .unwrap()
                .is_empty()
        );
    }

    let (replacement, _) = submit("replacement", "z", 6);
    let attempt = luggage_application::RevisionAttempt::first(replacement);
    assert!(
        store
            .append_memories(attempt, 1, &[memory("gap")], false)
            .is_err()
    );
    assert!(
        store
            .append_memories(attempt, 0, &[memory("needle")], false)
            .unwrap()
    );
    assert!(
        store
            .append_memories(attempt, 0, &[memory("needle")], false)
            .unwrap()
    );
    assert_eq!(
        store
            .pending_original(attempt)
            .unwrap()
            .unwrap()
            .stored_memories,
        1
    );
    assert_eq!(
        store.semantic_scope(&source_only, deadline()).unwrap(),
        [ContentHash::new([7; 32])]
    );
    assert!(store.append_memories(attempt, 0, &[], true).is_err());
    assert!(store.append_memories(attempt, 1, &[], true).unwrap());
    assert!(!store.append_memories(attempt, 1, &[], true).unwrap());
    assert_eq!(
        store.semantic_scope(&source_only, deadline()).unwrap(),
        [ContentHash::new([6; 32])]
    );
    assert!(
        store
            .search_hits(&query, &source_only, &ranked, limit, deadline())
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        store
            .resolve_chunks(&chunks[..1], &source_only, deadline())
            .unwrap(),
        [None]
    );
}
