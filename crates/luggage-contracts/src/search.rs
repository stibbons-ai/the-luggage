use std::{
    collections::HashSet,
    time::{Duration, Instant},
};

use luggage_application::{
    ExtractionStore, IngestionStore, PointId, PointPayload, PreparedSource, RankedMemory,
    SEARCH_CANDIDATES, SearchStore, VectorMatch,
};
use luggage_domain::{
    ContentHash, JobId, MatchMethod, Memory, RequestId, SearchFilters, SearchLimit, SearchQuery,
    SourceKey, SourceType,
};

pub fn search_store_contract(store: &(impl IngestionStore + ExtractionStore + SearchStore)) {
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
    let memory = |text| Memory {
        text,
        heading: None,
    };
    store
        .complete_revision(
            distractors,
            &(0..70)
                .map(|_| memory("needle needle needle"))
                .collect::<Vec<_>>(),
        )
        .unwrap();
    store
        .complete_revision(superseded, &[memory("needle")])
        .unwrap();
    for revision in [eligible, copy] {
        store
            .complete_revision(revision, &[memory("é needle")])
            .unwrap();
    }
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
        store.semantic_scope(&filters, deadline()).unwrap(),
        [ContentHash::new([7; 32])]
    );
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
        chunk(SourceKey::new("a".into()).unwrap(), 9, 0, 0, 6),
    ];
    assert_eq!(
        store.resolve_chunks(&chunks, &filters, deadline()).unwrap(),
        [Some(ids[0]), None, None, None, None, None, None, None, None]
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

    ranked[0].lexical = true;
    let hits = store
        .search_hits(&query, &filters, &ranked, limit, deadline())
        .unwrap();
    assert_eq!(hits[0].excerpt, "é needle");
    assert_eq!(
        hits[0].match_methods,
        [MatchMethod::Lexical, MatchMethod::Semantic]
    );
    for filters in [
        SearchFilters::new(Some(source.clone()), Some(SourceType::Session), None, None).unwrap(),
        SearchFilters::new(Some(source.clone()), None, None, Some(recorded)).unwrap(),
    ] {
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
    store
        .complete_revision(replacement, &[memory("needle")])
        .unwrap();
    let filters = SearchFilters::new(Some(source), None, None, None).unwrap();
    assert_eq!(
        store.semantic_scope(&filters, deadline()).unwrap(),
        [ContentHash::new([6; 32])]
    );
    assert!(
        store
            .search_hits(&query, &filters, &ranked, limit, deadline())
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        store
            .resolve_chunks(&chunks[..1], &filters, deadline())
            .unwrap(),
        [None]
    );
}
