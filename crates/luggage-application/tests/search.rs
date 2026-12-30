use std::{
    cell::RefCell,
    thread,
    time::{Duration, Instant},
};

use luggage_application::{
    EmbedError, Embedder, MissingPoints, Point, PointId, PointPayload, RankedMemory, Ranker,
    ReciprocalRankFusion, Search, SearchStore, SearchStrategy, SemanticSearch, StoreError,
    StoreFailure, VectorError, VectorMatch, VectorReadError, VectorSearch, VectorStore,
};
use luggage_domain::{
    ContentHash, EffectStatus, EmbeddingModel, ErrorCode, MatchMethod, MemoryId, Retryability,
    SearchFilters, SearchHit, SearchLimit, SearchMode, SearchQuery, SourceKey, SourceType,
    VaultName,
};

#[test]
fn fuses_distinct_memories_and_breaks_ties_lexically_then_semantically() {
    let [a, b, c, d, e] = [1, 2, 3, 4, 5].map(|id| MemoryId::new(id).unwrap());
    assert_eq!(
        ReciprocalRankFusion.rank(&[a, b, c], &[d, b, e]),
        [b, a, d, c, e]
    );
    assert_eq!(ReciprocalRankFusion.rank(&[], &[d, b, e]), [d, b, e]);
    assert_eq!(ReciprocalRankFusion.rank(&[c, c, a], &[b, a]), [a, c, b]);
    let lexical = (1..=50)
        .map(|id| MemoryId::new(id).unwrap())
        .collect::<Vec<_>>();
    let mut semantic = (51..=99)
        .map(|id| MemoryId::new(id).unwrap())
        .collect::<Vec<_>>();
    semantic.push(lexical[49]);
    // k=60: two rank-50 hits outrank a rank-1 single-list hit.
    assert_eq!(
        ReciprocalRankFusion.rank(&lexical, &semantic)[0],
        lexical[49]
    );
}

fn id(value: i64) -> MemoryId {
    MemoryId::new(value).unwrap()
}

struct Record {
    key: SourceKey,
    hash: ContentHash,
    position: u64,
    kind: SourceType,
    recorded: i64,
    lexical: bool,
}

impl Record {
    fn passes(&self, filters: &SearchFilters) -> bool {
        filters.source().is_none_or(|key| key == &self.key)
            && filters.source_type().is_none_or(|kind| kind == self.kind)
            && filters
                .recorded_from()
                .is_none_or(|from| self.recorded >= from)
            && filters
                .recorded_until()
                .is_none_or(|until| self.recorded < until)
    }
}

#[derive(Default)]
struct Vault {
    records: Vec<Record>,
    fault: Option<&'static str>,
    exhaust_peer_time_at: Option<&'static str>,
}

impl Vault {
    fn fail(&self, stage: &str, deadline: Instant) -> Result<(), StoreError> {
        if self.exhaust_peer_time_at == Some(stage) {
            thread::sleep(
                (deadline - Duration::from_secs(1)).saturating_duration_since(Instant::now()),
            );
        }
        if self.fault == Some(stage) {
            return Err(StoreError::search(if stage == "lexical" {
                StoreFailure::SearchTermTooLong
            } else {
                StoreFailure::Corrupt
            }));
        }
        Ok(())
    }
}

impl SearchStore for Vault {
    fn vault_name(&self) -> &VaultName {
        static NAME: std::sync::LazyLock<VaultName> =
            std::sync::LazyLock::new(|| VaultName::new("work".into()).unwrap());
        &NAME
    }

    fn lexical_candidates(
        &self,
        _: &SearchQuery,
        filters: &SearchFilters,
        deadline: Instant,
    ) -> Result<Vec<MemoryId>, StoreError> {
        self.fail("lexical", deadline)?;
        Ok(self
            .records
            .iter()
            .filter(|row| row.lexical && row.passes(filters))
            .take(50)
            .map(|row| id(row.position as i64))
            .collect())
    }

    fn semantic_scope(
        &self,
        filters: &SearchFilters,
        deadline: Instant,
    ) -> Result<Vec<ContentHash>, StoreError> {
        self.fail("scope", deadline)?;
        let mut hashes = Vec::new();
        for row in self.records.iter().filter(|row| row.passes(filters)) {
            if !hashes.contains(&row.hash) {
                hashes.push(row.hash);
            }
        }
        Ok(hashes)
    }

    fn resolve_chunks(
        &self,
        chunks: &[VectorMatch],
        filters: &SearchFilters,
        deadline: Instant,
    ) -> Result<Vec<Option<MemoryId>>, StoreError> {
        self.fail("resolve", deadline)?;
        Ok(chunks
            .iter()
            .map(|chunk| {
                chunk
                    .payload
                    .as_ref()
                    .filter(|payload| {
                        payload.start != 99
                            && self.records.iter().any(|row| {
                                row.key == payload.key
                                    && row.hash == payload.hash
                                    && row.position == payload.position
                                    && row.passes(filters)
                            })
                    })
                    .map(|payload| id(payload.position as i64))
            })
            .collect())
    }

    fn search_hits(
        &self,
        _: &SearchQuery,
        filters: &SearchFilters,
        ranked: &[RankedMemory],
        limit: SearchLimit,
        deadline: Instant,
    ) -> Result<Vec<SearchHit>, StoreError> {
        self.fail("hits", deadline)?;
        Ok(ranked
            .iter()
            .filter_map(|hit| {
                self.records
                    .iter()
                    .find(|row| row.position == hit.id.get() as u64 && row.passes(filters))
                    .map(|row| (hit, row))
            })
            .take(limit.get())
            .map(|(hit, row)| SearchHit {
                key: row.key.clone(),
                hash: row.hash,
                source_type: row.kind,
                recorded_at_unix_ms: row.recorded,
                heading: None,
                position: hit.id.get() as u64,
                excerpt: hit.semantic_start.map_or_else(
                    || "vault text".into(),
                    |start| format!("vault text at {start}"),
                ),
                match_methods: [
                    hit.lexical.then_some(MatchMethod::Lexical),
                    hit.semantic_start.map(|_| MatchMethod::Semantic),
                ]
                .into_iter()
                .flatten()
                .collect(),
            })
            .collect())
    }
}

fn record(position: u64) -> Record {
    Record {
        key: SourceKey::new("vault-source".into()).unwrap(),
        hash: ContentHash::new([1; 32]),
        position,
        kind: SourceType::Markdown,
        recorded: 21,
        lexical: position != 2,
    }
}

#[derive(Default)]
struct Embed(RefCell<Vec<(String, Instant)>>, Option<EmbedError>);

impl Embedder for Embed {
    fn count_tokens(&self, _: &str) -> Result<usize, EmbedError> {
        unreachable!()
    }
    fn embed(&self, _: &[&str]) -> Result<Vec<Vec<f32>>, EmbedError> {
        unreachable!()
    }
    fn embed_query(&self, input: &str, deadline: Instant) -> Result<Vec<f32>, EmbedError> {
        if Instant::now() >= deadline {
            return Err(EmbedError::DeadlineElapsed);
        }
        self.0.borrow_mut().push((input.into(), deadline));
        if let Some(error) = self.1 {
            return Err(error);
        }
        Ok(vec![1.])
    }
}

fn model() -> EmbeddingModel<'static> {
    EmbeddingModel::new(
        "model",
        "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
        1,
        "",
        "prefix:",
    )
    .unwrap()
}

fn run_search(
    vault: &Vault,
    vectors: &Vectors,
    filters: &SearchFilters,
    mode: SearchMode,
    events: &RefCell<Vec<&'static str>>,
) -> Result<luggage_application::SearchOutcome, luggage_domain::DomainError> {
    let embedder = Embed::default();
    let peers = SemanticSearch::new(&embedder, vectors, model());
    let strategy = match mode {
        SearchMode::Hybrid => SearchStrategy::Hybrid(peers),
        SearchMode::Semantic => SearchStrategy::Semantic(peers),
        SearchMode::Lexical => SearchStrategy::Lexical,
    };
    Search::new(vault, &ReciprocalRankFusion).run(
        &SearchQuery::new("needle".into()).unwrap(),
        filters,
        SearchLimit::new(50).unwrap(),
        strategy,
        Instant::now() + Duration::from_secs(3),
        &|error| events.borrow_mut().push(error.cause),
    )
}

#[test]
fn filters_keep_the_eligible_memory_ahead_of_both_candidate_cutoffs() {
    let mut records = (1..=64)
        .map(|i| {
            let mut row = record(i);
            row.key = SourceKey::new(format!("other-{i}")).unwrap();
            row.lexical = true;
            match i % 4 {
                0 => row.kind = SourceType::Session,
                1 => row.recorded = 20,
                2 => row.recorded = 22,
                _ => {
                    row.recorded = 20;
                    row.hash = ContentHash::new([2; 32]);
                }
            }
            row
        })
        .collect::<Vec<_>>();
    records.push(record(65));
    let vault = Vault {
        records,
        ..Vault::default()
    };
    let events = RefCell::default();
    for source in [None, Some(vault.records[64].key.clone())] {
        let vectors = Vectors::new(
            vault
                .records
                .iter()
                .map(|row| point(row, row.position, 0))
                .collect(),
        );
        let filters =
            SearchFilters::new(source, Some(SourceType::Markdown), Some(21), Some(22)).unwrap();
        let reply = run_search(&vault, &vectors, &filters, SearchMode::Hybrid, &events).unwrap();
        assert_eq!(reply.hits.len(), 1);
        assert_eq!(reply.hits[0].position, 65);
        assert_eq!(
            reply.hits[0].match_methods,
            [MatchMethod::Lexical, MatchMethod::Semantic]
        );
        assert!(reply.degraded.is_none());
        let calls = vectors.calls.borrow();
        assert_eq!(calls.len(), 2);
        // Only same-hash, otherwise ineligible chunks reach SQLite resolution.
        assert_eq!(calls[1].1, if filters.source().is_none() { 48 } else { 0 });
    }
    let empty = SearchFilters::new(None, Some(SourceType::Session), Some(1), Some(2)).unwrap();
    let vectors = Vectors::new(Vec::new());
    let reply = run_search(&vault, &vectors, &empty, SearchMode::Semantic, &events).unwrap();
    assert!(reply.hits.is_empty());
    assert!(vectors.calls.borrow().is_empty());
    assert!(events.borrow().is_empty());
}

#[test]
fn stale_pages_make_progress_and_fifty_distinct_memories_end_paging() {
    let vault = Vault {
        records: (1..=51).map(record).collect(),
        ..Vault::default()
    };
    let mut points = (100..164)
        .map(|i| point(&vault.records[0], i, 99))
        .collect::<Vec<_>>();
    points.extend(vault.records.iter().map(|row| point(row, row.position, 0)));
    let mut vectors = Vectors::new(points);
    for (first_page, expected_calls) in [
        (64, vec![(vec![], 0, false), (vec![], 64, false)]),
        (
            0,
            vec![(vec![], 0, false), (vec![], 0, true), (vec![], 64, true)],
        ),
    ] {
        vectors.max_first_page = first_page;
        vectors.calls.borrow_mut().clear();
        let reply = run_search(
            &vault,
            &vectors,
            &SearchFilters::default(),
            SearchMode::Semantic,
            &RefCell::default(),
        )
        .unwrap();
        assert_eq!(
            reply
                .hits
                .iter()
                .map(|hit| hit.position)
                .collect::<Vec<_>>(),
            (1..=50).collect::<Vec<_>>(),
            "first approximate page size: {first_page}"
        );
        assert_eq!(*vectors.calls.borrow(), expected_calls);
    }
}

#[test]
fn vault_and_peer_failures_do_not_return_partial_semantic_hits() {
    let mut vault = Vault {
        records: (1..=3).map(record).collect(),
        ..Vault::default()
    };
    for mode in [SearchMode::Hybrid, SearchMode::Semantic] {
        for (stage, cause, event) in [
            ("scope", "storage_corrupt", None),
            ("resolve", "storage_corrupt", None),
            ("hits", "storage_corrupt", None),
            ("lexical", "search_term_too_long", None),
            (
                "hits_after_peer_failure",
                "storage_corrupt",
                Some("vector_timeout"),
            ),
            (
                "second_page_timeout",
                "vector_timeout",
                Some("vector_timeout"),
            ),
            (
                "oversized",
                "vector_reply_invalid",
                Some("vector_reply_invalid"),
            ),
        ] {
            let events = RefCell::default();
            let mut points = (100..164)
                .map(|i| point(&vault.records[1], i, 0))
                .collect::<Vec<_>>();
            points.push(point(&vault.records[2], 164, 0));
            let mut vectors = Vectors::new(points);
            vault.fault = match stage {
                "hits_after_peer_failure" => {
                    vectors.failure = Some((2, VectorError::Timeout));
                    Some("hits")
                }
                "second_page_timeout" => {
                    vectors.failure = Some((2, VectorError::Timeout));
                    None
                }
                "oversized" => {
                    vectors.max_first_page = 65;
                    None
                }
                _ => Some(stage),
            };
            let result = run_search(&vault, &vectors, &SearchFilters::default(), mode, &events);
            let expected_event = event.filter(|_| mode == SearchMode::Hybrid);
            assert_eq!(
                events.into_inner(),
                expected_event.as_slice(),
                "{stage} {mode:?}"
            );
            match (stage, mode) {
                ("second_page_timeout" | "oversized", SearchMode::Hybrid) => {
                    let reply = result.unwrap();
                    assert_eq!(reply.degraded.unwrap().cause, cause);
                    assert_eq!(
                        reply
                            .hits
                            .iter()
                            .map(|hit| hit.position)
                            .collect::<Vec<_>>(),
                        [1, 3]
                    );
                    assert!(
                        reply
                            .hits
                            .iter()
                            .all(|hit| hit.match_methods == [MatchMethod::Lexical])
                    );
                }
                ("lexical", SearchMode::Semantic) => {
                    assert_eq!(result.unwrap().hits[0].position, 2)
                }
                ("lexical", SearchMode::Hybrid) => {
                    assert_eq!(result.unwrap_err().cause, cause);
                    assert!(vectors.calls.borrow().is_empty(), "lexical must fail first");
                }
                ("hits_after_peer_failure", SearchMode::Semantic) => {
                    assert_eq!(result.unwrap_err().cause, "vector_timeout")
                }
                _ => assert_eq!(result.unwrap_err().cause, cause, "{stage} {mode:?}"),
            }
        }
    }
}

#[test]
fn vault_work_exhausts_peer_time_without_blame_for_uncalled_peers() {
    for mode in [SearchMode::Hybrid, SearchMode::Semantic] {
        let first = if mode == SearchMode::Hybrid {
            "lexical"
        } else {
            "scope"
        };
        for (stage, embed_calls, vector_calls) in [
            (first, 0, 0),
            ("resolve", 1, 1),
            ("embed", 1, 0),
            ("vector", 1, 2),
        ] {
            let vault = Vault {
                records: (1..=2).map(record).collect(),
                exhaust_peer_time_at: matches!(stage, "lexical" | "scope" | "resolve")
                    .then_some(stage),
                ..Vault::default()
            };
            let mut vectors =
                Vectors::new((0..64).map(|i| point(&vault.records[1], i, 0)).collect());
            vectors.failure = (stage == "vector").then_some((2, VectorError::DeadlineElapsed));
            let embedder = Embed(
                RefCell::default(),
                (stage == "embed").then_some(EmbedError::DeadlineElapsed),
            );
            let peers = SemanticSearch::new(&embedder, &vectors, model());
            let strategy = if mode == SearchMode::Hybrid {
                SearchStrategy::Hybrid(peers)
            } else {
                SearchStrategy::Semantic(peers)
            };
            let events = RefCell::new(Vec::new());
            let reply = Search::new(&vault, &ReciprocalRankFusion).run(
                &SearchQuery::new("needle".into()).unwrap(),
                &SearchFilters::default(),
                SearchLimit::default(),
                strategy,
                Instant::now()
                    + Duration::from_millis(if stage == "resolve" { 1500 } else { 1100 }),
                &|error| events.borrow_mut().push(error.cause),
            );
            assert_eq!(embedder.0.borrow().len(), embed_calls, "{stage} {mode:?}");
            assert_eq!(
                vectors.calls.borrow().len(),
                vector_calls,
                "{stage} {mode:?}"
            );
            let failure = if mode == SearchMode::Hybrid {
                let reply = reply.unwrap();
                assert_eq!(reply.hits.len(), 1);
                assert_eq!(reply.hits[0].position, 1);
                assert_eq!(reply.hits[0].match_methods, [MatchMethod::Lexical]);
                assert_eq!(
                    events.into_inner(),
                    ["search_time_exhausted"],
                    "{stage} {mode:?}"
                );
                reply.degraded.unwrap()
            } else {
                assert!(events.into_inner().is_empty());
                reply.unwrap_err()
            };
            assert_eq!(
                (
                    failure.code,
                    failure.operation,
                    failure.cause,
                    failure.retryability,
                    failure.effect
                ),
                (
                    ErrorCode::SemanticSearchUnavailable,
                    "search",
                    "search_time_exhausted",
                    Retryability::Retryable,
                    EffectStatus::NotApplied
                ),
                "{stage} {mode:?}"
            );
        }
    }
}

type PageCall = (Vec<u64>, usize, bool);

struct Vectors {
    points: Vec<VectorMatch>,
    max_first_page: usize,
    failure: Option<(usize, VectorError)>,
    calls: RefCell<Vec<PageCall>>,
    deadlines: RefCell<Vec<Instant>>,
}

impl Vectors {
    fn new(points: Vec<VectorMatch>) -> Self {
        Self {
            points,
            max_first_page: 64,
            failure: None,
            calls: RefCell::default(),
            deadlines: RefCell::default(),
        }
    }
}

fn point(row: &Record, i: u64, start: usize) -> VectorMatch {
    VectorMatch {
        id: PointId::parse(&format!("00000000-0000-4000-8000-{i:012x}")).unwrap(),
        payload: Some(PointPayload {
            key: row.key.clone(),
            hash: row.hash,
            position: row.position,
            start,
            end: start + 1,
        }),
    }
}

impl VectorStore for Vectors {
    fn missing(&self, _: &[PointId]) -> Result<MissingPoints, VectorReadError> {
        unreachable!()
    }
    fn upsert(&self, _: &[Point]) -> Result<(), VectorError> {
        unreachable!()
    }

    fn search(
        &self,
        query: VectorSearch<'_>,
        deadline: Instant,
    ) -> Result<Vec<VectorMatch>, VectorError> {
        if Instant::now() >= deadline {
            return Err(VectorError::DeadlineElapsed);
        }
        self.deadlines.borrow_mut().push(deadline);
        let excluded = query
            .excluded_memories
            .iter()
            .map(|m| m.position)
            .collect::<Vec<_>>();
        let mut calls = self.calls.borrow_mut();
        calls.push((excluded, query.excluded_points.len(), query.exact));
        let page = calls.len();
        assert_eq!(query.vector, [1.]);
        if let Some((at, error)) = self.failure
            && at == page
        {
            return Err(error);
        }
        let take = if page == 1 {
            self.max_first_page
        } else {
            VectorSearch::PAGE_SIZE
        };
        Ok(self
            .points
            .iter()
            .filter(|hit| {
                let payload = hit.payload.as_ref().unwrap();
                query.revision_hashes.contains(&payload.hash)
                    && query.source.is_none_or(|key| key == &payload.key)
                    && !query.excluded_points.contains(&hit.id)
                    && !query.excluded_memories.iter().any(|other| {
                        other.key == payload.key
                            && other.hash == payload.hash
                            && other.position == payload.position
                    })
            })
            .take(take)
            .map(|hit| VectorMatch {
                id: hit.id,
                payload: hit.payload.clone(),
            })
            .collect())
    }
}

#[test]
fn hybrid_pages_past_chunks_and_reports_peer_failure_without_hiding_lexical_hits() {
    let model = model();
    let embedder = Embed::default();
    let vault = Vault {
        records: (1..=3).map(record).collect(),
        ..Vault::default()
    };
    let mut points = (0..64)
        .map(|i| point(&vault.records[0], i, if i == 0 { 99 } else { i as usize }))
        .collect::<Vec<_>>();
    points.push(point(&vault.records[1], 64, 0));
    let mut vectors = Vectors::new(points);
    let app = Search::new(&vault, &ReciprocalRankFusion);
    let at = Instant::now() + Duration::from_secs(3);
    let query = SearchQuery::new("needle".into()).unwrap();
    let events = RefCell::new(Vec::new());
    let run = |vectors: &Vectors, mode| {
        let peers = SemanticSearch::new(&embedder, vectors, model);
        let strategy = if mode == luggage_domain::SearchMode::Hybrid {
            SearchStrategy::Hybrid(peers)
        } else {
            SearchStrategy::Semantic(peers)
        };
        app.run(
            &query,
            &SearchFilters::default(),
            SearchLimit::default(),
            strategy,
            at,
            &|error| events.borrow_mut().push(error.cause),
        )
    };
    let reply = run(&vectors, luggage_domain::SearchMode::Hybrid).unwrap();
    assert_eq!(
        *vectors.calls.borrow(),
        [
            (vec![], 0, false),
            (vec![1], 1, false),
            (vec![1, 2], 1, true)
        ]
    );
    let peer_deadline = at - Duration::from_secs(1);
    assert_eq!(
        *embedder.0.borrow(),
        [("prefix:needle".into(), peer_deadline)]
    );
    assert_eq!(*vectors.deadlines.borrow(), [peer_deadline; 3]);
    assert_eq!(
        reply
            .hits
            .iter()
            .map(|hit| hit.position)
            .collect::<Vec<_>>(),
        [1, 3, 2]
    );
    assert_eq!(
        reply.hits[0].match_methods,
        [MatchMethod::Lexical, MatchMethod::Semantic]
    );
    assert_eq!(reply.hits[0].excerpt, "vault text at 1");
    assert_eq!(reply.hits[2].key.as_str(), "vault-source");
    assert!(reply.degraded.is_none());

    vectors.points.drain(1..64);
    for first in [1, 0] {
        vectors.max_first_page = first;
        vectors.calls.borrow_mut().clear();
        let reply = run(&vectors, SearchMode::Semantic).unwrap();
        assert_eq!(
            reply
                .hits
                .iter()
                .map(|hit| hit.position)
                .collect::<Vec<_>>(),
            [2],
            "a short approximate page does not prove exhaustion"
        );
        assert_eq!(
            *vectors.calls.borrow(),
            [(vec![], 0, false), (vec![], first, true)]
        );
    }

    vectors.failure = Some((1, VectorError::CollectionMissing));
    vectors.calls.borrow_mut().clear();
    let reply = run(&vectors, SearchMode::Hybrid).unwrap();
    assert_eq!(
        reply
            .hits
            .iter()
            .map(|hit| hit.position)
            .collect::<Vec<_>>(),
        [1, 3]
    );
    let degraded = reply.degraded.unwrap();
    vectors.calls.borrow_mut().clear();
    let error = run(&vectors, SearchMode::Semantic).unwrap_err();
    assert_eq!(*events.borrow(), ["vector_collection_missing"]);
    for failure in [degraded, error] {
        assert_eq!(
            (failure.code, failure.operation, failure.cause),
            (
                ErrorCode::SemanticSearchUnavailable,
                "search",
                "vector_collection_missing"
            )
        );
    }
}
