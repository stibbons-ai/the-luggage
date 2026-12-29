use std::{
    cell::RefCell,
    time::{Duration, Instant},
};

use luggage_application::{
    EmbedError, Embedder, MissingPoints, Point, PointId, PointPayload, RankedMemory, Ranker,
    ReciprocalRankFusion, Search, SearchStore, SearchStrategy, SemanticSearch, StoreError,
    VectorError, VectorMatch, VectorReadError, VectorSearch, VectorStore,
};
use luggage_domain::{
    ContentHash, EmbeddingModel, ErrorCode, MatchMethod, MemoryId, SearchFilters, SearchHit,
    SearchLimit, SearchQuery, SourceKey, SourceType, VaultName,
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

struct Vault;

impl SearchStore for Vault {
    fn vault_name(&self) -> &VaultName {
        static NAME: std::sync::LazyLock<VaultName> =
            std::sync::LazyLock::new(|| VaultName::new("work".into()).unwrap());
        &NAME
    }

    fn lexical_candidates(
        &self,
        _: &SearchQuery,
        _: &SearchFilters,
        _: Instant,
    ) -> Result<Vec<MemoryId>, StoreError> {
        Ok(vec![id(1), id(3)])
    }

    fn semantic_scope(
        &self,
        _: &SearchFilters,
        _: Instant,
    ) -> Result<Vec<ContentHash>, StoreError> {
        Ok(vec![ContentHash::new([1; 32])])
    }

    fn resolve_chunks(
        &self,
        chunks: &[VectorMatch],
        _: &SearchFilters,
        _: Instant,
    ) -> Result<Vec<Option<MemoryId>>, StoreError> {
        Ok(chunks
            .iter()
            .map(|chunk| {
                chunk
                    .payload
                    .as_ref()
                    .filter(|payload| payload.start != 99)
                    .map(|payload| id(payload.position as i64))
            })
            .collect())
    }

    fn search_hits(
        &self,
        _: &SearchQuery,
        _: &SearchFilters,
        ranked: &[RankedMemory],
        limit: SearchLimit,
        _: Instant,
    ) -> Result<Vec<SearchHit>, StoreError> {
        Ok(ranked
            .iter()
            .take(limit.get())
            .map(|hit| SearchHit {
                key: SourceKey::new("vault-source".into()).unwrap(),
                hash: ContentHash::new([1; 32]),
                source_type: SourceType::Markdown,
                recorded_at_unix_ms: 21,
                heading: None,
                position: hit.id.get() as u64,
                excerpt: "vault text".into(),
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

struct Embed(RefCell<Vec<String>>);

impl Embedder for Embed {
    fn count_tokens(&self, _: &str) -> Result<usize, EmbedError> {
        unreachable!()
    }
    fn embed(&self, _: &[&str]) -> Result<Vec<Vec<f32>>, EmbedError> {
        unreachable!()
    }
    fn embed_query(&self, input: &str, _: Instant) -> Result<Vec<f32>, EmbedError> {
        self.0.borrow_mut().push(input.into());
        Ok(vec![1.])
    }
}

struct Vectors {
    fails: bool,
    calls: RefCell<Vec<(Vec<u64>, usize)>>,
}

impl VectorStore for Vectors {
    fn missing(&self, _: &[PointId]) -> Result<MissingPoints, VectorReadError> {
        unreachable!()
    }
    fn upsert(&self, _: &[Point]) -> Result<(), VectorError> {
        unreachable!()
    }

    fn search(&self, query: VectorSearch<'_>, _: Instant) -> Result<Vec<VectorMatch>, VectorError> {
        let excluded = query
            .excluded_memories
            .iter()
            .map(|m| m.position)
            .collect::<Vec<_>>();
        let count = query.excluded_points.len();
        self.calls.borrow_mut().push((excluded, count));
        assert_eq!(query.revision_hashes, [ContentHash::new([1; 32])]);
        assert_eq!(query.vector, [1.]);
        if self.fails {
            return Err(VectorError::CollectionMissing);
        }
        let point = |position, i, start| VectorMatch {
            id: PointId::parse(&format!("00000000-0000-4000-8000-{i:012x}")).unwrap(),
            payload: Some(PointPayload {
                key: SourceKey::new("payload-is-not-returned".into()).unwrap(),
                hash: ContentHash::new([1; 32]),
                position,
                start,
                end: start + 1,
            }),
        };
        Ok(if self.calls.borrow().len() == 1 {
            (0..64)
                .map(|i| point(1, i, if i == 0 { 99 } else { i }))
                .collect()
        } else {
            vec![point(2, 64, 0)]
        })
    }
}

#[test]
fn hybrid_pages_past_chunks_and_reports_peer_failure_without_hiding_lexical_hits() {
    let model = EmbeddingModel::new(
        "model",
        "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
        1,
        "",
        "prefix:",
    )
    .unwrap();
    let embedder = Embed(RefCell::default());
    let mut vectors = Vectors {
        fails: false,
        calls: RefCell::default(),
    };
    let app = Search::new(&Vault, &ReciprocalRankFusion);
    let at = Instant::now() + Duration::from_secs(3);
    let query = SearchQuery::new("needle".into()).unwrap();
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
        )
    };
    let reply = run(&vectors, luggage_domain::SearchMode::Hybrid).unwrap();
    assert_eq!(*vectors.calls.borrow(), [(vec![], 0), (vec![1], 1)]);
    assert_eq!(*embedder.0.borrow(), ["prefix:needle"]);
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
    assert_eq!(reply.hits[2].key.as_str(), "vault-source");
    assert!(reply.degraded.is_none());

    vectors.fails = true;
    let reply = run(&vectors, luggage_domain::SearchMode::Hybrid).unwrap();
    assert_eq!(
        reply
            .hits
            .iter()
            .map(|hit| hit.position)
            .collect::<Vec<_>>(),
        [1, 3]
    );
    let degraded = reply.degraded.unwrap();
    let error = run(&vectors, luggage_domain::SearchMode::Semantic).unwrap_err();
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
