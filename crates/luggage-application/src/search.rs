use std::{
    collections::HashSet,
    time::{Duration, Instant},
};

use luggage_domain::{
    ContentHash, DomainError, EffectStatus, EmbeddingModel, ErrorCode, MemoryId, Retryability,
    SearchFilters, SearchHit, SearchLimit, SearchMode, SearchQuery, VaultName,
};

use crate::{
    EmbedError, Embedder, Ranker, StoreError, VectorError, VectorMatch, VectorSearch, VectorStore,
};

pub const SEARCH_CANDIDATES: usize = 50;

pub trait SearchStore {
    fn vault_name(&self) -> &VaultName;

    /// Rank at most SEARCH_CANDIDATES distinct active memories, after applying all filters.
    fn lexical_candidates(
        &self,
        query: &SearchQuery,
        filters: &SearchFilters,
        deadline: Instant,
    ) -> Result<Vec<MemoryId>, StoreError>;

    /// Distinct hashes of eligible active revisions, regardless of semantic readiness.
    fn semantic_scope(
        &self,
        filters: &SearchFilters,
        deadline: Instant,
    ) -> Result<Vec<ContentHash>, StoreError>;

    /// Return an entry for each input chunk, in order. A stale, foreign or invalid chunk is None.
    fn resolve_chunks(
        &self,
        chunks: &[VectorMatch],
        filters: &SearchFilters,
        deadline: Instant,
    ) -> Result<Vec<Option<MemoryId>>, StoreError>;

    /// Recheck eligibility in one read snapshot and construct excerpts for at most `limit` hits.
    fn search_hits(
        &self,
        query: &SearchQuery,
        filters: &SearchFilters,
        ranked: &[RankedMemory],
        limit: SearchLimit,
        deadline: Instant,
    ) -> Result<Vec<SearchHit>, StoreError>;
}

pub struct RankedMemory {
    pub id: MemoryId,
    pub lexical: bool,
    pub semantic_start: Option<usize>,
}

pub struct SemanticSearch<'a> {
    embedder: &'a dyn Embedder,
    vectors: &'a dyn VectorStore,
    model: EmbeddingModel<'a>,
}

impl<'a> SemanticSearch<'a> {
    pub fn new(
        embedder: &'a dyn Embedder,
        vectors: &'a dyn VectorStore,
        model: EmbeddingModel<'a>,
    ) -> Self {
        Self {
            embedder,
            vectors,
            model,
        }
    }
}

pub enum SearchStrategy<'a> {
    Lexical,
    Hybrid(SemanticSearch<'a>),
    Semantic(SemanticSearch<'a>),
}

#[derive(Debug)]
pub struct SearchOutcome {
    pub vault: VaultName,
    pub mode: SearchMode,
    pub hits: Vec<SearchHit>,
    pub degraded: Option<DomainError>,
}

pub struct Search<'a> {
    store: &'a dyn SearchStore,
    ranker: &'a dyn Ranker,
}

impl<'a> Search<'a> {
    pub fn new(store: &'a dyn SearchStore, ranker: &'a dyn Ranker) -> Self {
        Self { store, ranker }
    }

    pub fn run(
        &self,
        query: &SearchQuery,
        filters: &SearchFilters,
        limit: SearchLimit,
        strategy: SearchStrategy<'_>,
        deadline: Instant,
        on_degraded: &dyn Fn(&DomainError),
    ) -> Result<SearchOutcome, DomainError> {
        let (mode, semantic) = match strategy {
            SearchStrategy::Lexical => (SearchMode::Lexical, None),
            SearchStrategy::Hybrid(peers) => (SearchMode::Hybrid, Some(peers)),
            SearchStrategy::Semantic(peers) => (SearchMode::Semantic, Some(peers)),
        };
        let lexical = if mode == SearchMode::Semantic {
            Vec::new()
        } else {
            self.store.lexical_candidates(query, filters, deadline)?
        };
        let (semantic, degraded) = match semantic
            .map(|peers| self.semantic(query, filters, peers, deadline))
            .transpose()
        {
            Ok(candidates) => (candidates.unwrap_or_default(), None),
            Err(SemanticFailure::Vault(error)) => return Err(error.into()),
            Err(SemanticFailure::Unavailable(error)) if mode == SearchMode::Hybrid => {
                on_degraded(&error);
                (Vec::new(), Some(error))
            }
            Err(SemanticFailure::Unavailable(error)) => return Err(error),
        };
        let semantic_ids = semantic.iter().map(|(id, _)| *id).collect::<Vec<_>>();
        let ranked = self
            .ranker
            .rank(&lexical, &semantic_ids)
            .into_iter()
            .map(|id| RankedMemory {
                id,
                lexical: lexical.contains(&id),
                semantic_start: semantic
                    .iter()
                    .find_map(|&(candidate, start)| (candidate == id).then_some(start)),
            })
            .collect::<Vec<_>>();
        let hits = self
            .store
            .search_hits(query, filters, &ranked, limit, deadline)?;
        Ok(SearchOutcome {
            vault: self.store.vault_name().clone(),
            mode,
            hits,
            degraded,
        })
    }

    fn semantic(
        &self,
        query: &SearchQuery,
        filters: &SearchFilters,
        peers: SemanticSearch<'_>,
        deadline: Instant,
    ) -> Result<Vec<(MemoryId, usize)>, SemanticFailure> {
        let scope = self
            .store
            .semantic_scope(filters, deadline)
            .map_err(SemanticFailure::Vault)?;
        if scope.is_empty() {
            return Ok(Vec::new());
        }
        let peer_deadline = deadline
            .checked_sub(Duration::from_secs(1))
            .ok_or_else(peer_time_exhausted)?;
        let input = format!("{}{}", peers.model.query_prefix(), query.as_str());
        if Instant::now() >= peer_deadline {
            return Err(peer_time_exhausted());
        }
        let vector = peers
            .embedder
            .embed_query(&input, peer_deadline)
            .map_err(embed_failure)?;
        let mut candidates = Vec::new();
        let mut seen = HashSet::new();
        let mut excluded_memories = Vec::new();
        let mut excluded_points = Vec::new();
        let mut exact = false;
        loop {
            if Instant::now() >= peer_deadline {
                return Err(peer_time_exhausted());
            }
            let page = peers
                .vectors
                .search(
                    VectorSearch {
                        vector: &vector,
                        revision_hashes: &scope,
                        source: filters.source(),
                        exact,
                        excluded_memories: &excluded_memories,
                        excluded_points: &excluded_points,
                    },
                    peer_deadline,
                )
                .map_err(vector_failure)?;
            if Instant::now() >= peer_deadline {
                return Err(vector_failure(VectorError::Timeout));
            }
            let len = page.len();
            if len > VectorSearch::PAGE_SIZE {
                return Err(vector_failure(VectorError::ReplyInvalid));
            }
            let resolved = self
                .store
                .resolve_chunks(&page, filters, deadline)
                .map_err(SemanticFailure::Vault)?;
            let exclusions_before = excluded_memories.len() + excluded_points.len();
            for (hit, memory) in page.into_iter().zip(resolved) {
                if let (Some(id), Some(payload)) = (memory, hit.payload) {
                    if seen.insert(id) {
                        candidates.push((id, payload.start));
                        excluded_memories.push(payload);
                        if candidates.len() == SEARCH_CANDIDATES {
                            return Ok(candidates);
                        }
                    }
                } else if !excluded_points.contains(&hit.id) {
                    excluded_points.push(hit.id);
                }
            }
            if len < VectorSearch::PAGE_SIZE {
                if exact {
                    return Ok(candidates);
                }
                exact = true;
            } else if exclusions_before == excluded_memories.len() + excluded_points.len() {
                return Err(vector_failure(VectorError::ReplyInvalid));
            }
        }
    }
}

enum SemanticFailure {
    Vault(StoreError),
    Unavailable(DomainError),
}

fn peer_time_exhausted() -> SemanticFailure {
    SemanticFailure::Unavailable(DomainError::new(
        ErrorCode::SemanticSearchUnavailable,
        "search",
        "search_time_exhausted",
        Retryability::Retryable,
        EffectStatus::NotApplied,
    ))
}

fn embed_failure(error: EmbedError) -> SemanticFailure {
    let mut error = DomainError::from(error);
    error.code = ErrorCode::SemanticSearchUnavailable;
    error.operation = "search";
    SemanticFailure::Unavailable(error)
}

fn vector_failure(error: VectorError) -> SemanticFailure {
    SemanticFailure::Unavailable(error.search_failure())
}
