use std::{
    panic::{AssertUnwindSafe, catch_unwind},
    time::Instant,
};

use luggage_domain::{
    DomainError, EffectStatus, ErrorCode, JobId, Memory, Retryability, RevisionId, SearchQuery,
    SearchResult,
};

use crate::StoreError;

pub trait MemoryExtractor {
    fn extract<'a>(&self, original: &'a str) -> Vec<Memory<'a>>;
}

impl<E: MemoryExtractor + ?Sized> MemoryExtractor for &E {
    fn extract<'a>(&self, original: &'a str) -> Vec<Memory<'a>> {
        E::extract(*self, original)
    }
}

pub trait ExtractionStore {
    fn unfinished_jobs(&self) -> Result<Vec<JobId>, StoreError>;
    fn job_revisions(&self, job_id: &JobId) -> Result<Vec<RevisionId>, StoreError>;
    fn revision_is_pending(&self, revision: RevisionId) -> Result<bool, StoreError>;
    /// Terminal revisions return None; a missing revision is an error.
    fn pending_original(&self, revision: RevisionId) -> Result<Option<Vec<u8>>, StoreError>;
    /// Atomically store memories and make a pending revision searchable.
    fn complete_revision(
        &self,
        revision: RevisionId,
        memories: &[Memory<'_>],
    ) -> Result<(), StoreError>;
    /// Mark a pending revision failed; never overwrite a ready revision.
    fn fail_revision(&self, revision: RevisionId) -> Result<(), StoreError>;
}

pub trait SearchStore {
    fn search(&self, query: &SearchQuery, deadline: Instant) -> Result<SearchResult, StoreError>;
}

impl<S: SearchStore + ?Sized> SearchStore for std::sync::Arc<S> {
    fn search(&self, query: &SearchQuery, deadline: Instant) -> Result<SearchResult, StoreError> {
        (**self).search(query, deadline)
    }
}

pub struct Extraction<'a, S, E> {
    store: &'a S,
    extractor: E,
}

impl<'a, S: ExtractionStore, E: MemoryExtractor> Extraction<'a, S, E> {
    pub fn new(store: &'a S, extractor: E) -> Self {
        Self { store, extractor }
    }

    /// Run one idempotent extraction attempt. The caller handles retry, failure recording and logging.
    pub fn run(&self, revision: RevisionId) -> Result<(), DomainError> {
        let Some(original) = self.store.pending_original(revision)? else {
            return Ok(());
        };
        let permanent = |cause| {
            DomainError::new(
                ErrorCode::Internal,
                "extract",
                cause,
                Retryability::Permanent,
                EffectStatus::NotApplied,
            )
        };
        let text =
            std::str::from_utf8(&original).map_err(|_| permanent("invalid_original_utf8"))?;
        let memories = catch_unwind(AssertUnwindSafe(|| self.extractor.extract(text)))
            .map_err(|_| permanent("extractor_panicked"))?;
        self.store.complete_revision(revision, &memories)?;
        Ok(())
    }
}
