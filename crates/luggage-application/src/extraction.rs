use std::panic::{AssertUnwindSafe, catch_unwind};

use luggage_domain::{
    DomainError, EffectStatus, ErrorCode, JobId, Memory, Retryability, RevisionId,
};

use crate::{RevisionAttempt, StoreError};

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
    /// The earliest accepted job containing the revision, if any.
    fn revision_job(&self, revision: RevisionId) -> Result<Option<JobId>, StoreError>;
    fn revision_is_pending(&self, revision: RevisionId) -> Result<bool, StoreError>;
    fn revision_retries(&self, revision: RevisionId) -> Result<u64, StoreError>;
    /// Terminal or superseded attempts return None; a missing revision is an error.
    fn pending_original(&self, attempt: RevisionAttempt) -> Result<Option<Vec<u8>>, StoreError>;
    /// Atomically store memories and make a pending revision searchable.
    /// An outdated attempt or a revision no longer pending extraction is unchanged and returns `Ok(())`.
    fn complete_revision(
        &self,
        attempt: RevisionAttempt,
        memories: &[Memory<'_>],
    ) -> Result<(), StoreError>;
    /// Mark extraction failed. An outdated attempt or a revision no longer pending extraction is unchanged and returns `Ok(())`.
    fn fail_revision(&self, attempt: RevisionAttempt) -> Result<(), StoreError>;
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
    pub fn run(&self, attempt: RevisionAttempt) -> Result<(), DomainError> {
        let Some(original) = self.store.pending_original(attempt)? else {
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
        self.store.complete_revision(attempt, &memories)?;
        Ok(())
    }
}
