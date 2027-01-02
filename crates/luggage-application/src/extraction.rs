use std::panic::{AssertUnwindSafe, catch_unwind};

use luggage_domain::{
    DomainError, EffectStatus, ErrorCode, JobId, Memory, Retryability, RevisionId, SourceKey,
    SourceType,
};

use crate::{RevisionAttempt, StoreError};

pub const MAX_EXTRACTION_MEMORIES: usize = 1000;
pub const MAX_EXTRACTION_BYTES: usize = 1024 * 1024;

pub trait MemoryExtractor {
    fn extract<'a>(
        &self,
        original: &'a str,
        kind: SourceType,
        key: &SourceKey,
    ) -> Box<dyn Iterator<Item = Memory<'a>> + 'a>;
}

impl<E: MemoryExtractor + ?Sized> MemoryExtractor for &E {
    fn extract<'a>(
        &self,
        original: &'a str,
        kind: SourceType,
        key: &SourceKey,
    ) -> Box<dyn Iterator<Item = Memory<'a>> + 'a> {
        E::extract(*self, original, kind, key)
    }
}

#[derive(Debug)]
pub struct OriginalPart {
    pub kind: SourceType,
    pub key: SourceKey,
    pub body: Vec<u8>,
    pub stored_memories: usize,
}

pub struct UnfinishedJobs {
    pub jobs: Vec<JobId>,
    pub next_after: Option<i64>,
}

pub trait ExtractionStore {
    /// Read pending jobs after the given acceptance sequence, in acceptance order.
    /// A page may contain fewer than `limit` jobs and still have a continuation.
    fn unfinished_jobs(&self, after: i64, limit: usize) -> Result<UnfinishedJobs, StoreError>;
    fn job_revisions(&self, job_id: &JobId) -> Result<Vec<RevisionId>, StoreError>;
    /// The earliest accepted job containing the revision, if any.
    fn revision_job(&self, revision: RevisionId) -> Result<Option<JobId>, StoreError>;
    fn revision_is_pending(&self, revision: RevisionId) -> Result<bool, StoreError>;
    fn revision_retries(&self, revision: RevisionId) -> Result<u64, StoreError>;
    /// Terminal or superseded attempts return None; a missing revision is an error.
    /// For an append-only source, return only the bytes introduced by this revision.
    fn pending_original(
        &self,
        attempt: RevisionAttempt,
    ) -> Result<Option<OriginalPart>, StoreError>;
    /// Append to a gapless prefix, ignoring the already committed overlap.
    /// The last batch publishes lexical readiness, including the active revision pointer.
    /// Return false without writing for an outdated or terminal attempt.
    fn append_memories(
        &self,
        attempt: RevisionAttempt,
        first: usize,
        memories: &[Memory<'_>],
        last: bool,
    ) -> Result<bool, StoreError>;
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
            std::str::from_utf8(&original.body).map_err(|_| permanent("invalid_original_utf8"))?;
        let panicked = |_| permanent("extractor_panicked");
        let (mut position, mut remaining) = catch_unwind(AssertUnwindSafe(|| {
            let mut memories = self.extractor.extract(text, original.kind, &original.key);
            let position = original.stored_memories;
            if position > 0 && memories.nth(position - 1).is_none() {
                return Err(StoreError::extract(crate::StoreFailure::Corrupt));
            }
            Ok((position, memories.peekable()))
        }))
        .map_err(panicked)??;

        let mut batch = Vec::new();
        loop {
            let last = catch_unwind(AssertUnwindSafe(|| {
                let mut bytes = 0;
                while batch.len() < MAX_EXTRACTION_MEMORIES && bytes < MAX_EXTRACTION_BYTES {
                    let Some(next) = remaining.peek() else {
                        return true;
                    };
                    let size = next.text.len() + next.heading.as_ref().map_or(0, String::len);
                    if !batch.is_empty() && bytes + size > MAX_EXTRACTION_BYTES {
                        break;
                    }
                    bytes += size;
                    batch.push(remaining.next().expect("peeked memory"));
                }
                false
            }))
            .map_err(panicked)?;
            if !self
                .store
                .append_memories(attempt, position, &batch, last)?
                || last
            {
                return Ok(());
            }
            position += batch.len();
            batch.clear();
        }
    }
}
