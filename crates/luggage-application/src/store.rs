use luggage_domain::{
    AcceptedJob, ContentHash, DomainError, EffectStatus, ErrorCode, JobId, RequestId, Retryability,
    RevisionId, SourceKey, SourceType,
};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RevisionAttempt {
    pub id: RevisionId,
    pub retries: u64,
}

impl RevisionAttempt {
    pub fn first(id: RevisionId) -> Self {
        Self { id, retries: 0 }
    }
}

pub struct PreparedSource {
    pub key: SourceKey,
    pub hash: ContentHash,
    pub content: Vec<u8>,
    pub kind: SourceType,
    pub head_len: usize,
    /// Position in the submission before sorting by key.
    pub index: u8,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SourceChange {
    New,
    Modified,
    Unchanged,
}

/// Atomically retain every original and return its job. A repeated request ID
/// replays the prior job only when the unordered set of keys and hashes matches.
/// A source conflict refuses the whole request without writing anything.
pub trait IngestionStore {
    fn submit(
        &self,
        request_id: &RequestId,
        job_id: &JobId,
        sources: &[PreparedSource],
    ) -> Result<AcceptedJob, StoreError>;
    /// Compare a prospective submission against one current snapshot without writing.
    fn preview(
        &self,
        request_id: &RequestId,
        source: &PreparedSource,
    ) -> Result<SourceChange, StoreError>;

    fn job(&self, job_id: &JobId) -> Result<AcceptedJob, StoreError>;
    /// Reset only failed stages and return the committed receipt and new attempts.
    fn retry_failed(
        &self,
        job_id: &JobId,
    ) -> Result<(AcceptedJob, Vec<RevisionAttempt>), StoreError>;
}

impl<S: IngestionStore + ?Sized> IngestionStore for std::sync::Arc<S> {
    fn submit(
        &self,
        request_id: &RequestId,
        job_id: &JobId,
        sources: &[PreparedSource],
    ) -> Result<AcceptedJob, StoreError> {
        (**self).submit(request_id, job_id, sources)
    }

    fn preview(
        &self,
        request_id: &RequestId,
        source: &PreparedSource,
    ) -> Result<SourceChange, StoreError> {
        (**self).preview(request_id, source)
    }

    fn job(&self, job_id: &JobId) -> Result<AcceptedJob, StoreError> {
        (**self).job(job_id)
    }

    fn retry_failed(
        &self,
        job_id: &JobId,
    ) -> Result<(AcceptedJob, Vec<RevisionAttempt>), StoreError> {
        (**self).retry_failed(job_id)
    }
}

#[derive(Clone, Copy, Debug)]
pub enum StoreFailure {
    Conflict,
    SessionPrefixMismatch(u8),
    SessionShorterThanStored(u8),
    SourceTypeMismatch(u8),
    NotFound,
    Busy,
    Full,
    ReadOnly,
    Io,
    Corrupt,
    Constraint,
    OutOfMemory,
    SearchTermTooLong,
    Deadline,
    Other,
}

#[derive(Debug)]
pub struct StoreError {
    operation: &'static str,
    failure: StoreFailure,
    commit: bool,
    diagnostic_code: Option<i32>,
}

impl StoreError {
    pub fn submit(failure: StoreFailure) -> Self {
        Self {
            operation: "ingest",
            failure,
            commit: false,
            diagnostic_code: None,
        }
    }

    pub fn read(failure: StoreFailure) -> Self {
        Self {
            operation: "job",
            failure,
            commit: false,
            diagnostic_code: None,
        }
    }

    pub fn commit(failure: StoreFailure) -> Self {
        Self {
            commit: true,
            ..Self::submit(failure)
        }
    }

    pub fn retry(failure: StoreFailure) -> Self {
        Self {
            operation: "retry",
            ..Self::submit(failure)
        }
    }

    pub fn retry_commit(failure: StoreFailure) -> Self {
        Self {
            commit: true,
            ..Self::retry(failure)
        }
    }

    pub fn extract(failure: StoreFailure) -> Self {
        Self {
            operation: "extract",
            ..Self::read(failure)
        }
    }

    pub fn extract_commit(failure: StoreFailure) -> Self {
        Self {
            commit: true,
            ..Self::extract(failure)
        }
    }

    pub fn search(failure: StoreFailure) -> Self {
        Self {
            operation: "search",
            ..Self::read(failure)
        }
    }

    pub fn with_diagnostic_code(mut self, code: Option<i32>) -> Self {
        self.diagnostic_code = code;
        self
    }
}

impl From<StoreError> for DomainError {
    fn from(error: StoreError) -> Self {
        use ErrorCode::{
            DeadlineExceeded, InvalidRequest, JobNotFound, RequestConflict, SourceConflict,
            StorageFailed,
        };
        use Retryability::{Permanent, Retryable};
        let (code, cause, retryability) = match error.failure {
            StoreFailure::Conflict => (RequestConflict, "source_set_changed", Permanent),
            StoreFailure::SessionPrefixMismatch(_) => {
                (SourceConflict, "session_prefix_mismatch", Permanent)
            }
            StoreFailure::SessionShorterThanStored(_) => {
                (SourceConflict, "session_shorter_than_stored", Permanent)
            }
            StoreFailure::SourceTypeMismatch(_) => {
                (SourceConflict, "source_type_mismatch", Permanent)
            }
            StoreFailure::NotFound => (JobNotFound, "job_missing", Permanent),
            StoreFailure::Busy => (StorageFailed, "storage_busy", Retryable),
            StoreFailure::Full if error.operation == "extract" => {
                (StorageFailed, "storage_full", Retryable)
            }
            StoreFailure::Full => (StorageFailed, "storage_full", Permanent),
            StoreFailure::ReadOnly => (StorageFailed, "storage_read_only", Permanent),
            StoreFailure::Io => (StorageFailed, "storage_io", Retryable),
            StoreFailure::Corrupt => (StorageFailed, "storage_corrupt", Permanent),
            StoreFailure::Constraint => (StorageFailed, "storage_constraint", Permanent),
            StoreFailure::OutOfMemory => (StorageFailed, "storage_out_of_memory", Retryable),
            StoreFailure::SearchTermTooLong => (InvalidRequest, "search_term_too_long", Permanent),
            StoreFailure::Deadline => (DeadlineExceeded, "operation_deadline", Retryable),
            StoreFailure::Other => (StorageFailed, "storage_other", Permanent),
        };
        let (retryability, effect) = if error.commit {
            let retryability = if matches!(error.operation, "ingest" | "retry") {
                Retryable
            } else {
                retryability
            };
            (retryability, EffectStatus::Unknown)
        } else {
            (retryability, EffectStatus::NotApplied)
        };
        let mut mapped = Self::new(code, error.operation, cause, retryability, effect);
        mapped.diagnostic_code = error.diagnostic_code;
        mapped.source_index = match error.failure {
            StoreFailure::SessionPrefixMismatch(index)
            | StoreFailure::SessionShorterThanStored(index)
            | StoreFailure::SourceTypeMismatch(index) => Some(index),
            _ => None,
        };
        mapped
    }
}
