use luggage_domain::{
    AcceptedJob, ContentHash, DomainError, EffectStatus, ErrorCode, JobId, RequestId, Retryability,
    SourceKey,
};

pub struct PreparedSource {
    pub key: SourceKey,
    pub hash: ContentHash,
    pub content: Vec<u8>,
}

/// Atomically retain every original and return its job. A repeated request ID
/// replays the prior job only when the unordered set of keys and hashes matches.
pub trait IngestionStore {
    fn submit(
        &self,
        request_id: &RequestId,
        job_id: &JobId,
        sources: &[PreparedSource],
    ) -> Result<AcceptedJob, StoreError>;
    fn job(&self, job_id: &JobId) -> Result<AcceptedJob, StoreError>;
}

#[derive(Clone, Copy, Debug)]
pub enum StoreFailure {
    Conflict,
    NotFound,
    Busy,
    Full,
    ReadOnly,
    Io,
    Corrupt,
    Constraint,
    Other,
}

#[derive(Debug)]
pub struct StoreError {
    operation: &'static str,
    failure: StoreFailure,
    commit: bool,
}

impl StoreError {
    pub fn submit(failure: StoreFailure) -> Self {
        Self {
            operation: "ingest",
            failure,
            commit: false,
        }
    }

    pub fn read(failure: StoreFailure) -> Self {
        Self {
            operation: "job",
            failure,
            commit: false,
        }
    }

    pub fn commit(failure: StoreFailure) -> Self {
        Self {
            commit: true,
            ..Self::submit(failure)
        }
    }
}

impl From<StoreError> for DomainError {
    fn from(error: StoreError) -> Self {
        use ErrorCode::{JobNotFound, RequestConflict, StorageFailed};
        use Retryability::{Permanent, Retryable};
        let (code, cause, retryability) = match error.failure {
            StoreFailure::Conflict => (RequestConflict, "source_set_changed", Permanent),
            StoreFailure::NotFound => (JobNotFound, "job_missing", Permanent),
            StoreFailure::Busy => (StorageFailed, "storage_busy", Retryable),
            StoreFailure::Full => (StorageFailed, "storage_full", Permanent),
            StoreFailure::ReadOnly => (StorageFailed, "storage_read_only", Permanent),
            StoreFailure::Io => (StorageFailed, "storage_io", Retryable),
            StoreFailure::Corrupt => (StorageFailed, "storage_corrupt", Permanent),
            StoreFailure::Constraint => (StorageFailed, "storage_constraint", Permanent),
            StoreFailure::Other => (StorageFailed, "storage_other", Permanent),
        };
        if error.commit {
            Self::new(
                code,
                error.operation,
                cause,
                Retryable,
                EffectStatus::Unknown,
            )
        } else {
            Self::new(
                code,
                error.operation,
                cause,
                retryability,
                EffectStatus::NotApplied,
            )
        }
    }
}
