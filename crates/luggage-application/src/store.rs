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

impl<S: IngestionStore + ?Sized> IngestionStore for std::sync::Arc<S> {
    fn submit(
        &self,
        request_id: &RequestId,
        job_id: &JobId,
        sources: &[PreparedSource],
    ) -> Result<AcceptedJob, StoreError> {
        (**self).submit(request_id, job_id, sources)
    }

    fn job(&self, job_id: &JobId) -> Result<AcceptedJob, StoreError> {
        (**self).job(job_id)
    }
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
            DeadlineExceeded, InvalidRequest, JobNotFound, RequestConflict, StorageFailed,
        };
        use Retryability::{Permanent, Retryable};
        let (code, cause, retryability) = match error.failure {
            StoreFailure::Conflict => (RequestConflict, "source_set_changed", Permanent),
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
            let retryability = if error.operation == "ingest" {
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
        mapped
    }
}
