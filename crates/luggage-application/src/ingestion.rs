use luggage_domain::{
    AcceptedJob, ContentHash, DomainError, EffectStatus, ErrorCode, JobId, RequestId, Retryability,
    SourceKey,
};
use sha2::{Digest, Sha256};

use crate::{IngestionStore, PreparedSource};

pub struct Ingestion<S>(S);

impl<S: IngestionStore> Ingestion<S> {
    pub fn new(store: S) -> Self {
        Self(store)
    }

    pub fn submit(
        &self,
        request_id: RequestId,
        mut sources: Vec<(SourceKey, Vec<u8>)>,
    ) -> Result<AcceptedJob, DomainError> {
        sources.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        let invalid = if sources.is_empty() {
            Some("empty_sources")
        } else if sources.windows(2).any(|pair| pair[0].0 == pair[1].0) {
            Some("duplicate_source")
        } else {
            None
        };
        if let Some(cause) = invalid {
            let mut error = DomainError::new(
                ErrorCode::InvalidRequest,
                "ingest",
                cause,
                Retryability::Permanent,
                EffectStatus::NotApplied,
            );
            error.request_id = Some(request_id);
            return Err(error);
        }
        let prepared = sources
            .into_iter()
            .map(|(key, content)| PreparedSource {
                key,
                hash: ContentHash::new(Sha256::digest(&content).into()),
                content,
            })
            .collect::<Vec<_>>();
        let job_id = JobId::new(uuid::Uuid::new_v4().to_string()).expect("UUID is visible ASCII");
        self.0
            .submit(&request_id, &job_id, &prepared)
            .map_err(|error| {
                let mut error = DomainError::from(error);
                error.request_id = Some(request_id);
                error
            })
    }

    pub fn job(&self, job_id: JobId) -> Result<AcceptedJob, DomainError> {
        self.0.job(&job_id).map_err(|error| {
            let mut error = DomainError::from(error);
            error.job_id = Some(job_id);
            error
        })
    }
}
