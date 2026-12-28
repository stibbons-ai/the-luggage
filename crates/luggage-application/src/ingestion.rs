use std::time::Instant;

use luggage_domain::{
    AcceptedJob, ContentHash, DomainError, EffectStatus, ErrorCode, JobId, LexicalState, RequestId,
    Retryability, SearchQuery, SearchResult, SourceKey,
};
use sha2::{Digest, Sha256};

use crate::{IngestionStore, PreparedSource, SearchStore};

pub const MAX_JOB_SOURCES: usize = 16;

/// Schedule durable work without blocking, after a job is accepted.
pub trait WorkflowStart {
    fn start(&self, job_id: &JobId);
}

impl<F: Fn(&JobId)> WorkflowStart for F {
    fn start(&self, job_id: &JobId) {
        self(job_id);
    }
}

pub struct Ingestion<S, W> {
    store: S,
    workflows: W,
}

impl<S: IngestionStore, W: WorkflowStart> Ingestion<S, W> {
    pub fn new(store: S, workflows: W) -> Self {
        Self { store, workflows }
    }

    pub fn submit(
        &self,
        request_id: RequestId,
        mut sources: Vec<(SourceKey, Vec<u8>)>,
    ) -> Result<AcceptedJob, DomainError> {
        let invalid = if sources.len() > MAX_JOB_SOURCES {
            Some("too_many_sources")
        } else if sources.is_empty() {
            Some("empty_sources")
        } else {
            sources.sort_unstable_by(|a, b| a.0.cmp(&b.0));
            sources
                .windows(2)
                .any(|pair| pair[0].0 == pair[1].0)
                .then_some("duplicate_source")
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
        let accepted = self
            .store
            .submit(&request_id, &job_id, &prepared)
            .map_err(|error| {
                let mut error = DomainError::from(error);
                error.request_id = Some(request_id);
                error
            })?;
        if accepted.lexical() == LexicalState::Pending {
            self.workflows.start(&accepted.job_id);
        }
        Ok(accepted)
    }

    pub fn search(
        &self,
        query: &SearchQuery,
        deadline: Instant,
    ) -> Result<SearchResult, DomainError>
    where
        S: SearchStore,
    {
        Ok(self.store.search(query, deadline)?)
    }

    pub fn job(&self, job_id: JobId) -> Result<AcceptedJob, DomainError> {
        self.store.job(&job_id).map_err(|error| {
            let mut error = DomainError::from(error);
            error.job_id = Some(job_id);
            error
        })
    }
}
