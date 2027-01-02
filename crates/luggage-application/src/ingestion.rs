use luggage_domain::{
    AcceptedJob, ContentHash, DomainError, EffectStatus, ErrorCode, JobId, LexicalState, RequestId,
    Retryability, SourceKey, SourceType,
};
use sha2::{Digest, Sha256};

use crate::{IngestionStore, PreparedSource, RevisionAttempt, SourceChange};

pub const MAX_JOB_SOURCES: usize = 16;

pub enum SourceInput {
    Markdown(SourceKey, String),
    Session(String),
}

impl SourceInput {
    fn into_parts(
        self,
        sessions: &impl SessionRecognizer,
    ) -> Result<(SourceKey, Vec<u8>, SourceType, usize), SessionRecognitionError> {
        match self {
            Self::Markdown(key, text) => Ok((key, text.into_bytes(), SourceType::Markdown, 0)),
            Self::Session(text) => {
                let info = sessions.recognize(&text)?;
                Ok((
                    info.key,
                    text.into_bytes(),
                    SourceType::Session,
                    info.head_len,
                ))
            }
        }
    }
}

fn prepare(
    parts: Result<(SourceKey, Vec<u8>, SourceType, usize), SessionRecognitionError>,
    index: u8,
) -> Result<PreparedSource, DomainError> {
    let (key, content, kind, head_len) = parts.map_err(|error| {
        let mut error = DomainError::from(error);
        error.source_index = Some(index);
        error
    })?;
    Ok(PreparedSource {
        key,
        hash: ContentHash::new(Sha256::digest(&content).into()),
        content,
        kind,
        head_len,
        index,
    })
}

#[derive(Debug, Eq, PartialEq)]
pub struct RecognizedSession {
    pub key: SourceKey,
    pub head_len: usize,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SessionRecognitionError {
    IncompleteRecord,
    UnsupportedFormat,
}

impl From<SessionRecognitionError> for DomainError {
    fn from(error: SessionRecognitionError) -> Self {
        let cause = match error {
            SessionRecognitionError::IncompleteRecord => "incomplete_session_record",
            SessionRecognitionError::UnsupportedFormat => "unsupported_session_format",
        };
        Self::new(
            ErrorCode::InvalidRequest,
            "ingest",
            cause,
            Retryability::Permanent,
            EffectStatus::NotApplied,
        )
    }
}

pub trait SessionRecognizer {
    fn recognize(&self, original: &str) -> Result<RecognizedSession, SessionRecognitionError>;
}

/// Schedule durable work without blocking after acceptance or a retry reset.
pub trait WorkflowStart {
    fn start_job(&self, job: &JobId);
    /// Start these revision attempts in order; `job` is for diagnostic attribution.
    fn start_retries(&self, job: &JobId, attempts: Vec<RevisionAttempt>);
}

impl<W: WorkflowStart + ?Sized> WorkflowStart for Box<W> {
    fn start_job(&self, job: &JobId) {
        (**self).start_job(job);
    }

    fn start_retries(&self, job: &JobId, attempts: Vec<RevisionAttempt>) {
        (**self).start_retries(job, attempts);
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
        sources: Vec<(SourceKey, Vec<u8>)>,
    ) -> Result<AcceptedJob, DomainError> {
        self.accept(
            request_id,
            sources
                .into_iter()
                .map(|(key, content)| Ok((key, content, SourceType::Markdown, 0))),
        )
    }

    pub fn submit_sources(
        &self,
        request_id: RequestId,
        sources: Vec<SourceInput>,
        sessions: &impl SessionRecognizer,
    ) -> Result<AcceptedJob, DomainError> {
        self.accept(
            request_id,
            sources
                .into_iter()
                .map(|source| source.into_parts(sessions)),
        )
    }

    pub fn preview(
        &self,
        request_id: RequestId,
        source: SourceInput,
        sessions: &impl SessionRecognizer,
    ) -> Result<SourceChange, DomainError> {
        prepare(source.into_parts(sessions), 0)
            .and_then(|source| {
                self.store
                    .preview(&request_id, &source)
                    .map_err(DomainError::from)
            })
            .map_err(|mut error| {
                error.request_id = Some(request_id);
                error
            })
    }

    fn accept(
        &self,
        request_id: RequestId,
        sources: impl ExactSizeIterator<
            Item = Result<(SourceKey, Vec<u8>, SourceType, usize), SessionRecognitionError>,
        >,
    ) -> Result<AcceptedJob, DomainError> {
        let invalid = |cause| {
            let mut error = DomainError::new(
                ErrorCode::InvalidRequest,
                "ingest",
                cause,
                Retryability::Permanent,
                EffectStatus::NotApplied,
            );
            error.request_id = Some(request_id.clone());
            error
        };
        if sources.len() > MAX_JOB_SOURCES {
            return Err(invalid("too_many_sources"));
        }
        if sources.len() == 0 {
            return Err(invalid("empty_sources"));
        }
        let mut prepared = Vec::with_capacity(sources.len());
        for (index, source) in sources.enumerate() {
            let index = u8::try_from(index).expect("submission source count is bounded");
            prepared.push(prepare(source, index).map_err(|mut error| {
                error.request_id = Some(request_id.clone());
                error
            })?);
        }
        prepared.sort_unstable_by(|a, b| a.key.cmp(&b.key));
        if prepared.windows(2).any(|pair| pair[0].key == pair[1].key) {
            return Err(invalid("duplicate_source"));
        }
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
            self.workflows.start_job(&accepted.job_id);
        }
        Ok(accepted)
    }

    pub fn retry_failed(&self, job_id: JobId) -> Result<AcceptedJob, DomainError> {
        let (receipt, reset) = self.store.retry_failed(&job_id).map_err(|error| {
            let mut error = DomainError::from(error);
            error.job_id = Some(job_id);
            error
        })?;
        if !reset.is_empty() {
            self.workflows.start_retries(&receipt.job_id, reset);
        }
        Ok(receipt)
    }

    pub fn job(&self, job_id: JobId) -> Result<AcceptedJob, DomainError> {
        self.store.job(&job_id).map_err(|error| {
            let mut error = DomainError::from(error);
            error.job_id = Some(job_id);
            error
        })
    }
}
