use std::{error::Error, fmt};

mod ingestion;
pub use ingestion::{
    AcceptedJob, ContentHash, JobId, RequestId, SourceKey, SourceReceipt, VaultName,
};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ErrorCode {
    InvalidRequest,
    RequestConflict,
    JobNotFound,
    StorageFailed,
    Overloaded,
    DeadlineExceeded,
    Internal,
    Unauthorized,
    PayloadTooLarge,
    ConfigurationFailed,
    TransportFailed,
}

impl ErrorCode {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::InvalidRequest => "invalid_request",
            Self::RequestConflict => "request_conflict",
            Self::JobNotFound => "job_not_found",
            Self::StorageFailed => "storage_failed",
            Self::Overloaded => "overloaded",
            Self::DeadlineExceeded => "deadline_exceeded",
            Self::Internal => "internal",
            Self::Unauthorized => "unauthorized",
            Self::PayloadTooLarge => "payload_too_large",
            Self::ConfigurationFailed => "configuration_failed",
            Self::TransportFailed => "transport_failed",
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Retryability {
    Retryable,
    Permanent,
}

impl Retryability {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Retryable => "retryable",
            Self::Permanent => "permanent",
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum EffectStatus {
    NotApplied,
    Applied,
    Unknown,
}

impl EffectStatus {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::NotApplied => "not_applied",
            Self::Applied => "applied",
            Self::Unknown => "unknown",
        }
    }
}

#[derive(Debug)]
pub struct DomainError {
    pub code: ErrorCode,
    pub operation: &'static str,
    pub cause: &'static str,
    pub retryability: Retryability,
    pub effect: EffectStatus,
    pub request_id: Option<RequestId>,
    pub job_id: Option<JobId>,
}

impl DomainError {
    pub fn new(
        code: ErrorCode,
        operation: &'static str,
        cause: &'static str,
        retryability: Retryability,
        effect: EffectStatus,
    ) -> Self {
        Self {
            code,
            operation,
            cause,
            retryability,
            effect,
            request_id: None,
            job_id: None,
        }
    }
}

impl fmt::Display for DomainError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}: {} ({})",
            self.operation,
            self.code.as_str(),
            self.cause
        )
    }
}

impl Error for DomainError {}
