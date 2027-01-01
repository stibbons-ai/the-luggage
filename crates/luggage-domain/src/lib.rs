use std::{error::Error, fmt};

mod ingestion;
pub use ingestion::{
    AcceptedJob, ContentHash, EmbeddingModel, JobId, Memory, RequestId, RevisionId, SearchQuery,
    SourceKey, SourceReceipt, VaultName,
};

macro_rules! named_enum {
    ($(#[$enum_attr:meta])* $name:ident { $($(#[$variant_attr:meta])* $variant:ident = $text:literal),* $(,)? }) => {
        $(#[$enum_attr])*
        #[derive(Clone, Copy, Debug, Eq, PartialEq)]
        pub enum $name {
            $($(#[$variant_attr])* $variant),*
        }

        impl $name {
            pub const fn as_str(self) -> &'static str {
                match self {
                    $(Self::$variant => $text),*
                }
            }

            pub fn parse(text: &str) -> Option<Self> {
                match text {
                    $($text => Some(Self::$variant),)*
                    _ => None,
                }
            }
        }
    };
}

mod search;
pub use search::{
    MatchMethod, MemoryId, SearchBudget, SearchFilters, SearchHit, SearchLimit, SearchMode,
    SourceType,
};

named_enum!(LexicalState {
    Pending = "pending",
    Ready = "ready",
    Failed = "failed",
});

named_enum!(SemanticState {
    Pending = "pending",
    Ready = "ready",
    Failed = "failed",
});

impl SemanticState {
    pub fn valid_for(self, lexical: LexicalState) -> bool {
        matches!(
            (lexical, self),
            (LexicalState::Pending, Self::Pending)
                | (LexicalState::Failed, Self::Failed)
                | (LexicalState::Ready, _)
        )
    }
}

named_enum!(JobState {
    Accepted = "accepted",
    Succeeded = "succeeded",
    PartiallySucceeded = "partially_succeeded",
    Failed = "failed",
});

named_enum!(ErrorCode {
    InvalidRequest = "invalid_request",
    RequestConflict = "request_conflict",
    SourceConflict = "source_conflict",
    JobNotFound = "job_not_found",
    StorageFailed = "storage_failed",
    Overloaded = "overloaded",
    DeadlineExceeded = "deadline_exceeded",
    Internal = "internal",
    Unauthorized = "unauthorized",
    PayloadTooLarge = "payload_too_large",
    ConfigurationFailed = "configuration_failed",
    TransportFailed = "transport_failed",
    EmbeddingFailed = "embedding_failed",
    VectorStoreFailed = "vector_store_failed",
    SemanticSearchUnavailable = "semantic_search_unavailable",
});

named_enum!(Retryability {
    Retryable = "retryable",
    Permanent = "permanent",
});

named_enum!(EffectStatus {
    NotApplied = "not_applied",
    Applied = "applied",
    Unknown = "unknown",
});

#[derive(Debug)]
pub struct DomainError {
    pub code: ErrorCode,
    pub operation: &'static str,
    pub cause: &'static str,
    pub retryability: Retryability,
    pub effect: EffectStatus,
    pub request_id: Option<RequestId>,
    pub job_id: Option<JobId>,
    pub source_index: Option<u8>,
    /// Private vault-local attribution; never serialize in a public reply.
    pub revision_id: Option<RevisionId>,
    /// Private adapter diagnostic; never serialize in a public reply.
    pub diagnostic_code: Option<i32>,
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
            source_index: None,
            revision_id: None,
            diagnostic_code: None,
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
