use std::fmt;

use luggage_domain::{
    ContentHash, DomainError, EffectStatus, ErrorCode, Retryability, RevisionId, SourceKey,
};
use uuid::Uuid;

use crate::StoreError;

pub trait Embedder {
    fn count_tokens(&self, input: &str) -> Result<usize, EmbedError>;
    fn embed(&self, inputs: &[&str]) -> Result<Vec<Vec<f32>>, EmbedError>;
}

pub trait VectorStore {
    /// Check the collection's configuration, creating the collection if absent.
    /// Read the instance's absence count after that check and before looking up points.
    /// An empty list checks the collection and returns the count without looking up points.
    /// On error, the effect describes collection creation by this call.
    fn missing(&self, ids: &[PointId]) -> Result<MissingPoints, VectorReadError>;
    /// Return success only after every point is confirmed.
    fn upsert(&self, points: &[Point]) -> Result<(), VectorError>;
}

#[derive(Debug, Eq, PartialEq)]
pub struct MissingPoints {
    pub ids: Vec<PointId>,
    /// Confirmed collection absences seen by this instance, including first use.
    pub losses: u64,
}

pub trait SemanticStore {
    /// Read a UTF-8-aligned window, starting at an exact byte offset in a pending memory.
    /// `None` means terminal revision or no more memories; missing revisions are errors.
    fn pending_memory(
        &self,
        revision: RevisionId,
        position: u64,
        offset: usize,
        max_bytes: usize,
    ) -> Result<Option<SemanticMemory>, SemanticStoreError>;
    fn mark_semantic_ready(&self, revision: RevisionId) -> Result<(), SemanticStoreError>;
    fn mark_semantic_failed(&self, revision: RevisionId) -> Result<(), SemanticStoreError>;
    fn semantic_is_pending(&self, revision: RevisionId) -> Result<bool, SemanticStoreError>;
    fn has_ready_memories(&self) -> Result<bool, SemanticStoreError>;
}

#[derive(Debug)]
pub struct SemanticStoreError(StoreError);

impl From<StoreError> for SemanticStoreError {
    fn from(error: StoreError) -> Self {
        Self(error)
    }
}

impl From<SemanticStoreError> for DomainError {
    fn from(error: SemanticStoreError) -> Self {
        let mut mapped = Self::from(error.0);
        mapped.operation = "semantic";
        mapped
    }
}

pub struct SemanticMemory {
    pub key: SourceKey,
    pub hash: ContentHash,
    pub heading: Option<String>,
    pub text: String,
    pub end_of_memory: bool,
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct VaultId(Uuid);

impl VaultId {
    pub fn random() -> Self {
        Self(Uuid::new_v4())
    }

    pub fn parse(id: &str) -> Option<Self> {
        let uuid = Uuid::parse_str(id).ok()?;
        (uuid.get_version_num() == 4 && uuid.get_variant() == uuid::Variant::RFC4122)
            .then_some(Self(uuid))
    }
}

impl fmt::Display for VaultId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct PointId(pub(crate) Uuid);

impl PointId {
    pub fn parse(id: &str) -> Option<Self> {
        Uuid::parse_str(id).ok().map(Self)
    }
}

impl fmt::Display for PointId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

pub struct Point {
    pub id: PointId,
    pub payload: PointPayload,
    pub vector: Vec<f32>,
}

pub struct PointPayload {
    pub key: SourceKey,
    pub hash: ContentHash,
    pub position: u64,
    pub start: usize,
    pub end: usize,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum EmbedError {
    Connect,
    Timeout,
    Transport,
    Http,
    ReplyTooLarge,
    ReplyTruncated,
    ReplyInvalid,
    ModelMissing,
    ModelDigest,
    VectorCount,
    VectorDimensions,
    VectorNonFinite,
    Tokenizer,
    ContextLimit,
    InputRefused,
    Unsplittable,
}

impl From<EmbedError> for DomainError {
    fn from(error: EmbedError) -> Self {
        let cause = match error {
            EmbedError::Connect => "embedding_connect",
            EmbedError::Timeout => "embedding_timeout",
            EmbedError::Transport => "embedding_transport",
            EmbedError::Http => "embedding_http",
            EmbedError::ReplyTooLarge => "embedding_reply_too_large",
            EmbedError::ReplyTruncated => "embedding_reply_truncated",
            EmbedError::ReplyInvalid => "embedding_reply_invalid",
            EmbedError::ModelMissing => "embedding_model_missing",
            EmbedError::ModelDigest => "embedding_digest_mismatch",
            EmbedError::VectorCount => "embedding_vector_count",
            EmbedError::VectorDimensions => "embedding_vector_dimensions",
            EmbedError::VectorNonFinite => "embedding_vector_non_finite",
            EmbedError::Tokenizer => "embedding_tokenizer",
            EmbedError::ContextLimit => "embedding_context_limit",
            EmbedError::InputRefused => "embedding_input_refused",
            EmbedError::Unsplittable => "embedding_input_unsplittable",
        };
        let retryability = if error == EmbedError::Unsplittable {
            Retryability::Permanent
        } else {
            Retryability::Retryable
        };
        Self::new(
            ErrorCode::EmbeddingFailed,
            "embed",
            cause,
            retryability,
            EffectStatus::NotApplied,
        )
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum VectorError {
    Connect,
    Timeout,
    Transport,
    Http,
    ReplyTooLarge,
    ReplyTruncated,
    ReplyInvalid,
    CollectionMismatch,
    CollectionCreating,
    Acknowledged,
    WaitTimeout,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct VectorReadError {
    pub error: VectorError,
    pub effect: EffectStatus,
}

impl From<VectorError> for VectorReadError {
    fn from(error: VectorError) -> Self {
        Self {
            error,
            effect: EffectStatus::NotApplied,
        }
    }
}

impl From<VectorReadError> for DomainError {
    fn from(error: VectorReadError) -> Self {
        error.error.domain("vector_missing", error.effect)
    }
}

impl VectorError {
    fn domain(self, operation: &'static str, effect: EffectStatus) -> DomainError {
        let cause = match self {
            Self::Connect => "vector_connect",
            Self::Timeout => "vector_timeout",
            Self::Transport => "vector_transport",
            Self::Http => "vector_http",
            Self::ReplyTooLarge => "vector_reply_too_large",
            Self::ReplyTruncated => "vector_reply_truncated",
            Self::ReplyInvalid => "vector_reply_invalid",
            Self::CollectionMismatch => "vector_collection_mismatch",
            Self::CollectionCreating => "vector_collection_creating",
            Self::Acknowledged => "vector_acknowledged_only",
            Self::WaitTimeout => "vector_wait_timeout",
        };
        DomainError::new(
            ErrorCode::VectorStoreFailed,
            operation,
            cause,
            Retryability::Retryable,
            effect,
        )
    }
}

impl From<VectorError> for DomainError {
    fn from(error: VectorError) -> Self {
        error.domain(
            "vector_upsert",
            if error == VectorError::Connect {
                EffectStatus::NotApplied
            } else {
                EffectStatus::Unknown
            },
        )
    }
}
