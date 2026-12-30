use crate::{ContentHash, DomainError, EffectStatus, ErrorCode, Retryability, SourceKey};

named_enum!(
    #[derive(Default)]
    SearchMode {
        #[default]
        Hybrid = "hybrid",
        Lexical = "lexical",
        Semantic = "semantic",
    }
);

named_enum!(SourceType {
    Markdown = "markdown",
    Session = "session",
});

#[derive(Debug, Default)]
pub struct SearchFilters {
    source: Option<SourceKey>,
    source_type: Option<SourceType>,
    recorded_from: Option<i64>,
    recorded_until: Option<i64>,
}

impl SearchFilters {
    pub fn new(
        source: Option<SourceKey>,
        source_type: Option<SourceType>,
        recorded_from: Option<i64>,
        recorded_until: Option<i64>,
    ) -> Result<Self, DomainError> {
        if recorded_from.is_some_and(|from| from < 0)
            || recorded_until.is_some_and(|until| until <= recorded_from.unwrap_or(0))
        {
            return Err(DomainError::new(
                ErrorCode::InvalidRequest,
                "search",
                "invalid_recording_interval",
                Retryability::Permanent,
                EffectStatus::NotApplied,
            ));
        }
        Ok(Self {
            source,
            source_type,
            recorded_from,
            recorded_until,
        })
    }

    pub fn source(&self) -> Option<&SourceKey> {
        self.source.as_ref()
    }
    pub fn source_type(&self) -> Option<SourceType> {
        self.source_type
    }
    pub fn recorded_from(&self) -> Option<i64> {
        self.recorded_from
    }
    pub fn recorded_until(&self) -> Option<i64> {
        self.recorded_until
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SearchLimit(usize);

impl SearchLimit {
    pub const MIN: usize = 1;
    pub const MAX: usize = 50;

    pub fn new(value: usize) -> Option<Self> {
        (Self::MIN..=Self::MAX)
            .contains(&value)
            .then_some(Self(value))
    }

    pub const fn get(self) -> usize {
        self.0
    }
}

impl Default for SearchLimit {
    fn default() -> Self {
        Self(10)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SearchBudget(usize);

impl SearchBudget {
    pub const MIN: usize = 512;
    pub const MAX: usize = 16_384;

    pub fn new(value: usize) -> Option<Self> {
        (Self::MIN..=Self::MAX)
            .contains(&value)
            .then_some(Self(value))
    }

    pub const fn get(self) -> usize {
        self.0
    }
}

impl Default for SearchBudget {
    fn default() -> Self {
        Self(4096)
    }
}

/// Private-to-the-vault memory identity; never serialized in a search reply.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct MemoryId(i64);

impl MemoryId {
    pub fn new(value: i64) -> Option<Self> {
        (value > 0).then_some(Self(value))
    }

    pub const fn get(self) -> i64 {
        self.0
    }
}

named_enum!(MatchMethod {
    Lexical = "lexical",
    Semantic = "semantic",
});

#[derive(Debug, Eq, PartialEq)]
pub struct SearchHit {
    pub key: SourceKey,
    pub hash: ContentHash,
    pub source_type: SourceType,
    pub recorded_at_unix_ms: i64,
    pub heading: Option<String>,
    pub position: u64,
    pub excerpt: String,
    pub match_methods: Vec<MatchMethod>,
}

impl SearchHit {
    pub const MAX_EXCERPT_BYTES: usize = 512;
    pub const MAX_HEADING_BYTES: usize = 512;
}
