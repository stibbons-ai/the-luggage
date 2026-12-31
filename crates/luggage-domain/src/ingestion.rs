use std::{borrow::Cow, fmt};

use crate::{JobState, LexicalState, SemanticState};

macro_rules! validated_string {
    ($name:ident, $valid:expr) => {
        #[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
        pub struct $name(String);

        impl $name {
            pub fn new(value: String) -> Option<Self> {
                $valid(&value).then_some(Self(value))
            }

            pub fn as_str(&self) -> &str {
                &self.0
            }
        }
    };
}

fn visible_id(value: &str) -> bool {
    (1..=128).contains(&value.len()) && value.bytes().all(|byte| byte.is_ascii_graphic())
}

fn name(value: &str, max_bytes: usize) -> bool {
    (1..=max_bytes).contains(&value.len()) && !value.chars().any(char::is_control)
}

validated_string!(RequestId, visible_id);
validated_string!(JobId, visible_id);
validated_string!(SourceKey, |value| name(value, SourceKey::MAX_BYTES));

impl SourceKey {
    pub const MAX_BYTES: usize = 1024;
}
validated_string!(VaultName, |value: &str| !value.trim().is_empty()
    && name(value, 128));

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ContentHash([u8; 32]);

impl ContentHash {
    pub fn parse(text: &str) -> Option<Self> {
        let digit = |byte: u8| match byte {
            b'0'..=b'9' => Some(byte - b'0'),
            b'a'..=b'f' => Some(byte - b'a' + 10),
            _ => None,
        };
        let mut bytes = [0; 32];
        if text.len() != bytes.len() * 2 {
            return None;
        }
        for (byte, pair) in bytes.iter_mut().zip(text.as_bytes().as_chunks::<2>().0) {
            *byte = digit(pair[0])? << 4 | digit(pair[1])?;
        }
        Some(Self(bytes))
    }

    pub const fn new(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }

    pub const fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }
}

impl fmt::Display for ContentHash {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for byte in self.0 {
            write!(f, "{byte:02x}")?;
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct EmbeddingModel<'a> {
    name: &'a str,
    digest: &'a str,
    dimensions: u32,
    document_prefix: &'a str,
    query_prefix: &'a str,
}

impl<'a> EmbeddingModel<'a> {
    pub fn new(
        name: &'a str,
        digest: &'a str,
        dimensions: u32,
        document_prefix: &'a str,
        query_prefix: &'a str,
    ) -> Option<Self> {
        (visible_id(name)
            && digest.strip_prefix("sha256:").is_some_and(|hash| {
                hash.len() == 64
                    && hash
                        .bytes()
                        .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            })
            && dimensions != 0
            && [document_prefix, query_prefix]
                .iter()
                .all(|prefix| prefix.len() <= 1024 && !prefix.contains('\0')))
        .then_some(Self {
            name,
            digest,
            dimensions,
            document_prefix,
            query_prefix,
        })
    }

    pub const fn name(self) -> &'a str {
        self.name
    }
    pub const fn digest(self) -> &'a str {
        self.digest
    }
    pub const fn dimensions(self) -> u32 {
        self.dimensions
    }
    pub const fn document_prefix(self) -> &'a str {
        self.document_prefix
    }
    pub const fn query_prefix(self) -> &'a str {
        self.query_prefix
    }
}

#[derive(Debug, Eq, PartialEq)]
pub struct AcceptedJob {
    pub job_id: JobId,
    pub request_id: RequestId,
    pub vault: VaultName,
    pub accepted_at_unix_ms: i64,
    pub sources: Vec<SourceReceipt>,
}

#[derive(Debug, Eq, PartialEq)]
pub struct SourceReceipt {
    pub key: SourceKey,
    pub hash: ContentHash,
    pub bytes: u64,
    pub lexical: LexicalState,
    pub semantic: SemanticState,
}

impl AcceptedJob {
    pub fn lexical(&self) -> LexicalState {
        let mut state = LexicalState::Ready;
        for source in &self.sources {
            match source.lexical {
                LexicalState::Pending => return LexicalState::Pending,
                LexicalState::Failed => state = LexicalState::Failed,
                LexicalState::Ready => (),
            }
        }
        state
    }

    pub fn semantic(&self) -> SemanticState {
        let mut state = SemanticState::Ready;
        for source in &self.sources {
            match source.semantic {
                SemanticState::Pending => return SemanticState::Pending,
                SemanticState::Failed => state = SemanticState::Failed,
                SemanticState::Ready => (),
            }
        }
        state
    }

    pub fn state(&self) -> JobState {
        let (mut ready, mut failed) = (false, false);
        for source in &self.sources {
            match (source.lexical, source.semantic) {
                (LexicalState::Failed, _) | (_, SemanticState::Failed) => failed = true,
                (LexicalState::Ready, SemanticState::Ready) => ready = true,
                _ => return JobState::Accepted,
            }
        }
        match (ready, failed) {
            (true, true) => JobState::PartiallySucceeded,
            (false, true) => JobState::Failed,
            (_, false) => JobState::Succeeded,
        }
    }
}

validated_string!(SearchQuery, |value: &str| value.len()
    <= SearchQuery::MAX_BYTES
    && !value.trim().is_empty()
    && !value.contains('\0'));

impl SearchQuery {
    pub const MAX_BYTES: usize = 4096;
    pub const MAX_TOKENS_PER_PHRASE: usize = 32;
}

/// Internal revision identity for durable work; not part of a public reply.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RevisionId(i64);

impl RevisionId {
    pub fn new(value: i64) -> Option<Self> {
        (value > 0).then_some(Self(value))
    }

    pub const fn get(self) -> i64 {
        self.0
    }
}

#[derive(Debug, Eq, PartialEq)]
pub struct Memory<'a> {
    pub text: Cow<'a, str>,
    pub heading: Option<String>,
}
