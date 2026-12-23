use serde::{Deserialize, Serialize};
use std::num::NonZeroU32;

#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
pub struct JobId(pub NonZeroU32);

#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
pub struct RevisionId(pub NonZeroU32);

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct Revision {
    pub id: RevisionId,
    pub original: String,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct Submission {
    pub request: JobId,
    pub revisions: Vec<Revision>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct Memory {
    pub id: u64,
    pub text: String,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct Point {
    pub id: u64,
    pub vector: Vec<f32>,
}

#[derive(Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct Status {
    pub expected: Vec<RevisionId>,
    pub lexical: Vec<RevisionId>,
    pub indexed: Vec<RevisionId>,
    pub failed: Vec<RevisionId>,
}

impl Status {
    pub fn complete(&self) -> bool {
        !self.expected.is_empty() && self.expected == self.indexed
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
pub enum Effect {
    NotApplied,
    Applied,
    Unknown,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub enum Cause {
    Invalid,
    Conflict,
    Missing,
    Unavailable,
    Deadline,
    Cancelled,
    Storage,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
pub struct Error {
    pub cause: Cause,
    pub retryable: bool,
    pub effect: Effect,
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{:?} ({:?}, retryable={})",
            self.cause, self.effect, self.retryable
        )
    }
}

impl std::error::Error for Error {}

pub type Result<T> = std::result::Result<T, Error>;

pub trait Vault {
    fn accept(&self, submission: Submission) -> Result<JobId>;
    fn read(&self, revision: RevisionId) -> Result<Revision>;
    fn status(&self, job: JobId) -> Result<Status>;
    fn search(&self, query: &str) -> Result<Vec<Memory>>;
    fn save_memories(&self, revision: RevisionId, memories: &[Memory]) -> Result<()>;
    fn record_publication(&self, revision: RevisionId) -> Result<()>;
    fn mark_indexed(&self, revision: RevisionId) -> Result<()>;
}

pub trait Embedder {
    fn embed(&self, text: &str) -> Result<Vec<f32>>;
}

pub trait VectorStore {
    fn upsert(&self, points: Vec<Point>) -> Result<()>;
}
