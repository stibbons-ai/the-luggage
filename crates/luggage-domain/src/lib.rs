use std::{error::Error, fmt};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ErrorCode {
    WriteFailed,
}

impl ErrorCode {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::WriteFailed => "write_failed",
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Retryability {
    Retryable,
    Permanent,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum EffectStatus {
    NotApplied,
    Applied,
    Unknown,
}

#[derive(Debug)]
pub struct DomainError {
    pub code: ErrorCode,
    pub operation: &'static str,
    pub cause: &'static str,
    pub retryability: Retryability,
    pub effect: EffectStatus,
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
