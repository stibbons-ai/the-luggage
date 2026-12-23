use luggage_domain::{DomainError, EffectStatus, ErrorCode, Retryability};

trait WritePort {
    fn write(&self) -> Result<(), WriteError>;
}

#[derive(Clone, Copy)]
enum WriteError {
    ConnectionRefused,
    AcknowledgementLost,
    InvalidRequest,
    CleanupFailed,
}

impl From<WriteError> for DomainError {
    fn from(error: WriteError) -> Self {
        let (cause, retryability, effect) = match error {
            WriteError::ConnectionRefused => (
                "connection_refused",
                Retryability::Retryable,
                EffectStatus::NotApplied,
            ),
            WriteError::AcknowledgementLost => (
                "acknowledgement_lost",
                Retryability::Retryable,
                EffectStatus::Unknown,
            ),
            WriteError::InvalidRequest => (
                "invalid_request",
                Retryability::Permanent,
                EffectStatus::NotApplied,
            ),
            WriteError::CleanupFailed => (
                "cleanup_failed",
                Retryability::Permanent,
                EffectStatus::Applied,
            ),
        };
        Self {
            code: ErrorCode::WriteFailed,
            operation: "write",
            cause,
            retryability,
            effect,
        }
    }
}

struct FailingWriter(WriteError);

impl WritePort for FailingWriter {
    fn write(&self) -> Result<(), WriteError> {
        Err(self.0)
    }
}

#[test]
fn shared_code_keeps_distinct_causes_and_write_decisions() {
    for (failure, cause, retryability, effect) in [
        (
            WriteError::ConnectionRefused,
            "connection_refused",
            Retryability::Retryable,
            EffectStatus::NotApplied,
        ),
        (
            WriteError::AcknowledgementLost,
            "acknowledgement_lost",
            Retryability::Retryable,
            EffectStatus::Unknown,
        ),
        (
            WriteError::InvalidRequest,
            "invalid_request",
            Retryability::Permanent,
            EffectStatus::NotApplied,
        ),
        (
            WriteError::CleanupFailed,
            "cleanup_failed",
            Retryability::Permanent,
            EffectStatus::Applied,
        ),
    ] {
        let error = WritePort::write(&FailingWriter(failure))
            .map_err(DomainError::from)
            .unwrap_err();
        assert_eq!(error.code.as_str(), "write_failed");
        assert_eq!(error.operation, "write");
        assert_eq!(error.cause, cause);
        assert_eq!(error.retryability, retryability, "{cause}");
        assert_eq!(error.effect, effect, "{cause}");
        assert_eq!(error.to_string(), format!("write: write_failed ({cause})"));
    }
}
