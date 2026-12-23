use luggage_domain::{DomainError, EffectStatus, ErrorCode, Retryability};

trait WritePort {
    fn write(&mut self) -> Result<(), WriteError>;
}

#[derive(Clone, Copy)]
enum WriteError {
    ConnectionRefused,
    AcknowledgementLost,
    InvalidRequest,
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

struct FailingWriter {
    error: WriteError,
    committed: bool,
}

impl WritePort for FailingWriter {
    fn write(&mut self) -> Result<(), WriteError> {
        if matches!(self.error, WriteError::AcknowledgementLost) {
            self.committed = true;
        }
        Err(self.error)
    }
}

#[test]
fn shared_code_keeps_distinct_causes_and_write_decisions() {
    for (failure, cause, retryability, effect, committed) in [
        (
            WriteError::ConnectionRefused,
            "connection_refused",
            Retryability::Retryable,
            EffectStatus::NotApplied,
            false,
        ),
        (
            WriteError::AcknowledgementLost,
            "acknowledgement_lost",
            Retryability::Retryable,
            EffectStatus::Unknown,
            true,
        ),
        (
            WriteError::InvalidRequest,
            "invalid_request",
            Retryability::Permanent,
            EffectStatus::NotApplied,
            false,
        ),
    ] {
        let mut writer = FailingWriter {
            error: failure,
            committed: false,
        };
        let error = WritePort::write(&mut writer)
            .map_err(DomainError::from)
            .unwrap_err();
        assert_eq!(error.code.as_str(), "write_failed");
        assert_eq!(error.operation, "write");
        assert_eq!(error.cause, cause);
        assert_eq!(error.retryability, retryability, "{cause}");
        assert_eq!(error.effect, effect, "{cause}");
        assert_eq!(writer.committed, committed, "{cause}");
    }
}
