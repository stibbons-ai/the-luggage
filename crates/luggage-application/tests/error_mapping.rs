use luggage_application::{Ingestion, IngestionStore, PreparedSource, StoreError, StoreFailure};
use luggage_domain::{AcceptedJob, EffectStatus, JobId, RequestId, Retryability, SourceKey};

struct FailingStore(StoreFailure);

const ADAPTER_DIAGNOSTIC: i32 = 1234;

impl IngestionStore for FailingStore {
    fn preview(
        &self,
        _: &RequestId,
        _: &PreparedSource,
    ) -> Result<luggage_application::SourceChange, StoreError> {
        Err(StoreError::submit(self.0).with_diagnostic_code(Some(ADAPTER_DIAGNOSTIC)))
    }

    fn submit(
        &self,
        _: &RequestId,
        _: &JobId,
        sources: &[PreparedSource],
    ) -> Result<AcceptedJob, StoreError> {
        assert_eq!(
            sources[0].hash.to_string(),
            "4a99557e4033c3539de2eb65472017cad5f9557f7a0625a09f1c3f6e2ba69c4c"
        );
        Err(StoreError::submit(self.0).with_diagnostic_code(Some(ADAPTER_DIAGNOSTIC)))
    }

    fn job(&self, _: &JobId) -> Result<AcceptedJob, StoreError> {
        Err(StoreError::read(self.0).with_diagnostic_code(Some(ADAPTER_DIAGNOSTIC)))
    }

    fn retry_failed(
        &self,
        _: &JobId,
    ) -> Result<(AcceptedJob, Vec<luggage_application::RevisionAttempt>), StoreError> {
        Err(StoreError::retry_commit(self.0).with_diagnostic_code(Some(ADAPTER_DIAGNOSTIC)))
    }
}

#[test]
fn shared_code_keeps_distinct_causes_and_write_decisions() {
    use EffectStatus::{NotApplied, Unknown};
    use Retryability::{Permanent, Retryable};

    for (failure, code, cause, retryability, effect) in [
        (
            StoreFailure::Conflict,
            "request_conflict",
            "source_set_changed",
            Permanent,
            NotApplied,
        ),
        (
            StoreFailure::NotFound,
            "job_not_found",
            "job_missing",
            Permanent,
            NotApplied,
        ),
        (
            StoreFailure::Busy,
            "storage_failed",
            "storage_busy",
            Retryable,
            NotApplied,
        ),
        (
            StoreFailure::Full,
            "storage_failed",
            "storage_full",
            Permanent,
            NotApplied,
        ),
        (
            StoreFailure::ReadOnly,
            "storage_failed",
            "storage_read_only",
            Permanent,
            NotApplied,
        ),
        (
            StoreFailure::Io,
            "storage_failed",
            "storage_io",
            Retryable,
            NotApplied,
        ),
        (
            StoreFailure::Corrupt,
            "storage_failed",
            "storage_corrupt",
            Permanent,
            NotApplied,
        ),
        (
            StoreFailure::Constraint,
            "storage_failed",
            "storage_constraint",
            Permanent,
            NotApplied,
        ),
        (
            StoreFailure::OutOfMemory,
            "storage_failed",
            "storage_out_of_memory",
            Retryable,
            NotApplied,
        ),
        (
            StoreFailure::Other,
            "storage_failed",
            "storage_other",
            Permanent,
            NotApplied,
        ),
    ] {
        let request = RequestId::new("request-1".into()).unwrap();
        let error = Ingestion::new(FailingStore(failure), RejectStart)
            .submit(
                request.clone(),
                vec![(SourceKey::new("s".into()).unwrap(), "é".as_bytes().to_vec())],
            )
            .unwrap_err();
        assert_eq!(error.code.as_str(), code);
        assert_eq!(error.operation, "ingest");
        assert_eq!(error.cause, cause);
        assert_eq!(error.retryability, retryability);
        assert_eq!(error.effect, effect);
        assert_eq!(error.request_id, Some(request));
        assert_eq!(error.diagnostic_code, Some(ADAPTER_DIAGNOSTIC));
        let job = JobId::new("job-1".into()).unwrap();
        let error = Ingestion::new(FailingStore(failure), RejectStart)
            .job(job.clone())
            .unwrap_err();
        assert_eq!(error.code.as_str(), code);
        assert_eq!(error.operation, "job");
        assert_eq!(error.cause, cause);
        assert_eq!(error.retryability, retryability);
        assert_eq!(error.effect, NotApplied);
        assert_eq!(error.job_id.as_ref(), Some(&job));
        assert_eq!(error.diagnostic_code, Some(ADAPTER_DIAGNOSTIC));
        let error = Ingestion::new(FailingStore(failure), RejectStart)
            .retry_failed(job.clone())
            .unwrap_err();
        assert_eq!(error.code.as_str(), code);
        assert_eq!(error.operation, "retry");
        assert_eq!(error.cause, cause);
        assert_eq!(error.retryability, Retryable);
        assert_eq!(error.effect, Unknown);
        assert_eq!(error.job_id, Some(job));
        assert_eq!(error.diagnostic_code, Some(ADAPTER_DIAGNOSTIC));
        let commit = StoreError::commit(failure).with_diagnostic_code(Some(ADAPTER_DIAGNOSTIC));
        let error = luggage_domain::DomainError::from(commit);
        assert_eq!(error.effect, Unknown);
        assert_eq!(error.diagnostic_code, Some(ADAPTER_DIAGNOSTIC));
        assert_eq!(error.retryability, Retryable);
    }
}

#[test]
fn session_recognition_failure_keeps_the_caller_index() {
    use luggage_application::{
        RecognizedSession, SessionRecognitionError, SessionRecognizer, SourceInput,
    };

    struct Unrecognized;
    impl SessionRecognizer for Unrecognized {
        fn recognize(&self, _: &str) -> Result<RecognizedSession, SessionRecognitionError> {
            Err(SessionRecognitionError::IncompleteRecord)
        }
    }

    let id = RequestId::new("req-1".into()).unwrap();
    let error = Ingestion::new(FailingStore(StoreFailure::Other), RejectStart)
        .submit_sources(
            id.clone(),
            vec![
                SourceInput::Markdown(SourceKey::new("z".into()).unwrap(), "note".into()),
                SourceInput::Session("unfinished".into()),
            ],
            &Unrecognized,
        )
        .unwrap_err();
    assert_eq!(error.code.as_str(), "invalid_request");
    assert_eq!(error.cause, "incomplete_session_record");
    assert_eq!(error.effect, EffectStatus::NotApplied);
    assert_eq!(error.retryability, Retryability::Permanent);
    assert_eq!(error.request_id, Some(id));
    assert_eq!(error.source_index, Some(1));
}

struct RejectStart;
impl luggage_application::WorkflowStart for RejectStart {
    fn start_job(&self, _: &JobId) {
        panic!("unaccepted job started");
    }

    fn start_retries(&self, _: &JobId, _: Vec<luggage_application::RevisionAttempt>) {
        panic!("unconfirmed retry started");
    }
}

#[test]
fn invalid_source_sets_never_reach_the_store() {
    use luggage_application::{
        RecognizedSession, SessionRecognitionError, SessionRecognizer, SourceInput,
    };

    struct SameSession;
    impl SessionRecognizer for SameSession {
        fn recognize(&self, _: &str) -> Result<RecognizedSession, SessionRecognitionError> {
            Ok(RecognizedSession {
                key: SourceKey::new("omp:p".into()).unwrap(),
                head_len: 0,
            })
        }
    }

    let ingestion = Ingestion::new(FailingStore(StoreFailure::Other), RejectStart);
    let key = SourceKey::new("same".into()).unwrap();
    for (sources, cause) in [
        (vec![], "empty_sources"),
        (
            (0..=luggage_application::MAX_JOB_SOURCES)
                .map(|i| (SourceKey::new(i.to_string()).unwrap(), vec![]))
                .collect(),
            "too_many_sources",
        ),
        (
            vec![(key.clone(), vec![]), (key, vec![1])],
            "duplicate_source",
        ),
    ] {
        let error = ingestion
            .submit(RequestId::new("id".into()).unwrap(), sources)
            .unwrap_err();
        assert_eq!(error.code.as_str(), "invalid_request");
        assert_eq!(error.cause, cause);
        assert_eq!(error.retryability, Retryability::Permanent);
        assert_eq!(error.effect, EffectStatus::NotApplied);
    }

    let prefix = concat!(
        "{\"type\":\"session\",\"version\":3,\"id\":\"p\"}\n",
        "{\"type\":\"message\",\"message\":{\"role\":\"user\",\"content\":\"first\"}}\n",
    );
    let next = "{\"type\":\"message\",\"message\":{\"role\":\"assistant\",\"content\":\"next\"}}\n";
    let error = ingestion
        .submit_sources(
            RequestId::new("id".into()).unwrap(),
            vec![
                SourceInput::Session(prefix.into()),
                SourceInput::Markdown(SourceKey::new("z".into()).unwrap(), "note".into()),
                SourceInput::Session(format!("{prefix}{next}")),
            ],
            &SameSession,
        )
        .unwrap_err();
    assert_eq!(error.code.as_str(), "invalid_request");
    assert_eq!(error.cause, "duplicate_source");
    assert_eq!(error.retryability, Retryability::Permanent);
    assert_eq!(error.effect, EffectStatus::NotApplied);
}
