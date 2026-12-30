use luggage_domain::{
    AcceptedJob, ContentHash, JobId, LexicalState, RequestId, SemanticState, SourceKey,
    SourceReceipt, VaultName,
};

#[test]
fn success_requires_both_readiness_states_for_every_source() {
    let source = |key: &str, lexical, semantic| SourceReceipt {
        key: SourceKey::new(key.into()).unwrap(),
        hash: ContentHash::new([0; 32]),
        bytes: 42,
        lexical,
        semantic,
    };
    let mut job = AcceptedJob {
        job_id: JobId::new("job".into()).unwrap(),
        request_id: RequestId::new("request".into()).unwrap(),
        vault: VaultName::new("vault".into()).unwrap(),
        accepted_at_unix_ms: 0,
        sources: vec![
            source("a", LexicalState::Ready, SemanticState::Failed),
            source("b", LexicalState::Ready, SemanticState::Pending),
        ],
    };
    assert_eq!(job.semantic(), SemanticState::Pending);
    assert_eq!(job.state().as_str(), "accepted");
    job.sources[1].semantic = SemanticState::Ready;
    assert_eq!(job.semantic(), SemanticState::Failed);
    assert_eq!(job.state().as_str(), "partially_succeeded");
    job.sources[1].lexical = LexicalState::Failed;
    job.sources[1].semantic = SemanticState::Failed;
    assert_eq!(job.state().as_str(), "failed");
    job.sources[0].semantic = SemanticState::Ready;
    job.sources[1].semantic = SemanticState::Ready;
    job.sources[1].lexical = LexicalState::Pending;
    assert_eq!(job.state().as_str(), "accepted");
    job.sources[1].lexical = LexicalState::Ready;
    assert_eq!(job.state().as_str(), "succeeded");
}
