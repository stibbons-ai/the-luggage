use luggage_application::{
    ExtractionStore, Ingestion, IngestionStore, RecognizedSession, RevisionAttempt,
    SessionRecognitionError, SessionRecognizer, SourceInput,
};
use luggage_domain::{RequestId, SourceKey, VaultName};
use luggage_sqlite::SqliteStore;
use rusqlite::Connection;

const HEADER: &str = "{\"type\":\"session\",\"version\":3,\"id\":\"abc\"}\n";
const FIRST: &str =
    "{\"type\":\"message\",\"message\":{\"role\":\"user\",\"content\":\"first\"}}\n";
const NEXT: &str =
    "{\"type\":\"message\",\"message\":{\"role\":\"assistant\",\"content\":\"next\"}}\n";
const TITLE: &str = "{\"type\":\"title\",\"title\":\"one\"}\n";
const RETITLE: &str = "{\"type\":\"title\",\"title\":\"two\"}\n";

#[test]
fn sqlite_obeys_the_session_custody_contract() {
    let scratch = tempfile::tempdir().unwrap();
    let (store, _) = SqliteStore::open(
        &scratch.path().join("vault"),
        VaultName::new("work".into()).unwrap(),
        luggage_contracts::model(),
    )
    .unwrap();
    luggage_contracts::session_custody_contract(&store);
}

#[test]
fn sqlite_obeys_the_session_readiness_contract() {
    let scratch = tempfile::tempdir().unwrap();
    let (store, _) = SqliteStore::open(
        &scratch.path().join("vault"),
        VaultName::new("work".into()).unwrap(),
        luggage_contracts::model(),
    )
    .unwrap();
    luggage_contracts::session_readiness_contract(&store);
}

#[test]
fn sqlite_obeys_the_session_search_contract() {
    let scratch = tempfile::tempdir().unwrap();
    let (store, _) = SqliteStore::open(
        &scratch.path().join("vault"),
        VaultName::new("work".into()).unwrap(),
        luggage_contracts::model(),
    )
    .unwrap();
    luggage_contracts::session_search_contract(&store);
}

struct Recognizer;
impl SessionRecognizer for Recognizer {
    fn recognize(&self, original: &str) -> Result<RecognizedSession, SessionRecognitionError> {
        Ok(RecognizedSession {
            key: SourceKey::new("omp:abc".into()).unwrap(),
            head_len: if original.starts_with(HEADER) {
                0
            } else {
                original.find('\n').unwrap() + 1
            },
        })
    }
}

#[test]
fn sqlite_session_custody_stores_only_new_bytes_and_recovers_each_original() {
    let scratch = tempfile::tempdir().unwrap();
    let path = scratch.path().join("vault");
    let store = std::sync::Arc::new(
        SqliteStore::open(
            &path,
            VaultName::new("work".into()).unwrap(),
            luggage_contracts::model(),
        )
        .unwrap()
        .0,
    );
    let app = Ingestion::new(store.clone(), luggage_contracts::NoWorkflowStart);
    let submit = |id: &str, content: String| {
        app.submit_sources(
            RequestId::new(id.into()).unwrap(),
            vec![SourceInput::Session(content)],
            &Recognizer,
        )
    };
    let first = format!("{TITLE}{HEADER}{FIRST}");
    let second = format!("{TITLE}{HEADER}{FIRST}{NEXT}");
    let third = format!("{RETITLE}{HEADER}{FIRST}{NEXT}");
    let jobs = [
        submit("one", first.clone()),
        submit("two", second.clone()),
        submit("three", third.clone()),
    ]
    .map(Result::unwrap);
    let replay = submit("one", first.clone()).unwrap();
    assert_eq!(jobs[0], replay);
    let stale = submit("stale", first.clone()).unwrap();
    assert_eq!(stale.sources, jobs[0].sources);
    assert_eq!(
        store.job_revisions(&stale.job_id).unwrap(),
        store.job_revisions(&jobs[0].job_id).unwrap()
    );

    let db = Connection::open(path).unwrap();
    let mut statement = db.prepare("SELECT head, start, original, hash FROM originals JOIN revisions ON id=revision_id ORDER BY id").unwrap();
    let mut rows = statement.query([]).unwrap();
    let mut body = Vec::new();
    let hashes = [
        "9c39d4735e1a9f29a93dca67f0843bf9c99155a075d91073edb0aea619aba51b",
        "c54d3acfafd1a7be5c92b79ca49267f9524abbfed66753b5a8d12b15c249ef2e",
        "c97523f6e120d55ce6dbfeac0806ba7f9b94d88bad1caffea7b23c4b9201500c",
    ];
    for (index, ((job, expected), part)) in jobs
        .iter()
        .zip([first, second, third])
        .zip([format!("{HEADER}{FIRST}"), NEXT.to_owned(), String::new()])
        .enumerate()
    {
        let row = rows.next().unwrap().unwrap();
        let start = row.get::<_, usize>(1).unwrap();
        assert_eq!(start, body.len());
        assert_eq!(row.get::<_, Vec<u8>>(2).unwrap(), part.as_bytes());
        body.extend_from_slice(part.as_bytes());
        let mut rebuilt: Vec<u8> = row.get(0).unwrap();
        rebuilt.extend_from_slice(&body);
        assert_eq!(rebuilt, expected.as_bytes());
        let receipt = &job.sources[0];
        assert_eq!(receipt.key.as_str(), "omp:abc");
        assert_eq!(receipt.bytes, expected.len() as u64);
        assert_eq!(receipt.hash.to_string(), hashes[index]);
        assert_eq!(
            receipt.hash.as_bytes().as_slice(),
            row.get::<_, Vec<u8>>(3).unwrap()
        );
        let revision = store.job_revisions(&job.job_id).unwrap()[0];
        let original = store
            .pending_original(RevisionAttempt::first(revision))
            .unwrap()
            .unwrap();
        assert_eq!(original.body, part.as_bytes(), "part {index}");
    }
    assert!(rows.next().unwrap().is_none());

    let error = submit("refused", format!("{TITLE}{HEADER}{NEXT}")).unwrap_err();
    assert_eq!(error.cause, "session_prefix_mismatch");
    let counts = db.query_row("SELECT (SELECT count(*) FROM jobs), (SELECT count(*) FROM sources), (SELECT count(*) FROM originals)", [], |row| Ok((row.get::<_, u64>(0)?, row.get::<_, u64>(1)?, row.get::<_, u64>(2)?))).unwrap();
    assert_eq!(counts, (4, 1, 3));
    assert!(store.job(&jobs[2].job_id).is_ok());
}

#[test]
fn concurrent_session_extensions_cannot_fork_the_body() {
    let scratch = tempfile::tempdir().unwrap();
    let path = scratch.path().join("vault");
    let open = || {
        Ingestion::new(
            SqliteStore::open(
                &path,
                VaultName::new("work".into()).unwrap(),
                luggage_contracts::model(),
            )
            .unwrap()
            .0,
            luggage_contracts::NoWorkflowStart,
        )
    };
    let (a, b) = (open(), open());
    let prefix = format!("{HEADER}{FIRST}");
    a.submit_sources(
        RequestId::new("base".into()).unwrap(),
        vec![SourceInput::Session(prefix.clone())],
        &Recognizer,
    )
    .unwrap();
    let barrier = std::sync::Barrier::new(2);
    let submit = |app: &_, name: &str, suffix: &str| {
        barrier.wait();
        Ingestion::submit_sources(
            app,
            RequestId::new(name.into()).unwrap(),
            vec![SourceInput::Session(format!("{prefix}{suffix}"))],
            &Recognizer,
        )
    };
    let results = std::thread::scope(|scope| {
        let next = scope.spawn(|| submit(&a, "left", NEXT));
        let other = submit(&b, "right", FIRST);
        [next.join().unwrap(), other]
    });
    let (accepted, error) = match results {
        [Ok(accepted), Err(error)] | [Err(error), Ok(accepted)] => (accepted, error),
        other => panic!("expected one accepted extension: {other:?}"),
    };
    assert_eq!(a.job(accepted.job_id.clone()).unwrap(), accepted);
    assert_eq!(error.cause, "session_prefix_mismatch");
    let db = Connection::open(path).unwrap();
    assert_eq!(
        db.query_row("SELECT count(*) FROM originals", [], |row| row
            .get::<_, usize>(0))
            .unwrap(),
        2
    );
}
