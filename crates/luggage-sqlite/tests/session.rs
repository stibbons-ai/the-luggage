use std::{
    sync::Arc,
    time::{Duration, Instant},
};

use luggage_application::{
    ExtractionStore, Ingestion, IngestionStore, PointId, PointPayload, RankedMemory,
    RecognizedSession, RevisionAttempt, SearchStore, SemanticStore, SessionRecognitionError,
    SessionRecognizer, SourceInput, VectorMatch,
};
use luggage_contracts::ExtractionFixture;
use luggage_domain::{
    AcceptedJob, DomainError, EffectStatus, Memory, MemoryId, RequestId, SearchFilters,
    SearchLimit, SearchQuery, SourceKey, VaultName,
};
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
    drop(rows);
    drop(statement);

    db.execute_batch(
        "CREATE VIRTUAL TABLE temp.tokens USING fts5vocab(main, memory_fts, instance)",
    )
    .unwrap();
    let prefix_rows = || {
        db.query_row(
            "SELECT m.id, t.doc FROM memories m JOIN temp.tokens t ON t.doc=m.id AND t.term='first'
             WHERE m.revision_id=?1 AND m.body='first'",
            [attempt(&store, &jobs[0]).id.get()],
            |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?)),
        )
        .unwrap()
    };
    store
        .finish_fixture(attempt(&store, &jobs[0]), &[memory("first")])
        .unwrap();
    let prefix_ids = prefix_rows();
    assert_eq!(prefix_ids.0, prefix_ids.1);
    store
        .finish_fixture(attempt(&store, &jobs[1]), &[memory("next")])
        .unwrap();
    assert_eq!(prefix_rows(), prefix_ids);

    let error = submit("refused", format!("{TITLE}{HEADER}{NEXT}")).unwrap_err();
    assert_eq!(error.cause, "session_prefix_mismatch");
    let counts = db.query_row("SELECT (SELECT count(*) FROM jobs), (SELECT count(*) FROM sources), (SELECT count(*) FROM originals)", [], |row| Ok((row.get::<_, u64>(0)?, row.get::<_, u64>(1)?, row.get::<_, u64>(2)?))).unwrap();
    assert_eq!(counts, (4, 1, 3));
    assert!(store.job(&jobs[2].job_id).is_ok());
}

fn attempt(store: &SqliteStore, job: &AcceptedJob) -> RevisionAttempt {
    RevisionAttempt::first(store.job_revisions(&job.job_id).unwrap()[0])
}

fn memory(text: &str) -> Memory<'_> {
    Memory {
        text: text.into(),
        heading: None,
    }
}

type SessionSubmit<'a> = dyn Fn(&str, String) -> Result<AcceptedJob, DomainError> + 'a;

fn with_session_vault(test: impl FnOnce(&Arc<SqliteStore>, &Connection, &SessionSubmit<'_>)) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("vault");
    let store = Arc::new(
        SqliteStore::open(
            &path,
            VaultName::new("work".into()).unwrap(),
            luggage_contracts::model(),
        )
        .unwrap()
        .0,
    );
    let db = Connection::open(&path).unwrap();
    let app = Ingestion::new(store.clone(), luggage_contracts::NoWorkflowStart);
    let submit = |id: &str, content| {
        app.submit_sources(
            RequestId::new(id.into()).unwrap(),
            vec![SourceInput::Session(content)],
            &Recognizer,
        )
    };
    test(&store, &db, &submit);
}

#[test]
fn damaged_session_original_refuses_an_extension_atomically() {
    for damage in [
        "DELETE FROM originals WHERE revision_id=1",
        "UPDATE originals SET start=1 WHERE revision_id=1",
    ] {
        with_session_vault(|_, db, submit| {
            let prefix = format!("{HEADER}{FIRST}");
            submit("first", prefix.clone()).unwrap();
            submit("second", format!("{prefix}{NEXT}")).unwrap();
            db.execute_batch(damage).unwrap();
            let counts = || {
                db.query_row(
                    "SELECT (SELECT count(*) FROM jobs), (SELECT count(*) FROM job_revisions),
                        (SELECT count(*) FROM sources), (SELECT count(*) FROM revisions),
                        (SELECT count(*) FROM originals)",
                    [],
                    |row| {
                        Ok([
                            row.get::<_, u64>(0)?,
                            row.get(1)?,
                            row.get(2)?,
                            row.get(3)?,
                            row.get(4)?,
                        ])
                    },
                )
                .unwrap()
            };
            let before = counts();
            let error = submit("third", format!("{prefix}{NEXT}{FIRST}")).unwrap_err();
            assert_eq!(
                (error.cause, error.effect),
                ("storage_corrupt", EffectStatus::NotApplied),
                "{damage}"
            );
            assert_eq!(counts(), before, "{damage}");
        });
    }
}

#[test]
fn extraction_refuses_invalid_session_source_metadata() {
    for damage in [
        "UPDATE sources SET key='' WHERE id=1",
        "UPDATE sources SET type='invalid' WHERE id=1",
    ] {
        with_session_vault(|store, db, submit| {
            let job = submit("first", format!("{HEADER}{FIRST}")).unwrap();
            db.execute_batch("PRAGMA ignore_check_constraints=ON")
                .unwrap();
            db.execute_batch(damage).unwrap();
            let error = store.pending_original(attempt(store, &job)).unwrap_err();
            assert_eq!(
                DomainError::from(error).cause,
                "storage_corrupt",
                "{damage}"
            );
        });
    }
}

#[test]
fn search_excludes_ranked_session_memory_until_its_prefix_is_ready() {
    with_session_vault(|store, db, submit| {
        let first = submit("first", format!("{HEADER}{FIRST}")).unwrap();
        let second = submit("second", format!("{HEADER}{FIRST}{NEXT}")).unwrap();
        store
            .finish_fixture(attempt(store, &second), &[memory("needle second")])
            .unwrap();
        let id = db
            .query_row("SELECT id FROM memories", [], |row| row.get::<_, i64>(0))
            .unwrap();
        let ranked = [RankedMemory {
            id: MemoryId::new(id).unwrap(),
            lexical: true,
            semantic_start: None,
        }];
        let query = SearchQuery::new("needle".into()).unwrap();
        let hits = || {
            store
                .search_hits(
                    &query,
                    &SearchFilters::default(),
                    &ranked,
                    SearchLimit::default(),
                    Instant::now() + Duration::from_secs(2),
                )
                .unwrap()
        };
        assert!(hits().is_empty());
        store
            .finish_fixture(attempt(store, &first), &[memory("needle first")])
            .unwrap();
        assert_eq!(hits()[0].excerpt, "needle second");
    });
}

#[test]
fn session_search_filters_on_each_parts_recording_time() {
    with_session_vault(|store, db, submit| {
        let jobs = [
            submit("first", format!("{HEADER}{FIRST}")).unwrap(),
            submit("second", format!("{HEADER}{FIRST}{NEXT}")).unwrap(),
        ];
        for (job, time) in jobs.iter().zip([100, 200]) {
            let revision = attempt(store, job);
            store.finish_fixture(revision, &[memory("needle")]).unwrap();
            store.mark_semantic_ready(revision).unwrap();
            db.execute(
                "UPDATE revisions SET recorded_at_unix_ms=?1 WHERE id=?2",
                (time, revision.id.get()),
            )
            .unwrap();
        }
        let hashes = jobs.each_ref().map(|job| job.sources[0].hash);
        let chunks = [0, 1].map(|i| VectorMatch {
            id: PointId::parse(&format!("00000000-0000-4000-8000-00000000000{i}")).unwrap(),
            payload: Some(PointPayload {
                key: jobs[i].sources[0].key.clone(),
                hash: hashes[i],
                position: 0,
                start: 0,
                end: 6,
            }),
        });
        let deadline = || Instant::now() + Duration::from_secs(2);
        let ids = store
            .resolve_chunks(&chunks, &SearchFilters::default(), deadline())
            .unwrap();
        let [first, second]: [_; 2] = ids.try_into().unwrap();
        let ids = [first.unwrap(), second.unwrap()];
        let ranked = ids.map(|id| RankedMemory {
            id,
            lexical: true,
            semantic_start: None,
        });
        let query = SearchQuery::new("needle".into()).unwrap();
        for (from, until, keep) in [(Some(150), None, 1), (None, Some(150), 0)] {
            let filters = SearchFilters::new(None, None, from, until).unwrap();
            let lexical = store
                .lexical_candidates(&query, &filters, deadline())
                .unwrap();
            let semantic = store.semantic_scope(&filters, deadline()).unwrap();
            let resolved = store.resolve_chunks(&chunks, &filters, deadline()).unwrap();
            let hits = store
                .search_hits(
                    &query,
                    &filters,
                    &ranked,
                    SearchLimit::default(),
                    deadline(),
                )
                .unwrap();
            let mut expected = [None; 2];
            expected[keep] = Some(ids[keep]);
            assert_eq!(
                (
                    lexical.as_slice(),
                    semantic.as_slice(),
                    resolved.as_slice(),
                    hits.iter()
                        .map(|hit| hit.hash)
                        .collect::<Vec<_>>()
                        .as_slice()
                ),
                (
                    &[ids[keep]][..],
                    &[hashes[keep]][..],
                    &expected[..],
                    &[hashes[keep]][..]
                ),
                "from={from:?}, until={until:?}; lexical, semantic scope, resolved chunks, hits",
            );
        }
    });
}

#[test]
fn search_reports_damaged_active_session_chains() {
    for damage in [
        "UPDATE revisions SET lexical='failed', semantic='failed' WHERE id=1",
        "UPDATE sources SET active_revision_id=-1 WHERE id=1",
    ] {
        with_session_vault(|store, db, submit| {
            let first = submit("first", format!("{HEADER}{FIRST}")).unwrap();
            let second = submit("second", format!("{HEADER}{FIRST}{NEXT}")).unwrap();
            for job in [&first, &second] {
                store
                    .finish_fixture(attempt(store, job), &[memory("needle")])
                    .unwrap();
            }
            db.execute_batch("PRAGMA foreign_keys=OFF").unwrap();
            db.execute_batch(damage).unwrap();
            let query = SearchQuery::new("needle".into()).unwrap();
            let filters = SearchFilters::default();
            let deadline = || Instant::now() + Duration::from_secs(2);
            for error in [
                store
                    .lexical_candidates(&query, &filters, deadline())
                    .unwrap_err(),
                store.semantic_scope(&filters, deadline()).unwrap_err(),
            ] {
                assert_eq!(
                    DomainError::from(error).cause,
                    "storage_corrupt",
                    "{damage}"
                );
            }
        });
    }
}

#[test]
fn search_reports_missing_markdown_active_revision() {
    with_session_vault(|store, db, _| {
        let job = Ingestion::new(store.clone(), luggage_contracts::NoWorkflowStart)
            .submit(
                RequestId::new("markdown".into()).unwrap(),
                vec![(
                    SourceKey::new("markdown".into()).unwrap(),
                    b"needle".to_vec(),
                )],
            )
            .unwrap();
        store
            .finish_fixture(attempt(store, &job), &[memory("needle")])
            .unwrap();
        assert_matching_memory_corrupt(store, db, "UPDATE sources SET active_revision_id=NULL");
    });
}

#[test]
fn search_reports_failed_active_session_revision_for_ready_prefix_hit() {
    with_session_vault(|store, db, submit| {
        let first = submit("first", format!("{HEADER}{FIRST}")).unwrap();
        let second = submit("second", format!("{HEADER}{FIRST}{NEXT}")).unwrap();
        for (job, text) in [(&first, "needle"), (&second, "unrelated")] {
            store
                .finish_fixture(attempt(store, job), &[memory(text)])
                .unwrap();
        }
        assert_matching_memory_corrupt(
            store,
            db,
            "UPDATE revisions SET lexical='failed', semantic='failed'
             WHERE id=(SELECT active_revision_id FROM sources)",
        );
    });
}

#[test]
fn search_reports_pending_part_inside_active_session() {
    with_session_vault(|store, db, submit| {
        let first = submit("first", format!("{HEADER}{FIRST}")).unwrap();
        let second = submit("second", format!("{HEADER}{FIRST}{NEXT}")).unwrap();
        for (job, text) in [(&first, "needle"), (&second, "unrelated")] {
            store
                .finish_fixture(attempt(store, job), &[memory(text)])
                .unwrap();
        }
        assert_matching_memory_corrupt(
            store,
            db,
            "UPDATE revisions SET lexical='pending', semantic='pending'
             WHERE id < (SELECT active_revision_id FROM sources)",
        );
    });
}

fn assert_matching_memory_corrupt(store: &SqliteStore, db: &Connection, damage: &str) {
    let query = SearchQuery::new("needle".into()).unwrap();
    let filters = SearchFilters::default();
    let deadline = || Instant::now() + Duration::from_secs(2);
    let candidates = || store.lexical_candidates(&query, &filters, deadline());
    let ids = candidates().unwrap();
    assert_eq!(ids.len(), 1);
    let ranked = [RankedMemory {
        id: ids[0],
        lexical: true,
        semantic_start: None,
    }];
    assert_eq!(db.execute(damage, []).unwrap(), 1);
    let candidates = candidates().map_err(|error| DomainError::from(error).cause);
    let hits = store
        .search_hits(
            &query,
            &filters,
            &ranked,
            SearchLimit::default(),
            deadline(),
        )
        .map_err(|error| DomainError::from(error).cause);
    assert_eq!(
        (candidates, hits),
        (Err("storage_corrupt"), Err("storage_corrupt"))
    );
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
