use std::time::{Duration, Instant};

use luggage_application::{
    Extraction, ExtractionStore, Ingestion, IngestionStore, MemoryExtractor, PreparedSource,
    ReciprocalRankFusion, Search, SearchOutcome, SearchStore, SearchStrategy,
};
use luggage_contracts::ExtractionFixture;
use luggage_domain::{
    ContentHash, DomainError, JobId, LexicalState, Memory, RequestId, SearchFilters, SearchLimit,
    SearchQuery, SourceKey, SourceType, VaultName,
};
use luggage_sqlite::SqliteStore;

trait LexicalSearch {
    fn search(&self, query: &SearchQuery, deadline: Instant) -> Result<SearchOutcome, DomainError>;
}

impl LexicalSearch for SqliteStore {
    fn search(&self, query: &SearchQuery, deadline: Instant) -> Result<SearchOutcome, DomainError> {
        Search::new(self, &ReciprocalRankFusion).run(
            query,
            &SearchFilters::default(),
            SearchLimit::default(),
            SearchStrategy::Lexical,
            deadline,
            &|_| unreachable!("lexical search cannot degrade"),
        )
    }
}

#[test]
fn sqlite_obeys_the_search_store_contract() {
    let dir = tempfile::tempdir().unwrap();
    let (store, _) = SqliteStore::open(
        &dir.path().join("vault"),
        VaultName::new("work".into()).unwrap(),
        luggage_contracts::model(),
    )
    .unwrap();
    luggage_contracts::search_store_contract(&store);
}

fn deadline() -> Instant {
    Instant::now() + Duration::from_secs(5)
}

fn submit_revision(store: &SqliteStore, id: &str, hash: u8) -> (JobId, luggage_domain::RevisionId) {
    let job = JobId::new(id.into()).unwrap();
    store
        .submit(
            &RequestId::new(id.into()).unwrap(),
            &job,
            &[PreparedSource {
                key: SourceKey::new("sample".into()).unwrap(),
                hash: ContentHash::new([hash; 32]),
                content: vec![],
                kind: SourceType::Markdown,
                head_len: 0,
                index: 0,
            }],
        )
        .unwrap();
    let revision = store.job_revisions(&job).unwrap()[0];
    (job, revision)
}

#[test]
fn lexical_phrase_limit_counts_tokens_not_bytes() {
    use luggage_domain::{EffectStatus, ErrorCode, Retryability};

    let dir = tempfile::tempdir().unwrap();
    let (store, _) = SqliteStore::open(
        &dir.path().join("vault"),
        VaultName::new("work".into()).unwrap(),
        luggage_contracts::model(),
    )
    .unwrap();
    let (_, revision) = submit_revision(&store, "phrases", 1);
    let at_limit = "a-".repeat(31) + "a";
    let over_limit = at_limit.clone() + "-a";
    let word = "b".repeat(256);
    let body = format!("needle {} {word}", "a ".repeat(33));
    store
        .finish_fixture(
            luggage_application::RevisionAttempt::first(revision),
            &[Memory {
                text: body.as_str().into(),
                heading: None,
            }],
        )
        .unwrap();
    let search = |text: &str| store.search(&SearchQuery::new(text.into()).unwrap(), deadline());
    for text in [&at_limit, &word] {
        assert_eq!(search(text).unwrap().hits[0].excerpt, body);
    }
    for text in [over_limit.clone(), format!("needle {over_limit}")] {
        let error = search(&text).expect_err("oversize phrase found a hit");
        assert_eq!(
            (
                error.code,
                error.operation,
                error.cause,
                error.retryability,
                error.effect
            ),
            (
                ErrorCode::InvalidRequest,
                "search",
                "search_term_too_long",
                Retryability::Permanent,
                EffectStatus::NotApplied
            )
        );
    }
}

#[test]
fn expired_search_leaves_the_connection_usable() {
    use luggage_domain::{EffectStatus, ErrorCode, Retryability};

    let dir = tempfile::tempdir().unwrap();
    let (store, _) = SqliteStore::open(
        &dir.path().join("vault"),
        VaultName::new("work".into()).unwrap(),
        luggage_contracts::model(),
    )
    .unwrap();
    let (_, revision) = submit_revision(&store, "expired", 1);
    store
        .finish_fixture(
            luggage_application::RevisionAttempt::first(revision),
            &[Memory {
                text: "needle".into(),
                heading: None,
            }],
        )
        .unwrap();
    let query = SearchQuery::new("needle".into()).unwrap();
    let error = store.search(&query, Instant::now()).unwrap_err();
    assert_eq!(
        (
            error.code,
            error.operation,
            error.cause,
            error.retryability,
            error.effect,
            error.diagnostic_code
        ),
        (
            ErrorCode::DeadlineExceeded,
            "search",
            "operation_deadline",
            Retryability::Retryable,
            EffectStatus::NotApplied,
            None
        )
    );
    let no_tokens = SearchQuery::new("-".into()).unwrap();
    let error = store.search(&no_tokens, Instant::now()).unwrap_err();
    assert_eq!(error.code, ErrorCode::DeadlineExceeded);
    assert_eq!(error.cause, "operation_deadline");

    let next = store.search(&query, deadline()).unwrap();
    assert_eq!(next.hits.len(), 1);
    assert_eq!(next.hits[0].excerpt, "needle");
}

#[test]
fn pending_revision_without_original_is_corrupt() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("vault");
    let (store, _) = SqliteStore::open(
        &path,
        VaultName::new("work".into()).unwrap(),
        luggage_contracts::model(),
    )
    .unwrap();
    let (_, revision) = submit_revision(&store, "orphan", 1);
    let db = rusqlite::Connection::open(path).unwrap();
    db.execute(
        "DELETE FROM originals WHERE revision_id=?1",
        [revision.get()],
    )
    .unwrap();
    let error = luggage_domain::DomainError::from(
        store
            .pending_original(luggage_application::RevisionAttempt::first(revision))
            .unwrap_err(),
    );
    assert_eq!(
        (error.operation, error.cause),
        ("extract", "storage_corrupt")
    );
}

#[test]
fn invalid_stored_job_id_is_corrupt() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("vault");
    let (store, _) = SqliteStore::open(
        &path,
        VaultName::new("work".into()).unwrap(),
        luggage_contracts::model(),
    )
    .unwrap();
    let (_, revision) = submit_revision(&store, "valid", 1);
    let db = rusqlite::Connection::open(path).unwrap();
    db.execute_batch(
        "PRAGMA foreign_keys=OFF;
         UPDATE jobs SET id='bad id';
         UPDATE job_revisions SET job_id='bad id';",
    )
    .unwrap();

    let error = DomainError::from(store.revision_job(revision).unwrap_err());
    assert_eq!(
        (error.operation, error.cause),
        ("extract", "storage_corrupt")
    );
}

#[test]
fn duplicate_memory_position_in_one_revision_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("vault");
    let (store, _) = SqliteStore::open(
        &path,
        VaultName::new("work".into()).unwrap(),
        luggage_contracts::model(),
    )
    .unwrap();
    let (_, revision) = submit_revision(&store, "duplicate", 1);
    store
        .finish_fixture(
            luggage_application::RevisionAttempt::first(revision),
            &[Memory {
                text: "first".into(),
                heading: None,
            }],
        )
        .unwrap();
    let db = rusqlite::Connection::open(path).unwrap();
    let second = db.execute(
        "INSERT INTO memories(revision_id, position, body) VALUES (?1, 0, 'second')",
        [revision.get()],
    );
    assert_eq!(
        second.map_err(|error| error.sqlite_error().map(|error| error.extended_code)),
        Err(Some(rusqlite::ffi::SQLITE_CONSTRAINT_UNIQUE)),
    );
}

#[test]
fn failed_extraction_writes_roll_back_memories_index_readiness_and_active_revision() {
    use luggage_domain::{DomainError, EffectStatus, Retryability};
    for (setup, effect) in [
        ("CREATE TRIGGER fault BEFORE INSERT ON memories WHEN NEW.position=1
          BEGIN SELECT RAISE(ABORT, 'second memory'); END;", EffectStatus::NotApplied),
        ("CREATE TRIGGER fault BEFORE UPDATE OF active_revision_id ON sources
          BEGIN SELECT RAISE(ABORT, 'active pointer'); END;", EffectStatus::NotApplied),
        ("CREATE TABLE deferred (source_id INTEGER REFERENCES sources(id) DEFERRABLE INITIALLY DEFERRED);
          CREATE TRIGGER fault AFTER UPDATE OF active_revision_id ON sources
          BEGIN INSERT INTO deferred VALUES (-1); END;", EffectStatus::Unknown),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("vault");
        let (store, _) = SqliteStore::open(&path, VaultName::new("work".into()).unwrap(), luggage_contracts::model()).unwrap();
        let (_, old) = submit_revision(&store, "old", 1);
        store.finish_fixture(luggage_application::RevisionAttempt::first(old), &[Memory {text: "needle old".into(), heading: None}]).unwrap();
        let (job, next) = submit_revision(&store, "new", 2);
        let db = rusqlite::Connection::open(path).unwrap();
        db.execute_batch("CREATE VIRTUAL TABLE temp.tokens USING fts5vocab(main, memory_fts, instance);").unwrap();
        db.execute_batch(setup).unwrap();
        let memories = [
            Memory {text: "needle alpha".into(), heading: None},
            Memory {text: "needle beta".into(), heading: Some("beta".into())},
        ];
        let error = DomainError::from(store.finish_fixture(luggage_application::RevisionAttempt::first(next), &memories).unwrap_err());
        assert_eq!(
            (error.operation, error.cause, error.effect, error.retryability),
            ("extract", "storage_constraint", effect, Retryability::Permanent)
        );
        assert_eq!(store.job(&job).unwrap().lexical(), LexicalState::Pending);
        let query = SearchQuery::new("needle".into()).unwrap();
        let before = store.search(&query, deadline()).unwrap().hits;
        assert_eq!(before.len(), 1);
        assert_eq!(before[0].excerpt, "needle old");
        let rows: i64 = db.query_row(
            "SELECT count(*) FROM memories WHERE revision_id=?1",
            [next.get()], |row| row.get(0),
        ).unwrap();
        let indexed: i64 = db.query_row(
            "SELECT count(*) FROM tokens WHERE term IN ('alpha', 'beta')",
            [], |row| row.get(0),
        ).unwrap();
        assert_eq!((rows, indexed), (0, 0), "{setup}");
        db.execute_batch("DROP TRIGGER fault").unwrap();
        store.finish_fixture(luggage_application::RevisionAttempt::first(next), &memories).unwrap();
        assert_eq!(store.job(&job).unwrap().lexical(), LexicalState::Ready);
        let mut hits = store.search(&query, deadline()).unwrap().hits;
        hits.sort_unstable_by_key(|hit| hit.position);
        assert_eq!(
            hits.iter().map(|hit| (hit.position, hit.heading.as_deref(), hit.excerpt.as_str())).collect::<Vec<_>>(),
            [(0, None, "needle alpha"), (1, Some("beta"), "needle beta")]
        );
    }
}

#[test]
fn lexical_rank_cutoff_and_ties_are_stable_but_do_not_hide_broken_matches() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("vault");
    let open = || {
        SqliteStore::open(
            &path,
            VaultName::new("work".into()).unwrap(),
            luggage_contracts::model(),
        )
        .unwrap()
        .0
    };
    let store = open();
    let (_, revision) = submit_revision(&store, "rank", 1);
    let mut memories = (0..12)
        .map(|_| Memory {
            text: "needle ordinary".into(),
            heading: None,
        })
        .collect::<Vec<_>>();
    memories[10].text = "needle needle needle".into();
    memories[11].text = "needle with plenty of filler to rank behind every other result".into();
    store
        .finish_fixture(
            luggage_application::RevisionAttempt::first(revision),
            &memories,
        )
        .unwrap();
    let query = SearchQuery::new("needle".into()).unwrap();
    let positions = |store: &SqliteStore| {
        store
            .search(&query, deadline())
            .unwrap()
            .hits
            .into_iter()
            .map(|hit| hit.position)
            .collect::<Vec<_>>()
    };
    let expected = [10, 0, 1, 2, 3, 4, 5, 6, 7, 8];
    assert_eq!(positions(&store), expected);
    drop(store);
    let store = open();
    assert_eq!(positions(&store), expected);
    rusqlite::Connection::open(path)
        .unwrap()
        .execute("DELETE FROM memories WHERE position=11", [])
        .unwrap();
    let error = store.search(&query, deadline()).unwrap_err();
    assert_eq!(error.cause, "storage_corrupt");
    let other = SourceKey::new("excluded".into()).unwrap();
    let filters = SearchFilters::new(Some(other), None, None, None).unwrap();
    let error = DomainError::from(
        store
            .lexical_candidates(&query, &filters, deadline())
            .unwrap_err(),
    );
    assert_eq!(
        (error.cause, error.diagnostic_code),
        ("storage_corrupt", Some(rusqlite::ffi::SQLITE_CORRUPT_VTAB))
    );
}

#[test]
fn repeated_token_sequences_do_not_change_hits_or_rank() {
    let dir = tempfile::tempdir().unwrap();
    let (store, _) = SqliteStore::open(
        &dir.path().join("vault"),
        VaultName::new("work".into()).unwrap(),
        luggage_contracts::model(),
    )
    .unwrap();
    let (_, revision) = submit_revision(&store, "rank", 1);
    let memories = ["foo bar bar bar", "foo foo foo bar", "bar foo bar bar"].map(|text| Memory {
        text: text.into(),
        heading: None,
    });
    store
        .finish_fixture(
            luggage_application::RevisionAttempt::first(revision),
            &memories,
        )
        .unwrap();
    let search = |query: &str| {
        store
            .search(&SearchQuery::new(query.into()).unwrap(), deadline())
            .unwrap()
    };

    let expected = search("foo bar");
    assert_eq!(
        expected
            .hits
            .iter()
            .map(|hit| hit.position)
            .collect::<Vec<_>>(),
        [0, 1, 2]
    );
    let repeated = search("Foo foo foo! bar");
    assert_eq!(
        (repeated.vault, repeated.hits),
        (expected.vault, expected.hits)
    );
    let phrases = search("foo-bar bar-foo");
    assert_eq!(
        phrases
            .hits
            .iter()
            .map(|hit| hit.position)
            .collect::<Vec<_>>(),
        [2]
    );
    let repeated = search("foo-bar FOO.Bar! bar-foo");
    assert_eq!(
        (repeated.vault, repeated.hits),
        (phrases.vault, phrases.hits)
    );
}

#[test]
fn active_revision_follows_latest_ready_submission_not_completion_order() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("vault");
    let (store, _) = SqliteStore::open(
        &path,
        VaultName::new("work".into()).unwrap(),
        luggage_contracts::model(),
    )
    .unwrap();
    rusqlite::Connection::open(path)
        .unwrap()
        .execute_batch("CREATE TRIGGER clock_steps_back AFTER INSERT ON jobs
            BEGIN UPDATE jobs SET accepted_at_unix_ms=1000000-new.sequence WHERE sequence=new.sequence; END;")
        .unwrap();
    let submit = |id: &str, hash, text: &str| {
        let job = JobId::new(id.into()).unwrap();
        let receipt = store
            .submit(
                &RequestId::new(id.into()).unwrap(),
                &job,
                &[PreparedSource {
                    key: SourceKey::new("sample".into()).unwrap(),
                    hash: ContentHash::new([hash; 32]),
                    content: text.as_bytes().to_vec(),
                    kind: SourceType::Markdown,
                    head_len: 0,
                    index: 0,
                }],
            )
            .unwrap();
        (store.job_revisions(&job).unwrap()[0], receipt)
    };
    let complete = |revision: luggage_domain::RevisionId, text: &str| {
        store
            .finish_fixture(
                luggage_application::RevisionAttempt::first(revision),
                &[Memory {
                    text: text.into(),
                    heading: None,
                }],
            )
            .unwrap()
    };
    let search = |text: &str| {
        store
            .search(&SearchQuery::new(text.into()).unwrap(), deadline())
            .unwrap()
            .hits
    };
    let (first, original) = submit("first", 1, "needle first");
    assert_eq!(original.lexical(), LexicalState::Pending);
    assert!(search("needle").is_empty());
    complete(first, "needle first");
    assert_eq!(
        store.job(&original.job_id).unwrap().lexical(),
        LexicalState::Ready
    );
    let (second, _) = submit("second", 2, "needle second");
    let (third, _) = submit("third", 3, "needle third");
    assert_eq!(search("needle")[0].excerpt, "needle first");
    complete(third, "needle third");
    complete(second, "needle second");
    complete(third, "needle third");
    store
        .fail_revision(luggage_application::RevisionAttempt::first(third))
        .unwrap();
    let hits = search("needle needle --");
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0].excerpt, "needle third");
    let (reused, receipt) = submit("reactivate", 1, "needle first");
    assert_eq!(reused, first);
    assert_eq!(receipt.lexical(), LexicalState::Ready);
    assert_eq!(search("needle")[0].excerpt, "needle first");
}

#[test]
fn dense_and_sparse_matches_in_large_memories_return_verbatim_excerpts() {
    use std::{
        sync::mpsc,
        time::{Duration, Instant},
    };

    let dir = tempfile::tempdir().unwrap();
    let (store, _) = SqliteStore::open(
        &dir.path().join("vault"),
        VaultName::new("work".into()).unwrap(),
        luggage_contracts::model(),
    )
    .unwrap();
    let (_, revision) = submit_revision(&store, "large", 1);
    let dense = "y ".repeat(4 * 1024 * 1024);
    let sparse = format!("{} late needle tail", "🧳".repeat(2 * 1024 * 1024));
    store
        .finish_fixture(
            luggage_application::RevisionAttempt::first(revision),
            &[
                Memory {
                    text: dense.as_str().into(),
                    heading: None,
                },
                Memory {
                    text: sparse.as_str().into(),
                    heading: None,
                },
            ],
        )
        .unwrap();
    let (send, receive) = mpsc::channel();
    std::thread::spawn(move || {
        for term in ["y", "needle"] {
            let start = Instant::now();
            let result = store.search(&SearchQuery::new(term.into()).unwrap(), deadline());
            let _ = send.send((result, start.elapsed()));
        }
    });
    let size = luggage_domain::SearchHit::MAX_EXCERPT_BYTES;
    for expected in [
        &dense[..size],
        &sparse[sparse.ceil_char_boundary(sparse.len() - size)..],
    ] {
        let (result, elapsed) = receive
            .recv_timeout(Duration::from_secs(8))
            .expect("search in an 8 MiB memory exceeded 8 s");
        eprintln!("8 MiB lexical search: {elapsed:?}");
        let hits = result.unwrap().hits;
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].excerpt, expected);
    }
}

#[test]
fn excerpts_start_near_the_first_matching_phrase_not_the_first_query_term() {
    let dir = tempfile::tempdir().unwrap();
    let (store, _) = SqliteStore::open(
        &dir.path().join("vault"),
        VaultName::new("work".into()).unwrap(),
        luggage_contracts::model(),
    )
    .unwrap();
    let (_, revision) = submit_revision(&store, "phrases", 1);
    let text = format!(
        "{}\0early foo filler bar {} start foo {} bar late",
        "é".repeat(500),
        " ".repeat(3000),
        " ".repeat(3000),
    );
    store
        .finish_fixture(
            luggage_application::RevisionAttempt::first(revision),
            &[Memory {
                text: text.as_str().into(),
                heading: None,
            }],
        )
        .unwrap();
    for (query, expected, unexpected) in [
        ("late early", "early foo", "late"),
        ("foo-bar", "start foo", "early foo"),
    ] {
        let hits = store
            .search(&SearchQuery::new(query.into()).unwrap(), deadline())
            .unwrap()
            .hits;
        assert_eq!(hits.len(), 1, "{query}");
        let excerpt = &hits[0].excerpt;
        assert!(
            text.contains(excerpt) && excerpt.contains(expected),
            "{query}: {excerpt:?}"
        );
        assert!(!excerpt.contains(unexpected), "{query}: {excerpt:?}");
    }
}

#[test]
fn lexical_queries_treat_operators_as_text_and_bound_verbatim_excerpts() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("vault");
    let (store, _) = SqliteStore::open(
        &path,
        VaultName::new("work".into()).unwrap(),
        luggage_contracts::model(),
    )
    .unwrap();
    let job = JobId::new("lexical".into()).unwrap();
    store
        .submit(
            &RequestId::new("lexical".into()).unwrap(),
            &job,
            &[PreparedSource {
                key: SourceKey::new("sample".into()).unwrap(),
                hash: ContentHash::new([2; 32]),
                content: vec![],
                kind: SourceType::Markdown,
                head_len: 0,
                index: 0,
            }],
        )
        .unwrap();
    let revision = store.job_revisions(&job).unwrap()[0];
    let long = format!(
        "{}\0 {} Grüße heading\n\u{1b}",
        "é".repeat(12_000),
        "🧳".repeat(200)
    );
    let huge_match = format!("a{}", "\u{308}".repeat(2048));
    store
        .finish_fixture(
            luggage_application::RevisionAttempt::first(revision),
            &[
                Memory {
                    text: "foo bar NEAR col:x".into(),
                    heading: None,
                },
                Memory {
                    text: "foo OR bar".into(),
                    heading: Some("Operators".into()),
                },
                Memory {
                    text: long.as_str().into(),
                    heading: None,
                },
                Memory {
                    text: huge_match.as_str().into(),
                    heading: None,
                },
            ],
        )
        .unwrap();
    let search = |text: &str| {
        store
            .search(&SearchQuery::new(text.into()).unwrap(), deadline())
            .unwrap()
            .hits
    };
    for (query, positions) in [
        ("-- foo *", vec![0, 1]),
        ("foo OR \"bar", vec![1]),
        ("NEAR(", vec![0]),
        ("col:x", vec![0]),
        ("*", vec![]),
        ("--", vec![]),
        ("\"", vec![]),
    ] {
        let mut actual = search(query)
            .into_iter()
            .map(|hit| hit.position)
            .collect::<Vec<_>>();
        actual.sort_unstable();
        assert_eq!(actual, positions, "{query}");
    }
    let longest = format!("{} ", "x ".repeat(SearchQuery::MAX_BYTES / 2 - 1) + "x");
    assert_eq!(longest.len(), SearchQuery::MAX_BYTES);
    assert_eq!(search(&longest)[0].position, 0);
    for query in ["Grüße", "Gru\u{308}ße"] {
        let hits = search(query);
        assert_eq!(hits.len(), 1, "{query}");
        let excerpt = &hits[0].excerpt;
        assert!(excerpt.contains("Grüße"));
        assert!(excerpt.len() <= luggage_domain::SearchHit::MAX_EXCERPT_BYTES);
        assert!(long.contains(excerpt));
    }
    let hits = search("a");
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0].position, 3);
    assert!(huge_match.starts_with(&hits[0].excerpt));
    assert!(hits[0].excerpt.len() <= luggage_domain::SearchHit::MAX_EXCERPT_BYTES);
    rusqlite::Connection::open(path)
        .unwrap()
        .execute("DELETE FROM memories WHERE position=0", [])
        .unwrap();
    let error = store
        .search(&SearchQuery::new("NEAR".into()).unwrap(), deadline())
        .unwrap_err();
    assert_eq!(
        (error.operation, error.cause),
        ("search", "storage_corrupt")
    );
}

#[test]
fn pending_jobs_and_extraction_failures_preserve_terminal_readiness() {
    struct TestExtractor;
    impl MemoryExtractor for TestExtractor {
        fn extract<'a>(
            &self,
            original: &'a str,
            _: SourceType,
            _: &SourceKey,
        ) -> Box<dyn Iterator<Item = Memory<'a>> + 'a> {
            assert_ne!(original, "panic");
            Box::new(std::iter::once(Memory {
                text: original.into(),
                heading: None,
            }))
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("vault");
    let (store, _) = SqliteStore::open(
        &path,
        VaultName::new("work".into()).unwrap(),
        luggage_contracts::model(),
    )
    .unwrap();
    let (observer, _) = SqliteStore::open(
        &path,
        VaultName::new("work".into()).unwrap(),
        luggage_contracts::model(),
    )
    .unwrap();
    let started = std::cell::RefCell::new(Vec::new());
    struct ObserveStart<F>(F);
    impl<F: Fn(&JobId)> luggage_application::WorkflowStart for ObserveStart<F> {
        fn start_job(&self, job: &JobId) {
            (self.0)(job);
        }

        fn start_retries(&self, _: &JobId, _: Vec<luggage_application::RevisionAttempt>) {
            panic!("unexpected retry");
        }
    }
    let app = Ingestion::new(
        store,
        ObserveStart(|id: &JobId| {
            assert_eq!(observer.job(id).unwrap().lexical(), LexicalState::Pending);
            started.borrow_mut().push(id.clone());
        }),
    );
    let submit = |id: &str, data: &[(&str, &[u8])]| {
        app.submit(
            RequestId::new(id.into()).unwrap(),
            data.iter()
                .map(|(key, value)| (SourceKey::new((*key).into()).unwrap(), value.to_vec()))
                .collect(),
        )
        .unwrap()
    };
    let mixed = submit("z", &[("a", b"valid"), ("b", &[0xff]), ("c", b"panic")]);
    let other = submit("a", &[("other", b"distinct")]);
    assert_eq!(
        *started.borrow(),
        [mixed.job_id.clone(), other.job_id.clone()]
    );
    assert_eq!(
        observer.unfinished_jobs(0, 128).unwrap().jobs,
        [mixed.job_id.clone(), other.job_id.clone()]
    );
    let revisions = observer.job_revisions(&mixed.job_id).unwrap();
    let extraction = Extraction::new(&observer, TestExtractor);
    for (revision, cause) in [
        (revisions[1], "invalid_original_utf8"),
        (revisions[2], "extractor_panicked"),
    ] {
        let error = extraction
            .run(luggage_application::RevisionAttempt::first(revision))
            .unwrap_err();
        assert_eq!(
            (error.cause, error.retryability),
            (cause, luggage_domain::Retryability::Permanent)
        );
        observer
            .fail_revision(luggage_application::RevisionAttempt::first(revision))
            .unwrap();
        extraction
            .run(luggage_application::RevisionAttempt::first(revision))
            .unwrap();
    }
    assert_eq!(
        observer.job(&mixed.job_id).unwrap().lexical(),
        LexicalState::Pending
    );
    extraction
        .run(luggage_application::RevisionAttempt::first(revisions[0]))
        .unwrap();
    let replay = submit("z", &[("a", b"valid"), ("b", &[0xff]), ("c", b"panic")]);
    assert_eq!(replay.lexical(), LexicalState::Failed);
    assert_eq!(
        replay.sources.iter().map(|s| s.lexical).collect::<Vec<_>>(),
        [
            LexicalState::Ready,
            LexicalState::Failed,
            LexicalState::Failed
        ]
    );
    assert_eq!(observer.job_revisions(&mixed.job_id).unwrap(), revisions);
    assert_eq!(
        observer.unfinished_jobs(0, 128).unwrap().jobs,
        [mixed.job_id, other.job_id]
    );
    assert_eq!(started.borrow().len(), 2);
}

#[test]
fn extraction_batches_before_advancing_to_another_section() {
    struct PanicAfterBatch;
    impl MemoryExtractor for PanicAfterBatch {
        fn extract<'a>(
            &self,
            original: &'a str,
            _: SourceType,
            _: &SourceKey,
        ) -> Box<dyn Iterator<Item = Memory<'a>> + 'a> {
            Box::new(
                std::iter::repeat_with(move || Memory {
                    text: original.into(),
                    heading: None,
                })
                .take(1000)
                .chain(std::iter::once_with(|| panic!("after first batch"))),
            )
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let (store, _) = SqliteStore::open(
        &dir.path().join("vault"),
        VaultName::new("work".into()).unwrap(),
        luggage_contracts::model(),
    )
    .unwrap();
    let (job, id) = submit_revision(&store, "batched", 1);
    let attempt = luggage_application::RevisionAttempt::first(id);
    let error = Extraction::new(&store, PanicAfterBatch)
        .run(attempt)
        .unwrap_err();
    assert_eq!(error.cause, "extractor_panicked");
    assert_eq!(
        store
            .pending_original(attempt)
            .unwrap()
            .unwrap()
            .stored_memories,
        1000
    );
    assert_eq!(store.job(&job).unwrap().lexical(), LexicalState::Pending);
    store.fail_revision(attempt).unwrap();
    let (_, attempts) = store.retry_failed(&job).unwrap();
    assert_eq!(
        store
            .pending_original(attempts[0])
            .unwrap()
            .unwrap()
            .stored_memories,
        0
    );
}

#[test]
fn extraction_counts_heading_bytes_and_writes_oversized_memories_alone() {
    struct TwoMemories(usize, usize);
    impl MemoryExtractor for TwoMemories {
        fn extract<'a>(
            &self,
            _: &'a str,
            _: SourceType,
            _: &SourceKey,
        ) -> Box<dyn Iterator<Item = Memory<'a>> + 'a> {
            Box::new(
                [
                    Memory {
                        text: "x".repeat(self.0).into(),
                        heading: Some("ä".repeat(self.1)),
                    },
                    Memory {
                        text: "second".into(),
                        heading: None,
                    },
                ]
                .into_iter(),
            )
        }
    }
    for (body, heading) in [(500_000, 274_286), (1_048_577, 0)] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("vault");
        let (store, _) = SqliteStore::open(
            &path,
            VaultName::new("work".into()).unwrap(),
            luggage_contracts::model(),
        )
        .unwrap();
        let (_, revision) = submit_revision(&store, "limited", 1);
        let attempt = luggage_application::RevisionAttempt::first(revision);
        let db = rusqlite::Connection::open(path).unwrap();
        db.execute_batch(
            "CREATE TRIGGER reject_second BEFORE INSERT ON memories WHEN NEW.position=1
             BEGIN SELECT RAISE(ABORT, 'second memory refused'); END;",
        )
        .unwrap();
        assert_eq!(
            Extraction::new(&store, TwoMemories(body, heading))
                .run(attempt)
                .unwrap_err()
                .cause,
            "storage_constraint"
        );
        assert_eq!(
            store
                .pending_original(attempt)
                .unwrap()
                .unwrap()
                .stored_memories,
            1
        );
    }
}

#[test]
fn interrupted_failure_cleanup_leaves_a_hidden_gapless_prefix() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("vault");
    let (store, _) = SqliteStore::open(
        &path,
        VaultName::new("work".into()).unwrap(),
        luggage_contracts::model(),
    )
    .unwrap();
    let (job, id) = submit_revision(&store, "cleanup", 1);
    let attempt = luggage_application::RevisionAttempt::first(id);
    let memory = || Memory {
        text: "needle".into(),
        heading: None,
    };
    let batch = std::iter::repeat_with(memory)
        .take(1000)
        .collect::<Vec<_>>();
    store.append_memories(attempt, 0, &batch, false).unwrap();
    store
        .append_memories(attempt, 1000, &[memory()], false)
        .unwrap();
    let db = rusqlite::Connection::open(path).unwrap();
    db.execute_batch(
        "CREATE TRIGGER reject_cleanup BEFORE DELETE ON memories WHEN OLD.position=0
         BEGIN SELECT RAISE(ABORT, 'interrupted cleanup'); END;",
    )
    .unwrap();
    assert!(store.fail_revision(attempt).is_err());
    assert_eq!(
        store
            .pending_original(attempt)
            .unwrap()
            .unwrap()
            .stored_memories,
        1
    );
    assert_eq!(store.job(&job).unwrap().lexical(), LexicalState::Pending);
    db.execute_batch("DROP TRIGGER reject_cleanup").unwrap();
    store.fail_revision(attempt).unwrap();
    assert_eq!(store.job(&job).unwrap().lexical(), LexicalState::Failed);
    assert!(
        store
            .search(&SearchQuery::new("needle".into()).unwrap(), deadline())
            .unwrap()
            .hits
            .is_empty()
    );
    db.execute_batch("INSERT INTO memory_fts(memory_fts,rank) VALUES('integrity-check',1)")
        .unwrap();
    let (_, attempts) = store.retry_failed(&job).unwrap();
    store
        .append_memories(attempts[0], 0, &[memory()], true)
        .unwrap();
    assert_eq!(
        store
            .search(&SearchQuery::new("needle".into()).unwrap(), deadline())
            .unwrap()
            .hits
            .len(),
        1
    );
}

#[test]
fn cleanup_commits_one_byte_limited_suffix_before_interruption() {
    for (body, heading) in [(0, 300_000), (1_048_577, 0)] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("vault");
        let (store, _) = SqliteStore::open(
            &path,
            VaultName::new("work".into()).unwrap(),
            luggage_contracts::model(),
        )
        .unwrap();
        let (job, id) = submit_revision(&store, "cleanup-bytes", 1);
        let attempt = luggage_application::RevisionAttempt::first(id);
        let prefix = [
            Memory {
                text: "first".into(),
                heading: None,
            },
            Memory {
                text: "x".repeat(500_000).into(),
                heading: None,
            },
        ];
        let last = [Memory {
            text: ("y".repeat(body) + " final").into(),
            heading: Some("ä".repeat(heading)),
        }];
        store.append_memories(attempt, 0, &prefix, false).unwrap();
        store.append_memories(attempt, 2, &last, false).unwrap();
        let db = rusqlite::Connection::open(path).unwrap();
        db.execute_batch(
            "CREATE TRIGGER reject_cleanup BEFORE DELETE ON memories WHEN OLD.position=1
             BEGIN SELECT RAISE(ABORT, 'interrupted cleanup'); END;",
        )
        .unwrap();
        assert!(store.fail_revision(attempt).is_err());
        assert_eq!(store.job(&job).unwrap().lexical(), LexicalState::Pending);
        let stored = db
            .prepare("SELECT position, length(body) FROM memories ORDER BY position")
            .unwrap()
            .query_map([], |row| {
                Ok((row.get::<_, usize>(0)?, row.get::<_, usize>(1)?))
            })
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        assert_eq!(
            stored,
            [(0, 5), (1, 500_000)],
            "body={body}, heading={heading}"
        );
        db.execute_batch("INSERT INTO memory_fts(memory_fts,rank) VALUES('integrity-check',1)")
            .unwrap();
    }
}

#[test]
fn overlapping_append_keeps_committed_rows_and_inserts_only_the_suffix() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("vault");
    let (store, _) = SqliteStore::open(
        &path,
        VaultName::new("work".into()).unwrap(),
        luggage_contracts::model(),
    )
    .unwrap();
    let (_, id) = submit_revision(&store, "overlap", 1);
    let attempt = luggage_application::RevisionAttempt::first(id);
    let memory = |text: &'static str| Memory {
        text: text.into(),
        heading: None,
    };
    store
        .append_memories(attempt, 0, &[memory("first"), memory("second")], false)
        .unwrap();
    let db = rusqlite::Connection::open(path).unwrap();
    let rows = || {
        db.prepare("SELECT position, id, body FROM memories ORDER BY position")
            .unwrap()
            .query_map([], |row| {
                Ok((
                    row.get::<_, usize>(0)?,
                    row.get::<_, i64>(1)?,
                    row.get::<_, String>(2)?,
                ))
            })
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap()
    };
    let committed = rows();
    assert!(
        store
            .append_memories(
                attempt,
                1,
                &[memory("not overwritten"), memory("third")],
                true
            )
            .unwrap()
    );
    let published = rows();
    assert_eq!(published.len(), 3);
    assert_eq!(&published[..2], &committed);
    assert_eq!((published[2].0, published[2].2.as_str()), (2, "third"));
}

#[test]
fn full_batch_stops_on_stale_append_or_publishes_with_an_empty_final_append() {
    struct FullBatch<'a> {
        finish: Option<(&'a SqliteStore, luggage_application::RevisionAttempt)>,
    }
    impl MemoryExtractor for FullBatch<'_> {
        fn extract<'a>(
            &self,
            _: &'a str,
            _: SourceType,
            _: &SourceKey,
        ) -> Box<dyn Iterator<Item = Memory<'a>> + 'a> {
            // Complete the attempt in another run after this run has read the pending original.
            if let Some((store, attempt)) = self.finish {
                let batch = (0..1000)
                    .map(|_| Memory {
                        text: "needle".into(),
                        heading: None,
                    })
                    .collect::<Vec<_>>();
                assert!(store.append_memories(attempt, 0, &batch, false).unwrap());
                assert!(store.append_memories(attempt, 1000, &[], true).unwrap());
            }
            Box::new(
                (0..1000)
                    .map(|_| Memory {
                        text: "needle".into(),
                        heading: None,
                    })
                    .chain(
                        self.finish
                            .is_some()
                            .then_some(())
                            .into_iter()
                            .map(|_| panic!("pulled again after a declined append")),
                    ),
            )
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("vault");
    let (store, _) = SqliteStore::open(
        &path,
        VaultName::new("work".into()).unwrap(),
        luggage_contracts::model(),
    )
    .unwrap();
    let (stale, id) = submit_revision(&store, "stale", 1);
    let attempt = luggage_application::RevisionAttempt::first(id);
    Extraction::new(
        &store,
        FullBatch {
            finish: Some((&store, attempt)),
        },
    )
    .run(attempt)
    .unwrap();
    assert_eq!(store.job(&stale).unwrap().lexical(), LexicalState::Ready);

    let (exact, id) = submit_revision(&store, "exact", 2);
    let attempt = luggage_application::RevisionAttempt::first(id);
    let db = rusqlite::Connection::open(path).unwrap();
    db.execute_batch(
        "CREATE TRIGGER reject_publication BEFORE UPDATE OF lexical ON revisions
         BEGIN SELECT RAISE(ABORT, 'publication interrupted'); END;",
    )
    .unwrap();
    let extraction = Extraction::new(&store, FullBatch { finish: None });
    assert_eq!(
        extraction.run(attempt).unwrap_err().cause,
        "storage_constraint"
    );
    assert_eq!(
        store
            .pending_original(attempt)
            .unwrap()
            .unwrap()
            .stored_memories,
        1000
    );
    assert_eq!(store.job(&exact).unwrap().lexical(), LexicalState::Pending);
    db.execute_batch("DROP TRIGGER reject_publication").unwrap();
    extraction.run(attempt).unwrap();
    assert_eq!(store.job(&exact).unwrap().lexical(), LexicalState::Ready);
}

#[test]
fn partial_or_replaced_markdown_is_invisible_without_masking_corruption() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("vault");
    let (store, _) = SqliteStore::open(
        &path,
        VaultName::new("work".into()).unwrap(),
        luggage_contracts::model(),
    )
    .unwrap();
    let (_, first) = submit_revision(&store, "first", 1);
    let first = luggage_application::RevisionAttempt::first(first);
    let old = [Memory {
        text: "needle old".into(),
        heading: None,
    }];
    let new = [Memory {
        text: "needle new".into(),
        heading: None,
    }];
    let search = || store.search(&SearchQuery::new("needle".into()).unwrap(), deadline());
    store.append_memories(first, 0, &old, false).unwrap();
    assert!(search().unwrap().hits.is_empty());
    store.append_memories(first, 1, &[], true).unwrap();
    let (_, second) = submit_revision(&store, "second", 2);
    let second = luggage_application::RevisionAttempt::first(second);
    store.append_memories(second, 0, &new, false).unwrap();
    assert_eq!(search().unwrap().hits[0].excerpt, "needle old");

    let db = rusqlite::Connection::open(path).unwrap();
    db.execute(
        "UPDATE revisions SET lexical='failed', semantic='failed' WHERE id=?1",
        [second.id.get()],
    )
    .unwrap();
    assert_eq!(search().unwrap_err().cause, "storage_corrupt");
    db.execute(
        "UPDATE revisions SET lexical='pending', semantic='pending' WHERE id=?1",
        [second.id.get()],
    )
    .unwrap();
    db.execute(
        "UPDATE sources SET active_revision_id=?1",
        [second.id.get()],
    )
    .unwrap();
    assert_eq!(search().unwrap_err().cause, "storage_corrupt");
    db.execute("UPDATE sources SET active_revision_id=NULL", [])
        .unwrap();
    assert_eq!(search().unwrap_err().cause, "storage_corrupt");
}

#[test]
fn damaged_pending_replacement_cannot_displace_the_active_revision() {
    struct ThreeMemories;
    impl MemoryExtractor for ThreeMemories {
        fn extract<'a>(
            &self,
            _: &'a str,
            _: SourceType,
            _: &SourceKey,
        ) -> Box<dyn Iterator<Item = Memory<'a>> + 'a> {
            Box::new((0..3).map(|_| Memory {
                text: "needle new".into(),
                heading: None,
            }))
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("vault");
    let (store, _) = SqliteStore::open(
        &path,
        VaultName::new("work".into()).unwrap(),
        luggage_contracts::model(),
    )
    .unwrap();
    let (_, old) = submit_revision(&store, "old", 1);
    let old = luggage_application::RevisionAttempt::first(old);
    store
        .append_memories(
            old,
            0,
            &[Memory {
                text: "needle old".into(),
                heading: None,
            }],
            true,
        )
        .unwrap();
    let (job, new) = submit_revision(&store, "replacement", 2);
    let new = luggage_application::RevisionAttempt::first(new);
    let memories = ThreeMemories
        .extract(
            "",
            SourceType::Markdown,
            &SourceKey::new("sample".into()).unwrap(),
        )
        .collect::<Vec<_>>();
    store.append_memories(new, 0, &memories, false).unwrap();
    let db = rusqlite::Connection::open(path).unwrap();
    db.execute(
        "INSERT INTO memory_fts(memory_fts, rowid, body)
         SELECT 'delete', id, body FROM memories WHERE revision_id=?1 AND position=1",
        [new.id.get()],
    )
    .unwrap();
    db.execute(
        "DELETE FROM memories WHERE revision_id=?1 AND position=1",
        [new.id.get()],
    )
    .unwrap();

    let result = Extraction::new(&store, ThreeMemories).run(new);
    assert_eq!(store.job(&job).unwrap().lexical(), LexicalState::Pending);
    let hits = store
        .search(&SearchQuery::new("needle".into()).unwrap(), deadline())
        .unwrap()
        .hits;
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0].excerpt, "needle old");
    assert_eq!(result.unwrap_err().cause, "storage_corrupt");
}

#[test]
fn refuses_a_stored_prefix_longer_than_the_extracted_original() {
    struct Empty;
    impl MemoryExtractor for Empty {
        fn extract<'a>(
            &self,
            _: &'a str,
            _: SourceType,
            _: &SourceKey,
        ) -> Box<dyn Iterator<Item = Memory<'a>> + 'a> {
            Box::new(std::iter::empty())
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let (store, _) = SqliteStore::open(
        &dir.path().join("vault"),
        VaultName::new("work".into()).unwrap(),
        luggage_contracts::model(),
    )
    .unwrap();
    let (job, id) = submit_revision(&store, "short-original", 1);
    let attempt = luggage_application::RevisionAttempt::first(id);
    let memory = [Memory {
        text: "needle".into(),
        heading: None,
    }];
    store.append_memories(attempt, 0, &memory, false).unwrap();
    let error = Extraction::new(&store, Empty).run(attempt).unwrap_err();
    assert_eq!(error.cause, "storage_corrupt");
    assert_eq!(store.job(&job).unwrap().lexical(), LexicalState::Pending);
}

#[test]
fn hit_headings_are_cut_at_a_character_boundary_but_stored_whole() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("vault");
    let (store, _) = SqliteStore::open(
        &path,
        VaultName::new("work".into()).unwrap(),
        luggage_contracts::model(),
    )
    .unwrap();
    let job = JobId::new("long".into()).unwrap();
    store
        .submit(
            &RequestId::new("long".into()).unwrap(),
            &job,
            &[PreparedSource {
                key: SourceKey::new("note".into()).unwrap(),
                hash: ContentHash::new([1; 32]),
                content: b"needle".to_vec(),
                kind: SourceType::Markdown,
                head_len: 0,
                index: 0,
            }],
        )
        .unwrap();
    let heading = format!("x{}", "é".repeat(300));
    store
        .finish_fixture(
            luggage_application::RevisionAttempt::first(store.job_revisions(&job).unwrap()[0]),
            &[Memory {
                text: "needle".into(),
                heading: Some(heading.clone()),
            }],
        )
        .unwrap();
    let found = store
        .search(&SearchQuery::new("needle".into()).unwrap(), deadline())
        .unwrap();
    assert_eq!(found.hits[0].heading, Some(format!("x{}", "é".repeat(255))));
    let stored: String = rusqlite::Connection::open(&path)
        .unwrap()
        .query_row("SELECT heading FROM memories", [], |row| row.get(0))
        .unwrap();
    assert_eq!(stored, heading);
}
