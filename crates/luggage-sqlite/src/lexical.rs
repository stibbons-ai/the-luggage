use luggage_application::{
    ExtractionStore, MAX_EXTRACTION_BYTES, MAX_EXTRACTION_MEMORIES, OriginalPart, RevisionAttempt,
    StoreError, StoreFailure, UnfinishedJobs,
};
use luggage_domain::{
    JobId, LexicalState, Memory, RevisionId, SemanticState, SourceKey, SourceType,
};
use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior, params};

use crate::{SqliteStore, failure};

mod first_match;

pub(super) const REFRESH_ACTIVE: &str = "UPDATE sources SET active_revision_id = CASE type
    WHEN 'session' THEN (
        SELECT max(r.id) FROM revisions r WHERE r.source_id=?1 AND r.id<=coalesce((
            SELECT min(id)-1 FROM revisions WHERE source_id=?1 AND lexical<>'ready'
        ), 9223372036854775807)
    )
    ELSE (
        SELECT r.id FROM job_revisions jr
        JOIN revisions r ON r.id=jr.revision_id AND r.source_id=jr.source_id
        JOIN jobs j ON j.id=jr.job_id
        WHERE jr.source_id=?1 AND r.lexical='ready' ORDER BY j.sequence DESC LIMIT 1
    )
END WHERE id=?1";

fn extraction_error(error: rusqlite::Error) -> StoreError {
    failure(error, StoreError::extract)
}

fn corrupt_extraction() -> StoreError {
    StoreError::extract(StoreFailure::Corrupt)
}

const UNFINISHED_JOBS: &str =
    "SELECT j.sequence, j.id FROM revisions r INDEXED BY pending_revisions
    CROSS JOIN job_revisions jr INDEXED BY job_revisions_source_revision
        ON jr.source_id=r.source_id AND jr.revision_id=r.id
    CROSS JOIN jobs j ON j.id=jr.job_id
    WHERE (r.lexical='pending' OR (r.lexical='ready' AND r.semantic='pending')) AND j.sequence>?1
    ORDER BY j.sequence LIMIT ?2";

#[cfg(test)]
#[test]
fn reconciliation_plan_starts_with_pending_revisions_and_seeks_membership_and_job() {
    let dir = tempfile::tempdir().unwrap();
    let (store, _) = SqliteStore::open(
        &dir.path().join("vault"),
        luggage_domain::VaultName::new("work".into()).unwrap(),
        luggage_contracts::model(),
    )
    .unwrap();
    let db = store.extraction.lock().unwrap();
    let details = db
        .prepare(&format!("EXPLAIN QUERY PLAN {UNFINISHED_JOBS}"))
        .unwrap()
        .query_map([0, 128], |row| row.get::<_, String>(3))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    let revision_scans: Vec<_> = details
        .iter()
        .filter(|detail| detail.starts_with("SCAN r "))
        .collect();
    assert!(
        revision_scans.len() == 1 && revision_scans[0].contains("pending_revisions"),
        "{details:?}"
    );
    assert!(
        details.iter().any(|detail| detail.starts_with("SEARCH jr ")
            && detail.contains("job_revisions_source_revision")),
        "{details:?}"
    );
    assert!(
        details.iter().any(|detail| detail.starts_with("SEARCH j ")),
        "{details:?}"
    );
    assert!(
        !details
            .iter()
            .any(|detail| detail.starts_with("SCAN j ") || detail.starts_with("SCAN jr ")),
        "{details:?}"
    );
}

#[cfg(test)]
#[test]
fn extraction_batch_finishes_while_an_interactive_turn_remains_registered() {
    use std::{sync::mpsc, thread, time::Duration};

    use luggage_application::{IngestionStore, PreparedSource};
    use luggage_domain::{ContentHash, RequestId, VaultName};

    let dir = tempfile::tempdir().unwrap();
    let (store, _) = SqliteStore::open(
        &dir.path().join("vault"),
        VaultName::new("work".into()).unwrap(),
        luggage_contracts::model(),
    )
    .unwrap();
    let job = JobId::new("background".into()).unwrap();
    store
        .submit(
            &RequestId::new("background".into()).unwrap(),
            &job,
            &[PreparedSource {
                key: SourceKey::new("background".into()).unwrap(),
                hash: ContentHash::new([1; 32]),
                content: b"needle".to_vec(),
                kind: SourceType::Markdown,
                head_len: 0,
                index: 0,
            }],
        )
        .unwrap();
    let attempt = RevisionAttempt::first(store.job_revisions(&job).unwrap()[0]);
    let persistent = store.write_turns.interactive();
    thread::scope(|scope| {
        let (completed, complete) = mpsc::channel();
        let store = &store;
        scope.spawn(move || {
            let _ = completed.send(store.append_memories(attempt, 0, &[], true));
        });
        let progress = complete.recv_timeout(Duration::from_secs(3));
        drop(persistent);
        assert!(progress.unwrap().unwrap());
        assert_eq!(store.job(&job).unwrap().lexical(), LexicalState::Ready);
    });
}

#[cfg(test)]
#[test]
fn failure_cleanup_yields_before_each_batch() {
    use std::{
        collections::BTreeSet,
        sync::{Arc, Mutex},
        time::Duration,
    };

    use luggage_application::{IngestionStore, PreparedSource, Turns};
    use luggage_domain::{ContentHash, RequestId, VaultName};

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("vault");
    let (mut store, _) = SqliteStore::open(
        &path,
        VaultName::new("work".into()).unwrap(),
        luggage_contracts::model(),
    )
    .unwrap();
    let job = JobId::new("cleanup".into()).unwrap();
    store
        .submit(
            &RequestId::new("cleanup".into()).unwrap(),
            &job,
            &[PreparedSource {
                key: SourceKey::new("cleanup".into()).unwrap(),
                hash: ContentHash::new([1; 32]),
                content: b"needle".to_vec(),
                kind: SourceType::Markdown,
                head_len: 0,
                index: 0,
            }],
        )
        .unwrap();
    let attempt = RevisionAttempt::first(store.job_revisions(&job).unwrap()[0]);
    let body = "x".repeat(600_000);
    let memory = [Memory {
        text: body.as_str().into(),
        heading: None,
    }];
    for position in 0..2 {
        assert!(
            store
                .append_memories(attempt, position, &memory, false)
                .unwrap()
        );
    }

    let counts = Arc::new(Mutex::new(BTreeSet::new()));
    let seen = counts.clone();
    store.write_turns = Turns::new(Duration::from_millis(1)).with_wait_observer(move || {
        let count = Connection::open(&path)
            .unwrap()
            .query_row("SELECT count(*) FROM memories", [], |row| {
                row.get::<_, i64>(0)
            })
            .unwrap();
        seen.lock().unwrap().insert(count);
    });
    let interactive = store.write_turns.interactive();
    store.fail_revision(attempt).unwrap();
    drop(interactive);
    assert_eq!(*counts.lock().unwrap(), BTreeSet::from([1, 2]));
    assert_eq!(store.job(&job).unwrap().lexical(), LexicalState::Failed);
}

#[cfg(test)]
#[test]
fn registered_submission_and_retry_go_before_background_writes() {
    use std::{sync::mpsc, thread, time::Duration};

    use luggage_application::{IngestionStore, PreparedSource, SemanticStore, Turns};
    use luggage_domain::{ContentHash, RequestId, VaultName};

    const WATCHDOG: Duration = Duration::from_secs(10);

    let dir = tempfile::tempdir().unwrap();
    let (mut store, _) = SqliteStore::open(
        &dir.path().join("vault"),
        VaultName::new("work".into()).unwrap(),
        luggage_contracts::model(),
    )
    .unwrap();
    let submit = |store: &SqliteStore, name: &str| {
        let job = JobId::new(name.into()).unwrap();
        store
            .submit(
                &RequestId::new(name.into()).unwrap(),
                &job,
                &[PreparedSource {
                    key: SourceKey::new(name.into()).unwrap(),
                    hash: ContentHash::new([1; 32]),
                    content: b"needle".to_vec(),
                    kind: SourceType::Markdown,
                    head_len: 0,
                    index: 0,
                }],
            )
            .unwrap();
        (
            job.clone(),
            RevisionAttempt::first(store.job_revisions(&job).unwrap()[0]),
        )
    };
    let memory = [Memory {
        text: "needle".into(),
        heading: None,
    }];
    for retry in [false, true] {
        for background in ["append", "cleanup", "semantic"] {
            let (job, attempt) = submit(&store, &format!("{retry}-{background}-fixture"));
            store
                .append_memories(attempt, 0, &memory, background == "semantic")
                .unwrap();
            let (failed, failed_attempt) = submit(&store, &format!("{retry}-{background}-failed"));
            store.fail_revision(failed_attempt).unwrap();
            let client = format!("{retry}-{background}-submit");

            let not_committed = if retry {
                format!(
                    "NOT EXISTS(SELECT 1 FROM revisions WHERE id={} AND retries=1)",
                    failed_attempt.id.get()
                )
            } else {
                format!("NOT EXISTS(SELECT 1 FROM jobs WHERE id='{client}')")
            };
            store
                .write
                .lock()
                .unwrap()
                .execute_batch(&format!(
                    "CREATE TEMP TRIGGER check_interactive_order BEFORE UPDATE ON revisions
                 WHEN OLD.id={} AND {not_committed}
                 BEGIN SELECT RAISE(ABORT, 'background wrote before interactive commit'); END;",
                    attempt.id.get(),
                ))
                .unwrap();
            let (permit, release) = mpsc::channel();
            let observed = permit.clone();
            store.write_turns = Turns::new(Duration::from_secs(60)).with_wait_observer(move || {
                let _ = observed.send(true);
            });
            thread::scope(|scope| {
                let store = &store;
                let (registered, registration) = mpsc::channel();
                let client = scope.spawn(move || {
                    crate::BEFORE_INTERACTIVE_WRITE.with(|hook| {
                        hook.set(Some(Box::new(move || {
                            registered.send(()).unwrap();
                            assert_eq!(
                                release.recv_timeout(WATCHDOG),
                                Ok(true),
                                "gate did not release client"
                            );
                        })));
                    });
                    if retry {
                        assert_eq!(store.retry_failed(&failed).unwrap().1.len(), 1);
                    } else {
                        submit(store, &client);
                    }
                });
                registration.recv_timeout(WATCHDOG).unwrap();
                let writer = scope.spawn(move || match background {
                    "append" => assert!(
                        store
                            .append_memories(attempt, 1, &[], true)
                            .expect("append must follow the interactive commit")
                    ),
                    "cleanup" => store
                        .fail_revision(attempt)
                        .expect("cleanup must follow the interactive commit"),
                    "semantic" => store
                        .mark_semantic_ready(attempt)
                        .expect("semantic write must follow the interactive commit"),
                    _ => unreachable!(),
                });
                let result = writer.join();
                // Unpark a client whose background writer failed before observing it.
                let _ = permit.send(false);
                result.unwrap();
                client.join().unwrap();
            });
            store
                .write
                .lock()
                .unwrap()
                .execute_batch("DROP TRIGGER check_interactive_order")
                .unwrap();
            let receipt = store.job(&job).unwrap();
            match background {
                "append" => assert_eq!(receipt.lexical(), LexicalState::Ready),
                "cleanup" => assert_eq!(receipt.lexical(), LexicalState::Failed),
                "semantic" => assert_eq!(receipt.semantic(), SemanticState::Ready),
                _ => unreachable!(),
            }
        }
    }
}

impl ExtractionStore for SqliteStore {
    fn unfinished_jobs(&self, after: i64, limit: usize) -> Result<UnfinishedJobs, StoreError> {
        let db = self
            .extraction
            .lock()
            .map_err(|_| StoreError::extract(StoreFailure::Other))?;
        let mut stmt = db
            .prepare_cached(UNFINISHED_JOBS)
            .map_err(extraction_error)?;
        let mut rows = stmt
            .query(params![after, limit])
            .map_err(extraction_error)?;
        let mut jobs = Vec::new();
        let mut last = None;
        let mut count = 0;
        while let Some(row) = rows.next().map_err(extraction_error)? {
            count += 1;
            let sequence = row.get(0).map_err(extraction_error)?;
            if last != Some(sequence) {
                jobs.push(
                    JobId::new(row.get(1).map_err(extraction_error)?)
                        .ok_or_else(corrupt_extraction)?,
                );
                last = Some(sequence);
            }
        }
        Ok(UnfinishedJobs {
            jobs,
            next_after: last.filter(|_| count == limit),
        })
    }

    fn job_revisions(&self, job_id: &JobId) -> Result<Vec<RevisionId>, StoreError> {
        let db = self
            .extraction
            .lock()
            .map_err(|_| StoreError::extract(StoreFailure::Other))?;
        let mut stmt = db
            .prepare(
                "SELECT r.id FROM jobs j JOIN job_revisions jr ON jr.job_id=j.id
            LEFT JOIN revisions r ON r.id=jr.revision_id AND r.source_id=jr.source_id
            WHERE j.id=?1 ORDER BY jr.source_id",
            )
            .map_err(extraction_error)?;
        let mut rows = stmt.query([job_id.as_str()]).map_err(extraction_error)?;
        let mut ids = Vec::new();
        while let Some(row) = rows.next().map_err(extraction_error)? {
            ids.push(
                RevisionId::new(row.get(0).map_err(|_| corrupt_extraction())?)
                    .ok_or_else(corrupt_extraction)?,
            );
        }
        if ids.is_empty() {
            return Err(corrupt_extraction());
        }
        Ok(ids)
    }

    fn revision_job(&self, revision: RevisionId) -> Result<Option<JobId>, StoreError> {
        self.extraction
            .lock()
            .map_err(|_| StoreError::extract(StoreFailure::Other))?
            .query_row(
                "SELECT j.id FROM revisions r
                 JOIN job_revisions jr ON jr.source_id=r.source_id AND jr.revision_id=r.id
                 JOIN jobs j ON j.id=jr.job_id
                 WHERE r.id=?1 ORDER BY j.sequence LIMIT 1",
                [revision.get()],
                |row| row.get::<_, String>(0),
            )
            .optional()
            .map_err(extraction_error)?
            .map(|job| JobId::new(job).ok_or_else(corrupt_extraction))
            .transpose()
    }

    fn revision_is_pending(&self, revision: RevisionId) -> Result<bool, StoreError> {
        let db = self
            .extraction
            .lock()
            .map_err(|_| StoreError::extract(StoreFailure::Other))?;
        let state: String = db
            .query_row(
                "SELECT lexical FROM revisions WHERE id=?1",
                [revision.get()],
                |row| row.get(0),
            )
            .optional()
            .map_err(extraction_error)?
            .ok_or_else(corrupt_extraction)?;
        Ok(LexicalState::parse(&state).ok_or_else(corrupt_extraction)? == LexicalState::Pending)
    }

    fn revision_retries(&self, revision: RevisionId) -> Result<u64, StoreError> {
        let retries: i64 = self
            .extraction
            .lock()
            .map_err(|_| StoreError::extract(StoreFailure::Other))?
            .query_row(
                "SELECT retries FROM revisions WHERE id=?1",
                [revision.get()],
                |row| row.get(0),
            )
            .optional()
            .map_err(extraction_error)?
            .ok_or_else(corrupt_extraction)?;
        u64::try_from(retries).map_err(|_| corrupt_extraction())
    }

    fn pending_original(
        &self,
        attempt: RevisionAttempt,
    ) -> Result<Option<OriginalPart>, StoreError> {
        let db = self
            .extraction
            .lock()
            .map_err(|_| StoreError::extract(StoreFailure::Other))?;
        db.query_row(
            "SELECT r.lexical, r.retries=?2,
                   CASE WHEN r.lexical='pending' AND r.retries=?2 THEN o.original END,
                   s.type, s.key,
                   CASE WHEN r.lexical='pending' AND r.retries=?2 THEN (
                       SELECT CASE WHEN count(*) = coalesce(max(position) + 1, 0) THEN count(*) END
                       FROM memories WHERE revision_id=r.id
                   ) END
            FROM revisions r JOIN originals o ON o.revision_id=r.id
            JOIN sources s ON s.id=r.source_id WHERE r.id=?1",
            params![attempt.id.get(), attempt.retries],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, bool>(1)?,
                    row.get::<_, Option<Vec<u8>>>(2)?,
                    row.get::<_, String>(3)?,
                    row.get::<_, String>(4)?,
                    row.get::<_, Option<usize>>(5)?,
                ))
            },
        )
        .optional()
        .map_err(extraction_error)?
        .and_then(|(state, same_attempt, bytes, kind, key, stored_memories)| {
            match (LexicalState::parse(&state)?, same_attempt, bytes) {
                (LexicalState::Pending, true, Some(body)) => Some(Some(OriginalPart {
                    key: SourceKey::new(key)?,
                    kind: SourceType::parse(&kind)?,
                    body,
                    stored_memories: stored_memories?,
                })),
                (LexicalState::Ready | LexicalState::Failed, _, None) | (_, false, None) => {
                    Some(None)
                }
                _ => None,
            }
        })
        .ok_or_else(corrupt_extraction)
    }

    fn append_memories(
        &self,
        attempt: RevisionAttempt,
        first: usize,
        memories: &[Memory<'_>],
        last: bool,
    ) -> Result<bool, StoreError> {
        self.write_turns.background();
        let mut db = self
            .write
            .lock()
            .map_err(|_| StoreError::extract(StoreFailure::Other))?;
        let tx = db
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(extraction_error)?;
        let Some((source, stored)) = pending_prefix(&tx, attempt)? else {
            return Ok(false);
        };
        let end = first
            .checked_add(memories.len())
            .ok_or_else(corrupt_extraction)?;
        if first > stored || (last && end < stored) {
            return Err(corrupt_extraction());
        }
        if end > stored {
            let mut stmt = tx.prepare_cached(
                "INSERT INTO memories(revision_id, position, heading, body) VALUES (?1, ?2, ?3, ?4)",
            ).map_err(extraction_error)?;
            for (position, memory) in (stored..end).zip(&memories[stored - first..]) {
                stmt.execute(params![
                    attempt.id.get(),
                    position,
                    memory.heading,
                    memory.text.as_ref()
                ])
                .map_err(extraction_error)?;
            }
        }
        if last {
            let semantic = if end == 0 {
                SemanticState::Ready
            } else {
                SemanticState::Pending
            };
            tx.execute(
                "UPDATE revisions SET lexical='ready', semantic=?2 WHERE id=?1",
                params![attempt.id.get(), semantic.as_str()],
            )
            .map_err(extraction_error)?;
            tx.execute(REFRESH_ACTIVE, [source])
                .map_err(extraction_error)?;
        }
        commit_extraction(tx)?;
        Ok(true)
    }

    fn fail_revision(&self, attempt: RevisionAttempt) -> Result<(), StoreError> {
        loop {
            self.write_turns.background();
            let mut db = self
                .write
                .lock()
                .map_err(|_| StoreError::extract(StoreFailure::Other))?;
            let tx = db
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(extraction_error)?;
            let Some((_, stored)) = pending_prefix(&tx, attempt)? else {
                return Ok(());
            };
            let first = delete_suffix(&tx, attempt.id, stored)?;
            if first == 0 {
                tx.execute(
                    "UPDATE revisions SET lexical='failed', semantic='failed' WHERE id=?1",
                    [attempt.id.get()],
                )
                .map_err(extraction_error)?;
            }
            commit_extraction(tx)?;
            if first == 0 {
                return Ok(());
            }
        }
    }
}

fn pending_prefix(
    tx: &Transaction<'_>,
    attempt: RevisionAttempt,
) -> Result<Option<(i64, usize)>, StoreError> {
    let (source, state, retries, stored): (i64, String, u64, usize) = tx
        .query_row(
            "SELECT source_id, lexical, retries,
                coalesce((SELECT max(position) + 1 FROM memories WHERE revision_id=r.id), 0)
         FROM revisions r WHERE id=?1",
            [attempt.id.get()],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )
        .optional()
        .map_err(extraction_error)?
        .ok_or_else(corrupt_extraction)?;
    let pending =
        LexicalState::parse(&state).ok_or_else(corrupt_extraction)? == LexicalState::Pending;
    Ok((pending && retries == attempt.retries).then_some((source, stored)))
}

fn delete_suffix(tx: &Transaction<'_>, id: RevisionId, stored: usize) -> Result<usize, StoreError> {
    if stored == 0 {
        return Ok(0);
    }
    let mut sizes = tx.prepare_cached(
        "SELECT position, length(CAST(body AS BLOB)) + coalesce(length(CAST(heading AS BLOB)), 0)
         FROM memories WHERE revision_id=?1 ORDER BY position DESC LIMIT ?2",
    ).map_err(extraction_error)?;
    let mut rows = sizes
        .query(params![id.get(), MAX_EXTRACTION_MEMORIES])
        .map_err(extraction_error)?;
    let (mut first, mut bytes) = (stored, 0);
    while let Some(row) = rows.next().map_err(extraction_error)? {
        let size: usize = row.get(1).map_err(extraction_error)?;
        if first != stored && bytes + size > MAX_EXTRACTION_BYTES {
            break;
        }
        first = row.get(0).map_err(extraction_error)?;
        bytes += size;
        if bytes >= MAX_EXTRACTION_BYTES {
            break;
        }
    }
    drop(rows);
    tx.execute(
        "INSERT INTO memory_fts(memory_fts, rowid, body)
         SELECT 'delete', id, body FROM memories WHERE revision_id=?1 AND position>=?2",
        params![id.get(), first],
    )
    .map_err(extraction_error)?;
    tx.execute(
        "DELETE FROM memories WHERE revision_id=?1 AND position>=?2",
        params![id.get(), first],
    )
    .map_err(extraction_error)?;
    Ok(first)
}

fn commit_extraction(tx: Transaction<'_>) -> Result<(), StoreError> {
    tx.commit()
        .map_err(|error| failure(error, StoreError::extract_commit))
}

pub(super) fn prepare(db: &Connection) -> rusqlite::Result<()> {
    first_match::register(db)?;
    // Use the index's actual tokenizer, including its Unicode category table.
    db.execute_batch("PRAGMA temp_store=MEMORY;
        CREATE VIRTUAL TABLE temp.search_terms USING fts5(term, tokenize='unicode61 remove_diacritics 2');
        CREATE VIRTUAL TABLE temp.search_tokens USING fts5vocab(search_terms, 'instance');")
}
