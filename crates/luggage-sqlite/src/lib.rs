mod lexical;
mod search;
mod semantic;
mod vault;

use std::{
    fs::File,
    path::{Path, PathBuf},
    sync::Mutex,
};

use luggage_application::{
    IngestionStore, PreparedSource, RevisionAttempt, SourceChange, StoreError, StoreFailure,
    VaultId,
};
use luggage_domain::{
    AcceptedJob, ContentHash, DomainError, EmbeddingModel, JobId, LexicalState, RequestId,
    RevisionId, SemanticState, SourceKey, SourceReceipt, SourceType, VaultName,
};
use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};

pub struct SqliteStore {
    vault: VaultName,
    vault_id: VaultId,
    location: (PathBuf, (u64, u64)),
    read: Mutex<Connection>,
    extraction: Mutex<Connection>,
    semantic: Mutex<Connection>,
    search: Mutex<Connection>,
    // Drop read connections before the writer so SQLite can clean up the WAL.
    write: Mutex<Connection>,
}

impl SqliteStore {
    pub fn open(
        path: &Path,
        name: VaultName,
        model: EmbeddingModel<'_>,
    ) -> Result<(Self, bool), DomainError> {
        let (write, [read, extraction, semantic, search], created, location, vault_id) =
            vault::open(path, vault::Spec { name: &name, model })?;
        Ok((
            Self {
                vault: name,
                vault_id,
                location,
                write: Mutex::new(write),
                read: Mutex::new(read),
                extraction: Mutex::new(extraction),
                semantic: Mutex::new(semantic),
                search: Mutex::new(search),
            },
            created,
        ))
    }

    pub fn vault_id(&self) -> VaultId {
        self.vault_id
    }

    /// Take the exclusive server lock; the returned file holds it until closed.
    pub fn lock(&self) -> Result<File, DomainError> {
        vault::lock(&self.location.0)
    }

    /// Canonical path and (device, inode) of the vault verified at open.
    pub fn location(&self) -> (&Path, (u64, u64)) {
        (&self.location.0, self.location.1)
    }

    fn receipt(
        &self,
        db: &Connection,
        job_id: JobId,
        stage: fn(StoreFailure) -> StoreError,
    ) -> Result<AcceptedJob, StoreError> {
        let sql_error = |error| failure(error, stage);
        let corrupt = || stage(StoreFailure::Corrupt);
        let (request, accepted_at_unix_ms): (String, i64) = db
            .query_row(
                "SELECT request_id, accepted_at_unix_ms FROM jobs WHERE id=?1",
                [job_id.as_str()],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()
            .map_err(sql_error)?
            .ok_or_else(|| stage(StoreFailure::NotFound))?;
        let mut statement = db
            .prepare(
                "SELECT s.key, r.hash, length(o.head) + o.start + length(o.original),
                        j.source_id IS r.source_id AND s.id IS NOT NULL AND o.revision_id IS NOT NULL,
                        CASE s.type WHEN 'session' THEN (
                            SELECT CASE WHEN max(p.lexical='pending') THEN 'pending'
                                        WHEN max(p.lexical='failed') THEN 'failed' ELSE 'ready' END
                            FROM revision_parts p WHERE p.revision_id=r.id
                        ) ELSE r.lexical END,
                        CASE s.type WHEN 'session' THEN (
                            SELECT CASE WHEN max(p.lexical='pending') THEN 'pending'
                                        WHEN max(p.lexical='failed') THEN 'failed'
                                        WHEN max(p.semantic='pending') THEN 'pending'
                                        WHEN max(p.semantic='failed') THEN 'failed' ELSE 'ready' END
                            FROM revision_parts p WHERE p.revision_id=r.id
                        ) ELSE r.semantic END
                 FROM job_revisions j
                 LEFT JOIN revisions r ON r.id=j.revision_id
                 LEFT JOIN sources s ON s.id=r.source_id
                 LEFT JOIN originals o ON o.revision_id=r.id
                 WHERE j.job_id=?1 ORDER BY s.key",
            )
            .map_err(sql_error)?;
        let mut rows = statement.query([job_id.as_str()]).map_err(sql_error)?;
        let mut sources = Vec::new();
        while let Some(row) = rows.next().map_err(sql_error)? {
            if !row.get::<_, bool>(3).map_err(sql_error)? {
                return Err(corrupt());
            }
            let key = row.get(0).map_err(sql_error)?;
            let key = SourceKey::new(key).ok_or_else(corrupt)?;
            let hash = row.get::<_, [u8; 32]>(1).map_err(|_| corrupt())?;
            let bytes: i64 = row.get(2).map_err(sql_error)?;
            let lexical = LexicalState::parse(
                row.get_ref(4)
                    .and_then(|v| Ok(v.as_str()?))
                    .map_err(|_| corrupt())?,
            )
            .ok_or_else(corrupt)?;
            let semantic = SemanticState::parse(
                row.get_ref(5)
                    .and_then(|v| Ok(v.as_str()?))
                    .map_err(|_| corrupt())?,
            )
            .ok_or_else(corrupt)?;
            if !semantic.valid_for(lexical) {
                return Err(corrupt());
            }
            sources.push(SourceReceipt {
                key,
                hash: ContentHash::new(hash),
                bytes: bytes.try_into().map_err(|_| corrupt())?,
                lexical,
                semantic,
            });
        }
        if sources.is_empty() {
            return Err(corrupt());
        }
        Ok(AcceptedJob {
            job_id,
            request_id: RequestId::new(request).ok_or_else(corrupt)?,
            vault: self.vault.clone(),
            accepted_at_unix_ms,
            sources,
        })
    }

    fn replay(
        &self,
        db: &Connection,
        request_id: &RequestId,
        sources: &[PreparedSource],
    ) -> Result<Option<AcceptedJob>, StoreError> {
        let prior: Option<String> = db
            .query_row(
                "SELECT id FROM jobs WHERE request_id=?1",
                [request_id.as_str()],
                |row| row.get(0),
            )
            .optional()
            .map_err(|error| failure(error, StoreError::submit))?;
        let Some(prior) = prior else {
            return Ok(None);
        };
        let prior = JobId::new(prior).ok_or_else(|| StoreError::submit(StoreFailure::Corrupt))?;
        let job = self.receipt(db, prior, StoreError::submit)?;
        if sources.len() != job.sources.len()
            || job.sources.iter().any(|stored| {
                !sources
                    .iter()
                    .any(|input| input.key == stored.key && input.hash == stored.hash)
            })
        {
            return Err(StoreError::submit(StoreFailure::Conflict));
        }
        Ok(Some(job))
    }
}

impl IngestionStore for SqliteStore {
    fn submit(
        &self,
        request_id: &RequestId,
        job_id: &JobId,
        sources: &[PreparedSource],
    ) -> Result<AcceptedJob, StoreError> {
        let before_commit = |error| failure(error, StoreError::submit);
        let mut db = self
            .write
            .lock()
            .map_err(|_| StoreError::submit(StoreFailure::Other))?;
        let tx = db
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(before_commit)?;
        if let Some(job) = self.replay(&tx, request_id, sources)? {
            return Ok(job);
        }
        tx.execute(
            "INSERT INTO jobs(id, request_id, accepted_at_unix_ms) VALUES (?1, ?2, CAST(unixepoch('subsec') * 1000 AS INTEGER))",
            params![job_id.as_str(), request_id.as_str()],
        )
        .map_err(before_commit)?;
        {
            let mut source = tx
                .prepare(
                    "INSERT INTO sources(key, type) VALUES (?1, ?2) ON CONFLICT(key) DO NOTHING",
                )
                .map_err(before_commit)?;
            let mut lookup = tx
                .prepare("SELECT id, type FROM sources WHERE key=?1")
                .map_err(before_commit)?;
            let mut revision = tx
                .prepare(
                    "INSERT INTO revisions(source_id, hash, recorded_at_unix_ms)
                 SELECT ?1, ?2, accepted_at_unix_ms FROM jobs WHERE id=?3
                 ON CONFLICT(source_id, hash) DO NOTHING RETURNING id",
                )
                .map_err(before_commit)?;
            let mut original = tx
                .prepare("INSERT INTO originals(revision_id, head, start, original) VALUES (?1, ?2, ?3, ?4)")
                .map_err(before_commit)?;
            let mut membership = tx
                .prepare(
                    "INSERT INTO job_revisions(job_id, source_id, revision_id)
                SELECT ?1, source_id, id FROM revisions WHERE source_id=?2 AND hash=?3",
                )
                .map_err(before_commit)?;
            let mut refresh = tx.prepare(lexical::REFRESH_ACTIVE).map_err(before_commit)?;
            for input in sources {
                let key = input.key.as_str();
                let hash = input.hash.as_bytes();
                source
                    .execute([key, input.kind.as_str()])
                    .map_err(before_commit)?;
                let (source_id, kind) = lookup
                    .query_row([key], |row| {
                        Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?))
                    })
                    .map_err(before_commit)?;
                check_source_type(&kind, input)?;
                let new_revision: Option<i64> = revision
                    .query_row(params![source_id, hash, job_id.as_str()], |row| row.get(0))
                    .optional()
                    .map_err(before_commit)?;
                if let Some(id) = new_revision {
                    let (head, body) = split_original(input)?;
                    let start = if input.kind == SourceType::Session {
                        session_prefix(&tx, source_id, Some(id), body, input.index)?
                    } else {
                        0
                    };
                    original
                        .execute(params![id, head, start, &body[start..]])
                        .map_err(before_commit)?;
                }
                if membership
                    .execute(params![job_id.as_str(), source_id, hash])
                    .map_err(before_commit)?
                    != 1
                {
                    return Err(StoreError::submit(StoreFailure::Constraint));
                }
                if input.kind == SourceType::Markdown {
                    refresh.execute([source_id]).map_err(before_commit)?;
                }
            }
        }
        let result = self.receipt(&tx, job_id.clone(), StoreError::submit)?;
        tx.commit()
            .map_err(|error| failure(error, StoreError::commit))?;
        Ok(result)
    }

    fn preview(
        &self,
        request_id: &RequestId,
        source: &PreparedSource,
    ) -> Result<SourceChange, StoreError> {
        let sql_error = |error| failure(error, StoreError::submit);
        let mut db = self
            .read
            .lock()
            .map_err(|_| StoreError::submit(StoreFailure::Other))?;
        let tx = db.transaction().map_err(sql_error)?;
        let replayed = self.replay(&tx, request_id, std::slice::from_ref(source))?;
        let stored: Option<(i64, String)> = tx
            .query_row(
                "SELECT id, type FROM sources WHERE key=?1",
                [source.key.as_str()],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()
            .map_err(sql_error)?;
        let Some((id, kind)) = stored else {
            return Ok(SourceChange::New);
        };
        if replayed.is_none() {
            check_source_type(&kind, source)?;
        }
        let hash = source.hash.as_bytes();
        let same = match source.kind {
            SourceType::Markdown => tx
                .query_row(
                    "SELECT r.hash=?2 FROM job_revisions jr
                     JOIN jobs j ON j.id=jr.job_id JOIN revisions r ON r.id=jr.revision_id
                     WHERE jr.source_id=?1 ORDER BY j.sequence DESC LIMIT 1",
                    params![id, hash],
                    |row| row.get::<_, bool>(0),
                )
                .map_err(sql_error)?,
            SourceType::Session => {
                let known = tx
                    .query_row(
                        "SELECT EXISTS(SELECT 1 FROM revisions WHERE source_id=?1 AND hash=?2)",
                        params![id, hash],
                        |row| row.get::<_, bool>(0),
                    )
                    .map_err(sql_error)?;
                if !known {
                    let (_, body) = split_original(source)?;
                    session_prefix(&tx, id, None, body, source.index)?;
                }
                known
            }
        };
        Ok(if same {
            SourceChange::Unchanged
        } else {
            SourceChange::Modified
        })
    }

    fn job(&self, job_id: &JobId) -> Result<AcceptedJob, StoreError> {
        let db = self
            .read
            .lock()
            .map_err(|_| StoreError::read(StoreFailure::Other))?;
        self.receipt(&db, job_id.clone(), StoreError::read)
    }

    fn retry_failed(
        &self,
        job_id: &JobId,
    ) -> Result<(AcceptedJob, Vec<RevisionAttempt>), StoreError> {
        let before_commit = |error| failure(error, StoreError::retry);
        let mut db = self
            .write
            .lock()
            .map_err(|_| StoreError::retry(StoreFailure::Other))?;
        let tx = db
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(before_commit)?;
        let mut reset = Vec::new();
        {
            let mut statement = tx
                .prepare(
                    "UPDATE revisions
                 SET lexical=CASE WHEN lexical='failed' THEN 'pending' ELSE lexical END,
                     semantic='pending', retries=retries+1
                 WHERE id IN (SELECT p.id FROM job_revisions j
                              JOIN revision_parts p ON p.revision_id=j.revision_id
                              WHERE j.job_id=?1)
                   AND (lexical='failed' OR semantic='failed')
                 RETURNING id, retries",
                )
                .map_err(before_commit)?;
            let mut rows = statement.query([job_id.as_str()]).map_err(before_commit)?;
            while let Some(row) = rows.next().map_err(before_commit)? {
                let id = RevisionId::new(row.get(0).map_err(before_commit)?)
                    .ok_or_else(|| StoreError::retry(StoreFailure::Corrupt))?;
                reset.push(RevisionAttempt {
                    id,
                    retries: row.get(1).map_err(before_commit)?,
                });
            }
        }
        let receipt = self.receipt(&tx, job_id.clone(), StoreError::retry)?;
        if !reset.is_empty() {
            tx.commit()
                .map_err(|error| failure(error, StoreError::retry_commit))?;
        }
        reset.sort_unstable_by_key(|attempt| attempt.id.get());
        Ok((receipt, reset))
    }
}

fn check_source_type(kind: &str, input: &PreparedSource) -> Result<(), StoreError> {
    if kind != input.kind.as_str() {
        return Err(StoreError::submit(StoreFailure::SourceTypeMismatch(
            input.index,
        )));
    }
    Ok(())
}

fn split_original(input: &PreparedSource) -> Result<(&[u8], &[u8]), StoreError> {
    let head_len = if input.kind == SourceType::Session {
        input.head_len
    } else {
        0
    };
    input
        .content
        .split_at_checked(head_len)
        .ok_or_else(|| StoreError::submit(StoreFailure::Constraint))
}

fn session_prefix(
    db: &Connection,
    source: i64,
    revision: Option<i64>,
    body: &[u8],
    index: u8,
) -> Result<usize, StoreError> {
    let sql_error = |error| failure(error, StoreError::submit);
    let mut statement = db
        .prepare(
            "SELECT o.start, o.original FROM revisions r
         LEFT JOIN originals o ON o.revision_id=r.id
         WHERE r.source_id=?1 AND (?2 IS NULL OR r.id<?2) ORDER BY r.id",
        )
        .map_err(sql_error)?;
    let mut rows = statement
        .query(params![source, revision])
        .map_err(sql_error)?;
    let mut offset = 0;
    while let Some(row) = rows.next().map_err(sql_error)? {
        let corrupt = |_| StoreError::submit(StoreFailure::Corrupt);
        let start = row.get::<_, usize>(0).map_err(corrupt)?;
        if start != offset {
            return Err(StoreError::submit(StoreFailure::Corrupt));
        }
        let stored = row
            .get_ref(1)
            .map_err(corrupt)?
            .as_blob()
            .map_err(|_| StoreError::submit(StoreFailure::Corrupt))?;
        let remaining = &body[offset..];
        if !remaining.starts_with(stored) {
            let cause = if stored.starts_with(remaining) {
                StoreFailure::SessionShorterThanStored(index)
            } else {
                StoreFailure::SessionPrefixMismatch(index)
            };
            return Err(StoreError::submit(cause));
        }
        offset += stored.len();
    }
    Ok(offset)
}

fn failure(error: rusqlite::Error, stage: fn(StoreFailure) -> StoreError) -> StoreError {
    use rusqlite::ErrorCode::*;
    let kind = match error.sqlite_error_code() {
        Some(DatabaseBusy | DatabaseLocked | FileLockingProtocolFailed) => StoreFailure::Busy,
        Some(DiskFull) => StoreFailure::Full,
        Some(ReadOnly | PermissionDenied) => StoreFailure::ReadOnly,
        Some(SystemIoFailure | CannotOpen) => StoreFailure::Io,
        Some(DatabaseCorrupt | NotADatabase) => StoreFailure::Corrupt,
        Some(ConstraintViolation | TypeMismatch) => StoreFailure::Constraint,
        Some(OutOfMemory) => StoreFailure::OutOfMemory,
        _ => StoreFailure::Other,
    };
    stage(kind).with_diagnostic_code(error.sqlite_error().map(|error| error.extended_code))
}

#[cfg(test)]
mod tests {
    use super::*;
    use luggage_application::{Ingestion, ReciprocalRankFusion, Search, SearchStrategy};
    use luggage_domain::{Retryability, SearchFilters, SearchLimit, SearchQuery};

    #[test]
    fn maps_distinct_sqlite_failures() {
        use rusqlite::ffi::*;
        for (code, expected) in [
            (SQLITE_BUSY, StoreFailure::Busy),
            (SQLITE_LOCKED, StoreFailure::Busy),
            (SQLITE_PROTOCOL, StoreFailure::Busy),
            (SQLITE_FULL, StoreFailure::Full),
            (SQLITE_READONLY, StoreFailure::ReadOnly),
            (SQLITE_PERM, StoreFailure::ReadOnly),
            (SQLITE_IOERR, StoreFailure::Io),
            (SQLITE_IOERR_FSYNC, StoreFailure::Io),
            (SQLITE_IOERR_READ, StoreFailure::Io),
            (SQLITE_NOMEM, StoreFailure::OutOfMemory),
            (SQLITE_CANTOPEN, StoreFailure::Io),
            (SQLITE_CORRUPT, StoreFailure::Corrupt),
            (SQLITE_NOTADB, StoreFailure::Corrupt),
            (SQLITE_CONSTRAINT, StoreFailure::Constraint),
            (SQLITE_MISMATCH, StoreFailure::Constraint),
            (SQLITE_ERROR, StoreFailure::Other),
        ] {
            let actual = DomainError::from(failure(
                rusqlite::Error::SqliteFailure(Error::new(code), None),
                StoreError::read,
            ));
            assert_eq!(
                actual.cause,
                DomainError::from(StoreError::read(expected)).cause,
                "SQLite code {code}"
            );
            assert_eq!(actual.diagnostic_code, Some(code));
            let extraction = DomainError::from(failure(
                rusqlite::Error::SqliteFailure(Error::new(code), None),
                StoreError::extract,
            ));
            let retryable = matches!(
                code,
                SQLITE_BUSY
                    | SQLITE_LOCKED
                    | SQLITE_PROTOCOL
                    | SQLITE_FULL
                    | SQLITE_IOERR
                    | SQLITE_IOERR_FSYNC
                    | SQLITE_IOERR_READ
                    | SQLITE_NOMEM
                    | SQLITE_CANTOPEN
            );
            assert_eq!(
                extraction.retryability == Retryability::Retryable,
                retryable,
                "SQLite code {code}"
            );
            assert_eq!(extraction.cause, actual.cause);
            assert_eq!(extraction.diagnostic_code, Some(code));
        }
    }

    #[test]
    fn reads_accepted_job_with_writer_held() {
        use std::{sync::mpsc, thread, time::Duration};

        let dir = tempfile::tempdir().unwrap();
        let (store, _) = SqliteStore::open(
            &dir.path().join("vault"),
            VaultName::new("work".into()).unwrap(),
            luggage_contracts::model(),
        )
        .unwrap();
        let job = JobId::new("job".into()).unwrap();
        let accepted = store
            .submit(
                &RequestId::new("request".into()).unwrap(),
                &job,
                &[PreparedSource {
                    key: SourceKey::new("note".into()).unwrap(),
                    hash: ContentHash::new([0; 32]),
                    content: vec![],
                    kind: SourceType::Markdown,
                    head_len: 0,
                    index: 0,
                }],
            )
            .unwrap();
        thread::scope(|scope| {
            let lock = store.write.lock().unwrap();
            let (send, receive) = mpsc::channel();
            let store = &store;
            scope.spawn(move || send.send(store.job(&job)).unwrap());
            let read = receive.recv_timeout(Duration::from_secs(3));
            drop(lock);
            assert_eq!(read.expect("job read blocked on writer").unwrap(), accepted);
        });
    }

    #[test]
    fn held_search_connection_does_not_block_submit_or_status() {
        use std::{sync::mpsc, thread, time::Duration};

        let dir = tempfile::tempdir().unwrap();
        let (store, _) = SqliteStore::open(
            &dir.path().join("vault"),
            VaultName::new("work".into()).unwrap(),
            luggage_contracts::model(),
        )
        .unwrap();
        let job = JobId::new("on-overlap".into()).unwrap();
        let request = RequestId::new("on-overlap".into()).unwrap();
        let source = PreparedSource {
            key: SourceKey::new("source".into()).unwrap(),
            hash: ContentHash::new([2; 32]),
            content: vec![],
            kind: SourceType::Markdown,
            head_len: 0,
            index: 0,
        };
        thread::scope(|scope| {
            let held_search = store.search.lock().unwrap();
            let (send, receive) = mpsc::channel();
            let (store, job) = (&store, &job);
            scope.spawn(move || {
                let accepted = store.submit(&request, job, &[source]).unwrap();
                send.send((accepted, store.job(job).unwrap())).unwrap();
            });
            let receipts = receive.recv_timeout(Duration::from_secs(3));
            drop(held_search);
            let (accepted, lookup) = receipts.expect("search blocked submission or status");
            assert_eq!(accepted, lookup);
        });

        thread::scope(|scope| {
            let held_writer = store.write.lock().unwrap();
            let (send, receive) = mpsc::channel();
            let store = &store;
            scope.spawn(move || {
                send.send(Search::new(store, &ReciprocalRankFusion).run(
                    &SearchQuery::new("missing".into()).unwrap(),
                    &SearchFilters::default(),
                    SearchLimit::default(),
                    SearchStrategy::Lexical,
                    std::time::Instant::now() + Duration::from_secs(3),
                    &|_| unreachable!("lexical search cannot degrade"),
                ))
                .unwrap();
            });
            let result = receive.recv_timeout(Duration::from_secs(3));
            drop(held_writer);
            assert!(
                result
                    .expect("writer blocked search")
                    .unwrap()
                    .hits
                    .is_empty()
            );
        });
    }

    #[test]
    fn writer_is_configured_for_durable_custody() {
        let dir = tempfile::tempdir().unwrap();
        for created in [true, false] {
            let (store, new) = SqliteStore::open(
                &dir.path().join("vault"),
                VaultName::new("work".into()).unwrap(),
                luggage_contracts::model(),
            )
            .unwrap();
            assert_eq!(new, created);
            let db = store.write.lock().unwrap();
            for (pragma, expected) in [("synchronous", 2), ("fullfsync", 1), ("foreign_keys", 1)] {
                let actual: i32 = db
                    .pragma_query_value(None, pragma, |row| row.get(0))
                    .unwrap();
                assert_eq!(actual, expected, "{pragma}, new vault: {created}");
            }
        }
    }

    #[test]
    fn read_only_and_full_writers_never_acknowledge() {
        let dir = tempfile::tempdir().unwrap();
        for (limit, cause, content) in [
            (
                "PRAGMA query_only=ON".to_owned(),
                "storage_read_only",
                vec![0],
            ),
            (String::new(), "storage_full", vec![0; 128 * 1024]),
        ] {
            let path = dir.path().join(cause);
            let (store, _) = SqliteStore::open(
                &path,
                VaultName::new("work".into()).unwrap(),
                luggage_contracts::model(),
            )
            .unwrap();
            {
                let db = store.write.lock().unwrap();
                if limit.is_empty() {
                    let pages: i64 = db
                        .pragma_query_value(None, "page_count", |row| row.get(0))
                        .unwrap();
                    db.pragma_update(None, "max_page_count", pages).unwrap();
                } else {
                    db.execute_batch(&limit).unwrap();
                }
            }
            let error = Ingestion::new(store, luggage_contracts::NoWorkflowStart)
                .submit(
                    RequestId::new("test".into()).unwrap(),
                    vec![(SourceKey::new("source".into()).unwrap(), content)],
                )
                .unwrap_err();
            assert_eq!(error.cause, cause);
            assert_eq!(error.effect, luggage_domain::EffectStatus::NotApplied);
            let db = Connection::open(path).unwrap();
            assert_eq!(
                db.query_row("SELECT count(*) FROM jobs", [], |row| row.get::<_, u32>(0))
                    .unwrap(),
                0
            );
        }
    }
}
