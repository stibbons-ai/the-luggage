use luggage_application::{
    ExtractionStore, OriginalPart, RevisionAttempt, StoreError, StoreFailure,
};
use luggage_domain::{
    JobId, LexicalState, Memory, RevisionId, SemanticState, SourceKey, SourceType,
};
use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};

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

const UNFINISHED_JOBS: &str = "SELECT DISTINCT j.id FROM revisions r INDEXED BY pending_revisions
    CROSS JOIN job_revisions jr INDEXED BY job_revisions_source_revision
        ON jr.source_id=r.source_id AND jr.revision_id=r.id
    CROSS JOIN jobs j ON j.id=jr.job_id
    WHERE r.lexical='pending' OR (r.lexical='ready' AND r.semantic='pending')
    ORDER BY j.sequence";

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
        .query_map([], |row| row.get::<_, String>(3))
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

impl ExtractionStore for SqliteStore {
    fn unfinished_jobs(&self) -> Result<Vec<JobId>, StoreError> {
        let db = self
            .extraction
            .lock()
            .map_err(|_| StoreError::extract(StoreFailure::Other))?;
        let mut stmt = db.prepare(UNFINISHED_JOBS).map_err(extraction_error)?;
        let mut rows = stmt.query([]).map_err(extraction_error)?;
        let mut ids = Vec::new();
        while let Some(row) = rows.next().map_err(extraction_error)? {
            ids.push(
                JobId::new(row.get(0).map_err(extraction_error)?).ok_or_else(corrupt_extraction)?,
            );
        }
        Ok(ids)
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
                   s.type, s.key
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
                ))
            },
        )
        .optional()
        .map_err(extraction_error)?
        .and_then(|(state, same_attempt, bytes, kind, key)| {
            match (LexicalState::parse(&state)?, same_attempt, bytes) {
                (LexicalState::Pending, true, Some(body)) => Some(Some(OriginalPart {
                    key: SourceKey::new(key)?,
                    kind: SourceType::parse(&kind)?,
                    body,
                })),
                (LexicalState::Ready | LexicalState::Failed, _, None) | (_, false, None) => {
                    Some(None)
                }
                _ => None,
            }
        })
        .ok_or_else(corrupt_extraction)
    }

    fn complete_revision(
        &self,
        attempt: RevisionAttempt,
        memories: &[Memory<'_>],
    ) -> Result<(), StoreError> {
        self.finish_revision(attempt, Some(memories))
    }

    fn fail_revision(&self, attempt: RevisionAttempt) -> Result<(), StoreError> {
        self.finish_revision(attempt, None)
    }
}

impl SqliteStore {
    fn finish_revision(
        &self,
        attempt: RevisionAttempt,
        memories: Option<&[Memory<'_>]>,
    ) -> Result<(), StoreError> {
        let revision = attempt.id;
        let mut db = self
            .write
            .lock()
            .map_err(|_| StoreError::extract(StoreFailure::Other))?;
        let tx = db
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(extraction_error)?;
        let (source, state, retries): (i64, String, u64) = tx
            .query_row(
                "SELECT source_id, lexical, retries FROM revisions WHERE id=?1",
                [revision.get()],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .optional()
            .map_err(extraction_error)?
            .ok_or_else(corrupt_extraction)?;
        if retries != attempt.retries
            || LexicalState::parse(&state).ok_or_else(corrupt_extraction)? != LexicalState::Pending
        {
            return Ok(());
        }
        let state = if let Some(memories) = memories {
            let mut stmt = tx
                .prepare("INSERT INTO memories(revision_id, position, heading, body) VALUES (?1, ?2, ?3, ?4)")
                .map_err(extraction_error)?;
            for (position, memory) in memories.iter().enumerate() {
                stmt.execute(params![
                    revision.get(),
                    position,
                    memory.heading,
                    memory.text.as_ref()
                ])
                .map_err(extraction_error)?;
            }
            LexicalState::Ready
        } else {
            LexicalState::Failed
        };
        let semantic = match memories {
            Some([]) => SemanticState::Ready,
            Some(_) => SemanticState::Pending,
            None => SemanticState::Failed,
        };
        tx.execute(
            "UPDATE revisions SET lexical=?2, semantic=?3 WHERE id=?1",
            params![revision.get(), state.as_str(), semantic.as_str()],
        )
        .map_err(extraction_error)?;
        if state == LexicalState::Ready {
            tx.execute(REFRESH_ACTIVE, [source])
                .map_err(extraction_error)?;
        }
        tx.commit()
            .map_err(|error| failure(error, StoreError::extract_commit))
    }
}

pub(super) fn prepare(db: &Connection) -> rusqlite::Result<()> {
    first_match::register(db)?;
    // Use the index's actual tokenizer, including its Unicode category table.
    db.execute_batch("PRAGMA temp_store=MEMORY;
        CREATE VIRTUAL TABLE temp.search_terms USING fts5(term, tokenize='unicode61 remove_diacritics 2');
        CREATE VIRTUAL TABLE temp.search_tokens USING fts5vocab(search_terms, 'instance');")
}
