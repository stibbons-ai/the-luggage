use std::time::Instant;

use luggage_application::{ExtractionStore, SearchStore, StoreError, StoreFailure};
use luggage_domain::{
    ContentHash, JobId, LexicalHit, LexicalState, Memory, RevisionId, SearchQuery, SearchResult,
    SemanticState, SourceKey,
};
use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior, params};

use crate::{SqliteStore, failure};

mod first_match;

pub(super) const REFRESH_ACTIVE: &str = "UPDATE sources SET active_revision_id = (
    SELECT r.id FROM job_revisions jr
    JOIN revisions r ON r.id=jr.revision_id AND r.source_id=jr.source_id
    JOIN jobs j ON j.id=jr.job_id
    WHERE jr.source_id=?1 AND r.lexical='ready' ORDER BY j.sequence DESC LIMIT 1
) WHERE id=?1";

fn extraction_error(error: rusqlite::Error) -> StoreError {
    failure(error, StoreError::extract)
}

fn corrupt_extraction() -> StoreError {
    StoreError::extract(StoreFailure::Corrupt)
}

fn search_error(error: rusqlite::Error) -> StoreError {
    if error.sqlite_error_code() == Some(rusqlite::ErrorCode::OperationInterrupted) {
        return StoreError::search(StoreFailure::Deadline)
            .with_diagnostic_code(error.sqlite_error().map(|error| error.extended_code));
    }
    failure(error, StoreError::search)
}

fn corrupt_search() -> StoreError {
    StoreError::search(StoreFailure::Corrupt)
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

    fn pending_original(&self, revision: RevisionId) -> Result<Option<Vec<u8>>, StoreError> {
        let db = self
            .extraction
            .lock()
            .map_err(|_| StoreError::extract(StoreFailure::Other))?;
        db.query_row(
            "SELECT lexical, CASE WHEN lexical='pending' THEN o.original END
            FROM revisions r JOIN originals o ON o.revision_id=r.id WHERE r.id=?1",
            [revision.get()],
            |row| Ok((row.get::<_, String>(0)?, row.get::<_, Option<Vec<u8>>>(1)?)),
        )
        .optional()
        .map_err(extraction_error)?
        .and_then(
            |(state, bytes)| match (LexicalState::parse(&state)?, bytes) {
                (LexicalState::Pending, Some(bytes)) => Some(Some(bytes)),
                (LexicalState::Ready | LexicalState::Failed, None) => Some(None),
                _ => None,
            },
        )
        .ok_or_else(corrupt_extraction)
    }

    fn complete_revision(
        &self,
        revision: RevisionId,
        memories: &[Memory<'_>],
    ) -> Result<(), StoreError> {
        self.finish_revision(revision, Some(memories))
    }

    fn fail_revision(&self, revision: RevisionId) -> Result<(), StoreError> {
        self.finish_revision(revision, None)
    }
}

impl SqliteStore {
    fn finish_revision(
        &self,
        revision: RevisionId,
        memories: Option<&[Memory<'_>]>,
    ) -> Result<(), StoreError> {
        let mut db = self
            .write
            .lock()
            .map_err(|_| StoreError::extract(StoreFailure::Other))?;
        let tx = db
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(extraction_error)?;
        let (source, state): (i64, String) = tx
            .query_row(
                "SELECT source_id, lexical FROM revisions WHERE id=?1",
                [revision.get()],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()
            .map_err(extraction_error)?
            .ok_or_else(corrupt_extraction)?;
        if LexicalState::parse(&state).ok_or_else(corrupt_extraction)? != LexicalState::Pending {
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
                    memory.text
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

impl SearchStore for SqliteStore {
    fn search(&self, query: &SearchQuery, deadline: Instant) -> Result<SearchResult, StoreError> {
        let mut db = self
            .search
            .lock()
            .map_err(|_| StoreError::search(StoreFailure::Other))?;
        let tx = db.transaction().map_err(search_error)?;
        // SQLite checks between VM operations, not within one FTS5 step.
        tx.progress_handler(64, Some(move || Instant::now() >= deadline));
        let result = self.search_in(&tx, query);
        // Rollback clears the temporary terms; it must not be interrupted.
        tx.progress_handler(0, None::<fn() -> bool>);
        drop(tx);
        if result.is_ok() && Instant::now() >= deadline {
            return Err(StoreError::search(StoreFailure::Deadline));
        }
        result
    }
}

impl SqliteStore {
    fn search_in(
        &self,
        tx: &Transaction<'_>,
        query: &SearchQuery,
    ) -> Result<SearchResult, StoreError> {
        let terms: Vec<_> = query.as_str().split_whitespace().collect();
        {
            let mut insert = tx
                .prepare("INSERT INTO temp.search_terms(rowid, term) VALUES (?1, ?2)")
                .map_err(search_error)?;
            for (position, term) in terms.iter().enumerate() {
                insert
                    .execute(params![position + 1, term])
                    .map_err(search_error)?;
            }
        }
        let mut expression = String::new();
        {
            let mut stmt = tx
                .prepare(
                    "SELECT min(doc), max(token_count) FROM (
                        SELECT doc, count(*) AS token_count,
                               group_concat(term, ' ' ORDER BY offset) AS tokens
                        FROM temp.search_tokens GROUP BY doc
                    ) GROUP BY tokens ORDER BY min(doc)",
                )
                .map_err(search_error)?;
            let mut tokens = stmt.query([]).map_err(search_error)?;
            while let Some(token) = tokens.next().map_err(search_error)? {
                if token.get::<_, usize>(1).map_err(search_error)?
                    > SearchQuery::MAX_TOKENS_PER_PHRASE
                {
                    return Err(StoreError::search(StoreFailure::SearchTermTooLong));
                }
                let index: usize = token.get(0).map_err(search_error)?;
                if !expression.is_empty() {
                    expression.push_str(" AND ");
                }
                expression.push('"');
                for ch in terms[index - 1].chars() {
                    expression.push(ch);
                    if ch == '"' {
                        expression.push(ch);
                    }
                }
                expression.push('"');
            }
        }
        let mut result = SearchResult {
            vault: self.vault.clone(),
            hits: Vec::new(),
        };
        if expression.is_empty() {
            return Ok(result);
        }
        let mut stmt = tx.prepare("SELECT s.key, r.hash, m.heading, m.position, memory_fts.rowid,
                m.id IS NULL OR r.id IS NULL OR s.id IS NULL OR r.lexical!='ready'
                OR s.active_revision_id IS NULL OR active.id IS NULL OR active.lexical!='ready' AS broken
            FROM memory_fts
            LEFT JOIN memories m ON m.id=memory_fts.rowid
            LEFT JOIN revisions r ON r.id=m.revision_id
            LEFT JOIN sources s ON s.id=r.source_id
            LEFT JOIN revisions active ON active.id=s.active_revision_id AND active.source_id=s.id
            WHERE memory_fts MATCH ?1 AND (broken OR r.id=s.active_revision_id)
            ORDER BY broken DESC, bm25(memory_fts), s.key, m.position LIMIT ?2").map_err(search_error)?;
        let mut rows = stmt
            .query(params![expression, SearchResult::MAX_HITS])
            .map_err(search_error)?;
        let mut excerpt = tx
            .prepare(
                "SELECT body, luggage_first_match(memory_fts)
             FROM memory_fts WHERE memory_fts MATCH ?1 AND memory_fts.rowid=?2",
            )
            .map_err(search_error)?;
        while let Some(row) = rows.next().map_err(search_error)? {
            let id: i64 = row.get(4).map_err(|_| corrupt_search())?;
            let mut matches = excerpt
                .query(params![expression, id])
                .map_err(search_error)?;
            // Let FTS report a missing content row before checking the other references.
            let matched = matches
                .next()
                .map_err(search_error)?
                .ok_or_else(corrupt_search)?;
            if row.get::<_, bool>(5).map_err(|_| corrupt_search())? {
                return Err(corrupt_search());
            }
            let text = matched
                .get_ref(0)
                .and_then(|value| Ok(value.as_str()?))
                .map_err(|_| corrupt_search())?;
            let first: usize = matched.get(1).map_err(|_| corrupt_search())?;
            if first >= text.len() || !text.is_char_boundary(first) {
                return Err(corrupt_search());
            }
            let size = LexicalHit::MAX_EXCERPT_BYTES;
            let start = text.ceil_char_boundary(
                first
                    .saturating_sub(size / 4)
                    .min(text.len().saturating_sub(size)),
            );
            let end = text.floor_char_boundary((start + size).min(text.len()));
            let heading = row
                .get_ref(2)
                .and_then(|value| Ok(value.as_str_or_null()?))
                .map_err(|_| corrupt_search())?
                .map(|heading| {
                    heading[..heading.floor_char_boundary(LexicalHit::MAX_HEADING_BYTES)].to_owned()
                });
            result.hits.push(LexicalHit {
                key: SourceKey::new(row.get(0).map_err(|_| corrupt_search())?)
                    .ok_or_else(corrupt_search)?,
                hash: ContentHash::new(row.get(1).map_err(|_| corrupt_search())?),
                heading,
                position: row.get(3).map_err(|_| corrupt_search())?,
                excerpt: text[start..end].to_owned(),
            });
        }
        Ok(result)
    }
}
