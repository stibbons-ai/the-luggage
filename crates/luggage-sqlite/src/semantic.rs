use luggage_application::{
    RevisionAttempt, SemanticMemory, SemanticStore, SemanticStoreError, StoreError, StoreFailure,
};
use luggage_domain::{ContentHash, LexicalState, RevisionId, SearchHit, SemanticState, SourceKey};
use rusqlite::{Connection, DatabaseName, OptionalExtension, TransactionBehavior, params};

use crate::{SqliteStore, failure};

struct Revision {
    retries: u64,
    lexical: LexicalState,
    semantic: SemanticState,
    key: SourceKey,
    hash: ContentHash,
}

impl Revision {
    fn pending(&self) -> bool {
        self.lexical == LexicalState::Ready && self.semantic == SemanticState::Pending
    }
}

fn sql(error: rusqlite::Error) -> SemanticStoreError {
    failure(error, StoreError::extract).into()
}

fn corrupt() -> SemanticStoreError {
    StoreError::extract(StoreFailure::Corrupt).into()
}

fn revision(db: &Connection, id: RevisionId) -> Result<Revision, SemanticStoreError> {
    let (lexical, semantic, key, hash, has_original, retries) = db
        .query_row(
            "SELECT r.lexical, r.semantic, s.key, r.hash, o.revision_id IS NOT NULL, r.retries
         FROM revisions r LEFT JOIN sources s ON s.id=r.source_id
         LEFT JOIN originals o ON o.revision_id=r.id WHERE r.id=?1",
            [id.get()],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, Option<String>>(2)?,
                    row.get::<_, [u8; 32]>(3)?,
                    row.get::<_, bool>(4)?,
                    row.get::<_, u64>(5)?,
                ))
            },
        )
        .optional()
        .map_err(|error| match error {
            rusqlite::Error::InvalidColumnType(..)
            | rusqlite::Error::FromSqlConversionFailure(..) => corrupt(),
            error => sql(error),
        })?
        .ok_or_else(corrupt)?;
    let lexical = LexicalState::parse(&lexical).ok_or_else(corrupt)?;
    let semantic = SemanticState::parse(&semantic).ok_or_else(corrupt)?;
    if !has_original || !semantic.valid_for(lexical) {
        return Err(corrupt());
    }
    let key = key.and_then(SourceKey::new).ok_or_else(corrupt)?;
    Ok(Revision {
        retries,
        lexical,
        semantic,
        key,
        hash: ContentHash::new(hash),
    })
}

impl SemanticStore for SqliteStore {
    fn pending_memory(
        &self,
        id: RevisionId,
        position: u64,
        offset: usize,
        max_bytes: usize,
    ) -> Result<Option<SemanticMemory>, SemanticStoreError> {
        let mut db = self
            .semantic
            .lock()
            .map_err(|_| StoreError::extract(StoreFailure::Other))?;
        let tx = db.transaction().map_err(sql)?;
        let state = revision(&tx, id)?;
        if !state.pending() {
            return Ok(None);
        }
        let row: Option<(i64, Option<String>)> = tx
            .query_row(
                "SELECT id, CASE WHEN octet_length(heading) <= ?3 THEN heading END
             FROM memories WHERE revision_id=?1 AND position=?2",
                params![id.get(), position, SearchHit::MAX_HEADING_BYTES],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()
            .map_err(sql)?;
        let Some((rowid, heading)) = row else {
            let gap = tx
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM memories WHERE revision_id=?1 AND position>?2)",
                    params![id.get(), position],
                    |row| row.get::<_, bool>(0),
                )
                .map_err(sql)?;
            if offset != 0 || gap {
                return Err(corrupt());
            }
            return Ok(None);
        };
        // Incremental reads avoid copying an entire long memory for each chunk or cursor retry.
        // shortcut: SQLite walks the overflow-page chain for each window, making a full memory
        // read quadratic (32 MiB per pass: 6.9 s, or 21.5 s with a 32 MiB heading, release build).
        // Upgrade when the request limit grows.
        let blob = tx
            .blob_open(DatabaseName::Main, "memories", "body", rowid, true)
            .map_err(sql)?;
        let length = blob.len();
        let available = length.checked_sub(offset).ok_or_else(corrupt)?;
        let mut bytes = vec![0; available.min(max_bytes)];
        blob.read_at_exact(&mut bytes, offset).map_err(sql)?;
        let end_of_memory = bytes.len() == available;
        let text = match String::from_utf8(bytes) {
            Ok(text) => text,
            Err(error) if !end_of_memory && error.utf8_error().error_len().is_none() => {
                let end = error.utf8_error().valid_up_to();
                let mut bytes = error.into_bytes();
                bytes.truncate(end);
                String::from_utf8(bytes).map_err(|_| corrupt())?
            }
            Err(_) => return Err(corrupt()),
        };
        Ok(Some(SemanticMemory {
            key: state.key,
            hash: state.hash,
            heading,
            text,
            end_of_memory,
        }))
    }

    fn mark_semantic_ready(&self, attempt: RevisionAttempt) -> Result<(), SemanticStoreError> {
        self.finish_semantic(attempt, SemanticState::Ready)
    }

    fn mark_semantic_failed(&self, attempt: RevisionAttempt) -> Result<(), SemanticStoreError> {
        self.finish_semantic(attempt, SemanticState::Failed)
    }

    fn semantic_is_pending(&self, id: RevisionId) -> Result<bool, SemanticStoreError> {
        let db = self
            .semantic
            .lock()
            .map_err(|_| StoreError::extract(StoreFailure::Other))?;
        Ok(revision(&db, id)?.pending())
    }

    fn has_ready_memories(&self) -> Result<bool, SemanticStoreError> {
        let db = self
            .semantic
            .lock()
            .map_err(|_| StoreError::extract(StoreFailure::Other))?;
        db.query_row(
            "SELECT EXISTS(SELECT 1 FROM revisions r WHERE r.semantic='ready'
             AND EXISTS(SELECT 1 FROM memories m WHERE m.revision_id=r.id))",
            [],
            |row| row.get(0),
        )
        .map_err(sql)
    }
}

impl SqliteStore {
    fn finish_semantic(
        &self,
        attempt: RevisionAttempt,
        semantic: SemanticState,
    ) -> Result<(), SemanticStoreError> {
        let id = attempt.id;
        self.write_turns.background(crate::WRITE_TURN_LIMIT);
        let mut db = self
            .write
            .lock()
            .map_err(|_| StoreError::extract(StoreFailure::Other))?;
        let tx = db
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql)?;
        let state = revision(&tx, id)?;
        if state.retries != attempt.retries {
            return Ok(());
        }
        if state.lexical == LexicalState::Pending {
            return Err(StoreError::extract(StoreFailure::Constraint).into());
        }
        if !state.pending() {
            return Ok(());
        }
        tx.execute(
            "UPDATE revisions SET semantic=?2 WHERE id=?1",
            params![id.get(), semantic.as_str()],
        )
        .map_err(sql)?;
        tx.commit()
            .map_err(|error| failure(error, StoreError::extract_commit).into())
    }
}
