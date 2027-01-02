use std::time::Instant;

use luggage_application::{
    RankedMemory, SEARCH_CANDIDATES, SearchStore, StoreError, StoreFailure, VectorMatch,
};
use luggage_domain::{
    ContentHash, MatchMethod, MemoryId, SearchFilters, SearchHit, SearchLimit, SearchQuery,
    SourceKey, SourceType, VaultName,
};
use rusqlite::{DatabaseName, Transaction, named_params, params};

use crate::{SqliteStore, failure};

const FILTERS: &str = "(:source IS NULL OR s.key=:source)
    AND (:type IS NULL OR s.type=:type)
    AND (:from IS NULL OR r.recorded_at_unix_ms>=:from)
    AND (:until IS NULL OR r.recorded_at_unix_ms<:until)";
macro_rules! active_part {
    () => {
        "(active.id IS NOT NULL AND (r.id=active.id OR (s.type='session' AND r.id<active.id)))"
    };
}

const ACTIVE_PART: &str = active_part!();
const BROKEN_MEMORY: &str = concat!(
    "(m.id IS NULL OR r.id IS NULL OR s.id IS NULL
    OR (r.lexical IS NOT 'ready' AND (r.lexical IS NOT 'pending' OR ",
    active_part!(),
    "))
    OR (active.id IS NULL AND (s.active_revision_id IS NOT NULL
                              OR (s.type IS NOT 'session' AND r.lexical IS NOT 'pending')))
    OR (active.id IS NOT NULL AND active.lexical IS NOT 'ready'))"
);

macro_rules! filter_params {
    ($filters:expr $(, $name:literal : $value:expr)* $(,)?) => {
        named_params! {
            ":source": $filters.source().map(SourceKey::as_str),
            ":type": $filters.source_type().map(SourceType::as_str),
            ":from": $filters.recorded_from(),
            ":until": $filters.recorded_until(),
            $($name: $value,)*
        }
    };
}

fn search_error(error: rusqlite::Error) -> StoreError {
    if error.sqlite_error_code() == Some(rusqlite::ErrorCode::OperationInterrupted) {
        return StoreError::search(StoreFailure::Deadline)
            .with_diagnostic_code(error.sqlite_error().map(|error| error.extended_code));
    }
    failure(error, StoreError::search)
}

fn corrupt() -> StoreError {
    StoreError::search(StoreFailure::Corrupt)
}

impl SqliteStore {
    fn search_snapshot<T>(
        &self,
        deadline: Instant,
        read: impl FnOnce(&Transaction<'_>) -> Result<T, StoreError>,
    ) -> Result<T, StoreError> {
        let mut db = self
            .search
            .lock()
            .map_err(|_| StoreError::search(StoreFailure::Other))?;
        if Instant::now() >= deadline {
            return Err(StoreError::search(StoreFailure::Deadline));
        }
        let tx = db.transaction().map_err(search_error)?;
        // SQLite checks between VM operations, not within one FTS5 step.
        tx.progress_handler(64, Some(move || Instant::now() >= deadline));
        let result = read(&tx);
        // Rollback clears the temporary terms; it must not be interrupted.
        tx.progress_handler(0, None::<fn() -> bool>);
        drop(tx);
        if result.is_ok() && Instant::now() >= deadline {
            return Err(StoreError::search(StoreFailure::Deadline));
        }
        result
    }
}

impl SearchStore for SqliteStore {
    fn vault_name(&self) -> &VaultName {
        &self.vault
    }

    fn lexical_candidates(
        &self,
        query: &SearchQuery,
        filters: &SearchFilters,
        deadline: Instant,
    ) -> Result<Vec<MemoryId>, StoreError> {
        self.search_snapshot(deadline, |tx| {
            let expression = lexical_expression(tx, query)?;
            if expression.is_empty() {
                return Ok(Vec::new());
            }
            let mut statement = tx.prepare(&format!(
                "SELECT memory_fts.rowid, {BROKEN_MEMORY} AS broken
                 FROM memory_fts
                 LEFT JOIN memories m ON m.id=memory_fts.rowid
                 LEFT JOIN revisions r ON r.id=m.revision_id
                 LEFT JOIN sources s ON s.id=r.source_id
                 LEFT JOIN revisions active ON active.id=s.active_revision_id AND active.source_id=s.id
                 WHERE memory_fts MATCH :expression AND (broken OR ({ACTIVE_PART} AND {FILTERS}))
                 ORDER BY broken DESC, bm25(memory_fts), s.key, r.id, m.position LIMIT :limit",
            )).map_err(search_error)?;
            let mut rows = statement.query(filter_params!(filters, ":expression": expression, ":limit": SEARCH_CANDIDATES)).map_err(search_error)?;
            let mut candidates = Vec::new();
            while let Some(row) = rows.next().map_err(search_error)? {
                let id = row.get(0).map_err(|_| corrupt())?;
                if row.get::<_, bool>(1).map_err(|_| corrupt())? {
                    // Preserve FTS's private diagnostic when its external content row is missing.
                    tx.query_row(FIRST_MATCH, params![expression, id], |row| row.get::<_, usize>(1))
                        .map_err(search_error)?;
                    return Err(corrupt());
                }
                candidates.push(MemoryId::new(id).ok_or_else(corrupt)?);
            }
            Ok(candidates)
        })
    }

    fn semantic_scope(
        &self,
        filters: &SearchFilters,
        deadline: Instant,
    ) -> Result<Vec<ContentHash>, StoreError> {
        self.search_snapshot(deadline, |tx| {
            let mut statement = tx
                .prepare(&format!(
                    "SELECT r.hash, (r.lexical IS NOT 'ready') AS broken
                 FROM sources s CROSS JOIN revision_parts r
                    ON r.revision_id=s.active_revision_id AND r.source_id=s.id
                 WHERE broken OR ({FILTERS})
                 UNION
                 SELECT NULL, 1 FROM sources s WHERE s.active_revision_id IS NOT NULL
                    AND NOT EXISTS (SELECT 1 FROM revisions r
                                    WHERE r.source_id=s.id AND r.id=s.active_revision_id)",
                ))
                .map_err(search_error)?;
            let mut rows = statement
                .query(filter_params!(filters))
                .map_err(search_error)?;
            let mut scope = Vec::new();
            while let Some(row) = rows.next().map_err(search_error)? {
                if row.get::<_, bool>(1).map_err(|_| corrupt())? {
                    return Err(corrupt());
                }
                scope.push(ContentHash::new(row.get(0).map_err(|_| corrupt())?));
            }
            Ok(scope)
        })
    }

    fn resolve_chunks(
        &self,
        chunks: &[VectorMatch],
        filters: &SearchFilters,
        deadline: Instant,
    ) -> Result<Vec<Option<MemoryId>>, StoreError> {
        if chunks.is_empty() {
            return Ok(Vec::new());
        }
        self.search_snapshot(deadline, |tx| {
            let mut statement = tx.prepare_cached(&format!(
                "SELECT m.id FROM sources s
                 JOIN revisions active ON active.id=s.active_revision_id AND active.source_id=s.id
                 JOIN revisions r ON r.source_id=s.id AND r.hash=:hash
                 JOIN memories m ON m.revision_id=r.id AND m.position=:position
                 WHERE s.key=:key AND active.lexical='ready' AND r.lexical='ready'
                    AND {ACTIVE_PART} AND {FILTERS}",
            )).map_err(search_error)?;
            chunks.iter().map(|chunk| {
                let Some(payload) = &chunk.payload else { return Ok(None); };
                let Ok(position) = i64::try_from(payload.position) else { return Ok(None); };
                let mut rows = statement.query(filter_params!(filters,
                    ":position": position, ":key": payload.key.as_str(), ":hash": payload.hash.as_bytes(),
                )).map_err(search_error)?;
                let Some(row) = rows.next().map_err(search_error)? else { return Ok(None); };
                if payload.start >= payload.end {
                    return Ok(None);
                }
                let id = MemoryId::new(row.get(0).map_err(|_| corrupt())?).ok_or_else(corrupt)?;
                let body = tx
                    .blob_open(DatabaseName::Main, "memories", "body", id.get(), true)
                    .map_err(search_error)?;
                if payload.end > body.len() {
                    return Ok(None);
                }
                let boundary = |at| -> Result<bool, StoreError> {
                    let mut byte = [0];
                    if at < body.len() {
                        body.read_at_exact(&mut byte, at).map_err(search_error)?;
                    }
                    Ok(byte[0] & 0xc0 != 0x80)
                };
                Ok((boundary(payload.start)? && boundary(payload.end)?).then_some(id))
            }).collect()
        })
    }

    fn search_hits(
        &self,
        query: &SearchQuery,
        filters: &SearchFilters,
        ranked: &[RankedMemory],
        limit: SearchLimit,
        deadline: Instant,
    ) -> Result<Vec<SearchHit>, StoreError> {
        if ranked.is_empty() {
            return Ok(Vec::new());
        }
        self.search_snapshot(deadline, |tx| {
            let expression = if ranked.iter().any(|hit| hit.lexical) { Some(lexical_expression(tx, query)?) } else { None };
            let mut first_match = tx.prepare_cached(FIRST_MATCH).map_err(search_error)?;
            let mut statement = tx.prepare_cached(&format!(
                "SELECT s.key, r.hash, s.type, r.recorded_at_unix_ms, m.heading, m.position, m.body,
                        {BROKEN_MEMORY} AS broken, ({ACTIVE_PART} AND {FILTERS}) AS eligible
                 FROM memories m
                 LEFT JOIN revisions r ON r.id=m.revision_id
                 LEFT JOIN sources s ON s.id=r.source_id
                 LEFT JOIN revisions active ON active.id=s.active_revision_id AND active.source_id=s.id
                 WHERE m.id=:id",
            )).map_err(search_error)?;
            let mut hits = Vec::with_capacity(ranked.len().min(limit.get()));
            for hit in ranked {
                let id = hit.id.get();
                let mut rows = statement.query(filter_params!(filters, ":id": id)).map_err(search_error)?;
                let row = rows.next().map_err(search_error)?.ok_or_else(corrupt)?;
                if row.get::<_, bool>(7).map_err(|_| corrupt())? { return Err(corrupt()); }
                if !row.get::<_, bool>(8).map_err(|_| corrupt())? { continue; }
                let text = row.get_ref(6).and_then(|v| Ok(v.as_str()?)).map_err(|_| corrupt())?;
                let size = SearchHit::MAX_EXCERPT_BYTES;
                let start = if hit.lexical {
                    let first: usize = first_match.query_row(params![expression, id], |row| row.get(1)).map_err(search_error)?;
                    if first >= text.len() || !text.is_char_boundary(first) { return Err(corrupt()); }
                    text.ceil_char_boundary(first.saturating_sub(size / 4).min(text.len().saturating_sub(size)))
                } else {
                    let start = hit.semantic_start.ok_or_else(corrupt)?;
                    if start >= text.len() || !text.is_char_boundary(start) { return Err(corrupt()); }
                    start
                };
                let end = text.floor_char_boundary((start + size).min(text.len()));
                let heading = row.get_ref(4).and_then(|value| Ok(value.as_str_or_null()?)).map_err(|_| corrupt())?
                    .map(|heading| heading[..heading.floor_char_boundary(SearchHit::MAX_HEADING_BYTES)].to_owned());
                hits.push(SearchHit {
                    key: SourceKey::new(row.get(0).map_err(|_| corrupt())?).ok_or_else(corrupt)?,
                    hash: ContentHash::new(row.get(1).map_err(|_| corrupt())?),
                    source_type: row.get_ref(2).ok().and_then(|v| v.as_str().ok()).and_then(SourceType::parse).ok_or_else(corrupt)?,
                    recorded_at_unix_ms: row.get(3).map_err(|_| corrupt())?,
                    heading,
                    position: row.get(5).map_err(|_| corrupt())?,
                    excerpt: text[start..end].to_owned(),
                    match_methods: [hit.lexical.then_some(MatchMethod::Lexical), hit.semantic_start.map(|_| MatchMethod::Semantic)].into_iter().flatten().collect(),
                });
                if hits.len() == limit.get() { break; }
            }
            Ok(hits)
        })
    }
}

const FIRST_MATCH: &str = "SELECT body, luggage_first_match(memory_fts)
    FROM memory_fts WHERE memory_fts MATCH ?1 AND memory_fts.rowid=?2";

fn lexical_expression(tx: &Transaction<'_>, query: &SearchQuery) -> Result<String, StoreError> {
    let terms = query.as_str().split_whitespace().collect::<Vec<_>>();
    {
        let mut insert = tx
            .prepare_cached("INSERT INTO temp.search_terms(rowid, term) VALUES (?1, ?2)")
            .map_err(search_error)?;
        for (position, term) in terms.iter().enumerate() {
            insert
                .execute(params![position + 1, term])
                .map_err(search_error)?;
        }
    }
    let mut expression = String::new();
    let mut stmt = tx
        .prepare_cached(
            "SELECT min(doc), max(token_count) FROM (
            SELECT doc, count(*) AS token_count,
                   group_concat(term, ' ' ORDER BY offset) AS tokens
            FROM temp.search_tokens GROUP BY doc
        ) GROUP BY tokens ORDER BY min(doc)",
        )
        .map_err(search_error)?;
    let mut tokens = stmt.query([]).map_err(search_error)?;
    while let Some(token) = tokens.next().map_err(search_error)? {
        if token.get::<_, usize>(1).map_err(search_error)? > SearchQuery::MAX_TOKENS_PER_PHRASE {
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
    Ok(expression)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{sync::mpsc, thread, time::Duration};

    #[test]
    fn expired_search_waiter_does_not_enter_the_transaction() {
        let dir = tempfile::tempdir().unwrap();
        let model = luggage_domain::EmbeddingModel::new(
            "model",
            "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            2,
            "",
            "",
        )
        .unwrap();
        let (store, _) = SqliteStore::open(
            &dir.path().join("vault"),
            VaultName::new("work".into()).unwrap(),
            model,
        )
        .unwrap();
        thread::scope(|scope| {
            let held = store.search.lock().unwrap();
            let (entered, waiting) = mpsc::channel();
            let store = &store;
            let waiter = scope.spawn(move || {
                let deadline = Instant::now();
                entered.send(()).unwrap();
                let result = store
                    .search_snapshot::<()>(deadline, |_| panic!("expired waiter entered SQLite"));
                assert_eq!(
                    luggage_domain::DomainError::from(result.unwrap_err()).cause,
                    "operation_deadline"
                );
            });
            waiting.recv().unwrap();
            drop(held);
            waiter.join().unwrap();
        });
        let deadline = || Instant::now() + Duration::from_secs(1);
        let interrupted = store.search_snapshot(deadline(), |tx| {
            tx.progress_handler(1, Some(|| true));
            tx.query_row("SELECT 1", [], |row| row.get::<_, i64>(0))
                .map_err(search_error)
        });
        let error = luggage_domain::DomainError::from(interrupted.unwrap_err());
        assert_eq!(error.cause, "operation_deadline");
        assert_eq!(error.diagnostic_code, Some(rusqlite::ffi::SQLITE_INTERRUPT));
        assert!(
            store
                .semantic_scope(&SearchFilters::default(), deadline())
                .unwrap()
                .is_empty()
        );
    }
}
