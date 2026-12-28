use std::{
    cell::{Cell, RefCell},
    collections::BTreeSet,
};

use luggage_application::{
    EmbedError, Embedder, IndexBatch, IndexCursor, Indexing, Point, PointId, SemanticMemory,
    SemanticStore, SemanticStoreError, VectorError, VectorReadError, VectorStore,
};
use luggage_domain::{ContentHash, EffectStatus, EmbeddingModel, RevisionId, SourceKey};

struct Store(String);

impl SemanticStore for Store {
    fn pending_memory(
        &self,
        _: RevisionId,
        position: u64,
        offset: usize,
        max_bytes: usize,
    ) -> Result<Option<SemanticMemory>, SemanticStoreError> {
        Ok((position == 0).then(|| {
            let end = self
                .0
                .floor_char_boundary((offset + max_bytes).min(self.0.len()));
            SemanticMemory {
                key: SourceKey::new("note".into()).unwrap(),
                hash: ContentHash::new([1; 32]),
                heading: Some("heading".into()),
                text: self.0[offset..end].to_owned(),
                end_of_memory: end == self.0.len(),
            }
        }))
    }
    fn mark_semantic_ready(&self, _: RevisionId) -> Result<(), SemanticStoreError> {
        Ok(())
    }
    fn mark_semantic_failed(&self, _: RevisionId) -> Result<(), SemanticStoreError> {
        Ok(())
    }
    fn semantic_is_pending(&self, _: RevisionId) -> Result<bool, SemanticStoreError> {
        Ok(true)
    }
}

struct Embed {
    limit: usize,
    calls: Cell<usize>,
}
impl Embedder for Embed {
    fn count_tokens(&self, input: &str) -> Result<usize, EmbedError> {
        Ok(input.len())
    }
    fn embed(&self, inputs: &[&str]) -> Result<Vec<Vec<f32>>, EmbedError> {
        self.calls.set(self.calls.get() + 1);
        if inputs.iter().any(|input| input.len() > self.limit) {
            return Err(EmbedError::ContextLimit);
        }
        Ok(vec![vec![1.0, 0.0]; inputs.len()])
    }
}

#[derive(Default)]
struct Points {
    written: RefCell<Vec<(usize, usize, PointId)>>,
    lost_ack: Cell<bool>,
}
impl VectorStore for Points {
    fn missing(&self, ids: &[PointId]) -> Result<Vec<PointId>, VectorReadError> {
        Ok(ids
            .iter()
            .copied()
            .filter(|id| !self.written.borrow().iter().any(|point| point.2 == *id))
            .collect())
    }
    fn upsert(&self, points: &[Point]) -> Result<(), VectorError> {
        self.written.borrow_mut().extend(
            points
                .iter()
                .map(|point| (point.payload.start, point.payload.end, point.id)),
        );
        if self.lost_ack.replace(false) {
            Err(VectorError::Timeout)
        } else {
            Ok(())
        }
    }
}

fn model() -> EmbeddingModel<'static> {
    EmbeddingModel::new(
        "test:1",
        "sha256:0000000000000000000000000000000000000000000000000000000000000000",
        2,
        "",
        "",
    )
    .unwrap()
}

#[test]
fn overflow_replans_and_batch_cursor_covers_every_non_whitespace_byte() {
    let store = Store("Grüße aus Köln.\n\n".repeat(900));
    let embed = Embed {
        limit: 600,
        calls: Cell::new(0),
    };
    let points = Points::default();
    let indexing = Indexing::new(&store, &embed, &points, model());
    let revision = RevisionId::new(1).unwrap();
    let IndexBatch::More(mut cursor) = indexing
        .index_batch(revision, IndexCursor::default())
        .unwrap()
    else {
        panic!("expected a second batch")
    };
    assert_eq!(points.written.borrow().len(), 16);
    while let IndexBatch::More(next) = indexing.index_batch(revision, cursor).unwrap() {
        cursor = next;
    }
    let written = points.written.borrow();
    let mut previous = 0;
    for (start, end, _) in written.iter().copied() {
        assert!(store.0[previous..start].trim().is_empty());
        assert!(end > start && end - start < 600);
        assert!(store.0[..end].ends_with("\n\n"));
        previous = end;
    }
    assert!(store.0[previous..].trim().is_empty());
    assert_eq!(
        written.len(),
        written.iter().map(|p| p.2).collect::<BTreeSet<_>>().len()
    );
}

#[test]
fn long_utf8_line_advances_in_bounded_windows_without_losing_text() {
    let store = Store("fn gruß() { let n = \"Ko\u{308}ln 🧳\"; }".repeat(32_768));
    assert!(store.0.len() > 1024 * 1024);
    let embed = Embed {
        limit: 2048,
        calls: Cell::new(0),
    };
    let points = Points::default();
    let indexing = Indexing::new(&store, &embed, &points, model());
    let revision = RevisionId::new(1).unwrap();
    let mut cursor = IndexCursor::default();
    while let IndexBatch::More(next) = indexing.index_batch(revision, cursor).unwrap() {
        assert!(next.position > cursor.position || next.offset > cursor.offset);
        cursor = next;
    }
    let written = points.written.borrow();
    let mut previous = 0;
    for &(start, end, _) in written.iter() {
        assert!(store.0[previous..start].trim().is_empty());
        assert!(end > start && end - start <= 2048);
        previous = end;
    }
    assert!(store.0[previous..].trim().is_empty());
}

#[test]
fn vector_timeouts_preserve_read_and_write_effects() {
    use luggage_domain::{DomainError, ErrorCode, Retryability};

    let read = DomainError::from(VectorReadError(VectorError::Timeout));
    let upsert = DomainError::from(VectorError::Timeout);
    let disconnected = DomainError::from(VectorError::Connect);
    assert_eq!(read.code, ErrorCode::VectorStoreFailed);
    assert_eq!(read.retryability, Retryability::Retryable);
    assert_eq!(read.effect, EffectStatus::NotApplied);
    assert_eq!(upsert.cause, read.cause);
    assert_ne!(upsert.operation, read.operation);
    assert_eq!(upsert.effect, EffectStatus::Unknown);
    assert_eq!(disconnected.effect, EffectStatus::NotApplied);
}

#[test]
fn lost_ack_is_reconciled_without_a_second_embedding_or_upsert() {
    let store = Store("this is the actual text".into());
    let embed = Embed {
        limit: 4096,
        calls: Cell::new(0),
    };
    let points = Points::default();
    points.lost_ack.set(true);
    let indexing = Indexing::new(&store, &embed, &points, model());
    let revision = RevisionId::new(1).unwrap();
    let error = indexing
        .index_batch(revision, IndexCursor::default())
        .unwrap_err();
    assert_eq!(
        luggage_domain::DomainError::from(error).effect,
        EffectStatus::Unknown
    );
    assert_eq!(
        indexing
            .index_batch(revision, IndexCursor::default())
            .unwrap(),
        IndexBatch::Done
    );
    assert_eq!(embed.calls.get(), 1);
    assert_eq!(points.written.borrow().len(), 1);
}
