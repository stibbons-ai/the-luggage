use std::{
    cell::{Cell, RefCell},
    collections::BTreeSet,
    time::Instant,
};

use luggage_application::{
    EmbedError, Embedder, IndexBatch, IndexCursor, IndexError, Indexing, MAX_EMBEDDING_TOKENS,
    MissingPoints, Point, PointId, SemanticMemory, SemanticStore, SemanticStoreError, VectorError,
    VectorMatch, VectorReadError, VectorSearch, VectorStore,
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
    fn mark_semantic_ready(
        &self,
        _: luggage_application::RevisionAttempt,
    ) -> Result<(), SemanticStoreError> {
        Ok(())
    }
    fn mark_semantic_failed(
        &self,
        _: luggage_application::RevisionAttempt,
    ) -> Result<(), SemanticStoreError> {
        Ok(())
    }
    fn semantic_is_pending(&self, _: RevisionId) -> Result<bool, SemanticStoreError> {
        Ok(true)
    }

    fn has_ready_memories(&self) -> Result<bool, SemanticStoreError> {
        Ok(false)
    }
}

struct Sections<'a> {
    text: &'a [&'a str],
    hash: u8,
    stop: usize,
}

impl SemanticStore for Sections<'_> {
    fn pending_memory(
        &self,
        _: RevisionId,
        position: u64,
        offset: usize,
        max_bytes: usize,
    ) -> Result<Option<SemanticMemory>, SemanticStoreError> {
        let position = position as usize;
        Ok(self.text[..self.stop].get(position).map(|text| {
            let end = text.floor_char_boundary((offset + max_bytes).min(text.len()));
            SemanticMemory {
                key: SourceKey::new("note".into()).unwrap(),
                hash: ContentHash::new([self.hash; 32]),
                heading: None,
                text: text[offset..end].to_owned(),
                end_of_memory: end == text.len(),
            }
        }))
    }

    fn mark_semantic_ready(
        &self,
        _: luggage_application::RevisionAttempt,
    ) -> Result<(), SemanticStoreError> {
        Ok(())
    }

    fn mark_semantic_failed(
        &self,
        _: luggage_application::RevisionAttempt,
    ) -> Result<(), SemanticStoreError> {
        Ok(())
    }

    fn semantic_is_pending(&self, _: RevisionId) -> Result<bool, SemanticStoreError> {
        Ok(true)
    }

    fn has_ready_memories(&self) -> Result<bool, SemanticStoreError> {
        Ok(false)
    }
}

struct Embed {
    limit: Cell<usize>,
    calls: Cell<usize>,
    inputs: RefCell<Vec<String>>,
    batch_limit: Option<usize>,
}

impl Embed {
    fn new(limit: usize) -> Self {
        Self {
            limit: Cell::new(limit),
            calls: Cell::new(0),
            inputs: RefCell::default(),
            batch_limit: None,
        }
    }
}
impl Embedder for Embed {
    fn embed_query(&self, _: &str, _: Instant) -> Result<Vec<f32>, EmbedError> {
        unreachable!("indexing only")
    }

    fn count_tokens(&self, input: &str) -> Result<usize, EmbedError> {
        Ok(input.len())
    }
    fn embed(&self, inputs: &[&str]) -> Result<Vec<Vec<f32>>, EmbedError> {
        self.calls.set(self.calls.get() + 1);
        if inputs.iter().any(|input| input.len() > self.limit.get()) {
            return Err(EmbedError::ContextLimit);
        }
        if self
            .batch_limit
            .is_some_and(|limit| inputs.iter().map(|input| input.len()).sum::<usize>() > limit)
        {
            return Err(EmbedError::Timeout);
        }
        self.inputs
            .borrow_mut()
            .extend(inputs.iter().map(|input| (*input).to_owned()));
        Ok(inputs
            .iter()
            .map(|input| vec![input.len() as f32, 0.0])
            .collect())
    }
}

#[derive(Default)]
struct Points {
    written: RefCell<Vec<(usize, usize, PointId)>>,
    upserted_vectors: RefCell<Vec<(u64, Vec<f32>)>>,
    lost_ack: Cell<bool>,
    losses: Cell<u64>,
    absent: Cell<bool>,
    lookups: Cell<usize>,
    fail_empty_lookup: Cell<bool>,
}
impl Points {
    fn lose_collection(&self) {
        self.written.borrow_mut().clear();
        self.absent.set(true);
    }
}

impl VectorStore for Points {
    fn search(&self, _: VectorSearch<'_>, _: Instant) -> Result<Vec<VectorMatch>, VectorError> {
        unreachable!("indexing only")
    }

    fn missing(&self, ids: &[PointId]) -> Result<MissingPoints, VectorReadError> {
        self.lookups.set(self.lookups.get() + 1);
        if ids.is_empty() && self.fail_empty_lookup.replace(false) {
            return Err(VectorError::Connect.into());
        }
        if self.absent.replace(false) {
            self.losses.set(self.losses.get() + 1);
        }
        let points = self.written.borrow();
        Ok(MissingPoints {
            ids: ids
                .iter()
                .copied()
                .filter(|id| !points.iter().any(|point| point.2 == *id))
                .collect(),
            losses: self.losses.get(),
        })
    }
    fn upsert(&self, points: &[Point]) -> Result<(), VectorError> {
        self.written.borrow_mut().extend(
            points
                .iter()
                .map(|point| (point.payload.start, point.payload.end, point.id)),
        );
        self.upserted_vectors.borrow_mut().extend(
            points
                .iter()
                .map(|point| (point.payload.position, point.vector.clone())),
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

fn index_batch(
    indexing: &Indexing<'_>,
    revision: RevisionId,
    start: IndexCursor,
) -> Result<IndexBatch, IndexError> {
    indexing.index_batch(revision, start, |_| Ok(()))
}

#[test]
fn overflow_and_lost_ack_do_not_change_the_chunk_plan() {
    let store = Store("Grüße aus Köln.\n\n".repeat(2500));
    let embed = Embed::new(600);
    let points = Points::default();
    let indexing = Indexing::new(&store, &embed, &points, model());
    let revision = RevisionId::new(1).unwrap();
    assert!(matches!(
        index_batch(&indexing, revision, IndexCursor::default()),
        Err(IndexError::Embed(EmbedError::ContextLimit))
    ));
    assert!(points.written.borrow().is_empty());

    embed.limit.set(2048);
    points.lost_ack.set(true);
    assert!(matches!(
        index_batch(&indexing, revision, IndexCursor::default()),
        Err(IndexError::Upsert(VectorError::Timeout))
    ));
    let saved = points.written.borrow().clone();
    assert_eq!(saved.len(), 1);
    embed.limit.set(4096);
    let calls = embed.calls.get();
    let IndexBatch::More(mut cursor) =
        index_batch(&indexing, revision, IndexCursor::default()).unwrap()
    else {
        panic!("expected a second batch")
    };
    assert_eq!(*points.written.borrow(), saved);
    assert_eq!(embed.calls.get(), calls);
    while let IndexBatch::More(next) = index_batch(&indexing, revision, cursor).unwrap() {
        cursor = next;
    }
    let written = points.written.borrow();
    let mut previous = 0;
    for (start, end, _) in written.iter().copied() {
        assert!(store.0[previous..start].trim().is_empty());
        assert!(end > start && end - start <= 2048);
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
    let embed = Embed::new(2048);
    let points = Points::default();
    let indexing = Indexing::new(&store, &embed, &points, model());
    let revision = RevisionId::new(1).unwrap();
    let mut cursor = IndexCursor::default();
    while let IndexBatch::More(next) = index_batch(&indexing, revision, cursor).unwrap() {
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
fn peer_errors_keep_their_distinct_diagnostic_context_and_effect() {
    use luggage_domain::{DomainError, ErrorCode, Retryability};

    let assert_mapping = |error: DomainError, code, operation, cause, retryability, effect| {
        assert_eq!(
            (
                error.code,
                error.operation,
                error.cause,
                error.retryability,
                error.effect
            ),
            (code, operation, cause, retryability, effect)
        );
    };
    for (error, cause, retryability) in [
        (
            EmbedError::Connect,
            "embedding_connect",
            Retryability::Retryable,
        ),
        (
            EmbedError::Timeout,
            "embedding_timeout",
            Retryability::Retryable,
        ),
        (
            EmbedError::Transport,
            "embedding_transport",
            Retryability::Retryable,
        ),
        (EmbedError::Http, "embedding_http", Retryability::Retryable),
        (
            EmbedError::ReplyTooLarge,
            "embedding_reply_too_large",
            Retryability::Retryable,
        ),
        (
            EmbedError::ReplyTruncated,
            "embedding_reply_truncated",
            Retryability::Retryable,
        ),
        (
            EmbedError::ReplyInvalid,
            "embedding_reply_invalid",
            Retryability::Retryable,
        ),
        (
            EmbedError::ModelMissing,
            "embedding_model_missing",
            Retryability::Retryable,
        ),
        (
            EmbedError::ModelDigest,
            "embedding_digest_mismatch",
            Retryability::Retryable,
        ),
        (
            EmbedError::VectorCount,
            "embedding_vector_count",
            Retryability::Retryable,
        ),
        (
            EmbedError::VectorDimensions,
            "embedding_vector_dimensions",
            Retryability::Retryable,
        ),
        (
            EmbedError::VectorNonFinite,
            "embedding_vector_non_finite",
            Retryability::Retryable,
        ),
        (
            EmbedError::Tokenizer,
            "embedding_tokenizer",
            Retryability::Retryable,
        ),
        (
            EmbedError::ContextLimit,
            "embedding_context_limit",
            Retryability::Retryable,
        ),
        (
            EmbedError::InputRefused,
            "embedding_input_refused",
            Retryability::Retryable,
        ),
        (
            EmbedError::Unsplittable,
            "embedding_input_unsplittable",
            Retryability::Permanent,
        ),
    ] {
        assert_mapping(
            error.into(),
            ErrorCode::EmbeddingFailed,
            "embed",
            cause,
            retryability,
            EffectStatus::NotApplied,
        );
    }
    for (error, cause, write_effect) in [
        (
            VectorError::Connect,
            "vector_connect",
            EffectStatus::NotApplied,
        ),
        (
            VectorError::Timeout,
            "vector_timeout",
            EffectStatus::Unknown,
        ),
        (
            VectorError::Transport,
            "vector_transport",
            EffectStatus::Unknown,
        ),
        (VectorError::Http, "vector_http", EffectStatus::Unknown),
        (
            VectorError::ReplyTooLarge,
            "vector_reply_too_large",
            EffectStatus::Unknown,
        ),
        (
            VectorError::ReplyTruncated,
            "vector_reply_truncated",
            EffectStatus::Unknown,
        ),
        (
            VectorError::ReplyInvalid,
            "vector_reply_invalid",
            EffectStatus::Unknown,
        ),
        (
            VectorError::CollectionMismatch,
            "vector_collection_mismatch",
            EffectStatus::Unknown,
        ),
        (
            VectorError::CollectionCreating,
            "vector_collection_creating",
            EffectStatus::Unknown,
        ),
        (
            VectorError::Acknowledged,
            "vector_acknowledged_only",
            EffectStatus::Unknown,
        ),
        (
            VectorError::WaitTimeout,
            "vector_wait_timeout",
            EffectStatus::Unknown,
        ),
    ] {
        assert_mapping(
            VectorReadError::from(error).into(),
            ErrorCode::VectorStoreFailed,
            "vector_missing",
            cause,
            Retryability::Retryable,
            EffectStatus::NotApplied,
        );
        assert_mapping(
            error.into(),
            ErrorCode::VectorStoreFailed,
            "vector_upsert",
            cause,
            Retryability::Retryable,
            write_effect,
        );
    }
    for effect in [EffectStatus::Unknown, EffectStatus::Applied] {
        assert_mapping(
            VectorReadError {
                error: VectorError::Transport,
                effect,
            }
            .into(),
            ErrorCode::VectorStoreFailed,
            "vector_missing",
            "vector_transport",
            Retryability::Retryable,
            effect,
        );
    }
}

#[test]
fn lost_ack_is_reconciled_without_a_second_embedding_or_upsert() {
    let store = Store("this is the actual text".into());
    let embed = Embed::new(4096);
    let points = Points::default();
    points.lost_ack.set(true);
    let indexing = Indexing::new(&store, &embed, &points, model());
    let revision = RevisionId::new(1).unwrap();
    let error = index_batch(&indexing, revision, IndexCursor::default()).unwrap_err();
    assert_eq!(
        luggage_domain::DomainError::from(error).effect,
        EffectStatus::Unknown
    );
    assert_eq!(
        index_batch(&indexing, revision, IndexCursor::default()).unwrap(),
        IndexBatch::Done
    );
    assert_eq!(embed.calls.get(), 1);
    assert_eq!(points.written.borrow().len(), 1);
}

#[test]
fn chunk_boundaries_prefer_structure_and_preserve_every_non_whitespace_byte() {
    let revision = RevisionId::new(1).unwrap();
    for (separators, first_end) in [
        (vec![(1000, "\n\n"), (1200, "\n"), (1300, " ")], 1002),
        (vec![(1000, "\r\n\r\n"), (1200, "\n")], 1004),
        (vec![(1000, "\n"), (1200, ". ")], 1001),
        (vec![(1000, ". "), (1200, " ")], 1001),
        (vec![(1000, " ")], 1001),
        (vec![], 1500),
        (vec![(600, "\n\n")], 1500),
    ] {
        let mut text = "a".repeat(3000);
        for (start, separator) in separators {
            text.replace_range(start..start + separator.len(), separator);
        }
        let store = Store(text);
        let embed = Embed::new(2048);
        let points = Points::default();
        let indexing = Indexing::new(&store, &embed, &points, model());
        let mut cursor = IndexCursor::default();
        while let IndexBatch::More(next) = index_batch(&indexing, revision, cursor).unwrap() {
            cursor = next;
        }
        let points = points.written.borrow();
        assert_eq!(points[0].1, first_end);
        let inputs = embed.inputs.borrow();
        let mut previous = 0;
        for (i, ((start, end, _), input)) in points.iter().zip(inputs.iter()).enumerate() {
            assert!(store.0[previous..*start].trim().is_empty());
            let context = if i == 0 {
                "note\n\n"
            } else {
                "note\nheading\n\n"
            };
            assert_eq!(input.strip_prefix(context).unwrap(), &store.0[*start..*end]);
            previous = *end;
        }
        assert_eq!(previous, store.0.len());
    }

    let store = Store(format!("{}tail", " ".repeat(8192)));
    let embed = Embed::new(2048);
    let points = Points::default();
    assert_eq!(
        Indexing::new(&store, &embed, &points, model())
            .index_batch(revision, IndexCursor::default(), |_| Ok(()))
            .unwrap(),
        IndexBatch::Done
    );
    assert_eq!(embed.inputs.borrow().len(), 1);
    let points = points.written.borrow();
    assert_eq!((points[0].0, points[0].1), (8192, 8196));
}

#[test]
fn chunk_boundaries_fall_back_by_token_density_without_losing_content() {
    struct DenseEmbed;
    impl Embedder for DenseEmbed {
        fn embed_query(&self, _: &str, _: Instant) -> Result<Vec<f32>, EmbedError> {
            unreachable!("indexing only")
        }

        fn count_tokens(&self, input: &str) -> Result<usize, EmbedError> {
            let light = input.bytes().filter(|&b| b == b'a').count();
            Ok(light.div_ceil(32)
                + 3 * input.chars().filter(|c| matches!(c, 'x' | '界')).count()
                + 16)
        }

        fn embed(&self, inputs: &[&str]) -> Result<Vec<Vec<f32>>, EmbedError> {
            for input in inputs {
                assert!(self.count_tokens(input).unwrap() <= MAX_EMBEDDING_TOKENS);
            }
            Ok(vec![vec![1.0, 0.0]; inputs.len()])
        }
    }

    let uneven = |separators: &[(usize, &str)]| {
        let mut text = format!("{}{}", "a".repeat(950), "x".repeat(2050));
        for &(start, separator) in separators {
            text.replace_range(start..start + separator.len(), separator);
        }
        text
    };
    let revision = RevisionId::new(1).unwrap();
    for (case, text, first_end) in [
        (
            "line",
            uneven(&[(900, "\n\n"), (1300, "\n"), (1400, " ")]),
            1301,
        ),
        ("space", uneven(&[(900, ". "), (1300, " ")]), 1301),
        (
            "dense prefix",
            format!(
                "{}\n\n{}{}",
                "x".repeat(500),
                "a".repeat(998),
                "x".repeat(1500)
            ),
            502,
        ),
        ("character", "界".repeat(1001), 1500),
        ("CJK sentence", uneven(&[(1300, "。"), (1400, " ")]), 1303),
        (
            "byte window",
            format!("{}\n\n{}", "a".repeat(8000), "a".repeat(1000)),
            8002,
        ),
    ] {
        let store = Store(text);
        let points = Points::default();
        let indexing = Indexing::new(&store, &DenseEmbed, &points, model());
        let mut cursor = IndexCursor::default();
        while let IndexBatch::More(next) = index_batch(&indexing, revision, cursor).unwrap() {
            cursor = next;
        }
        let points = points.written.borrow();
        assert_eq!(points[0].1, first_end, "{case}");
        let mut previous = 0;
        for &(start, end, _) in points.iter() {
            assert!(end > start, "{case}");
            assert!(store.0[previous..start].trim().is_empty(), "{case}");
            assert!(store.0.is_char_boundary(end), "{case}");
            previous = end;
        }
        assert!(store.0[previous..].trim().is_empty(), "{case}");
    }
}

#[test]
fn token_limited_peer_indexes_every_chunk_without_changing_point_ids() {
    let full = "x".repeat(MAX_EMBEDDING_TOKENS - "note\n\n".len());
    let text = [full.as_str(), &full, &full, "short A", "short B"];
    let store = Sections {
        text: &text,
        hash: 1,
        stop: text.len(),
    };
    let embed = Embed {
        batch_limit: Some(MAX_EMBEDDING_TOKENS),
        ..Embed::new(MAX_EMBEDDING_TOKENS)
    };
    let points = Points::default();
    let revision = RevisionId::new(1).unwrap();
    let indexing = Indexing::new(&store, &embed, &points, model());
    let mut cursor = IndexCursor::default();
    for position in 1..=3 {
        let next = IndexCursor {
            position,
            offset: 0,
            losses: Some(0),
        };
        assert_eq!(
            index_batch(&indexing, revision, cursor).unwrap(),
            IndexBatch::More(next)
        );
        cursor = next;
    }
    assert_eq!(
        index_batch(&indexing, revision, cursor).unwrap(),
        IndexBatch::Done
    );
    assert_eq!(embed.calls.get(), 4);
    assert_eq!(
        *embed.inputs.borrow(),
        text.map(|section| format!("note\n\n{section}"))
    );
    assert_eq!(points.written.borrow().len(), text.len());

    let singles = Points::default();
    for position in 0..text.len() {
        let single = Sections {
            stop: position + 1,
            ..store
        };
        assert_eq!(
            Indexing::new(&single, &embed, &singles, model())
                .index_batch(
                    revision,
                    IndexCursor {
                        position: position as u64,
                        ..IndexCursor::default()
                    },
                    |_| Ok(()),
                )
                .unwrap(),
            IndexBatch::Done
        );
    }
    assert_eq!(*points.written.borrow(), *singles.written.borrow());
}

#[test]
fn collection_recreated_by_another_caller_restarts_the_revision() {
    let full = "x".repeat(MAX_EMBEDDING_TOKENS - "note\n\n".len());
    let text = [full.as_str(), &full, &full, "last"];
    let store = Sections {
        text: &text,
        hash: 1,
        stop: text.len(),
    };
    let embed = Embed::new(MAX_EMBEDDING_TOKENS);
    let revision = RevisionId::new(1).unwrap();
    let run = |points: &Points, lose_after| {
        let indexing = Indexing::new(&store, &embed, points, model());
        let mut cursor = IndexCursor::default();
        for batch in 1..=text.len() * 2 {
            match index_batch(&indexing, revision, cursor).unwrap() {
                IndexBatch::More(next) => cursor = next,
                IndexBatch::Done => return,
            }
            if batch == lose_after {
                points.lose_collection();
                // Another caller opens the replacement collection before this revision looks again.
                points.missing(&[]).unwrap();
            }
        }
        panic!("indexing did not finish");
    };
    let expected = Points::default();
    run(&expected, 0);
    assert_eq!(expected.written.borrow().len(), text.len());

    for lose_after in [1, 2] {
        let points = Points::default();
        run(&points, lose_after);
        assert_eq!(
            *points.written.borrow(),
            *expected.written.borrow(),
            "lost after batch {lose_after}"
        );
    }
}

#[test]
fn final_collection_check_restarts_after_loss() {
    let full = "x".repeat(MAX_EMBEDDING_TOKENS - "note\n\n".len());
    let revision = RevisionId::new(1).unwrap();
    let embed = Embed::new(MAX_EMBEDDING_TOKENS);
    for case in [
        "before final write",
        "final points already found",
        "blank closing batch",
    ] {
        let sections = [full.as_str(), "last"];
        // The first call visits at most 16 windows; the last blank needs a closing call.
        let mut blank_tail = vec!["first", "last"];
        blank_tail.resize(17, " ");
        let text = if case == "blank closing batch" {
            blank_tail.as_slice()
        } else {
            &sections
        };
        let store = Sections {
            text,
            hash: 1,
            stop: text.len(),
        };
        let points = Points::default();
        let indexing = Indexing::new(&store, &embed, &points, model());
        let start = IndexCursor::default();
        let IndexBatch::More(last) = index_batch(&indexing, revision, start).unwrap() else {
            panic!("expected closing batch: {case}");
        };
        let recreate = || {
            points.lose_collection();
            points.missing(&[]).unwrap();
        };
        if case == "final points already found" {
            assert_eq!(
                index_batch(&indexing, revision, last).unwrap(),
                IndexBatch::Done
            );
        } else if case == "blank closing batch" {
            assert_eq!(points.written.borrow().len(), 2);
            recreate();
        }
        assert_eq!(
            indexing
                .index_batch(revision, last, |_| {
                    assert_ne!(case, "blank closing batch", "no point lookup expected");
                    recreate();
                    Ok(())
                })
                .unwrap(),
            IndexBatch::More(start),
            "{case}"
        );

        let IndexBatch::More(last) = index_batch(&indexing, revision, start).unwrap() else {
            panic!("expected closing batch on replay: {case}");
        };
        assert_eq!(
            index_batch(&indexing, revision, last).unwrap(),
            IndexBatch::Done
        );
        let written = points.written.borrow();
        assert_eq!(written.len(), 2, "{case}");
        assert_eq!(
            written.iter().map(|point| point.1).collect::<BTreeSet<_>>(),
            BTreeSet::from([text[0].len(), text[1].len()]),
            "{case}"
        );
    }
}

#[test]
fn final_collection_check_outage_retries_without_embedding_or_upserting_again() {
    let store = Store("one memory".into());
    let embed = Embed::new(MAX_EMBEDDING_TOKENS);
    let points = Points::default();
    let indexing = Indexing::new(&store, &embed, &points, model());
    let revision = RevisionId::new(1).unwrap();
    let cursor = IndexCursor::default();
    points.fail_empty_lookup.set(true);
    assert!(matches!(
        index_batch(&indexing, revision, cursor),
        Err(IndexError::Missing(VectorReadError {
            error: VectorError::Connect,
            effect: EffectStatus::NotApplied,
        }))
    ));
    assert_eq!(points.written.borrow().len(), 1);
    assert_eq!(
        index_batch(&indexing, revision, cursor).unwrap(),
        IndexBatch::Done
    );
    assert_eq!(embed.calls.get(), 1);
    assert_eq!(points.written.borrow().len(), 1);
}

#[test]
fn empty_revision_finishes_without_a_vector_store_call() {
    let store = Sections {
        text: &[],
        hash: 1,
        stop: 0,
    };
    let embed = Embed::new(MAX_EMBEDDING_TOKENS);
    let points = Points::default();
    let indexing = Indexing::new(&store, &embed, &points, model());
    assert_eq!(
        index_batch(
            &indexing,
            RevisionId::new(1).unwrap(),
            IndexCursor::default()
        )
        .unwrap(),
        IndexBatch::Done
    );
    assert_eq!(points.lookups.get(), 0);
    assert!(points.written.borrow().is_empty());
}

#[test]
fn equal_text_in_different_revisions_and_positions_has_distinct_points() {
    let embed = Embed::new(MAX_EMBEDDING_TOKENS);
    let points = Points::default();
    for hash in [1, 2] {
        let store = Sections {
            text: &["same", "same"],
            hash,
            stop: 2,
        };
        assert_eq!(
            Indexing::new(&store, &embed, &points, model())
                .index_batch(
                    RevisionId::new(i64::from(hash)).unwrap(),
                    IndexCursor::default(),
                    |_| Ok(()),
                )
                .unwrap(),
            IndexBatch::Done
        );
    }
    let ids: BTreeSet<_> = points
        .written
        .borrow()
        .iter()
        .map(|point| point.2)
        .collect();
    assert_eq!(ids.len(), 4);
}

#[test]
fn partial_batch_replays_only_the_missing_input_and_point() {
    let store = Sections {
        text: &["first", "missing", "last"],
        hash: 1,
        stop: 3,
    };
    let embed = Embed::new(MAX_EMBEDDING_TOKENS);
    let points = Points::default();
    let indexing = Indexing::new(&store, &embed, &points, model());
    let revision = RevisionId::new(1).unwrap();
    let run = || index_batch(&indexing, revision, IndexCursor::default()).unwrap();
    assert_eq!(run(), IndexBatch::Done);
    assert_eq!(embed.calls.get(), 1);
    assert_eq!(
        *points.upserted_vectors.borrow(),
        [
            (0, vec![11.0, 0.0]),
            (1, vec![13.0, 0.0]),
            (2, vec![10.0, 0.0])
        ]
    );
    let mut expected = points.written.borrow().clone();
    assert_eq!(expected.len(), 3);
    points.written.borrow_mut().remove(1);
    let lost = expected.remove(1);
    expected.push(lost);
    embed.inputs.borrow_mut().clear();
    points.upserted_vectors.borrow_mut().clear();
    assert_eq!(run(), IndexBatch::Done);
    assert_eq!(*embed.inputs.borrow(), ["note\n\nmissing"]);
    assert_eq!(*points.written.borrow(), expected);
    assert_eq!(*points.upserted_vectors.borrow(), [(1, vec![13.0, 0.0])]);
}

#[test]
fn malformed_embeddings_from_a_port_never_reach_upsert() {
    struct Faulty(Vec<Vec<f32>>);
    impl Embedder for Faulty {
        fn embed_query(&self, _: &str, _: Instant) -> Result<Vec<f32>, EmbedError> {
            unreachable!("indexing only")
        }

        fn count_tokens(&self, input: &str) -> Result<usize, EmbedError> {
            Ok(input.len())
        }
        fn embed(&self, _: &[&str]) -> Result<Vec<Vec<f32>>, EmbedError> {
            Ok(self.0.clone())
        }
    }

    let store = Store("note".into());
    let revision = RevisionId::new(1).unwrap();
    for (response, expected) in [
        (vec![], EmbedError::VectorCount),
        (vec![vec![0.0]], EmbedError::VectorDimensions),
        (vec![vec![f32::NAN, 1.0]], EmbedError::VectorNonFinite),
    ] {
        let points = Points::default();
        let faulty = Faulty(response);
        assert!(matches!(
            index_batch(&Indexing::new(&store, &faulty, &points, model()), revision, IndexCursor::default()),
            Err(luggage_application::IndexError::Embed(error)) if error == expected
        ));
        assert!(points.written.borrow().is_empty());
    }
}
