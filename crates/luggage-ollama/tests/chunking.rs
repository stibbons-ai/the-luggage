use std::{cell::RefCell, time::Instant};

use luggage_application::{
    EmbedError, Embedder, IndexBatch, IndexCursor, Indexing, MAX_EMBEDDING_TOKENS, SemanticMemory,
    SemanticStore, SemanticStoreError,
};
use luggage_contracts::{FakeSemanticStore, FakeVectorStore};
use luggage_domain::{RevisionId, SourceKey};
use luggage_ollama::{Ollama, model};

struct RecordingEmbedder {
    ollama: Ollama,
    content: RefCell<String>,
    context: String,
}

impl Embedder for RecordingEmbedder {
    fn embed_query(&self, input: &str, deadline: Instant) -> Result<Vec<f32>, EmbedError> {
        self.ollama.embed_query(input, deadline)
    }

    fn count_tokens(&self, input: &str) -> Result<usize, EmbedError> {
        self.ollama.count_tokens(input)
    }

    fn embed(&self, inputs: &[&str]) -> Result<Vec<Vec<f32>>, EmbedError> {
        let mut batch_tokens = 0;
        for input in inputs {
            batch_tokens += self.count_tokens(input)?;
            self.content
                .borrow_mut()
                .push_str(input.strip_prefix(&self.context).unwrap());
        }
        assert!(batch_tokens <= MAX_EMBEDDING_TOKENS);
        Ok(vec![vec![0.1; model().dimensions() as usize]; inputs.len()])
    }
}

#[test]
fn real_tokenizer_preserves_unbroken_unicode_and_code() {
    let unit = "a\u{308}🧳🏳️‍🌈👨🏽‍💻";
    let text = format!(
        "{}\n\n{}",
        unit.repeat((1024 * 1024usize).div_ceil(unit.len())),
        "fn main() { println!(\"hello\"); }\n".repeat(300)
    );
    let revision = RevisionId::new(1).unwrap();
    let memories = FakeSemanticStore::default();
    memories.pending(revision, text.clone());
    let embedder = RecordingEmbedder {
        ollama: Ollama::new("http://127.0.0.1:1").unwrap(),
        content: RefCell::default(),
        context: "contract\n\n".into(),
    };
    let vectors = FakeVectorStore::default();
    let indexing = Indexing::new(&memories, &embedder, &vectors, model());
    let mut cursor = IndexCursor::default();
    while let IndexBatch::More(next) = indexing.index_batch(revision, cursor, |_| Ok(())).unwrap() {
        assert_eq!(next.position, 0);
        assert!(next.offset > cursor.offset && next.offset <= text.len());
        cursor = next;
    }
    let content = embedder.content.into_inner();
    assert!(
        content
            .chars()
            .filter(|c| !c.is_whitespace())
            .eq(text.chars().filter(|c| !c.is_whitespace()))
    );
}

#[test]
fn skips_a_heading_that_leaves_too_little_room_for_text() {
    struct WithContext(FakeSemanticStore);
    impl SemanticStore for WithContext {
        fn pending_memory(
            &self,
            revision: RevisionId,
            position: u64,
            offset: usize,
            max_bytes: usize,
        ) -> Result<Option<SemanticMemory>, SemanticStoreError> {
            Ok(self
                .0
                .pending_memory(revision, position, offset, max_bytes)?
                .map(|mut memory| {
                    memory.key = SourceKey::new("\u{344}".repeat(512)).unwrap();
                    memory.heading = Some("\u{344}".repeat(256));
                    memory
                }))
        }
        fn mark_semantic_ready(
            &self,
            _: luggage_application::RevisionAttempt,
        ) -> Result<(), SemanticStoreError> {
            unreachable!()
        }
        fn mark_semantic_failed(
            &self,
            _: luggage_application::RevisionAttempt,
        ) -> Result<(), SemanticStoreError> {
            unreachable!()
        }
        fn semantic_is_pending(&self, _: RevisionId) -> Result<bool, SemanticStoreError> {
            unreachable!()
        }

        fn has_ready_memories(&self) -> Result<bool, SemanticStoreError> {
            self.0.has_ready_memories()
        }
    }

    let text = "Grüße aus Köln.\n\n".repeat(900);
    let revision = RevisionId::new(1).unwrap();
    let memories = WithContext(FakeSemanticStore::default());
    memories.0.pending(revision, text.clone());
    let embedder = RecordingEmbedder {
        ollama: Ollama::new("http://127.0.0.1:1").unwrap(),
        content: RefCell::default(),
        context: format!("{}\n\n", "\u{344}".repeat(512)),
    };
    let vectors = FakeVectorStore::default();
    let indexing = Indexing::new(&memories, &embedder, &vectors, model());
    let mut cursor = IndexCursor::default();
    for _ in 0..40 {
        match indexing.index_batch(revision, cursor, |_| Ok(())).unwrap() {
            IndexBatch::More(next) => cursor = next,
            IndexBatch::Done => {
                assert!(vectors.count_points() > 1);
                assert!(
                    embedder
                        .content
                        .into_inner()
                        .chars()
                        .filter(|c| !c.is_whitespace())
                        .eq(text.chars().filter(|c| !c.is_whitespace()))
                );
                return;
            }
        }
    }
    panic!("indexing did not finish");
}
