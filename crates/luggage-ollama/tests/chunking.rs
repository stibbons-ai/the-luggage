use std::cell::RefCell;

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
    fn count_tokens(&self, input: &str) -> Result<usize, EmbedError> {
        self.ollama.count_tokens(input)
    }

    fn embed(&self, inputs: &[&str]) -> Result<Vec<Vec<f32>>, EmbedError> {
        for input in inputs {
            assert!(self.count_tokens(input)? <= MAX_EMBEDDING_TOKENS);
            self.content
                .borrow_mut()
                .push_str(input.strip_prefix(&self.context).unwrap());
        }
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
    for _ in 0..200 {
        match indexing.index_batch(revision, cursor).unwrap() {
            IndexBatch::More(next) => cursor = next,
            IndexBatch::Done => {
                let content = embedder.content.into_inner();
                assert!(
                    content
                        .chars()
                        .filter(|c| !c.is_whitespace())
                        .eq(text.chars().filter(|c| !c.is_whitespace()))
                );
                return;
            }
        }
    }
    panic!("indexing did not finish in 200 batches");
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
        fn mark_semantic_ready(&self, _: RevisionId) -> Result<(), SemanticStoreError> {
            unreachable!()
        }
        fn mark_semantic_failed(&self, _: RevisionId) -> Result<(), SemanticStoreError> {
            unreachable!()
        }
        fn semantic_is_pending(&self, _: RevisionId) -> Result<bool, SemanticStoreError> {
            unreachable!()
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
        match indexing.index_batch(revision, cursor).unwrap() {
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
