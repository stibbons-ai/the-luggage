use luggage_domain::{DomainError, EmbeddingModel, LexicalHit, RevisionId};
use sha2::{Digest, Sha256};
use uuid::{Builder, Uuid};

use crate::{
    EmbedError, Embedder, Point, PointId, PointPayload, SemanticStore, SemanticStoreError,
    VectorError, VectorReadError, VectorStore,
};

pub const MAX_EMBEDDING_TOKENS: usize = 2048;
pub const MAX_INDEX_BATCH: usize = 16;

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct IndexCursor {
    pub position: u64,
    pub offset: usize,
    pub losses: Option<u64>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum IndexBatch {
    More(IndexCursor),
    Done,
}

#[derive(Debug)]
pub enum IndexError {
    Store(SemanticStoreError),
    Embed(EmbedError),
    Missing(VectorReadError),
    Upsert(VectorError),
}

impl From<IndexError> for DomainError {
    fn from(error: IndexError) -> Self {
        match error {
            IndexError::Store(error) => error.into(),
            IndexError::Embed(error) => error.into(),
            IndexError::Missing(error) => error.into(),
            IndexError::Upsert(error) => error.into(),
        }
    }
}

pub struct Indexing<'a> {
    store: &'a dyn SemanticStore,
    embedder: &'a dyn Embedder,
    vectors: &'a dyn VectorStore,
    model: EmbeddingModel<'a>,
}

struct Chunk {
    payload: PointPayload,
    input: String,
    id: PointId,
}

impl<'a> Indexing<'a> {
    pub fn new(
        store: &'a dyn SemanticStore,
        embedder: &'a dyn Embedder,
        vectors: &'a dyn VectorStore,
        model: EmbeddingModel<'a>,
    ) -> Self {
        Self {
            store,
            embedder,
            vectors,
            model,
        }
    }

    /// Advance only past confirmed points. Restart if the collection has been lost.
    /// Observe the absence count before any writes so callers can report loss before readiness.
    pub fn index_batch(
        &self,
        revision: RevisionId,
        start: IndexCursor,
        observe: impl FnOnce(u64) -> Result<(), SemanticStoreError>,
    ) -> Result<IndexBatch, IndexError> {
        let (chunks, mut next) = self.plan(revision, start)?;
        let losses = if chunks.is_empty() {
            start.losses
        } else {
            let ids: Vec<_> = chunks.iter().map(|chunk| chunk.id).collect();
            let missing = self.vectors.missing(&ids).map_err(IndexError::Missing)?;
            observe(missing.losses).map_err(IndexError::Store)?;
            if start
                .losses
                .is_some_and(|previous| previous != missing.losses)
            {
                return Ok(IndexBatch::More(IndexCursor::default()));
            }
            if missing.ids.iter().any(|id| !ids.contains(id)) {
                return Err(IndexError::Missing(VectorError::ReplyInvalid.into()));
            }
            if !missing.ids.is_empty() {
                self.upsert_missing(chunks, &missing.ids)?;
            }
            Some(missing.losses)
        };
        match &mut next {
            IndexBatch::More(cursor) => cursor.losses = losses,
            IndexBatch::Done => {
                // A replacement may have appeared after the last lookup stamped its count.
                if let Some(losses) = losses
                    && self
                        .vectors
                        .missing(&[])
                        .map_err(IndexError::Missing)?
                        .losses
                        != losses
                {
                    return Ok(IndexBatch::More(IndexCursor::default()));
                }
            }
        }
        Ok(next)
    }

    fn upsert_missing(&self, chunks: Vec<Chunk>, missing: &[PointId]) -> Result<(), IndexError> {
        let needed: Vec<_> = chunks
            .into_iter()
            .filter(|chunk| missing.contains(&chunk.id))
            .collect();
        let inputs: Vec<_> = needed.iter().map(|chunk| chunk.input.as_str()).collect();
        let embeddings = self.embedder.embed(&inputs).map_err(IndexError::Embed)?;
        if embeddings.len() != needed.len() {
            return Err(IndexError::Embed(EmbedError::VectorCount));
        }
        for vector in &embeddings {
            if vector.len() != self.model.dimensions() as usize {
                return Err(IndexError::Embed(EmbedError::VectorDimensions));
            }
            if vector.iter().any(|value| !value.is_finite()) {
                return Err(IndexError::Embed(EmbedError::VectorNonFinite));
            }
        }
        let points: Vec<_> = needed
            .into_iter()
            .zip(embeddings)
            .map(|(chunk, vector)| Point {
                id: chunk.id,
                payload: chunk.payload,
                vector,
            })
            .collect();
        self.vectors.upsert(&points).map_err(IndexError::Upsert)
    }

    fn plan(
        &self,
        revision: RevisionId,
        mut cursor: IndexCursor,
    ) -> Result<(Vec<Chunk>, IndexBatch), IndexError> {
        let mut chunks = Vec::new();
        let mut batch_tokens = 0;
        for _ in 0..MAX_INDEX_BATCH {
            let Some(memory) = self
                .store
                .pending_memory(
                    revision,
                    cursor.position,
                    cursor.offset,
                    MAX_EMBEDDING_TOKENS * 4,
                )
                .map_err(IndexError::Store)?
            else {
                return Ok((chunks, IndexBatch::Done));
            };
            let text = memory.text.trim_start();
            let start = cursor.offset + memory.text.len() - text.len();
            let end = if text.is_empty() {
                start
            } else {
                let mut input = String::new();
                input.push_str(self.model.document_prefix());
                input.push_str(memory.key.as_str());
                input.push('\n');
                let key_end = input.len();
                if let Some(heading) = memory.heading.as_deref().filter(|heading| {
                    cursor.offset != 0 && heading.len() <= LexicalHit::MAX_HEADING_BYTES
                }) {
                    input.push_str(heading);
                    input.push_str("\n\n");
                    if self
                        .embedder
                        .count_tokens(&input)
                        .map_err(IndexError::Embed)?
                        > MAX_EMBEDDING_TOKENS / 2
                    {
                        input.truncate(key_end);
                        input.push('\n');
                    }
                } else {
                    input.push('\n');
                }
                let (length, input, tokens) = self
                    .fit(input, text, memory.end_of_memory)
                    .map_err(IndexError::Embed)?;
                batch_tokens += tokens;
                if batch_tokens > MAX_EMBEDDING_TOKENS {
                    return Ok((chunks, IndexBatch::More(cursor)));
                }
                let end = start + length;
                let payload = PointPayload {
                    key: memory.key,
                    hash: memory.hash,
                    position: cursor.position,
                    start,
                    end,
                };
                let id = point_id(&payload, &input);
                chunks.push(Chunk { payload, input, id });
                end
            };
            if memory.end_of_memory && end - cursor.offset == memory.text.len() {
                cursor.position += 1;
                cursor.offset = 0;
            } else {
                cursor.offset = end;
            }
        }
        Ok((chunks, IndexBatch::More(cursor)))
    }

    fn fit(
        &self,
        mut input: String,
        text: &str,
        end_of_memory: bool,
    ) -> Result<(usize, String, usize), EmbedError> {
        let context = input.len();
        let count = |input: &mut String, length| {
            input.truncate(context);
            input.push_str(&text[..length]);
            self.embedder.count_tokens(input)
        };
        let mut end = text.len();
        let mut tokens = count(&mut input, end)?;
        while tokens > MAX_EMBEDDING_TOKENS {
            let next = text.floor_char_boundary(end / 2);
            if next == 0 {
                let first = text.ceil_char_boundary(1);
                if first == end {
                    return Err(EmbedError::Unsplittable);
                }
                end = first;
            } else {
                end = next;
            }
            tokens = count(&mut input, end)?;
        }
        if end < text.len() || !end_of_memory {
            let mut tried = [0; 4];
            for (i, boundary) in natural_boundaries(&text[..end]).enumerate() {
                if boundary == end {
                    break;
                }
                if tried[..i].contains(&boundary) {
                    continue;
                }
                tried[i] = boundary;
                let boundary_tokens = count(&mut input, boundary)?;
                if (tokens.div_ceil(2)..=MAX_EMBEDDING_TOKENS).contains(&boundary_tokens) {
                    return Ok((boundary, input, boundary_tokens));
                }
            }
            if input.len() < context + end {
                input.truncate(context);
                input.push_str(&text[..end]);
            }
        }
        Ok((end, input, tokens))
    }
}

fn natural_boundaries(text: &str) -> impl Iterator<Item = usize> + '_ {
    (0..4).filter_map(move |rank| match rank {
        0 => ["\n\n", "\r\n\r\n"]
            .into_iter()
            .filter_map(|separator| text.rfind(separator).map(|at| at + separator.len()))
            .max(),
        1 => text.rfind('\n').map(|at| at + 1),
        2 => text.char_indices().rev().find_map(|(at, c)| {
            let end = at + c.len_utf8();
            (matches!(c, '。' | '！' | '？')
                || (matches!(c, '.' | '!' | '?') && text[end..].starts_with(char::is_whitespace)))
            .then_some(end)
        }),
        _ => text
            .char_indices()
            .rev()
            .find_map(|(at, c)| c.is_whitespace().then_some(at + c.len_utf8())),
    })
}

fn point_id(payload: &PointPayload, input: &str) -> PointId {
    let mut sha = Sha256::new();
    let key = payload.key.as_str().as_bytes();
    sha.update((key.len() as u64).to_be_bytes());
    sha.update(key);
    sha.update(payload.hash.as_bytes());
    sha.update(payload.position.to_be_bytes());
    sha.update((payload.start as u64).to_be_bytes());
    sha.update(input.as_bytes());
    let mut bytes = Uuid::nil().into_bytes();
    bytes.copy_from_slice(&sha.finalize()[..16]);
    PointId(Builder::from_custom_bytes(bytes).into_uuid())
}
