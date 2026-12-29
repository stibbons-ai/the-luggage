use std::{
    collections::BTreeMap,
    sync::{
        Mutex,
        atomic::{AtomicBool, Ordering::Relaxed},
        mpsc,
    },
    time::Duration,
};

use luggage_application::{
    EmbedError, Embedder, MissingPoints, Point, PointId, PointPayload, SemanticStore, VectorError,
    VectorReadError, VectorStore,
};
use luggage_domain::{ContentHash, EmbeddingModel, RevisionId, SourceKey};

pub mod http;

pub fn model() -> EmbeddingModel<'static> {
    EmbeddingModel::new(
        "test:1",
        "sha256:0000000000000000000000000000000000000000000000000000000000000000",
        2,
        "",
        "",
    )
    .unwrap()
}

pub fn embedder_contract(embedder: &dyn Embedder, dimensions: usize) {
    let inputs = ["Grüße aus Köln", "The fox jumped over the fence"];
    for &input in &inputs {
        assert!(embedder.count_tokens(input).unwrap() > 0);
    }
    let batch = embedder.embed(&inputs).unwrap();
    assert_eq!(batch.len(), inputs.len());
    for (input, vector) in inputs.into_iter().zip(&batch) {
        assert_eq!(vector.len(), dimensions);
        assert!(vector.iter().all(|value| value.is_finite()));
        let single = embedder.embed(&[input]).unwrap();
        assert_eq!(single.len(), 1);
        assert_eq!(single[0].len(), dimensions);
        assert!(
            vector
                .iter()
                .zip(&single[0])
                .all(|(a, b)| (a - b).abs() < 0.02)
        );
    }
    assert!(
        batch[0]
            .iter()
            .zip(&batch[1])
            .any(|(a, b)| (a - b).abs() > 0.02)
    );
}

pub fn vector_store_contract(
    store: &dyn VectorStore,
    dimensions: usize,
    count_points: impl Fn() -> usize,
    lose_collection: impl FnOnce(),
) {
    let id = point_id();
    let other = PointId::parse("00000000-0000-8000-8000-000000000002").unwrap();
    let first = store.missing(&[id]).unwrap();
    assert_eq!(first.ids, [id]);
    let mut point = Point {
        id,
        payload: PointPayload {
            key: SourceKey::new("contract".into()).unwrap(),
            hash: ContentHash::new([2; 32]),
            position: 0,
            start: 5,
            end: 15,
        },
        vector: vec![0.05; dimensions],
    };
    store.upsert(std::slice::from_ref(&point)).unwrap();
    assert_eq!(store.missing(&[id, other]).unwrap().ids, [other]);
    assert_eq!(count_points(), 1);
    point.vector[0] = 0.06;
    store.upsert(&[point]).unwrap();
    let confirmed = store.missing(&[id]).unwrap();
    assert!(confirmed.ids.is_empty());
    assert_eq!(confirmed.losses, first.losses);
    assert_eq!(count_points(), 1);

    assert_eq!(store.missing(&[]).unwrap(), confirmed);

    lose_collection();
    let empty = store.missing(&[]).unwrap();
    assert!(empty.ids.is_empty());
    assert!(empty.losses > confirmed.losses);
    let missing = store.missing(&[id, other]).unwrap();
    assert_eq!(missing.ids, [id, other]);
    assert_eq!(missing.losses, empty.losses);
}

fn point_id() -> PointId {
    PointId::parse("00000000-0000-8000-8000-000000000001").unwrap()
}

pub const CONTRACT_TEXT: &str = "Grüße 🧳 from the vault";

pub fn semantic_store_contract(store: &dyn SemanticStore, ready: RevisionId, failed: RevisionId) {
    assert!(!store.has_ready_memories().unwrap());
    assert!(store.semantic_is_pending(ready).unwrap());
    let window = store.pending_memory(ready, 0, 0, 3).unwrap().unwrap();
    assert_eq!(window.text, "Gr");
    assert!(!window.end_of_memory);
    let window = store.pending_memory(ready, 0, 0, 4).unwrap().unwrap();
    assert_eq!(window.text, "Grü");
    assert!(!window.end_of_memory);
    let window = store.pending_memory(ready, 0, 4, 1024).unwrap().unwrap();
    assert_eq!(window.text, "ße 🧳 from the vault");
    assert!(window.end_of_memory);
    assert!(store.pending_memory(ready, 1, 0, 1024).unwrap().is_none());
    store.mark_semantic_ready(ready).unwrap();
    store.mark_semantic_ready(ready).unwrap();
    assert!(store.has_ready_memories().unwrap());
    assert!(!store.semantic_is_pending(ready).unwrap());
    assert!(store.pending_memory(ready, 0, 0, 1024).unwrap().is_none());
    assert!(store.semantic_is_pending(failed).unwrap());
    store.mark_semantic_failed(failed).unwrap();
    assert!(!store.semantic_is_pending(failed).unwrap());
}

pub struct FakeEmbedder {
    pub outage: AtomicBool,
    pub real_limit: usize,
    pub refused: Option<String>,
}

impl Default for FakeEmbedder {
    fn default() -> Self {
        Self {
            outage: AtomicBool::new(false),
            real_limit: usize::MAX,
            refused: None,
        }
    }
}

impl Embedder for FakeEmbedder {
    fn count_tokens(&self, input: &str) -> Result<usize, EmbedError> {
        Ok(input.chars().count())
    }

    fn embed(&self, inputs: &[&str]) -> Result<Vec<Vec<f32>>, EmbedError> {
        if self.outage.load(Relaxed) {
            return Err(EmbedError::Connect);
        }
        if inputs
            .iter()
            .any(|input| input.chars().count() > self.real_limit)
        {
            return Err(EmbedError::ContextLimit);
        }
        if let Some(refused) = &self.refused
            && inputs.iter().any(|input| input.contains(refused))
        {
            return Err(EmbedError::InputRefused);
        }
        Ok(inputs
            .iter()
            .map(|input| vec![input.chars().count() as f32, 1.0])
            .collect())
    }
}

#[derive(Default)]
pub struct FakeVectorStore {
    pub outage: AtomicBool,
    pub lose_next_ack: AtomicBool,
    collection: Mutex<FakeCollection>,
    hold: Mutex<Option<(mpsc::Sender<()>, mpsc::Receiver<()>)>>,
}

#[derive(Default)]
struct FakeCollection {
    points: BTreeMap<PointId, Vec<f32>>,
    losses: u64,
    exists: bool,
}

pub struct HeldUpsert {
    pub entered: mpsc::Receiver<()>,
    pub release: mpsc::Sender<()>,
}

impl FakeVectorStore {
    pub fn hold_next_upsert(&self) -> HeldUpsert {
        let (notify, entered) = mpsc::channel();
        let (release, wait) = mpsc::channel();
        assert!(self.hold.lock().unwrap().replace((notify, wait)).is_none());
        HeldUpsert { entered, release }
    }

    pub fn count_points(&self) -> usize {
        self.collection.lock().unwrap().points.len()
    }

    pub fn lose_collection(&self) {
        let mut collection = self.collection.lock().unwrap();
        collection.points.clear();
        collection.exists = false;
    }
}

impl VectorStore for FakeVectorStore {
    fn missing(&self, ids: &[PointId]) -> Result<MissingPoints, VectorReadError> {
        if self.outage.load(Relaxed) {
            return Err(VectorError::Connect.into());
        }
        let mut collection = self.collection.lock().unwrap();
        if !collection.exists {
            collection.exists = true;
            collection.losses += 1;
        }
        Ok(MissingPoints {
            ids: ids
                .iter()
                .copied()
                .filter(|id| !collection.points.contains_key(id))
                .collect(),
            losses: collection.losses,
        })
    }

    fn upsert(&self, points: &[Point]) -> Result<(), VectorError> {
        if self.outage.load(Relaxed) {
            return Err(VectorError::Connect);
        }
        let held = self.hold.lock().unwrap().take();
        if let Some((entered, release)) = held {
            let _ = entered.send(());
            release
                .recv_timeout(Duration::from_secs(5))
                .map_err(|_| VectorError::Timeout)?;
        }
        self.collection
            .lock()
            .unwrap()
            .points
            .extend(points.iter().map(|point| (point.id, point.vector.clone())));
        if self.lose_next_ack.swap(false, Relaxed) {
            Err(VectorError::Timeout)
        } else {
            Ok(())
        }
    }
}

#[derive(Default)]
pub struct FakeSemanticStore(Mutex<BTreeMap<i64, FakeRevision>>);

enum FakeRevision {
    Pending(String),
    Ready,
    Failed,
}

impl FakeSemanticStore {
    pub fn pending(&self, revision: RevisionId, text: String) {
        self.0
            .lock()
            .unwrap()
            .insert(revision.get(), FakeRevision::Pending(text));
    }

    fn finish(
        &self,
        revision: RevisionId,
        state: FakeRevision,
    ) -> Result<(), luggage_application::SemanticStoreError> {
        let mut revisions = self.0.lock().unwrap();
        let entry = revisions.get_mut(&revision.get()).ok_or_else(corrupt)?;
        if matches!(entry, FakeRevision::Pending(_)) {
            *entry = state;
        }
        Ok(())
    }
}

impl SemanticStore for FakeSemanticStore {
    fn pending_memory(
        &self,
        revision: RevisionId,
        position: u64,
        offset: usize,
        max_bytes: usize,
    ) -> Result<Option<luggage_application::SemanticMemory>, luggage_application::SemanticStoreError>
    {
        let revisions = self.0.lock().unwrap();
        let state = revisions.get(&revision.get()).ok_or_else(corrupt)?;
        let FakeRevision::Pending(text) = state else {
            return Ok(None);
        };
        if position != 0 {
            return Ok(None);
        }
        let end = text.floor_char_boundary(offset.saturating_add(max_bytes).min(text.len()));
        Ok(Some(luggage_application::SemanticMemory {
            key: SourceKey::new("contract".into()).unwrap(),
            hash: ContentHash::new([2; 32]),
            heading: None,
            text: text.get(offset..end).ok_or_else(corrupt)?.to_owned(),
            end_of_memory: end == text.len(),
        }))
    }

    fn mark_semantic_ready(
        &self,
        revision: RevisionId,
    ) -> Result<(), luggage_application::SemanticStoreError> {
        self.finish(revision, FakeRevision::Ready)
    }

    fn mark_semantic_failed(
        &self,
        revision: RevisionId,
    ) -> Result<(), luggage_application::SemanticStoreError> {
        self.finish(revision, FakeRevision::Failed)
    }

    fn semantic_is_pending(
        &self,
        revision: RevisionId,
    ) -> Result<bool, luggage_application::SemanticStoreError> {
        let revisions = self.0.lock().unwrap();
        Ok(matches!(
            revisions.get(&revision.get()).ok_or_else(corrupt)?,
            FakeRevision::Pending(_)
        ))
    }

    fn has_ready_memories(&self) -> Result<bool, luggage_application::SemanticStoreError> {
        Ok(self
            .0
            .lock()
            .unwrap()
            .values()
            .any(|state| matches!(state, FakeRevision::Ready)))
    }
}

fn corrupt() -> luggage_application::SemanticStoreError {
    luggage_application::StoreError::read(luggage_application::StoreFailure::Corrupt).into()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fakes_obey_the_shared_contracts() {
        embedder_contract(&FakeEmbedder::default(), 2);
        let points = FakeVectorStore::default();
        vector_store_contract(
            &points,
            2,
            || points.count_points(),
            || points.lose_collection(),
        );
        let memories = FakeSemanticStore::default();
        assert!(!memories.has_ready_memories().unwrap());
        let ready = RevisionId::new(1).unwrap();
        let failed = RevisionId::new(2).unwrap();
        memories.pending(ready, CONTRACT_TEXT.into());
        memories.pending(failed, CONTRACT_TEXT.into());
        semantic_store_contract(&memories, ready, failed);
    }
}
