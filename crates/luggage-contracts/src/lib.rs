use std::{
    collections::BTreeMap,
    sync::{
        Mutex,
        atomic::{AtomicBool, Ordering::Relaxed},
        mpsc,
    },
    time::{Duration, Instant},
};

use luggage_application::{
    EmbedError, Embedder, MissingPoints, Point, PointId, PointPayload, SemanticStore, VectorError,
    VectorMatch, VectorReadError, VectorSearch, VectorStore,
};
use luggage_domain::{ContentHash, EmbeddingModel, RevisionId, SourceKey};

pub mod http;
mod search;
pub use search::search_store_contract;
mod session;
pub use session::{session_custody_contract, session_readiness_contract, session_search_contract};

pub trait ExtractionFixture: luggage_application::ExtractionStore {
    fn finish_fixture(
        &self,
        attempt: luggage_application::RevisionAttempt,
        memories: &[luggage_domain::Memory<'_>],
    ) -> Result<bool, luggage_application::StoreError> {
        self.append_memories(attempt, 0, memories, true)
    }
}

impl<S: luggage_application::ExtractionStore + ?Sized> ExtractionFixture for S {}

pub struct NoWorkflowStart;

impl luggage_application::WorkflowStart for NoWorkflowStart {
    fn start_job(&self, _: &luggage_domain::JobId) {}

    fn start_retries(
        &self,
        _: &luggage_domain::JobId,
        _: Vec<luggage_application::RevisionAttempt>,
    ) {
    }
}

pub fn revision_job_contract(
    store: &dyn luggage_application::ExtractionStore,
    ingestion: &dyn luggage_application::IngestionStore,
) {
    use luggage_application::PreparedSource;
    use luggage_domain::{JobId, RequestId};

    let submit = |id: &str| {
        let job = JobId::new(id.into()).unwrap();
        ingestion
            .submit(
                &RequestId::new(id.into()).unwrap(),
                &job,
                &[PreparedSource {
                    key: SourceKey::new("shared".into()).unwrap(),
                    hash: ContentHash::new([1; 32]),
                    content: b"needle".to_vec(),
                    kind: luggage_domain::SourceType::Markdown,
                    head_len: 0,
                    index: 0,
                }],
            )
            .unwrap();
        job
    };
    let first = submit("z-first");
    let revision = store.job_revisions(&first).unwrap()[0];
    assert_eq!(store.revision_job(revision).unwrap(), Some(first.clone()));
    let shared = submit("a-second");
    assert_eq!(store.job_revisions(&shared).unwrap(), [revision]);
    assert_eq!(store.revision_job(revision).unwrap(), Some(first));
    assert_eq!(
        store
            .revision_job(RevisionId::new(i64::MAX).unwrap())
            .unwrap(),
        None
    );
}

pub fn retry_contract(
    store: &(impl luggage_application::ExtractionStore + SemanticStore),
    ingestion: &dyn luggage_application::IngestionStore,
) {
    use luggage_application::{PreparedSource, RevisionAttempt};
    use luggage_domain::{JobId, JobState, LexicalState, Memory, RequestId, SemanticState};

    let submit = |name: &str, keys: &[&str]| {
        ingestion
            .submit(
                &RequestId::new(name.into()).unwrap(),
                &JobId::new(name.into()).unwrap(),
                &keys
                    .iter()
                    .enumerate()
                    .map(|(index, key)| PreparedSource {
                        key: SourceKey::new((*key).into()).unwrap(),
                        hash: ContentHash::new([1; 32]),
                        content: b"original".to_vec(),
                        kind: luggage_domain::SourceType::Markdown,
                        head_len: 0,
                        index: u8::try_from(index).unwrap(),
                    })
                    .collect::<Vec<_>>(),
            )
            .unwrap()
            .job_id
    };
    let job = submit("retry-job", &["extraction", "indexing", "pending", "ready"]);
    let missing = RevisionId::new(i64::MAX).unwrap();
    let attempt = RevisionAttempt::first(missing);
    let failures: [luggage_domain::DomainError; 7] = [
        store.revision_retries(missing).unwrap_err().into(),
        store.revision_is_pending(missing).unwrap_err().into(),
        store.pending_original(attempt).unwrap_err().into(),
        store.finish_fixture(attempt, &[]).unwrap_err().into(),
        store.fail_revision(attempt).unwrap_err().into(),
        store.mark_semantic_ready(attempt).unwrap_err().into(),
        store.mark_semantic_failed(attempt).unwrap_err().into(),
    ];
    for failure in failures {
        assert_eq!(failure.cause, "storage_corrupt");
    }
    let ids = store.job_revisions(&job).unwrap();
    let [extraction, indexing, _, ready] = ids[..] else {
        panic!("four revisions")
    };
    let shared = submit("shared-job", &["extraction", "indexing"]);
    store
        .fail_revision(RevisionAttempt::first(extraction))
        .unwrap();
    store
        .finish_fixture(
            RevisionAttempt::first(indexing),
            &[Memory {
                text: "original".into(),
                heading: None,
            }],
        )
        .unwrap();
    store
        .mark_semantic_failed(RevisionAttempt::first(indexing))
        .unwrap();
    store
        .finish_fixture(luggage_application::RevisionAttempt::first(ready), &[])
        .unwrap();

    assert_eq!(ingestion.job(&shared).unwrap().state(), JobState::Failed);
    assert_eq!(ingestion.job(&job).unwrap().state(), JobState::Accepted);
    let (receipt, reset) = ingestion.retry_failed(&job).unwrap();
    let states = |receipt: &luggage_domain::AcceptedJob| {
        receipt
            .sources
            .iter()
            .map(|s| (s.lexical, s.semantic))
            .collect::<Vec<_>>()
    };
    assert_eq!(
        states(&receipt),
        [
            (LexicalState::Pending, SemanticState::Pending),
            (LexicalState::Ready, SemanticState::Pending),
            (LexicalState::Pending, SemanticState::Pending),
            (LexicalState::Ready, SemanticState::Ready),
        ]
    );
    assert_eq!(reset.len(), 2);
    for id in [extraction, indexing] {
        assert!(reset.contains(&RevisionAttempt { id, retries: 1 }));
        assert_eq!(store.revision_retries(id).unwrap(), 1);
    }
    assert_eq!(
        store
            .pending_original(RevisionAttempt {
                id: extraction,
                retries: 1
            })
            .unwrap()
            .unwrap()
            .body,
        b"original"
    );
    assert_eq!(
        store
            .pending_memory(indexing, 0, 0, 8192)
            .unwrap()
            .unwrap()
            .text,
        "original"
    );

    // The failed attempt can still be replaying its checkpoint when the reset commits.
    assert!(
        store
            .pending_original(RevisionAttempt::first(extraction))
            .unwrap()
            .is_none()
    );
    store
        .finish_fixture(RevisionAttempt::first(extraction), &[])
        .unwrap();
    store
        .fail_revision(RevisionAttempt::first(extraction))
        .unwrap();
    store
        .mark_semantic_failed(RevisionAttempt::first(indexing))
        .unwrap();
    let outdated = RevisionAttempt::first(extraction);
    store.mark_semantic_ready(outdated).unwrap();
    assert_eq!(ingestion.job(&job).unwrap(), receipt);
    store.mark_semantic_failed(outdated).unwrap();
    assert_eq!(ingestion.job(&job).unwrap(), receipt);

    let current = RevisionAttempt {
        id: extraction,
        retries: 1,
    };
    let error = luggage_domain::DomainError::from(store.mark_semantic_ready(current).unwrap_err());
    assert_eq!(error.cause, "storage_constraint");
    assert_eq!(ingestion.job(&job).unwrap(), receipt);
    let error = luggage_domain::DomainError::from(store.mark_semantic_failed(current).unwrap_err());
    assert_eq!(error.cause, "storage_constraint");
    assert_eq!(ingestion.job(&job).unwrap(), receipt);

    let index_retry = RevisionAttempt {
        id: indexing,
        retries: 1,
    };
    assert_eq!(ingestion.retry_failed(&job).unwrap(), (receipt, Vec::new()));
    assert_eq!(ingestion.job(&shared).unwrap().state(), JobState::Accepted);
    assert_eq!(store.revision_retries(ready).unwrap(), 0);

    store.mark_semantic_ready(index_retry).unwrap();
    let indexed = ingestion.job(&job).unwrap();
    assert_eq!(indexed.sources[1].semantic, SemanticState::Ready);
    store.mark_semantic_failed(index_retry).unwrap();
    assert_eq!(ingestion.job(&job).unwrap(), indexed);
}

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
    assert_eq!(
        embedder.embed_query(inputs[0], Instant::now()),
        Err(EmbedError::DeadlineElapsed)
    );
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
        let query = embedder
            .embed_query(input, Instant::now() + Duration::from_secs(8))
            .unwrap();
        assert_eq!(query.len(), dimensions);
        assert!(query.iter().zip(vector).all(|(a, b)| (a - b).abs() < 0.02));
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

pub fn vector_search_contract(store: &dyn VectorStore) {
    let source = SourceKey::new("\"\\\\".repeat(341) + "\"").unwrap();
    let hash = ContentHash::new([2; 32]);
    let query = |excluded_memories, excluded_points, exact| VectorSearch {
        vector: &[1., 0.],
        revision_hashes: std::slice::from_ref(&hash),
        source: Some(&source),
        exact,
        excluded_memories,
        excluded_points,
    };
    let deadline = || Instant::now() + Duration::from_secs(5);
    assert_eq!(
        store
            .search(query(&[], &[], false), Instant::now())
            .unwrap_err(),
        VectorError::DeadlineElapsed
    );
    assert_eq!(
        store.search(query(&[], &[], true), deadline()).unwrap_err(),
        VectorError::CollectionMissing
    );
    assert_eq!(store.missing(&[]).unwrap().losses, 1);

    let point = |n, key, hash, position, vector| Point {
        id: PointId::parse(&format!("00000000-0000-8000-8000-{n:012x}")).unwrap(),
        payload: PointPayload {
            key,
            hash,
            position,
            start: n as usize,
            end: n as usize + 1,
        },
        vector,
    };
    let mut points = (1..=70)
        .map(|n| point(n, source.clone(), hash, 0, vec![1., 0.01]))
        .collect::<Vec<_>>();
    points.extend((71..=140).map(|n| {
        point(
            n,
            source.clone(),
            ContentHash::new([3; 32]),
            1,
            vec![1., 0.],
        )
    }));
    let other = SourceKey::new("other".into()).unwrap();
    points.extend((141..=210).map(|n| point(n, other.clone(), hash, 2, vec![1., 0.])));
    points.push(point(211, source.clone(), hash, 3, vec![900., 600.]));
    points.push(point(212, source.clone(), hash, 4, vec![1., 0.1]));
    points.push(point(213, other, hash, 0, vec![1., 0.]));
    for batch in points.chunks(16) {
        store.upsert(batch).unwrap();
    }

    let first = store.search(query(&[], &[], false), deadline()).unwrap();
    assert_eq!(first.len(), 64);
    assert!(first.iter().all(|hit| {
        let payload = hit.payload.as_ref().unwrap();
        payload.key == source && payload.hash == hash && payload.position == 0
    }));
    let first_memory = first[0].payload.as_ref().unwrap();
    let cross_source = [first_memory.clone(), points[140].payload.clone()];
    let excluded = [
        first_memory.clone(),
        PointPayload {
            hash: ContentHash::new([3; 32]),
            ..points[211].payload.clone()
        },
    ];
    for exact in [false, true] {
        let across_sources = store
            .search(
                VectorSearch {
                    source: None,
                    ..query(&cross_source, &[], exact)
                },
                deadline(),
            )
            .unwrap();
        assert_eq!(
            across_sources.iter().map(|hit| hit.id).collect::<Vec<_>>(),
            [points[212].id, points[211].id, points[210].id],
            "cross-source memory exclusion (exact={exact})"
        );
        let second = store
            .search(query(&excluded, &[], exact), deadline())
            .unwrap();
        assert_eq!(
            second.iter().map(|hit| hit.id).collect::<Vec<_>>(),
            [points[211].id, points[210].id],
            "wrong-hash exclusion must not hide a memory (exact={exact})"
        );
        let third = store
            .search(
                query(
                    std::slice::from_ref(first_memory),
                    std::slice::from_ref(&points[211].id),
                    exact,
                ),
                deadline(),
            )
            .unwrap();
        assert_eq!(
            third.iter().map(|hit| hit.id).collect::<Vec<_>>(),
            [points[210].id],
            "one memory exclusion must hide all its chunks (exact={exact})"
        );
    }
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
    store
        .mark_semantic_ready(luggage_application::RevisionAttempt {
            id: ready,
            retries: 1,
        })
        .unwrap();
    assert!(store.semantic_is_pending(ready).unwrap());
    assert!(!store.has_ready_memories().unwrap());
    store
        .mark_semantic_ready(luggage_application::RevisionAttempt::first(ready))
        .unwrap();
    store
        .mark_semantic_ready(luggage_application::RevisionAttempt::first(ready))
        .unwrap();
    assert!(store.has_ready_memories().unwrap());
    assert!(!store.semantic_is_pending(ready).unwrap());
    assert!(store.pending_memory(ready, 0, 0, 1024).unwrap().is_none());
    assert!(store.semantic_is_pending(failed).unwrap());
    store
        .mark_semantic_failed(luggage_application::RevisionAttempt {
            id: failed,
            retries: 1,
        })
        .unwrap();
    assert!(store.semantic_is_pending(failed).unwrap());
    store
        .mark_semantic_failed(luggage_application::RevisionAttempt::first(failed))
        .unwrap();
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

    fn embed_query(&self, input: &str, deadline: Instant) -> Result<Vec<f32>, EmbedError> {
        if Instant::now() >= deadline {
            return Err(EmbedError::DeadlineElapsed);
        }
        Ok(self.embed(&[input])?.pop().expect("singleton embedding"))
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
    points: BTreeMap<PointId, (PointPayload, Vec<f32>)>,
    losses: u64,
    exists: bool,
}

pub struct HeldUpsert {
    pub entered: mpsc::Receiver<()>,
    pub release: mpsc::Sender<()>,
}

impl FakeVectorStore {
    pub fn with_existing_collection() -> Self {
        Self {
            collection: Mutex::new(FakeCollection {
                exists: true,
                ..FakeCollection::default()
            }),
            ..Self::default()
        }
    }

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
        self.collection.lock().unwrap().points.extend(
            points
                .iter()
                .map(|point| (point.id, (point.payload.clone(), point.vector.clone()))),
        );
        if self.lose_next_ack.swap(false, Relaxed) {
            Err(VectorError::Timeout)
        } else {
            Ok(())
        }
    }

    fn search(
        &self,
        query: VectorSearch<'_>,
        deadline: Instant,
    ) -> Result<Vec<VectorMatch>, VectorError> {
        if Instant::now() >= deadline {
            return Err(VectorError::DeadlineElapsed);
        }
        if self.outage.load(Relaxed) {
            return Err(VectorError::Connect);
        }
        let collection = self.collection.lock().unwrap();
        if !collection.exists {
            return Err(VectorError::CollectionMissing);
        }
        let norm = |vector: &[f32]| {
            vector
                .iter()
                .map(|&x| f64::from(x).powi(2))
                .sum::<f64>()
                .sqrt()
        };
        let query_norm = norm(query.vector);
        let mut matches = Vec::new();
        for (id, (payload, vector)) in &collection.points {
            if !query.revision_hashes.contains(&payload.hash)
                || query.source.is_some_and(|key| key != &payload.key)
                || query.excluded_points.contains(id)
                || query.excluded_memories.iter().any(|excluded| {
                    excluded.key == payload.key
                        && excluded.hash == payload.hash
                        && excluded.position == payload.position
                })
            {
                continue;
            }
            if vector.len() != query.vector.len() {
                return Err(VectorError::Http);
            }
            let product = vector
                .iter()
                .zip(query.vector)
                .map(|(&a, &b)| f64::from(a) * f64::from(b))
                .sum::<f64>();
            let denominator = query_norm * norm(vector);
            let score = if denominator == 0. {
                0.
            } else {
                product / denominator
            };
            matches.push((score, *id, payload));
        }
        matches.sort_unstable_by(|a, b| b.0.total_cmp(&a.0).then_with(|| a.1.cmp(&b.1)));
        Ok(matches
            .into_iter()
            .take(VectorSearch::PAGE_SIZE)
            .map(|(_, id, payload)| VectorMatch {
                id,
                payload: Some(payload.clone()),
            })
            .collect())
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
        attempt: luggage_application::RevisionAttempt,
        state: FakeRevision,
    ) -> Result<(), luggage_application::SemanticStoreError> {
        let mut revisions = self.0.lock().unwrap();
        let entry = revisions.get_mut(&attempt.id.get()).ok_or_else(corrupt)?;
        if attempt.retries == 0 && matches!(entry, FakeRevision::Pending(_)) {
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
        attempt: luggage_application::RevisionAttempt,
    ) -> Result<(), luggage_application::SemanticStoreError> {
        self.finish(attempt, FakeRevision::Ready)
    }

    fn mark_semantic_failed(
        &self,
        attempt: luggage_application::RevisionAttempt,
    ) -> Result<(), luggage_application::SemanticStoreError> {
        self.finish(attempt, FakeRevision::Failed)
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
        vector_search_contract(&FakeVectorStore::default());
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
