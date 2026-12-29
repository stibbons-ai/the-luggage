use std::{sync::Arc, time::Duration};

use axum::http::request::Parts;
use luggage_application::{
    Ingestion, IngestionStore, MAX_JOB_SOURCES, ReciprocalRankFusion, Search, SearchOutcome,
    SearchStore, SearchStrategy,
};
use luggage_domain::{
    DomainError, EffectStatus, ErrorCode, JobId, RequestId, Retryability, SearchFilters, SearchHit,
    SearchLimit, SearchQuery, SourceKey,
};
use rmcp::{
    ErrorData, RoleServer, ServerHandler,
    model::{
        CallToolRequestParams, CallToolResponse, CallToolResult, Implementation, ListToolsResult,
        PaginatedRequestParams, ServerCapabilities, ServerConfig, Tool,
    },
    service::RequestContext,
};
use serde::{Deserialize, de::DeserializeOwned};
use serde_json::{Value, json};
use tokio::{
    sync::Semaphore,
    time::{Instant, sleep_until, timeout_at},
};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::wire;

const CALL_DEADLINE: Duration = Duration::from_secs(10);
pub const OPERATION_CAPACITY: usize = 8;
const INGEST: &str = "luggage_ingest";
const JOB: &str = "luggage_job";
const SEARCH: &str = "luggage_search";

type Start = Box<dyn Fn(&JobId) + Send + Sync>;

pub struct Tools<S> {
    ingestion: Arc<Ingestion<Arc<S>, Start>>,
    store: Arc<S>,
    submissions: OperationPool,
    status: OperationPool,
    search: OperationPool,
}

#[derive(Clone)]
struct OperationPool {
    admitted: Arc<Semaphore>,
    slot: Arc<Semaphore>,
}

impl OperationPool {
    fn new() -> Self {
        Self {
            admitted: Arc::new(Semaphore::new(OPERATION_CAPACITY)),
            slot: Arc::new(Semaphore::new(1)),
        }
    }
}

impl<S> Clone for Tools<S> {
    fn clone(&self) -> Self {
        Self {
            ingestion: self.ingestion.clone(),
            store: self.store.clone(),
            submissions: self.submissions.clone(),
            status: self.status.clone(),
            search: self.search.clone(),
        }
    }
}

impl<S: IngestionStore> Tools<S> {
    pub fn new(store: Arc<S>, start: impl Fn(&JobId) + Send + Sync + 'static) -> Self {
        Self {
            ingestion: Arc::new(Ingestion::new(store.clone(), Box::new(start) as Start)),
            store,
            submissions: OperationPool::new(),
            status: OperationPool::new(),
            search: OperationPool::new(),
        }
    }

    pub async fn drain(
        &self,
    ) -> (
        tokio::sync::SemaphorePermit<'_>,
        tokio::sync::SemaphorePermit<'_>,
        tokio::sync::SemaphorePermit<'_>,
    ) {
        let (writes, reads, search) = tokio::join!(
            self.submissions.slot.acquire(),
            self.status.slot.acquire(),
            self.search.slot.acquire()
        );
        (
            writes.expect("submission pool is open"),
            reads.expect("status pool is open"),
            search.expect("search pool is open"),
        )
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct IngestArgs {
    request_id: String,
    sources: Vec<SourceArgs>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SourceArgs {
    key: String,
    content: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct JobArgs {
    job_id: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SearchArgs {
    query: String,
    mode: String,
}

pub fn operation(name: &str) -> &'static str {
    match name {
        INGEST => "ingest",
        JOB => "job",
        SEARCH => "search",
        _ => "mcp",
    }
}

pub fn invalid(operation: &'static str, cause: &'static str) -> DomainError {
    wire::failure(ErrorCode::InvalidRequest, operation, cause)
}

pub fn failed(correlation: Uuid, error: &DomainError) -> CallToolResult {
    wire::log_failure(correlation, error);
    CallToolResult::structured_error(wire::error(error))
}

impl<S: IngestionStore + SearchStore + Send + Sync + 'static> Tools<S> {
    async fn execute(
        &self,
        request: CallToolRequestParams,
        disconnected: &CancellationToken,
    ) -> Result<Value, DomainError> {
        let op = operation(&request.name);
        let arguments = Value::Object(request.arguments.unwrap_or_default());
        let app = self.ingestion.clone();
        match request.name.as_ref() {
            INGEST => {
                let args: IngestArgs = decode(arguments, op)?;
                let request_id = RequestId::new(args.request_id)
                    .ok_or_else(|| invalid(op, "invalid_request_id"))?;
                let sources = args
                    .sources
                    .into_iter()
                    .map(|source| {
                        let key = SourceKey::new(source.key).ok_or_else(|| {
                            let mut error = invalid(op, "invalid_source_key");
                            error.request_id = Some(request_id.clone());
                            error
                        })?;
                        Ok((key, source.content.into_bytes()))
                    })
                    .collect::<Result<Vec<_>, DomainError>>()?;
                let id = request_id.clone();
                blocking(
                    &self.submissions,
                    op,
                    CALL_DEADLINE,
                    disconnected,
                    move |_| app.submit(request_id, sources),
                )
                .await
                .map(|job| wire::receipt(&job))
                .map_err(|mut error| {
                    error.request_id = Some(id);
                    error
                })
            }
            JOB => {
                let args: JobArgs = decode(arguments, op)?;
                let job_id =
                    JobId::new(args.job_id).ok_or_else(|| invalid(op, "invalid_job_id"))?;
                let id = job_id.clone();
                blocking(&self.status, op, CALL_DEADLINE, disconnected, move |_| {
                    app.job(job_id)
                })
                .await
                .map(|job| wire::receipt(&job))
                .map_err(|mut error| {
                    error.job_id = Some(id);
                    error
                })
            }
            SEARCH => {
                let SearchArgs { query, mode } = decode(arguments, op)?;
                if mode != "lexical" {
                    return Err(invalid(op, "invalid_tool_arguments"));
                }
                let query =
                    SearchQuery::new(query).ok_or_else(|| invalid(op, "invalid_search_query"))?;
                let store = self.store.clone();
                blocking(
                    &self.search,
                    op,
                    CALL_DEADLINE,
                    disconnected,
                    move |deadline| lexical_search(store.as_ref(), &query, deadline),
                )
                .await
                .map(|result| {
                    wire::search(
                        &result.vault,
                        result.hits.iter().map(|hit| {
                            wire::lexical_hit(
                                &hit.key,
                                hit.hash,
                                hit.heading.as_deref(),
                                hit.position,
                                &hit.excerpt,
                            )
                        }),
                    )
                })
            }
            _ => Err(invalid(op, "unknown_tool")),
        }
    }
}

fn lexical_search(
    store: &dyn SearchStore,
    query: &SearchQuery,
    deadline: std::time::Instant,
) -> Result<SearchOutcome, DomainError> {
    Search::new(store, &ReciprocalRankFusion).run(
        query,
        &SearchFilters::default(),
        SearchLimit::default(),
        SearchStrategy::Lexical,
        deadline,
    )
}

fn decode<T: DeserializeOwned>(value: Value, operation: &'static str) -> Result<T, DomainError> {
    serde_json::from_value(value).map_err(|_| invalid(operation, "invalid_tool_arguments"))
}

async fn blocking<T: Send + 'static>(
    pool: &OperationPool,
    operation: &'static str,
    budget: Duration,
    disconnected: &CancellationToken,
    call: impl FnOnce(std::time::Instant) -> Result<T, DomainError> + Send + 'static,
) -> Result<T, DomainError> {
    let deadline = Instant::now() + budget;
    let overloaded = |cause| {
        DomainError::new(
            ErrorCode::Overloaded,
            operation,
            cause,
            Retryability::Retryable,
            EffectStatus::NotApplied,
        )
    };
    let admitted = pool
        .admitted
        .clone()
        .try_acquire_owned()
        .map_err(|_| overloaded("operation_pool_full"))?;
    let acquire = pool.slot.clone().acquire_owned();
    #[cfg(test)]
    tokio::pin!(acquire);
    #[cfg(test)]
    let acquire = {
        let mut reported = false;
        std::future::poll_fn(move |cx| {
            let slot = acquire.as_mut().poll(cx);
            if slot.is_pending() && !reported {
                reported = true;
                tracing::info!(operation, "test_operation_waiting");
            }
            slot
        })
    };
    let slot = tokio::select! {
        biased;
        _ = disconnected.cancelled() => return Err(overloaded("caller_disconnected")),
        _ = sleep_until(deadline) => return Err(overloaded("operation_wait_deadline")),
        slot = acquire => slot.expect("operation pool is open"),
    };
    if disconnected.is_cancelled() {
        return Err(overloaded("caller_disconnected"));
    }
    if Instant::now() >= deadline {
        return Err(overloaded("operation_wait_deadline"));
    }
    let effect = if operation == "ingest" {
        EffectStatus::Unknown
    } else {
        EffectStatus::NotApplied
    };
    // Both permits follow the store call, not the lifetime of the HTTP handler.
    let task = tokio::task::spawn_blocking(move || {
        let (_slot, _admitted) = (slot, admitted);
        call(deadline.into_std())
    });
    match timeout_at(deadline, task).await {
        Ok(Ok(result)) => result,
        Ok(Err(_)) => Err(DomainError::new(
            ErrorCode::Internal,
            operation,
            "blocking_task_failed",
            Retryability::Permanent,
            effect,
        )),
        Err(_) => Err(DomainError::new(
            ErrorCode::DeadlineExceeded,
            operation,
            "operation_deadline",
            Retryability::Retryable,
            effect,
        )),
    }
}

fn definitions() -> &'static [Tool; 3] {
    static TOOLS: std::sync::LazyLock<[Tool; 3]> = std::sync::LazyLock::new(|| {
        let schema = |value: Value| value.as_object().expect("object schema").clone();
        [
            Tool::new(
                INGEST,
                "Durably accept original text; Markdown sections become searchable in the background.",
                schema(json!({
                    "type": "object", "required": ["request_id", "sources"], "additionalProperties": false,
                    "properties": {"request_id": {"type": "string"}, "sources": {"type": "array", "minItems": 1, "maxItems": MAX_JOB_SOURCES, "items": {
                        "type": "object", "required": ["key", "content"], "additionalProperties": false,
                        "properties": {"key": {"type": "string"}, "content": {"type": "string"}},
                    }}},
                })),
            ),
            Tool::new(
                JOB,
                "Read lexical and semantic readiness for a job and its sources.",
                schema(json!({
                    "type": "object", "required": ["job_id"], "additionalProperties": false,
                    "properties": {"job_id": {"type": "string"}},
                })),
            ),
            Tool::new(
                SEARCH,
                format!(
                    "Find memories matching all words in the active vault. Punctuation separates words (C++ finds C); case and diacritics are ignored. Query: at most {} UTF-8 bytes and {} tokens per term without spaces. Returned headings: at most {} UTF-8 bytes.",
                    SearchQuery::MAX_BYTES,
                    SearchQuery::MAX_TOKENS_PER_PHRASE,
                    SearchHit::MAX_HEADING_BYTES,
                ),
                schema(json!({
                    "type": "object", "required": ["query", "mode"], "additionalProperties": false,
                    "properties": {"query": {"type": "string", "maxLength": SearchQuery::MAX_BYTES},
                        "mode": {"type": "string", "enum": ["lexical"]}},
                })),
            ),
        ]
    });
    &TOOLS
}

fn correlation(context: &RequestContext<RoleServer>) -> Uuid {
    context
        .extensions
        .get::<Parts>()
        .and_then(|parts| parts.extensions.get::<Uuid>())
        .copied()
        .unwrap_or_else(Uuid::new_v4)
}

impl<S: IngestionStore + SearchStore + Send + Sync + 'static> ServerHandler for Tools<S> {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(ServerCapabilities::builder().enable_tools().build())
            .with_server_info(Implementation::new("luggage", env!("CARGO_PKG_VERSION")))
    }

    async fn list_tools(
        &self,
        _: Option<PaginatedRequestParams>,
        _: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, ErrorData> {
        Ok(ListToolsResult::with_all_items(definitions().to_vec()))
    }

    fn get_tool(&self, name: &str) -> Option<Tool> {
        definitions().iter().find(|tool| tool.name == name).cloned()
    }

    async fn call_tool(
        &self,
        request: CallToolRequestParams,
        context: RequestContext<RoleServer>,
    ) -> Result<CallToolResponse, ErrorData> {
        let result = match self.execute(request, &context.ct).await {
            Ok(reply) => CallToolResult::structured(reply),
            Err(error) => failed(correlation(&context), &error),
        };
        Ok(result.into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use luggage_application::{PreparedSource, StoreError, StoreFailure};
    use luggage_domain::AcceptedJob;
    use std::sync::{Mutex, mpsc};
    use tokio::{sync::oneshot, time::timeout};

    struct StalledStore {
        entered: Mutex<Option<oneshot::Sender<()>>>,
        release: Mutex<mpsc::Receiver<()>>,
    }

    impl IngestionStore for StalledStore {
        fn submit(
            &self,
            _: &RequestId,
            _: &JobId,
            _: &[PreparedSource],
        ) -> Result<AcceptedJob, StoreError> {
            let _ = self.entered.lock().unwrap().take().unwrap().send(());
            let _ = self.release.lock().unwrap().recv();
            Err(StoreError::submit(StoreFailure::Other))
        }

        fn job(&self, _: &JobId) -> Result<AcceptedJob, StoreError> {
            Err(StoreError::read(StoreFailure::NotFound))
        }
    }

    #[tokio::test]
    async fn search_deadline_releases_slot_for_the_next_search() {
        use luggage_application::ExtractionStore;
        use luggage_domain::{Memory, VaultName};
        use luggage_sqlite::SqliteStore;

        let dir = tempfile::tempdir().unwrap();
        let (store, _) = SqliteStore::open(
            &dir.path().join("vault"),
            VaultName::new("work".into()).unwrap(),
            luggage_ollama::model(),
        )
        .unwrap();
        let store = Arc::new(store);
        let tools = Tools::new(store.clone(), |_| {});
        let job = tools
            .ingestion
            .submit(
                RequestId::new("load".into()).unwrap(),
                vec![(
                    SourceKey::new("sample".into()).unwrap(),
                    b"original".to_vec(),
                )],
            )
            .unwrap();
        let revision = store.job_revisions(&job.job_id).unwrap()[0];
        let body = "0,".repeat(128 * 1024);
        let mut memories = (0..64)
            .map(|_| Memory {
                text: &body,
                heading: None,
            })
            .collect::<Vec<_>>();
        memories.push(Memory {
            text: "quick needle",
            heading: None,
        });
        store.complete_revision(revision, &memories).unwrap();

        let store = tools.store.clone();
        let phrase = SearchQuery::new("0-".repeat(31) + "0").unwrap();
        let disconnected = CancellationToken::new();
        let error = blocking(
            &tools.search,
            "search",
            Duration::from_millis(40),
            &disconnected,
            move |deadline| lexical_search(store.as_ref(), &phrase, deadline),
        )
        .await
        .unwrap_err();
        assert_eq!(
            (error.code, error.cause),
            (ErrorCode::DeadlineExceeded, "operation_deadline")
        );

        let store = tools.store;
        let next = blocking(
            &tools.search,
            "search",
            Duration::from_secs(1),
            &disconnected,
            move |deadline| {
                lexical_search(
                    store.as_ref(),
                    &SearchQuery::new("needle".into()).unwrap(),
                    deadline,
                )
            },
        )
        .await
        .expect("expired search still holds the slot");
        assert_eq!(next.hits.len(), 1);
        assert_eq!(next.hits[0].excerpt, "quick needle");
    }

    #[tokio::test]
    async fn operation_deadline_keeps_submission_slot_until_store_finishes() {
        let (entered, started) = oneshot::channel();
        let (release, stalled) = mpsc::channel();
        let tools = Tools::new(
            Arc::new(StalledStore {
                entered: Mutex::new(Some(entered)),
                release: Mutex::new(stalled),
            }),
            |_| {},
        );
        let app = tools.ingestion.clone();
        let pool = tools.submissions.clone();
        let running = tokio::spawn(async move {
            blocking(
                &pool,
                "ingest",
                Duration::from_millis(30),
                &CancellationToken::new(),
                move |_| {
                    app.submit(
                        RequestId::new("one".into()).unwrap(),
                        vec![(SourceKey::new("source".into()).unwrap(), vec![1])],
                    )
                },
            )
            .await
        });
        timeout(Duration::from_secs(1), started)
            .await
            .unwrap()
            .unwrap();
        let error = timeout(Duration::from_secs(1), running)
            .await
            .unwrap()
            .unwrap()
            .unwrap_err();
        assert_eq!(
            (error.code, error.retryability, error.effect),
            (
                ErrorCode::DeadlineExceeded,
                Retryability::Retryable,
                EffectStatus::Unknown
            )
        );
        let next = blocking::<AcceptedJob>(
            &tools.submissions,
            "ingest",
            Duration::from_millis(30),
            &CancellationToken::new(),
            |_| panic!("an expired waiter must not reach the store"),
        )
        .await
        .unwrap_err();
        assert_eq!(
            (next.code, next.effect),
            (ErrorCode::Overloaded, EffectStatus::NotApplied)
        );
        let app = tools.ingestion.clone();
        let read = blocking(
            &tools.status,
            "job",
            CALL_DEADLINE,
            &CancellationToken::new(),
            move |_| app.job(JobId::new("unknown".into()).unwrap()),
        )
        .await
        .unwrap_err();
        assert_eq!(read.code, ErrorCode::JobNotFound);
        let mut finish = std::pin::pin!(crate::server::finish(std::future::ready(()), &tools));
        let state =
            std::future::poll_fn(|cx| std::task::Poll::Ready(finish.as_mut().poll(cx))).await;
        assert!(
            state.is_pending(),
            "shutdown left a dispatched write running"
        );
        release.send(()).unwrap();
        timeout(Duration::from_secs(1), finish).await.unwrap();
    }

    #[tokio::test]
    async fn shutdown_leaves_the_slot_to_a_request_still_being_served() {
        let tools = Tools::new(
            Arc::new(StalledStore {
                entered: Mutex::new(None),
                release: Mutex::new(mpsc::channel().1),
            }),
            |_| {},
        );
        let serving = async {
            tokio::task::yield_now().await;
            let app = tools.ingestion.clone();
            blocking(
                &tools.status,
                "job",
                CALL_DEADLINE,
                &CancellationToken::new(),
                move |_| app.job(JobId::new("unknown".into()).unwrap()),
            )
            .await
        };
        let served = timeout(
            Duration::from_secs(1),
            crate::server::finish(serving, &tools),
        )
        .await
        .expect("shutdown must not starve a served request");
        assert_eq!(served.unwrap_err().code, ErrorCode::JobNotFound);
    }
}
