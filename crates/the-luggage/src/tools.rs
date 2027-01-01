use std::{
    path::PathBuf,
    sync::{Arc, Weak},
    time::Duration,
};

use axum::http::request::Parts;
use luggage_application::{
    Ingestion, IngestionStore, MAX_JOB_SOURCES, ReciprocalRankFusion, Search, SearchStore,
    SearchStrategy, SemanticPeers, SourceChange, SourceInput, WorkflowStart,
};
use luggage_domain::{
    DomainError, EffectStatus, ErrorCode, JobId, RequestId, Retryability, SearchMode, SourceKey,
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

use crate::{
    search_wire,
    server_path::{self, ApprovedRoots},
    wire::{self, supplied},
};

const CALL_DEADLINE: Duration = Duration::from_secs(10);
pub const OPERATION_CAPACITY: usize = 8;
const INGEST: &str = "luggage_ingest";
const JOB: &str = "luggage_job";
const SEARCH: &str = "luggage_search";

#[derive(Clone)]
pub(crate) enum PathAccess {
    Allowed(ApprovedRoots),
    OversizedBody,
}

type Start = Box<dyn WorkflowStart + Send + Sync>;

pub struct Tools<S> {
    ingestion: Arc<Ingestion<Arc<S>, Start>>,
    store: Arc<S>,
    submissions: OperationPool,
    path_reads: OperationPool,
    status: OperationPool,
    search: OperationPool,
    semantic_search: OperationPool,
    peers: Weak<SemanticPeers>,
    #[cfg(test)]
    before_path_read: Option<Arc<dyn Fn() + Send + Sync>>,
}

#[derive(Clone)]
struct OperationPool {
    admitted: Arc<Semaphore>,
    slot: Arc<Semaphore>,
    #[cfg(test)]
    waiting: Arc<tokio::sync::Notify>,
}

impl OperationPool {
    fn new(slots: usize) -> Self {
        Self {
            admitted: Arc::new(Semaphore::new(OPERATION_CAPACITY)),
            slot: Arc::new(Semaphore::new(slots)),
            #[cfg(test)]
            waiting: Arc::new(tokio::sync::Notify::new()),
        }
    }
}

impl<S> Clone for Tools<S> {
    fn clone(&self) -> Self {
        Self {
            ingestion: self.ingestion.clone(),
            store: self.store.clone(),
            submissions: self.submissions.clone(),
            path_reads: self.path_reads.clone(),
            status: self.status.clone(),
            search: self.search.clone(),
            semantic_search: self.semantic_search.clone(),
            peers: self.peers.clone(),
            #[cfg(test)]
            before_path_read: self.before_path_read.clone(),
        }
    }
}

impl<S: IngestionStore> Tools<S> {
    pub fn new(
        store: Arc<S>,
        peers: Weak<SemanticPeers>,
        start: impl WorkflowStart + Send + Sync + 'static,
    ) -> Self {
        Self {
            ingestion: Arc::new(Ingestion::new(store.clone(), Box::new(start) as Start)),
            store,
            submissions: OperationPool::new(1),
            path_reads: OperationPool::new(1),
            status: OperationPool::new(1),
            search: OperationPool::new(1),
            semantic_search: OperationPool::new(OPERATION_CAPACITY),
            peers,
            #[cfg(test)]
            before_path_read: None,
        }
    }

    pub async fn drain(&self) {
        let (submissions, paths, status, search, semantic) = tokio::join!(
            self.submissions.slot.acquire(),
            self.path_reads.slot.acquire(),
            self.status.slot.acquire(),
            self.search.slot.acquire(),
            self.semantic_search
                .slot
                .acquire_many(OPERATION_CAPACITY as u32),
        );
        assert!(
            submissions.is_ok()
                && paths.is_ok()
                && status.is_ok()
                && search.is_ok()
                && semantic.is_ok()
        );
    }
}

enum IngestArgs {
    Supplied(SuppliedArgs),
    Path(PathArgs),
}

impl IngestArgs {
    fn decode(arguments: Value) -> Result<Self, DomainError> {
        if arguments.get("path").is_some() {
            decode(arguments, "ingest").map(Self::Path)
        } else {
            decode(arguments, "ingest").map(Self::Supplied)
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SuppliedArgs {
    request_id: String,
    sources: Vec<SourceArgs>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PathArgs {
    request_id: String,
    path: PathBuf,
    #[serde(default)]
    dry_run: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SourceArgs {
    #[serde(rename = "type", default)]
    kind: IngestSourceType,
    #[serde(default, deserialize_with = "supplied")]
    key: Option<Value>,
    content: String,
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "snake_case")]
enum IngestSourceType {
    #[default]
    Markdown,
    Session,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct JobArgs {
    job_id: String,
    #[serde(default)]
    retry_failed: bool,
}

pub fn operation(name: &str, retry_failed: &Value) -> &'static str {
    match name {
        INGEST => "ingest",
        JOB if retry_failed == true => "retry",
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
    async fn call_result(
        &self,
        request: CallToolRequestParams,
        caller: &CancellationToken,
        correlation: Uuid,
        access: Option<PathAccess>,
    ) -> CallToolResult {
        match self.execute(request, caller, correlation, access).await {
            Ok(reply) => CallToolResult::structured(reply),
            Err(error) => failed(correlation, &error),
        }
    }

    async fn execute(
        &self,
        request: CallToolRequestParams,
        disconnected: &CancellationToken,
        correlation: Uuid,
        path_access: Option<PathAccess>,
    ) -> Result<Value, DomainError> {
        let deadline = Instant::now() + CALL_DEADLINE;
        let arguments = Value::Object(request.arguments.unwrap_or_default());
        let op = operation(&request.name, &arguments["retry_failed"]);
        match request.name.as_ref() {
            INGEST => {
                let (request, sources) = match IngestArgs::decode(arguments)? {
                    IngestArgs::Supplied(SuppliedArgs {
                        request_id,
                        sources,
                    }) => (request_id, sources),
                    IngestArgs::Path(PathArgs {
                        request_id,
                        path,
                        dry_run,
                    }) => {
                        let id = RequestId::new(request_id)
                            .ok_or_else(|| invalid(op, "invalid_request_id"))?;
                        return self
                            .ingest_path(&id, path, dry_run, path_access, deadline, disconnected)
                            .await
                            .map_err(|mut error| {
                                error.request_id = Some(id);
                                error
                            });
                    }
                };
                let request_id =
                    RequestId::new(request).ok_or_else(|| invalid(op, "invalid_request_id"))?;
                if sources.len() > MAX_JOB_SOURCES {
                    let mut error = invalid(op, "too_many_sources");
                    error.request_id = Some(request_id);
                    return Err(error);
                }
                let sources = sources
                    .into_iter()
                    .enumerate()
                    .map(|(index, source)| {
                        let invalid_key = || {
                            let mut error = invalid(op, "invalid_source_key");
                            error.request_id = Some(request_id.clone());
                            error.source_index = Some(
                                u8::try_from(index).expect("submission source count is bounded"),
                            );
                            error
                        };
                        match (source.kind, source.key) {
                            (IngestSourceType::Markdown, Some(Value::String(key))) => {
                                let key = SourceKey::new(key).ok_or_else(invalid_key)?;
                                Ok(SourceInput::Markdown(key, source.content))
                            }
                            (IngestSourceType::Session, None) => {
                                Ok(SourceInput::Session(source.content))
                            }
                            _ => Err(invalid_key()),
                        }
                    })
                    .collect::<Result<Vec<_>, DomainError>>()?;
                self.submit_sources(&request_id, sources, deadline, disconnected)
                    .await
            }
            JOB => {
                let args: JobArgs = decode(arguments, op)?;
                let job_id =
                    JobId::new(args.job_id).ok_or_else(|| invalid(op, "invalid_job_id"))?;
                let id = job_id.clone();
                let pool = if args.retry_failed {
                    &self.submissions
                } else {
                    &self.status
                };
                let app = self.ingestion.clone();
                blocking_until(pool, op, deadline, effect(op), disconnected, move |_| {
                    if args.retry_failed {
                        app.retry_failed(job_id)
                    } else {
                        app.job(job_id)
                    }
                })
                .await
                .map(|job| wire::receipt(&job))
                .map_err(|mut error| {
                    error.job_id = Some(id);
                    error
                })
            }
            SEARCH => {
                let args = search_wire::Request::parse(arguments)?;
                let pool = if args.mode == SearchMode::Lexical {
                    &self.search
                } else {
                    &self.semantic_search
                };
                let store = self.store.clone();
                let peers = self.peers.clone();
                blocking_until(
                    pool,
                    op,
                    deadline,
                    EffectStatus::NotApplied,
                    disconnected,
                    move |deadline| {
                        let peers = peers.upgrade().ok_or_else(|| {
                            wire::failure(ErrorCode::Internal, op, "semantic_peers_stopped")
                        })?;
                        // Load the tokenizer before the peer wait, not in the rendering reserve.
                        let _ = peers.embedder.count_tokens("");
                        let strategy = match args.mode {
                            SearchMode::Lexical => SearchStrategy::Lexical,
                            SearchMode::Hybrid => SearchStrategy::Hybrid(peers.search()),
                            SearchMode::Semantic => SearchStrategy::Semantic(peers.search()),
                        };
                        let outcome = Search::new(store.as_ref(), &ReciprocalRankFusion).run(
                            &args.query,
                            &args.filters,
                            args.limit,
                            strategy,
                            deadline,
                            &|error| wire::log_failure(correlation, error),
                        )?;
                        search_wire::render(outcome, args.budget, peers.embedder.as_ref(), deadline)
                    },
                )
                .await
            }
            _ => Err(invalid(op, "unknown_tool")),
        }
    }

    async fn submit_sources(
        &self,
        id: &RequestId,
        sources: Vec<SourceInput>,
        deadline: Instant,
        disconnected: &CancellationToken,
    ) -> Result<Value, DomainError> {
        let app = self.ingestion.clone();
        let request_id = id.clone();
        blocking_until(
            &self.submissions,
            "ingest",
            deadline,
            EffectStatus::Unknown,
            disconnected,
            move |_| app.submit_sources(request_id, sources, &luggage_session::Session),
        )
        .await
        .map(|job| wire::receipt(&job))
        .map_err(|mut error| {
            error.request_id = Some(id.clone());
            error
        })
    }

    async fn ingest_path(
        &self,
        id: &RequestId,
        path: PathBuf,
        dry_run: bool,
        access: Option<PathAccess>,
        deadline: Instant,
        disconnected: &CancellationToken,
    ) -> Result<Value, DomainError> {
        let roots = match access {
            Some(PathAccess::Allowed(roots)) => roots,
            Some(PathAccess::OversizedBody) => {
                return Err(wire::failure(
                    ErrorCode::PayloadTooLarge,
                    "ingest",
                    "path_body_too_large",
                ));
            }
            None => {
                return Err(wire::failure(
                    ErrorCode::Unauthorized,
                    "ingest",
                    "server_path_not_allowed",
                ));
            }
        };
        #[cfg(test)]
        let before_read = self.before_path_read.clone();
        let source = blocking_until(
            &self.path_reads,
            "ingest",
            deadline,
            EffectStatus::NotApplied,
            disconnected,
            move |_| {
                #[cfg(test)]
                if let Some(hook) = before_read {
                    hook();
                }
                server_path::read(&path, &roots, dry_run)
            },
        )
        .await?;
        if dry_run {
            let change = if let Some(source) = source {
                let app = self.ingestion.clone();
                let id = id.clone();
                Some(
                    match blocking_until(
                        &self.status,
                        "ingest",
                        deadline,
                        EffectStatus::NotApplied,
                        disconnected,
                        move |_| app.preview(id, source, &luggage_session::Session),
                    )
                    .await?
                    {
                        SourceChange::New => "new",
                        SourceChange::Modified => "modified",
                        SourceChange::Unchanged => "unchanged",
                    },
                )
            } else {
                None
            };
            return Ok(json!({
                "schema_version": 1, "vault": self.store.vault_name().as_str(), "change": change,
            }));
        }
        let source = source.expect("directory preview is dry-run only");
        self.submit_sources(id, vec![source], deadline, disconnected)
            .await
    }
}

fn decode<T: DeserializeOwned>(value: Value, operation: &'static str) -> Result<T, DomainError> {
    serde_json::from_value(value).map_err(|_| invalid(operation, "invalid_tool_arguments"))
}

fn effect(operation: &str) -> EffectStatus {
    if matches!(operation, "ingest" | "retry") {
        EffectStatus::Unknown
    } else {
        EffectStatus::NotApplied
    }
}

#[cfg(test)]
async fn blocking<T: Send + 'static>(
    pool: &OperationPool,
    operation: &'static str,
    budget: Duration,
    disconnected: &CancellationToken,
    call: impl FnOnce(std::time::Instant) -> Result<T, DomainError> + Send + 'static,
) -> Result<T, DomainError> {
    blocking_until(
        pool,
        operation,
        Instant::now() + budget,
        effect(operation),
        disconnected,
        call,
    )
    .await
}

async fn blocking_until<T: Send + 'static>(
    pool: &OperationPool,
    operation: &'static str,
    deadline: Instant,
    effect: EffectStatus,
    disconnected: &CancellationToken,
    call: impl FnOnce(std::time::Instant) -> Result<T, DomainError> + Send + 'static,
) -> Result<T, DomainError> {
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
                pool.waiting.notify_one();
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
    // Both permits follow the store call, not the lifetime of the HTTP handler.
    let work = move || {
        let (_slot, _admitted) = (slot, admitted);
        call(deadline.into_std())
    };
    let task = async {
        if operation == "search" {
            // A detached search can own the last peer Arc; drop it on a native thread.
            let (send, receive) = tokio::sync::oneshot::channel();
            std::thread::Builder::new()
                .name("luggage-search".into())
                .spawn(move || {
                    let _ = send.send(work());
                })
                .ok()?;
            receive.await.ok()
        } else {
            tokio::task::spawn_blocking(work).await.ok()
        }
    };
    match timeout_at(deadline, task).await {
        Ok(Some(result)) => result,
        Ok(None) => Err(DomainError::new(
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
                "Accept Markdown or complete Claude Code/omp sessions; make memories searchable in the background.",
                schema(json!({
                    "type": "object", "required": ["request_id", "sources"], "additionalProperties": false,
                    "properties": {"request_id": {"type": "string"}, "sources": {"type": "array", "minItems": 1, "maxItems": MAX_JOB_SOURCES, "items": {
                        "type": "object", "required": ["content"], "additionalProperties": false,
                        "properties": {"type": {"type": "string", "enum": ["markdown", "session"], "default": "markdown"},
                                       "key": {"type": "string"}, "content": {"type": "string"}},
                        "if": {"required": ["type"], "properties": {"type": {"const": "session"}}},
                        "then": {"not": {"required": ["key"]}},
                        "else": {"required": ["key"]},
                    }}},
                })),
            ),
            Tool::new(
                JOB,
                "Read job and source readiness. Set retry_failed to retry only failed sources.",
                schema(json!({
                    "type": "object", "required": ["job_id"], "additionalProperties": false,
                    "properties": {"job_id": {"type": "string"}, "retry_failed": {"type": "boolean", "default": false}},
                })),
            ),
            Tool::new(
                SEARCH,
                "Find memories by words and meaning in the active vault.",
                schema(search_wire::schema()),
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
        let correlation = correlation(&context);
        let access = context
            .extensions
            .get::<Parts>()
            .and_then(|parts| parts.extensions.get::<PathAccess>())
            .cloned();
        Ok(self
            .call_result(request, &context.ct, correlation, access)
            .await
            .into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use luggage_application::{
        PreparedSource, RevisionAttempt, SearchOutcome, StoreError, StoreFailure,
    };
    use luggage_domain::{AcceptedJob, SearchFilters, SearchLimit, SearchQuery};
    use std::sync::{Mutex, mpsc};
    use tokio::{sync::oneshot, time::timeout};

    struct StalledStore {
        entered: Mutex<Option<oneshot::Sender<()>>>,
        release: Mutex<mpsc::Receiver<()>>,
    }

    impl StalledStore {
        fn stall(&self) -> StoreError {
            let _ = self.entered.lock().unwrap().take().unwrap().send(());
            let _ = self.release.lock().unwrap().recv();
            StoreError::submit(StoreFailure::Other)
        }
    }

    impl IngestionStore for StalledStore {
        fn preview(
            &self,
            _: &RequestId,
            _: &PreparedSource,
        ) -> Result<luggage_application::SourceChange, StoreError> {
            Err(self.stall())
        }

        fn submit(
            &self,
            _: &RequestId,
            _: &JobId,
            _: &[PreparedSource],
        ) -> Result<AcceptedJob, StoreError> {
            Err(self.stall())
        }

        fn job(&self, _: &JobId) -> Result<AcceptedJob, StoreError> {
            Err(StoreError::read(StoreFailure::NotFound))
        }

        fn retry_failed(
            &self,
            _: &JobId,
        ) -> Result<(AcceptedJob, Vec<RevisionAttempt>), StoreError> {
            unreachable!()
        }
    }

    impl SearchStore for StalledStore {
        fn vault_name(&self) -> &luggage_domain::VaultName {
            unreachable!()
        }

        fn lexical_candidates(
            &self,
            _: &SearchQuery,
            _: &SearchFilters,
            _: std::time::Instant,
        ) -> Result<Vec<luggage_domain::MemoryId>, StoreError> {
            unreachable!()
        }

        fn semantic_scope(
            &self,
            _: &SearchFilters,
            _: std::time::Instant,
        ) -> Result<Vec<luggage_domain::ContentHash>, StoreError> {
            unreachable!()
        }

        fn resolve_chunks(
            &self,
            _: &[luggage_application::VectorMatch],
            _: &SearchFilters,
            _: std::time::Instant,
        ) -> Result<Vec<Option<luggage_domain::MemoryId>>, StoreError> {
            unreachable!()
        }

        fn search_hits(
            &self,
            _: &SearchQuery,
            _: &SearchFilters,
            _: &[luggage_application::RankedMemory],
            _: SearchLimit,
            _: std::time::Instant,
        ) -> Result<Vec<luggage_domain::SearchHit>, StoreError> {
            unreachable!()
        }
    }

    #[tokio::test]
    async fn degraded_search_logs_before_fallible_work_or_receiver_loss() {
        use luggage_application::{
            EmbedError, Embedder, MissingPoints, Point, PointId, RankedMemory, VectorError,
            VectorMatch, VectorReadError, VectorSearch, VectorStore,
        };
        use luggage_domain::{ContentHash, MemoryId, SearchHit, VaultName};
        use std::{fs, time::Instant};

        struct FailedPeer(bool);

        impl Embedder for FailedPeer {
            fn count_tokens(&self, _: &str) -> Result<usize, EmbedError> {
                if self.0 {
                    Err(EmbedError::Tokenizer)
                } else {
                    Ok(1)
                }
            }
            fn embed(&self, _: &[&str]) -> Result<Vec<Vec<f32>>, EmbedError> {
                unreachable!()
            }
            fn embed_query(&self, _: &str, _: Instant) -> Result<Vec<f32>, EmbedError> {
                Err(EmbedError::Connect)
            }
        }

        impl VectorStore for FailedPeer {
            fn missing(&self, _: &[PointId]) -> Result<MissingPoints, VectorReadError> {
                unreachable!()
            }
            fn upsert(&self, _: &[Point]) -> Result<(), VectorError> {
                unreachable!()
            }
            fn search(
                &self,
                _: VectorSearch<'_>,
                _: Instant,
            ) -> Result<Vec<VectorMatch>, VectorError> {
                unreachable!("embedding failed first")
            }
        }

        type Gate = Mutex<(Option<oneshot::Sender<()>>, mpsc::Receiver<()>)>;

        struct Vault {
            name: VaultName,
            corrupt: bool,
            gate: Option<Gate>,
        }

        impl IngestionStore for Vault {
            fn preview(
                &self,
                _: &RequestId,
                _: &PreparedSource,
            ) -> Result<luggage_application::SourceChange, StoreError> {
                unreachable!()
            }

            fn submit(
                &self,
                _: &RequestId,
                _: &JobId,
                _: &[PreparedSource],
            ) -> Result<AcceptedJob, StoreError> {
                unreachable!()
            }
            fn job(&self, _: &JobId) -> Result<AcceptedJob, StoreError> {
                unreachable!()
            }
            fn retry_failed(
                &self,
                _: &JobId,
            ) -> Result<(AcceptedJob, Vec<RevisionAttempt>), StoreError> {
                unreachable!()
            }
        }

        impl SearchStore for Vault {
            fn vault_name(&self) -> &VaultName {
                &self.name
            }
            fn lexical_candidates(
                &self,
                _: &SearchQuery,
                _: &SearchFilters,
                _: Instant,
            ) -> Result<Vec<MemoryId>, StoreError> {
                Ok(Vec::new())
            }
            fn semantic_scope(
                &self,
                _: &SearchFilters,
                _: Instant,
            ) -> Result<Vec<ContentHash>, StoreError> {
                Ok(vec![ContentHash::new([1; 32])])
            }
            fn resolve_chunks(
                &self,
                _: &[VectorMatch],
                _: &SearchFilters,
                _: Instant,
            ) -> Result<Vec<Option<MemoryId>>, StoreError> {
                unreachable!()
            }
            fn search_hits(
                &self,
                _: &SearchQuery,
                _: &SearchFilters,
                _: &[RankedMemory],
                _: SearchLimit,
                _: Instant,
            ) -> Result<Vec<SearchHit>, StoreError> {
                if let Some(gate) = &self.gate {
                    let mut gate = gate.lock().unwrap();
                    gate.0.take().unwrap().send(()).unwrap();
                    gate.1.recv_timeout(Duration::from_secs(2)).unwrap();
                }
                if self.corrupt {
                    Err(StoreError::search(StoreFailure::Corrupt))
                } else {
                    Ok(Vec::new())
                }
            }
        }

        // The global subscriber must see the native worker; isolate it from other tests.
        const CHILD: &str = "LUGGAGE_DEGRADED_LOG_TEST_CHILD";
        if std::env::var_os(CHILD).is_none() {
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "tools::tests::degraded_search_logs_before_fallible_work_or_receiver_loss",
                ])
                .env(CHILD, "1")
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "{}",
                String::from_utf8_lossy(&output.stdout)
            );
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        let log = dir.path().join("events");
        let file = fs::File::create(&log).unwrap();
        let subscriber = tracing_subscriber::fmt()
            .json()
            .with_writer(move || file.try_clone().unwrap())
            .finish();
        tracing::subscriber::set_global_default(subscriber).unwrap();

        for (corrupt, counter, drop_receiver) in [
            (true, false, false),
            (false, true, false),
            (false, false, true),
            (false, false, false),
        ] {
            let peers = Arc::new(SemanticPeers::new(
                FailedPeer(counter),
                FailedPeer(false),
                luggage_ollama::model(),
            ));
            let (entered, waiting) = oneshot::channel();
            let (release, stalled) = mpsc::channel();
            let store = Arc::new(Vault {
                name: VaultName::new("work".into()).unwrap(),
                corrupt,
                gate: drop_receiver.then(|| Mutex::new((Some(entered), stalled))),
            });
            let tools = Tools::new(
                store,
                Arc::downgrade(&peers),
                luggage_contracts::NoWorkflowStart,
            );
            let correlation = Uuid::new_v4();
            let request =
                serde_json::from_value(json!({"name":SEARCH,"arguments":{"query":"needle"}}))
                    .unwrap();
            let worker = tools.clone();
            let task = tokio::spawn(async move {
                match worker
                    .execute(request, &CancellationToken::new(), correlation, None)
                    .await
                {
                    Ok(reply) => CallToolResult::structured(reply),
                    Err(error) => failed(correlation, &error),
                }
            });
            let fields = || {
                fs::read_to_string(&log)
                    .unwrap()
                    .lines()
                    .filter_map(|line| serde_json::from_str::<Value>(line).ok())
                    .map(|mut line| line["fields"].take())
                    .filter(|fields| fields["correlation_id"] == correlation.to_string())
                    .collect::<Vec<_>>()
            };
            if drop_receiver {
                timeout(Duration::from_secs(2), waiting)
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(
                    fields().len(),
                    1,
                    "peer event must exist before hydration finishes"
                );
                task.abort();
                assert!(task.await.unwrap_err().is_cancelled());
                release.send(()).unwrap();
                timeout(Duration::from_secs(2), tools.drain())
                    .await
                    .unwrap();
            } else {
                let reply = timeout(Duration::from_secs(2), task)
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(reply.is_error.unwrap_or(false), corrupt || counter);
            }
            let events = fields();
            assert_eq!(events[0]["cause"], "embedding_connect");
            assert_eq!(events[0]["code"], "semantic_search_unavailable");
            assert_eq!(events[0]["effect"], "not_applied");
            assert_eq!(
                events.len(),
                1 + usize::from(corrupt || counter),
                "{events:?}"
            );
            if counter {
                assert_eq!(events[1]["cause"], "embedding_tokenizer");
            } else if corrupt {
                assert_eq!(events[1]["cause"], "storage_corrupt");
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
            &|_| unreachable!("lexical search cannot degrade"),
        )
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
        let tools = Tools::new(
            store.clone(),
            Weak::new(),
            luggage_contracts::NoWorkflowStart,
        );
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
                text: body.as_str().into(),
                heading: None,
            })
            .collect::<Vec<_>>();
        memories.push(Memory {
            text: "quick needle".into(),
            heading: None,
        });
        store
            .complete_revision(RevisionAttempt::first(revision), &memories)
            .unwrap();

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
    async fn stalled_path_read_leaves_other_operations_live_and_drains() {
        let scratch = tempfile::tempdir().unwrap();
        let (store, _) = luggage_sqlite::SqliteStore::open(
            &scratch.path().join("vault"),
            luggage_domain::VaultName::new("work".into()).unwrap(),
            luggage_ollama::model(),
        )
        .unwrap();
        let peers = Arc::new(SemanticPeers::new(
            luggage_contracts::FakeEmbedder::default(),
            luggage_contracts::FakeVectorStore::default(),
            luggage_ollama::model(),
        ));
        let tools = Tools::new(
            Arc::new(store),
            Arc::downgrade(&peers),
            luggage_contracts::NoWorkflowStart,
        );
        let (entered, waiting) = oneshot::channel();
        let (release, stalled) = mpsc::channel();
        let pool = tools.path_reads.clone();
        let holder = tokio::spawn(async move {
            blocking_until(
                &pool,
                "ingest",
                Instant::now() + Duration::from_millis(100),
                EffectStatus::NotApplied,
                &CancellationToken::new(),
                move |_| {
                    entered.send(()).unwrap();
                    let _ = stalled.recv();
                    Ok(())
                },
            )
            .await
        });
        timeout(Duration::from_secs(2), waiting)
            .await
            .unwrap()
            .unwrap();
        let error = holder.await.unwrap().unwrap_err();
        assert_eq!(
            (error.code, error.effect),
            (ErrorCode::DeadlineExceeded, EffectStatus::NotApplied)
        );
        let stop = CancellationToken::new();
        let call = |name, arguments| {
            tools.execute(
                serde_json::from_value(json!({"name":name,"arguments":arguments})).unwrap(),
                &stop,
                Uuid::new_v4(),
                None,
            )
        };
        timeout(Duration::from_secs(2), async {
            let receipt = call(
                INGEST,
                json!({"request_id":"one","sources":[{"key":"sample","content":"needle"}]}),
            )
            .await
            .unwrap();
            let status = call(JOB, json!({"job_id":receipt["job_id"]}))
                .await
                .unwrap();
            assert_eq!(status["request_id"], "one");
            let search = call(SEARCH, json!({"query":"needle","mode":"lexical"}))
                .await
                .unwrap();
            assert_eq!(search["vault"], "work");
        })
        .await
        .unwrap();
        let drain = tools.drain();
        tokio::pin!(drain);
        assert!(
            timeout(Duration::from_millis(20), &mut drain)
                .await
                .is_err()
        );
        release.send(()).unwrap();
        timeout(Duration::from_secs(1), drain).await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn path_call_spends_one_deadline_across_both_stages() {
        use std::{fs, future::poll_fn, task::Poll};
        use tokio::time::advance;

        #[derive(Clone, Copy, PartialEq, Debug)]
        enum Stop {
            Reading,
            Queued,
            Running,
            Disconnected,
        }

        let scratch = tempfile::tempdir().unwrap();
        let log = scratch.path().join("events");
        let file = fs::File::create(&log).unwrap();
        let subscriber = tracing_subscriber::fmt()
            .json()
            .with_writer(move || file.try_clone().unwrap())
            .finish();
        let _tracing = tracing::subscriber::set_default(subscriber);
        let path = scratch.path().join("private-path.md");
        fs::write(&path, "private-content").unwrap();
        for dry in [false, true] {
            for stage in [
                Stop::Reading,
                Stop::Queued,
                Stop::Running,
                Stop::Disconnected,
            ] {
                let (started_read, read_entered) = oneshot::channel();
                let (release_read, read_gate) = mpsc::channel();
                let read_gate = Mutex::new((Some(started_read), read_gate));
                let (started_store, mut store_entered) = oneshot::channel();
                let (release_store, store_gate) = mpsc::channel();
                let mut tools = Tools::new(
                    Arc::new(StalledStore {
                        entered: Mutex::new(Some(started_store)),
                        release: Mutex::new(store_gate),
                    }),
                    Weak::new(),
                    luggage_contracts::NoWorkflowStart,
                );
                tools.before_path_read = Some(Arc::new(move || {
                    let mut gate = read_gate.lock().unwrap();
                    gate.0.take().unwrap().send(()).unwrap();
                    let _ = gate.1.recv();
                }));
                let pool = if dry {
                    &tools.status
                } else {
                    &tools.submissions
                };
                let blocked = if matches!(stage, Stop::Queued | Stop::Disconnected) {
                    Some(pool.slot.acquire().await.unwrap())
                } else {
                    None
                };

                let correlation = Uuid::new_v4();
                let caller = CancellationToken::new();
                let args = json!({"request_id":"attempt","path":path,"dry_run":dry});
                let mut call = std::pin::pin!(tools.call_result(
                    serde_json::from_value(json!({"name":INGEST,"arguments":args})).unwrap(),
                    &caller,
                    correlation,
                    Some(PathAccess::Allowed(ApprovedRoots(
                        vec![scratch.path().to_owned()].into()
                    ))),
                ));
                assert!(
                    poll_fn(|cx| Poll::Ready(call.as_mut().poll(cx)))
                        .await
                        .is_pending()
                );
                read_entered.await.unwrap();
                let spent = Duration::from_secs(7);
                advance(spent).await;
                if stage != Stop::Reading {
                    release_read.send(()).unwrap();
                    let second = async {
                        if blocked.is_some() {
                            pool.waiting.notified().await;
                        } else {
                            (&mut store_entered).await.unwrap();
                        }
                    };
                    tokio::select! {
                        biased;
                        reply = &mut call => panic!("{stage:?}, {dry}: {reply:?}"),
                        _ = second => {}
                    }
                }
                if stage == Stop::Disconnected {
                    caller.cancel();
                } else {
                    advance(CALL_DEADLINE - spent + Duration::from_millis(1)).await;
                }

                let Poll::Ready(reply) = poll_fn(|cx| Poll::Ready(call.as_mut().poll(cx))).await
                else {
                    panic!("call did not end at {stage:?}, dry_run={dry}");
                };
                let expected = match stage {
                    Stop::Reading | Stop::Running => "operation_deadline",
                    Stop::Queued => "operation_wait_deadline",
                    Stop::Disconnected => "caller_disconnected",
                };
                let effect = if !dry && stage == Stop::Running {
                    "unknown"
                } else {
                    "not_applied"
                };
                assert_eq!(reply.is_error, Some(true));
                let error = &reply.structured_content.unwrap()["error"];
                assert_eq!(error["cause"], expected);
                assert_eq!(error["effect"], effect);
                assert_eq!(error["request_id"], "attempt");

                drop((blocked, release_read, release_store));
                tools.drain().await;
                if stage != Stop::Running {
                    assert!(matches!(
                        store_entered.try_recv(),
                        Err(oneshot::error::TryRecvError::Empty)
                    ));
                }
                let events: Vec<_> = fs::read_to_string(&log)
                    .unwrap()
                    .lines()
                    .filter(|line| line.contains(&correlation.to_string()))
                    .map(|line| serde_json::from_str::<Value>(line).unwrap()["fields"].take())
                    .collect();
                assert_eq!(events.len(), 1);
                for field in ["cause", "effect", "code", "retryability"] {
                    assert_eq!(events[0][field], error[field]);
                }
                use sha2::{Digest, Sha256};
                assert_eq!(
                    events[0]["request_id_sha256"],
                    luggage_domain::ContentHash::new(Sha256::digest(b"attempt").into()).to_string()
                );
            }
        }
        assert!(!fs::read_to_string(log).unwrap().contains("private-"));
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
            Weak::new(),
            luggage_contracts::NoWorkflowStart,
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
            Weak::new(),
            luggage_contracts::NoWorkflowStart,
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
