use std::{sync::Arc, time::Duration};

use axum::http::request::Parts;
use luggage_application::{Ingestion, IngestionStore};
use luggage_domain::{
    AcceptedJob, DomainError, EffectStatus, ErrorCode, JobId, RequestId, Retryability, SourceKey,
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
use tokio::{sync::Semaphore, time::timeout};
use uuid::Uuid;

use crate::wire;

const CALL_DEADLINE: Duration = Duration::from_secs(10);
const INGEST: &str = "luggage_ingest";
const JOB: &str = "luggage_job";

pub struct Tools<S> {
    ingestion: Arc<Ingestion<S>>,
    submissions: Arc<Semaphore>,
    status: Arc<Semaphore>,
}

impl<S> Clone for Tools<S> {
    fn clone(&self) -> Self {
        Self {
            ingestion: self.ingestion.clone(),
            submissions: self.submissions.clone(),
            status: self.status.clone(),
        }
    }
}

impl<S: IngestionStore> Tools<S> {
    pub fn new(store: S) -> Self {
        Self {
            ingestion: Arc::new(Ingestion::new(store)),
            submissions: Arc::new(Semaphore::new(1)),
            status: Arc::new(Semaphore::new(1)),
        }
    }

    pub async fn drain(
        &self,
    ) -> (
        tokio::sync::SemaphorePermit<'_>,
        tokio::sync::SemaphorePermit<'_>,
    ) {
        let (writes, reads) = tokio::join!(self.submissions.acquire(), self.status.acquire());
        (
            writes.expect("submission pool is open"),
            reads.expect("status pool is open"),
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

pub fn operation(name: &str) -> &'static str {
    match name {
        INGEST => "ingest",
        JOB => "job",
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

impl<S: IngestionStore + Send + Sync + 'static> Tools<S> {
    async fn execute(&self, request: CallToolRequestParams) -> Result<AcceptedJob, DomainError> {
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
                        let key = SourceKey::new(source.key)
                            .ok_or_else(|| invalid(op, "invalid_source_key"))?;
                        Ok((key, source.content.into_bytes()))
                    })
                    .collect::<Result<Vec<_>, DomainError>>()?;
                let id = request_id.clone();
                blocking(&self.submissions, op, CALL_DEADLINE, move || {
                    app.submit(request_id, sources)
                })
                .await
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
                blocking(&self.status, op, CALL_DEADLINE, move || app.job(job_id))
                    .await
                    .map_err(|mut error| {
                        error.job_id = Some(id);
                        error
                    })
            }
            _ => Err(invalid(op, "unknown_tool")),
        }
    }
}

fn decode<T: DeserializeOwned>(value: Value, operation: &'static str) -> Result<T, DomainError> {
    serde_json::from_value(value).map_err(|_| invalid(operation, "invalid_tool_arguments"))
}

async fn blocking(
    pool: &Arc<Semaphore>,
    operation: &'static str,
    deadline: Duration,
    call: impl FnOnce() -> Result<AcceptedJob, DomainError> + Send + 'static,
) -> Result<AcceptedJob, DomainError> {
    let permit = pool.clone().try_acquire_owned().map_err(|_| {
        DomainError::new(
            ErrorCode::Overloaded,
            operation,
            "operation_pool_full",
            Retryability::Retryable,
            EffectStatus::NotApplied,
        )
    })?;
    let effect = if operation == "ingest" {
        EffectStatus::Unknown
    } else {
        EffectStatus::NotApplied
    };
    // A disconnected or timed-out handler must not release a running write's slot.
    let task = tokio::task::spawn_blocking(move || {
        let _permit = permit;
        call()
    });
    match timeout(deadline, task).await {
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

fn definitions() -> &'static [Tool; 2] {
    static TOOLS: std::sync::LazyLock<[Tool; 2]> = std::sync::LazyLock::new(|| {
        let schema = |value: Value| value.as_object().expect("object schema").clone();
        [
            Tool::new(
                INGEST,
                "Durably retain original text and accept an ingestion job.",
                schema(json!({
                    "type": "object", "required": ["request_id", "sources"], "additionalProperties": false,
                    "properties": {"request_id": {"type": "string"}, "sources": {"type": "array", "minItems": 1, "items": {
                        "type": "object", "required": ["key", "content"], "additionalProperties": false,
                        "properties": {"key": {"type": "string"}, "content": {"type": "string"}},
                    }}},
                })),
            ),
            Tool::new(
                JOB,
                "Read an accepted ingestion job.",
                schema(json!({
                    "type": "object", "required": ["job_id"], "additionalProperties": false,
                    "properties": {"job_id": {"type": "string"}},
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

impl<S: IngestionStore + Send + Sync + 'static> ServerHandler for Tools<S> {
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
        let result = match self.execute(request).await {
            Ok(job) => CallToolResult::structured(wire::receipt(&job)),
            Err(error) => failed(correlation(&context), &error),
        };
        Ok(result.into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use luggage_application::{PreparedSource, StoreError, StoreFailure};
    use std::sync::{Mutex, mpsc};
    use tokio::sync::oneshot;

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
            let _ = self
                .release
                .lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(2));
            Err(StoreError::submit(StoreFailure::Other))
        }

        fn job(&self, _: &JobId) -> Result<AcceptedJob, StoreError> {
            Err(StoreError::read(StoreFailure::NotFound))
        }
    }

    #[test]
    fn panicked_writer_is_redacted_attributed_and_releases_slot() {
        use std::{
            fs,
            process::{Command, Stdio},
            time::Instant,
        };

        const MARKER: &str = "private-panic-payload";
        const CASE: &str = "tools::tests::panicked_writer_is_redacted_attributed_and_releases_slot";
        if std::env::var_os("LUGGAGE_PANIC_TEST_CHILD").is_some() {
            let _log = crate::server::logging::init();
            crate::server::install_panic_hook();
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            runtime.block_on(async {
                let pool = Arc::new(Semaphore::new(1));
                let error = blocking(&pool, "ingest", Duration::from_secs(1), || {
                    panic!("{MARKER}")
                })
                .await
                .unwrap_err();
                assert_eq!(error.effect, EffectStatus::Unknown);
                let correlation = Uuid::nil();
                failed(correlation, &error);
                assert!(pool.try_acquire().is_ok());
            });
            return;
        }

        let log = tempfile::NamedTempFile::new().unwrap();
        let mut child = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", CASE, "--nocapture"])
            .env("LUGGAGE_PANIC_TEST_CHILD", "1")
            .stdout(Stdio::null())
            .stderr(log.reopen().unwrap())
            .spawn()
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(3);
        let status = loop {
            if let Some(status) = child.try_wait().unwrap() {
                break status;
            }
            if Instant::now() >= deadline {
                child.kill().unwrap();
                child.wait().unwrap();
                panic!("worker panic test child did not exit");
            }
            std::thread::sleep(Duration::from_millis(5));
        };
        let log = fs::read_to_string(log.path()).unwrap();
        assert!(status.success(), "{log}");
        assert!(!log.contains(MARKER), "{log}");
        let events: Vec<Value> = log
            .lines()
            .filter_map(|line| serde_json::from_str(line).ok())
            .collect();
        let failures: Vec<_> = events
            .iter()
            .map(|event| &event["fields"])
            .filter(|fields| fields["message"] == "operation_failed")
            .collect();
        assert_eq!(failures.len(), 1, "{log}");
        assert_eq!(failures[0]["correlation_id"], Uuid::nil().to_string());
        assert_eq!(failures[0]["operation"], "ingest");
        assert_eq!(failures[0]["effect"], "unknown");
    }

    #[tokio::test]
    async fn operation_deadline_keeps_submission_slot_until_store_finishes() {
        let (entered, started) = oneshot::channel();
        let (release, stalled) = mpsc::channel();
        let tools = Tools::new(StalledStore {
            entered: Mutex::new(Some(entered)),
            release: Mutex::new(stalled),
        });
        let app = tools.ingestion.clone();
        let pool = tools.submissions.clone();
        let running = tokio::spawn(async move {
            blocking(&pool, "ingest", Duration::from_millis(30), move || {
                app.submit(
                    RequestId::new("one".into()).unwrap(),
                    vec![(SourceKey::new("source".into()).unwrap(), vec![1])],
                )
            })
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
        let next = blocking(&tools.submissions, "ingest", CALL_DEADLINE, || {
            panic!("cannot admit another writer")
        })
        .await
        .unwrap_err();
        assert_eq!(next.code, ErrorCode::Overloaded);
        let app = tools.ingestion.clone();
        let read = blocking(&tools.status, "job", CALL_DEADLINE, move || {
            app.job(JobId::new("unknown".into()).unwrap())
        })
        .await
        .unwrap_err();
        assert_eq!(read.code, ErrorCode::JobNotFound);
        release.send(()).unwrap();
        let _slot = timeout(Duration::from_secs(1), tools.submissions.acquire())
            .await
            .unwrap()
            .unwrap();
    }
}
