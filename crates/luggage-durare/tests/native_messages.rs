use std::{sync::Arc, time::Duration};

use durare::{DurableEngine, InMemoryProvider, WorkflowOptions};
use luggage_durare::EngineEvents;
use tokio::{sync::mpsc, time::timeout};
use tokio_util::sync::CancellationToken;
use tracing_subscriber::layer::SubscriberExt;

async fn panic_workflow() -> durare::Result<()> {
    panic!("deliberate workflow panic");
}

#[tokio::test]
async fn native_workflow_panic_emits_abandonment_and_cancels() {
    let abandoned = CancellationToken::new();
    let (send, mut seen) = mpsc::unbounded_channel();
    let layer = EngineEvents::new(
        abandoned.clone(),
        move |meta: &tracing::Metadata<'_>, message| {
            // The later generic "workflow parked" event must not satisfy this test.
            if meta.fields().field("panic").is_some() {
                let _ = send.send(message);
            }
        },
    );
    tracing::subscriber::set_global_default(tracing_subscriber::registry().with(layer)).unwrap();

    let mut builder = DurableEngine::builder(Arc::new(InMemoryProvider::new()));
    builder.register("panic", |_, ()| panic_workflow());
    let engine = builder.build().await.unwrap();
    engine.launch().await.unwrap();
    let _workflow = engine
        .start::<_, ()>("panic", (), WorkflowOptions::with_id("panic-1"))
        .await
        .unwrap();

    let message = timeout(Duration::from_secs(5), seen.recv())
        .await
        .expect("native workflow panic did not emit workflow_abandoned");
    assert_eq!(message, Some("workflow_abandoned"));
    assert!(abandoned.is_cancelled());
    engine.shutdown(Duration::from_secs(2)).await.unwrap();
}

#[test]
fn locked_durare_version_matches_reviewed_messages() {
    let versions = include_str!("../../../Cargo.lock")
        .split("[[package]]")
        .filter(|package| package.lines().any(|line| line == "name = \"durare\""))
        .map(|package| {
            package
                .lines()
                .find_map(|line| line.strip_prefix("version = \"")?.strip_suffix('"'))
                .unwrap()
        })
        .collect::<Vec<_>>();
    assert_eq!(
        versions,
        ["0.5.0"],
        "Compare every abandonment message in events.rs with the new Durare source, then update the expected version."
    );
}
