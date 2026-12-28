use std::fmt::Debug;

use tokio_util::sync::CancellationToken;
use tracing::{
    Event, Metadata, Subscriber,
    field::{Field, Visit},
};
use tracing_subscriber::{Layer, layer::Context};

pub struct EngineEvents<F> {
    abandoned: CancellationToken,
    emit: F,
}

impl<F> EngineEvents<F> {
    pub fn new(abandoned: CancellationToken, emit: F) -> Self {
        Self { abandoned, emit }
    }
}

impl<S, F> Layer<S> for EngineEvents<F>
where
    S: Subscriber,
    F: Fn(&Metadata<'_>, &'static str) + 'static,
{
    fn on_event(&self, event: &Event<'_>, _: Context<'_, S>) {
        let meta = event.metadata();
        if !meta.target().starts_with("durare::") && meta.target() != "durare" {
            return;
        }
        let mut message = Message::default();
        if meta.target() == "durare::engine" {
            event.record(&mut message);
        }
        let abandoned = message.0;
        if abandoned {
            self.abandoned.cancel();
        }
        (self.emit)(
            meta,
            if abandoned {
                "workflow_abandoned"
            } else {
                "workflow_engine_event"
            },
        );
    }
}

#[derive(Default)]
struct Message(bool);

impl Visit for Message {
    fn record_debug(&mut self, field: &Field, value: &dyn Debug) {
        if field.name() == "message" {
            // Durare 0.5.0 has no typed notification for these outcomes.
            self.0 = matches!(
                format!("{value:?}").as_str(),
                "recover-on-launch failed"
                    | "workflow parked; explicit resume required"
                    | "workflow parked: exceeded max recovery attempts"
                    | "recovery generation changed; no dispatch; an unfinished unowned row requires explicit recovery"
                    | "recovery claim retries exhausted; unfinished row requires explicit recovery after storage repair"
                    | "could not observe the authoritative outcome; no recovery scheduled"
                    | "workflow panicked; parking without automatic body retries"
            );
        }
    }
}
