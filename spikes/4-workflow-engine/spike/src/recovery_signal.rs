use crate::diagnostics;
use std::fmt::Debug;
use tokio_util::sync::CancellationToken;
use tracing::{Event, Metadata, Subscriber, field, span};

pub(crate) fn install(signal: CancellationToken) -> anyhow::Result<()> {
    tracing::subscriber::set_global_default(RecoverySignal(signal))?;
    Ok(())
}

struct RecoverySignal(CancellationToken);

impl Subscriber for RecoverySignal {
    fn enabled(&self, metadata: &Metadata<'_>) -> bool {
        metadata.is_event()
            && metadata.target() == "durare::engine"
            && *metadata.level() <= tracing::Level::WARN
    }

    fn event(&self, event: &Event<'_>) {
        #[derive(Default)]
        struct Message(String);

        impl field::Visit for Message {
            fn record_debug(&mut self, field: &field::Field, value: &dyn Debug) {
                if field.name() == "message" {
                    self.0 = format!("{value:?}");
                }
            }
        }

        let mut message = Message::default();
        event.record(&mut message);
        // Durare 0.5.0 signals abandoned recovery claims and launch sweeps only by logging.
        if message.0.contains("requires explicit recovery")
            || message.0.contains("recover-on-launch failed")
        {
            self.0.cancel();
            diagnostics::stderr(format_args!("{event:?}"));
        }
    }

    fn new_span(&self, _: &span::Attributes<'_>) -> span::Id {
        unreachable!("span callsites are disabled")
    }

    fn record(&self, _: &span::Id, _: &span::Record<'_>) {}
    fn record_follows_from(&self, _: &span::Id, _: &span::Id) {}
    fn enter(&self, _: &span::Id) {}
    fn exit(&self, _: &span::Id) {}
}
