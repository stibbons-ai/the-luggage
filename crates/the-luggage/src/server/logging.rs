use std::{
    io::{self, Write},
    sync::mpsc::{self, TrySendError},
    thread,
    time::{Duration, Instant},
};

use luggage_durare::EngineEvents;
use tokio_util::sync::CancellationToken;
use tracing_subscriber::{Layer, filter::filter_fn, layer::SubscriberExt, util::SubscriberInitExt};

const FLUSH_DEADLINE: Duration = Duration::from_millis(250);

pub(crate) struct LogGuard {
    sender: mpsc::SyncSender<Vec<u8>>,
    finished: mpsc::Receiver<()>,
}

pub(crate) fn init(abandoned: CancellationToken) -> LogGuard {
    let (sender, events) = mpsc::sync_channel::<Vec<u8>>(256);
    let (done, finished) = mpsc::channel();
    thread::spawn(move || {
        let mut stderr = io::stderr();
        while let Ok(event) = events.recv() {
            if event.is_empty() {
                let _ = stderr.flush();
                let _ = done.send(());
                return;
            }
            let _ = stderr.write_all(&event);
        }
    });
    let sink = sender.clone();
    let engine_sink = sender.clone();
    let engine = EngineEvents::new(abandoned, move |meta: &tracing::Metadata<'_>, message| {
        let mut line = serde_json::to_vec(&serde_json::json!({
            "level": meta.level().as_str(),
            "target": meta.target(),
            "fields": {"message": message},
        }))
        .expect("static log fields serialize");
        line.push(b'\n');
        let _ = engine_sink.try_send(line);
    });
    tracing_subscriber::registry()
        .with(
            tracing_subscriber::fmt::layer()
                .json()
                .with_writer(move || Event {
                    bytes: Vec::new(),
                    sink: sink.clone(),
                })
                .with_filter(filter_fn(|metadata| {
                    metadata.target().starts_with("luggage::")
                        && *metadata.level() <= tracing::Level::INFO
                })),
        )
        .with(engine.with_filter(filter_fn(|metadata| {
            metadata.is_event()
                && *metadata.level() <= tracing::Level::INFO
                && (metadata.target().starts_with("durare::") || metadata.target() == "durare")
        })))
        .init();
    LogGuard { sender, finished }
}

impl Drop for LogGuard {
    fn drop(&mut self) {
        // A saturated pipe must not hold up process exit.
        let deadline = Instant::now() + FLUSH_DEADLINE;
        while let Err(TrySendError::Full(_)) = self.sender.try_send(Vec::new()) {
            if Instant::now() >= deadline {
                return;
            }
            thread::sleep(Duration::from_millis(5));
        }
        let _ = self
            .finished
            .recv_timeout(deadline.saturating_duration_since(Instant::now()));
    }
}

struct Event {
    bytes: Vec<u8>,
    sink: mpsc::SyncSender<Vec<u8>>,
}

impl Write for Event {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        self.bytes.write(data)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl Drop for Event {
    fn drop(&mut self) {
        if !self.bytes.is_empty() {
            let _ = self.sink.try_send(std::mem::take(&mut self.bytes));
        }
    }
}
