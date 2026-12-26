use crate::diagnostics;
use std::{
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

#[derive(Clone)]
pub struct Fault(pub Arc<str>);

impl Fault {
    fn hit(&self, event: &str) -> bool {
        diagnostics::stdout(format_args!("at {event}"));
        self.0.as_ref() == event
    }

    pub fn inaccessible_database(&self, db: &Path, event: &str) -> Option<PathBuf> {
        if self.0.as_ref() != event {
            return None;
        }
        let gate = db.with_extension(event);
        // A regular file in place of a directory forces SQLite to return CANTOPEN.
        gate.is_file().then(|| gate.join("unopenable.db"))
    }

    pub fn sync(&self, event: &str) {
        if self.hit(event) {
            std::thread::sleep(Duration::from_secs(30));
            panic!("fault not interrupted: {event}");
        }
    }

    pub async fn asynchronous(&self, event: &str) {
        if self.hit(event) {
            tokio::time::sleep(Duration::from_secs(30)).await;
            panic!("fault not interrupted: {event}");
        }
    }
}
