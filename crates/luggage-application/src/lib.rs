mod ingestion;
mod store;

pub use ingestion::Ingestion;
pub use store::{IngestionStore, PreparedSource, StoreError, StoreFailure};

pub struct Application {
    version: &'static str,
}

impl Application {
    pub fn new(version: &'static str) -> Self {
        Self { version }
    }

    pub fn version(&self) -> &'static str {
        self.version
    }
}
