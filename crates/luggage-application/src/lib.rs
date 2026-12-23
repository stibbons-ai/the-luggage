mod ingestion;
mod store;

pub use ingestion::Ingestion;
pub use store::{IngestionStore, PreparedSource, StoreError, StoreFailure};
