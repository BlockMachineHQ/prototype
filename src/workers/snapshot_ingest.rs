pub mod error {

    #[derive(thiserror::Error, Debug)]
    pub enum SnapshotIngestError {
        #[error("Foo")]
        Foo,
    }
}
pub struct SnapshotIngest {}

impl SnapshotIngest {
    /// Initialize the  [SnapshotIngest]
    pub fn init() -> Result<(), error::SnapshotIngestError> {
        Ok(())
    }
}
