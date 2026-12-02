use crate::error::{DownloadError, FetchError};
use crate::model::ChunkRange;
use crate::source::ChunkSource;

#[derive(Debug, Clone)]
pub struct MediaMetadata {
    pub unique_id: String,
    pub size: u64,
    pub file_name: String,
    pub dc_id: Option<i32>,
}

#[async_trait::async_trait]
pub trait MetadataProbe {
    async fn probe(&self) -> Result<MediaMetadata, DownloadError>;
}

pub async fn verify_access(
    source: &(dyn ChunkSource + Send + Sync),
    size: u64,
) -> Result<(), DownloadError> {
    let length = size.clamp(1, 4096);
    source
        .fetch(ChunkRange { offset: 0, length })
        .await
        .map_err(|error| match error {
            FetchError::Fatal(message) => DownloadError::Access(message),
            other => DownloadError::Source(other),
        })?;
    Ok(())
}
