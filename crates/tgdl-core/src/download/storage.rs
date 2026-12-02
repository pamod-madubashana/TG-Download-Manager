use crate::error::DownloadError;
use std::path::Path;
use std::sync::Arc;

pub struct ChunkStore {
    file: Arc<std::fs::File>,
}

#[cfg(windows)]
fn write_positioned(file: &std::fs::File, offset: u64, bytes: &[u8]) -> std::io::Result<usize> {
    use std::os::windows::fs::FileExt;
    file.seek_write(bytes, offset)
}

#[cfg(unix)]
fn write_positioned(file: &std::fs::File, offset: u64, bytes: &[u8]) -> std::io::Result<usize> {
    use std::os::unix::fs::FileExt;
    file.write_at(bytes, offset)
}

impl ChunkStore {
    pub async fn open(path: &Path, size: u64) -> Result<Self, DownloadError> {
        let path = path.to_path_buf();
        let file = tokio::task::spawn_blocking(move || {
            if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
                std::fs::create_dir_all(parent)?;
            }
            let file = std::fs::OpenOptions::new()
                .create(true)
                .write(true)
                .truncate(false)
                .open(&path)?;
            file.set_len(size)?;
            Ok::<std::fs::File, std::io::Error>(file)
        })
        .await
        .map_err(|e| DownloadError::Io(std::io::Error::other(e)))??;
        Ok(Self {
            file: Arc::new(file),
        })
    }

    pub async fn write_at(&self, offset: u64, bytes: &[u8]) -> Result<(), DownloadError> {
        let file = Arc::clone(&self.file);
        let bytes = bytes.to_vec();
        tokio::task::spawn_blocking(move || {
            let mut written = 0usize;
            while written < bytes.len() {
                let count = write_positioned(&file, offset + written as u64, &bytes[written..])?;
                if count == 0 {
                    return Err(DownloadError::Io(std::io::Error::new(
                        std::io::ErrorKind::WriteZero,
                        "positioned write wrote zero bytes",
                    )));
                }
                written += count;
            }
            Ok(())
        })
        .await
        .map_err(|e| DownloadError::Io(std::io::Error::other(e)))?
    }

    pub async fn sync_all(&self) -> Result<(), DownloadError> {
        let file = Arc::clone(&self.file);
        tokio::task::spawn_blocking(move || file.sync_all().map_err(DownloadError::Io))
            .await
            .map_err(|e| DownloadError::Io(std::io::Error::other(e)))?
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn concurrent_writes_to_distinct_offsets() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("nested/chunk.bin");
        let store = Arc::new(ChunkStore::open(&path, 12).await.unwrap());
        let chunks: Vec<(u64, &[u8])> = vec![(9, b"jkl"), (0, b"abc"), (6, b"ghi"), (3, b"def")];
        let mut tasks = Vec::new();
        for (offset, bytes) in chunks {
            let store = Arc::clone(&store);
            let bytes = bytes.to_vec();
            tasks.push(tokio::spawn(async move {
                store.write_at(offset, &bytes).await.unwrap();
            }));
        }
        for task in tasks {
            task.await.unwrap();
        }
        store.sync_all().await.unwrap();
        assert_eq!(std::fs::read(&path).unwrap(), b"abcdefghijkl");
    }
}
