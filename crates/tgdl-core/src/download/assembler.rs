use crate::error::DownloadError;
use std::path::Path;

#[derive(Debug, Clone, Default)]
pub struct AssemblyOptions {
    pub expected_sha256: Option<String>,
    pub keep_part_on_failure: bool,
}

async fn assemble_inner(
    part: &Path,
    final_path: &Path,
    expected_size: u64,
    expected_sha256: Option<String>,
) -> Result<(), DownloadError> {
    let part_buf = part.to_path_buf();
    tokio::task::spawn_blocking(move || {
        crate::verify::verify_size(&part_buf, expected_size)?;
        if let Some(expected) = expected_sha256 {
            let actual = crate::verify::sha256_file(&part_buf)?;
            if !actual.eq_ignore_ascii_case(expected.trim()) {
                return Err(DownloadError::Verify(format!(
                    "sha256 mismatch: {actual} vs {expected}"
                )));
            }
        }
        Ok::<(), DownloadError>(())
    })
    .await
    .map_err(|e| DownloadError::Verify(format!("verify task failed: {e}")))??;

    if let Some(parent) = final_path.parent().filter(|p| !p.as_os_str().is_empty()) {
        tokio::fs::create_dir_all(parent)
            .await
            .map_err(DownloadError::Io)?;
    }

    if tokio::fs::rename(part, final_path).await.is_err() {
        tokio::fs::copy(part, final_path)
            .await
            .map_err(DownloadError::Io)?;
        tokio::fs::remove_file(part)
            .await
            .map_err(DownloadError::Io)?;
    }
    Ok(())
}

pub async fn assemble(
    part: &Path,
    final_path: &Path,
    expected_size: u64,
    options: AssemblyOptions,
) -> Result<(), DownloadError> {
    let keep_part_on_failure = options.keep_part_on_failure;
    let result = assemble_inner(part, final_path, expected_size, options.expected_sha256).await;
    if result.is_err() && !keep_part_on_failure {
        let _ = tokio::fs::remove_file(part).await;
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn assembles_part_into_final_path() {
        let dir = tempfile::tempdir().unwrap();
        let part = dir.path().join("payload.part");
        let final_path = dir.path().join("nested/payload.bin");
        std::fs::write(&part, b"hello").unwrap();
        assemble(&part, &final_path, 5, AssemblyOptions::default())
            .await
            .unwrap();
        assert!(!part.exists());
        assert_eq!(std::fs::read(&final_path).unwrap(), b"hello");
    }

    #[tokio::test]
    async fn size_mismatch_removes_part() {
        let dir = tempfile::tempdir().unwrap();
        let part = dir.path().join("payload.part");
        let final_path = dir.path().join("payload.bin");
        std::fs::write(&part, b"hello").unwrap();
        assert!(
            assemble(&part, &final_path, 4, AssemblyOptions::default())
                .await
                .is_err()
        );
        assert!(!part.exists());
        assert!(!final_path.exists());
    }

    #[tokio::test]
    async fn keeps_part_on_failure_when_requested() {
        let dir = tempfile::tempdir().unwrap();
        let part = dir.path().join("payload.part");
        let final_path = dir.path().join("payload.bin");
        std::fs::write(&part, b"hello").unwrap();
        let options = AssemblyOptions {
            keep_part_on_failure: true,
            ..AssemblyOptions::default()
        };
        assert!(assemble(&part, &final_path, 4, options).await.is_err());
        assert!(part.exists());
    }
}
