use crate::download::progress::ProgressSnapshot;
use crate::download::recovery::RecoveryState;
use crate::download::state::DownloadState;
use crate::error::DownloadError;
use crate::scheduler::DownloadStats;
use std::path::{Path, PathBuf};
use std::time::Duration;

#[derive(Debug, Clone)]
pub struct ManagerOptions {
    pub state_path: Option<PathBuf>,
    pub retry_base: Duration,
    pub max_attempts: u32,
    pub slots_per_bot: usize,
    pub max_global_concurrency: usize,
    pub expected_sha256: Option<String>,
    pub progress_tx: Option<tokio::sync::watch::Sender<ProgressSnapshot>>,
}

impl Default for ManagerOptions {
    fn default() -> Self {
        Self {
            state_path: None,
            retry_base: Duration::from_millis(50),
            max_attempts: 6,
            slots_per_bot: 3,
            max_global_concurrency: 12,
            expected_sha256: None,
            progress_tx: None,
        }
    }
}

pub struct DownloadManager {
    pub state: DownloadState,
    pub recovery: Option<RecoveryState>,
    pub stats: Option<DownloadStats>,
    options: ManagerOptions,
}

impl DownloadManager {
    pub fn new(options: ManagerOptions) -> Self {
        let recovery = options
            .state_path
            .as_deref()
            .and_then(|path| RecoveryState::load(path).ok().flatten());
        let state = recovery
            .as_ref()
            .map(|recovery| recovery.state)
            .unwrap_or(DownloadState::Pending);
        Self {
            state,
            recovery,
            stats: None,
            options,
        }
    }

    pub fn state(&self) -> DownloadState {
        self.state
    }

    pub fn transition(&mut self, next: DownloadState) -> Result<(), DownloadError> {
        self.state = self.state.transition(next)?;
        if let Some(recovery) = &mut self.recovery {
            recovery.state = self.state;
        }
        self.publish_progress();
        Ok(())
    }

    pub fn begin_recovery(
        &mut self,
        unique_id: String,
        size: u64,
        chunk_size: u64,
        sources: Vec<String>,
    ) -> Result<(), DownloadError> {
        if self.state != DownloadState::Recovering {
            self.transition(DownloadState::Recovering)?;
        }
        let mut recovery = RecoveryState::new(unique_id, size, chunk_size, sources);
        recovery.state = self.state;
        self.recovery = Some(recovery);
        self.persist_recovery()?;
        self.publish_progress();
        Ok(())
    }

    pub async fn finish(
        &mut self,
        part: &Path,
        final_path: &Path,
        expected_size: u64,
    ) -> Result<(), DownloadError> {
        if self.state == DownloadState::Recovering {
            self.transition(DownloadState::Downloading)?;
        }
        if self.state != DownloadState::Verifying {
            self.transition(DownloadState::Verifying)?;
        }
        self.transition(DownloadState::Assembling)?;
        crate::download::assembler::assemble(
            part,
            final_path,
            expected_size,
            crate::download::assembler::AssemblyOptions {
                expected_sha256: self.options.expected_sha256.clone(),
                keep_part_on_failure: false,
            },
        )
        .await?;
        self.transition(DownloadState::Completed)?;
        self.persist_recovery()?;
        self.publish_progress();
        Ok(())
    }

    fn persist_recovery(&self) -> Result<(), DownloadError> {
        if let (Some(recovery), Some(path)) = (&self.recovery, &self.options.state_path) {
            recovery.save(path)?;
        }
        Ok(())
    }

    fn publish_progress(&self) {
        let Some(tx) = &self.options.progress_tx else {
            return;
        };
        let (completed_chunks, pending_chunks, active_chunks, failed_chunks) = self
            .recovery
            .as_ref()
            .map(|recovery| {
                (
                    recovery.completed_chunks(),
                    recovery.pending_chunks(),
                    recovery.active_chunks(),
                    recovery.failed_chunks(),
                )
            })
            .unwrap_or_default();
        let total = self
            .recovery
            .as_ref()
            .map(|recovery| recovery.total_size)
            .unwrap_or_default();
        let downloaded = self
            .stats
            .as_ref()
            .map(|stats| stats.total_bytes)
            .unwrap_or_default();
        let remaining = total.saturating_sub(downloaded);
        let percent = if total == 0 {
            100.0
        } else {
            downloaded as f64 / total as f64 * 100.0
        };
        let elapsed = self
            .stats
            .as_ref()
            .map(|stats| stats.elapsed)
            .unwrap_or_default()
            .as_secs_f64()
            .max(0.001);
        let overall_bps = downloaded as f64 / elapsed;
        let recent_bps = overall_bps;
        let eta = if recent_bps > 0.0 && remaining > 0 {
            Some(Duration::from_secs_f64(remaining as f64 / recent_bps))
        } else {
            None
        };
        let per_worker_bps = self
            .stats
            .as_ref()
            .map(|stats| {
                stats
                    .per_source_bytes
                    .iter()
                    .map(|bytes| *bytes as f64 / elapsed)
                    .collect()
            })
            .unwrap_or_default();
        let _ = tx.send(ProgressSnapshot {
            state: self.state,
            total,
            downloaded,
            remaining,
            percent,
            overall_bps,
            recent_bps,
            eta,
            completed_chunks,
            pending_chunks,
            active_chunks,
            failed_chunks,
            per_worker_bps,
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn transitions_are_validated() {
        let mut manager = DownloadManager::new(ManagerOptions::default());
        assert_eq!(manager.state(), DownloadState::Pending);
        assert!(manager.transition(DownloadState::Verifying).is_err());
        for next in [
            DownloadState::Probing,
            DownloadState::Planning,
            DownloadState::Downloading,
            DownloadState::Verifying,
        ] {
            manager.transition(next).unwrap();
        }
        assert_eq!(manager.state(), DownloadState::Verifying);
        assert!(manager.transition(DownloadState::Pending).is_err());
    }

    #[tokio::test]
    async fn finish_assembles_and_persists_final_state() {
        let dir = tempfile::tempdir().unwrap();
        let part = dir.path().join("payload.part");
        let final_path = dir.path().join("nested/payload.bin");
        let state_path = dir.path().join("state/recovery.toml");
        std::fs::write(&part, b"hello").unwrap();
        let options = ManagerOptions {
            state_path: Some(state_path.clone()),
            ..ManagerOptions::default()
        };
        let mut manager = DownloadManager::new(options);
        manager
            .begin_recovery("id".into(), 5, 5, vec!["bot".into()])
            .unwrap();
        manager.finish(&part, &final_path, 5).await.unwrap();
        assert_eq!(manager.state(), DownloadState::Completed);
        assert_eq!(std::fs::read(&final_path).unwrap(), b"hello");
        assert!(!part.exists());
        let saved = RecoveryState::load(&state_path).unwrap().unwrap();
        assert_eq!(saved.state, DownloadState::Completed);
    }
}
