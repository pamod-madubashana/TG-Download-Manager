use crate::download::state::{ChunkState, DownloadState};
use crate::error::DownloadError;
use serde::{Deserialize, Serialize};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};

const VERSION: u8 = 1;
static TEMP_COUNTER: AtomicU64 = AtomicU64::new(0);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecoveryState {
    pub version: u8,
    pub unique_id: String,
    pub total_size: u64,
    pub chunk_size: u64,
    pub state: DownloadState,
    pub chunk_states: Vec<ChunkState>,
    pub sources: Vec<String>,
}

impl RecoveryState {
    pub fn new(unique_id: String, total_size: u64, chunk_size: u64, sources: Vec<String>) -> Self {
        let count = if chunk_size == 0 {
            0
        } else {
            total_size.div_ceil(chunk_size) as usize
        };
        Self {
            version: VERSION,
            unique_id,
            total_size,
            chunk_size,
            state: DownloadState::Pending,
            chunk_states: vec![ChunkState::Pending; count],
            sources,
        }
    }

    pub fn matches(&self, unique_id: &str, total_size: u64, chunk_size: u64) -> bool {
        self.unique_id == unique_id
            && self.total_size == total_size
            && self.chunk_size == chunk_size
    }

    fn set_chunk_state(&mut self, chunk_id: usize, next: ChunkState) -> Result<(), DownloadError> {
        let current = *self
            .chunk_states
            .get(chunk_id)
            .ok_or_else(|| DownloadError::Recovery(format!("chunk {chunk_id} out of range")))?;
        if !current.can_transition(next) {
            return Err(DownloadError::State(format!(
                "cannot transition chunk {chunk_id}: {current:?} -> {next:?}"
            )));
        }
        self.chunk_states[chunk_id] = next;
        Ok(())
    }

    pub fn mark_completed(&mut self, chunk_id: usize) -> Result<(), DownloadError> {
        self.set_chunk_state(chunk_id, ChunkState::Completed)
    }

    pub fn mark_interrupted(&mut self, chunk_id: usize) -> Result<(), DownloadError> {
        self.set_chunk_state(chunk_id, ChunkState::Interrupted)
    }

    pub fn mark_failed(&mut self, chunk_id: usize) -> Result<(), DownloadError> {
        self.set_chunk_state(chunk_id, ChunkState::Failed)
    }

    pub fn completed_chunks(&self) -> usize {
        self.chunk_states
            .iter()
            .copied()
            .filter(|state| state.is_done())
            .count()
    }

    pub fn pending_chunks(&self) -> usize {
        self.chunk_states
            .iter()
            .copied()
            .filter(|state| *state == ChunkState::Pending)
            .count()
    }

    pub fn active_chunks(&self) -> usize {
        self.chunk_states
            .iter()
            .copied()
            .filter(|state| {
                matches!(
                    *state,
                    ChunkState::Assigned | ChunkState::Downloading | ChunkState::Verifying
                )
            })
            .count()
    }

    pub fn failed_chunks(&self) -> usize {
        self.chunk_states
            .iter()
            .copied()
            .filter(|state| *state == ChunkState::Failed)
            .count()
    }

    pub fn save(&self, path: &Path) -> Result<(), DownloadError> {
        if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
            std::fs::create_dir_all(parent).map_err(DownloadError::Io)?;
        }
        let name = path
            .file_name()
            .map(|n| n.to_string_lossy().into_owned())
            .ok_or_else(|| DownloadError::Recovery("missing file name".into()))?;
        let seq = TEMP_COUNTER.fetch_add(1, Ordering::Relaxed);
        let temp_path = path.with_file_name(format!(".{name}.tmp-{}-{seq}", std::process::id()));
        let content = toml::to_string(self)
            .map_err(|e| DownloadError::Recovery(format!("serialize recovery state: {e}")))?;
        std::fs::write(&temp_path, content.as_bytes()).map_err(DownloadError::Io)?;
        if let Err(e) = std::fs::rename(&temp_path, path) {
            let _ = std::fs::remove_file(&temp_path);
            return Err(DownloadError::Io(e));
        }
        Ok(())
    }

    pub fn load(path: &Path) -> Result<Option<Self>, DownloadError> {
        if !path.exists() {
            return Ok(None);
        }
        let content = std::fs::read_to_string(path).map_err(DownloadError::Io)?;
        let state: Self = toml::from_str(&content)
            .map_err(|e| DownloadError::Recovery(format!("parse recovery state: {e}")))?;
        if state.version != VERSION {
            return Err(DownloadError::Recovery(format!(
                "unsupported recovery version: {}",
                state.version
            )));
        }
        Ok(Some(state))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trip_save_and_load() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("nested/recovery.toml");
        let mut state =
            RecoveryState::new("abc".into(), 10, 5, vec!["bot-1".into(), "bot-2".into()]);
        state.chunk_states[0] = ChunkState::Verifying;
        state.save(&path).unwrap();
        let loaded = RecoveryState::load(&path).unwrap().unwrap();
        assert_eq!(loaded, state);
        assert!(loaded.matches("abc", 10, 5));
        assert!(!loaded.matches("abc", 10, 4));
        assert!(!loaded.matches("other", 10, 5));
    }

    #[test]
    fn load_missing_returns_none() {
        let dir = tempfile::tempdir().unwrap();
        assert!(
            RecoveryState::load(&dir.path().join("missing.toml"))
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn mark_transitions_are_validated() {
        let mut state = RecoveryState::new("x".into(), 12, 6, vec![]);
        assert_eq!(state.chunk_states.len(), 2);
        assert_eq!(state.pending_chunks(), 2);
        assert!(state.mark_completed(0).is_err());

        state.chunk_states[0] = ChunkState::Verifying;
        state.mark_completed(0).unwrap();
        assert_eq!(state.completed_chunks(), 1);
        assert!(state.mark_completed(0).is_err());

        state.chunk_states[1] = ChunkState::Downloading;
        state.mark_interrupted(1).unwrap();
        assert_eq!(state.active_chunks(), 0);
        state.mark_failed(1).unwrap();
        assert_eq!(state.failed_chunks(), 1);
        assert!(state.mark_failed(1).is_err());
        assert!(state.mark_completed(9).is_err());
    }
}
