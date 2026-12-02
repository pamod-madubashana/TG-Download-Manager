use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum DownloadState {
    Pending,
    Probing,
    Planning,
    Downloading,
    Paused,
    Recovering,
    Verifying,
    Assembling,
    Completed,
    Failed,
    Cancelled,
}

impl DownloadState {
    pub fn can_transition(self, next: Self) -> bool {
        use DownloadState::*;
        match self {
            Pending => matches!(next, Probing | Recovering | Cancelled | Failed),
            Probing => matches!(next, Planning | Recovering | Failed | Cancelled),
            Planning => matches!(next, Downloading | Recovering | Failed | Cancelled),
            Downloading => matches!(next, Paused | Recovering | Verifying | Failed | Cancelled),
            Paused => matches!(next, Downloading | Recovering | Cancelled | Failed),
            Recovering => matches!(next, Planning | Downloading | Failed | Cancelled),
            Verifying => matches!(next, Assembling | Recovering | Failed | Cancelled),
            Assembling => matches!(next, Completed | Recovering | Failed | Cancelled),
            Completed | Failed | Cancelled => false,
        }
    }

    pub fn transition(self, next: Self) -> Result<Self, crate::error::DownloadError> {
        if self.can_transition(next) {
            Ok(next)
        } else {
            Err(crate::error::DownloadError::State(format!(
                "cannot transition {self:?} -> {next:?}"
            )))
        }
    }

    pub fn is_terminal(self) -> bool {
        matches!(
            self,
            DownloadState::Completed | DownloadState::Failed | DownloadState::Cancelled
        )
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ChunkState {
    Pending,
    Assigned,
    Downloading,
    Interrupted,
    Verifying,
    Completed,
    Failed,
}

impl ChunkState {
    pub fn can_transition(self, next: Self) -> bool {
        use ChunkState::*;
        match self {
            Pending => matches!(next, Assigned | Failed),
            Assigned => matches!(next, Downloading | Interrupted | Failed),
            Downloading => matches!(next, Verifying | Interrupted | Failed),
            Interrupted => matches!(next, Assigned | Failed),
            Verifying => matches!(next, Completed | Interrupted | Failed),
            Completed | Failed => false,
        }
    }

    pub fn is_done(self) -> bool {
        self == Self::Completed
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum WorkerState {
    Initializing,
    Ready,
    Busy,
    RateLimited,
    Reconnecting,
    Unavailable,
    Disabled,
}

impl WorkerState {
    pub fn can_accept_work(self) -> bool {
        matches!(self, Self::Ready | Self::Busy)
    }
}
