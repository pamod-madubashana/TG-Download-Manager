use crate::download::state::DownloadState;
use std::sync::Mutex;
use std::time::Duration;

const EWMA_ALPHA: f64 = 0.3;

#[derive(Debug, Clone)]
pub struct ProgressSnapshot {
    pub state: DownloadState,
    pub total: u64,
    pub downloaded: u64,
    pub remaining: u64,
    pub percent: f64,
    pub overall_bps: f64,
    pub recent_bps: f64,
    pub eta: Option<Duration>,
    pub completed_chunks: usize,
    pub pending_chunks: usize,
    pub active_chunks: usize,
    pub failed_chunks: usize,
    pub per_worker_bps: Vec<f64>,
}

struct ProgressInner {
    total: u64,
    downloaded: u64,
    elapsed: Duration,
    recent_bps: f64,
    per_worker: Vec<u64>,
}

pub struct ProgressTracker {
    inner: Mutex<ProgressInner>,
}

impl ProgressTracker {
    pub fn new(total: u64, workers: usize) -> Self {
        Self {
            inner: Mutex::new(ProgressInner {
                total,
                downloaded: 0,
                elapsed: Duration::ZERO,
                recent_bps: 0.0,
                per_worker: vec![0; workers],
            }),
        }
    }

    pub fn commit(&self, worker: usize, bytes: u64, elapsed: Duration) {
        let mut inner = self.inner.lock().unwrap();
        let verified = bytes.min(inner.total.saturating_sub(inner.downloaded));
        inner.downloaded += verified;
        if let Some(counter) = inner.per_worker.get_mut(worker) {
            *counter = counter.saturating_add(verified);
        }
        inner.elapsed += elapsed;
        let instant_bps = verified as f64 / elapsed.as_secs_f64().max(0.001);
        inner.recent_bps = if inner.recent_bps == 0.0 {
            instant_bps
        } else {
            EWMA_ALPHA * instant_bps + (1.0 - EWMA_ALPHA) * inner.recent_bps
        };
    }

    pub fn snapshot(
        &self,
        state: DownloadState,
        completed_chunks: usize,
        pending_chunks: usize,
        active_chunks: usize,
        failed_chunks: usize,
        per_worker_bps: Vec<f64>,
    ) -> ProgressSnapshot {
        let inner = self.inner.lock().unwrap();
        let remaining = inner.total.saturating_sub(inner.downloaded);
        let percent = if inner.total == 0 {
            100.0
        } else {
            inner.downloaded as f64 / inner.total as f64 * 100.0
        };
        let overall_bps = inner.downloaded as f64 / inner.elapsed.as_secs_f64().max(0.001);
        let eta = if inner.recent_bps > 0.0 && remaining > 0 {
            let seconds = remaining as f64 / inner.recent_bps;
            if seconds.is_finite() {
                Some(Duration::from_secs_f64(seconds))
            } else {
                None
            }
        } else {
            None
        };
        ProgressSnapshot {
            state,
            total: inner.total,
            downloaded: inner.downloaded,
            remaining,
            percent,
            overall_bps,
            recent_bps: inner.recent_bps,
            eta,
            completed_chunks,
            pending_chunks,
            active_chunks,
            failed_chunks,
            per_worker_bps,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn commit_tracks_verified_bytes_and_rates() {
        let tracker = ProgressTracker::new(1_000, 2);
        tracker.commit(0, 200, Duration::from_millis(100));
        tracker.commit(1, 300, Duration::from_millis(100));
        let snapshot = tracker.snapshot(
            DownloadState::Downloading,
            1,
            1,
            0,
            0,
            vec![2_000.0, 3_000.0],
        );
        assert_eq!(snapshot.downloaded, 500);
        assert_eq!(snapshot.remaining, 500);
        assert!((snapshot.percent - 50.0).abs() < 1e-9);
        assert!((snapshot.overall_bps - 2_500.0).abs() < 1e-6);
        assert!((snapshot.recent_bps - 2_300.0).abs() < 1e-6);
        assert!((snapshot.eta.unwrap().as_secs_f64() - 500.0 / 2_300.0).abs() < 1e-6);
        assert_eq!(snapshot.per_worker_bps, vec![2_000.0, 3_000.0]);
        tracker.commit(1, 10_000, Duration::from_millis(100));
        assert_eq!(
            tracker
                .snapshot(DownloadState::Verifying, 2, 0, 0, 0, vec![])
                .downloaded,
            1_000
        );
    }
}
