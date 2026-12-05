use crate::download::state::WorkerState;
use crate::error::FetchError;
use crate::source::ChunkSource;
use std::cmp::Ordering;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const EWMA_ALPHA: f64 = 0.25;

fn flood_remaining(until: Option<Instant>) -> Duration {
    until
        .map(|deadline| deadline.saturating_duration_since(Instant::now()))
        .unwrap_or(Duration::ZERO)
}

#[derive(Debug, Clone)]
pub struct WorkerSnapshot {
    pub id: usize,
    pub name: String,
    pub state: WorkerState,
    pub bytes: u64,
    pub average_bps: f64,
    pub recent_bps: f64,
    pub request_latency: Duration,
    pub active_requests: usize,
    pub errors: u64,
    pub flood_wait_remaining: Duration,
    pub generation: u64,
}

#[derive(Debug)]
struct WorkerInner {
    state: WorkerState,
    bytes: u64,
    average_bps: f64,
    recent_bps: f64,
    request_latency: Duration,
    active_requests: usize,
    errors: u64,
    flood_wait_until: Option<Instant>,
    generation: u64,
    elapsed: Duration,
}

pub struct WorkerStats {
    inner: Mutex<WorkerInner>,
}

impl Default for WorkerStats {
    fn default() -> Self {
        Self::new()
    }
}

impl WorkerStats {
    pub fn new() -> Self {
        Self {
            inner: Mutex::new(WorkerInner {
                state: WorkerState::Ready,
                bytes: 0,
                average_bps: 0.0,
                recent_bps: 0.0,
                request_latency: Duration::ZERO,
                active_requests: 0,
                errors: 0,
                flood_wait_until: None,
                generation: 0,
                elapsed: Duration::ZERO,
            }),
        }
    }

    pub fn set_state(&self, state: WorkerState) {
        self.inner.lock().unwrap().state = state;
    }

    pub fn state(&self) -> WorkerState {
        self.inner.lock().unwrap().state
    }

    pub fn can_accept_work(&self) -> bool {
        let inner = self.inner.lock().unwrap();
        inner.state.can_accept_work() && flood_remaining(inner.flood_wait_until).is_zero()
    }

    pub fn begin(&self) -> u64 {
        let mut inner = self.inner.lock().unwrap();
        inner.active_requests += 1;
        inner.generation += 1;
        inner.generation
    }

    pub fn finish(&self, bytes: u64, latency: Duration) {
        let mut inner = self.inner.lock().unwrap();
        inner.active_requests = inner.active_requests.saturating_sub(1);
        inner.bytes = inner.bytes.saturating_add(bytes);
        inner.elapsed += latency;
        let instant_bps = bytes as f64 / latency.as_secs_f64().max(0.001);
        inner.recent_bps = if inner.recent_bps == 0.0 {
            instant_bps
        } else {
            EWMA_ALPHA * instant_bps + (1.0 - EWMA_ALPHA) * inner.recent_bps
        };
        inner.average_bps = inner.bytes as f64 / inner.elapsed.as_secs_f64().max(0.001);
        inner.request_latency = if inner.request_latency.is_zero() {
            latency
        } else {
            inner.request_latency.mul_f64(1.0 - EWMA_ALPHA) + latency.mul_f64(EWMA_ALPHA)
        };
    }

    pub fn record_error(&self) {
        self.inner.lock().unwrap().errors += 1;
    }

    pub fn record_fetch_error(&self, error: &FetchError) {
        self.record_error();
        match error {
            FetchError::FloodWait(delay) => self.set_flood_wait(*delay),
            FetchError::FileRefExpired
            | FetchError::AuthKeyUnregistered
            | FetchError::Transient(_) => self.set_state(WorkerState::Reconnecting),
            FetchError::Fatal(_) => self.set_state(WorkerState::Unavailable),
        }
    }

    pub fn set_flood_wait(&self, delay: Duration) {
        let mut inner = self.inner.lock().unwrap();
        inner.flood_wait_until = if delay.is_zero() {
            None
        } else {
            Some(Instant::now() + delay)
        };
    }

    pub fn flood_wait_remaining(&self) -> Duration {
        flood_remaining(self.inner.lock().unwrap().flood_wait_until)
    }

    pub fn snapshot(&self, id: usize, name: String) -> WorkerSnapshot {
        let inner = self.inner.lock().unwrap();
        WorkerSnapshot {
            id,
            name,
            state: inner.state,
            bytes: inner.bytes,
            average_bps: inner.average_bps,
            recent_bps: inner.recent_bps,
            request_latency: inner.request_latency,
            active_requests: inner.active_requests,
            errors: inner.errors,
            flood_wait_remaining: flood_remaining(inner.flood_wait_until),
            generation: inner.generation,
        }
    }

    fn recent_bps(&self) -> f64 {
        self.inner.lock().unwrap().recent_bps
    }

    fn active_requests(&self) -> usize {
        self.inner.lock().unwrap().active_requests
    }
}

pub struct Worker {
    pub id: usize,
    pub name: String,
    pub source: Arc<dyn ChunkSource>,
    pub stats: Arc<WorkerStats>,
}

impl Worker {
    pub fn new(id: usize, name: String, source: Arc<dyn ChunkSource>) -> Self {
        Self {
            id,
            name,
            source,
            stats: Arc::new(WorkerStats::new()),
        }
    }

    pub fn snapshot(&self) -> WorkerSnapshot {
        self.stats.snapshot(self.id, self.name.clone())
    }
}

pub struct WorkerPool {
    pub workers: Vec<Arc<Worker>>,
}

impl WorkerPool {
    pub fn from_sources(sources: Vec<Arc<dyn ChunkSource>>) -> Self {
        Self {
            workers: sources
                .into_iter()
                .enumerate()
                .map(|(id, source)| Arc::new(Worker::new(id, format!("worker-{id}"), source)))
                .collect(),
        }
    }

    pub fn pick(&self) -> Option<Arc<Worker>> {
        self.workers
            .iter()
            .filter(|worker| worker.stats.can_accept_work())
            .max_by(|a, b| {
                match a
                    .stats
                    .recent_bps()
                    .partial_cmp(&b.stats.recent_bps())
                    .unwrap_or(Ordering::Equal)
                {
                    Ordering::Equal => b
                        .stats
                        .active_requests()
                        .cmp(&a.stats.active_requests())
                        .then_with(|| b.id.cmp(&a.id)),
                    other => other,
                }
            })
            .cloned()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::ChunkRange;
    use bytes::Bytes;

    struct TestSource;

    #[async_trait::async_trait]
    impl ChunkSource for TestSource {
        async fn fetch(&self, _range: ChunkRange) -> Result<Bytes, FetchError> {
            Ok(Bytes::new())
        }
    }

    fn worker(id: usize, bps_bytes: u64, busy: bool) -> Arc<Worker> {
        let worker = Arc::new(Worker::new(
            id,
            format!("worker-{id}"),
            Arc::new(TestSource),
        ));
        worker.stats.begin();
        if bps_bytes > 0 {
            worker.stats.finish(bps_bytes, Duration::from_millis(100));
        }
        if busy {
            worker.stats.begin();
        }
        worker
    }

    #[test]
    fn finish_updates_average_and_recent_bps() {
        let stats = WorkerStats::new();
        assert_eq!(stats.begin(), 1);
        stats.finish(1_000, Duration::from_millis(100));
        let snapshot = stats.snapshot(0, "worker-0".into());
        assert_eq!(snapshot.bytes, 1_000);
        assert_eq!(snapshot.active_requests, 0);
        assert!((snapshot.average_bps - 10_000.0).abs() < 1e-6);
        assert!((snapshot.recent_bps - 10_000.0).abs() < 1e-6);
        assert_eq!(snapshot.request_latency, Duration::from_millis(100));
        stats.begin();
        stats.finish(3_000, Duration::from_millis(100));
        let snapshot = stats.snapshot(0, "worker-0".into());
        assert!((snapshot.average_bps - 20_000.0).abs() < 1e-6);
        assert!((snapshot.recent_bps - 15_000.0).abs() < 1e-6);
        assert_eq!(snapshot.generation, 2);
    }

    #[test]
    fn pick_prefers_throughput_then_idle_then_lower_id() {
        let pool = WorkerPool {
            workers: vec![
                worker(0, 1_000, false),
                worker(1, 2_000, true),
                worker(2, 2_000, false),
            ],
        };
        assert_eq!(pool.pick().unwrap().id, 2);
        let pool = WorkerPool {
            workers: vec![worker(0, 2_000, false), worker(1, 2_000, false)],
        };
        assert_eq!(pool.pick().unwrap().id, 0);
    }

    #[test]
    fn pick_skips_ineligible_workers() {
        let unavailable = worker(0, 1_000, false);
        unavailable.stats.set_state(WorkerState::Unavailable);
        let rate_limited = worker(1, 2_000, false);
        rate_limited.stats.set_flood_wait(Duration::from_secs(60));
        let pool = WorkerPool {
            workers: vec![unavailable, rate_limited, worker(2, 100, false)],
        };
        assert_eq!(pool.pick().unwrap().id, 2);
        assert!(WorkerPool { workers: vec![] }.pick().is_none());
    }
}
