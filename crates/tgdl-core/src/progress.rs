use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

pub struct Progress {
    pub total: u64,
    downloaded: AtomicU64,
    baseline: u64,
    per_source: Vec<AtomicU64>,
    start: Instant,
}

impl Progress {
    pub fn new(total: u64, sources: usize) -> Self {
        Self::with_baseline(total, sources, 0)
    }

    pub fn with_baseline(total: u64, sources: usize, baseline: u64) -> Self {
        let baseline = baseline.min(total);
        let share = baseline / sources.max(1) as u64;
        let remainder = baseline % sources.max(1) as u64;
        Self {
            total,
            downloaded: AtomicU64::new(baseline),
            baseline,
            per_source: (0..sources)
                .map(|index| AtomicU64::new(share + u64::from((index as u64) < remainder)))
                .collect(),
            start: Instant::now(),
        }
    }

    pub fn add(&self, n: u64) {
        self.downloaded.fetch_add(n, Ordering::Relaxed);
    }

    pub fn add_for(&self, source: usize, n: u64) {
        if let Some(counter) = self.per_source.get(source) {
            counter.fetch_add(n, Ordering::Relaxed);
        }
        self.add(n);
    }

    pub fn sub(&self, n: u64) {
        let _ = self
            .downloaded
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |v| {
                Some(v.saturating_sub(n))
            });
    }

    pub fn sub_for(&self, source: usize, n: u64) {
        if let Some(counter) = self.per_source.get(source) {
            let _ = counter.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |v| {
                Some(v.saturating_sub(n))
            });
        }
        self.sub(n);
    }

    pub fn downloaded(&self) -> u64 {
        self.downloaded.load(Ordering::Relaxed)
    }

    pub fn source_bytes(&self, source: usize) -> u64 {
        self.per_source
            .get(source)
            .map(|c| c.load(Ordering::Relaxed))
            .unwrap_or(0)
    }

    pub fn source_count(&self) -> usize {
        self.per_source.len()
    }

    pub fn elapsed(&self) -> std::time::Duration {
        self.start.elapsed()
    }

    pub fn speed_bps(&self) -> f64 {
        let elapsed = self.elapsed().as_secs_f64().max(0.001);
        self.downloaded().saturating_sub(self.baseline) as f64 / elapsed
    }
}
