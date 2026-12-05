use super::{Shared, retry};
use crate::download::state::WorkerState;
use crate::download::{ChunkPlanner, ChunkVerifier, Worker, WorkerPool};
use crate::error::{DownloadError, FetchError};
use crate::model::ChunkRange;
use crate::source::ChunkSource;
use bytes::{Bytes, BytesMut};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};
use tokio::sync::mpsc;

pub(super) struct CompletedChunk {
    pub chunk_idx: usize,
    pub worker_idx: usize,
    pub worker_generation: u64,
    pub assignment_generation: u64,
    pub bytes: Bytes,
    pub elapsed: Duration,
}

pub(super) async fn run(
    shared: Arc<Shared>,
    planner: Arc<ChunkPlanner>,
    tx: mpsc::Sender<CompletedChunk>,
) {
    loop {
        if !shared.wait_while_paused().await {
            break;
        }
        if shared.is_cancelled() || shared.remaining.load(Ordering::SeqCst) == 0 {
            break;
        }
        recycle_workers(&shared.workers);
        let Some(worker) = shared.workers.pick() else {
            sleep_or_cancel(Duration::from_millis(5), &shared).await;
            continue;
        };
        let worker_generation = worker.stats.begin();
        let Some((chunk_idx, assignment_generation)) = shared.queue.claim(worker.id) else {
            worker.stats.finish(0, Duration::ZERO);
            sleep_or_cancel(Duration::from_millis(5), &shared).await;
            continue;
        };
        let chunk = shared.plan.chunks[chunk_idx];
        let started = Instant::now();
        let fetch_fut = fetch_chunk(
            worker.source.as_ref(),
            &planner,
            chunk_idx,
            chunk,
            &shared.verifier,
            &shared,
            worker.id,
        );
        tokio::pin!(fetch_fut);
        let fetched = if let Some(pause_rx) = &shared.pause {
            let mut pause_rx = pause_rx.clone();
            if *pause_rx.borrow() {
                worker.stats.finish(0, started.elapsed());
                let _ = shared.queue.retry(chunk_idx, assignment_generation);
                if !shared.wait_while_paused().await {
                    break;
                }
                continue;
            }
            tokio::select! {
                res = &mut fetch_fut => res,
                changed = pause_rx.changed() => {
                    if changed.is_ok() && *pause_rx.borrow() {
                        worker.stats.finish(0, started.elapsed());
                        let _ = shared.queue.retry(chunk_idx, assignment_generation);
                        if !shared.wait_while_paused().await {
                            break;
                        }
                        continue;
                    }
                    fetch_fut.await
                }
            }
        } else {
            fetch_fut.await
        };
        let elapsed = started.elapsed();
        match fetched {
            Ok(bytes) => {
                let completed = CompletedChunk {
                    chunk_idx,
                    worker_idx: worker.id,
                    worker_generation,
                    assignment_generation,
                    bytes,
                    elapsed,
                };
                if tx.send(completed).await.is_err() {
                    worker.stats.finish(0, elapsed);
                    shared.set_error(DownloadError::Verify("writer closed".into()));
                    break;
                }
            }
            Err(error @ FetchError::FloodWait(delay)) => {
                worker.stats.record_error();
                worker.stats.set_state(WorkerState::RateLimited);
                worker.stats.set_flood_wait(delay);
                retry_chunk(
                    &shared,
                    chunk_idx,
                    assignment_generation,
                    &worker,
                    elapsed,
                    &error,
                );
            }
            Err(
                error @ (FetchError::FileRefExpired
                | FetchError::AuthKeyUnregistered
                | FetchError::Transient(_)),
            ) => {
                let attempt = shared.queue.attempts(chunk_idx);
                worker.stats.record_fetch_error(&error);
                retry_chunk(
                    &shared,
                    chunk_idx,
                    assignment_generation,
                    &worker,
                    elapsed,
                    &error,
                );
                sleep_or_cancel(retry::backoff(attempt, shared.retry_base), &shared).await;
            }
            Err(FetchError::Fatal(message)) => {
                worker.stats.record_error();
                worker.stats.set_state(WorkerState::Unavailable);
                worker.stats.finish(0, elapsed);
                shared.set_error(DownloadError::Source(FetchError::Fatal(message)));
                break;
            }
        }
    }
}

fn recycle_workers(pool: &WorkerPool) {
    for worker in &pool.workers {
        let state = worker.stats.state();
        if state == WorkerState::Reconnecting
            || (state == WorkerState::RateLimited && worker.stats.flood_wait_remaining().is_zero())
        {
            worker.stats.set_state(WorkerState::Ready);
        }
    }
}

fn retry_chunk(
    shared: &Shared,
    chunk_idx: usize,
    generation: u64,
    worker: &Worker,
    elapsed: Duration,
    error: &FetchError,
) {
    worker.stats.finish(0, elapsed);
    let attempt = shared.queue.attempts(chunk_idx) + 1;
    if !shared.queue.retry(chunk_idx, generation) {
        tracing::error!(
            chunk_idx,
            worker = worker.id,
            attempt,
            error = %error,
            "scheduler: chunk retry limit reached"
        );
        shared.set_error(DownloadError::Verify(format!("max attempts: {error}")));
    } else {
        tracing::warn!(
            chunk_idx,
            worker = worker.id,
            attempt,
            error = %error,
            "scheduler: retrying chunk"
        );
    }
}

async fn fetch_chunk(
    source: &(dyn ChunkSource + Send + Sync),
    planner: &ChunkPlanner,
    chunk_idx: usize,
    chunk: ChunkRange,
    verifier: &ChunkVerifier,
    shared: &Shared,
    worker_idx: usize,
) -> Result<Bytes, FetchError> {
    let parts = planner.request_parts(chunk_idx as u64, chunk);
    let mut assembled = BytesMut::with_capacity(chunk.length as usize);
    let mut added: u64 = 0;
    let result = async {
        for part in parts {
            let bytes = source
                .fetch(ChunkRange {
                    offset: part.offset,
                    length: part.length,
                })
                .await?;
            let part_verifier = ChunkVerifier::new(part.length);
            let active = if verifier.expected_length == part.length {
                verifier
            } else {
                &part_verifier
            };
            if let Err(error) = active.verify(&bytes) {
                tracing::warn!(
                    chunk_idx,
                    offset = part.offset,
                    expected = part.length,
                    actual = bytes.len(),
                    error = %error,
                    "scheduler: part verification failed"
                );
                return Err(FetchError::Transient(error.to_string()));
            }
            let n = bytes.len() as u64;
            shared.progress.add_for(worker_idx, n);
            added += n;
            if let Some(progress_tx) = &shared.progress_tx {
                let per_source = (0..shared.progress.source_count())
                    .map(|s| shared.progress.source_bytes(s))
                    .collect();
                let _ = progress_tx.send(super::ProgressUpdate {
                    downloaded: shared.progress.downloaded(),
                    total: shared.plan.meta.size,
                    per_source,
                });
            }
            assembled.extend_from_slice(&bytes);
        }
        Ok(assembled.freeze())
    }
    .await;
    if result.is_err() && added > 0 {
        shared.progress.sub_for(worker_idx, added);
    }
    result
}

async fn sleep_or_cancel(delay: Duration, shared: &Shared) {
    if delay.is_zero() {
        return;
    }
    if let Some(token) = &shared.cancellation {
        tokio::select! {
            _ = tokio::time::sleep(delay) => {}
            _ = token.cancelled() => {}
        }
    } else {
        tokio::time::sleep(delay).await;
    }
}
