use std::collections::{HashMap, VecDeque};
use std::sync::Mutex;

struct QueueInner {
    pending: VecDeque<usize>,
    attempts: Vec<u32>,
    assignment: HashMap<usize, (usize, u64)>,
    generation: u64,
}

pub struct ChunkQueue {
    inner: Mutex<QueueInner>,
    max_attempts: u32,
}

impl ChunkQueue {
    pub fn new(indices: impl IntoIterator<Item = usize>, len: usize, max_attempts: u32) -> Self {
        Self {
            inner: Mutex::new(QueueInner {
                pending: indices.into_iter().collect(),
                attempts: vec![0; len],
                assignment: HashMap::new(),
                generation: 0,
            }),
            max_attempts,
        }
    }

    pub fn claim(&self, worker_id: usize) -> Option<(usize, u64)> {
        let mut inner = self.inner.lock().unwrap();
        let idx = inner.pending.pop_front()?;
        inner.generation = inner.generation.wrapping_add(1);
        let generation = inner.generation;
        inner.assignment.insert(idx, (worker_id, generation));
        Some((idx, generation))
    }

    pub fn release(&self, idx: usize, generation: u64) -> bool {
        let mut inner = self.inner.lock().unwrap();
        if inner
            .assignment
            .get(&idx)
            .is_none_or(|&(_, assigned)| assigned != generation)
        {
            return false;
        }
        inner.assignment.remove(&idx);
        inner.pending.push_back(idx);
        true
    }

    pub fn complete(&self, idx: usize, generation: u64) -> bool {
        let mut inner = self.inner.lock().unwrap();
        if inner
            .assignment
            .get(&idx)
            .is_none_or(|&(_, assigned)| assigned != generation)
        {
            return false;
        }
        inner.assignment.remove(&idx);
        true
    }

    pub fn retry(&self, idx: usize, generation: u64) -> bool {
        let mut inner = self.inner.lock().unwrap();
        if inner
            .assignment
            .get(&idx)
            .is_none_or(|&(_, assigned)| assigned != generation)
        {
            return false;
        }
        inner.assignment.remove(&idx);
        let Some(attempts) = inner.attempts.get_mut(idx) else {
            return false;
        };
        *attempts += 1;
        if *attempts >= self.max_attempts {
            return false;
        }
        inner.pending.push_back(idx);
        true
    }

    pub fn attempts(&self, idx: usize) -> u32 {
        self.inner
            .lock()
            .unwrap()
            .attempts
            .get(idx)
            .copied()
            .unwrap_or(0)
    }

    pub fn len(&self) -> usize {
        self.inner.lock().unwrap().pending.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn claim_generations_are_unique_and_assignments_are_exclusive() {
        let queue = ChunkQueue::new([0, 1, 2], 3, 3);
        let (first, first_gen) = queue.claim(7).unwrap();
        let (second, second_gen) = queue.claim(8).unwrap();
        assert_eq!(first, 0);
        assert_eq!(second, 1);
        assert_ne!(first_gen, second_gen);
        assert_eq!(queue.len(), 1);
        assert!(!queue.release(first, second_gen));
        assert!(!queue.complete(second, first_gen));
    }

    #[test]
    fn release_requires_matching_generation_and_requeues() {
        let queue = ChunkQueue::new([0], 1, 3);
        let (idx, generation) = queue.claim(2).unwrap();
        assert!(queue.is_empty());
        assert!(!queue.release(idx, generation.wrapping_add(1)));
        assert!(queue.is_empty());
        assert!(queue.release(idx, generation));
        assert_eq!(queue.len(), 1);
        assert!(!queue.release(idx, generation));
        let (reclaimed, reclaimed_gen) = queue.claim(3).unwrap();
        assert_eq!(reclaimed, idx);
        assert_ne!(reclaimed_gen, generation);
        assert!(!queue.release(idx, generation));
    }

    #[test]
    fn complete_requires_matching_generation() {
        let queue = ChunkQueue::new([0, 1], 2, 3);
        let (idx, generation) = queue.claim(0).unwrap();
        assert!(!queue.complete(idx, generation + 1));
        assert!(queue.complete(idx, generation));
        assert!(!queue.complete(idx, generation));
        assert!(!queue.release(idx, generation));
        let (next, _) = queue.claim(0).unwrap();
        assert_eq!(next, 1);
    }

    #[test]
    fn retry_increments_attempts_until_exhausted() {
        let queue = ChunkQueue::new([0], 1, 2);
        let (idx, generation) = queue.claim(0).unwrap();
        assert_eq!(queue.attempts(idx), 0);
        assert!(queue.retry(idx, generation));
        assert_eq!(queue.attempts(idx), 1);
        assert_eq!(queue.len(), 1);
        let (again, second_generation) = queue.claim(0).unwrap();
        assert_eq!(again, idx);
        assert!(!queue.retry(again, second_generation));
        assert_eq!(queue.attempts(idx), 2);
        assert!(queue.is_empty());
        assert!(!queue.release(again, second_generation));
    }
}
