use crate::model::{ChunkRange, FileMeta};

pub const MIB: u64 = 1024 * 1024;
pub const MIN_REQUEST: u64 = 1024;
pub const MAX_REQUEST: u64 = 512 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RequestPart {
    pub chunk_id: u64,
    pub offset: u64,
    pub limit: u64,
    pub skip_start: u64,
    pub length: u64,
}

#[derive(Debug, Clone)]
pub struct ChunkPlanner {
    pub logical_chunk_size: u64,
    pub request_size: u64,
}

impl ChunkPlanner {
    pub fn new(logical_chunk_size: u64, request_size: u64) -> Self {
        let request_size = request_size
            .clamp(MIN_REQUEST, MAX_REQUEST)
            .min(logical_chunk_size.max(MIN_REQUEST))
            / MIN_REQUEST
            * MIN_REQUEST;
        Self {
            logical_chunk_size: logical_chunk_size.max(MIN_REQUEST),
            request_size: request_size.max(MIN_REQUEST),
        }
    }

    pub fn plan(&self, meta: &FileMeta) -> crate::model::DownloadPlan {
        let chunk_size = meta.chunk_size.max(MIN_REQUEST);
        let mut chunks = Vec::with_capacity(meta.size.div_ceil(chunk_size) as usize);
        let mut offset = 0;
        while offset < meta.size {
            let length = (meta.size - offset).min(chunk_size);
            chunks.push(ChunkRange { offset, length });
            offset += length;
        }
        crate::model::DownloadPlan {
            meta: meta.clone(),
            chunks,
        }
    }

    pub fn request_parts(&self, chunk_id: u64, chunk: ChunkRange) -> Vec<RequestPart> {
        let end = chunk.offset + chunk.length;
        let mut parts = Vec::new();
        let mut pos = chunk.offset;
        while pos < end {
            let window_start = pos / MIB * MIB;
            let window_end = (window_start + MIB).min(end);
            let limit = self.request_size.min(window_end - pos);
            let part_end = pos + limit;
            parts.push(RequestPart {
                chunk_id,
                offset: pos,
                limit,
                skip_start: 0,
                length: part_end - pos,
            });
            pos = part_end;
        }
        parts
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn request_parts_never_cross_mib_boundary() {
        let planner = ChunkPlanner::new(8 * MIB, MIB);
        let parts = planner.request_parts(
            0,
            ChunkRange {
                offset: MIB - 1024,
                length: 3 * MIB + 2048,
            },
        );
        assert_eq!(parts.len(), 5);
        for part in &parts {
            assert_eq!(part.offset / MIB, (part.offset + part.limit - 1) / MIB);
            assert_eq!(part.limit % MIN_REQUEST, 0);
        }
        assert_eq!(parts.iter().map(|p| p.length).sum::<u64>(), 3 * MIB + 2048);
    }

    #[test]
    fn request_size_is_bounded_and_aligned() {
        let planner = ChunkPlanner::new(8 * MIB, 0);
        assert_eq!(planner.request_size, MIN_REQUEST);
        let planner = ChunkPlanner::new(8 * MIB, 3 * MIB);
        assert_eq!(planner.request_size, MIB);
    }
}
