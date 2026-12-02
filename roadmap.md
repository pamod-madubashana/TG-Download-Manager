# Goal: Implement a Multi-Bot Parallel Telegram MTProto Download Engine

Design and implement a robust, high-performance, multi-bot parallel download engine using Rust, Grammers (MTProto), and Tokio.

The objective is to achieve IDM-style segmented downloading, where multiple independently authenticated Telegram bot sessions cooperate to download different portions of the same Telegram media file concurrently.

This must be a real implementation using Telegram's MTProto protocol, not simulated downloads or mock workers.

## 1. Core Architecture

Implement a centralized download manager with independent bot workers.

Required components:

1. **Download Manager**
   - Owns the lifecycle of each download.
   - Coordinates metadata, scheduling, workers, progress, recovery, and completion.
   - Maintains a single authoritative download state.

2. **Metadata Probe**
   - Retrieves the Telegram media metadata.
   - Determines file size and available file information.
   - Obtains the required InputFileLocation and file reference.
   - Handles expired file references.

3. **Chunk Planner**
   - Divides the file into logical chunks.
   - Generates byte offsets and lengths.
   - Does NOT tie the number of chunks to the number of bot tokens.
   - Supports configurable chunk sizes.

4. **Worker Pool**
   - Manages all authenticated bot sessions.
   - Each bot operates as an independent worker.
   - Each worker can process multiple chunks and concurrent MTProto requests.
   - Tracks worker health, throughput, and active assignments.

5. **Chunk Scheduler**
   - Dynamically distributes unfinished chunks among available workers.
   - Prioritizes available workers based on measured performance.
   - Reassigns interrupted work safely.
   - Prevents simultaneous ownership of the same chunk.

6. **Progress Tracker**
   - Tracks downloaded bytes rather than simply counting completed chunks.
   - Calculates total progress and instantaneous throughput.
   - Reports per-worker and overall download speeds.
   - Avoids double-counting retried or partially downloaded data.

7. **Recovery Manager**
   - Recovers interrupted downloads.
   - Persists download state.
   - Reassigns unfinished work.
   - Supports application restarts.

8. **Chunk Verifier**
   - Validates downloaded data.
   - Handles Telegram CDN hash verification when applicable.
   - Never marks unverified data as completed.

9. **File Assembler**
   - Produces the final file from completed chunks.
   - Ensures correct byte ordering.
   - Verifies the final file size.
   - Never assembles incomplete or corrupted downloads.

## 2. Chunking Strategy

Use two separate concepts:

- Logical chunk size: the amount of file data assigned to one scheduled chunk.
- MTProto request size: the amount of data requested in one Telegram file-part request.

Initial configuration:

- Logical chunk size: 8 MB.
- MTProto request size: 1 MB maximum.
- Concurrent requests per bot: 2.
- Maximum global concurrency: 12.
- All values must be configurable.

IMPORTANT:

Telegram MTProto file downloading uses `upload.getFile`, not HTTP Range requests.

Respect Telegram's actual protocol constraints:

- Requested offsets.
- Requested byte lengths.
- Required alignment rules.
- File location and file reference requirements.
- Maximum permitted request size.
- CDN redirection behavior.

Never assume an arbitrary HTTP-style byte range can be passed directly to Telegram.

Verify the actual constraints against the Grammers implementation and current Telegram TL schema before coding.

## 3. Dynamic Worker Allocation

The number of logical chunks must be independent of the number of bot tokens.

Example:

File size: 120 MB
Logical chunks: 12
Chunk size: 10 MB
Bot workers: 3

Initial allocation:

- Bot 1: Chunk 1
- Bot 2: Chunk 2
- Bot 3: Chunk 3

When Bot 1 finishes:

- Bot 1 becomes available.
- Scheduler assigns Chunk 4 to Bot 1.

Continue until all chunks are completed.

A worker must not be permanently assigned a fixed group of chunks.

Each worker must maintain its own measured throughput.

The scheduler should use actual performance measurements to make allocation decisions.

Do not hardcode a 20 MB/s speed limit or assume that every bot has identical throughput.

## 4. MTProto Download Implementation

Implement actual Telegram MTProto file downloading through Grammers.

Required behavior:

- Authenticate each bot independently.
- Maintain separate Telegram sessions.
- Use the correct media InputFileLocation.
- Retrieve file parts using `upload.getFile`.
- Support concurrent requests.
- Handle Telegram CDN redirects.
- Implement CDN decryption and hash verification.
- Handle expired file references.
- Handle flood waits correctly.
- Handle disconnected sessions.
- Handle invalid file locations.
- Handle incomplete or unexpected file responses.

Important:

A bot token does not automatically guarantee that every bot can access every Telegram media object.

Verify that all workers have access to the requested source media before scheduling work.

Do not assume that a message identifier alone is sufficient to retrieve a media file.

Implement a proper media-location strategy based on the available source message and Telegram peer information.

## 5. Download State Machine

Use an explicit state machine.

Download states:

- Pending
- Probing
- Planning
- Downloading
- Paused
- Recovering
- Verifying
- Assembling
- Completed
- Failed
- Cancelled

Chunk states:

- Pending
- Assigned
- Downloading
- Interrupted
- Verifying
- Completed
- Failed

Worker states:

- Initializing
- Ready
- Busy
- RateLimited
- Reconnecting
- Unavailable
- Disabled

Define valid state transitions explicitly.

Never use unrestricted retries as a substitute for proper state management.

## 6. Failure Handling and Recovery

Implement deterministic failure handling.

Examples:

**Worker disconnects**
- Stop assigning new work.
- Mark active requests as interrupted.
- Preserve verified data.
- Reconnect the worker.
- Return unfinished work to the scheduler.

**Flood wait**
- Respect Telegram's specified wait duration.
- Mark the worker as rate-limited.
- Continue using other available workers.
- Never repeatedly issue requests during the enforced wait.

**File reference expired**
- Refresh the media reference using the original source context.
- Update the download location safely.
- Resume unfinished requests.

**Application crashes**
- Persist completed chunk metadata.
- Persist download metadata and source information.
- Recover valid completed chunks after restart.
- Revalidate incomplete or uncertain writes.

**Corrupted chunk**
- Reject the chunk.
- Redownload the affected data.
- Never assemble corrupted content.

Never let two workers write to the same logical chunk simultaneously.

Use safe assignment ownership or generation IDs to prevent stale workers from committing data after their assignments have been revoked.

## 7. Storage Architecture

Implement disk-based chunk storage.

Requirements:

- Preallocate the destination file when appropriate.
- Use explicit byte offsets for writes.
- Support concurrent writes to independent regions.
- Avoid loading entire large files into RAM.
- Use bounded buffers.
- Persist download metadata.
- Support interrupted downloads.
- Clean up temporary files after successful completion.
- Keep incomplete downloads recoverable.

Do not create an in-memory buffer containing the entire file.

Do not rely on unverified partial writes.

Use safe Rust abstractions and ensure concurrent writes cannot overlap.

## 8. Adaptive Performance Management

Implement per-worker throughput monitoring.

Track:

- Bytes downloaded.
- Average throughput.
- Recent throughput.
- Request latency.
- Active requests.
- Error count.
- Flood-wait duration.
- Worker availability.

Use these measurements to improve scheduling.

Do not assume adding more bots always increases speed.

Avoid excessive concurrency that causes Telegram rate limits or resource exhaustion.

Keep concurrency limits configurable.

## 9. Progress Reporting

Expose an accurate progress API.

Required information:

- Total file size.
- Downloaded bytes.
- Remaining bytes.
- Completion percentage.
- Overall download speed.
- Per-worker speed.
- Number of completed chunks.
- Number of pending chunks.
- Number of active chunks.
- Number of failed chunks.
- Estimated remaining time.
- Current download state.

Progress must be based on actual verified or safely committed bytes.

Avoid double-counting bytes when a chunk is interrupted and downloaded again.

## 10. Rust Implementation Requirements

Use:

- Rust.
- Grammers for MTProto.
- Tokio for asynchronous execution.
- Existing project dependencies where possible.

Engineering requirements:

- Use structured error types.
- Avoid unnecessary `Arc<Mutex<...>>` usage.
- Keep ownership and synchronization explicit.
- Use bounded Tokio channels where appropriate.
- Avoid blocking operations inside asynchronous tasks.
- Use cancellation tokens or an equivalent coordinated cancellation mechanism.
- Avoid spawning unlimited tasks.
- Separate protocol logic from scheduling logic.
- Keep storage logic independent of Telegram sessions.

Suggested module structure:

`download/`
- `manager.rs`
- `metadata.rs`
- `planner.rs`
- `scheduler.rs`
- `worker.rs`
- `state.rs`
- `progress.rs`
- `recovery.rs`
- `verifier.rs`
- `assembler.rs`
- `storage.rs`
- `error.rs`

Adapt this structure to the existing repository rather than blindly creating duplicate abstractions.

## 11. Testing Requirements

Implement real tests for:

1. Single-bot downloading.
2. Multi-bot downloading.
3. Multiple chunks per bot.
4. Dynamic chunk reassignment.
5. Different worker throughput.
6. Worker disconnection.
7. Flood waits.
8. Interrupted chunk recovery.
9. Application restart recovery.
10. Duplicate assignment prevention.
11. Concurrent disk writes.
12. Corrupted chunk detection.
13. CDN redirection and verification.
14. Final file integrity.
15. Cancellation and pause/resume.

Use unit tests and integration tests.

Mocking is acceptable for isolated scheduler and storage tests, but actual MTProto integration must be tested against Telegram where credentials and accessible media are available.

Never claim an integration test passed without actually running it.

## 12. DO / DO NOT

### DO
- Inspect the existing project before modifying it.
- Preserve existing functionality.
- Reuse existing Telegram authentication and session management.
- Follow actual Grammers APIs.
- Verify Telegram protocol restrictions.
- Keep chunk count independent of bot count.
- Make concurrency configurable.
- Use deterministic state transitions.
- Implement persistent recovery.
- Measure real throughput.
- Keep memory consumption bounded.
- Document architectural decisions.

### DO NOT
- Do not implement HTTP Range requests for Telegram MTProto downloads.
- Do not equate one bot with one chunk.
- Do not assume one bot can only handle one request.
- Do not hardcode 20 MB/s throughput.
- Do not assume all bot accounts have equal permissions or access.
- Do not ignore Telegram flood waits.
- Do not write overlapping chunk data.
- Do not trust incomplete chunks.
- Do not assemble before verification.
- Do not introduce simulated production behavior.
- Do not rewrite unrelated project components.
- Do not replace working authentication code without a demonstrated requirement.

## 13. Implementation Workflow

Follow these steps in order:

1. Inspect the repository, architecture, dependencies, and existing Telegram session implementation.
2. Identify the existing media retrieval and download code.
3. Inspect the Grammers APIs and TL schema required for file downloads.
4. Document protocol constraints and compatibility requirements.
5. Design the download state machine and data structures.
6. Implement metadata probing.
7. Implement logical chunk planning.
8. Implement single-worker MTProto segmented downloading.
9. Implement safe disk writes and chunk verification.
10. Implement the multi-worker scheduler.
11. Implement dynamic worker allocation.
12. Implement failure handling and recovery.
13. Implement CDN support.
14. Implement progress reporting.
15. Integrate the engine with the existing application.
16. Add tests.
17. Run formatting, compilation, tests, and integration checks.
18. Document the final architecture and configuration.

Useful commands:

`cargo fmt --all --check`

`cargo check`

`cargo test`

Run additional integration tests using real Telegram credentials only when available.

## 14. Final Deliverables

Provide:

1. Fully implemented download engine.
2. Multi-bot worker pool.
3. Dynamic chunk scheduler.
4. MTProto segmented download implementation.
5. Persistent recovery mechanism.
6. CDN handling and verification.
7. Progress reporting API.
8. Configuration options.
9. Unit and integration tests.
10. Architecture documentation.

At completion, explain:

- How chunks are generated.
- How bots receive work.
- How multiple requests are handled per bot.
- How scheduling works.
- How interrupted downloads recover.
- How Telegram flood waits are handled.
- How CDN downloads are verified.
- How the final file is assembled.
- What limitations remain.

**Final objective:** Build a real, reliable, memory-efficient, multi-bot Telegram MTProto download engine that distributes logical file chunks dynamically across available bot sessions, maximizing achievable throughput without violating Telegram protocol constraints.
