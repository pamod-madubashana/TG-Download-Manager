# Architecture

The core crate owns the download engine and is CLI/UI agnostic. `ChunkSource` remains the Telegram-agnostic byte-range boundary; `TelegramSource` implements it with Grammers MTProto and uses the `download::planner` request grid.

Settings are stored in `config.tgdm` next to the running binary. The file is AES-256-GCM encrypted with a key derived from the device's stable machine ID, so it cannot be moved to another device and read. The GUI Settings panel edits API credentials, bot tokens, the linked chat ID, and download concurrency options. Bot usernames are discovered with `get_me()` after sign-in instead of being stored in config.

The `telegram` feature resolves a configured chat ID, adds every configured bot by its discovered username, and listens for new media messages in that chat. Text-only messages are ignored. Each file message is converted into a Telegram message link and enqueued as a download.

## Download engine

`DownloadManager` owns the download lifecycle through the explicit states `Pending`, `Probing`, `Planning`, `Downloading`, `Paused`, `Recovering`, `Verifying`, `Assembling`, `Completed`, `Failed`, and `Cancelled`. Chunk states and worker states have their own validated transitions in `download::state`.

`MetadataProbe` and `verify_access` check that every bot can resolve and read the source media before scheduling. `ChunkPlanner` separates logical chunks from MTProto request parts; logical chunks are independent of bot count. Request parts are aligned to 1024-byte boundaries, capped at 1 MiB, and never cross a 1 MiB boundary.

`WorkerPool` tracks per-bot state, bytes, average and recent throughput, latency, active requests, errors, and flood-wait deadlines. The scheduler starts a bounded number of worker tasks based on `max_global_concurrency`; each task picks the best available worker dynamically, so faster bots receive more chunks and no worker owns a fixed chunk range.

The scheduler assigns chunks with generation IDs. Stale completions are rejected before disk writes. Completion bytes are written at explicit offsets with `ChunkStore`, verified for exact length, then committed to the journal and recovery state. Progress is counted only for verified writes, so retries are not double counted.

`RecoveryState` persists download state, chunk states, and source identities as TOML. The existing bitmap journal remains compatible with earlier downloads. On restart, completed chunks are skipped and unfinished chunks are rescheduled.

`TelegramSource` uses `upload.getFile` with `precise=true` and `cdn_supported=true`. It handles flood waits, expired file references, and DC migration. CDN redirects are decrypted with AES-256-CTR and verified against SHA-256 `FileHash` records from the master DC, including reupload and missing-hash recovery.

`DownloadManager::finish` verifies final size and optional SHA-256, then atomically assembles the `.part` file into the final path. Cancellation tokens and pause receivers are available through `SchedulerOptions`; the CLI and GUI currently use the default non-paused options.

## Current limitations

- Real Telegram integration tests are not included because they require credentials and accessible media; MTProto and CDN behavior has not been integration-verified here.
- The GUI does not yet expose pause/resume controls or per-worker speed display, although the engine APIs support cancellation and progress snapshots.
- CDN access uses Grammers' unstable `invoke_in_dc`; CDN auth failures fall back to transient retry rather than a private auth-copy path.
- Final SHA-256 verification is optional and only enabled when the caller supplies an expected digest; CDN hash verification applies only to CDN-served parts.
