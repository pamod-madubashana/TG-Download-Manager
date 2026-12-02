use anyhow::Result;
use clap::Parser;
use std::path::PathBuf;
use std::sync::Arc;
use tgdl_core::bots::{add_bots, ensure_chat, listener};
use tgdl_core::download::{DownloadManager, ManagerOptions, verify_access};
use tgdl_core::scheduler::SchedulerOptions;
use tgdl_core::source::ChunkSource;
use tgdl_core::source::telegram::TelegramSource;
use tgdl_core::{Config, DownloadPlan, bots::BotPool, model::FileMeta, scheduler::Scheduler};

mod args;
mod ui;

use args::{Cli, Command};

#[tokio::main]
async fn main() -> Result<()> {
    ui::init_tracing();
    let cli = Cli::parse();
    let mut cfg = Config::load()?;

    match cli.command {
        Command::Login => {
            let pool = BotPool::from_config(&cfg).await?;
            for bot in &pool.bots {
                println!("signed in as {}", bot.name);
            }
        }
        Command::Setup => {
            let pool = BotPool::from_config(&cfg).await?;
            let bot = pool
                .first()
                .ok_or_else(|| anyhow::anyhow!("no bots configured"))?;
            let chat = ensure_chat(&bot.client, &cfg).await?;
            let usernames = pool
                .bots
                .iter()
                .map(|bot| bot.username.clone())
                .collect::<Vec<_>>();
            add_bots(&bot.client, chat, &usernames).await?;
            cfg.chat.chat_id = Some(chat.id);
            cfg.chat.access_hash = Some(chat.access_hash);
            cfg.save()?;
            println!("chat {} ready with {} bot(s)", chat.id, cfg.bots.len());
        }
        Command::Listen => {
            let mut pool = BotPool::from_config(&cfg).await?;
            let chat_id = cfg
                .chat
                .chat_id
                .ok_or_else(|| anyhow::anyhow!("run setup first"))?;
            let clients = pool
                .bots
                .iter()
                .map(|bot| bot.client.clone())
                .collect::<Vec<_>>();
            if clients.is_empty() {
                anyhow::bail!("no bots configured");
            }
            let updates = (0..pool.bots.len())
                .filter_map(|index| pool.take_updates(index))
                .collect::<Vec<_>>();
            if updates.len() != clients.len() {
                anyhow::bail!("update streams already used");
            }
            let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
            tokio::spawn(listener::listen(clients, updates, chat_id, tx));
            while let Some(file) = rx.recv().await {
                println!("queued {} ({})", file.name, file.link);
            }
        }
        Command::Download {
            link,
            output,
            dry_run,
        } => {
            let pool = BotPool::from_config(&cfg).await?;
            if pool.bots.is_empty() {
                anyhow::bail!("no bots configured");
            }

            let mut manager = DownloadManager::new(ManagerOptions {
                retry_base: std::time::Duration::from_millis(50),
                max_attempts: cfg.download.max_attempts_per_chunk.max(1),
                slots_per_bot: cfg.download.slots_per_bot.max(1),
                max_global_concurrency: cfg.download.max_global_concurrency.max(1),
                ..ManagerOptions::default()
            });
            manager.transition(tgdl_core::download::DownloadState::Probing)?;
            let mut sources: Vec<Arc<dyn ChunkSource>> = Vec::new();
            let mut meta: Option<FileMeta> = None;
            let mut filename = String::from("download.bin");
            for bot in &pool.bots {
                let source = TelegramSource::resolve_with_request_size(
                    bot.client.clone(),
                    &link,
                    cfg.request_size_bytes(),
                )
                .await?;
                if meta.is_none() {
                    filename = source.file_name.clone();
                    meta = Some(FileMeta {
                        unique_id: source.meta_unique_id(),
                        size: source.size,
                        chunk_size: cfg.chunk_size_bytes(),
                    });
                }
                sources.push(Arc::new(source));
            }
            let meta = meta.expect("source");
            for source in &sources {
                verify_access(source.as_ref(), meta.size).await?;
            }
            manager.transition(tgdl_core::download::DownloadState::Planning)?;
            let plan = DownloadPlan::new(meta.clone());
            if dry_run {
                println!(
                    "would download {} bytes in {} chunks using {} bot(s)",
                    meta.size,
                    plan.chunks.len(),
                    sources.len()
                );
                return Ok(());
            }

            let out_dir = output.unwrap_or_else(|| PathBuf::from(&cfg.download.output_dir));
            tokio::fs::create_dir_all(&out_dir).await?;
            let part_path = out_dir.join(format!("{filename}.part"));
            let final_path = out_dir.join(filename);
            let state_path = part_path.with_extension("state");
            let options = SchedulerOptions {
                slots_per_bot: cfg.download.slots_per_bot.max(1),
                max_attempts: cfg.download.max_attempts_per_chunk.max(1),
                max_global_concurrency: cfg.download.max_global_concurrency.max(1),
                recovery_path: Some(state_path),
                ..Default::default()
            };
            manager.transition(tgdl_core::download::DownloadState::Downloading)?;
            let stats = Scheduler::run(sources, &plan, &part_path, None, options).await?;
            manager.stats = Some(stats);
            manager.finish(&part_path, &final_path, meta.size).await?;
            let stats = manager.stats.take().expect("stats");

            println!(
                "saved {} ({} bytes)",
                final_path.display(),
                stats.total_bytes
            );
            for (i, bytes) in stats.per_source_bytes.iter().enumerate() {
                println!("  bot {}: {} bytes", i + 1, bytes);
            }
            println!(
                "average speed: {:.2} MiB/s",
                stats.total_bytes as f64 / stats.elapsed.as_secs_f64().max(0.001) / 1024.0 / 1024.0
            );
        }
    }
    Ok(())
}
