use crate::bots::resolve::file_name;
use crate::error::DownloadError;
use grammers_client::Client;
use grammers_client::media::Media;
use grammers_client::sender::UpdatesConfiguration;
use grammers_client::update::Update;
use grammers_session::types::PeerId;
use grammers_session::updates::UpdatesLike;
use std::collections::HashSet;
use std::path::PathBuf;
use std::sync::Arc;
use tokio::sync::{
    Mutex,
    mpsc::{Receiver, UnboundedSender},
};
use tokio::task::JoinSet;

#[derive(Debug, Clone)]
pub struct QueuedFile {
    pub link: String,
    pub name: String,
}

struct SeenStore {
    path: PathBuf,
    keys: HashSet<String>,
}

impl SeenStore {
    fn open(path: PathBuf) -> Result<Self, DownloadError> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let keys = if path.exists() {
            std::fs::read_to_string(&path)?
                .lines()
                .filter(|line| !line.trim().is_empty())
                .map(str::to_string)
                .collect()
        } else {
            HashSet::new()
        };
        let store = Self { path, keys };
        store.flush()?;
        Ok(store)
    }

    fn accept(&mut self, keys: &[String]) -> Result<bool, DownloadError> {
        if keys.iter().any(|key| self.keys.contains(key)) {
            return Ok(false);
        }
        self.keys.extend(keys.iter().cloned());
        self.flush()?;
        Ok(true)
    }

    fn flush(&self) -> Result<(), DownloadError> {
        let mut keys: Vec<&String> = self.keys.iter().collect();
        keys.sort_unstable();
        let text = keys
            .into_iter()
            .map(|key| key.as_str())
            .collect::<Vec<_>>()
            .join("\n");
        std::fs::write(&self.path, format!("{text}\n"))?;
        Ok(())
    }
}

fn normalize_chat_id(id: i64) -> Option<i64> {
    PeerId::from_bot_api_dialog_id(id)
        .or_else(|| PeerId::channel(id))
        .and_then(PeerId::bare_id)
}

pub async fn listen(
    clients: Vec<Client>,
    updates: Vec<Receiver<UpdatesLike>>,
    labels: Vec<String>,
    chat_id: i64,
    tx: UnboundedSender<QueuedFile>,
) -> Result<(), DownloadError> {
    let Some(chat_id) = normalize_chat_id(chat_id) else {
        tracing::error!(chat_id, "listener: invalid chat id");
        return Err(DownloadError::Config(format!("invalid chat id: {chat_id}")));
    };
    tracing::info!(chat_id, bots = clients.len(), "listener: starting");
    if clients.is_empty() || clients.len() != updates.len() || clients.len() != labels.len() {
        tracing::error!(
            chat_id,
            peers = clients.len(),
            streams = updates.len(),
            labels = labels.len(),
            "listener: invalid source setup"
        );
        return Err(DownloadError::Config(
            "listener requires one update stream per bot".into(),
        ));
    }
    let store = SeenStore::open(PathBuf::from(format!("sessions/listener-{chat_id}.seen")))?;
    tracing::info!(
        chat_id,
        seen = store.keys.len(),
        "listener: loaded seen state"
    );
    let seen = Arc::new(Mutex::new(store));
    let mut tasks = JoinSet::new();
    for ((client, updates), label) in clients.into_iter().zip(updates).zip(labels) {
        tracing::info!(chat_id, bot = %label, "listener: starting bot stream");
        let tx = tx.clone();
        let seen = seen.clone();
        tasks.spawn(listen_stream(client, updates, label, chat_id, tx, seen));
    }
    tracing::info!(
        chat_id,
        tasks = tasks.len(),
        "listener: update streams started"
    );
    while let Some(result) = tasks.join_next().await {
        match result {
            Ok(Ok(())) => {}
            Ok(Err(e)) => {
                tracing::error!(chat_id, error = %e, "listener: stream failed");
                tasks.abort_all();
                return Err(e);
            }
            Err(e) => {
                tracing::error!(chat_id, error = %e, "listener: stream task panicked");
                tasks.abort_all();
                return Err(DownloadError::Telegram(format!(
                    "listener task failed: {e}"
                )));
            }
        }
    }
    Ok(())
}

async fn listen_stream(
    client: Client,
    updates: Receiver<UpdatesLike>,
    label: String,
    chat_id: i64,
    tx: UnboundedSender<QueuedFile>,
    seen: Arc<Mutex<SeenStore>>,
) -> Result<(), DownloadError> {
    let mut stream = client
        .stream_updates(updates, UpdatesConfiguration { catch_up: true })
        .await
        .map_err(|e| {
            tracing::error!(chat_id, bot = %label, error = %e, "listener: open stream failed");
            DownloadError::Telegram(e.to_string())
        })?;
    tracing::info!(chat_id, bot = %label, "listener: update stream opened");
    loop {
        let update = stream.next().await.map_err(|e| {
            tracing::error!(chat_id, bot = %label, error = %e, "listener: next update failed");
            DownloadError::Telegram(e.to_string())
        })?;
        let Update::NewMessage(message) = update else {
            continue;
        };
        let peer_id = message.peer_id().bare_id_unchecked();
        if peer_id != chat_id {
            tracing::debug!(
                chat_id,
                peer_id,
                message_id = message.id(),
                "listener: ignored update from other peer"
            );
            continue;
        }
        let Some(media) = message.media() else {
            tracing::debug!(message_id = message.id(), "listener: message has no media");
            continue;
        };
        let name = match &media {
            Media::Document(_) | Media::Photo(_) | Media::Sticker(_) => file_name(&media),
            _ => {
                tracing::debug!(message_id = message.id(), "listener: unsupported media");
                continue;
            }
        };
        tracing::info!(
            chat_id,
            bot = %label,
            message_id = message.id(),
            name = %name,
            "listener: media detected"
        );
        let keys = vec![format!("message:{chat_id}:{}", message.id())];
        let mut store = seen.lock().await;
        let accepted = match store.accept(&keys) {
            Ok(accepted) => accepted,
            Err(e) => {
                tracing::error!(
                    chat_id,
                    message_id = message.id(),
                    error = %e,
                    "listener: dedupe store failed"
                );
                return Err(e);
            }
        };
        tracing::info!(
            chat_id,
            bot = %label,
            message_id = message.id(),
            accepted,
            keys = ?keys,
            "listener: dedupe decision"
        );
        if !accepted {
            continue;
        }
        drop(store);
        let link = format!("https://t.me/c/{chat_id}/{}", message.id());
        tracing::info!(
            chat_id,
            bot = %label,
            message_id = message.id(),
            name = %name,
            link = %link,
            "listener: queued file"
        );
        if tx.send(QueuedFile { link, name }).is_err() {
            tracing::error!(chat_id, "listener: queue closed");
            return Err(DownloadError::Telegram("listener queue closed".into()));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalizes_bot_api_and_bare_chat_ids() {
        assert_eq!(normalize_chat_id(-100123), Some(100123));
        assert_eq!(normalize_chat_id(-1001234567890), Some(1234567890));
        assert_eq!(normalize_chat_id(123), Some(123));
        assert_eq!(normalize_chat_id(-123), Some(123));
    }

    #[test]
    fn seen_store_persists_and_rejects_duplicates() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("seen");
        let mut store = SeenStore::open(path.clone()).unwrap();
        let keys = vec!["message:123:1".to_string(), "file:document:9".to_string()];
        assert!(store.accept(&keys).unwrap());
        assert!(!store.accept(&keys).unwrap());
        drop(store);
        let store = SeenStore::open(path).unwrap();
        assert!(store.keys.contains("message:123:1"));
        assert!(store.keys.contains("file:document:9"));
    }
}
