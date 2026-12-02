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

fn file_identity(media: &Media) -> Option<String> {
    match media {
        Media::Document(document) => document
            .raw
            .document
            .as_ref()
            .map(|raw| format!("document:{}", raw.id())),
        Media::Photo(photo) => photo
            .raw
            .photo
            .as_ref()
            .map(|raw| format!("photo:{}", raw.id())),
        Media::Sticker(sticker) => sticker
            .document
            .raw
            .document
            .as_ref()
            .map(|raw| format!("document:{}", raw.id())),
        _ => None,
    }
}

pub async fn listen(
    clients: Vec<Client>,
    updates: Vec<Receiver<UpdatesLike>>,
    chat_id: i64,
    tx: UnboundedSender<QueuedFile>,
) -> Result<(), DownloadError> {
    let Some(chat_id) = normalize_chat_id(chat_id) else {
        return Err(DownloadError::Config(format!("invalid chat id: {chat_id}")));
    };
    if clients.is_empty() || clients.len() != updates.len() {
        return Err(DownloadError::Config(
            "listener requires one update stream per bot".into(),
        ));
    }
    let store = SeenStore::open(PathBuf::from(format!("sessions/listener-{chat_id}.seen")))?;
    let seen = Arc::new(Mutex::new(store));
    let mut tasks = JoinSet::new();
    for (client, updates) in clients.into_iter().zip(updates) {
        let tx = tx.clone();
        let seen = seen.clone();
        tasks.spawn(listen_stream(client, updates, chat_id, tx, seen));
    }
    while let Some(result) = tasks.join_next().await {
        match result {
            Ok(Ok(())) => {}
            Ok(Err(e)) => {
                tasks.abort_all();
                return Err(e);
            }
            Err(e) => {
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
    chat_id: i64,
    tx: UnboundedSender<QueuedFile>,
    seen: Arc<Mutex<SeenStore>>,
) -> Result<(), DownloadError> {
    let mut stream = client
        .stream_updates(updates, UpdatesConfiguration { catch_up: true })
        .await
        .map_err(|e| DownloadError::Telegram(e.to_string()))?;
    loop {
        let update = stream
            .next()
            .await
            .map_err(|e| DownloadError::Telegram(e.to_string()))?;
        let Update::NewMessage(message) = update else {
            continue;
        };
        if message.peer_id().bare_id_unchecked() != chat_id {
            continue;
        }
        let Some(media) = message.media() else {
            continue;
        };
        let name = match &media {
            Media::Document(_) | Media::Photo(_) | Media::Sticker(_) => file_name(&media),
            _ => continue,
        };
        let mut keys = vec![format!("message:{chat_id}:{}", message.id())];
        if let Some(identity) = file_identity(&media) {
            keys.push(format!("file:{identity}"));
        }
        let mut store = seen.lock().await;
        if !store.accept(&keys)? {
            continue;
        }
        drop(store);
        let link = format!("https://t.me/c/{chat_id}/{}", message.id());
        if tx.send(QueuedFile { link, name }).is_err() {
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
