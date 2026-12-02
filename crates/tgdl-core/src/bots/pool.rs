use crate::config::Config;
use crate::error::DownloadError;
use grammers_client::Client;
use grammers_client::sender::{AutoSleep, ConnectionParams, SenderPool};
use grammers_session::storages::SqliteSession;
use grammers_session::updates::UpdatesLike;
use std::num::NonZeroU32;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc::Receiver;

pub struct BotHandle {
    pub name: String,
    pub username: String,
    pub client: Client,
    pub _session: Arc<SqliteSession>,
    pub _runner: tokio::task::JoinHandle<()>,
    pub updates: Option<Receiver<UpdatesLike>>,
}

pub struct BotPool {
    pub bots: Vec<BotHandle>,
}

impl BotPool {
    pub async fn from_config(cfg: &Config) -> Result<Self, DownloadError> {
        std::fs::create_dir_all("sessions").map_err(DownloadError::Io)?;
        let mut bots = Vec::new();
        for b in &cfg.bots {
            let token = b.token.clone();
            if token.trim().is_empty() {
                return Err(DownloadError::Config(format!("{} token missing", b.name)));
            }
            let session_path = format!("sessions/{}.session", b.name);
            let session = Arc::new(
                SqliteSession::open(&session_path)
                    .await
                    .map_err(|e| DownloadError::Telegram(e.to_string()))?,
            );
            let params = ConnectionParams {
                retry_policy: Box::new(AutoSleep {
                    tries: NonZeroU32::new(12).expect("non-zero retry count"),
                    threshold: Duration::from_secs(60),
                    io_errors_as_flood_of: Some(Duration::from_millis(200)),
                }),
                ..Default::default()
            };
            let SenderPool {
                runner,
                handle,
                updates,
                ..
            } = SenderPool::with_configuration(Arc::clone(&session), cfg.telegram.api_id, params);
            let runner_handle = tokio::spawn(async move {
                let _ = runner.run().await;
            });
            let client = Client::new(handle);
            if !client
                .is_authorized()
                .await
                .map_err(|e| DownloadError::Telegram(e.to_string()))?
            {
                client
                    .bot_sign_in(&token, &cfg.telegram.api_hash)
                    .await
                    .map_err(|e| DownloadError::Telegram(e.to_string()))?;
            }
            let username = client
                .get_me()
                .await
                .map_err(|e| DownloadError::Telegram(e.to_string()))?
                .username()
                .unwrap_or_default()
                .to_string();
            bots.push(BotHandle {
                name: b.name.clone(),
                username,
                client,
                _session: session,
                _runner: runner_handle,
                updates: Some(updates),
            });
        }
        Ok(Self { bots })
    }

    pub fn first(&self) -> Option<&BotHandle> {
        self.bots.first()
    }

    pub fn take_updates(&mut self, index: usize) -> Option<Receiver<UpdatesLike>> {
        self.bots.get_mut(index)?.updates.take()
    }
}
