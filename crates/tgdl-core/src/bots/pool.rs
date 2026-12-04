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

#[derive(Clone)]
pub struct SharedClients {
    bots: Arc<Vec<(String, Client)>>,
    _keepalive: Arc<BotPool>,
}

impl SharedClients {
    pub fn from_pool(pool: Arc<BotPool>) -> Self {
        let bots = pool
            .bots
            .iter()
            .map(|bot| (bot.name.clone(), bot.client.clone()))
            .collect();
        Self {
            bots: Arc::new(bots),
            _keepalive: pool,
        }
    }

    pub fn is_empty(&self) -> bool {
        self.bots.is_empty()
    }

    pub fn len(&self) -> usize {
        self.bots.len()
    }

    pub fn bots(&self) -> &[(String, Client)] {
        &self.bots
    }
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
            let bot_name = b.name.clone();
            let runner_handle = tokio::spawn(async move {
                let inner = tokio::spawn(runner.run());
                match inner.await {
                    Ok(()) => tracing::warn!(name = %bot_name, "bot runner exited"),
                    Err(e) => {
                        tracing::error!(name = %bot_name, error = %e, "bot runner task failed")
                    }
                }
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

    pub fn disconnect_all(&self) {
        for bot in &self.bots {
            tracing::info!(name = %bot.name, "bot: disconnecting");
            bot.client.disconnect();
        }
    }

    pub async fn wait_until_closed(&self, timeout: Duration) -> bool {
        let deadline = tokio::time::Instant::now() + timeout;
        for bot in &self.bots {
            while !bot._runner.is_finished() {
                if tokio::time::Instant::now() >= deadline {
                    tracing::warn!(name = %bot.name, "bot: shutdown timed out");
                    return false;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            tracing::info!(name = %bot.name, "bot: disconnected");
        }
        true
    }
}

impl Drop for BotPool {
    fn drop(&mut self) {
        self.disconnect_all();
    }
}
