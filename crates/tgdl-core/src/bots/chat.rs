use crate::config::Config;
use crate::error::DownloadError;
use grammers_client::Client;
use grammers_session::types::PeerId;
use grammers_tl_types as tl;

const DEFAULT_CHAT_TITLE: &str = "TG Downloads";

#[derive(Debug, Clone, Copy)]
pub struct ChatInfo {
    pub id: i64,
    pub access_hash: i64,
}

pub async fn ensure_chat(client: &Client, cfg: &Config) -> Result<ChatInfo, DownloadError> {
    if let Some(id) = cfg.chat.chat_id {
        return resolve_chat(client, id).await;
    }
    let updates = client
        .invoke(&tl::functions::channels::CreateChannel {
            broadcast: false,
            megagroup: true,
            for_import: false,
            forum: false,
            title: DEFAULT_CHAT_TITLE.to_string(),
            about: String::new(),
            geo_point: None,
            address: None,
            ttl_period: None,
        })
        .await
        .map_err(|e| DownloadError::Telegram(e.to_string()))?;
    extract_chat(&updates).ok_or_else(|| DownloadError::Telegram("chat id not returned".into()))
}

pub async fn add_bots(
    client: &Client,
    chat: ChatInfo,
    usernames: &[String],
) -> Result<(), DownloadError> {
    let mut users = Vec::new();
    for bot in usernames {
        let username = bot.trim().trim_start_matches('@');
        if username.is_empty() {
            continue;
        }
        users.push(resolve_user(client, username).await?);
    }
    if users.is_empty() {
        return Ok(());
    }
    if chat.access_hash != 0 {
        client
            .invoke(&tl::functions::channels::InviteToChannel {
                channel: tl::enums::InputChannel::Channel(tl::types::InputChannel {
                    channel_id: chat.id,
                    access_hash: chat.access_hash,
                }),
                users,
            })
            .await
            .map_err(|e| DownloadError::Telegram(e.to_string()))?;
    } else {
        for user in users {
            client
                .invoke(&tl::functions::messages::AddChatUser {
                    chat_id: chat.id,
                    user_id: user,
                    fwd_limit: 0,
                })
                .await
                .map_err(|e| DownloadError::Telegram(e.to_string()))?;
        }
    }
    Ok(())
}

pub async fn chat_title(client: &Client, id: i64) -> Result<String, DownloadError> {
    let chat = resolve_chat(client, id).await?;
    let result = if chat.access_hash != 0 {
        client
            .invoke(&tl::functions::channels::GetChannels {
                id: vec![tl::enums::InputChannel::Channel(tl::types::InputChannel {
                    channel_id: chat.id,
                    access_hash: chat.access_hash,
                })],
            })
            .await
            .map_err(|e| DownloadError::Telegram(e.to_string()))?
    } else {
        client
            .invoke(&tl::functions::messages::GetChats { id: vec![chat.id] })
            .await
            .map_err(|e| DownloadError::Telegram(e.to_string()))?
    };
    for chat in result.chats() {
        let title = match chat {
            tl::enums::Chat::Chat(chat) => Some(chat.title),
            tl::enums::Chat::Channel(chat) => Some(chat.title),
            tl::enums::Chat::Forbidden(chat) => Some(chat.title),
            tl::enums::Chat::ChannelForbidden(chat) => Some(chat.title),
            tl::enums::Chat::Community(chat) => Some(chat.title),
            tl::enums::Chat::CommunityForbidden(chat) => Some(chat.title),
            tl::enums::Chat::Empty(_) => None,
        };
        if let Some(title) = title {
            return Ok(title);
        }
    }
    Err(DownloadError::Telegram(format!(
        "chat title unavailable for {id}"
    )))
}

async fn resolve_chat(client: &Client, id: i64) -> Result<ChatInfo, DownloadError> {
    let peer_id = PeerId::from_bot_api_dialog_id(id)
        .or_else(|| PeerId::channel(id))
        .ok_or_else(|| DownloadError::Config(format!("invalid chat id: {id}")))?;
    let peer = client
        .resolve_peer(peer_id.to_ambient_ref())
        .await
        .map_err(|e| DownloadError::Telegram(e.to_string()))?;
    let bare_id = peer
        .id()
        .bare_id()
        .ok_or_else(|| DownloadError::Telegram("chat has no id".into()))?;
    let peer_ref = peer
        .to_ref()
        .await
        .map_err(|e| DownloadError::Telegram(e.to_string()))?
        .ok_or_else(|| DownloadError::Telegram("chat has no access hash".into()))?;
    let access_hash = match tl::enums::InputChannel::from(peer_ref) {
        tl::enums::InputChannel::Channel(channel) => channel.access_hash,
        _ => 0,
    };
    Ok(ChatInfo {
        id: bare_id,
        access_hash,
    })
}

async fn resolve_user(
    client: &Client,
    username: &str,
) -> Result<tl::enums::InputUser, DownloadError> {
    let resolved = client
        .invoke(&tl::functions::contacts::ResolveUsername {
            username: username.to_string(),
            referer: None,
        })
        .await
        .map_err(|e| DownloadError::Telegram(e.to_string()))?;
    let tl::enums::contacts::ResolvedPeer::Peer(peer) = resolved;
    for user in peer.users {
        if let tl::enums::User::User(user) = user
            && let Some(access_hash) = user.access_hash
        {
            return Ok(tl::enums::InputUser::User(tl::types::InputUser {
                user_id: user.id,
                access_hash,
            }));
        }
    }
    Err(DownloadError::Telegram(format!(
        "bot @{username} has no access hash"
    )))
}

fn extract_chat(updates: &tl::enums::Updates) -> Option<ChatInfo> {
    match updates {
        tl::enums::Updates::Updates(updates) => chat_from(&updates.chats),
        tl::enums::Updates::Combined(updates) => chat_from(&updates.chats),
        _ => None,
    }
}

fn chat_from(chats: &[tl::enums::Chat]) -> Option<ChatInfo> {
    for chat in chats {
        match chat {
            tl::enums::Chat::Channel(channel) => {
                return Some(ChatInfo {
                    id: channel.id,
                    access_hash: channel.access_hash.unwrap_or_default(),
                });
            }
            tl::enums::Chat::Chat(chat) => {
                return Some(ChatInfo {
                    id: chat.id,
                    access_hash: 0,
                });
            }
            _ => {}
        }
    }
    None
}
