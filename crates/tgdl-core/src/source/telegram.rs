use std::time::Duration;

use aes::Aes256;
use async_trait::async_trait;
use bytes::Bytes;
use ctr::Ctr128BE;
use ctr::cipher::{KeyIvInit, StreamCipher};
use grammers_client::media::Downloadable;
use grammers_client::{Client, InvocationError};
use grammers_session::types::PeerRef;
use grammers_tl_types as tl;
use tokio::sync::RwLock;

use crate::download::planner::{ChunkPlanner, MIB, MIN_REQUEST, RequestPart};
use crate::error::{DownloadError, FetchError};
use crate::model::ChunkRange;
use crate::source::ChunkSource;

#[derive(Clone)]
struct CdnSession {
    dc_id: i32,
    file_token: Vec<u8>,
    key: [u8; 32],
    iv: [u8; 16],
    hashes: Vec<tl::types::FileHash>,
}

enum CdnOutcome {
    Done(Vec<u8>),
    SessionCleared,
}

pub struct TelegramSource {
    client: Client,
    peer: PeerRef,
    msg_id: i32,
    location: RwLock<Option<tl::enums::InputFileLocation>>,
    dc_id: RwLock<Option<i32>>,
    pub size: u64,
    pub file_name: String,
    request_size: u64,
    cdn: RwLock<Option<CdnSession>>,
    master_dc: RwLock<Option<i32>>,
}

impl TelegramSource {
    pub async fn resolve(client: Client, link: &str) -> Result<Self, DownloadError> {
        Self::resolve_with_request_size(client, link, None, MIB).await
    }

    pub async fn resolve_with_request_size(
        client: Client,
        link: &str,
        access_hash: Option<i64>,
        request_size: u64,
    ) -> Result<Self, DownloadError> {
        let (peer, msg_id, media) =
            crate::bots::resolve::resolve_file(&client, link, access_hash).await?;
        let size = media
            .size()
            .ok_or_else(|| DownloadError::Telegram("no size".into()))? as u64;
        let file_name = crate::bots::resolve::file_name(&media);
        let location = media.to_raw_input_location();
        let dc_id = media.dc_id();
        Ok(Self {
            client,
            peer,
            msg_id,
            location: RwLock::new(location),
            dc_id: RwLock::new(dc_id),
            size,
            file_name,
            request_size,
            cdn: RwLock::new(None),
            master_dc: RwLock::new(None),
        })
    }

    pub fn meta_unique_id(&self) -> String {
        format!("{:?}:{}", self.peer.id, self.msg_id)
    }

    async fn refresh(&self) -> Result<(), FetchError> {
        let msgs = self
            .client
            .get_messages_by_id(self.peer, &[self.msg_id])
            .await
            .map_err(|e| FetchError::Transient(e.to_string()))?;
        let msg = msgs
            .into_iter()
            .flatten()
            .next()
            .ok_or_else(|| FetchError::Fatal("message gone".into()))?;
        let media = msg
            .media()
            .ok_or_else(|| FetchError::Fatal("no media".into()))?;
        let loc = media
            .to_raw_input_location()
            .ok_or_else(|| FetchError::Fatal("no location".into()))?;
        *self.location.write().await = Some(loc);
        *self.dc_id.write().await = media.dc_id();
        Ok(())
    }

    async fn ensure(&self) -> Result<(), FetchError> {
        if self.location.read().await.is_some() {
            return Ok(());
        }
        self.refresh().await
    }

    async fn master_dc(&self) -> i32 {
        match *self.master_dc.read().await {
            Some(dc) => dc,
            None => self.dc_id.read().await.unwrap_or(2),
        }
    }

    async fn handle_rpc(
        &self,
        e: &InvocationError,
        cdn_call: bool,
        refreshed: &mut bool,
    ) -> Result<(), FetchError> {
        let r = match e {
            InvocationError::Rpc(r) => r,
            _ => return Err(FetchError::Transient(e.to_string())),
        };
        let name = r.name.as_str();
        if name == "FLOOD_WAIT" || name.starts_with("FLOOD_WAIT") {
            let secs = name
                .strip_prefix("FLOOD_WAIT_")
                .and_then(|s| s.parse::<u64>().ok())
                .or_else(|| r.value.map(u64::from))
                .unwrap_or(1);
            return Err(FetchError::FloodWait(Duration::from_secs(secs)));
        }
        if name == "FILE_REFERENCE_EXPIRED" || name == "FILEREF_UPGRADE_NEEDED" {
            if *refreshed {
                return Err(FetchError::FileRefExpired);
            }
            *refreshed = true;
            *self.cdn.write().await = None;
            *self.master_dc.write().await = None;
            self.refresh().await?;
            return Ok(());
        }
        if name == "FILE_TOKEN_INVALID" {
            if !cdn_call {
                return Err(FetchError::Transient(name.to_string()));
            }
            *self.cdn.write().await = None;
            *self.master_dc.write().await = None;
            return Ok(());
        }
        if name == "AUTH_KEY_UNREGISTERED" {
            tracing::warn!(error = %name, "source: auth key unregistered");
            return Err(FetchError::AuthKeyUnregistered);
        }
        if r.code == 303
            && let Some(dc) = r.value
        {
            let dc = dc as i32;
            if cdn_call {
                if let Some(session) = self.cdn.write().await.as_mut() {
                    session.dc_id = dc;
                }
            } else {
                *self.dc_id.write().await = Some(dc);
            }
            return Ok(());
        }
        Err(FetchError::Transient(r.to_string()))
    }

    async fn sync_cdn(&self, cdn: &mut CdnSession) -> bool {
        match self.cdn.read().await.clone() {
            Some(updated) => {
                *cdn = updated;
                true
            }
            None => false,
        }
    }

    fn decrypt_and_verify(
        &self,
        cdn: &CdnSession,
        part: RequestPart,
        bytes: Vec<u8>,
    ) -> Result<Option<Vec<u8>>, FetchError> {
        let mut iv = cdn.iv;
        iv[12..16].copy_from_slice(&((part.offset / 16) as u32).to_be_bytes());
        let mut cipher = Ctr128BE::<Aes256>::new(&cdn.key.into(), &iv.into());
        let mut decrypted = bytes;
        cipher.apply_keystream(&mut decrypted);
        let hash = cdn
            .hashes
            .iter()
            .find(|h| h.offset as u64 == part.offset && h.limit as u64 == decrypted.len() as u64);
        match hash {
            Some(h) => {
                crate::download::verifier::verify_cdn_hash(&decrypted, &h.hash)
                    .map_err(|e| FetchError::Fatal(e.to_string()))?;
                Ok(Some(decrypted))
            }
            None => Ok(None),
        }
    }

    async fn fetch_cdn(
        &self,
        mut cdn: CdnSession,
        part: RequestPart,
        refreshed: &mut bool,
    ) -> Result<CdnOutcome, FetchError> {
        let mut reuploaded = false;
        let mut hashes_fetched = false;
        let mut auth_retried = false;
        loop {
            let request = tl::functions::upload::GetCdnFile {
                file_token: cdn.file_token.clone(),
                offset: part.offset as i64,
                limit: part.limit as i32,
            };
            let response = match self.client.invoke_in_dc(cdn.dc_id, &request).await {
                Ok(response) => response,
                Err(e) => {
                    match self.handle_rpc(&e, true, refreshed).await {
                        Ok(()) => {}
                        Err(FetchError::AuthKeyUnregistered) if !auth_retried => {
                            auth_retried = true;
                            continue;
                        }
                        Err(error) => return Err(error),
                    }
                    if !self.sync_cdn(&mut cdn).await {
                        return Ok(CdnOutcome::SessionCleared);
                    }
                    continue;
                }
            };
            match response {
                tl::enums::upload::CdnFile::ReuploadNeeded(r) => {
                    if reuploaded {
                        return Err(FetchError::Fatal("cdn reupload loop".into()));
                    }
                    reuploaded = true;
                    let master = self.master_dc().await;
                    let request = tl::functions::upload::ReuploadCdnFile {
                        file_token: cdn.file_token.clone(),
                        request_token: r.request_token,
                    };
                    let hashes = match self.client.invoke_in_dc(master, &request).await {
                        Ok(hashes) => hashes,
                        Err(e) => {
                            self.handle_rpc(&e, false, refreshed).await?;
                            if !self.sync_cdn(&mut cdn).await {
                                return Ok(CdnOutcome::SessionCleared);
                            }
                            continue;
                        }
                    };
                    merge_hashes(&mut cdn.hashes, hashes);
                    *self.cdn.write().await = Some(cdn.clone());
                }
                tl::enums::upload::CdnFile::File(f) => {
                    match self.decrypt_and_verify(&cdn, part, f.bytes)? {
                        Some(bytes) => return Ok(CdnOutcome::Done(bytes)),
                        None => {
                            if hashes_fetched {
                                return Err(FetchError::Fatal("cdn hash missing".into()));
                            }
                            hashes_fetched = true;
                            let master = self.master_dc().await;
                            let request = tl::functions::upload::GetCdnFileHashes {
                                file_token: cdn.file_token.clone(),
                                offset: part.offset as i64,
                            };
                            let hashes = match self.client.invoke_in_dc(master, &request).await {
                                Ok(hashes) => hashes,
                                Err(e) => {
                                    self.handle_rpc(&e, false, refreshed).await?;
                                    if !self.sync_cdn(&mut cdn).await {
                                        return Ok(CdnOutcome::SessionCleared);
                                    }
                                    continue;
                                }
                            };
                            merge_hashes(&mut cdn.hashes, hashes);
                            *self.cdn.write().await = Some(cdn.clone());
                        }
                    }
                }
            }
        }
    }

    async fn fetch_part(
        &self,
        part: RequestPart,
        refreshed: &mut bool,
    ) -> Result<Vec<u8>, FetchError> {
        let mut auth_retried = false;
        loop {
            let cdn = self.cdn.read().await.clone();
            if let Some(cdn) = cdn {
                match self.fetch_cdn(cdn, part, refreshed).await? {
                    CdnOutcome::Done(bytes) => return Ok(bytes),
                    CdnOutcome::SessionCleared => continue,
                }
            }
            let location = self
                .location
                .read()
                .await
                .clone()
                .ok_or_else(|| FetchError::Fatal("no location".into()))?;
            let dc = self.dc_id.read().await.unwrap_or(2);
            let request = tl::functions::upload::GetFile {
                precise: true,
                cdn_supported: true,
                location,
                offset: part.offset as i64,
                limit: part.limit as i32,
            };
            match self.client.invoke_in_dc(dc, &request).await {
                Ok(tl::enums::upload::File::File(f)) => return Ok(f.bytes),
                Ok(tl::enums::upload::File::CdnRedirect(r)) => {
                    let key: [u8; 32] = r
                        .encryption_key
                        .try_into()
                        .map_err(|_| FetchError::Fatal("bad cdn key".into()))?;
                    let iv: [u8; 16] = r
                        .encryption_iv
                        .try_into()
                        .map_err(|_| FetchError::Fatal("bad cdn iv".into()))?;
                    let hashes = r
                        .file_hashes
                        .into_iter()
                        .map(|h| match h {
                            tl::enums::FileHash::Hash(h) => h,
                        })
                        .collect();
                    *self.master_dc.write().await = Some(dc);
                    *self.cdn.write().await = Some(CdnSession {
                        dc_id: r.dc_id,
                        file_token: r.file_token,
                        key,
                        iv,
                        hashes,
                    });
                }
                Err(e) => match self.handle_rpc(&e, false, refreshed).await {
                    Ok(()) => {}
                    Err(FetchError::AuthKeyUnregistered) if !auth_retried => {
                        auth_retried = true;
                        continue;
                    }
                    Err(error) => return Err(error),
                },
            }
        }
    }
}

fn merge_hashes(hashes: &mut Vec<tl::types::FileHash>, incoming: Vec<tl::enums::FileHash>) {
    for h in incoming {
        let tl::enums::FileHash::Hash(h) = h;
        if !hashes
            .iter()
            .any(|x| x.offset == h.offset && x.limit == h.limit)
        {
            hashes.push(h);
        }
    }
}

#[async_trait]
impl crate::download::MetadataProbe for TelegramSource {
    async fn probe(&self) -> Result<crate::download::MediaMetadata, DownloadError> {
        self.ensure().await.map_err(DownloadError::Source)?;
        Ok(crate::download::MediaMetadata {
            unique_id: self.meta_unique_id(),
            size: self.size,
            file_name: self.file_name.clone(),
            dc_id: *self.dc_id.read().await,
        })
    }
}

#[async_trait]
impl ChunkSource for TelegramSource {
    async fn fetch(&self, range: ChunkRange) -> Result<Bytes, FetchError> {
        self.ensure().await?;
        let planner = ChunkPlanner::new(range.length.max(MIN_REQUEST), self.request_size);
        let mut bytes = Vec::with_capacity(range.length as usize);
        let mut refreshed = false;
        for part in planner.request_parts(0, range) {
            let mut part_bytes = self.fetch_part(part, &mut refreshed).await?;
            part_bytes.truncate(part.length as usize);
            bytes.extend_from_slice(&part_bytes);
        }
        bytes.truncate(range.length as usize);
        Ok(Bytes::from(bytes))
    }
}
