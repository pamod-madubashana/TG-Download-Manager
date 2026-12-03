#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

use gpui_kit::base::StyledExt as _;
use gpui_kit::component::button::{Button, ButtonVariants as _};
use gpui_kit::component::input::{Input, InputState};
use gpui_kit::component::scroll::ScrollableElement as _;
use gpui_kit::component::{Icon, Sizable as _, TitleBar, h_flex, v_flex};
use gpui_kit::{
    App, Bounds, Context, Entity, Render, SharedString, Window, WindowBounds, WindowControlArea,
    WindowOptions, div, prelude::*, px, rgb, size,
};
use raw_window_handle::{HasWindowHandle, RawWindowHandle};
use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::OnceLock;
use std::time::Instant;
use tgdl_core::bots::{QueuedFile, SharedClients, add_bots, chat_title, ensure_chat, listener};
use tgdl_core::download::{DownloadManager, DownloadState, ManagerOptions, verify_access};
use tgdl_core::source::ChunkSource;
use tgdl_core::source::telegram::TelegramSource;
use tgdl_core::{
    BotConfig, BotPool, Config, DownloadPlan, FileMeta, ProgressUpdate, Scheduler, SchedulerOptions,
};
use tokio::sync::mpsc::{self, UnboundedReceiver, UnboundedSender};

const CHEVRON_DOWN_SVG: &[u8] = include_bytes!("../assets/icons/chevron-down.svg");
const FOLDER_SVG: &[u8] = include_bytes!("../assets/icons/folder.svg");
const MORE_VERTICAL_SVG: &[u8] = include_bytes!("../assets/icons/more-vertical.svg");
const PAUSE_SVG: &[u8] = include_bytes!("../assets/icons/pause.svg");
const PLAY_SVG: &[u8] = include_bytes!("../assets/icons/play.svg");
const PAPER_PLANE_SVG: &[u8] = include_bytes!("../assets/icons/paper-plane.svg");
const SETTINGS_SVG: &[u8] = include_bytes!("../assets/icons/settings.svg");
const WINDOW_MINIMIZE_SVG: &[u8] = include_bytes!("../assets/icons/window-minimize.svg");
const WINDOW_MAXIMIZE_SVG: &[u8] = include_bytes!("../assets/icons/window-maximize.svg");
const WINDOW_RESTORE_SVG: &[u8] = include_bytes!("../assets/icons/window-restore.svg");
const WINDOW_CLOSE_SVG: &[u8] = include_bytes!("../assets/icons/window-close.svg");

#[link(name = "dwmapi")]
unsafe extern "system" {
    fn DwmSetWindowAttribute(
        hwnd: isize,
        dw_attribute: i32,
        pv_attribute: *const std::ffi::c_void,
        cb_attribute: u32,
    ) -> i32;
}

#[link(name = "user32")]
unsafe extern "system" {
    fn ShowWindow(hwnd: isize, n_cmd_show: i32) -> i32;
}

#[repr(C)]
#[derive(Default)]
struct WinSystemTime {
    w_year: u16,
    w_month: u16,
    w_day_of_week: u16,
    w_day: u16,
    w_hour: u16,
    w_minute: u16,
    w_second: u16,
    w_milliseconds: u16,
}

#[link(name = "kernel32")]
unsafe extern "system" {
    fn GetLocalTime(lp_system_time: *mut WinSystemTime);
}

fn added_at_label() -> String {
    let mut now = WinSystemTime::default();
    unsafe { GetLocalTime(&mut now) }
    let hour = now.w_hour % 12;
    let hour = if hour == 0 { 12 } else { hour };
    let meridiem = if now.w_hour < 12 { "AM" } else { "PM" };
    format!("Today {}:{:02} {}", hour, now.w_minute, meridiem)
}

static RUNTIME: OnceLock<tokio::runtime::Handle> = OnceLock::new();

fn force_dark_caption(window: &Window) {
    #[cfg(target_os = "windows")]
    {
        if let Ok(handle) = HasWindowHandle::window_handle(window)
            && let RawWindowHandle::Win32(win32) = handle.as_raw()
        {
            let hwnd = win32.hwnd.get();
            let enabled: i32 = 1;
            let caption_color: u32 = 0x001b1310;
            let text_color: u32 = 0x00ffffff;
            unsafe {
                let _ = DwmSetWindowAttribute(
                    hwnd,
                    20,
                    &enabled as *const i32 as *const std::ffi::c_void,
                    std::mem::size_of::<i32>() as u32,
                );
                let _ = DwmSetWindowAttribute(
                    hwnd,
                    35,
                    &caption_color as *const u32 as *const std::ffi::c_void,
                    std::mem::size_of::<u32>() as u32,
                );
                let _ = DwmSetWindowAttribute(
                    hwnd,
                    36,
                    &text_color as *const u32 as *const std::ffi::c_void,
                    std::mem::size_of::<u32>() as u32,
                );
            }
        }
    }
    #[cfg(not(target_os = "windows"))]
    let _ = window;
}

fn runtime() -> tokio::runtime::Handle {
    RUNTIME
        .get_or_init(|| {
            let rt = tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()
                .expect("tokio runtime");
            let handle = rt.handle().clone();
            Box::leak(Box::new(rt));
            handle
        })
        .clone()
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Status {
    Queued,
    Resolving,
    Downloading,
    Paused,
    Completed,
    Failed,
}

struct DownloadRow {
    id: usize,
    name: SharedString,
    #[allow(dead_code)]
    url: SharedString,
    size: u64,
    downloaded: u64,
    speed: f64,
    status: Status,
    per_source: Vec<u64>,
    last_bytes: u64,
    last_at: Instant,
    speed_samples: VecDeque<(Instant, u64)>,
    added_at: SharedString,
    completed_at: Option<SharedString>,
    path: SharedString,
    paused: bool,
    pause_tx: Option<tokio::sync::watch::Sender<bool>>,
}

impl DownloadRow {
    fn new(id: usize, url: String, name: Option<String>) -> Self {
        let name = name.unwrap_or_else(|| {
            url.rsplit('/')
                .find(|s| !s.is_empty())
                .unwrap_or("download")
                .to_string()
        });
        let now = Instant::now();
        Self {
            id,
            name: name.into(),
            url: url.into(),
            size: 0,
            downloaded: 0,
            speed: 0.0,
            status: Status::Queued,
            per_source: Vec::new(),
            last_bytes: 0,
            last_at: now,
            speed_samples: std::collections::VecDeque::from([(now, 0u64)]),
            added_at: added_at_label().into(),
            completed_at: None,
            path: "".into(),
            paused: false,
            pause_tx: None,
        }
    }
}

enum UiEvent {
    Progress(usize, ProgressUpdate),
    Meta(usize, u64, Vec<String>),
    Done(usize, String),
    Failed(usize, String),
    Queued(QueuedFile),
    ChatReady(i64, i64),
    ChatTitle(String),
    BotUsernames(Vec<String>),
    BotsReady(SharedClients),
    Notice(String),
    PauseTx(usize, tokio::sync::watch::Sender<bool>),
}

struct AppView {
    output_input: Entity<InputState>,
    search_input: Entity<InputState>,
    api_id_input: Entity<InputState>,
    api_hash_input: Entity<InputState>,
    chunk_input: Entity<InputState>,
    request_input: Entity<InputState>,
    slots_input: Entity<InputState>,
    global_input: Entity<InputState>,
    attempts_input: Entity<InputState>,
    chat_id_input: Entity<InputState>,
    bot_token_inputs: Vec<Entity<InputState>>,
    downloads: Vec<DownloadRow>,
    show_settings: bool,
    listener_started: bool,
    status: SharedString,
    bot_usernames: Vec<String>,
    shared_clients: Option<SharedClients>,
    config: Arc<Config>,
    next_id: usize,
    event_tx: UnboundedSender<UiEvent>,
}

impl AppView {
    fn new(window: &mut Window, cx: &mut App) -> (Self, UnboundedReceiver<UiEvent>) {
        let (config, initial_status) = match Config::load() {
            Ok(config) => {
                let status = if config.telegram.api_id == 0 {
                    "Open Settings to configure"
                } else {
                    "Ready"
                };
                (config, status.to_string())
            }
            Err(e) => (Config::default(), format!("Config error: {e}")),
        };
        let config = Arc::new(config);
        let output_input = cx.new(|cx| {
            InputState::new(window, cx)
                .placeholder("downloads")
                .default_value(config.download.output_dir.clone())
        });
        let search_input = cx.new(|cx| InputState::new(window, cx).placeholder("Search"));
        let api_id_input = cx.new(|cx| {
            InputState::new(window, cx)
                .placeholder("API ID")
                .default_value(config.telegram.api_id.to_string())
        });
        let api_hash_input = cx.new(|cx| {
            InputState::new(window, cx)
                .placeholder("API hash")
                .default_value(config.telegram.api_hash.clone())
        });
        let chunk_input = cx.new(|cx| {
            InputState::new(window, cx)
                .placeholder("512")
                .default_value(config.download.chunk_size_kib.to_string())
        });
        let request_input = cx.new(|cx| {
            InputState::new(window, cx)
                .placeholder("1024")
                .default_value(config.download.request_size_kib.to_string())
        });
        let slots_input = cx.new(|cx| {
            InputState::new(window, cx)
                .placeholder("2")
                .default_value(config.download.slots_per_bot.to_string())
        });
        let global_input = cx.new(|cx| {
            InputState::new(window, cx)
                .placeholder("12")
                .default_value(config.download.max_global_concurrency.to_string())
        });
        let attempts_input = cx.new(|cx| {
            InputState::new(window, cx)
                .placeholder("6")
                .default_value(config.download.max_attempts_per_chunk.to_string())
        });
        let chat_id_input = cx.new(|cx| {
            InputState::new(window, cx)
                .placeholder("Chat ID")
                .default_value(
                    config
                        .chat
                        .chat_id
                        .map(|id| id.to_string())
                        .unwrap_or_default(),
                )
        });
        let bot_token_inputs = config
            .bots
            .iter()
            .map(|bot| {
                cx.new(|cx| {
                    InputState::new(window, cx)
                        .placeholder("Bot token")
                        .default_value(bot.token.clone())
                })
            })
            .collect();
        let (event_tx, rx) = mpsc::unbounded_channel::<UiEvent>();
        let mut view = Self {
            output_input,
            search_input,
            api_id_input,
            api_hash_input,
            chunk_input,
            request_input,
            slots_input,
            global_input,
            attempts_input,
            chat_id_input,
            bot_token_inputs,
            downloads: Vec::new(),
            show_settings: false,
            listener_started: false,
            status: initial_status.into(),
            bot_usernames: Vec::new(),
            shared_clients: None,
            config,
            next_id: 1,
            event_tx,
        };
        view.spawn_listener();
        (view, rx)
    }

    fn apply_progress(cx: &mut App, id: usize, update: ProgressUpdate) {
        AppViews::update(cx, |view, cx| {
            if let Some(row) = view.downloads.iter_mut().find(|r| r.id == id) {
                let now = Instant::now();
                row.speed_samples.push_back((now, update.downloaded));
                while row.speed_samples.front().is_some_and(|(t, _)| {
                    now.duration_since(*t) > std::time::Duration::from_secs(6)
                }) {
                    row.speed_samples.pop_front();
                }
                if update.downloaded > row.last_bytes {
                    row.last_bytes = update.downloaded;
                    row.last_at = now;
                }
                row.downloaded = update.downloaded;
                row.size = update.total;
                row.per_source = update.per_source;
                if !row.paused {
                    row.status = Status::Downloading;
                }
            }
            cx.notify();
        });
    }

    fn apply_meta(cx: &mut App, id: usize, size: u64, bots: Vec<String>) {
        AppViews::update(cx, |view, cx| {
            if let Some(row) = view.downloads.iter_mut().find(|r| r.id == id) {
                row.size = size;
                row.per_source = vec![0; bots.len()];
                if matches!(row.status, Status::Queued | Status::Resolving) {
                    row.status = Status::Downloading;
                    row.last_at = Instant::now();
                    row.speed_samples.clear();
                    row.speed_samples.push_back((row.last_at, row.downloaded));
                }
            }
            cx.notify();
        });
    }

    fn apply_done(cx: &mut App, id: usize, path: String) {
        AppViews::update(cx, |view, cx| {
            if let Some(row) = view.downloads.iter_mut().find(|r| r.id == id) {
                row.status = Status::Completed;
                row.downloaded = row.size;
                row.speed = 0.0;
                row.path = path.into();
                row.completed_at = Some(added_at_label().into());
            }
            view.status = "Download complete".into();
            cx.notify();
        });
    }

    fn apply_failed(cx: &mut App, id: usize, err: String) {
        AppViews::update(cx, |view, cx| {
            if let Some(row) = view.downloads.iter_mut().find(|r| r.id == id) {
                row.status = Status::Failed;
                row.speed = 0.0;
            }
            view.status = err.into();
            cx.notify();
        });
    }

    fn apply_queued(cx: &mut App, file: QueuedFile) {
        AppViews::update(cx, |view, cx| {
            let out = view.config.download.output_dir.clone();
            let id = view.enqueue(file.link.clone(), Some(file.name.clone()));
            view.status = format!("Queued {}", file.name).into();
            view.launch_download(id, file.link, out, cx);
            cx.notify();
        });
    }

    fn apply_chat_ready(cx: &mut App, id: i64, access_hash: i64) {
        AppViews::update(cx, |view, cx| {
            let mut config = (*view.config).clone();
            config.chat.chat_id = Some(id);
            config.chat.access_hash = Some(access_hash);
            if let Err(e) = config.save() {
                view.status = format!("Chat created but save failed: {e}").into();
            } else {
                view.config = Arc::new(config);
                view.status = format!("Chat ready: {id}").into();
            }
            view.spawn_listener();
            cx.notify();
        });
    }

    fn apply_chat_title(cx: &mut App, title: String) {
        AppViews::update(cx, |view, cx| {
            let mut config = (*view.config).clone();
            config.chat.title = Some(title);
            if let Err(e) = config.save() {
                view.status = format!("Chat title save failed: {e}").into();
            } else {
                view.config = Arc::new(config);
            }
            cx.notify();
        });
    }

    fn apply_bot_usernames(cx: &mut App, usernames: Vec<String>) {
        AppViews::update(cx, |view, cx| {
            view.bot_usernames = usernames;
            cx.notify();
        });
    }

    fn apply_bots_ready(cx: &mut App, clients: SharedClients) {
        tracing::info!(bots = clients.len(), "ui: shared clients ready");
        AppViews::update(cx, |view, cx| {
            view.shared_clients = Some(clients);
            cx.notify();
        });
    }

    fn apply_notice(cx: &mut App, message: String) {
        AppViews::update(cx, |view, cx| {
            view.status = message.into();
            cx.notify();
        });
    }

    fn apply_pause_tx(cx: &mut App, id: usize, pause_tx: tokio::sync::watch::Sender<bool>) {
        AppViews::update(cx, |view, _cx| {
            if let Some(row) = view.downloads.iter_mut().find(|r| r.id == id) {
                row.pause_tx = Some(pause_tx);
            }
        });
    }

    fn toggle_pause(&mut self, id: usize, cx: &mut Context<Self>) {
        if let Some(row) = self.downloads.iter_mut().find(|r| r.id == id) {
            if row.status == Status::Completed || row.status == Status::Failed {
                return;
            }
            row.paused = !row.paused;
            if let Some(tx) = &row.pause_tx {
                let _ = tx.send(row.paused);
            }
            row.status = if row.paused {
                Status::Paused
            } else {
                Status::Downloading
            };
            if row.paused {
                row.speed = 0.0;
            } else {
                let now = Instant::now();
                row.last_at = now;
                row.speed_samples.clear();
                row.speed_samples.push_back((now, row.downloaded));
            }
            self.status = if row.paused {
                "Download paused".into()
            } else {
                "Download resumed".into()
            };
        }
        cx.notify();
    }

    fn tick_speeds(cx: &mut App) {
        AppViews::update(cx, |view, cx| {
            let now = Instant::now();
            let mut changed = false;
            for row in &mut view.downloads {
                if row.status != Status::Downloading || row.paused {
                    continue;
                }
                let idle = now.duration_since(row.last_at).as_secs_f64();
                let inst = match (
                    row.speed_samples.front().copied(),
                    row.speed_samples.back().copied(),
                ) {
                    (Some((t0, b0)), Some((t1, b1))) if t1 > t0 && b1 >= b0 => {
                        (b1 - b0) as f64 / t1.duration_since(t0).as_secs_f64()
                    }
                    _ => 0.0,
                };
                let target = if idle >= 3.0 { 0.0 } else { inst };
                let new_speed = if row.speed <= 0.0 {
                    target
                } else {
                    row.speed * 0.82 + target * 0.18
                };
                let new_speed = if new_speed < 512.0 && target < 512.0 {
                    0.0
                } else {
                    new_speed
                };
                if (new_speed - row.speed).abs() > 256.0 || (new_speed == 0.0 && row.speed > 0.0) {
                    row.speed = new_speed;
                    changed = true;
                }
            }
            if changed {
                cx.notify();
            }
        });
    }

    fn enqueue(&mut self, link: String, name: Option<String>) -> usize {
        let id = self.next_id;
        self.next_id += 1;
        self.downloads.push(DownloadRow::new(id, link, name));
        id
    }

    fn launch_download(&mut self, id: usize, link: String, out: String, cx: &mut Context<Self>) {
        if link.trim().is_empty() {
            self.status = "Queued message has no link".into();
            cx.notify();
            return;
        }
        let Some(shared) = self.shared_clients.clone() else {
            self.status = "Bots not ready yet".into();
            if let Some(row) = self.downloads.iter_mut().find(|r| r.id == id) {
                row.status = Status::Failed;
            }
            cx.notify();
            return;
        };
        if let Some(row) = self.downloads.iter_mut().find(|r| r.id == id) {
            row.status = Status::Resolving;
        }
        self.status = "Resolving file...".into();
        let cfg = (*self.config).clone();
        let tx = self.event_tx.clone();
        runtime().spawn(async move {
            match run_download(cfg, shared, link, out, id, tx.clone()).await {
                Ok(path) => {
                    let _ = tx.send(UiEvent::Done(id, path));
                }
                Err(e) => {
                    let _ = tx.send(UiEvent::Failed(id, e));
                }
            }
        });
        cx.notify();
    }

    fn add_bot(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.bot_token_inputs
            .push(cx.new(|cx| InputState::new(window, cx).placeholder("Bot token")));
        cx.notify();
    }

    fn remove_bot(&mut self, index: usize, cx: &mut Context<Self>) {
        if index < self.bot_token_inputs.len() {
            self.bot_token_inputs.remove(index);
        }
        cx.notify();
    }

    fn spawn_listener(&mut self) {
        if self.listener_started {
            return;
        }
        let Some(chat_id) = self.config.chat.chat_id else {
            return;
        };
        if !self.config.chat.listen {
            return;
        }
        self.listener_started = true;
        let cfg = (*self.config).clone();
        let tx = self.event_tx.clone();
        runtime().spawn(async move {
            let mut pool = match BotPool::from_config(&cfg).await {
                Ok(pool) => pool,
                Err(e) => {
                    tracing::error!(error = %e, "ui: listener sign-in failed");
                    let _ = tx.send(UiEvent::Notice(format!("listener sign-in: {e}")));
                    return;
                }
            };
            let clients: Vec<_> = pool.bots.iter().map(|bot| bot.client.clone()).collect();
            let labels: Vec<String> = pool
                .bots
                .iter()
                .map(|bot| format!("{} (@{})", bot.name, bot.username))
                .collect();
            let usernames: Vec<_> = pool
                .bots
                .iter()
                .map(|bot| bot.username.clone())
                .filter(|name| !name.is_empty())
                .collect();
            for bot in &pool.bots {
                tracing::info!(name = %bot.name, username = %bot.username, "ui: bot signed in");
            }
            tracing::info!(chat_id, bots = clients.len(), usernames = ?usernames, "ui: listener bots ready");
            let _ = tx.send(UiEvent::BotUsernames(usernames.clone()));
            if clients.is_empty() {
                tracing::error!("ui: no bots configured for listener");
                let _ = tx.send(UiEvent::Notice("no bots configured".into()));
                return;
            }
            let updates: Vec<_> = (0..pool.bots.len())
                .filter_map(|index| pool.take_updates(index))
                .collect();
            if updates.len() != clients.len() {
                tracing::error!(peers = clients.len(), streams = updates.len(), "ui: listener update streams unavailable");
                let _ = tx.send(UiEvent::Notice("listener updates unavailable".into()));
                return;
            }
            let shared = SharedClients::from_pool(Arc::new(pool));
            let _ = tx.send(UiEvent::BotsReady(shared));
            match chat_title(&clients[0], chat_id).await {
                Ok(title) => {
                    tracing::info!(title = %title, "ui: chat title resolved");
                    let _ = tx.send(UiEvent::ChatTitle(title));
                }
                Err(e) => tracing::warn!(error = %e, "ui: chat title lookup failed"),
            }
            let (file_tx, mut file_rx) = mpsc::unbounded_channel::<QueuedFile>();
            let forward = tx.clone();
            tokio::spawn(async move {
                while let Some(file) = file_rx.recv().await {
                    tracing::info!(name = %file.name, link = %file.link, "ui: listener file forwarded");
                    if forward.send(UiEvent::Queued(file)).is_err() {
                        tracing::error!("ui: listener event channel closed");
                        break;
                    }
                }
            });
            if let Err(e) = listener::listen(clients, updates, labels, chat_id, file_tx).await {
                tracing::error!(error = %e, "ui: listener exited");
                let _ = tx.send(UiEvent::Notice(format!("listener: {e}")));
            }
            tracing::info!("ui: listener task ended");
        });
    }

    fn save_settings(&mut self, cx: &mut Context<Self>) {
        let mut config = (*self.config).clone();
        config.telegram.api_id = self.api_id_input.read(cx).value().parse().unwrap_or(0);
        config.telegram.api_hash = self.api_hash_input.read(cx).value().to_string();
        config.download.output_dir = self.output_input.read(cx).value().to_string();
        config.download.chunk_size_kib = self.chunk_input.read(cx).value().parse().unwrap_or(8192);
        config.download.request_size_kib =
            self.request_input.read(cx).value().parse().unwrap_or(1024);
        config.download.slots_per_bot = self.slots_input.read(cx).value().parse().unwrap_or(2);
        config.download.max_global_concurrency =
            self.global_input.read(cx).value().parse().unwrap_or(12);
        config.download.max_attempts_per_chunk =
            self.attempts_input.read(cx).value().parse().unwrap_or(6);
        let chat_id_text = self.chat_id_input.read(cx).value().to_string();
        config.chat.chat_id = chat_id_text.trim().parse().ok();
        config.bots = self
            .bot_token_inputs
            .iter()
            .enumerate()
            .map(|(i, input)| BotConfig {
                name: format!("bot{}", i + 1),
                token: input.read(cx).value().to_string(),
            })
            .collect();
        match config.save() {
            Ok(()) => {
                self.config = Arc::new(config);
                self.show_settings = false;
                self.status = "Settings saved to config.tgdm".into();
                self.spawn_listener();
            }
            Err(e) => self.status = format!("Could not save settings: {e}").into(),
        }
        cx.notify();
    }

    fn setup_chat(&mut self, cx: &mut Context<Self>) {
        self.save_settings(cx);
        let config = (*self.config).clone();
        let tx = self.event_tx.clone();
        self.status = "Linking chat and adding bots...".into();
        runtime().spawn(async move {
            let pool = match BotPool::from_config(&config).await {
                Ok(pool) => pool,
                Err(e) => {
                    let _ = tx.send(UiEvent::Notice(format!("setup: {e}")));
                    return;
                }
            };
            let Some(client) = pool.first().map(|bot| bot.client.clone()) else {
                let _ = tx.send(UiEvent::Notice("no bots configured".into()));
                return;
            };
            match ensure_chat(&client, &config).await {
                Ok(chat) => {
                    let usernames = pool
                        .bots
                        .iter()
                        .map(|bot| bot.username.clone())
                        .collect::<Vec<_>>();
                    if let Err(e) = add_bots(&client, chat, &usernames).await {
                        let _ = tx.send(UiEvent::Notice(format!("add bots: {e}")));
                        return;
                    }
                    let _ = tx.send(UiEvent::ChatReady(chat.id, chat.access_hash));
                }
                Err(e) => {
                    let _ = tx.send(UiEvent::Notice(format!("create chat: {e}")));
                }
            }
            drop(pool);
        });
        cx.notify();
    }
}

struct AppViews(Entity<AppView>);

impl gpui_kit::Global for AppViews {}

impl AppViews {
    fn update(cx: &mut App, f: impl FnOnce(&mut AppView, &mut Context<AppView>)) {
        let entity = cx.global::<AppViews>().0.clone();
        entity.update(cx, f);
    }
}

async fn run_download(
    config: Config,
    shared: SharedClients,
    link: String,
    out: String,
    id: usize,
    tx: UnboundedSender<UiEvent>,
) -> Result<String, String> {
    let mut manager = DownloadManager::new(ManagerOptions {
        retry_base: std::time::Duration::from_millis(50),
        max_attempts: config.download.max_attempts_per_chunk.max(1),
        slots_per_bot: config.download.slots_per_bot.max(1),
        max_global_concurrency: config.download.max_global_concurrency.max(1),
        ..ManagerOptions::default()
    });
    manager
        .transition(DownloadState::Probing)
        .map_err(|e| e.to_string())?;
    let mut sources: Vec<Arc<dyn ChunkSource>> = Vec::new();
    let mut meta: Option<FileMeta> = None;
    let mut filename = String::from("download.bin");
    for (name, client) in shared.bots() {
        let source = TelegramSource::resolve_with_request_size(
            client.clone(),
            &link,
            config.chat.access_hash,
            config.request_size_bytes(),
        )
        .await
        .map_err(|e| format!("resolve({name}): {e}"))?;
        if meta.is_none() {
            filename = source.file_name.clone();
            meta = Some(FileMeta {
                unique_id: source.meta_unique_id(),
                size: source.size,
                chunk_size: config.chunk_size_bytes(),
            });
        }
        sources.push(Arc::new(source));
    }
    let meta = meta.ok_or("no sources")?;
    for source in &sources {
        verify_access(source.as_ref(), meta.size)
            .await
            .map_err(|e| format!("access: {e}"))?;
    }
    manager
        .transition(DownloadState::Planning)
        .map_err(|e| e.to_string())?;
    let _ = tx.send(UiEvent::Meta(
        id,
        meta.size,
        (0..sources.len())
            .map(|i| format!("bot {}", i + 1))
            .collect(),
    ));

    let (ptx, mut prx) = mpsc::unbounded_channel::<ProgressUpdate>();
    let forward = tx.clone();
    tokio::spawn(async move {
        while let Some(update) = prx.recv().await {
            let _ = forward.send(UiEvent::Progress(id, update));
        }
    });
    let (pause_tx, pause_rx) = tokio::sync::watch::channel(false);
    let _ = tx.send(UiEvent::PauseTx(id, pause_tx));

    let out_dir = if out.is_empty() {
        config.download.output_dir.clone()
    } else {
        out
    };
    tokio::fs::create_dir_all(&out_dir)
        .await
        .map_err(|e| e.to_string())?;
    let part = std::path::Path::new(&out_dir).join(format!("{filename}.part"));
    let final_path = std::path::Path::new(&out_dir).join(&filename);
    let plan = DownloadPlan::new(meta.clone());
    let options = SchedulerOptions {
        slots_per_bot: config.download.slots_per_bot.max(1),
        max_attempts: config.download.max_attempts_per_chunk.max(1),
        max_global_concurrency: config.download.max_global_concurrency.max(1),
        progress_tx: Some(ptx),
        recovery_path: Some(part.with_extension("state")),
        pause: Some(pause_rx),
        ..Default::default()
    };
    manager
        .transition(DownloadState::Downloading)
        .map_err(|e| e.to_string())?;
    let stats = Scheduler::run(sources, &plan, &part, None, options)
        .await
        .map_err(|e| format!("download: {e}"))?;
    manager.stats = Some(stats);
    manager
        .finish(&part, &final_path, meta.size)
        .await
        .map_err(|e| format!("verify: {e}"))?;
    Ok(final_path.to_string_lossy().to_string())
}

impl Render for AppView {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let bg = rgb(0x0b0d14);
        let surface = rgb(0x11141c);
        let card = rgb(0x161a24);
        let raised = rgb(0x1a1e28);
        let border = rgb(0x232836);
        let muted = rgb(0x8b93a6);
        let text = rgb(0xeef0f5);
        let secondary = rgb(0xa3a9b8);
        let accent = rgb(0x5aa9e6);
        let chat_linked = self.config.chat.chat_id.is_some();
        let bot_count = self.bot_token_inputs.len();
        let chat_title = self
            .config
            .chat
            .title
            .clone()
            .unwrap_or_else(|| "Chat".to_string());
        let bot_names = if self.bot_usernames.is_empty() {
            format!("{bot_count} bot(s) in chat")
        } else {
            self.bot_usernames
                .iter()
                .map(|name| format!("@{name}"))
                .collect::<Vec<_>>()
                .join(", ")
        };
        let chat_meta = match self.config.chat.chat_id {
            Some(_) => format!("{chat_title} - {bot_names}"),
            None => format!("No chat linked - {bot_names}"),
        };

        div()
            .flex()
            .flex_col()
            .size_full()
            .bg(bg)
            .text_color(text)
            .child(
                h_flex()
                    .h(px(32.))
                    .flex_shrink_0()
                    .bg(rgb(0x10131b))
                    .px_3()
                    .gap_2()
                    .child(
                        div()
                            .flex()
                            .flex_1()
                            .items_center()
                            .gap_2()
                            .window_control_area(WindowControlArea::Drag)
                            .child(
                                div()
                                    .size(px(20.))
                                    .rounded(px(6.))
                                    .bg(rgb(0x1b2b3d))
                                    .flex()
                                    .items_center()
                                    .justify_center()
                                    .text_color(accent)
                                    .child(Icon::default().data(PAPER_PLANE_SVG).size(px(12.))),
                            )
                            .child(
                                div()
                                    .text_xs()
                                    .text_color(text)
                                    .child("TG Download Manager"),
                            ),
                    )
                    .child(
                        Button::new("settings-gear")
                            .icon(Icon::default().data(SETTINGS_SVG).size(px(14.)))
                            .ghost()
                            .xsmall()
                            .text_color(text)
                            .accessibility_label("Settings")
                            .on_click(cx.listener(|this, _, _window, cx| {
                                this.show_settings = true;
                                cx.notify();
                            })),
                    )
                    .child(
                        Button::new("window-minimize")
                            .icon(Icon::default().data(WINDOW_MINIMIZE_SVG).size(px(14.)))
                            .ghost()
                            .xsmall()
                            .text_color(text)
                            .accessibility_label("Minimize")
                            .on_click(cx.listener(|_, _, window, cx| {
                                window.minimize_window();
                                cx.notify();
                            })),
                    )
                    .child(
                        Button::new("window-zoom")
                            .icon(
                                Icon::default()
                                    .data(if window.is_maximized() {
                                        WINDOW_RESTORE_SVG
                                    } else {
                                        WINDOW_MAXIMIZE_SVG
                                    })
                                    .size(px(14.)),
                            )
                            .ghost()
                            .xsmall()
                            .text_color(text)
                            .accessibility_label(if window.is_maximized() {
                                "Restore"
                            } else {
                                "Maximize"
                            })
                            .on_click(cx.listener(|_, _, window, cx| {
                                window.zoom_window();
                                cx.notify();
                            })),
                    )
                    .child(
                        Button::new("window-close")
                            .icon(Icon::default().data(WINDOW_CLOSE_SVG).size(px(14.)))
                            .ghost()
                            .xsmall()
                            .text_color(text)
                            .accessibility_label("Close")
                            .on_click(cx.listener(|this, _, window, _cx| {
                                let clients = this.shared_clients.clone();
                                if let Ok(handle) = HasWindowHandle::window_handle(window)
                                    && let RawWindowHandle::Win32(win32) = handle.as_raw()
                                {
                                    unsafe {
                                        let _ = ShowWindow(win32.hwnd.get(), 0);
                                    }
                                } else {
                                    window.remove_window();
                                }
                                std::thread::spawn(move || {
                                    if let Some(shared) = clients {
                                        for (name, client) in shared.bots() {
                                            tracing::info!(bot = %name, "ui: disconnecting bot");
                                            client.disconnect();
                                        }
                                    }
                                    std::thread::sleep(std::time::Duration::from_millis(1500));
                                    std::process::exit(0);
                                });
                            })),
                    ),
            )
            .child(
                h_flex()
                    .h(px(48.))
                    .flex_shrink_0()
                    .px_4()
                    .gap_2()
                    .bg(surface)
                    .border_b_1()
                    .border_color(border)
                    .child(
                        div()
                            .id("select")
                            .h(px(32.))
                            .px_2()
                            .flex()
                            .items_center()
                            .gap_1()
                            .rounded(px(8.))
                            .bg(raised)
                            .border_1()
                            .border_color(border)
                            .text_sm()
                            .text_color(secondary)
                            .child(Icon::default().data(CHEVRON_DOWN_SVG).xsmall())
                            .on_click(cx.listener(|_this, _, _window, cx| cx.notify())),
                    )
                    .child(
                        div()
                            .id("newest")
                            .h(px(32.))
                            .px_3()
                            .flex()
                            .items_center()
                            .gap_1()
                            .rounded(px(8.))
                            .bg(raised)
                            .border_1()
                            .border_color(border)
                            .text_sm()
                            .text_color(secondary)
                            .child("Newest")
                            .child(Icon::default().data(CHEVRON_DOWN_SVG).xsmall())
                            .on_click(cx.listener(|_this, _, _window, cx| cx.notify())),
                    )
                    .child(
                        div()
                            .id("allmedia")
                            .h(px(32.))
                            .px_3()
                            .flex()
                            .items_center()
                            .gap_1()
                            .rounded(px(8.))
                            .bg(raised)
                            .border_1()
                            .border_color(border)
                            .text_sm()
                            .text_color(secondary)
                            .child("All media")
                            .child(Icon::default().data(CHEVRON_DOWN_SVG).xsmall())
                            .on_click(cx.listener(|_this, _, _window, cx| cx.notify())),
                    )
                    .child(div().flex_1())
                    .child(
                        div()
                            .w(px(232.))
                            .h(px(32.))
                            .px_3()
                            .flex()
                            .items_center()
                            .rounded(px(8.))
                            .bg(raised)
                            .border_1()
                            .border_color(border)
                            .child(Input::new(&self.search_input).appearance(false).text_sm()),
                    ),
            )
            .child(
                div()
                    .flex_1()
                    .min_h_0()
                    .px_4()
                    .pb_4()
                    .pt_3()
                    .flex()
                    .flex_col()
                    .gap_3()
                    .child(
                        div()
                            .h(px(64.))
                            .flex_shrink_0()
                            .px_4()
                            .gap_3()
                            .rounded(px(12.))
                            .border_1()
                            .border_color(border)
                            .bg(card)
                            .flex()
                            .items_center()
                            .child(
                                div()
                                    .w(px(8.))
                                    .h(px(8.))
                                    .rounded(px(4.))
                                    .bg(if chat_linked { accent } else { muted }),
                            )
                            .child(
                                v_flex()
                                    .gap_1()
                                    .child(
                                        div()
                                            .text_sm()
                                            .text_color(text)
                                            .child(chat_title.clone()),
                                    )
                                    .child(
                                        div().text_xs().text_color(muted).child(chat_meta.clone()),
                                    ),
                            )
                            .child(div().flex_1())
                            .child(
                                div()
                                    .text_xs()
                                    .text_color(muted)
                                    .child(self.status.clone()),
                            ),
                    )
                    .child(
                        div()
                            .flex_1()
                            .min_h_0()
                            .flex()
                            .flex_col()
                            .rounded(px(16.))
                            .border_1()
                            .border_color(border)
                            .bg(surface)
                            .child(
                                div()
                                    .h(px(64.))
                                    .flex_shrink_0()
                                    .px_4()
                                    .flex()
                                    .flex_col()
                                    .justify_center()
                                    .gap_1()
                                    .border_b_1()
                                    .border_color(border)
                                    .child(
                                        div()
                                            .text_sm()
                                            .font_medium()
                                            .text_color(text)
                                            .child("Media queue"),
                                    )
                                    .child(
                                        div()
                                            .text_xs()
                                            .text_color(muted)
                                            .child("Posts in your linked chat appear here"),
                                    ),
                            )
                            .child(
                                div()
                                    .flex_1()
                                    .min_h_0()
                                    .flex()
                                    .flex_col()
                                    .overflow_y_scrollbar()
                                    .when(self.downloads.is_empty(), |this| {
                                        this.items_center().justify_center().child(
                                            v_flex()
                                                .w(px(424.))
                                                .p_8()
                                                .gap_3()
                                                .rounded(px(16.))
                                                .border_1()
                                                .border_color(border)
                                                .bg(card)
                                                .items_center()
                                                .child(
                                                    div()
                                                        .size(px(48.))
                                                        .rounded(px(14.))
                                                        .bg(rgb(0x1b2b3d))
                                                        .flex()
                                                        .items_center()
                                                        .justify_center()
                                                        .text_color(accent)
                                                        .child(
                                                            Icon::default()
                                                                .data(PAPER_PLANE_SVG)
                                                                .size(px(24.)),
                                                        ),
                                                )
                                                .child(
                                                    div()
                                                        .text_lg()
                                                        .font_medium()
                                                        .text_color(text)
                                                        .child("Waiting for media"),
                                                )
                                                .child(
                                                    div()
                                                        .text_sm()
                                                        .text_color(secondary)
                                                        .child(
                                                            "Send a photo, video, or file to the linked chat. Every bot in the chat can add it to this queue.",
                                                        ),
                                                )
                                        )
                                    })
                                    .when(!self.downloads.is_empty(), |this| {
                                        this.children(
                                            self.downloads.iter().map(|row| self.render_row(row, cx)),
                                        )
                                    }),
                            ),
                    ),
            )
            .when(self.show_settings, |this| {
                this.child(self.render_settings(window, cx))
            })
    }
}
impl AppView {
    fn render_row(&self, row: &DownloadRow, cx: &Context<Self>) -> impl IntoElement {
        let row_id = row.id;
        let status_color = match row.status {
            Status::Completed => rgb(0x4a9fe0),
            Status::Failed => rgb(0xe5484d),
            Status::Paused => rgb(0xf0b429),
            Status::Downloading => rgb(0x5aa9e6),
            Status::Queued | Status::Resolving => rgb(0x8b93a6),
        };
        let size_text = if row.size > 0 {
            format!(
                "{}/{}",
                format_size(row.downloaded.min(row.size)),
                format_size(row.size)
            )
        } else {
            format_size(row.downloaded)
        };
        let speed_text = if row.status == Status::Downloading {
            format_speed(row.speed)
        } else {
            "0 B/s".to_string()
        };
        let toggle_icon = if row.paused { PLAY_SVG } else { PAUSE_SVG };
        let can_toggle = matches!(row.status, Status::Downloading | Status::Paused);
        let progress_pct = if row.size > 0 {
            ((row.downloaded.min(row.size) as f64 / row.size as f64) * 100.0).clamp(0.0, 100.0)
        } else {
            0.0
        };
        let progress_label = format!("{}%", progress_pct.round() as u64);
        let eta_text =
            if row.status == Status::Downloading && row.speed > 1.0 && row.size > row.downloaded {
                format_eta((row.size - row.downloaded) as f64 / row.speed)
            } else if row.status == Status::Paused {
                "Paused".to_string()
            } else if row.status == Status::Failed {
                "Failed".to_string()
            } else if row.status == Status::Completed {
                row.completed_at
                    .clone()
                    .unwrap_or_else(|| row.added_at.clone())
                    .to_string()
            } else {
                "--".to_string()
            };
        let status_or_progress: gpui_kit::AnyElement = if row.status == Status::Completed {
            div()
                .w(px(210.))
                .flex_shrink_0()
                .text_sm()
                .text_color(status_color)
                .child("Complete")
                .into_any_element()
        } else if row.status == Status::Failed {
            div()
                .w(px(210.))
                .flex_shrink_0()
                .text_sm()
                .text_color(status_color)
                .child("Failed")
                .into_any_element()
        } else if matches!(row.status, Status::Queued | Status::Resolving) {
            div()
                .w(px(210.))
                .flex_shrink_0()
                .text_sm()
                .text_color(rgb(0x8b93a6))
                .child(if row.status == Status::Queued {
                    "Queued"
                } else {
                    "Resolving..."
                })
                .into_any_element()
        } else {
            let bar_fill =
                (150.0 * progress_pct / 100.0).max(if progress_pct > 0.0 { 2.0 } else { 0.0 });
            h_flex()
                .w(px(210.))
                .flex_shrink_0()
                .items_center()
                .gap_2()
                .child(
                    div()
                        .flex_1()
                        .h(px(6.))
                        .rounded(px(3.))
                        .bg(rgb(0x2a3140))
                        .child(div().h_full().w(px(bar_fill as f32)).rounded(px(3.)).bg(
                            if row.paused {
                                rgb(0xf0b429)
                            } else {
                                rgb(0x4a9fe0)
                            },
                        )),
                )
                .child(
                    div()
                        .w(px(36.))
                        .flex_shrink_0()
                        .text_right()
                        .text_xs()
                        .text_color(rgb(0x8b93a6))
                        .child(progress_label),
                )
                .into_any_element()
        };

        h_flex()
            .w_full()
            .h(px(44.))
            .flex_shrink_0()
            .items_center()
            .gap_2()
            .px_3()
            .border_b_1()
            .border_color(rgb(0x1c202b))
            .child(
                div()
                    .w(px(14.))
                    .h(px(14.))
                    .flex_shrink_0()
                    .rounded(px(3.))
                    .border_1()
                    .border_color(rgb(0x4a5060)),
            )
            .child(
                div()
                    .id(("toggle", row_id as u64))
                    .w(px(20.))
                    .h(px(20.))
                    .flex_shrink_0()
                    .rounded(px(4.))
                    .flex()
                    .items_center()
                    .justify_center()
                    .text_color(if can_toggle {
                        rgb(0xb7bdc9)
                    } else {
                        rgb(0x4a5060)
                    })
                    .when(can_toggle, |this| {
                        this.cursor_pointer()
                            .hover(|s| s.bg(rgb(0x2a3140)))
                            .on_click(cx.listener(move |this, _, _window, cx| {
                                this.toggle_pause(row_id, cx)
                            }))
                    })
                    .child(Icon::default().data(toggle_icon).size(px(14.))),
            )
            .child(
                div()
                    .flex_shrink_0()
                    .text_color(rgb(0x5aa9e6))
                    .child(Icon::default().data(FOLDER_SVG).size(px(16.))),
            )
            .child(
                div()
                    .flex_1()
                    .min_w(px(180.))
                    .truncate()
                    .text_sm()
                    .text_color(rgb(0xeef0f5))
                    .child(row.name.clone()),
            )
            .child(
                div()
                    .w(px(132.))
                    .flex_shrink_0()
                    .text_right()
                    .text_sm()
                    .whitespace_nowrap()
                    .text_color(rgb(0xb7bdc9))
                    .child(size_text),
            )
            .child(status_or_progress)
            .child(
                div()
                    .w(px(18.))
                    .flex_shrink_0()
                    .flex()
                    .justify_center()
                    .text_color(rgb(0x8b93a6))
                    .child(Icon::default().data(MORE_VERTICAL_SVG).size(px(14.))),
            )
            .child(
                div()
                    .w(px(88.))
                    .flex_shrink_0()
                    .text_right()
                    .text_sm()
                    .text_color(rgb(0xb7bdc9))
                    .child(speed_text),
            )
            .child(
                div()
                    .w(px(120.))
                    .flex_shrink_0()
                    .text_right()
                    .text_sm()
                    .text_color(rgb(0xb7bdc9))
                    .child(eta_text),
            )
    }

    fn render_settings(&self, _window: &mut Window, cx: &Context<Self>) -> impl IntoElement {
        let muted = rgb(0x8b93a6);
        let text = rgb(0xeef0f5);
        let border = rgb(0x232836);
        let field = |label: String, input: Entity<InputState>| {
            v_flex()
                .gap_1()
                .child(div().text_xs().text_color(muted).child(label))
                .child(Input::new(&input))
        };
        let section = |title: &'static str| div().text_xs().text_color(muted).child(title);
        let mut bot_fields: Vec<gpui_kit::AnyElement> = Vec::new();
        for (i, token) in self.bot_token_inputs.iter().enumerate() {
            bot_fields.push(
                v_flex()
                    .gap_1()
                    .child(
                        h_flex()
                            .items_center()
                            .justify_between()
                            .child(
                                div()
                                    .text_xs()
                                    .text_color(muted)
                                    .child(format!("Bot {} token", i + 1)),
                            )
                            .child(
                                Button::new(("remove-bot", i))
                                    .ghost()
                                    .xsmall()
                                    .label("Remove")
                                    .on_click(cx.listener(move |this, _, _window, cx| {
                                        this.remove_bot(i, cx);
                                    })),
                            ),
                    )
                    .child(Input::new(token))
                    .into_any_element(),
            );
        }
        div()
            .absolute()
            .inset_0()
            .bg(rgb(0x000000).opacity(0.72))
            .flex()
            .items_center()
            .justify_center()
            .child(
                v_flex()
                    .w(px(560.))
                    .max_h(px(520.))
                    .p_5()
                    .gap_3()
                    .rounded(px(16.))
                    .border_1()
                    .border_color(border)
                    .bg(rgb(0x12161f))
                    .shadow_lg()
                    .child(
                        h_flex()
                            .items_center()
                            .justify_between()
                            .child(
                                div()
                                    .text_lg()
                                    .font_medium()
                                    .text_color(text)
                                    .child("Settings"),
                            )
                            .child(
                                Button::new("settings-close")
                                    .ghost()
                                    .xsmall()
                                    .label("Close")
                                    .on_click(cx.listener(|this, _, _window, cx| {
                                        this.show_settings = false;
                                        cx.notify();
                                    })),
                            ),
                    )
                    .child(
                        v_flex()
                            .id("settings-scroll")
                            .gap_3()
                            .p_1()
                            .overflow_y_scrollbar()
                            .child(
                                v_flex()
                                    .gap_3()
                                    .child(section("Telegram"))
                                    .child(field("API ID".into(), self.api_id_input.clone()))
                                    .child(field("API hash".into(), self.api_hash_input.clone()))
                                    .child(field("Chat ID".into(), self.chat_id_input.clone())),
                            )
                            .child(
                                v_flex()
                                    .gap_3()
                                    .child(section("Downloads"))
                                    .child(field(
                                        "Output directory".into(),
                                        self.output_input.clone(),
                                    ))
                                    .child(field(
                                        "Logical chunk KiB".into(),
                                        self.chunk_input.clone(),
                                    ))
                                    .child(field("Request KiB".into(), self.request_input.clone()))
                                    .child(field(
                                        "Requests per bot".into(),
                                        self.slots_input.clone(),
                                    ))
                                    .child(field(
                                        "Max concurrency".into(),
                                        self.global_input.clone(),
                                    ))
                                    .child(field(
                                        "Max attempts".into(),
                                        self.attempts_input.clone(),
                                    )),
                            )
                            .child(
                                v_flex()
                                    .gap_3()
                                    .child(section("Bots"))
                                    .child(
                                        div()
                                            .text_xs()
                                            .text_color(muted)
                                            .child("Every bot joins the one chat configured here."),
                                    )
                                    .children(bot_fields)
                                    .child(Button::new("add-bot").label("Add bot").on_click(
                                        cx.listener(|this, _, window, cx| {
                                            this.add_bot(window, cx);
                                        }),
                                    )),
                            ),
                    )
                    .child(
                        h_flex()
                            .gap_2()
                            .justify_end()
                            .child(Button::new("settings-cancel").label("Cancel").on_click(
                                cx.listener(|this, _, _window, cx| {
                                    this.show_settings = false;
                                    cx.notify();
                                }),
                            ))
                            .child(
                                Button::new("settings-create")
                                    .label("Create chat")
                                    .on_click(cx.listener(|this, _, _window, cx| {
                                        this.setup_chat(cx);
                                    })),
                            )
                            .child(
                                Button::new("settings-save")
                                    .primary()
                                    .label("Save settings")
                                    .on_click(cx.listener(|this, _, _window, cx| {
                                        this.save_settings(cx);
                                    })),
                            ),
                    ),
            )
    }
}

fn format_size(n: u64) -> String {
    const UNITS: &[&str] = &["B", "KB", "MB", "GB", "TB"];
    let mut value = n as f64;
    let mut unit = 0;
    while value >= 1000.0 && unit + 1 < UNITS.len() {
        value /= 1000.0;
        unit += 1;
    }
    let text = if unit == 0 || value.fract() < 0.05 {
        format!("{:.0}", value)
    } else {
        format!("{:.1}", value)
    };
    format!("{} {}", text, UNITS[unit])
}

fn format_speed(bytes_per_sec: f64) -> String {
    if bytes_per_sec < 1.0 {
        "0 B/s".to_string()
    } else {
        format!("{}/s", format_size(bytes_per_sec as u64))
    }
}

fn format_eta(seconds: f64) -> String {
    if !seconds.is_finite() || seconds <= 0.0 {
        return "--".to_string();
    }
    let secs = seconds.round() as u64;
    let h = secs / 3600;
    let m = (secs % 3600) / 60;
    let s = secs % 60;
    if h > 0 {
        format!("{h}h {m:02}m left")
    } else if m > 0 {
        format!("{m}m {s:02}s left")
    } else {
        format!("{s}s left")
    }
}

fn main() {
    gpui_kit::application().run(|cx: &mut App| {
        gpui_kit::init(cx);
        gpui_kit::component::theme::Theme::change(
            gpui_kit::component::theme::ThemeMode::Dark,
            None,
            cx,
        );
        gpui_kit::component::theme::Theme::update(cx, |theme| {
            theme.colors.foreground = rgb(0xeef0f5).into();
            theme.colors.secondary_foreground = rgb(0xc9d0dc).into();
            theme.colors.muted_foreground = rgb(0x8b93a6).into();
        });
        cx.activate(true);
        let bounds = Bounds::centered(None, size(px(1138.0), px(679.0)), cx);
        let mut rx_slot = None;
        let (_, view) = gpui_kit::open_window(
            WindowOptions {
                window_bounds: Some(WindowBounds::Windowed(bounds)),
                window_min_size: Some(size(px(900.0), px(560.0))),
                ..TitleBar::window_options()
            },
            cx,
            |window, cx| {
                force_dark_caption(window);
                window.defer(cx, |window, _| force_dark_caption(window));
                let (view, rx) = AppView::new(window, cx);
                rx_slot = Some(rx);
                cx.new(|_| view)
            },
        )
        .expect("open window");
        cx.set_global(AppViews(view));
        let rx = rx_slot.expect("event receiver");
        cx.spawn(async move |cx| {
            let mut rx = rx;
            while let Some(event) = rx.recv().await {
                cx.update(|app| match event {
                    UiEvent::Progress(id, update) => AppView::apply_progress(app, id, update),
                    UiEvent::Meta(id, size, bots) => AppView::apply_meta(app, id, size, bots),
                    UiEvent::Done(id, path) => AppView::apply_done(app, id, path),
                    UiEvent::Failed(id, err) => AppView::apply_failed(app, id, err),
                    UiEvent::Queued(file) => AppView::apply_queued(app, file),
                    UiEvent::ChatReady(id, access_hash) => {
                        AppView::apply_chat_ready(app, id, access_hash)
                    }
                    UiEvent::ChatTitle(title) => AppView::apply_chat_title(app, title),
                    UiEvent::BotUsernames(usernames) => {
                        AppView::apply_bot_usernames(app, usernames)
                    }
                    UiEvent::BotsReady(clients) => AppView::apply_bots_ready(app, clients),
                    UiEvent::Notice(message) => AppView::apply_notice(app, message),
                    UiEvent::PauseTx(id, pause_tx) => AppView::apply_pause_tx(app, id, pause_tx),
                });
            }
        })
        .detach();
        cx.spawn(async move |cx| {
            loop {
                cx.background_executor()
                    .timer(std::time::Duration::from_millis(500))
                    .await;
                cx.update(AppView::tick_speeds);
            }
        })
        .detach();
    });
}
