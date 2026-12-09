#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

use gpui_kit::base::StyledExt as _;
use gpui_kit::component::button::{Button, ButtonVariants as _};
use gpui_kit::component::input::{Input, InputState};
use gpui_kit::component::scroll::ScrollableElement as _;
use gpui_kit::component::switch::Switch;
use gpui_kit::component::{Icon, Sizable as _, h_flex, v_flex};
use gpui_kit::{
    App, Bounds, Context, Entity, Render, SharedString, Window, WindowBounds, WindowControlArea,
    WindowOptions, TitlebarOptions, div, prelude::*, px, rgb, size,
};
use raw_window_handle::{HasWindowHandle, RawWindowHandle};
use std::ffi::OsStr;
use std::io::{Read, Write};
use std::net::{Ipv4Addr, TcpListener, TcpStream};
use std::os::windows::ffi::OsStrExt;
use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicIsize, Ordering};
use std::time::{Duration, Instant};
use tgdl_core::QueueStatus as Status;
use tgdl_core::bots::{QueuedFile, SharedClients, add_bots, chat_title, ensure_chat, listener};
use tgdl_core::download::{DownloadManager, DownloadState, ManagerOptions};
use tgdl_core::source::ChunkSource;
use tgdl_core::source::telegram::TelegramSource;
use tgdl_core::{
    BotConfig, BotPool, Config, DownloadPlan, FileMeta, ProgressUpdate, QueueRecord, QueueState,
    Scheduler, SchedulerOptions, set_start_on_login,
};
use tokio::sync::mpsc::{self, UnboundedReceiver, UnboundedSender};
use tokio_util::sync::CancellationToken;

const CHEVRON_DOWN_SVG: &[u8] = include_bytes!("../assets/icons/chevron-down.svg");
const FOLDER_SVG: &[u8] = include_bytes!("../assets/icons/folder.svg");
const PAUSE_SVG: &[u8] = include_bytes!("../assets/icons/pause.svg");
const PLAY_SVG: &[u8] = include_bytes!("../assets/icons/play.svg");
const PAPER_PLANE_SVG: &[u8] = include_bytes!("../assets/icons/paper-plane.svg");
const SINGLE_INSTANCE_MUTEX: &str = "Local\\TGDownloadManager_SingleInstance";
const SINGLE_INSTANCE_PORT: u16 = 54321;
static MAIN_WINDOW: AtomicIsize = AtomicIsize::new(0);

#[link(name = "dwmapi")]
unsafe extern "system" {
    fn DwmSetWindowAttribute(
        hwnd: isize,
        dw_attribute: i32,
        pv_attribute: *const std::ffi::c_void,
        cb_attribute: u32,
    ) -> i32;
}

#[repr(C)]
#[derive(Default)]
struct WinRect {
    left: i32,
    top: i32,
    right: i32,
    bottom: i32,
}

#[link(name = "user32")]
unsafe extern "system" {
    fn ShowWindow(hwnd: isize, n_cmd_show: i32) -> i32;
    fn SetForegroundWindow(hwnd: isize) -> i32;
    fn GetWindowRect(hwnd: isize, lp_rect: *mut WinRect) -> i32;
    fn SetWindowPos(
        hwnd: isize,
        insert_after: isize,
        x: i32,
        y: i32,
        cx: i32,
        cy: i32,
        flags: u32,
    ) -> i32;
}

/// gpui-fast keeps stale cached layout for right-anchored elements after a
/// maximize -> restore resize, leaving them painted at their maximized
/// positions (off the restored window). A real size change forces a fresh
/// WM_SIZE and relayout, so nudge the width by one pixel and back.
fn nudge_relayout(hwnd: isize) {
    std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(100));
        unsafe {
            let mut rect = WinRect::default();
            if GetWindowRect(hwnd, &mut rect) != 0 {
                let width = rect.right - rect.left;
                let height = rect.bottom - rect.top;
                SetWindowPos(hwnd, 0, rect.left, rect.top, width + 1, height, 0x0004);
                std::thread::sleep(Duration::from_millis(50));
                SetWindowPos(hwnd, 0, rect.left, rect.top, width, height, 0x0004);
            }
        }
    });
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
    fn CreateMutexW(
        lp_mutex_attributes: *const std::ffi::c_void,
        b_initial_owner: i32,
        lp_name: *const u16,
    ) -> isize;
    fn GetLastError() -> u32;
}

fn added_at_label() -> String {
    let mut now = WinSystemTime::default();
    unsafe { GetLocalTime(&mut now) }
    let hour = now.w_hour % 12;
    let hour = if hour == 0 { 12 } else { hour };
    let meridiem = if now.w_hour < 12 { "AM" } else { "PM" };
    format!("Today {}:{:02} {}", hour, now.w_minute, meridiem)
}

fn wide(value: &str) -> Vec<u16> {
    OsStr::new(value)
        .encode_wide()
        .chain(std::iter::once(0))
        .collect()
}

fn acquire_single_instance() -> bool {
    unsafe {
        let name = wide(SINGLE_INSTANCE_MUTEX);
        let handle = CreateMutexW(std::ptr::null(), 0, name.as_ptr());
        handle != 0 && GetLastError() != 183
    }
}

fn notify_running(command: &[u8; 4]) {
    let address = (Ipv4Addr::LOCALHOST, SINGLE_INSTANCE_PORT).into();
    if let Ok(mut stream) = TcpStream::connect_timeout(&address, Duration::from_millis(500)) {
        let _ = stream.write_all(command);
    }
}

fn restore_window() {
    let hwnd = MAIN_WINDOW.load(Ordering::Relaxed);
    if hwnd != 0 {
        unsafe {
            ShowWindow(hwnd, 5);
            SetForegroundWindow(hwnd);
        }
    }
}

fn graceful_shutdown(pools: Vec<Arc<BotPool>>) {
    std::thread::spawn(move || {
        for pool in &pools {
            pool.disconnect_all();
        }
        runtime().block_on(async {
            for pool in &pools {
                pool.wait_until_closed(Duration::from_secs(5)).await;
            }
        });
        tracing::info!("ui: graceful shutdown complete");
        std::process::exit(0);
    });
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
    speed_sample_bytes: u64,
    speed_sample_at: Instant,
    added_at: SharedString,
    eta_text: SharedString,
    completed_at: Option<SharedString>,
    path: SharedString,
    paused: bool,
    cancel_token: Option<CancellationToken>,
    pending_launch: bool,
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
            speed_sample_bytes: 0,
            speed_sample_at: now,
            added_at: added_at_label().into(),
            eta_text: "".into(),
            completed_at: None,
            path: "".into(),
            paused: false,
            cancel_token: None,
            pending_launch: false,
        }
    }

    fn from_record(record: QueueRecord) -> Self {
        let now = Instant::now();
        let terminal = matches!(record.status, Status::Completed | Status::Failed);
        let paused = record.paused && !terminal;
        let status = if terminal {
            record.status
        } else if paused {
            Status::Paused
        } else {
            Status::Queued
        };
        Self {
            id: record.id,
            name: record.name.into(),
            url: record.url.into(),
            size: record.size,
            downloaded: record.downloaded,
            speed: 0.0,
            status,
            per_source: record.per_source,
            last_bytes: record.downloaded,
            last_at: now,
            speed_sample_bytes: record.downloaded,
            speed_sample_at: now,
            added_at: record.added_at.into(),
            eta_text: "".into(),
            completed_at: record.completed_at.map(Into::into),
            path: record.path.into(),
            paused,
            cancel_token: None,
            pending_launch: !terminal && !paused,
        }
    }

    fn to_record(&self) -> QueueRecord {
        QueueRecord {
            id: self.id,
            name: self.name.to_string(),
            url: self.url.to_string(),
            size: self.size,
            downloaded: self.downloaded,
            status: self.status,
            per_source: self.per_source.clone(),
            added_at: self.added_at.to_string(),
            completed_at: self.completed_at.as_ref().map(|s| s.to_string()),
            path: self.path.to_string(),
            paused: self.paused,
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
    PoolReady(Arc<BotPool>),
    ShowWindow,
    Shutdown,
    Notice(String),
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
    start_on_login: bool,
    listener_started: bool,
    status: SharedString,
    selected_row: Option<usize>,
    bots_popover_open: bool,
    chunk_panel_collapsed: bool,
    bot_usernames: Vec<String>,
    shared_clients: Option<SharedClients>,
    pools: Vec<Arc<BotPool>>,
    config: Arc<Config>,
    next_id: usize,
    last_state_save: Instant,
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
        if let Err(e) = set_start_on_login(config.start_on_login) {
            tracing::warn!(error = %e, "ui: could not update startup setting");
        }
        let output_input = cx.new(|cx| {
            InputState::new(window, cx)
                .placeholder("downloads")
                .default_value(config.download.output_dir.clone())
        });
        let search_input =
            cx.new(|cx| InputState::new(window, cx).placeholder("Search in downloads..."));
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
        let ipc_tx = event_tx.clone();
        std::thread::spawn(move || {
            let listener = match TcpListener::bind((Ipv4Addr::LOCALHOST, SINGLE_INSTANCE_PORT)) {
                Ok(listener) => listener,
                Err(e) => {
                    tracing::warn!(error = %e, "ui: single-instance listener unavailable");
                    return;
                }
            };
            let mut command = [0u8; 4];
            for stream in listener.incoming().flatten() {
                let mut stream = stream;
                if stream.read_exact(&mut command).is_err() {
                    continue;
                }
                match &command {
                    b"SHOW" => {
                        let _ = ipc_tx.send(UiEvent::ShowWindow);
                    }
                    b"KILL" => {
                        let _ = ipc_tx.send(UiEvent::Shutdown);
                    }
                    _ => {}
                }
            }
        });
        let queue: QueueState = config.queue.clone();
        let downloads: Vec<DownloadRow> = queue
            .records
            .into_iter()
            .map(DownloadRow::from_record)
            .collect();
        let next_id = queue
            .next_id
            .max(1)
            .max(downloads.iter().map(|row| row.id + 1).max().unwrap_or(1));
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
            downloads,
            show_settings: false,
            start_on_login: config.start_on_login,
            listener_started: false,
            status: initial_status.into(),
            selected_row: None,
            bots_popover_open: false,
            chunk_panel_collapsed: false,
            bot_usernames: Vec::new(),
            shared_clients: None,
            pools: Vec::new(),
            config,
            next_id,
            last_state_save: Instant::now(),
            event_tx,
        };
        view.spawn_listener();
        (view, rx)
    }

    fn apply_progress(cx: &mut App, id: usize, update: ProgressUpdate) {
        AppViews::update(cx, |view, cx| {
            if let Some(row) = view.downloads.iter_mut().find(|r| r.id == id) {
                if row.paused {
                    return;
                }
                let now = Instant::now();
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
                if row.size > row.downloaded {
                    let eta = if row.speed > 0.0 {
                        format_eta((row.size - row.downloaded) as f64 / row.speed)
                    } else {
                        "--".to_string()
                    };
                    if row.eta_text != eta {
                        row.eta_text = eta.into();
                    }
                } else if !row.eta_text.is_empty() {
                    row.eta_text = "".into();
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
                    row.speed_sample_bytes = row.downloaded;
                    row.speed_sample_at = Instant::now();
                }
            }
            view.save_queue();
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
            view.save_queue();
            cx.notify();
        });
    }

    fn apply_failed(cx: &mut App, id: usize, err: String) {
        AppViews::update(cx, |view, cx| {
            if let Some(row) = view.downloads.iter_mut().find(|r| r.id == id) {
                if row.paused {
                    row.status = Status::Paused;
                    row.speed = 0.0;
                    cx.notify();
                    return;
                }
                tracing::error!(id, error = %err, "ui: download failed");
                row.status = Status::Failed;
                row.speed = 0.0;
                view.status = err.into();
            }
            view.save_queue();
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
            let out = view.config.download.output_dir.clone();
            let pending: Vec<(usize, String)> = view
                .downloads
                .iter()
                .filter(|row| row.pending_launch)
                .map(|row| (row.id, row.url.to_string()))
                .collect();
            for (id, link) in pending {
                view.launch_download(id, link, out.clone(), cx);
            }
            view.save_queue();
            cx.notify();
        });
    }

    fn apply_pool_ready(cx: &mut App, pool: Arc<BotPool>) {
        AppViews::update(cx, |view, _cx| {
            if !view.pools.iter().any(|item| Arc::ptr_eq(item, &pool)) {
                view.pools.push(pool);
            }
        });
    }

    fn apply_show_window(_cx: &mut App) {
        restore_window();
    }

    fn apply_shutdown(cx: &mut App) {
        AppViews::update(cx, |view, _cx| {
            view.save_queue();
            graceful_shutdown(view.pools.clone());
        });
    }

    fn apply_notice(cx: &mut App, message: String) {
        AppViews::update(cx, |view, cx| {
            view.status = message.into();
            cx.notify();
        });
    }

    fn toggle_pause(&mut self, id: usize, cx: &mut Context<Self>) {
        let Some(row) = self.downloads.iter_mut().find(|r| r.id == id) else {
            return;
        };
        if row.status == Status::Completed {
            return;
        }
        let link = row.url.to_string();
        let out = self.config.download.output_dir.clone();
        if row.status == Status::Failed || row.paused {
            row.paused = false;
            row.cancel_token = None;
            let now = Instant::now();
            row.last_at = now;
            row.speed_sample_bytes = row.downloaded;
            row.speed_sample_at = now;
            self.status = if row.status == Status::Failed {
                "Retrying download".into()
            } else {
                "Download resumed".into()
            };
            self.save_queue();
            self.launch_download(id, link, out, cx);
            return;
        }
        row.paused = true;
        if let Some(token) = &row.cancel_token {
            token.cancel();
        }
        row.status = Status::Paused;
        row.speed = 0.0;
        tracing::info!(id, "ui: pause requested");
        self.status = "Download paused".into();
        self.save_queue();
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
                let elapsed = now
                    .duration_since(row.speed_sample_at)
                    .as_secs_f64()
                    .max(0.001);
                let inst = if elapsed >= 0.5 {
                    (row.downloaded as f64 - row.speed_sample_bytes as f64) / elapsed
                } else {
                    row.speed
                };
                if elapsed >= 0.5 {
                    row.speed_sample_bytes = row.downloaded;
                    row.speed_sample_at = now;
                }
                let target = if idle >= 8.0 { 0.0 } else { inst };
                let new_speed = if row.speed <= 0.0 {
                    target
                } else if target < row.speed {
                    row.speed * 0.60 + target * 0.40
                } else {
                    row.speed * 0.92 + target * 0.08
                };
                let speed_changed =
                    (new_speed - row.speed).abs() > 256.0 || (new_speed == 0.0 && row.speed > 0.0);
                if speed_changed {
                    row.speed = new_speed;
                    changed = true;
                }
                if row.size > row.downloaded {
                    let eta = if new_speed > 0.0 {
                        format_eta((row.size - row.downloaded) as f64 / new_speed)
                    } else {
                        "--".to_string()
                    };
                    if row.eta_text != eta {
                        row.eta_text = eta.into();
                        changed = true;
                    }
                } else if !row.eta_text.is_empty() {
                    row.eta_text = "".into();
                    changed = true;
                }
            }
            if changed {
                cx.notify();
            }
            if now.duration_since(view.last_state_save) >= std::time::Duration::from_secs(2) {
                view.last_state_save = now;
                view.save_queue();
            }
        });
    }

    fn save_queue(&mut self) {
        let mut config = (*self.config).clone();
        config.queue = QueueState {
            next_id: self.next_id,
            records: self.downloads.iter().map(DownloadRow::to_record).collect(),
        };
        match config.save() {
            Ok(()) => self.config = Arc::new(config),
            Err(e) => tracing::warn!(error = %e, "ui: could not save queue state"),
        }
    }

    fn enqueue(&mut self, link: String, name: Option<String>) -> usize {
        let id = self.next_id;
        self.next_id += 1;
        self.downloads.push(DownloadRow::new(id, link, name));
        self.save_queue();
        id
    }

    fn launch_download(&mut self, id: usize, link: String, out: String, cx: &mut Context<Self>) {
        if link.trim().is_empty() {
            self.status = "Queued message has no link".into();
            cx.notify();
            return;
        }
        let Some(shared) = self.shared_clients.clone() else {
            self.status = "Bots not ready yet - queued".into();
            if let Some(row) = self.downloads.iter_mut().find(|r| r.id == id) {
                row.status = Status::Queued;
                row.pending_launch = true;
            }
            self.save_queue();
            cx.notify();
            return;
        };
        let cancel_token = CancellationToken::new();
        if let Some(row) = self.downloads.iter_mut().find(|r| r.id == id) {
            row.paused = false;
            row.pending_launch = false;
            row.cancel_token = Some(cancel_token.clone());
            row.status = Status::Resolving;
        }
        self.status = "Resolving file...".into();
        self.save_queue();
        let cfg = (*self.config).clone();
        let tx = self.event_tx.clone();
        runtime().spawn(async move {
            match run_download(cfg, shared, link, out, id, tx.clone(), cancel_token).await {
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
                pool.disconnect_all();
                pool.wait_until_closed(std::time::Duration::from_secs(5)).await;
                let _ = tx.send(UiEvent::Notice("no bots configured".into()));
                return;
            }
            let updates: Vec<_> = (0..pool.bots.len())
                .filter_map(|index| pool.take_updates(index))
                .collect();
            if updates.len() != clients.len() {
                tracing::error!(peers = clients.len(), streams = updates.len(), "ui: listener update streams unavailable");
                pool.disconnect_all();
                pool.wait_until_closed(std::time::Duration::from_secs(5)).await;
                let _ = tx.send(UiEvent::Notice("listener updates unavailable".into()));
                return;
            }
            let pool = Arc::new(pool);
            let _ = tx.send(UiEvent::PoolReady(pool.clone()));
            let shared = SharedClients::from_pool(pool);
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
        config.start_on_login = self.start_on_login;
        match config.save() {
            Ok(()) => {
                self.config = Arc::new(config);
                self.show_settings = false;
                self.status = match set_start_on_login(self.start_on_login) {
                    Ok(()) => "Settings saved to config.tgdm".into(),
                    Err(e) => format!("Saved, but startup setting failed: {e}").into(),
                };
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
                pool.disconnect_all();
                pool.wait_until_closed(std::time::Duration::from_secs(5))
                    .await;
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
                        pool.disconnect_all();
                        pool.wait_until_closed(std::time::Duration::from_secs(5))
                            .await;
                        let _ = tx.send(UiEvent::Notice(format!("add bots: {e}")));
                        return;
                    }
                    let _ = tx.send(UiEvent::ChatReady(chat.id, chat.access_hash));
                }
                Err(e) => {
                    let _ = tx.send(UiEvent::Notice(format!("create chat: {e}")));
                }
            }
            pool.disconnect_all();
            pool.wait_until_closed(std::time::Duration::from_secs(5))
                .await;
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
    cancel: CancellationToken,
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
    let mut candidates: Vec<(String, Arc<dyn ChunkSource>)> = Vec::new();
    let mut meta: Option<FileMeta> = None;
    let mut filename = String::from("download.bin");
    for (name, client) in shared.bots() {
        let source = match TelegramSource::resolve_with_request_size(
            client.clone(),
            &link,
            config.chat.access_hash,
            config.request_size_bytes(),
        )
        .await
        {
            Ok(source) => source,
            Err(error) => {
                tracing::warn!(bot = %name, error = %error, "ui: source resolve failed");
                continue;
            }
        };
        if meta.is_none() {
            filename = source.file_name.clone();
            meta = Some(FileMeta {
                unique_id: source.meta_unique_id(),
                size: source.size,
                chunk_size: config.chunk_size_bytes(),
            });
        }
        candidates.push((name.to_string(), Arc::new(source)));
    }
    let meta = meta.ok_or("no sources")?;
    let sources: Vec<Arc<dyn ChunkSource>> =
        candidates.into_iter().map(|(_, source)| source).collect();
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
        cancellation: Some(cancel),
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
        let surface_lowest = rgb(0x0a0e13);
        let surface = rgb(0x0f141a);
        let surface_container_low = rgb(0x141a22);
        let surface_container = rgb(0x19202a);
        let surface_container_high = rgb(0x212936);
        let surface_container_highest = rgb(0x2a3444);
        let primary = rgb(0x2aabee);
        let success = rgb(0x22c55e);
        let _primary_container = rgb(0x0f3448);
        let on_primary_container = rgb(0x89ceff);
        let on_surface = rgb(0xe6edf3);
        let on_surface_variant = rgb(0x9ba6b2);
        let outline_variant = rgb(0x26303d);
        let bot_count = self.bot_token_inputs.len();
        let chat_title = self
            .config
            .chat
            .title
            .clone()
            .unwrap_or_else(|| "Chat".to_string());
        div()
            .flex()
            .flex_col()
            .size_full()
            .bg(surface_lowest)
            .text_color(on_surface)
            .child(
                h_flex()
                    .h(px(36.))
                    .flex_shrink_0()
                    .bg(surface_container_low)
                    .border_b_1()
                    .border_color(outline_variant)
                    .px_2()
                    .gap_2()
                    .items_center()
                    .child(
                        div()
                            .flex()
                            .flex_1()
                            .items_center()
                            .gap_2()
                            .window_control_area(WindowControlArea::Drag)
                            .child(
                                div()
                                    .size(px(5.))
                                    .rounded_full()
                                    .bg(primary)
                                    .flex()
                                    .items_center()
                                    .justify_center(),
                            )
                            .child(
                                div()
                                    .text_xs()
                                    .font_medium()
                                    .text_color(on_surface)
                                    .child("TG Download Manager"),
                            ),
                    )
                    .child(
                        // Plain divs, not Buttons: gpui-fast replays a cached
                        // Button subtree at stale bounds after a
                        // maximize/restore resize, leaving the controls
                        // painted off-window (invisible) until restart.
                        div()
                            .id("settings-gear")
                            .w(px(20.))
                            .h(px(24.))
                            .flex()
                            .items_center()
                            .justify_center()
                            .rounded(px(4.))
                            .text_sm()
                            .text_color(on_surface_variant)
                            .hover(|this| this.bg(surface_container_highest))
                            .on_click(cx.listener(|this, _, _window, cx| {
                                this.show_settings = true;
                                cx.notify();
                            }))
                            .child("⚙"),
                    )
                    .child(
                        div()
                            .id("window-minimize")
                            .w(px(20.))
                            .h(px(24.))
                            .flex()
                            .items_center()
                            .justify_center()
                            .rounded(px(4.))
                            .text_sm()
                            .text_color(on_surface_variant)
                            .hover(|this| this.bg(surface_container_highest))
                            .on_click(cx.listener(|_, _, window, cx| {
                                window.minimize_window();
                                cx.notify();
                            }))
                            .child("—"),
                    )
                    .child(
                        div()
                            .id("window-zoom")
                            .w(px(20.))
                            .h(px(24.))
                            .flex()
                            .items_center()
                            .justify_center()
                            .rounded(px(4.))
                            .text_sm()
                            .text_color(on_surface_variant)
                            .hover(|this| this.bg(surface_container_highest))
                            .on_click(cx.listener(|_, _, window, cx| {
                                if window.is_maximized() {
                                    // GPUI's Windows `zoom()` only ever sends
                                    // `SW_MAXIMIZE`; restore explicitly.
                                    if let Ok(handle) = HasWindowHandle::window_handle(window)
                                        && let RawWindowHandle::Win32(win32) = handle.as_raw()
                                    {
                                        unsafe {
                                            let _ = ShowWindow(win32.hwnd.get(), 9); // SW_RESTORE
                                        }
                                        nudge_relayout(win32.hwnd.get());
                                    } else {
                                        window.zoom_window();
                                    }
                                } else {
                                    window.zoom_window();
                                }
                                cx.notify();
                            }))
                            .child(if window.is_maximized() { "❐" } else { "□" }),
                    )
                    .child(
                        div()
                            .id("window-close")
                            .w(px(20.))
                            .h(px(24.))
                            .flex()
                            .items_center()
                            .justify_center()
                            .rounded(px(4.))
                            .text_sm()
                            .text_color(on_surface_variant)
                            .hover(|this| this.bg(surface_container_highest))
                            .on_click(cx.listener(|this, _, window, _cx| {
                                this.save_queue();
                                if let Ok(handle) = HasWindowHandle::window_handle(window)
                                    && let RawWindowHandle::Win32(win32) = handle.as_raw()
                                {
                                    unsafe {
                                        let _ = ShowWindow(win32.hwnd.get(), 0);
                                    }
                                } else {
                                    window.remove_window();
                                }
                            }))
                            .child("×"),
                    ),
            )
            .child(
                h_flex()
                    .h(px(48.))
                    .flex_shrink_0()
                    .px_2()
                    .gap_2()
                    .bg(surface)
                    .border_b_1()
                    .border_color(outline_variant)
                    .items_center()
                    .child(
                        div()
                            .id("queue-menu")
                            .h(px(28.))
.w(px(28.))
                            .flex_shrink_0()
                            .rounded(px(2.))
                            .bg(surface_container)
                            .border_1()
                            .border_color(outline_variant)
                            .flex()
                            .items_center()
                            .justify_center()
                            .text_color(on_surface_variant)
                            .child(Icon::default().data(CHEVRON_DOWN_SVG).xsmall())
                            .on_click(cx.listener(|_this, _, _window, cx| cx.notify())),
                    )
                    .child(
                        div()
                            .flex()
                            .items_center()
                            .h(px(28.))
                            .max_w(px(220.))
                            .px_2()
                            .rounded(px(6.))
                            .bg(surface_container_low)
                            .border_1()
                            .border_color(outline_variant)
                            .flex_shrink_0()
                            .child(div().size(px(2.)).rounded_full().bg(primary))
                            .child(
                                div()
                                    .text_xs()
                                    .font_medium()
                                    .text_color(on_surface)
                                    .truncate()
                                    .child(chat_title.clone()),
                            ),
                    )
                    .child(
                        div()
                            .id("newest")
                            .h(px(28.))
                            .px_2()
                            .flex()
                            .items_center()
                            .gap_1()
                            .rounded(px(6.))
                            .bg(surface_container)
                            .border_1()
                            .border_color(outline_variant)
                            .text_xs()
                            .font_medium()
                            .text_color(on_surface_variant)
                            .child("Newest")
                            .child(Icon::default().data(CHEVRON_DOWN_SVG).xsmall())
                            .on_click(cx.listener(|_this, _, _window, cx| cx.notify())),
                    )
                    .child(
                        div()
                            .id("allmedia")
                            .h(px(28.))
                            .px_2()
                            .flex()
                            .items_center()
                            .gap_1()
                            .rounded(px(6.))
                            .bg(surface_container)
                            .border_1()
                            .border_color(outline_variant)
                            .text_xs()
                            .font_medium()
                            .text_color(on_surface_variant)
                            .child("All media")
                            .child(Icon::default().data(CHEVRON_DOWN_SVG).xsmall())
                            .on_click(cx.listener(|_this, _, _window, cx| cx.notify())),
                    )
                    .child(div().flex_1())
                    .child(
                        div()
                            .relative()
                            .w(px(220.))
                            .h(px(28.))
                            .flex_shrink_0()
                            .child(
                                Input::new(&self.search_input)
                                    .appearance(false)
                                    .text_xs()
                                    .w_full()
                                    .h_full()
                                    .bg(surface_container)
                                    .border_1()
                                    .border_color(outline_variant)
                                    .rounded(px(6.))
                                    .pl_2()
                                    .pr_7()
                                    .text_color(on_surface),
                            ),
                    )
                    .child(
                        div()
                            .relative()
                            .child(
                                Button::new("bots-toggle")
                                    .h(px(28.))
                                    .px_2()
                                    .flex()
                                    .items_center()
                                    .gap_2()
                                    .rounded(px(6.))
                                    .bg(if self.bots_popover_open {
                                        surface_container_high
                                    } else {
                                        surface_container
                                    })
                                    .border_1()
                                    .border_color(if self.bots_popover_open {
                                        primary
                                    } else {
                                        outline_variant
                                    })
                                    .text_color(on_surface)
                                    .child(
                                        div()
                                            .flex()
                                            .items_center()
                                            .child(
                                                div()
                                                    .size(px(3.5))
                                                    .rounded_full()
                                                    .bg(primary)
                                                    .border_1()
                                                    .border_color(surface),
                                            )
                                            .child(
                                                div()
                                                    .size(px(3.5))
                                                    .rounded_full()
                                                    .bg(success)
                                                    .border_1()
                                                    .border_color(surface),
                                            )
                                            .child(
                                                div()
                                                    .size(px(3.5))
                                                    .rounded_full()
                                                    .bg(surface_container_highest)
                                                    .border_1()
                                                    .border_color(surface),
                                            ),
                                    )
                                    .child(
                                        div()
                                            .text_xs()
                                            .font_medium()
                                            .text_color(on_surface)
                                            
                                            .child(format!("Bots {}", bot_count)),
                                    )
                                    .child(
                                        div()
                                            .size(px(2.))
                                            .rounded_full()
                                            .bg(success),
                                    )
                                    .on_click(cx.listener(move |this, _, _window, cx| {
                                        this.bots_popover_open = !this.bots_popover_open;
                                        cx.notify();
                                    })),
                            )
                            .when(self.bots_popover_open, |this| {
                                let popover = div()
                                    .absolute()
                                    .right_0()
                                    .top_10()
                                    .w(px(80.))
                                    .rounded(px(8.))
                                    .bg(surface_container)
                                    .border_1()
                                    .border_color(outline_variant)
                                    .shadow_2xl()
                                    .overflow_hidden()
                                    .child(
                                        div()
                                            .px_3()
                                            .py_2()
                                            .border_b_1()
                                            .border_color(outline_variant)
                                            .bg(surface_container_high)
                                            .flex()
                                            .items_center()
                                            .justify_between()
                                            .child(
                                                div()
                                                    .text_xs()
                                                    .font_medium()
                                                    .text_color(on_surface)
                                                    .child("Connected Bots"),
                                            )
                                            .child(
                                                div()
                                                    .text_xs()
                                                    .text_color(on_primary_container)
                                                    
                                                    .child(format!(
                                                        "{} online",
                                                        bot_count.saturating_sub(1)
                                                    )),
                                            ),
                                    )
                                    .child(
                                        div()
                                            .id("bots-list")
                                            .max_h(px(64.))
                                .overflow_y_scroll()
                                .child(
                                                v_flex()
                                                    .gap_2()
                                                    .px_3()
                                                    .py_2()
                                                    .children(
                                                        self.bot_usernames
                                                            .iter()
                                                            .map(|name| {
                                                                h_flex()
                                                                    .items_center()
                                                                    .gap_2()
                                                                    .px_3()
                                                                    .py_2()
                                                                    .rounded(px(6.))
                                                                    .bg(surface_container_high)
                                                                    .child(
                                                                        div()
                                                                            .size(px(4.))
                                                                            .rounded_full()
                                                                            .bg(primary),
                                                                    )
                                                                    .child(
                                                                        div()
                                                                            .text_xs()
                                                                            .text_color(on_surface)
                                                                            .truncate()
                                                                            .child(format!("@{name}")),
                                                                    )
                                                            }),
                                                    ),
                                            ),
                                    );
                                this.child(popover)
                            }),
                    )
            )
            .child(
                div()
                    .flex_1()
                    .min_h_0()
                    .flex()
                    .flex_col()
                    .px_2()
                    .pb_3()
                    .child(
                        h_flex()
                            .h(px(32.))
                            .flex_shrink_0()
                            .items_center()
                            .gap_2()
                            .px_2()
                            .bg(surface_container_low)
                            .border_b_1()
                            .border_color(outline_variant)
                            .text_xs()
                            .text_color(on_surface_variant)
                            .child(div().w(px(30.)))
                            .child(div().w(px(30.)).child("#"))
                            .child(div().flex_1().min_w(px(200.)).child("Name"))
                            .child(div().w(px(90.)).text_center().child("Size"))
                            .child(div().w(px(90.)).text_center().child("Status"))
                            .child(
                                div()
                                    .w(px(110.))
                                    .text_center()
                                    .child("Progress"),
                            )
                            .child(div().w(px(90.)).text_center().child("Download"))
                            .child(div().w(px(110.)).text_center().child("Added"))
                            .child(div().w(px(20.))),
                    )
                    .child(
                        div()
                            .flex_1()
                            .min_h_0()
                            .flex()
                            .flex_col()
                            .overflow_y_scrollbar()
                            .when(self.downloads.is_empty(), |this| {
                                this.items_center()
                                    .justify_center()
                                    .child(
                                        v_flex()
                                            .gap_2()
                                            .items_center()
                                            .child(
                                                div()
                                                    .text_color(on_surface_variant)
                                                    .child(
                                                        Icon::default()
                                                            .data(PAPER_PLANE_SVG)
                                                            .size(px(24.)),
                                                    ),
                                            )
                                            .child(
                                                div()
                                                    .text_xs()
                                                    .text_color(on_surface_variant)
                                                    .child("Waiting for media"),
                                            )
                                            .child(div().text_xs().text_color(on_surface_variant).child(
                                                "Send a photo, video, or file to the linked chat",
                                            )),
                                    )
                            })
                            .when(!self.downloads.is_empty(), |this| {
                                this.children(
                                    self.downloads
                                        .iter()
                                        .map(|row| self.render_row(row, cx)),
                                )
                            }),
                    ),
            )
            .child(
                self.render_chunk_panel(window, cx),
            )
            .when(self.show_settings, |this| {
                this.child(self.render_settings(window, cx))
            })
    }
}
impl AppView {
    fn render_row(&self, row: &DownloadRow, cx: &Context<Self>) -> impl IntoElement {
        let surface = rgb(0x0f141a);
        let surface_container = rgb(0x19202a);
        let surface_container_high = rgb(0x212936);
        let surface_container_highest = rgb(0x2a3444);
        let primary = rgb(0x2aabee);
        let primary_container = rgb(0x0f3448);
        let on_primary_container = rgb(0x89ceff);
        let success = rgb(0x22c55e);
        let success_container = rgb(0x0f291a);
        let on_success_container = rgb(0x4ade80);
        let warning = rgb(0xf59e0b);
        let warning_container = rgb(0x2c200b);
        let on_warning_container = rgb(0xfbbf24);
        let error = rgb(0xef4444);
        let error_container = rgb(0x2d1416);
        let on_error_container = rgb(0xfca5a5);
        let on_surface = rgb(0xe6edf3);
        let on_surface_variant = rgb(0x9ba6b2);
        let outline_variant = rgb(0x26303d);
        let row_id = row.id;
        let is_selected = self.selected_row == Some(row_id);
        let (status_text, _status_color, _chip_bg, chip_text_color) = match row.status {
            Status::Completed => (
                "Completed",
                on_success_container,
                success_container,
                on_success_container,
            ),
            Status::Failed => (
                "Failed",
                on_error_container,
                error_container,
                on_error_container,
            ),
            Status::Paused => (
                "Paused",
                on_warning_container,
                warning_container,
                on_warning_container,
            ),
            Status::Downloading => (
                "Downloading",
                on_primary_container,
                primary_container,
                on_primary_container,
            ),
            Status::Queued => ("Queued", on_surface_variant, surface_container, on_surface_variant),
            Status::Resolving => (
                "Resolving",
                on_surface_variant,
                surface_container,
                on_surface_variant,
            ),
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
        let toggle_icon = if row.paused || row.status == Status::Failed {
            PLAY_SVG
        } else {
            PAUSE_SVG
        };
        let can_toggle = matches!(
            row.status,
            Status::Downloading | Status::Paused | Status::Failed | Status::Resolving
        );
        let progress_pct = if row.size > 0 {
            ((row.downloaded.min(row.size) as f64 / row.size as f64) * 100.0).clamp(0.0, 100.0)
        } else {
            0.0
        };
        let progress_label = format!("{}%", progress_pct.round() as u64);
        let bar_fill =
            (112.0 * progress_pct / 100.0).max(if progress_pct > 0.0 { 2.0 } else { 0.0 }) as f32;

        h_flex()
            .w_full()
            .h(px(44.))
            .flex_shrink_0()
            .items_center()
            .gap_2()
            .px_2()
            .when(is_selected, |s| {
                s.bg(primary_container).text_color(on_primary_container)
            })
            .when(!is_selected, |s| s.hover(|s| s.bg(surface_container_high)))
.child(
                Button::new(("row-select", row_id))
                    .ghost()
                    .xsmall()
                    .text_color(if is_selected {
                        on_primary_container
                    } else {
                        on_surface_variant
                    })
                    .child(
                        div()
                            .w(px(16.))
                            .h(px(14.))
                            .flex_shrink_0()
                            .rounded(px(3.))
                            .border_1()
                            .border_color(if is_selected {
                                primary
                            } else {
                                outline_variant
                            })
                            .bg(if is_selected { primary } else { surface }),
                    )
                    .on_click(cx.listener(move |this, _, _window, cx| {
                        let is_sel = this.selected_row == Some(row_id);
                        this.selected_row = if is_sel { None } else { Some(row_id) };
                        cx.notify();
                    })),
            )
            .child(
                div()
                    .w(px(30.))
                    .flex_shrink_0()
                    .text_xs()
                    .text_color(on_surface_variant)
                    .child(row.id.to_string()),
            )
            .child(
                h_flex()
                    .flex_1()
                    .min_w(px(200.))
                    .items_center()
                    .gap_2()
                    .when(can_toggle, |h| {
                        h.child(
                            Button::new(("row-toggle", row_id))
                                .ghost()
                                .xsmall()
                                .text_color(if is_selected {
                                    on_primary_container
                                } else {
                                    on_surface_variant
                                })
                                .on_click(cx.listener(move |this, _, _window, cx| {
                                    this.toggle_pause(row_id, cx)
                                }))
                                .child(Icon::default().data(toggle_icon).size(px(14.))),
                        )
                    })
                    .when(!can_toggle, |h| {
                        h.child(
                            div()
                                .flex_shrink_0()
                                .text_color(on_surface_variant)
                                .child(Icon::default().data(FOLDER_SVG).size(px(16.))),
                        )
                    })
                    .child(
                        div()
                            .truncate()
                            .text_sm()
                            .text_color(if is_selected {
                                on_primary_container
                            } else {
                                on_surface
                            })
                            .child(row.name.clone()),
                    ),
            )
            .child(
                div()
                    .w(px(90.))
                    .flex_shrink_0()
                    .text_center()
                    .text_xs()
                    .whitespace_nowrap()
                    .text_color(on_surface_variant)
                    .child(size_text),
            )
            .child(
                h_flex()
                    .w(px(90.))
                    .flex_shrink_0()
                    .items_center()
                    .justify_center()
                    .child(
                        div()
                            .flex_shrink_0()
                            .text_color(chip_text_color)
                            .child(
                                div()
                                    .text_xs()
                                    .font_medium()
                                    .text_color(chip_text_color)
                                    .child(status_text),
                            ),
                    ),
            )
            .child(
                h_flex()
                    .w(px(110.))
                    .flex_shrink_0()
                    .items_center()
                    .gap_2()
                    .child(
                        div()
                            .flex_1()
                            .h(px(6.))
                            .rounded(px(3.))
                            .bg(surface_container_highest)
                            .child(
                                div()
                                    .h_full()
                                    .w(px(bar_fill))
                                    .rounded(px(3.))
                                    .bg(if row.paused {
                                        warning
                                    } else if row.status == Status::Completed {
                                        success
                                    } else if row.status == Status::Failed {
                                        error
                                    } else {
                                        primary
                                    }),
                            ),
                    )
                    .child(
                        div()
                            .w(px(30.))
                            .flex_shrink_0()
                            .whitespace_nowrap()
                            .text_right()
                            .text_xs()
                            .text_color(on_surface_variant)
                            .child(progress_label),
                    ),
            )
            .child(
                div()
                    .w(px(90.))
                    .flex_shrink_0()
                    .text_center()
                    .text_xs()
                    .text_color(on_surface_variant)
                    .child(speed_text),
            )
.child(
                div()
                    .w(px(110.))
                    .flex_shrink_0()
                    .text_center()
                    .text_xs()
                    .text_color(on_surface_variant)
                    .child(
                        if matches!(row.status, Status::Downloading | Status::Paused)
                            && !row.eta_text.is_empty()
                        {
                            row.eta_text.to_string()
                        } else {
                            row.added_at.to_string()
                        },
                    ),
            )
            .child(div().w(px(20.)))
    }

    fn render_chunk_panel(
        &self,
        _window: &mut Window,
        cx: &Context<Self>,
    ) -> impl IntoElement {
        let surface_container_low = rgb(0x141a22);
        let surface_container = rgb(0x19202a);
        let surface_container_high = rgb(0x212936);
        let surface_container_highest = rgb(0x2a3444);
        let primary = rgb(0x2aabee);
        let success = rgb(0x22c55e);
        let warning = rgb(0xf59e0b);
        let error = rgb(0xef4444);
        let on_surface = rgb(0xe6edf3);
        let on_surface_variant = rgb(0x9ba6b2);
        let outline_variant = rgb(0x26303d);
        let selected_row = self.selected_row.and_then(|id| {
            self.downloads.iter().find(|r| r.id == id)
        });
        let row_name = selected_row
            .map(|r| r.name.to_string())
            .unwrap_or_else(|| "Select a download".to_string());
        let (chunk_text, pct_text, speed_text, eta_text) = selected_row
            .map(|r| {
                let total_chunks = if r.size > 0 {
                    (r.size.div_ceil(8 * 1024 * 1024)).max(1)
                } else {
                    1
                };
                let done_chunks = if r.size > 0 {
                    (r.downloaded.div_ceil(8 * 1024 * 1024)).min(total_chunks)
                } else {
                    0
                };
                let pct = if r.size > 0 {
                    ((r.downloaded as f64 / r.size as f64) * 100.0).round() as u64
                } else {
                    0
                };
                (
                    format!("Chunk {} / {}", done_chunks, total_chunks),
                    format!("{}%", pct),
                    if r.status == Status::Downloading {
                        format_speed(r.speed)
                    } else {
                        "0 B/s".to_string()
                    },
                    if matches!(r.status, Status::Downloading | Status::Paused)
                        && !r.eta_text.is_empty()
                    {
                        r.eta_text.to_string()
                    } else if r.status == Status::Completed {
                        "Completed".to_string()
                    } else if r.status == Status::Failed {
                        "Failed".to_string()
                    } else {
                        r.added_at.to_string()
                    },
                )
            })
            .unwrap_or_else(|| ("—".to_string(), "".to_string(), "0 B/s".to_string(), "".to_string()));

        h_flex()
            .w_full()
            .flex_shrink_0()
            .bg(surface_container_low)
            .border_t_1()
            .border_color(outline_variant)
            .child(
                div()
                    .h(px(9.))
                    .flex_shrink_0()
                    .items_center()
                    .justify_between()
                    .gap_2()
                    .px_2()
                    .border_b_1()
                    .border_color(outline_variant)
                    .child(
                        h_flex()
                            .items_center()
                            .gap_2()
                            .min_w_0()
                            .child(
                                div()
                                    .text_xs()
                                    .font_medium()
                                    .text_color(on_surface_variant)
                                    .child("CHUNK ACTIVITY"),
                            )
                            .child(
                                div()
                                    .text_xs()
                                    .text_color(on_surface)
                                    .truncate()
                                    .max_w(px(48.))
                                    .child(row_name),
                            )
                            .child(
                                div()
                                    .text_xs()
                                    .text_color(on_surface_variant)
                                    
                                    .child(chunk_text),
                            )
                            .child(
                                div()
                                    .text_xs()
                                    .text_color(on_surface_variant)
                                    
                                    .child(pct_text),
                            )
                            .child(
                                div()
                                    .text_xs()
                                    .text_color(on_surface_variant)
                                    
                                    .child(speed_text),
                            )
                            .child(
                                div()
                                    .text_xs()
                                    .text_color(on_surface_variant)
                                    
                                    .child(eta_text),
                            ),
                    )
                    .child(
                            Button::new("chunk-collapse")
                                .ghost()
                                .xsmall()
                                .text_color(if self.chunk_panel_collapsed {
                                    surface_container_high
                                } else {
                                    primary
                                })
                                .child(
                                    div()
                                        .w(px(6.))
                                        .h(px(6.))
                                        .rounded_sm()
                                        .bg(if self.chunk_panel_collapsed {
                                            surface_container_high
                                        } else {
                                            primary
                                        }),
                                )
                                .on_click(cx.listener(move |this, _, _window, cx| {
                                    this.chunk_panel_collapsed =
                                        !this.chunk_panel_collapsed;
                                    cx.notify();
                                })),
                    ),
            )
            .when(!self.chunk_panel_collapsed, |this| {
                let selected_row = self.selected_row.and_then(|id| {
                    self.downloads.iter().find(|r| r.id == id)
                });
                let (done_count, total_count) = selected_row
                    .map(|r| {
                        let total = if r.size > 0 {
                            (r.size.div_ceil(8 * 1024 * 1024)).max(1)
                        } else {
                            1
                        };
                        let done = if r.size > 0 {
                            (r.downloaded.div_ceil(8 * 1024 * 1024)).min(total)
                        } else {
                            0
                        };
                        (done, total)
                    })
                    .unwrap_or((0, 1));
                let bots: Vec<String> = self.bot_usernames.clone();

                // Build chunk tiles
                let chunk_tiles: Vec<gpui_kit::AnyElement> = (0..90)
                    .map(|i| {
                        let cls = if i < done_count {
                            success
                        } else if selected_row
                            .map(|r| r.status == Status::Downloading)
                            .unwrap_or(false)
                            && i == done_count
                        {
                            primary
                        } else if selected_row
                            .map(|r| r.status == Status::Paused)
                            .unwrap_or(false)
                            && i < total_count
                        {
                            warning
                        } else if selected_row
                            .map(|r| r.status == Status::Failed)
                            .unwrap_or(false)
                            && i < 4
                        {
                            error
                        } else {
                            surface_container_highest
                        };
                        div()
                            .w(px(2.5))
                            .h(px(2.5))
                            .rounded_xs()
                            .bg(cls)
                            .into_any_element()
                    })
                    .collect();

                // Build bot lanes
                let bot_lanes: Vec<gpui_kit::AnyElement> = bots
                    .iter()
                    .enumerate()
                    .map(|(i, name)| {
                        let pct = selected_row
                            .map(|r| {
                                if r.size > 0 && !r.per_source.is_empty() {
                                    let src = r.per_source.get(i).copied().unwrap_or(0);
                                    ((src as f64 / r.size as f64) * 100.0).round() as u64
                                } else {
                                    0
                                }
                            })
                            .unwrap_or(0);
                        let speed = selected_row
                            .map(|r| {
                                if r.status == Status::Downloading && i < r.per_source.len() {
                                    format_speed(r.speed / r.per_source.len() as f64)
                                } else {
                                    "0 B/s".to_string()
                                }
                            })
                            .unwrap_or_else(|| "0 B/s".to_string());
                        div()
                            .flex()
                            .items_center()
                            .gap_2()
                            .px_2()
                            .py_1()
                            .rounded(px(6.))
                            .bg(surface_container)
                            .border_1()
                            .border_color(outline_variant)
                            .child(
                                div()
                                    .size(px(4.))
                                    .rounded_full()
                                    .bg(primary),
                            )
                            .child(
                                div()
                                    .text_xs()
                                    .text_color(on_surface)
                                    .truncate()
                                    .child(format!("@{}", name)),
                            )
                            .child(
                                div()
                                    .w(px(14.))
                                    .h(px(1.))
                                    .rounded_full()
                                    .bg(surface_container_highest)
                                    .child(
                                        div()
                                            .h_full()
                                            .w(px(pct as f32 * 0.14))
                                            .rounded_full()
                                            .bg(primary),
                                    ),
                            )
                            .child(
                                div()
                                    .w(px(12.))
                                    .text_xs()
                                    .text_color(on_surface_variant)
                                    
                                    .child(format!("#{}", i + 1)),
                            )
                            .child(
                                div()
                                    .w(px(32.))
                                    .text_xs()
                                    .text_color(on_surface_variant)
                                    
                                    .child(speed),
                            )
                            .into_any_element()
                    })
                    .collect();

                this.child(
                    div()
                        .px_2()
                        .py_1()
                        .flex()
                        .flex_col()
                        .gap_1()
                        .child(
                            div()
                                .flex()
                                .flex_wrap()
                                .gap_1()
                                .children(chunk_tiles),
                        )
                        .child(
                            h_flex()
                                .items_center()
                                .gap_2()
                                .flex_auto()
                                .pb_0()
                                .children(bot_lanes),
                        ),
                )
            })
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
                                v_flex().gap_3().child(section("Startup")).child(
                                    h_flex()
                                        .items_center()
                                        .justify_between()
                                        .child(
                                            div()
                                                .text_sm()
                                                .text_color(text)
                                                .child("Start on login"),
                                        )
                                        .child(
                                            Switch::new("start-on-login")
                                                .checked(self.start_on_login)
                                                .on_click(cx.listener(
                                                    |this, checked: &bool, _, cx| {
                                                        this.start_on_login = *checked;
                                                        cx.notify();
                                                    },
                                                )),
                                        ),
                                ),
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

fn init_tracing() {
    let dir = std::env::var_os("LOCALAPPDATA")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(std::env::temp_dir)
        .join("tgdl-ui")
        .join("logs");
    let _ = std::fs::create_dir_all(&dir);
    let file = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(dir.join("tgdl.log"));
    let Ok(file) = file else {
        return;
    };
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .with_writer(file)
        .with_ansi(false)
        .init();
}

fn main() {
    let kill = std::env::args()
        .skip(1)
        .any(|arg| arg == "kill" || arg == "--kill");
    if !acquire_single_instance() {
        notify_running(if kill { b"KILL" } else { b"SHOW" });
        return;
    }
    if kill {
        return;
    }
    init_tracing();
    tracing::info!("ui: starting");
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
                titlebar: Some(TitlebarOptions {
                    title: None,
                    appears_transparent: true,
                    traffic_light_position: None,
                }),
                ..Default::default()
            },
            cx,
            |window, cx| {
                force_dark_caption(window);
                if let Ok(handle) = HasWindowHandle::window_handle(window)
                    && let RawWindowHandle::Win32(win32) = handle.as_raw()
                {
                    MAIN_WINDOW.store(win32.hwnd.get(), Ordering::Relaxed);
                }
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
                    UiEvent::PoolReady(pool) => AppView::apply_pool_ready(app, pool),
                    UiEvent::ShowWindow => AppView::apply_show_window(app),
                    UiEvent::Shutdown => AppView::apply_shutdown(app),
                    UiEvent::Notice(message) => AppView::apply_notice(app, message),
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
