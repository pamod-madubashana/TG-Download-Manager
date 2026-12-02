<h1 align="center">TG Downloader</h1>

<p align="center">
  <img src="assets/project-icon.png" alt="TG Downloader" width="180" />
</p>

<p align="center">
  High-performance Telegram download manager built with pure Rust and GPUI, featuring multi-bot parallel downloads, realtime progress tracking, and a CLI mode.
</p>

<p align="center">
  <img src="https://img.shields.io/badge/version-0.1.0-blue" alt="Version" />
  <img src="https://img.shields.io/badge/license-GPL--3.0-green" alt="License" />
  <img src="https://img.shields.io/badge/rust-2024-orange" alt="Rust 2024" />
  <img src="https://img.shields.io/badge/platform-Windows-lightgrey" alt="Platform" />
  <img src="https://img.shields.io/badge/UI-GPUI-5b6cff" alt="GPUI" />
</p>

---

## Overview

**TG Downloader** (`tgdl`) is a single-binary Telegram download manager for Windows. It provides a native GPUI desktop interface by default and a command-line interface when arguments are passed.

## Features

- **Single binary**: `tgdl` opens the GUI; CLI commands run through the same executable.
- **Multi-bot acceleration**: Uses multiple Telegram bots for parallel chunked downloads.
- **Realtime queue UI**: Downloaded/total size, progress bar, percentage, speed, ETA, and completion time.
- **Pause/Resume**: Per-download pause control with prompt worker interruption.
- **Telegram listener**: Watches configured chats and queues incoming media.
- **Encrypted config**: Device-bound encrypted `config.tgdm` stored beside the binary.
- **CLI support**: Login, setup, listen, and download workflows.

## CLI Usage

```powershell
# Launch GUI
.\tgdl.exe

# Sign in configured bots
.\tgdl.exe login

# Prepare chat and add bots
.\tgdl.exe setup

# Listen for incoming media
.\tgdl.exe listen

# Download by Telegram link
.\tgdl.exe download <link> --output <dir>

# Dry run (resolve metadata only)
.\tgdl.exe download <link> --dry-run
```

## Build

```powershell
cargo build --release -p tgdl-ui
```

The release binary is produced as `target\release\tgdl.exe`.

## Configuration

Runtime configuration is stored in an encrypted, device-bound `config.tgdm` file beside the executable. It includes Telegram API credentials, bot tokens, chat settings, and download options.

## License

This project is licensed under the [GNU General Public License v3.0](LICENSE).
