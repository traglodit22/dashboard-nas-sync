# `nas-sync-worker` (100% Rust)

Единый статический Rust-бинарь для Home Assistant add-on `archive_sync` (`traglodit22/dashboard-nas-sync`).
Заменяет все 6 сервисов (без `python3`, `jq`, `unzip` и legacy-скриптов):

- `nas-sync-worker api` — HTTP `:8099` + HTTPS `:8443` с бесшовным TLS hot-reload (`ArcSwap`), Bearer + `lanSign` HMAC, CORS/MIME v0.13.9, `Range` (206), потоковый `PUT` с `X-Content-MD5` и per-path lock.
- `nas-sync-worker backup [--once]` — multi-project резервное копирование с `Range`-докачкой `.archive-sync.part`, MD5 и строгим `st_dev` mount-check.
- `nas-sync-worker previews [--once]` — `Semaphore`-пул превью галереи с `/tmp` staging и `kill_on_drop` (`vipsthumbnail` / `heif-convert` / `ffmpeg` / `ffprobe`).
- `nas-sync-worker gdrive [--once]` — ночная копия NAS → Google Drive (`rclone`), UTC-окно, кэш `du`/`size`, pre-flight `--dry-run`, параллельный sync, парсер JSON-логов, редакция секретов, очистка `_versions`.
- `nas-sync-worker import [--once]` — потоковый обход SMB с idle-watchdog, журнал `/data/import-journal` (`reserve` → `rename` → `commit`), `exiftool -stay_open`, Apple Photos CSV/ZIP/sidecar, сохранение неимпортируемых файлов.
- `nas-sync-worker tunnel` — reverse SSH-туннель на VPS с нормализацией PEM-ключа и авторестартом.

## Локальная разработка и тесты

```bash
cd archive_sync/rust
cargo clippy --all-targets -- -D warnings
cargo test --locked -- --test-threads=1
```

## Доставка в Home Assistant

[`build-archive-sync.yml`](../../.github/workflows/build-archive-sync.yml) собирает статические Alpine musl-бинари (`amd64` + нативный `aarch64`) и публикует их вместе с `SHA256SUMS` в публичный GitHub Release `v<version>`. `Dockerfile` на HA скачивает готовый бинарь и сверяет SHA-256 за несколько секунд.
