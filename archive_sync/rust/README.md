# `nas-sync-worker` (Rust)

Единый статический Rust-бинарь для Home Assistant add-on `archive_sync` (`addons/nas_sync/` ↔ `traglodit22/dashboard-nas-sync`).

## Реализованные подкоманды (Этап 0 + Этап 1)

- `nas-sync-worker api` — замена `archive-sync-api`:
  - HTTP `:8099` + опциональный HTTPS `:8443` с **бесшовным hot-reload TLS-сертификатов** (`ArcSwap`, без `os._exit(0)` и обрыва активных загрузок).
  - Constant-time проверка Bearer-токенов и read-only подписанных LAN-ссылок (`HMAC-SHA256(token, "{path}|{exp}")`, совместимо с `src/lib/nasFiles/lanSign.ts`).
  - CORS allowlist + `OPTIONS` preflight + media `Content-Type` + `X-Content-Type-Options: nosniff` + `Content-Disposition: attachment` для `.svg`/`.html`/`.js` (контракт v0.13.9).
  - Потоковые `GET`/`HEAD` с `Range` (206), потоковый `PUT` с `X-Content-MD5` (422 при несовпадении), per-path async lock, `fsync` + atomic rename, `DELETE`, `stat`/`list`/`exists`, `/api/ping`, `/api/status`, `/api/start|pause|stop|resume`.
  - Единая проверка монтирования (`st_dev` против `NAS_MOUNT_BASE`) с TTL-кэшем 5 с → `503 storage not mounted`.
- `nas-sync-worker backup [--once]` — замена `archive-sync` + `services.d/archive-sync/run`:
  - Multi-project цикл (`backup_projects_json` + основной проект).
  - Строгая проверка монтирования **до** `create_dir_all`.
  - Докачка `.archive-sync.part` через `Range`, очистка старых `*.archive-sync.tmp.*`, сверка размера и MD5, атомарный `rename`, батчевая отправка квитанций в `/api/sync/nas/backups/complete`.

## Локальная разработка и тесты

```bash
cd addons/nas_sync/rust
cargo test
```

## Сборка для Home Assistant (multi-arch `amd64` + `aarch64` → GHCR)

Готовый workflow в этом репозитории: [`build-archive-sync.yml`](../../.github/workflows/build-archive-sync.yml).
Образ публикуется в `ghcr.io/traglodit22/archive_sync-{arch}` (`amd64` + `aarch64`), поэтому Home Assistant скачивает готовый образ за ~5 секунд без компиляции Rust на HA-хосте.
