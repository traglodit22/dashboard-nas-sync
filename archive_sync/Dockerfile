ARG BUILD_FROM
ARG BUILD_VERSION=0.14.0
ARG BUILD_ARCH=amd64

# Stage 1: статическая сборка nas-sync-worker под Alpine (musl, ring, без OpenSSL/cmake)
FROM rust:alpine AS rust-builder
RUN apk add --no-cache musl-dev
WORKDIR /src
COPY rust/Cargo.toml rust/Cargo.lock ./
COPY rust/src ./src
RUN cargo build --release --locked

# Stage 2: финальный образ Home Assistant add-on (Alpine 3.24)
# На Этапе 1 (api + backup на Rust) сохраняем python3/jq/curl для previews/gdrive/import;
# после Этапа 4 они будут удалены.
FROM ${BUILD_FROM}

ARG BUILD_VERSION
ARG BUILD_ARCH

LABEL \
  io.hass.name="Archive Sync Worker" \
  io.hass.description="Resumable file synchronization worker for a mounted storage share" \
  io.hass.arch="${BUILD_ARCH}" \
  io.hass.type="addon" \
  io.hass.version="${BUILD_VERSION}" \
  org.opencontainers.image.source="https://github.com/traglodit22/dashboard-nas-sync"

RUN apk add --no-cache bash curl jq coreutils python3 openssh-client unzip exiftool \
    ffmpeg vips-tools vips-heif libheif-tools rclone \
    && rclone version | head -1

COPY --from=rust-builder /src/target/release/nas-sync-worker /usr/local/bin/nas-sync-worker
COPY rootfs /

RUN chmod 755 /usr/local/bin/nas-sync-worker \
  /etc/services.d/archive-sync/run \
  /etc/services.d/archive-sync-api/run \
  /etc/services.d/archive-sync-tunnel/run \
  /etc/services.d/archive-sync-import/run \
  /etc/services.d/archive-sync-previews/run \
  /etc/services.d/archive-sync-gdrive/run \
  /usr/local/bin/archive-sync \
  /usr/local/bin/archive-sync-api \
  /usr/local/bin/archive-import \
  /usr/local/bin/archive-previews \
  /usr/local/bin/archive-sync-gdrive \
  /usr/local/bin/archive-import-legacy
