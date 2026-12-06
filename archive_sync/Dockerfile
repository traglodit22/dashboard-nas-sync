ARG BUILD_FROM
FROM ${BUILD_FROM}

ARG WORKER_VERSION=0.15.0

RUN apk add --no-cache bash curl jq coreutils python3 openssh-client unzip exiftool \
    ffmpeg vips-tools vips-heif libheif-tools rclone \
    && rclone version | head -1

# Скачиваем готовый статический бинарь из публичного GitHub Release (без компиляции Rust на HA)
RUN set -euo pipefail; \
    case "$(uname -m)" in \
      x86_64) arch="amd64" ;; \
      aarch64|arm64) arch="aarch64" ;; \
      *) echo "Unsupported arch: $(uname -m)" >&2; exit 1 ;; \
    esac; \
    base="https://github.com/traglodit22/dashboard-nas-sync/releases/download/v${WORKER_VERSION}"; \
    curl -fsSL --retry 5 --retry-delay 2 "${base}/nas-sync-worker-${arch}" -o /usr/local/bin/nas-sync-worker; \
    curl -fsSL --retry 5 --retry-delay 2 "${base}/SHA256SUMS" -o /tmp/SHA256SUMS; \
    expected="$(awk -v f="nas-sync-worker-${arch}" '$2 == f { print $1 }' /tmp/SHA256SUMS)"; \
    test -n "$expected"; \
    echo "${expected}  /usr/local/bin/nas-sync-worker" | sha256sum -c -; \
    rm -f /tmp/SHA256SUMS; \
    chmod 755 /usr/local/bin/nas-sync-worker; \
    /usr/local/bin/nas-sync-worker --version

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
