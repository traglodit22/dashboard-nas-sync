use std::fs;
use std::path::{Component, Path, PathBuf};
use std::time::Duration;

use anyhow::{anyhow, Context, Result};
use futures_util::StreamExt;
use reqwest::header::RANGE;
use reqwest::{Client, Method, StatusCode};
use serde::{Deserialize, Serialize};
use tokio::fs::OpenOptions;
use tokio::io::AsyncWriteExt;
use tracing::{error, info, warn};

use crate::cmd::api::md5_of_file;
use crate::config::{AddonOptions, read_token_file};
use crate::http_client::{build_http_client, send_with_retry, RetryPolicy};
use crate::mount::MountGuard;

const POLL_INTERVAL_SECS: u64 = 900;
const DOWNLOAD_RETRIES: usize = 8;
const COMPLETE_CHUNK_SIZE: usize = 100;

#[derive(Debug, Clone)]
pub struct BackupTarget {
    pub service_url: String,
    pub token: String,
    pub agent_id: String,
    pub project: String,
    pub backup_root: PathBuf,
    pub batch_size: usize,
}

#[derive(Debug, Deserialize)]
struct ManifestResponse {
    #[serde(rename = "schemaVersion")]
    schema_version: u32,
    #[serde(default)]
    runs: Vec<ManifestRun>,
}

#[derive(Debug, Deserialize)]
struct ManifestRun {
    #[serde(rename = "runId", alias = "run_id")]
    run_id: String,
    #[serde(default)]
    objects: Vec<ManifestObject>,
}

#[derive(Debug, Deserialize)]
struct ManifestObject {
    role: String,
    key: String,
    #[serde(rename = "relativePath")]
    relative_path: String,
    #[serde(rename = "sizeBytes")]
    size_bytes: u64,
    #[serde(rename = "md5Hex")]
    md5_hex: Option<String>,
    #[serde(rename = "gcsGeneration")]
    gcs_generation: Option<String>,
    #[serde(rename = "downloadUrl")]
    download_url: String,
}

#[derive(Debug, Clone, Serialize)]
struct Receipt {
    #[serde(rename = "runId")]
    run_id: String,
    role: String,
    key: String,
    #[serde(rename = "sizeBytes")]
    size_bytes: u64,
    #[serde(rename = "md5Hex")]
    md5_hex: String,
    #[serde(rename = "gcsGeneration")]
    gcs_generation: Option<String>,
}

#[derive(Debug, Serialize)]
struct CompletePayload<'a> {
    receipts: &'a [Receipt],
}

#[derive(Debug, Default, PartialEq, Eq)]
pub struct SyncStats {
    pub downloaded: usize,
    pub failed: usize,
    pub batches: usize,
}

/// Runs either a single pass (`once = true`) or the persistent daemon loop matching
/// `services.d/archive-sync/run`.
pub async fn run_backup_service(
    options_path: &Path,
    mount_base: PathBuf,
    once: bool,
) -> Result<()> {
    let api_client = build_http_client(Duration::from_secs(20), Some(Duration::from_secs(180)))?;
    let download_client = build_http_client(Duration::from_secs(30), None)?;

    loop {
        let opts = match AddonOptions::load(options_path) {
            Ok(o) => o,
            Err(err) => {
                error!(error = %err, "failed to load options");
                if once {
                    return Err(err);
                }
                tokio::time::sleep(Duration::from_secs(30)).await;
                continue;
            }
        };

        let retry_delay = Duration::from_secs(opts.retry_delay_seconds.max(5));
        let guard = MountGuard::new(opts.mount_check_enabled, mount_base.clone(), Duration::ZERO);

        if opts.backup_enabled {
            // 1. Extra projects (`backup_projects_json`)
            for project in opts.valid_extra_backup_projects() {
                let Some(token) = read_token_file(&project.token_file) else {
                    warn!(slug = %project.slug, "skipping backup project: empty/missing token");
                    continue;
                };
                let target = BackupTarget {
                    service_url: project.service_url,
                    token,
                    agent_id: project.worker_id,
                    project: project.slug,
                    backup_root: opts.backup_destination_root.clone(),
                    batch_size: opts.batch_size.clamp(1, 500),
                };
                if let Err(err) = sync_project(&api_client, &download_client, &guard, &target).await {
                    warn!(project = %target.project, error = %err, "extra backup project pass failed");
                }
            }

            // 2. Primary Dashboard project
            if !opts.service_url.trim().is_empty() {
                if let Some(token) = read_token_file(&opts.token_file) {
                    let target = BackupTarget {
                        service_url: opts.service_url.clone(),
                        token,
                        agent_id: opts.worker_id.clone(),
                        project: opts.backup_project_name.clone(),
                        backup_root: opts.backup_destination_root.clone(),
                        batch_size: opts.batch_size.clamp(1, 500),
                    };
                    if let Err(err) =
                        sync_project(&api_client, &download_client, &guard, &target).await
                    {
                        warn!(project = %target.project, error = %err, "primary backup pass failed");
                        if once {
                            return Err(err);
                        }
                    }
                } else {
                    warn!(token_file = %opts.token_file.display(), "backup token missing");
                    if once {
                        anyhow::bail!("backup token missing");
                    }
                    tokio::time::sleep(retry_delay).await;
                    continue;
                }
            } else if !once {
                tokio::time::sleep(retry_delay).await;
                continue;
            }
        } else {
            info!("backup disabled (backup_enabled != true)");
        }

        if once {
            return Ok(());
        }
        tokio::time::sleep(Duration::from_secs(POLL_INTERVAL_SECS)).await;
    }
}

/// Runs manifest → resumable download → verify → complete until the queue is drained.
pub async fn sync_project(
    api_client: &Client,
    download_client: &Client,
    guard: &MountGuard,
    target: &BackupTarget,
) -> Result<SyncStats> {
    let base = target.service_url.trim_end_matches('/');
    let manifest_url = format!(
        "{base}/api/sync/nas/backups/manifest?limit={}&project={}",
        target.batch_size, target.project
    );
    let complete_url = format!("{base}/api/sync/nas/backups/complete");
    let mut stats = SyncStats::default();

    loop {
        // Strict mount check BEFORE mkdir: creating a dir on an unmounted share blocks HA Supervisor remount.
        guard
            .require_mounted(&target.backup_root)
            .map_err(|msg| anyhow!("[backup] {msg}"))?;
        tokio::fs::create_dir_all(&target.backup_root)
            .await
            .with_context(|| format!("failed to create {}", target.backup_root.display()))?;

        let resp = send_with_retry::<()>(
            api_client,
            Method::GET,
            &manifest_url,
            &target.token,
            Some(&target.agent_id),
            None,
            RetryPolicy::default(),
        )
        .await
        .context("manifest fetch failed")?;

        let manifest: ManifestResponse = resp.json().await.context("invalid manifest JSON")?;
        if manifest.schema_version != 1 {
            anyhow::bail!("unsupported manifest schemaVersion {}", manifest.schema_version);
        }
        if manifest.runs.is_empty() {
            break;
        }

        stats.batches += 1;
        let mut receipts = Vec::new();

        for run in manifest.runs {
            for obj in run.objects {
                if run.run_id.is_empty()
                    || obj.role.is_empty()
                    || obj.key.is_empty()
                    || obj.relative_path.is_empty()
                    || obj.download_url.is_empty()
                {
                    continue;
                }
                let Some(dest) = safe_join_relative(&target.backup_root, &obj.relative_path) else {
                    warn!(rel = %obj.relative_path, "skipping unsafe relativePath in manifest");
                    stats.failed += 1;
                    continue;
                };

                // Re-check mount before touching any subdirectory.
                guard
                    .require_mounted(&dest)
                    .map_err(|msg| anyhow!("[backup] {msg}"))?;

                match download_and_verify(download_client, &dest, &obj, &target.token).await {
                    Ok((actual_size, actual_md5)) => {
                        let gen = obj.gcs_generation.filter(|g| !g.is_empty());
                        receipts.push(Receipt {
                            run_id: run.run_id.clone(),
                            role: obj.role,
                            key: obj.key,
                            size_bytes: actual_size,
                            md5_hex: actual_md5,
                            gcs_generation: gen,
                        });
                        stats.downloaded += 1;
                    }
                    Err(err) => {
                        warn!(run_id = %run.run_id, role = %obj.role, error = %err, "backup object download failed");
                        stats.failed += 1;
                    }
                }
            }
        }

        if receipts.is_empty() {
            // Avoid tight infinite loop when all objects in the manifest failed.
            break;
        }

        for chunk in receipts.chunks(COMPLETE_CHUNK_SIZE) {
            let payload = CompletePayload { receipts: chunk };
            send_with_retry(
                api_client,
                Method::POST,
                &complete_url,
                &target.token,
                Some(&target.agent_id),
                Some(&payload),
                RetryPolicy::default(),
            )
            .await
            .context("complete receipts POST failed")?;
        }
        info!(project = %target.project, count = receipts.len(), "backup batch completed");
    }

    Ok(stats)
}

async fn download_and_verify(
    client: &Client,
    dest: &Path,
    obj: &ManifestObject,
    token: &str,
) -> Result<(u64, String)> {
    let parent = dest
        .parent()
        .ok_or_else(|| anyhow!("destination has no parent: {}", dest.display()))?;
    tokio::fs::create_dir_all(parent).await?;

    // Clean up legacy `*.archive-sync.tmp.*` files.
    cleanup_legacy_temps(dest);

    let part_path = PathBuf::from(format!("{}.archive-sync.part", dest.display()));

    let mut last_err: Option<anyhow::Error> = None;
    for attempt in 1..=DOWNLOAD_RETRIES {
        let existing_len = tokio::fs::metadata(&part_path)
            .await
            .map(|m| m.len())
            .unwrap_or(0);

        // If already full size, verify directly without hitting the network again.
        if existing_len == obj.size_bytes && obj.size_bytes > 0 {
            break;
        }
        // If somehow larger than expected, reset.
        let resume_from = if existing_len > obj.size_bytes {
            let _ = tokio::fs::remove_file(&part_path).await;
            0
        } else {
            existing_len
        };

        let mut req = client.get(&obj.download_url);
        if resume_from > 0 {
            req = req.header(RANGE, format!("bytes={resume_from}-"));
        }
        // Only attach Bearer header if URL doesn't look like a pre-signed external GCS URL,
        // or if it's a transport download URL on the dashboard. Actually curl didn't send
        // Authorization on download_url (signed token is in query); keep behavior identical
        // unless needed — wait: dashboard transportDownloadUrl uses signed query token.
        let _ = token;

        match req.send().await {
            Ok(resp) => {
                let status = resp.status();
                if status == StatusCode::RANGE_NOT_SATISFIABLE {
                    let cur = tokio::fs::metadata(&part_path)
                        .await
                        .map(|m| m.len())
                        .unwrap_or(0);
                    if cur == obj.size_bytes {
                        break;
                    }
                    let _ = tokio::fs::remove_file(&part_path).await;
                    last_err = Some(anyhow!("HTTP 416 range mismatch, reset part"));
                } else if status == StatusCode::PARTIAL_CONTENT || status == StatusCode::OK {
                    let append = status == StatusCode::PARTIAL_CONTENT && resume_from > 0;
                    match stream_response_to_part(resp, &part_path, append).await {
                        Ok(()) => {
                            last_err = None;
                            break;
                        }
                        Err(err) => {
                            last_err = Some(err);
                        }
                    }
                } else {
                    last_err = Some(anyhow!("download HTTP {status}"));
                }
            }
            Err(err) => {
                last_err = Some(anyhow!("download error: {err}"));
            }
        }

        if attempt < DOWNLOAD_RETRIES {
            tokio::time::sleep(Duration::from_secs(5)).await;
        }
    }

    if let Some(err) = last_err {
        return Err(err);
    }

    let actual_size = tokio::fs::metadata(&part_path)
        .await
        .context("part file missing after download")?
        .len();
    if actual_size != obj.size_bytes {
        let _ = tokio::fs::remove_file(&part_path).await;
        anyhow::bail!(
            "size mismatch for {}: got {actual_size}, expected {}",
            dest.display(),
            obj.size_bytes
        );
    }

    let actual_md5 = md5_of_file(&part_path).await?;
    if let Some(expected_md5) = obj.md5_hex.as_deref().filter(|s| !s.is_empty()) {
        if !actual_md5.eq_ignore_ascii_case(expected_md5) {
            let _ = tokio::fs::remove_file(&part_path).await;
            anyhow::bail!(
                "md5 mismatch for {}: got {actual_md5}, expected {expected_md5}",
                dest.display()
            );
        }
    }

    tokio::fs::rename(&part_path, dest).await?;
    Ok((actual_size, actual_md5))
}

async fn stream_response_to_part(
    resp: reqwest::Response,
    part_path: &Path,
    append: bool,
) -> Result<()> {
    let mut opts = OpenOptions::new();
    opts.create(true).write(true);
    if append {
        opts.append(true);
    } else {
        opts.truncate(true);
    }
    let mut file = opts.open(part_path).await?;
    let mut stream = resp.bytes_stream();
    while let Some(chunk_res) = stream.next().await {
        let chunk = chunk_res.context("stream interrupted")?;
        file.write_all(&chunk).await?;
    }
    file.flush().await?;
    file.sync_all().await?;
    Ok(())
}

fn cleanup_legacy_temps(dest: &Path) {
    let Some(parent) = dest.parent() else { return };
    let Some(name) = dest.file_name().and_then(|n| n.to_str()) else {
        return;
    };
    let prefix = format!("{name}.archive-sync.tmp.");
    if let Ok(entries) = fs::read_dir(parent) {
        for entry in entries.flatten() {
            if let Some(fname) = entry.file_name().to_str() {
                if fname.starts_with(&prefix) {
                    let _ = fs::remove_file(entry.path());
                }
            }
        }
    }
}

fn safe_join_relative(root: &Path, rel: &str) -> Option<PathBuf> {
    if rel.is_empty() || rel.contains('\0') {
        return None;
    }
    let mut clean = PathBuf::new();
    for comp in Path::new(rel).components() {
        match comp {
            Component::Normal(p) => clean.push(p),
            Component::CurDir => {}
            Component::ParentDir | Component::RootDir | Component::Prefix(_) => return None,
        }
    }
    if clean.as_os_str().is_empty() {
        return None;
    }
    Some(root.join(clean))
}

