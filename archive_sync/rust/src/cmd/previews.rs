use std::fs;
use std::path::{Component, Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{anyhow, Context, Result};
use base64::engine::general_purpose::STANDARD as BASE64;
use base64::Engine;
use dashmap::DashSet;
use reqwest::header::{AUTHORIZATION, CONTENT_TYPE};
use reqwest::{Client, Method, StatusCode};
use serde::{Deserialize, Serialize};
use tempfile::TempDir;
use tokio::process::Command;
use tokio::sync::Semaphore;
use tokio::task::JoinSet;
use tracing::{error, info, warn};

use crate::config::{read_token_file, AddonOptions};
use crate::http_client::build_http_client;

const BATCH_LIMIT: usize = 50;
const PREVIEW_PX: u32 = 320;
const QUALITY: u32 = 80;
const TOOL_TIMEOUT: Duration = Duration::from_secs(120);
const IDLE_SLEEP_SECS: u64 = 900;

#[derive(Debug, Clone, Deserialize)]
pub struct PreviewJob {
    #[serde(rename = "fileId")]
    pub file_id: String,
    #[serde(rename = "nasPath")]
    pub nas_path: Option<String>,
    #[serde(default)]
    pub mime: String,
    #[serde(rename = "needPreview", default)]
    pub need_preview: bool,
}

#[derive(Debug, Deserialize)]
struct QueueResponse {
    #[serde(default)]
    jobs: Vec<PreviewJob>,
    #[serde(default)]
    remaining: Option<i64>,
}

#[derive(Debug, Clone, Serialize)]
pub struct PreviewResult {
    #[serde(rename = "fileId")]
    pub file_id: String,
    pub ok: bool,
    #[serde(rename = "webpBase64", skip_serializing_if = "Option::is_none")]
    pub webp_base64: Option<String>,
    #[serde(rename = "durationSec", skip_serializing_if = "Option::is_none")]
    pub duration_sec: Option<f64>,
    #[serde(rename = "capturedAt", skip_serializing_if = "Option::is_none")]
    pub captured_at: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

#[derive(Debug, Serialize)]
struct ResultsPayload {
    results: Vec<PreviewResult>,
}

#[derive(Debug, Deserialize)]
struct PostReply {
    saved: Option<i64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BatchOutcome {
    Processed,
    Idle,
    Failed,
}

#[derive(Debug, Clone)]
pub struct PreviewsConfig {
    pub dashboard_url: String,
    pub token: String,
    pub files_root: PathBuf,
    pub parallel: usize,
}

pub async fn run_previews_service(options_path: &Path, once: bool) -> Result<()> {
    let client = build_http_client(Duration::from_secs(20), Some(Duration::from_secs(120)))?;
    let logged_tools = Arc::new(DashSet::new());

    loop {
        let opts = match AddonOptions::load(options_path) {
            Ok(o) => o,
            Err(err) => {
                error!(error = %err, "[previews] failed to load options");
                if once {
                    return Err(err);
                }
                tokio::time::sleep(Duration::from_secs(30)).await;
                continue;
            }
        };

        if !opts.previews_enabled {
            info!("[previews] disabled (previews_enabled != true)");
            if once {
                return Ok(());
            }
            std::future::pending::<()>().await;
        }

        let retry_delay = Duration::from_secs(opts.retry_delay_seconds.max(5));
        let base_url = opts.service_url.trim().trim_end_matches('/').to_string();
        let token = read_token_file(&opts.token_file);

        if base_url.is_empty() || token.is_none() {
            warn!("[previews] service_url or token missing");
            if once {
                anyhow::bail!("service_url or token missing");
            }
            tokio::time::sleep(retry_delay).await;
            continue;
        }

        let cfg = PreviewsConfig {
            dashboard_url: base_url,
            token: token.unwrap(),
            files_root: fs::canonicalize(&opts.files_root).unwrap_or_else(|_| opts.files_root.clone()),
            parallel: opts.effective_previews_parallel(),
        };

        let outcome = run_preview_batch(&client, &cfg, &logged_tools).await;
        if once {
            return match outcome {
                BatchOutcome::Failed => anyhow::bail!("preview batch failed"),
                BatchOutcome::Processed | BatchOutcome::Idle => Ok(()),
            };
        }

        match outcome {
            BatchOutcome::Processed => {} // immediately pull next batch
            BatchOutcome::Idle => tokio::time::sleep(Duration::from_secs(IDLE_SLEEP_SECS)).await,
            BatchOutcome::Failed => tokio::time::sleep(retry_delay).await,
        }
    }
}

pub async fn run_preview_batch(
    client: &Client,
    cfg: &PreviewsConfig,
    logged_tools: &Arc<DashSet<String>>,
) -> BatchOutcome {
    let url = format!("{}/api/sync/nas/previews?limit={BATCH_LIMIT}", cfg.dashboard_url);
    let (status, raw) = api_request(client, Method::GET, &url, &cfg.token, None).await;
    if status == Some(StatusCode::NOT_FOUND) {
        info!("[previews] dashboard has no /api/sync/nas/previews yet");
        return BatchOutcome::Idle;
    }
    if status != Some(StatusCode::OK) {
        warn!(status = ?status, "[previews] queue request failed");
        return BatchOutcome::Failed;
    }
    let queue: QueueResponse = match raw.and_then(|b| serde_json::from_slice(&b).ok()) {
        Some(q) => q,
        None => {
            warn!("[previews] invalid queue JSON response");
            return BatchOutcome::Failed;
        }
    };
    if queue.jobs.is_empty() {
        info!(remaining = ?queue.remaining, "[previews] queue empty");
        return BatchOutcome::Idle;
    }

    let started = Instant::now();
    let total = queue.jobs.len();
    let sem = Arc::new(Semaphore::new(cfg.parallel.clamp(1, 8)));
    let root = Arc::new(cfg.files_root.clone());

    let mut set = JoinSet::new();
    for (idx, job) in queue.jobs.into_iter().enumerate() {
        let permit = sem.clone().acquire_owned().await.unwrap();
        let root_c = root.clone();
        let logged_c = logged_tools.clone();
        set.spawn(async move {
            let _permit = permit;
            let res = handle_job(&root_c, &job, &logged_c).await;
            (idx, res)
        });
    }

    let mut indexed = Vec::with_capacity(total);
    while let Some(joined) = set.join_next().await {
        if let Ok(item) = joined {
            indexed.push(item);
        }
    }
    indexed.sort_by_key(|(i, _)| *i);
    let results: Vec<PreviewResult> = indexed.into_iter().map(|(_, r)| r).collect();
    let ok_count = results.iter().filter(|r| r.ok).count();

    let post_url = format!("{}/api/sync/nas/previews", cfg.dashboard_url);
    let body = serde_json::to_vec(&ResultsPayload { results }).unwrap_or_default();
    let (post_status, reply_raw) = api_request(client, Method::POST, &post_url, &cfg.token, Some(body)).await;
    let saved = reply_raw
        .and_then(|b| serde_json::from_slice::<PostReply>(&b).ok())
        .and_then(|r| r.saved);

    info!(
        batch = total,
        ok = ok_count,
        failed = total - ok_count,
        saved = ?saved,
        elapsed_sec = started.elapsed().as_secs(),
        remaining = ?queue.remaining,
        status = ?post_status,
        "[previews] batch finished"
    );

    if post_status == Some(StatusCode::OK) {
        BatchOutcome::Processed
    } else {
        BatchOutcome::Failed
    }
}

async fn api_request(
    client: &Client,
    method: Method,
    url: &str,
    token: &str,
    json_bytes: Option<Vec<u8>>,
) -> (Option<StatusCode>, Option<Vec<u8>>) {
    for attempt in 1..=3usize {
        let mut req = client
            .request(method.clone(), url)
            .header(AUTHORIZATION, format!("Bearer {token}"))
            .header("X-NAS-Agent-Id", "archive-previews");
        if let Some(ref body) = json_bytes {
            req = req.header(CONTENT_TYPE, "application/json").body(body.clone());
        }
        match req.send().await {
            Ok(resp) => {
                let code = resp.status();
                if code == StatusCode::BAD_GATEWAY || code == StatusCode::GATEWAY_TIMEOUT {
                    if attempt < 3 {
                        tokio::time::sleep(Duration::from_secs(3 * attempt as u64)).await;
                        continue;
                    }
                    return (Some(code), None);
                }
                let bytes = resp.bytes().await.ok().map(|b| b.to_vec());
                return (Some(code), bytes);
            }
            Err(_) => {
                if attempt < 3 {
                    tokio::time::sleep(Duration::from_secs(3 * attempt as u64)).await;
                }
            }
        }
    }
    (None, None)
}

pub fn safe_nas_path(root: &Path, rel: &str) -> Option<PathBuf> {
    let trimmed = rel.trim().trim_start_matches('/');
    if trimmed.is_empty() || trimmed.contains('\0') {
        return None;
    }
    let mut clean = PathBuf::new();
    for comp in Path::new(trimmed).components() {
        match comp {
            Component::Normal(p) => clean.push(p),
            Component::CurDir => {}
            Component::ParentDir | Component::RootDir | Component::Prefix(_) => return None,
        }
    }
    if clean.as_os_str().is_empty() {
        return None;
    }
    let canonical_root = fs::canonicalize(root).unwrap_or_else(|_| root.to_path_buf());
    let resolved = fs::canonicalize(canonical_root.join(clean)).ok()?;
    if resolved != canonical_root && resolved.starts_with(&canonical_root) {
        Some(resolved)
    } else {
        None
    }
}

pub async fn handle_job(
    files_root: &Path,
    job: &PreviewJob,
    logged_tools: &DashSet<String>,
) -> PreviewResult {
    let mut result = PreviewResult {
        file_id: job.file_id.clone(),
        ok: false,
        webp_base64: None,
        duration_sec: None,
        captured_at: None,
        error: None,
    };

    let Some(path) = job
        .nas_path
        .as_deref()
        .and_then(|rel| safe_nas_path(files_root, rel))
        .filter(|p| p.is_file())
    else {
        result.error = Some("file not found on NAS".to_string());
        return result;
    };

    let outcome: Result<()> = async {
        if job.mime.starts_with("video/") {
            let (duration, created) = video_probe(&path).await;
            if let Some(d) = duration {
                result.duration_sec = Some((d * 100.0).round() / 100.0);
            }
            if let Some(c) = created {
                result.captured_at = Some(c);
            }
            if job.need_preview {
                let webp = video_preview(&path, duration).await?;
                result.webp_base64 = Some(BASE64.encode(webp));
            }
        } else if job.need_preview {
            let webp = photo_preview(&path, logged_tools).await?;
            result.webp_base64 = Some(BASE64.encode(webp));
        }
        Ok(())
    }
    .await;

    match outcome {
        Ok(()) => result.ok = true,
        Err(err) => {
            let msg: String = err.to_string().chars().take(300).collect();
            result.error = Some(msg);
        }
    }
    result
}

async fn run_niced(program: &str, args: &[&str]) -> Result<std::process::Output> {
    let mut cmd = Command::new("nice");
    cmd.arg("-n")
        .arg("10")
        .arg(program)
        .args(args)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);

    let child = cmd
        .spawn()
        .with_context(|| format!("failed to spawn {program}"))?;
    match tokio::time::timeout(TOOL_TIMEOUT, child.wait_with_output()).await {
        Ok(res) => res.with_context(|| format!("{program} wait failed")),
        Err(_) => Err(anyhow!("{program} timed out after {}s", TOOL_TIMEOUT.as_secs())),
    }
}

fn note_tool_error(logged_tools: &DashSet<String>, tool: &str, stderr: &str) {
    if logged_tools.insert(tool.to_string()) {
        let snippet: String = stderr.trim().chars().take(1500).collect();
        warn!(tool, error = %snippet, "[previews] tool error (first)");
    }
}

async fn vipsthumbnail(src: &Path, out: &Path) -> Result<std::process::Output> {
    let size = format!("{PREVIEW_PX}x{PREVIEW_PX}");
    let out_spec = format!("{}[Q={QUALITY}]", out.display());
    let src_s = src.to_string_lossy();
    run_niced("vipsthumbnail", &[&src_s, "--size", &size, "-o", &out_spec]).await
}

async fn photo_preview(path: &Path, logged_tools: &DashSet<String>) -> Result<Vec<u8>> {
    let tmp = TempDir::new().context("failed to create temp dir")?;
    let ext = path
        .extension()
        .and_then(|e| e.to_str())
        .map(|s| format!(".{}", s.to_ascii_lowercase()))
        .unwrap_or_default();
    let src = tmp.path().join(format!("src{ext}"));
    // Sequential copy into /tmp avoids minute-long random seek reads over SMB.
    tokio::fs::copy(path, &src)
        .await
        .context("failed to copy photo to /tmp")?;

    let out = tmp.path().join("p.webp");
    let mut res = vipsthumbnail(&src, &out).await?;

    let is_heif = ext == ".heic" || ext == ".heif";
    if (!res.status.success() || !out.is_file()) && is_heif {
        let first_err = String::from_utf8_lossy(&res.stderr).trim().to_string();
        let jpg = tmp.path().join("src.jpg");
        let src_s = src.to_string_lossy().into_owned();
        let jpg_s = jpg.to_string_lossy().into_owned();
        let conv = run_niced("heif-convert", &["-q", "90", &src_s, &jpg_s]).await?;
        if conv.status.success() && jpg.is_file() {
            res = vipsthumbnail(&jpg, &out).await?;
        } else {
            let conv_err = String::from_utf8_lossy(&conv.stderr).trim().to_string();
            let detail = if conv_err.is_empty() { first_err } else { conv_err };
            note_tool_error(logged_tools, "heif-convert", &detail);
        }
    }

    if !res.status.success() || !out.is_file() {
        let err = String::from_utf8_lossy(&res.stderr).trim().to_string();
        note_tool_error(logged_tools, "vipsthumbnail", &err);
        let tail: String = err.chars().rev().take(300).collect::<String>().chars().rev().collect();
        anyhow::bail!("vipsthumbnail: {tail}");
    }

    tokio::fs::read(&out).await.context("failed to read webp preview")
}

async fn video_probe(path: &Path) -> (Option<f64>, Option<String>) {
    let p = path.to_string_lossy();
    let Ok(res) = run_niced(
        "ffprobe",
        &[
            "-v",
            "error",
            "-show_entries",
            "format=duration:format_tags=creation_time",
            "-of",
            "json",
            &p,
        ],
    )
    .await
    else {
        return (None, None);
    };
    if !res.status.success() {
        return (None, None);
    }
    let Ok(val) = serde_json::from_slice::<serde_json::Value>(&res.stdout) else {
        return (None, None);
    };
    let fmt = val.get("format");
    let duration = fmt
        .and_then(|f| f.get("duration"))
        .and_then(|d| {
            d.as_f64()
                .or_else(|| d.as_str().and_then(|s| s.parse::<f64>().ok()))
        })
        .filter(|d| d.is_finite() && *d > 0.0);
    let created = fmt
        .and_then(|f| f.get("tags"))
        .and_then(|t| t.get("creation_time"))
        .and_then(|c| c.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string);
    (duration, created)
}

async fn video_preview(path: &Path, duration: Option<f64>) -> Result<Vec<u8>> {
    let seek = duration.map(|d| (d / 2.0).min(1.0)).unwrap_or(0.0);
    let seek_s = format!("{seek:.2}");
    let p = path.to_string_lossy();
    let vf = format!("scale={PREVIEW_PX}:{PREVIEW_PX}:force_original_aspect_ratio=decrease");
    let q = QUALITY.to_string();
    let res = run_niced(
        "ffmpeg",
        &[
            "-hide_banner",
            "-loglevel",
            "error",
            "-ss",
            &seek_s,
            "-i",
            &p,
            "-frames:v",
            "1",
            "-vf",
            &vf,
            "-f",
            "webp",
            "-quality",
            &q,
            "pipe:1",
        ],
    )
    .await?;

    if !res.status.success() || res.stdout.is_empty() {
        let err: String = String::from_utf8_lossy(&res.stderr).chars().take(200).collect();
        anyhow::bail!("ffmpeg: {err}");
    }
    Ok(res.stdout)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn safe_nas_path_rejects_traversal() {
        let dir = TempDir::new().unwrap();
        let ok_file = dir.path().join("photo.jpg");
        fs::write(&ok_file, b"abc").unwrap();
        assert!(safe_nas_path(dir.path(), "photo.jpg").is_some());
        assert!(safe_nas_path(dir.path(), "../etc/passwd").is_none());
        assert!(safe_nas_path(dir.path(), "").is_none());
    }
}
