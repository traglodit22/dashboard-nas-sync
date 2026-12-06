use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::OnceLock;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{anyhow, Context, Result};
use chrono::{DateTime, NaiveDate, SecondsFormat, Utc};
use regex::Regex;
use reqwest::header::{AUTHORIZATION, CONTENT_TYPE};
use reqwest::{Client, StatusCode};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tempfile::NamedTempFile;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::Command;
use tokio::task::JoinSet;
use tracing::{error, info, warn};
use uuid::Uuid;

use crate::config::{read_token_file, AddonOptions};
use crate::http_client::build_http_client;
use crate::mount::{MountGuard, MountState};

pub const REMOTES: &[&str] = &["gdrive1", "gdrive2"];
const DEST_DIR: &str = "NAS";
const VERSIONS_DIR: &str = "_versions";
const DAY_SECS: f64 = 86_400.0;
const STATS_TTL_SECS: f64 = 20.0 * 3600.0;
const DU_TTL_SECS: f64 = 7.0 * 86_400.0;
const CLEANUP_EVERY_SECS: f64 = 7.0 * DAY_SECS;
const KEEP_ERRORS: usize = 20;
const ERROR_CHARS: usize = 300;
const PROBE_TIMEOUT_SECS: u64 = 120;
const SCAN_TIMEOUT_SECS: u64 = 3600;

const RCLONE_CONFIG_FALLBACKS: &[&str] = &[
    "/homeassistant/rclone.conf",
    "/homeassistant/.rclone/rclone.conf",
    "/homeassistant/.config/rclone/rclone.conf",
    "/config/rclone.conf",
];

const SEVERITY: &[&str] = &[
    "ok",
    "partial",
    "error",
    "too_many_deletes",
    "auth_error",
    "storage_unavailable",
];

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlanItem {
    pub dir: String,
    pub remote: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RunOutcome {
    Ok,
    Fail,
    Unavailable,
}

#[derive(Debug, Clone)]
pub struct GdriveConfig {
    pub dashboard_url: String,
    pub token: String,
    pub files_root: PathBuf,
    pub rclone_config: PathBuf,
    pub plan_json: String,
    pub max_transfer_gb: u64,
    pub max_delete: u64,
    pub bwlimit: String,
    pub versions_days: i64,
    pub window_end: Option<i64>,
    pub mount_check_enabled: bool,
    pub mount_base: PathBuf,
    pub state_file: PathBuf,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
struct GdriveState {
    #[serde(default)]
    du: Option<DuCache>,
    #[serde(default)]
    size: HashMap<String, SizeCache>,
    #[serde(default)]
    cleanup: HashMap<String, f64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct DuCache {
    ts: f64,
    dirs: HashMap<String, u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct SizeCache {
    ts: f64,
    bytes: u64,
    dirs: Vec<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct GdriveDirReport {
    pub dir: String,
    pub bytes: u64,
    pub files: Option<u64>,
    pub remote: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct GdriveQuota {
    pub total: Option<u64>,
    pub used: Option<u64>,
    pub free: Option<u64>,
}

#[derive(Debug, Clone, Serialize)]
pub struct GdriveAccountReport {
    pub remote: String,
    pub status: String,
    pub error: Option<String>,
    #[serde(rename = "bytesTransferred")]
    pub bytes_transferred: u64,
    #[serde(rename = "filesTransferred")]
    pub files_transferred: u64,
    #[serde(rename = "movedToVersions")]
    pub moved_to_versions: u64,
    pub errors: Vec<String>,
    #[serde(rename = "planBytes")]
    pub plan_bytes: Option<u64>,
    #[serde(rename = "remainingBytes")]
    pub remaining_bytes: Option<u64>,
    pub quota: Option<GdriveQuota>,
    #[serde(rename = "durationSec")]
    pub duration_sec: u64,
    #[serde(rename = "dryRunSec", skip_serializing_if = "Option::is_none")]
    pub dry_run_sec: Option<u64>,
    #[serde(rename = "firstByteSec", skip_serializing_if = "Option::is_none")]
    pub first_byte_sec: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub checks: Option<u64>,
    #[serde(rename = "speedBps", skip_serializing_if = "Option::is_none")]
    pub speed_bps: Option<u64>,
}

#[derive(Debug, Clone, Serialize)]
pub struct GdriveReport {
    #[serde(rename = "runId")]
    pub run_id: String,
    pub mode: String,
    pub status: String,
    pub error: Option<String>,
    #[serde(rename = "startedAt")]
    pub started_at: String,
    #[serde(rename = "finishedAt")]
    pub finished_at: Option<String>,
    pub dirs: Vec<GdriveDirReport>,
    pub accounts: Vec<GdriveAccountReport>,
}

/// Computes `(window_from, window_to)` in UTC epoch seconds matching `services.d/archive-sync-gdrive/run`.
pub fn window_bounds(now_epoch: i64, window_start_utc: u32, window_hours: u32) -> (i64, i64) {
    let day_start = now_epoch - now_epoch.rem_euclid(86_400);
    let mut from = day_start + (window_start_utc as i64) * 3600;
    if from > now_epoch {
        from -= 86_400;
    }
    let to = from + (window_hours as i64) * 3600;
    (from, to)
}

pub async fn run_gdrive_service(
    options_path: &Path,
    mount_base: PathBuf,
    data_dir: PathBuf,
    once: bool,
) -> Result<()> {
    let client = build_http_client(Duration::from_secs(20), Some(Duration::from_secs(60)))?;
    let initial = AddonOptions::load(options_path)?;

    if !initial.effective_gdrive_enabled() {
        info!("[gdrive] disabled (gdrive_enabled != true)");
        if once {
            return Ok(());
        }
        std::future::pending::<()>().await;
    }

    let mut scan_now = matches!(parse_plan(initial.effective_gdrive_plan_json()), Ok(ref p) if p.is_empty());
    info!(
        window_start = initial.effective_gdrive_window_start_utc(),
        window_hours = initial.effective_gdrive_window_hours(),
        root = %initial.files_root.display(),
        scan = scan_now,
        "[gdrive] service started"
    );

    loop {
        let opts = match AddonOptions::load(options_path) {
            Ok(o) => o,
            Err(err) => {
                error!(error = %err, "[gdrive] failed to load options");
                if once {
                    return Err(err);
                }
                tokio::time::sleep(Duration::from_secs(60)).await;
                continue;
            }
        };

        let now = now_epoch_i64();
        let (window_from, window_to) = window_bounds(
            now,
            opts.effective_gdrive_window_start_utc(),
            opts.effective_gdrive_window_hours(),
        );

        if !once && !scan_now && now >= window_to {
            let wait_s = (window_from + 86_400 - now).max(1) as u64;
            info!(wait_s, "[gdrive] waiting for the next window");
            tokio::time::sleep(Duration::from_secs(wait_s)).await;
            continue;
        }
        scan_now = false;

        let token = read_token_file(&opts.token_file).unwrap_or_default();
        let cfg = GdriveConfig {
            dashboard_url: opts.service_url.trim().trim_end_matches('/').to_string(),
            token,
            files_root: fs::canonicalize(&opts.files_root).unwrap_or(opts.files_root.clone()),
            rclone_config: opts.effective_gdrive_rclone_config(),
            plan_json: opts.effective_gdrive_plan_json().to_string(),
            max_transfer_gb: opts.effective_gdrive_max_transfer_gb(),
            max_delete: opts.effective_gdrive_max_delete(),
            bwlimit: opts.effective_gdrive_bwlimit(),
            versions_days: opts.effective_gdrive_versions_days(),
            window_end: if once { None } else { Some(window_to) },
            mount_check_enabled: opts.mount_check_enabled,
            mount_base: mount_base.clone(),
            state_file: data_dir.join("gdrive-state.json"),
        };

        let outcome = run_gdrive_once(&client, &cfg).await;
        if once {
            return match outcome {
                RunOutcome::Ok => Ok(()),
                RunOutcome::Fail => anyhow::bail!("gdrive run failed"),
                RunOutcome::Unavailable => anyhow::bail!("gdrive storage or config unavailable"),
            };
        }

        let after = now_epoch_i64();
        if outcome == RunOutcome::Unavailable && after + 1800 < window_to {
            info!("[gdrive] storage or config unavailable; retrying in 30 min");
            tokio::time::sleep(Duration::from_secs(1800)).await;
            continue;
        }
        let wait_s = (window_from + 86_400 - after).max(60) as u64;
        info!(outcome = ?outcome, wait_s, "[gdrive] run finished; waiting for next window");
        tokio::time::sleep(Duration::from_secs(wait_s)).await;
    }
}

pub async fn run_gdrive_once(client: &Client, cfg: &GdriveConfig) -> RunOutcome {
    let mut report = GdriveReport {
        run_id: Uuid::new_v4().to_string(),
        mode: "scan".to_string(),
        status: "ok".to_string(),
        error: None,
        started_at: now_iso(),
        finished_at: None,
        dirs: Vec::new(),
        accounts: Vec::new(),
    };

    let plan = match parse_plan(&cfg.plan_json) {
        Ok(p) => p,
        Err(err) => {
            return finish_report(client, cfg, &mut report, "error", Some(err), RunOutcome::Unavailable).await;
        }
    };
    report.mode = if plan.is_empty() { "scan" } else { "sync" }.to_string();

    let needed: Vec<String> = {
        let mut s: Vec<String> = plan.iter().map(|p| p.remote.clone()).collect();
        s.sort();
        s.dedup();
        s
    };

    let (rclone_config, sections) = match discover_rclone_config(&cfg.rclone_config, &needed) {
        Ok(res) => res,
        Err(err) => {
            return finish_report(client, cfg, &mut report, "error", Some(err), RunOutcome::Unavailable).await;
        }
    };

    if !rclone_config.is_file() {
        info!(path = %rclone_config.display(), "[gdrive] rclone config not found");
        if !plan.is_empty() {
            let msg = format!(
                "rclone config {}: файл не найден (опция gdrive_rclone_config)",
                rclone_config.display()
            );
            return finish_report(client, cfg, &mut report, "error", Some(msg), RunOutcome::Unavailable).await;
        }
    } else {
        let mut all_sec: Vec<&str> = sections.iter().map(String::as_str).collect();
        all_sec.sort();
        let found: Vec<&str> = REMOTES
            .iter()
            .copied()
            .filter(|r| sections.contains(*r))
            .collect();
        info!(
            path = %rclone_config.display(),
            sections = %if all_sec.is_empty() { "нет".to_string() } else { all_sec.join(", ") },
            google = %if found.is_empty() { "нет ни gdrive1, ни gdrive2".to_string() } else { found.join(", ") },
            "[gdrive] loaded rclone config"
        );
    }

    let missing: Vec<&str> = needed
        .iter()
        .map(String::as_str)
        .filter(|r| !sections.contains(*r))
        .collect();
    if !plan.is_empty() && !missing.is_empty() {
        let msg = format!(
            "rclone config {}: нет секций {}",
            rclone_config.display(),
            missing.join(", ")
        );
        return finish_report(client, cfg, &mut report, "error", Some(msg), RunOutcome::Unavailable).await;
    }

    // Mount check + top_dirs under timeout (protect against hung SMB).
    let root_for_probe = cfg.files_root.clone();
    let mount_base = cfg.mount_base.clone();
    let mount_enabled = cfg.mount_check_enabled;
    let probe = tokio::time::timeout(
        Duration::from_secs(PROBE_TIMEOUT_SECS),
        tokio::task::spawn_blocking(move || -> Result<(MountState, Vec<String>)> {
            let guard = MountGuard::new(mount_enabled, mount_base, Duration::ZERO);
            let st = guard.state(&root_for_probe);
            let names = list_top_dirs(&root_for_probe)?;
            Ok((st, names))
        }),
    )
    .await;

    let (mount_state, names) = match probe {
        Ok(Ok(Ok(pair))) => pair,
        Ok(Ok(Err(err))) => {
            return finish_report(
                client,
                cfg,
                &mut report,
                "storage_unavailable",
                Some(format!("хранилище недоступно: {err}")),
                RunOutcome::Unavailable,
            )
            .await;
        }
        Ok(Err(err)) => {
            return finish_report(
                client,
                cfg,
                &mut report,
                "storage_unavailable",
                Some(format!("хранилище недоступно: {err}")),
                RunOutcome::Unavailable,
            )
            .await;
        }
        Err(_) => {
            return finish_report(
                client,
                cfg,
                &mut report,
                "storage_unavailable",
                Some(format!("хранилище недоступно: timeout after {PROBE_TIMEOUT_SECS}s")),
                RunOutcome::Unavailable,
            )
            .await;
        }
    };

    if mount_state == MountState::NotMounted {
        return finish_report(
            client,
            cfg,
            &mut report,
            "storage_unavailable",
            Some(format!(
                "хранилище недоступно: {} не смонтирован",
                cfg.files_root.display()
            )),
            RunOutcome::Unavailable,
        )
        .await;
    }
    if mount_state == MountState::Unknown {
        warn!(root = %cfg.files_root.display(), "[gdrive] warning: cannot determine mount state; continuing");
    }

    // Ensure every planned directory exists and has at least one file (prevent wiping Drive on broken share).
    let mut empty_dirs = Vec::new();
    for item in &plan {
        if !names.iter().any(|n| n == &item.dir) || !has_any_file(&cfg.files_root.join(&item.dir)).await {
            empty_dirs.push(item.dir.clone());
        }
    }
    if !empty_dirs.is_empty() {
        return finish_report(
            client,
            cfg,
            &mut report,
            "storage_unavailable",
            Some(format!("хранилище недоступно: пусто или нет папок {}", empty_dirs.join(", "))),
            RunOutcome::Unavailable,
        )
        .await;
    }

    let mut state = read_state(&cfg.state_file);
    let remote_of: HashMap<&str, &str> = plan
        .iter()
        .map(|p| (p.dir.as_str(), p.remote.as_str()))
        .collect();

    if plan.is_empty() {
        let sizes = refresh_du(&mut state, &cfg.state_file, &cfg.files_root, &names, false).await;
        report.dirs = names
            .iter()
            .filter_map(|n| {
                sizes.get(n).map(|&bytes| GdriveDirReport {
                    dir: n.clone(),
                    bytes,
                    files: None,
                    remote: None,
                })
            })
            .collect();
        let mut accounts = Vec::new();
        for &r in REMOTES {
            if sections.contains(r) {
                let q = rclone_quota(&rclone_config, r).await;
                accounts.push(GdriveAccountReport {
                    remote: r.to_string(),
                    status: "ok".to_string(),
                    error: None,
                    bytes_transferred: 0,
                    files_transferred: 0,
                    moved_to_versions: 0,
                    errors: Vec::new(),
                    plan_bytes: None,
                    remaining_bytes: None,
                    quota: q,
                    duration_sec: 0,
                    dry_run_sec: None,
                    first_byte_sec: None,
                    checks: None,
                    speed_bps: None,
                });
            }
        }
        report.accounts = accounts;
        return finish_report(client, cfg, &mut report, "ok", None, RunOutcome::Ok).await;
    }

    let max_duration = match cfg.window_end {
        Some(end) => end - now_epoch_i64(),
        None => 6 * 3600,
    };
    if max_duration < 300 {
        return finish_report(
            client,
            cfg,
            &mut report,
            "partial",
            Some("окно закончилось до старта".to_string()),
            RunOutcome::Ok,
        )
        .await;
    }

    let versions = version_subdir(Utc::now(), &report.run_id);
    let mut by_remote: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for p in &plan {
        by_remote.entry(p.remote.clone()).or_default().push(p.dir.clone());
    }

    let mut set = JoinSet::new();
    for (remote, dirs) in &by_remote {
        let rclone_cfg = rclone_config.clone();
        let files_root = cfg.files_root.clone();
        let remote_c = remote.clone();
        let dirs_c = dirs.clone();
        let versions_c = versions.clone();
        let max_transfer = cfg.max_transfer_gb;
        let max_delete = cfg.max_delete;
        let bwlimit = cfg.bwlimit.clone();
        let max_dur = max_duration as u64;
        set.spawn(async move {
            sync_remote(
                &rclone_cfg,
                &files_root,
                &remote_c,
                &dirs_c,
                max_dur,
                &versions_c,
                max_transfer,
                max_delete,
                &bwlimit,
            )
            .await
        });
    }

    let mut accounts = Vec::new();
    while let Some(res) = set.join_next().await {
        if let Ok(acc) = res {
            accounts.push(acc);
        }
    }
    accounts.sort_by(|a, b| a.remote.cmp(&b.remote));

    let sizes = refresh_du(&mut state, &cfg.state_file, &cfg.files_root, &names, false).await;
    for acc in &mut accounts {
        let dirs = &by_remote[&acc.remote];
        acc.quota = rclone_quota(&rclone_config, &acc.remote).await;
        if acc.status == "auth_error" {
            continue;
        }
        if dirs.iter().all(|d| sizes.contains_key(d)) {
            let plan_bytes: u64 = dirs.iter().map(|d| sizes[d]).sum();
            acc.plan_bytes = Some(plan_bytes);
            if let Some(dest) =
                dest_size(&mut state, &cfg.state_file, &rclone_config, &acc.remote, dirs).await
            {
                acc.remaining_bytes = Some(plan_bytes.saturating_sub(dest));
            }
        }
        cleanup_versions(
            &mut state,
            &cfg.state_file,
            &rclone_config,
            &acc.remote,
            cfg.versions_days,
        )
        .await;
    }

    let status = overall_status(&accounts).to_string();
    let combined_errors: Vec<String> = accounts
        .iter()
        .filter_map(|a| a.error.clone())
        .collect();
    let top_error = if combined_errors.is_empty() {
        None
    } else {
        Some(combined_errors.join("; ").chars().take(ERROR_CHARS).collect())
    };
    let outcome = if status == "ok" || status == "partial" {
        RunOutcome::Ok
    } else {
        RunOutcome::Fail
    };

    report.accounts = accounts;
    report.dirs = names
        .iter()
        .filter_map(|n| {
            sizes.get(n).map(|&bytes| GdriveDirReport {
                dir: n.clone(),
                bytes,
                files: None,
                remote: remote_of.get(n.as_str()).map(|s| (*s).to_string()),
            })
        })
        .collect();

    finish_report(client, cfg, &mut report, &status, top_error, outcome).await
}

async fn finish_report(
    client: &Client,
    cfg: &GdriveConfig,
    report: &mut GdriveReport,
    status: &str,
    error: Option<String>,
    outcome: RunOutcome,
) -> RunOutcome {
    report.status = status.to_string();
    report.error = error;
    report.finished_at = Some(now_iso());
    info!(
        run_id = %report.run_id,
        mode = %report.mode,
        status = %report.status,
        error = ?report.error,
        "[gdrive] run summary"
    );
    post_report(client, &cfg.dashboard_url, &cfg.token, report).await;
    outcome
}

async fn post_report(client: &Client, dashboard_url: &str, token: &str, report: &GdriveReport) {
    if dashboard_url.is_empty() || token.is_empty() {
        warn!("[gdrive] DASHBOARD_URL or NAS_SYNC_TOKEN missing — report skipped");
        return;
    }
    let url = format!("{dashboard_url}/api/sync/nas/gdrive");
    let body = match serde_json::to_vec(report) {
        Ok(b) => b,
        Err(err) => {
            error!(error = %err, "[gdrive] failed to serialize report");
            return;
        }
    };
    for attempt in 1..=3usize {
        let resp = client
            .post(&url)
            .header(AUTHORIZATION, format!("Bearer {token}"))
            .header("X-NAS-Agent-Id", "archive-sync-gdrive")
            .header(CONTENT_TYPE, "application/json")
            .body(body.clone())
            .send()
            .await;
        if let Ok(r) = resp {
            let code = r.status();
            if code.is_success() {
                info!(status = %code, "[gdrive] report sent");
                return;
            }
            if code == StatusCode::NOT_FOUND {
                info!("[gdrive] dashboard has no /api/sync/nas/gdrive yet — report skipped");
                return;
            }
            if !matches!(
                code,
                StatusCode::BAD_GATEWAY
                    | StatusCode::SERVICE_UNAVAILABLE
                    | StatusCode::GATEWAY_TIMEOUT
            ) {
                warn!(status = %code, "[gdrive] report rejected");
                return;
            }
        }
        tokio::time::sleep(Duration::from_secs(5 * attempt as u64)).await;
    }
    warn!("[gdrive] report failed: dashboard unreachable");
}

// --- Pure logic (100% unit-tested) ---

pub fn parse_plan(raw: &str) -> Result<Vec<PlanItem>, String> {
    let text = if raw.trim().is_empty() { "[]" } else { raw };
    let val: Value =
        serde_json::from_str(text).map_err(|e| format!("gdrive_plan_json is not valid JSON: {e}"))?;
    let arr = val
        .as_array()
        .ok_or_else(|| "gdrive_plan_json must be a JSON array".to_string())?;
    let mut seen = HashSet::new();
    let mut out = Vec::with_capacity(arr.len());
    for item in arr {
        let obj = item
            .as_object()
            .ok_or_else(|| "gdrive_plan_json items must be objects".to_string())?;
        let name = obj.get("dir").and_then(Value::as_str).unwrap_or("");
        let remote = obj.get("remote").and_then(Value::as_str).unwrap_or("");
        if name.is_empty()
            || name != name.trim()
            || name.contains('/')
            || name.contains('\n')
            || name == "."
            || name == ".."
        {
            return Err(format!("bad plan dir: {name:?}"));
        }
        if !REMOTES.contains(&remote) {
            return Err(format!("bad plan remote for {name:?}: {remote:?}"));
        }
        if !seen.insert(name.to_string()) {
            return Err(format!("plan dir listed twice: {name:?}"));
        }
        out.push(PlanItem {
            dir: name.to_string(),
            remote: remote.to_string(),
        });
    }
    Ok(out)
}

pub fn filter_lines(dirs: &[String]) -> Vec<String> {
    static GLOB_SPECIAL: OnceLock<Regex> = OnceLock::new();
    let re = GLOB_SPECIAL.get_or_init(|| Regex::new(r"([\\*?\[\]{}])").unwrap());
    let mut lines: Vec<String> = dirs
        .iter()
        .map(|d| format!("+ /{}/**", re.replace_all(d, r"\$1")))
        .collect();
    lines.push("- **".to_string());
    lines
}

pub fn config_sections(path: &Path) -> Result<HashSet<String>> {
    static SEC_RE: OnceLock<Regex> = OnceLock::new();
    let re = SEC_RE.get_or_init(|| Regex::new(r"^\s*\[([^\]]+)\]\s*$").unwrap());
    let raw = fs::read_to_string(path)?;
    let mut names = HashSet::new();
    for line in raw.lines() {
        if let Some(cap) = re.captures(line) {
            names.insert(cap[1].trim().to_string());
        }
    }
    Ok(names)
}

fn discover_rclone_config(
    configured: &Path,
    needed: &[String],
) -> Result<(PathBuf, HashSet<String>), String> {
    let mut chosen = configured.to_path_buf();
    let mut sections = HashSet::new();
    if chosen.is_file() {
        sections = config_sections(&chosen)
            .map_err(|e| format!("cannot read rclone config: {e}"))?;
    }
    if !needed.is_empty() && needed.iter().any(|r| !sections.contains(r)) {
        for &alt_s in RCLONE_CONFIG_FALLBACKS {
            let alt = Path::new(alt_s);
            if alt == chosen || !alt.is_file() {
                continue;
            }
            if let Ok(alt_sec) = config_sections(alt) {
                if needed.iter().all(|r| alt_sec.contains(r)) {
                    info!(
                        from = %chosen.display(),
                        to = %alt.display(),
                        "[gdrive] switching to fallback rclone config with required sections"
                    );
                    chosen = alt.to_path_buf();
                    sections = alt_sec;
                    break;
                }
            }
        }
    }
    Ok((chosen, sections))
}

pub fn redact_gdrive(text: &str) -> String {
    static SECRET_RE: OnceLock<Regex> = OnceLock::new();
    let re = SECRET_RE.get_or_init(|| {
        Regex::new(r#"(ya29\.[\w.-]+|1//[\w.-]+|(access|refresh)_token"?\s*[:=]\s*"?[^\s",}]+)"#)
            .unwrap()
    });
    re.replace_all(text, "***").into_owned()
}

#[derive(Debug, Default)]
pub struct LogSummary {
    pub stats_bytes: u64,
    pub stats_transfers: u64,
    pub stats_server_side_moves: u64,
    pub stats_checks: u64,
    pub stats_speed: u64,
    pub moved: u64,
    pub first_byte_at: Option<Instant>,
    pub errors: Vec<String>,
    pub flags: HashSet<&'static str>,
}

impl LogSummary {
    pub fn feed(&mut self, line: &str) {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            return;
        }
        let parsed: Option<Value> = serde_json::from_str::<Value>(trimmed)
            .ok()
            .filter(|v| v.is_object());

        let (level, msg, object, stats) = if let Some(ref val) = parsed {
            let level = val
                .get("level")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_ascii_lowercase();
            let msg = val.get("msg").and_then(Value::as_str).unwrap_or("").to_string();
            let object = val.get("object").and_then(Value::as_str).map(ToString::to_string);
            let stats = val.get("stats").and_then(Value::as_object).cloned();
            (level, msg, object, stats)
        } else {
            let level = if trimmed.contains("ERROR") || trimmed.contains("panic") {
                "error".to_string()
            } else {
                "info".to_string()
            };
            (level, trimmed.to_string(), None, None)
        };

        if let Some(st) = stats {
            self.stats_bytes = json_u64(st.get("bytes"));
            self.stats_transfers = json_u64(st.get("transfers"));
            self.stats_server_side_moves = json_u64(st.get("serverSideMoves"));
            self.stats_checks = json_u64(st.get("checks"));
            self.stats_speed = json_u64(st.get("speed"));
            if self.first_byte_at.is_none() && self.stats_bytes > 0 {
                self.first_byte_at = Some(Instant::now());
            }
        }

        if msg.starts_with("Moved (server-side)") {
            self.moved += 1;
        }

        let is_error = matches!(
            level.as_str(),
            "error" | "critical" | "alert" | "emergency"
        );
        if is_error {
            let low = msg.to_ascii_lowercase();
            if low.contains("max-delete threshold") || low.contains("max-delete limit") {
                self.flags.insert("max_delete");
            }
            if low.contains("upload limit") {
                self.flags.insert("upload_limit");
            }
            if [
                "invalid_grant",
                "unauthorized_client",
                "token has been expired or revoked",
                "error 401",
                "invalid credentials",
            ]
            .iter()
            .any(|k| low.contains(k))
            {
                self.flags.insert("auth");
            }

            let text = match object {
                Some(obj) if !obj.is_empty() => format!("{obj}: {msg}"),
                _ => msg,
            };
            let redacted: String = redact_gdrive(text.trim()).chars().take(ERROR_CHARS).collect();
            self.errors.push(redacted);
            if self.errors.len() > KEEP_ERRORS {
                let drop_n = self.errors.len() - KEEP_ERRORS;
                self.errors.drain(0..drop_n);
            }
        }
    }

    pub fn moved_to_versions(&self) -> u64 {
        self.moved.max(self.stats_server_side_moves)
    }
}

fn json_u64(v: Option<&Value>) -> u64 {
    match v {
        Some(Value::Number(n)) => n
            .as_u64()
            .or_else(|| n.as_f64().filter(|f| *f >= 0.0).map(|f| f as u64))
            .unwrap_or(0),
        _ => 0,
    }
}

pub fn classify(code: i32, summary: &LogSummary) -> &'static str {
    if summary.flags.contains("max_delete") {
        return "too_many_deletes";
    }
    if summary.flags.contains("auth") {
        return "auth_error";
    }
    if code == 8 || code == 10 || summary.flags.contains("upload_limit") {
        return "partial";
    }
    if code == 0 {
        return "ok";
    }
    "error"
}

pub fn count_dry_run_removals(lines: &[String]) -> u64 {
    let mut n = 0u64;
    for line in lines {
        let msg = serde_json::from_str::<Value>(line)
            .ok()
            .and_then(|v| v.get("msg").and_then(Value::as_str).map(ToString::to_string))
            .unwrap_or_else(|| line.clone());
        if msg.contains("--dry-run") && (msg.contains("Skipped delete") || msg.contains("Skipped move")) {
            n += 1;
        }
    }
    n
}

pub fn expired_version_dirs(names: &[String], today: NaiveDate, days: i64) -> Vec<String> {
    let mut out = Vec::new();
    for raw in names {
        let name = raw.trim().trim_end_matches('/');
        if name.len() != 10 {
            continue;
        }
        let Ok(day) = NaiveDate::parse_from_str(name, "%Y-%m-%d") else {
            continue;
        };
        if (today - day).num_days() > days {
            out.push(name.to_string());
        }
    }
    out.sort();
    out
}

pub fn version_subdir(started: DateTime<Utc>, run_id: &str) -> String {
    let short: String = run_id.chars().filter(|c| *c != '-').take(6).collect();
    format!("{}/{}-{}", started.format("%Y-%m-%d"), started.format("%H%M%S"), short)
}

pub fn overall_status(accounts: &[GdriveAccountReport]) -> &'static str {
    accounts
        .iter()
        .map(|a| a.status.as_str())
        .max_by_key(|s| SEVERITY.iter().position(|x| x == s).unwrap_or(0))
        .and_then(|s| SEVERITY.iter().copied().find(|x| *x == s))
        .unwrap_or("ok")
}

// --- Subprocess / rclone execution ---

fn niced_command(program: &str, args: &[String]) -> Command {
    let mut cmd = Command::new("nice");
    cmd.arg("-n").arg("10");
    if Path::new("/usr/bin/ionice").exists() || Path::new("/bin/ionice").exists() {
        cmd.arg("ionice").arg("-c").arg("3");
    }
    cmd.arg(program).args(args);
    cmd
}

async fn run_rclone(
    rclone_config: &Path,
    args: &[String],
    timeout: Duration,
) -> Result<std::process::Output> {
    let mut full = vec![
        "--config".to_string(),
        rclone_config.to_string_lossy().into_owned(),
    ];
    full.extend_from_slice(args);
    let mut cmd = niced_command("rclone", &full);
    cmd.stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    let child = cmd.spawn().context("failed to spawn rclone")?;
    match tokio::time::timeout(timeout, child.wait_with_output()).await {
        Ok(res) => res.context("rclone wait failed"),
        Err(_) => Err(anyhow!("rclone timed out after {}s", timeout.as_secs())),
    }
}

async fn rclone_json(rclone_config: &Path, args: &[String], timeout: Duration) -> Option<Value> {
    let mut full = args.to_vec();
    full.push("--json".to_string());
    let op = args.first().map(String::as_str).unwrap_or("");
    let res = match run_rclone(rclone_config, &full, timeout).await {
        Ok(r) => r,
        Err(err) => {
            warn!(op, error = %err, "[gdrive] rclone failed");
            return None;
        }
    };
    if !res.status.success() {
        let stderr = redact_gdrive(&String::from_utf8_lossy(&res.stderr));
        let tail: String = stderr.trim().chars().rev().take(ERROR_CHARS).collect::<String>().chars().rev().collect();
        warn!(op, code = ?res.status.code(), stderr = %tail, "[gdrive] rclone non-zero exit");
        return None;
    }
    serde_json::from_slice(&res.stdout).ok()
}

async fn rclone_quota(rclone_config: &Path, remote: &str) -> Option<GdriveQuota> {
    let val = rclone_json(
        rclone_config,
        &["about".to_string(), format!("{remote}:")],
        Duration::from_secs(180),
    )
    .await?;
    let obj = val.as_object()?;
    let opt = |k: &str| {
        obj.get(k).and_then(|v| match v {
            Value::Number(n) => n
                .as_u64()
                .or_else(|| n.as_f64().filter(|f| *f >= 0.0).map(|f| f as u64)),
            _ => None,
        })
    };
    Some(GdriveQuota {
        total: opt("total"),
        used: opt("used"),
        free: opt("free"),
    })
}

async fn count_pending_deletes(
    rclone_config: &Path,
    files_root: &Path,
    remote: &str,
    filter_file: &Path,
    versions: &str,
    timeout: Duration,
) -> (Option<u64>, LogSummary) {
    let args = vec![
        "sync".into(),
        files_root.to_string_lossy().into_owned(),
        format!("{remote}:{DEST_DIR}"),
        "--filter-from".into(),
        filter_file.to_string_lossy().into_owned(),
        "--backup-dir".into(),
        format!("{remote}:{VERSIONS_DIR}/{versions}"),
        "--dry-run".into(),
        "--fast-list".into(),
        "--checkers".into(),
        "8".into(),
        "--use-json-log".into(),
        "--log-level".into(),
        "NOTICE".into(),
    ];
    let mut summary = LogSummary::default();
    let res = match run_rclone(rclone_config, &args, timeout).await {
        Ok(r) => r,
        Err(err) => {
            let msg: String = format!("dry-run: {err}").chars().take(ERROR_CHARS).collect();
            summary.errors.push(msg);
            warn!(remote, error = %err, "[gdrive] dry-run failed");
            return (None, summary);
        }
    };
    let mut lines: Vec<String> = String::from_utf8_lossy(&res.stderr)
        .lines()
        .map(ToString::to_string)
        .collect();
    lines.extend(
        String::from_utf8_lossy(&res.stdout)
            .lines()
            .map(ToString::to_string),
    );
    if !res.status.success() {
        for line in &lines {
            summary.feed(line);
        }
        let code = res.status.code().unwrap_or(-1);
        if summary.errors.is_empty() {
            summary.errors.push(format!("dry-run: rclone exit {code}"));
        }
        warn!(remote, code, err = %summary.errors.last().cloned().unwrap_or_default(), "[gdrive] dry-run failed");
        return (None, summary);
    }
    (Some(count_dry_run_removals(&lines)), summary)
}

#[allow(clippy::too_many_arguments)]
async fn sync_remote(
    rclone_config: &Path,
    files_root: &Path,
    remote: &str,
    dirs: &[String],
    mut max_duration: u64,
    versions: &str,
    max_transfer_gb: u64,
    max_delete: u64,
    bwlimit: &str,
) -> GdriveAccountReport {
    let started = Instant::now();
    let mut summary = LogSummary::default();

    let skipped = |status: &str, error: String, errors: Vec<String>| GdriveAccountReport {
        remote: remote.to_string(),
        status: status.to_string(),
        error: Some(error.clone()),
        bytes_transferred: 0,
        files_transferred: 0,
        moved_to_versions: 0,
        errors: if errors.is_empty() {
            vec![error.chars().take(ERROR_CHARS).collect()]
        } else {
            errors
        },
        plan_bytes: None,
        remaining_bytes: None,
        quota: None,
        duration_sec: started.elapsed().as_secs(),
        dry_run_sec: None,
        first_byte_sec: None,
        checks: None,
        speed_bps: None,
    };

    let filter_tmp = match NamedTempFile::new() {
        Ok(f) => f,
        Err(err) => return skipped("error", format!("{remote}: temp filter error: {err}"), vec![]),
    };
    let filter_body = format!("{}\n", filter_lines(dirs).join("\n"));
    if let Err(err) = fs::write(filter_tmp.path(), filter_body) {
        return skipped("error", format!("{remote}: write filter error: {err}"), vec![]);
    }

    let dry_timeout = Duration::from_secs(max_duration.saturating_sub(300).max(60));
    let (pending, dry_summary) = count_pending_deletes(
        rclone_config,
        files_root,
        remote,
        filter_tmp.path(),
        versions,
        dry_timeout,
    )
    .await;
    let dry_run_sec = started.elapsed().as_secs();
    info!(remote, dry_run_sec, pending = ?pending, "[gdrive] dry-run finished");

    let pending_count = match pending {
        None => {
            let st = classify(1, &dry_summary);
            if st == "auth_error" {
                return skipped(
                    st,
                    format!("{remote}: ошибка авторизации Google — заново rclone authorize \"drive\""),
                    dry_summary.errors,
                );
            }
            let detail = dry_summary
                .errors
                .last()
                .map(|e| format!(" ({e})"))
                .unwrap_or_default();
            return skipped(
                "error",
                format!("{remote}: не удалось посчитать удаления заранее — прогон не запущен{detail}"),
                dry_summary.errors,
            );
        }
        Some(n) => n,
    };

    if pending_count > max_delete {
        return skipped(
            "too_many_deletes",
            format!("{remote}: на NAS пропало {pending_count} файлов (предел {max_delete}) — прогон не запущен, в Drive ничего не изменено"),
            vec![],
        );
    }

    max_duration = max_duration.saturating_sub(started.elapsed().as_secs());
    if max_duration < 300 {
        return skipped(
            "partial",
            format!("{remote}: окно закончилось после проверки удалений — sync в следующую ночь"),
            vec![],
        );
    }

    let mut args = vec![
        "--config".into(),
        rclone_config.to_string_lossy().into_owned(),
        "sync".into(),
        files_root.to_string_lossy().into_owned(),
        format!("{remote}:{DEST_DIR}"),
        "--filter-from".into(),
        filter_tmp.path().to_string_lossy().into_owned(),
        "--backup-dir".into(),
        format!("{remote}:{VERSIONS_DIR}/{versions}"),
        "--max-transfer".into(),
        format!("{max_transfer_gb}G"),
        "--cutoff-mode".into(),
        "soft".into(),
        "--max-duration".into(),
        format!("{max_duration}s"),
        "--drive-stop-on-upload-limit".into(),
        "--max-delete".into(),
        max_delete.to_string(),
        "--no-update-dir-modtime".into(),
        "--drive-chunk-size".into(),
        "32M".into(),
        "--retries".into(),
        "1".into(),
        "--fast-list".into(),
        "--transfers".into(),
        "4".into(),
        "--checkers".into(),
        "8".into(),
        "--use-json-log".into(),
        "--log-level".into(),
        "INFO".into(),
        "--stats".into(),
        "1m".into(),
        "--stats-log-level".into(),
        "NOTICE".into(),
    ];
    if !bwlimit.is_empty() {
        args.push("--bwlimit".into());
        args.push(bwlimit.to_string());
    }

    info!(remote, dirs = %dirs.join(", "), max_transfer_gb, max_duration, "[gdrive] starting sync");
    let sync_started = Instant::now();
    let hard_timeout = Duration::from_secs(max_duration + 3600);

    let mut cmd = niced_command("rclone", &args);
    cmd.stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);

    let mut exit_code: i32 = -1;
    match cmd.spawn() {
        Ok(mut child) => {
            let stdout = child.stdout.take();
            let stderr = child.stderr.take();
            let (tx, mut rx) = tokio::sync::mpsc::channel::<String>(256);

            if let Some(out) = stdout {
                let tx1 = tx.clone();
                tokio::spawn(async move {
                    let mut lines = BufReader::new(out).lines();
                    while let Ok(Some(line)) = lines.next_line().await {
                        if tx1.send(line).await.is_err() {
                            break;
                        }
                    }
                });
            }
            if let Some(err) = stderr {
                let tx2 = tx.clone();
                tokio::spawn(async move {
                    let mut lines = BufReader::new(err).lines();
                    while let Ok(Some(line)) = lines.next_line().await {
                        if tx2.send(line).await.is_err() {
                            break;
                        }
                    }
                });
            }
            drop(tx);

            let stream_and_wait = async {
                while let Some(line) = rx.recv().await {
                    let before = summary.errors.len();
                    summary.feed(&line);
                    if summary.errors.len() > before {
                        warn!(remote, err = %summary.errors.last().unwrap(), "[gdrive] rclone error");
                    } else if line.contains("\"stats\"") {
                        info!(
                            remote,
                            gb = format!("{:.1}", summary.stats_bytes as f64 / 1e9),
                            files = summary.stats_transfers,
                            "[gdrive] progress"
                        );
                    }
                }
                child.wait().await
            };

            match tokio::time::timeout(hard_timeout, stream_and_wait).await {
                Ok(Ok(status)) => exit_code = status.code().unwrap_or(-1),
                Ok(Err(err)) => {
                    summary
                        .errors
                        .push(format!("rclone wait error: {err}").chars().take(ERROR_CHARS).collect());
                }
                Err(_) => {
                    let _ = child.kill().await;
                    summary.errors.push("rclone killed after hard timeout".to_string());
                }
            }
        }
        Err(err) => {
            summary
                .errors
                .push(format!("cannot start rclone: {err}").chars().take(ERROR_CHARS).collect());
        }
    }

    let status = classify(exit_code, &summary);
    let error = match status {
        "too_many_deletes" => Some(format!(
            "{remote}: слишком много удалений (больше {max_delete}) — часть уже перенесена в {VERSIONS_DIR}/{versions}"
        )),
        "auth_error" => Some(format!(
            "{remote}: ошибка авторизации Google — заново rclone authorize \"drive\""
        )),
        "error" => Some(
            summary
                .errors
                .last()
                .cloned()
                .unwrap_or_else(|| format!("rclone exit {exit_code}")),
        ),
        _ => None,
    };

    let first_byte_sec = summary
        .first_byte_at
        .map(|t| t.saturating_duration_since(sync_started).as_secs());

    info!(
        remote,
        exit_code,
        status,
        gb = format!("{:.1}", summary.stats_bytes as f64 / 1e9),
        files = summary.stats_transfers,
        moved = summary.moved_to_versions(),
        "[gdrive] remote sync finished"
    );

    GdriveAccountReport {
        remote: remote.to_string(),
        status: status.to_string(),
        error,
        bytes_transferred: summary.stats_bytes,
        files_transferred: summary.stats_transfers,
        moved_to_versions: summary.moved_to_versions(),
        errors: summary.errors,
        plan_bytes: None,
        remaining_bytes: None,
        quota: None,
        duration_sec: started.elapsed().as_secs(),
        dry_run_sec: Some(dry_run_sec),
        first_byte_sec,
        checks: Some(summary.stats_checks),
        speed_bps: Some(summary.stats_speed),
    }
}

// --- Filesystem & cache helpers ---

fn list_top_dirs(root: &Path) -> Result<Vec<String>> {
    let mut dirs = Vec::new();
    for entry in fs::read_dir(root)? {
        let entry = entry?;
        if entry.file_type()?.is_dir() {
            dirs.push(entry.file_name().to_string_lossy().into_owned());
        }
    }
    dirs.sort();
    Ok(dirs)
}

async fn has_any_file(dir: &Path) -> bool {
    let mut cmd = Command::new("find");
    cmd.arg(dir)
        .arg("-type")
        .arg("f")
        .arg("-print")
        .arg("-quit")
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true);
    let Ok(child) = cmd.spawn() else {
        return false;
    };
    match tokio::time::timeout(Duration::from_secs(PROBE_TIMEOUT_SECS), child.wait_with_output()).await {
        Ok(Ok(out)) => !String::from_utf8_lossy(&out.stdout).trim().is_empty(),
        _ => false,
    }
}

async fn du_bytes(path: &Path) -> Option<u64> {
    let args = vec!["-sb".to_string(), path.to_string_lossy().into_owned()];
    let mut cmd = niced_command("du", &args);
    cmd.stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true);
    let child = cmd.spawn().ok()?;
    let out = tokio::time::timeout(Duration::from_secs(SCAN_TIMEOUT_SECS), child.wait_with_output())
        .await
        .ok()?
        .ok()?;
    if !out.status.success() {
        return None;
    }
    String::from_utf8_lossy(&out.stdout)
        .split_whitespace()
        .next()?
        .parse::<u64>()
        .ok()
}

async fn refresh_du(
    state: &mut GdriveState,
    state_file: &Path,
    files_root: &Path,
    names: &[String],
    force: bool,
) -> HashMap<String, u64> {
    let now = now_epoch_f64();
    if !force {
        if let Some(ref cache) = state.du {
            if now - cache.ts < DU_TTL_SECS && names.iter().all(|n| cache.dirs.contains_key(n)) {
                return cache.dirs.clone();
            }
        }
    }
    let mut sizes = HashMap::new();
    for name in names {
        let size = du_bytes(&files_root.join(name)).await;
        info!(dir = %name, bytes = ?size, "[gdrive] du");
        if let Some(b) = size {
            sizes.insert(name.clone(), b);
        }
    }
    state.du = Some(DuCache {
        ts: now_epoch_f64(),
        dirs: sizes.clone(),
    });
    write_state(state_file, state);
    sizes
}

async fn dest_size(
    state: &mut GdriveState,
    state_file: &Path,
    rclone_config: &Path,
    remote: &str,
    dirs: &[String],
) -> Option<u64> {
    let mut sorted_dirs = dirs.to_vec();
    sorted_dirs.sort();
    let now = now_epoch_f64();
    if let Some(cache) = state.size.get(remote) {
        if now - cache.ts < STATS_TTL_SECS && cache.dirs == sorted_dirs {
            return Some(cache.bytes);
        }
    }
    let filter_tmp = NamedTempFile::new().ok()?;
    fs::write(filter_tmp.path(), format!("{}\n", filter_lines(dirs).join("\n"))).ok()?;
    let data = rclone_json(
        rclone_config,
        &[
            "size".into(),
            format!("{remote}:{DEST_DIR}"),
            "--fast-list".into(),
            "--filter-from".into(),
            filter_tmp.path().to_string_lossy().into_owned(),
        ],
        Duration::from_secs(3 * 3600),
    )
    .await;
    let Some(obj) = data.and_then(|v| v.as_object().cloned()) else {
        return state.size.get(remote).map(|c| c.bytes);
    };
    let bytes = json_u64(obj.get("bytes"));
    state.size.insert(
        remote.to_string(),
        SizeCache {
            ts: now_epoch_f64(),
            bytes,
            dirs: sorted_dirs,
        },
    );
    write_state(state_file, state);
    Some(bytes)
}

async fn cleanup_versions(
    state: &mut GdriveState,
    state_file: &Path,
    rclone_config: &Path,
    remote: &str,
    versions_days: i64,
) {
    let now = now_epoch_f64();
    if let Some(&last) = state.cleanup.get(remote) {
        if now - last < CLEANUP_EVERY_SECS {
            return;
        }
    }
    let res = match run_rclone(
        rclone_config,
        &[
            "lsf".into(),
            format!("{remote}:{VERSIONS_DIR}"),
            "--dirs-only".into(),
        ],
        Duration::from_secs(600),
    )
    .await
    {
        Ok(r) => r,
        Err(err) => {
            warn!(remote, error = %err, "[gdrive] versions listing failed");
            return;
        }
    };
    let code = res.status.code().unwrap_or(-1);
    if code != 0 && code != 3 {
        warn!(remote, code, "[gdrive] versions listing non-zero exit");
        return;
    }
    let names: Vec<String> = String::from_utf8_lossy(&res.stdout)
        .lines()
        .map(ToString::to_string)
        .collect();
    let today = Utc::now().date_naive();
    for dir in expired_version_dirs(&names, today, versions_days) {
        let purge = run_rclone(
            rclone_config,
            &[
                "purge".into(),
                format!("{remote}:{VERSIONS_DIR}/{dir}"),
                "--drive-use-trash=false".into(),
            ],
            Duration::from_secs(3600),
        )
        .await;
        match purge {
            Ok(out) => {
                let pcode = out.status.code().unwrap_or(-1);
                info!(remote, dir = %dir, code = pcode, "[gdrive] purged expired version dir");
                if !out.status.success() {
                    return;
                }
            }
            Err(err) => {
                warn!(remote, dir = %dir, error = %err, "[gdrive] purge failed");
                return;
            }
        }
    }
    state.cleanup.insert(remote.to_string(), now_epoch_f64());
    write_state(state_file, state);
}

fn read_state(path: &Path) -> GdriveState {
    fs::read_to_string(path)
        .ok()
        .and_then(|s| serde_json::from_str(&s).ok())
        .unwrap_or_default()
}

fn write_state(path: &Path, state: &GdriveState) {
    if let Some(parent) = path.parent() {
        let _ = fs::create_dir_all(parent);
    }
    let tmp = PathBuf::from(format!("{}.tmp", path.display()));
    if let Ok(raw) = serde_json::to_vec(state) {
        if fs::write(&tmp, raw).is_ok() {
            let _ = fs::rename(&tmp, path);
        }
    }
}

fn now_iso() -> String {
    Utc::now().to_rfc3339_opts(SecondsFormat::Secs, true)
}

fn now_epoch_i64() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

fn now_epoch_f64() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs_f64())
        .unwrap_or(0.0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;
    use serde_json::json;

    fn feed(lines: Vec<Value>) -> LogSummary {
        let mut s = LogSummary::default();
        for item in lines {
            match item {
                Value::String(raw) => s.feed(&raw),
                other => s.feed(&other.to_string()),
            }
        }
        s
    }

    #[test]
    fn ports_all_legacy_self_test_assertions() {
        let stats = json!({
            "level": "notice",
            "msg": "\nTransferred: 1 GiB",
            "source": "accounting/stats.go:482",
            "stats": {"bytes": 1073741824u64, "transfers": 12, "serverSideMoves": 1, "errors": 0}
        });
        let ok = feed(vec![
            json!({"level": "info", "msg": "Copied (new)", "object": "Галерея/2024/01/a.jpg"}),
            json!({"level": "info", "msg": "Moved (server-side) to: _versions/2026-10-18/220001-ab12cd/Галерея/b.jpg", "object": "Галерея/b.jpg"}),
            json!({"level": "info", "msg": "Moved into backup dir", "object": "Галерея/b.jpg"}),
            json!({"level": "info", "msg": "Moved (server-side)", "object": "Видео/c.mov"}),
            stats,
        ]);
        assert_eq!(classify(0, &ok), "ok");
        assert_eq!(ok.stats_bytes, 1_073_741_824);
        assert_eq!(ok.stats_transfers, 12);
        assert_eq!(ok.moved_to_versions(), 2);
        assert!(ok.errors.is_empty());

        let part = feed(vec![json!({
            "level": "error",
            "msg": "Cancelling sync due to fatal error: max transfer limit reached as set by --max-transfer"
        })]);
        assert_eq!(classify(8, &part), "partial");
        assert_eq!(classify(10, &LogSummary::default()), "partial");

        let upl = feed(vec![json!({
            "level": "error",
            "msg": "Received upload limit error: googleapi: Error 403: User rate limit exceeded., userRateLimitExceeded"
        })]);
        assert_eq!(classify(7, &upl), "partial");

        let dele = feed(vec![json!({
            "level": "error",
            "msg": "Couldn't move into backup dir: --max-delete threshold reached",
            "object": "Галерея/x.jpg"
        })]);
        assert_eq!(classify(7, &dele), "too_many_deletes");
        assert!(dele.errors[0].starts_with("Галерея/x.jpg: "));

        let auth = feed(vec![json!({
            "level": "critical",
            "msg": "Failed to create file system: couldn't fetch token: oauth2: \"invalid_grant\" \"Token has been expired or revoked.\" refresh_token=\"1//0gSECRET\""
        })]);
        assert_eq!(classify(1, &auth), "auth_error");
        assert!(!auth.errors[0].contains("1//0gSECRET"));
        assert!(auth.errors[0].contains("***"));

        let path_noise = feed(vec![json!({
            "level": "info",
            "object": "code/node_modules/google-auth-library/oauth2client.js",
            "msg": "Moved (server-side) to: _versions/2026-10-18/x/code/oauth2client.js"
        })]);
        assert_eq!(classify(0, &path_noise), "ok");
        assert_eq!(path_noise.moved, 1);

        let net = feed(vec![json!({
            "level": "error",
            "msg": "couldn't fetch token: Post \"https://oauth2.googleapis.com/token\": dial tcp: i/o timeout"
        })]);
        assert_eq!(classify(1, &net), "error");

        assert_eq!(
            count_dry_run_removals(&[
                r#"{"level":"notice","msg":"Skipped delete as --dry-run is set (size 1.2Mi)","object":"Галерея/a.jpg"}"#.into(),
                r#"{"level":"notice","msg":"Skipped move as --dry-run is set (size 3Mi)","object":"Галерея/b.jpg"}"#.into(),
                r#"{"level":"notice","msg":"Skipped copy as --dry-run is set (size 3Mi)","object":"Галерея/c.jpg"}"#.into(),
                "garbage".into(),
            ]),
            2
        );

        let noise = feed(vec![Value::String("args: sync --max-delete 2000 --max-transfer 700G".into())]);
        assert_eq!(classify(0, &noise), "ok");

        let mut lines = vec![Value::String("2026/10/18 ERROR : not json line".into())];
        for i in 0..30 {
            lines.push(json!({"level": "error", "msg": format!("e{i}").repeat(200)}));
        }
        let err = feed(lines);
        assert_eq!(classify(2, &err), "error");
        assert_eq!(err.errors.len(), KEEP_ERRORS);
        assert!(err.errors.iter().all(|e| e.chars().count() <= ERROR_CHARS));

        assert_eq!(
            filter_lines(&["Галерея".into(), "a*b [1]".into(), "x{y}\\z".into()]),
            vec![
                "+ /Галерея/**",
                "+ /a\\*b \\[1\\]/**",
                "+ /x\\{y\\}\\\\z/**",
                "- **"
            ]
        );

        assert!(parse_plan(r#"[{"dir": "../etc", "remote": "gdrive1"}]"#).is_err());
        assert_eq!(
            parse_plan(r#"[{"dir": "Галерея", "remote": "gdrive1"}]"#).unwrap(),
            vec![PlanItem {
                dir: "Галерея".into(),
                remote: "gdrive1".into()
            }]
        );

        let today = NaiveDate::from_ymd_opt(2026, 10, 18).unwrap();
        let names: Vec<String> = [
            "2026-07-19/",
            "2026-07-20/",
            "2026-10-18/",
            "2025-01-01/",
            "notes/",
            "2026-13-01/",
            "2026-1-1/",
        ]
        .into_iter()
        .map(String::from)
        .collect();
        assert_eq!(
            expired_version_dirs(&names, today, 90),
            vec!["2025-01-01", "2026-07-19"]
        );

        let started = Utc.with_ymd_and_hms(2026, 10, 18, 22, 0, 5).unwrap();
        assert_eq!(
            version_subdir(started, "ab12cdef-0000-4000-8000-000000000000"),
            "2026-10-18/220005-ab12cd"
        );
        assert_ne!(
            version_subdir(started, "ab12cdef-1"),
            version_subdir(started, "ff00aa11-1")
        );

        let dummy = |st: &str| GdriveAccountReport {
            remote: "gdrive1".into(),
            status: st.into(),
            error: None,
            bytes_transferred: 0,
            files_transferred: 0,
            moved_to_versions: 0,
            errors: vec![],
            plan_bytes: None,
            remaining_bytes: None,
            quota: None,
            duration_sec: 0,
            dry_run_sec: None,
            first_byte_sec: None,
            checks: None,
            speed_bps: None,
        };
        assert_eq!(overall_status(&[dummy("ok"), dummy("partial")]), "partial");
        assert_eq!(overall_status(&[dummy("partial"), dummy("auth_error")]), "auth_error");
    }

    #[test]
    fn window_bounds_handles_midnight_wrap() {
        // 2026-10-18 23:00 UTC with window 22:00 +6h -> [22:00 today, 04:00 tomorrow]
        let t1 = Utc.with_ymd_and_hms(2026, 10, 18, 23, 0, 0).unwrap().timestamp();
        let (f1, to1) = window_bounds(t1, 22, 6);
        assert_eq!(f1, Utc.with_ymd_and_hms(2026, 10, 18, 22, 0, 0).unwrap().timestamp());
        assert_eq!(to1, Utc.with_ymd_and_hms(2026, 10, 19, 4, 0, 0).unwrap().timestamp());

        // 2026-10-19 01:00 UTC -> still inside yesterday's 22:00..04:00 window!
        let t2 = Utc.with_ymd_and_hms(2026, 10, 19, 1, 0, 0).unwrap().timestamp();
        let (f2, to2) = window_bounds(t2, 22, 6);
        assert_eq!(f2, f1);
        assert_eq!(to2, to1);
    }
}
