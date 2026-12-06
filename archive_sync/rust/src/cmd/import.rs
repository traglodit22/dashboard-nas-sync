use std::collections::{HashMap, HashSet, VecDeque};
use std::fs::{self, File};
use std::io::{self, Read};
use std::os::unix::fs::MetadataExt;
use std::path::{Component, Path, PathBuf};
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex as StdMutex, OnceLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{anyhow, Result};
use chrono::{DateTime, NaiveDate, NaiveDateTime, SecondsFormat, TimeZone, Utc};
use regex::Regex;
use reqwest::header::{AUTHORIZATION, CONTENT_TYPE};
use reqwest::{Client, Method, StatusCode};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::process::{Child, Command};
use tokio::sync::{Mutex, Semaphore};
use tokio::task::JoinSet;
use tracing::{error, info, warn};

use crate::config::{read_token_file, AddonOptions};
use crate::http_client::build_http_client;
use crate::mount::{MountGuard, MountState};

const PHOTO_EXTS: &[&str] = &["jpg", "jpeg", "png", "heic", "heif", "gif", "webp"];
const VIDEO_EXTS: &[&str] = &["mov", "mp4", "m4v", "3gp"];
const HASH_CHUNK: usize = 1024 * 1024;
const FAILED_LIMIT: usize = 50_000;
const RUN_SECONDS_DEFAULT: u64 = 1800;
const REPORT_EVERY_SECS: u64 = 15;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ImportExit {
    Ok,
    Fail,
    More,
    Idle,
}

#[derive(Debug, Clone)]
pub struct ImportConfig {
    pub dashboard_url: String,
    pub token: String,
    pub import_root: PathBuf,
    pub files_root: PathBuf,
    pub state_dir: PathBuf,
    pub parallel: usize,
    pub skip_videos: bool,
    pub mount_check_enabled: bool,
    pub mount_base: PathBuf,
    pub probe_timeout_secs: u64,
    pub fail_limit: usize,
    pub dir_timeout_secs: u64,
    pub run_seconds: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JournalRecord {
    pub src: String,
    pub dst: String,
    pub state: String,
    pub ts: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
struct FailedEntry {
    n: u32,
    next: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
struct WalkState {
    #[serde(default)]
    queue: Vec<String>,
    #[serde(default)]
    delays: HashMap<String, FailedEntry>,
}

#[derive(Debug, Clone, Default)]
pub struct CsvMediaMeta {
    pub date: String,
    pub favorite: Option<bool>,
    pub keywords: Option<Vec<String>>,
    pub people: Option<Vec<Value>>,
}

#[derive(Debug, Default)]
struct StatsInner {
    counts: HashMap<String, u64>,
    where_label: String,
}

struct Stats {
    started: Instant,
    inner: StdMutex<StatsInner>,
}

impl Stats {
    fn new() -> Self {
        let mut counts = HashMap::new();
        for k in ["imported", "duplicate", "failed", "skipped", "busy"] {
            counts.insert(k.to_string(), 0);
        }
        Self {
            started: Instant::now(),
            inner: StdMutex::new(StatsInner {
                counts,
                where_label: "старт".to_string(),
            }),
        }
    }

    fn add(&self, key: &str) {
        let mut g = self.inner.lock().unwrap();
        *g.counts.entry(key.to_string()).or_insert(0) += 1;
    }

    fn set_where(&self, label: String) {
        self.inner.lock().unwrap().where_label = label;
    }

    fn where_label(&self) -> String {
        self.inner.lock().unwrap().where_label.clone()
    }

    fn done(&self) -> u64 {
        let g = self.inner.lock().unwrap();
        g.counts.get("imported").copied().unwrap_or(0)
            + g.counts.get("duplicate").copied().unwrap_or(0)
    }

    fn failed_count(&self) -> u64 {
        self.inner
            .lock()
            .unwrap()
            .counts
            .get("failed")
            .copied()
            .unwrap_or(0)
    }

    fn skipped_video_count(&self) -> u64 {
        self.inner
            .lock()
            .unwrap()
            .counts
            .get("skipped_video")
            .copied()
            .unwrap_or(0)
    }

    fn rate_per_min(&self) -> f64 {
        let elapsed = self.started.elapsed().as_secs_f64().max(1.0);
        (self.done() as f64) * 60.0 / elapsed
    }

    fn counts_snapshot(&self) -> HashMap<String, u64> {
        self.inner.lock().unwrap().counts.clone()
    }

    fn summary_string(&self) -> String {
        let snap = self.counts_snapshot();
        let mut keys: Vec<&String> = snap.keys().collect();
        keys.sort();
        keys.into_iter()
            .map(|k| format!("{k}={}", snap[k]))
            .collect::<Vec<_>>()
            .join(" ")
    }
}

struct FailedMemory {
    path: PathBuf,
    items: StdMutex<HashMap<String, FailedEntry>>,
}

impl FailedMemory {
    fn load(path: PathBuf) -> Self {
        let map: HashMap<String, FailedEntry> = fs::read_to_string(&path)
            .ok()
            .and_then(|s| serde_json::from_str(&s).ok())
            .unwrap_or_default();
        Self {
            path,
            items: StdMutex::new(map),
        }
    }

    fn should_skip(&self, key: &str) -> bool {
        let g = self.items.lock().unwrap();
        g.get(key).map(|e| e.next > now_epoch_f64()).unwrap_or(false)
    }

    fn note(&self, key: &str) {
        let mut g = self.items.lock().unwrap();
        let count = g.get(key).map(|e| e.n).unwrap_or(0) + 1;
        let backoff = (600.0 * 2f64.powi((count - 1).min(16) as i32)).min(86_400.0);
        g.insert(
            key.to_string(),
            FailedEntry {
                n: count,
                next: now_epoch_f64() + backoff,
            },
        );
    }

    fn clear(&self, key: &str) {
        self.items.lock().unwrap().remove(key);
    }

    fn save(&self) {
        let mut g = self.items.lock().unwrap();
        if g.len() > FAILED_LIMIT {
            let mut entries: Vec<(String, FailedEntry)> = g.drain().collect();
            entries.sort_by(|a, b| a.1.next.total_cmp(&b.1.next));
            let keep = entries.split_off(entries.len() - FAILED_LIMIT);
            *g = keep.into_iter().collect();
        }
        let _ = write_json_atomic(&self.path, &*g);
    }
}

struct Journal {
    dir: PathBuf,
}

impl Journal {
    fn new(dir: PathBuf) -> Result<Self> {
        fs::create_dir_all(&dir)?;
        Ok(Self { dir })
    }

    fn record_path(&self, file_id: &str) -> PathBuf {
        self.dir.join(format!("{file_id}.json"))
    }

    fn write(&self, file_id: &str, rec: &JournalRecord) {
        let _ = write_json_atomic(&self.record_path(file_id), rec);
    }

    fn remove(&self, file_id: &str) {
        let _ = fs::remove_file(self.record_path(file_id));
    }

    fn items(&self) -> Vec<(String, JournalRecord)> {
        let mut names: Vec<String> = fs::read_dir(&self.dir)
            .ok()
            .into_iter()
            .flatten()
            .flatten()
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .filter(|n| n.ends_with(".json"))
            .collect();
        names.sort();
        let mut out = Vec::new();
        for name in names {
            let path = self.dir.join(&name);
            if let Ok(raw) = fs::read_to_string(&path) {
                if let Ok(rec) = serde_json::from_str::<JournalRecord>(&raw) {
                    let id = name.strip_suffix(".json").unwrap_or(&name).to_string();
                    out.push((id, rec));
                }
            }
        }
        out
    }
}

#[derive(Debug, Clone)]
enum StopReason {
    StorageDown(String),
    Fatal(String),
}

struct Health {
    limit: usize,
    streak: StdMutex<usize>,
    stop: Arc<AtomicBool>,
    reason: StdMutex<Option<StopReason>>,
}

impl Health {
    fn new(limit: usize, stop: Arc<AtomicBool>) -> Self {
        Self {
            limit: limit.max(1),
            streak: StdMutex::new(0),
            stop,
            reason: StdMutex::new(None),
        }
    }

    fn ok(&self) {
        *self.streak.lock().unwrap() = 0;
    }

    fn fail(&self, msg: &str) -> bool {
        let streak = {
            let mut s = self.streak.lock().unwrap();
            *s += 1;
            *s
        };
        warn!(streak, limit = self.limit, reason = %msg, "[import] storage/service failure");
        if streak >= self.limit {
            *self.reason.lock().unwrap() = Some(StopReason::StorageDown(msg.to_string()));
            self.stop.store(true, Ordering::SeqCst);
            true
        } else {
            false
        }
    }

    fn set_fatal(&self, msg: String) {
        *self.reason.lock().unwrap() = Some(StopReason::Fatal(msg));
        self.stop.store(true, Ordering::SeqCst);
    }

    fn take_reason(&self) -> Option<StopReason> {
        self.reason.lock().unwrap().clone()
    }
}

struct ExifTool {
    available: bool,
    child: Mutex<Option<Child>>,
}

impl ExifTool {
    fn new() -> Self {
        let available = which_in_path("exiftool");
        Self {
            available,
            child: Mutex::new(None),
        }
    }

    async fn capture_date(&self, path: &Path) -> Option<String> {
        if !self.available {
            return None;
        }
        let path_str = path.to_str()?;
        if path_str.contains('\n') {
            return None;
        }

        let mut guard = self.child.lock().await;
        if guard
            .as_mut()
            .map(|c| c.try_wait().ok().flatten().is_some())
            .unwrap_or(true)
        {
            *guard = spawn_exiftool();
        }
        let child = guard.as_mut()?;

        let req = format!(
            "-s3\n-d\n%Y-%m-%dT%H:%M:%S\n-DateTimeOriginal\n-CreateDate\n{path_str}\n-execute\n"
        );
        let write_res = if let Some(stdin) = child.stdin.as_mut() {
            async {
                stdin.write_all(req.as_bytes()).await?;
                stdin.flush().await
            }
            .await
        } else {
            Err(io::Error::new(io::ErrorKind::BrokenPipe, "no stdin"))
        };
        if write_res.is_err() {
            if let Some(mut c) = guard.take() {
                let _ = c.kill().await;
            }
            return None;
        }

        let read_fut = async {
            let stdout = child
                .stdout
                .as_mut()
                .ok_or_else(|| io::Error::new(io::ErrorKind::BrokenPipe, "no stdout"))?;
            let mut out = Vec::new();
            let mut buf = [0u8; 4096];
            loop {
                if out.windows(7).any(|w| w == b"{ready}") {
                    break;
                }
                let n = stdout.read(&mut buf).await?;
                if n == 0 {
                    return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "exiftool eof"));
                }
                out.extend_from_slice(&buf[..n]);
            }
            Ok::<Vec<u8>, io::Error>(out)
        };

        let out = match tokio::time::timeout(Duration::from_secs(30), read_fut).await {
            Ok(Ok(bytes)) => bytes,
            _ => {
                if let Some(mut c) = guard.take() {
                    let _ = c.kill().await;
                }
                return None;
            }
        };

        let text = String::from_utf8_lossy(&out);
        let before_ready = text.split("{ready}").next().unwrap_or("");
        static EXIF_RE: OnceLock<Regex> = OnceLock::new();
        let re = EXIF_RE.get_or_init(|| Regex::new(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}$").unwrap());
        for line in before_ready.lines() {
            let trimmed = line.trim();
            if re.is_match(trimmed) && !trimmed.starts_with("0000") {
                return Some(trimmed.to_string());
            }
        }
        None
    }

    async fn close(&self) {
        let mut guard = self.child.lock().await;
        if let Some(mut child) = guard.take() {
            if let Some(stdin) = child.stdin.as_mut() {
                let _ = stdin.write_all(b"-stay_open\nFalse\n").await;
                let _ = stdin.flush().await;
            }
            if tokio::time::timeout(Duration::from_secs(5), child.wait())
                .await
                .is_err()
            {
                let _ = child.kill().await;
            }
        }
    }
}

fn spawn_exiftool() -> Option<Child> {
    Command::new("exiftool")
        .args(["-stay_open", "True", "-@", "-"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .ok()
}

fn which_in_path(bin: &str) -> bool {
    std::env::var_os("PATH")
        .map(|paths| std::env::split_paths(&paths).any(|dir| dir.join(bin).is_file()))
        .unwrap_or(false)
}

struct ImportApi {
    client: Client,
    base: String,
    token: String,
}

impl ImportApi {
    async fn request(
        &self,
        method: Method,
        path: &str,
        body: Option<&Value>,
        timeout: Duration,
        retries: usize,
    ) -> (u16, Option<Value>) {
        let url = format!("{}{}", self.base, path);
        let mut last_status = 0u16;
        let mut last_payload = None;

        for attempt in 1..=retries.max(1) {
            let mut req = self
                .client
                .request(method.clone(), &url)
                .timeout(timeout)
                .header(AUTHORIZATION, format!("Bearer {}", self.token))
                .header("X-NAS-Agent-Id", "archive-import");
            if let Some(b) = body {
                req = req
                    .header(CONTENT_TYPE, "application/json")
                    .body(serde_json::to_vec(b).unwrap_or_default());
            }
            match req.send().await {
                Ok(resp) => {
                    last_status = resp.status().as_u16();
                    let raw = resp.bytes().await.unwrap_or_default();
                    last_payload = serde_json::from_slice::<Value>(&raw).ok();
                }
                Err(_) => {
                    last_status = 0;
                    last_payload = None;
                }
            }
            if last_status != 0 && last_status != StatusCode::BAD_GATEWAY.as_u16() && last_status != StatusCode::GATEWAY_TIMEOUT.as_u16() {
                break;
            }
            if attempt < retries {
                tokio::time::sleep(Duration::from_secs(2 * attempt as u64)).await;
            }
        }
        (last_status, last_payload)
    }

    async fn register(&self, body: &Value) -> (u16, Option<Value>) {
        self.request(
            Method::POST,
            "/api/sync/nas/import/register",
            Some(body),
            Duration::from_secs(60),
            3,
        )
        .await
    }

    async fn report(&self, status: &str, label: &str, done: u64) {
        let encoded_label = percent_encoding::utf8_percent_encode(
            label,
            percent_encoding::NON_ALPHANUMERIC,
        );
        let path = format!(
            "/api/sync/nas/import/status?status={status}&archive={encoded_label}&done={done}&total=0&archivesLeft=0"
        );
        let _ = self
            .request(Method::GET, &path, None, Duration::from_secs(10), 1)
            .await;
    }
}

pub async fn run_import_service(
    options_path: &Path,
    mount_base: PathBuf,
    data_dir: PathBuf,
    once: bool,
) -> Result<()> {
    let client = build_http_client(Duration::from_secs(20), Some(Duration::from_secs(60)))?;

    loop {
        let opts = match AddonOptions::load(options_path) {
            Ok(o) => o,
            Err(err) => {
                error!(error = %err, "[import] failed to load options");
                if once {
                    return Err(err);
                }
                tokio::time::sleep(Duration::from_secs(30)).await;
                continue;
            }
        };

        if !opts.import_enabled {
            info!("[import] disabled (import_enabled != true)");
            if once {
                return Ok(());
            }
            std::future::pending::<()>().await;
        }

        let retry_delay = opts.retry_delay_seconds.max(5);
        let base_url = opts.service_url.trim().trim_end_matches('/').to_string();
        let token = read_token_file(&opts.token_file);
        if base_url.is_empty() || token.is_none() {
            warn!("[import] service URL or token file is missing");
            if once {
                anyhow::bail!("service URL or token missing");
            }
            tokio::time::sleep(Duration::from_secs(retry_delay)).await;
            continue;
        }

        let import_root_raw = opts.effective_import_root();
        let files_root_raw = opts.files_root.clone();
        let cfg = ImportConfig {
            dashboard_url: base_url,
            token: token.unwrap(),
            import_root: fs::canonicalize(&import_root_raw).unwrap_or(import_root_raw),
            files_root: fs::canonicalize(&files_root_raw).unwrap_or(files_root_raw),
            state_dir: data_dir.clone(),
            parallel: opts.effective_import_parallel(),
            skip_videos: opts.import_skip_videos,
            mount_check_enabled: opts.mount_check_enabled,
            mount_base: mount_base.clone(),
            probe_timeout_secs: opts.effective_import_probe_timeout(),
            fail_limit: opts.effective_import_fail_limit(),
            dir_timeout_secs: opts.effective_import_dir_scan_timeout(),
            run_seconds: RUN_SECONDS_DEFAULT,
        };

        info!(root = %cfg.import_root.display(), parallel = cfg.parallel, "[import] media scan started");
        let exit = run_import_once(client.clone(), cfg).await;

        if once {
            return match exit {
                ImportExit::Fail => anyhow::bail!("import pass failed"),
                _ => Ok(()),
            };
        }

        match exit {
            ImportExit::Ok => {
                info!("[import] media scan finished");
                tokio::time::sleep(Duration::from_secs(retry_delay)).await;
            }
            ImportExit::More => {
                info!("[import] media scan paused (time budget); continuing");
            }
            ImportExit::Idle => {
                let sleep_s = retry_delay.max(300);
                info!(sleep_s, "[import] nothing to import");
                tokio::time::sleep(Duration::from_secs(sleep_s)).await;
            }
            ImportExit::Fail => {
                warn!(retry_delay, "[import] media scan failed; retrying");
                tokio::time::sleep(Duration::from_secs(retry_delay)).await;
            }
        }
    }
}

pub async fn run_import_once(client: Client, cfg: ImportConfig) -> ImportExit {
    if cfg.dashboard_url.is_empty() || cfg.token.is_empty() {
        warn!("[import] DASHBOARD_URL and NAS_SYNC_TOKEN are required");
        return ImportExit::Fail;
    }
    let _ = fs::create_dir_all(&cfg.state_dir);

    let stop = Arc::new(AtomicBool::new(false));
    let api = Arc::new(ImportApi {
        client,
        base: cfg.dashboard_url.clone(),
        token: cfg.token.clone(),
    });
    let journal = match Journal::new(cfg.state_dir.join("import-journal")) {
        Ok(j) => Arc::new(j),
        Err(err) => {
            error!(error = %err, "[import] failed to initialize journal dir");
            return ImportExit::Fail;
        }
    };
    let failed = Arc::new(FailedMemory::load(cfg.state_dir.join("import-failed.json")));
    let health = Arc::new(Health::new(cfg.fail_limit, stop.clone()));
    let stats = Arc::new(Stats::new());
    let exif = Arc::new(ExifTool::new());

    if let Err(reason) = storage_guard(&cfg, &api).await {
        warn!(reason = %reason, "[import] storage guard failed");
        return ImportExit::Fail;
    }

    let ctx = Arc::new(ImporterCtx {
        cfg: cfg.clone(),
        api: api.clone(),
        journal,
        failed: failed.clone(),
        health: health.clone(),
        stats: stats.clone(),
        exif: exif.clone(),
        stop: stop.clone(),
    });

    recover_journal(&ctx).await;
    if stop.load(Ordering::SeqCst) {
        cleanup_after_run(&ctx, ImportExit::Fail).await;
        return ImportExit::Fail;
    }

    // Background status reporter every 15s.
    let rep_stop = stop.clone();
    let rep_api = api.clone();
    let rep_stats = stats.clone();
    let reporter_handle = tokio::spawn(async move {
        let mut ticker = tokio::time::interval(Duration::from_secs(REPORT_EVERY_SECS));
        ticker.tick().await;
        while !rep_stop.load(Ordering::SeqCst) {
            ticker.tick().await;
            if rep_stop.load(Ordering::SeqCst) {
                break;
            }
            let label = format!(
                "импорт :: {} · {:.0}/мин",
                rep_stats.where_label(),
                rep_stats.rate_per_min()
            );
            rep_api.report("running", &label, rep_stats.done()).await;
        }
    });

    info!(
        root = %cfg.import_root.display(),
        files_root = %cfg.files_root.display(),
        parallel = cfg.parallel,
        "[import] walk started"
    );

    let exit = run_walk(&ctx).await;
    stop.store(true, Ordering::SeqCst);
    reporter_handle.abort();

    let final_exit = match health.take_reason() {
        Some(StopReason::StorageDown(reason)) => {
            warn!(reason = %reason, "[import] stopping: storage/service unavailable");
            api.report("error", "хранилище недоступно", stats.done()).await;
            ImportExit::Fail
        }
        Some(StopReason::Fatal(reason)) => {
            error!(reason = %reason, "[import] stopping: fatal error");
            api.report("error", &reason, stats.done()).await;
            ImportExit::Fail
        }
        None => exit,
    };

    cleanup_after_run(&ctx, final_exit).await;

    info!(
        summary = %stats.summary_string(),
        rate = format!("{:.1}/min", stats.rate_per_min()),
        exit = ?final_exit,
        "[import] walk finished"
    );

    if matches!(final_exit, ImportExit::Ok | ImportExit::Idle) {
        let skipped_v = stats.skipped_video_count();
        let label = if skipped_v > 0 {
            info!(skipped_v, "[import] videos left in place because import_skip_videos=true");
            format!("пропущено видео: {skipped_v} (import_skip_videos включён)")
        } else {
            "waiting for Apple media".to_string()
        };
        api.report("idle", &label, stats.done()).await;
    }

    final_exit
}

async fn cleanup_after_run(ctx: &ImporterCtx, exit: ImportExit) {
    ctx.exif.close().await;
    ctx.failed.save();
    let exit_code = match exit {
        ImportExit::Ok => 0,
        ImportExit::Fail => 1,
        ImportExit::More => 3,
        ImportExit::Idle => 4,
    };
    let summary_path = ctx.cfg.state_dir.join("import-state.json");
    let _ = write_json_atomic(
        &summary_path,
        &json!({
            "updatedAt": Utc::now().to_rfc3339_opts(SecondsFormat::Secs, true),
            "exit": exit_code,
            "counts": ctx.stats.counts_snapshot(),
            "ratePerMin": (ctx.stats.rate_per_min() * 10.0).round() / 10.0,
        }),
    );
}

struct ImporterCtx {
    cfg: ImportConfig,
    api: Arc<ImportApi>,
    journal: Arc<Journal>,
    failed: Arc<FailedMemory>,
    health: Arc<Health>,
    stats: Arc<Stats>,
    exif: Arc<ExifTool>,
    stop: Arc<AtomicBool>,
}

async fn storage_guard(cfg: &ImportConfig, api: &ImportApi) -> Result<(), String> {
    let guard = MountGuard::new(cfg.mount_check_enabled, cfg.mount_base.clone(), Duration::ZERO);
    match guard.state(&cfg.import_root) {
        MountState::NotMounted => {
            warn!(root = %cfg.import_root.display(), "[import] storage unavailable: not a real mount");
            api.report("error", "хранилище недоступно", 0).await;
            return Err("not mounted".to_string());
        }
        MountState::Unknown => {
            warn!(root = %cfg.import_root.display(), "[import] warning: cannot determine mount state; continuing");
        }
        MountState::Mounted => {}
    }

    let root = cfg.import_root.clone();
    let probe = tokio::time::timeout(
        Duration::from_secs(cfg.probe_timeout_secs),
        tokio::task::spawn_blocking(move || -> io::Result<()> {
            let _ = fs::read_dir(&root)?;
            let marker = root.join(".import-probe");
            File::create(&marker)?;
            fs::remove_file(&marker)?;
            Ok(())
        }),
    )
    .await;

    match probe {
        Ok(Ok(Ok(()))) => Ok(()),
        Ok(Ok(Err(e))) => {
            api.report("error", "хранилище недоступно", 0).await;
            Err(format!("probe failed: {e}"))
        }
        Ok(Err(e)) => {
            api.report("error", "хранилище недоступно", 0).await;
            Err(format!("probe task error: {e}"))
        }
        Err(_) => {
            api.report("error", "хранилище недоступно", 0).await;
            Err(format!("probe timeout after {}s", cfg.probe_timeout_secs))
        }
    }
}

async fn finish_commit(ctx: &ImporterCtx, file_id: &str, src: &Path, dst: &Path) -> &'static str {
    let (status, body) = ctx
        .api
        .register(&json!({"action": "commit", "fileId": file_id}))
        .await;
    let state = body
        .as_ref()
        .and_then(|v| v.get("status"))
        .and_then(Value::as_str);

    if status == 200 && matches!(state, Some("committed") | Some("duplicate")) {
        ctx.journal.remove(file_id);
        ctx.health.ok();
        return if state == Some("committed") {
            "imported"
        } else {
            "duplicate"
        };
    }

    if status == 404 || status == 409 {
        warn!(status, state = ?state, file = %file_name_str(src), "[import] commit rejected; returning file to import folder");
        if let Err(err) = move_back(src, dst) {
            warn!(dst = %dst.display(), error = %err, "[import] move_back failed");
            return "failed";
        }
        let _ = ctx
            .api
            .register(&json!({"action": "release", "fileId": file_id}))
            .await;
        ctx.journal.remove(file_id);
        return "failed";
    }

    ctx.health.fail(&format!("commit HTTP {status}"));
    "failed"
}

async fn recover_journal(ctx: &ImporterCtx) {
    for (file_id, rec) in ctx.journal.items() {
        let src = PathBuf::from(&rec.src);
        let dst = PathBuf::from(&rec.dst);
        let mut state = rec.state.as_str();
        if state == "reserved" {
            if !rec.dst.is_empty() && dst.exists() && !src.exists() {
                state = "moved";
            } else {
                let _ = ctx
                    .api
                    .register(&json!({"action": "release", "fileId": file_id}))
                    .await;
                ctx.journal.remove(&file_id);
                continue;
            }
        }
        if state == "moved" {
            let outcome = finish_commit(ctx, &file_id, &src, &dst).await;
            info!(file = %file_name_str(&src), outcome, "[import] recovered journal item");
        }
    }
}

async fn import_single_file(
    ctx: Arc<ImporterCtx>,
    path: PathBuf,
    csv_meta: Option<Arc<HashMap<String, CsvMediaMeta>>>,
) -> &'static str {
    if ctx.stop.load(Ordering::SeqCst) {
        return "skipped";
    }
    let meta = match fs::metadata(&path) {
        Ok(m) => m,
        Err(_) => return "skipped",
    };
    let size = meta.len();
    if size == 0 {
        return "skipped";
    }
    let key = format!("{}|{}|{}", path.display(), size, meta.mtime());
    if ctx.failed.should_skip(&key) {
        return "deferred";
    }

    let hash_path = path.clone();
    let content_hash = match tokio::task::spawn_blocking(move || sha256_file(&hash_path)).await {
        Ok(Ok(h)) => h,
        Ok(Err(err)) => {
            ctx.failed.note(&key);
            ctx.health
                .fail(&format!("read {}: {err}", file_name_str(&path)));
            return "failed";
        }
        Err(_) => return "failed",
    };

    let name = file_name_str(&path);
    let csv_entry = csv_meta.as_ref().and_then(|m| m.get(&name));
    let captured = if let Some(entry) = csv_entry {
        Some(entry.date.clone())
    } else if let Some(d) = ctx.exif.capture_date(&path).await {
        Some(d)
    } else if let Some(d) = sidecar_date(&path) {
        Some(d)
    } else {
        filename_date(&name)
    };

    let photos_meta: Option<Value> = csv_entry.and_then(|e| {
        let mut map = serde_json::Map::new();
        if let Some(fav) = e.favorite {
            map.insert("favorite".into(), json!(fav));
        }
        if let Some(ref kw) = e.keywords {
            map.insert("keywords".into(), json!(kw));
        }
        if let Some(ref ppl) = e.people {
            map.insert("people".into(), json!(ppl));
        }
        if map.is_empty() {
            None
        } else {
            Some(Value::Object(map))
        }
    });

    let mut reserved: Option<(String, PathBuf)> = None;
    for unique in [false, true] {
        let req = json!({
            "action": "reserve",
            "originalName": name,
            "sizeBytes": size,
            "contentHash": content_hash,
            "capturedAt": captured,
            "photosMeta": photos_meta,
            "unique": unique,
        });
        let (status, body) = ctx.api.register(&req).await;
        if status == 401 {
            ctx.health
                .set_fatal("dashboard rejected the token (HTTP 401)".to_string());
            return "failed";
        }
        if status == 400 {
            let err_msg = body
                .as_ref()
                .and_then(|v| v.get("error"))
                .and_then(Value::as_str)
                .unwrap_or("rejected");
            warn!(file = %name, error = %err_msg, "[import] file rejected by server");
            ctx.failed.note(&key);
            return "failed";
        }
        if status != 200 {
            ctx.health.fail(&format!("reserve HTTP {status}"));
            return "failed";
        }
        let Some(body_val) = body else {
            ctx.health.fail("reserve empty JSON");
            return "failed";
        };
        ctx.health.ok();
        let state = body_val.get("status").and_then(Value::as_str).unwrap_or("");
        if state == "duplicate" {
            let _ = fs::remove_file(&path);
            ctx.failed.clear(&key);
            return "duplicate";
        }
        if state != "reserved" {
            return "busy";
        }
        let file_id = body_val
            .get("fileId")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        let rel = body_val
            .get("path")
            .and_then(Value::as_str)
            .unwrap_or("");
        let dst = safe_join_under(&ctx.cfg.files_root, rel);
        if dst.is_none() || dst.as_ref().is_some_and(|p| p.symlink_metadata().is_ok()) {
            let _ = ctx
                .api
                .register(&json!({"action": "release", "fileId": file_id}))
                .await;
            if dst.is_none() {
                warn!(rel, "[import] unsafe gallery path from dashboard");
                return "failed";
            }
            continue;
        }
        reserved = Some((file_id, dst.unwrap()));
        break;
    }

    let Some((file_id, dst)) = reserved else {
        return "failed";
    };

    ctx.journal.write(
        &file_id,
        &JournalRecord {
            src: path.to_string_lossy().into_owned(),
            dst: dst.to_string_lossy().into_owned(),
            state: "reserved".to_string(),
            ts: now_epoch_f64(),
        },
    );

    let src_m = path.clone();
    let dst_m = dst.clone();
    let hash_m = content_hash.clone();
    let move_res =
        tokio::task::spawn_blocking(move || move_into_gallery(&src_m, &dst_m, &hash_m)).await;
    match move_res {
        Ok(Ok(())) => {}
        Ok(Err(err)) => {
            let _ = ctx
                .api
                .register(&json!({"action": "release", "fileId": file_id}))
                .await;
            ctx.journal.remove(&file_id);
            ctx.failed.note(&key);
            ctx.health.fail(&format!("move {name}: {err}"));
            return "failed";
        }
        Err(_) => return "failed",
    }

    ctx.journal.write(
        &file_id,
        &JournalRecord {
            src: path.to_string_lossy().into_owned(),
            dst: dst.to_string_lossy().into_owned(),
            state: "moved".to_string(),
            ts: now_epoch_f64(),
        },
    );

    let outcome = finish_commit(&ctx, &file_id, &path, &dst).await;
    if outcome == "failed" {
        ctx.failed.note(&key);
    } else {
        ctx.failed.clear(&key);
    }
    outcome
}

// --- Streaming directory walk + ZIP archives ---

enum DirItem {
    Entry { path: PathBuf, name: String, is_dir: bool },
    End,
    Error(String),
}

async fn scan_directory_entries(dir: PathBuf, idle_timeout_secs: u64) -> Result<Vec<(PathBuf, String, bool)>> {
    let (tx, mut rx) = tokio::sync::mpsc::channel::<DirItem>(2000);
    std::thread::spawn(move || {
        match fs::read_dir(&dir) {
            Ok(iter) => {
                for entry_res in iter {
                    let Ok(entry) = entry_res else { continue };
                    let name = entry.file_name().to_string_lossy().into_owned();
                    let is_dir = entry
                        .file_type()
                        .map(|ft| ft.is_dir())
                        .unwrap_or(false);
                    if tx
                        .blocking_send(DirItem::Entry {
                            path: entry.path(),
                            name,
                            is_dir,
                        })
                        .is_err()
                    {
                        return;
                    }
                }
                let _ = tx.blocking_send(DirItem::End);
            }
            Err(err) => {
                let _ = tx.blocking_send(DirItem::Error(err.to_string()));
            }
        }
    });

    let mut out = Vec::new();
    let timeout = Duration::from_secs(idle_timeout_secs);
    loop {
        match tokio::time::timeout(timeout, rx.recv()).await {
            Ok(Some(DirItem::Entry { path, name, is_dir })) => out.push((path, name, is_dir)),
            Ok(Some(DirItem::End)) | Ok(None) => return Ok(out),
            Ok(Some(DirItem::Error(msg))) => return Err(anyhow!(msg)),
            Err(_) => return Err(anyhow!("dir listing stalled after {idle_timeout_secs}s")),
        }
    }
}

struct ScanDirOut {
    subdirs: Vec<PathBuf>,
    archives: Vec<PathBuf>,
    failed_or_pending: usize,
}

async fn scan_dir_and_import(
    ctx: &Arc<ImporterCtx>,
    sem: &Arc<Semaphore>,
    dir: &Path,
    csv_meta: Option<Arc<HashMap<String, CsvMediaMeta>>>,
    mut leftovers: Option<&mut Vec<PathBuf>>,
) -> Result<ScanDirOut> {
    let rel_label = dir
        .strip_prefix(&ctx.cfg.import_root)
        .ok()
        .and_then(|p| {
            let s = p.to_string_lossy();
            if s.is_empty() { None } else { Some(s.into_owned()) }
        })
        .unwrap_or_else(|| ".".to_string());
    ctx.stats.set_where(rel_label);

    let entries = scan_directory_entries(dir.to_path_buf(), ctx.cfg.dir_timeout_secs).await?;
    let mut subdirs = Vec::new();
    let mut videos = Vec::new();
    let mut archives = Vec::new();
    let mut csvs = Vec::new();
    let mut set: JoinSet<&'static str> = JoinSet::new();

    for (full, name, is_dir) in entries {
        if ctx.stop.load(Ordering::SeqCst) {
            break;
        }
        if name.starts_with('.') {
            continue;
        }
        if is_dir {
            subdirs.push(full);
            continue;
        }
        let ext = full
            .extension()
            .and_then(|e| e.to_str())
            .map(|s| s.to_ascii_lowercase())
            .unwrap_or_default();
        if ext == "zip" {
            archives.push(full);
        } else if ext == "csv" {
            csvs.push(full);
        } else if VIDEO_EXTS.contains(&ext.as_str()) {
            if ctx.cfg.skip_videos {
                ctx.stats.add("skipped_video");
                if let Some(ref mut lo) = leftovers {
                    lo.push(full);
                }
            } else {
                videos.push(full);
            }
        } else if PHOTO_EXTS.contains(&ext.as_str()) {
            let permit = sem.clone().acquire_owned().await.unwrap();
            let c = ctx.clone();
            let m = csv_meta.clone();
            set.spawn(async move {
                let _permit = permit;
                import_single_file(c, full, m).await
            });
        } else if let Some(ref mut lo) = leftovers {
            lo.push(full);
        }
    }

    let video_meta = if !videos.is_empty() && !csvs.is_empty() {
        let mut merged = load_csv_files(&csvs);
        if let Some(ref existing) = csv_meta {
            for (k, v) in existing.iter() {
                merged.insert(k.clone(), v.clone());
            }
        }
        Some(Arc::new(merged))
    } else {
        csv_meta
    };

    for video in videos {
        if ctx.stop.load(Ordering::SeqCst) {
            break;
        }
        let permit = sem.clone().acquire_owned().await.unwrap();
        let c = ctx.clone();
        let m = video_meta.clone();
        set.spawn(async move {
            let _permit = permit;
            import_single_file(c, video, m).await
        });
    }

    let mut failed_or_pending = 0usize;
    while let Some(joined) = set.join_next().await {
        match joined {
            Ok(outcome) => {
                ctx.stats.add(outcome);
                if matches!(outcome, "failed" | "busy" | "deferred") {
                    failed_or_pending += 1;
                }
            }
            Err(_) => {
                ctx.stats.add("failed");
                failed_or_pending += 1;
            }
        }
    }

    Ok(ScanDirOut {
        subdirs,
        archives,
        failed_or_pending,
    })
}

async fn process_archive(ctx: &Arc<ImporterCtx>, sem: &Arc<Semaphore>, archive: &Path) {
    let name = file_name_str(archive);
    let mut hasher = Sha256::new();
    hasher.update(archive.to_string_lossy().as_bytes());
    let tag: String = hex::encode(hasher.finalize()).chars().take(8).collect();
    let work = ctx.cfg.import_root.join(format!(".tmp.{tag}"));
    let marker = work.join(".unpacked");
    ctx.stats.set_where(name.clone());

    if !marker.exists() {
        info!(archive = %name, "[import] unpacking zip archive");
        let arch_c = archive.to_path_buf();
        let work_c = work.clone();
        let marker_c = marker.clone();
        let unpack_res = tokio::task::spawn_blocking(move || unpack_zip_safely(&arch_c, &work_c, &marker_c)).await;
        match unpack_res {
            Ok(Ok(())) => {}
            Ok(Err(err)) => {
                warn!(archive = %name, error = %err, "[import] zip unpack failed");
                ctx.failed.note(&format!("{}|zip", archive.display()));
                return;
            }
            Err(_) => return,
        }
    }

    let csv_meta = Arc::new(load_csv_metadata(&work));
    let mut leftovers = Vec::new();
    let mut stack = vec![work.clone()];
    let mut failed = 0usize;

    while let Some(current) = stack.pop() {
        if ctx.stop.load(Ordering::SeqCst) {
            break;
        }
        match scan_dir_and_import(ctx, sem, &current, Some(csv_meta.clone()), Some(&mut leftovers)).await {
            Ok(out) => {
                failed += out.failed_or_pending;
                stack.extend(out.subdirs);
                for nested in out.archives {
                    Box::pin(process_archive(ctx, sem, &nested)).await;
                }
            }
            Err(err) => {
                warn!(dir = %current.display(), error = %err, "[import] archive dir scan failed");
                failed += 1;
            }
        }
    }

    if failed == 0 && !ctx.stop.load(Ordering::SeqCst) {
        if !keep_leftovers(&ctx.cfg.import_root, &work, &name, &leftovers) {
            warn!(archive = %name, "[import] archive kept: failed to preserve all leftovers");
            return;
        }
        let _ = fs::remove_file(archive);
        let _ = fs::remove_dir_all(&work);
        info!(archive = %name, "[import] archive done");
    } else {
        info!(archive = %name, failed, "[import] archive incomplete; will resume");
    }
}

fn unpack_zip_safely(archive: &Path, work: &Path, marker: &Path) -> Result<()> {
    fs::create_dir_all(work)?;
    let file = File::open(archive)?;
    let mut zip = zip::ZipArchive::new(file)?;
    for i in 0..zip.len() {
        let mut entry = zip.by_index(i)?;
        if entry.is_dir() {
            continue;
        }
        let Some(target) = safe_join_under(work, entry.name()) else {
            continue;
        };
        if let Some(parent) = target.parent() {
            fs::create_dir_all(parent)?;
        }
        let mut out = File::create(&target)?;
        io::copy(&mut entry, &mut out)?;
    }
    File::create(marker)?;
    Ok(())
}

fn keep_leftovers(import_root: &Path, work: &Path, archive_name: &str, leftovers: &[PathBuf]) -> bool {
    if leftovers.is_empty() {
        return true;
    }
    let stem = Path::new(archive_name)
        .file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or(archive_name);
    let mut dest_root = import_root.join(format!("{stem} (не импортировано)"));
    let mut n = 2u32;
    while dest_root.exists() {
        dest_root = import_root.join(format!("{stem} (не импортировано {n})"));
        n += 1;
    }
    let mut ok = true;
    for src in leftovers {
        if !src.exists() {
            continue;
        }
        let rel = src.strip_prefix(work).unwrap_or(src);
        let dst = dest_root.join(rel);
        if let Some(parent) = dst.parent() {
            if fs::create_dir_all(parent).is_err() {
                ok = false;
                continue;
            }
        }
        if let Err(err) = fs::rename(src, &dst) {
            warn!(src = %src.display(), error = %err, "[import] keep_leftover rename failed");
            ok = false;
        }
    }
    info!(count = leftovers.len(), dest = %file_name_str(&dest_root), "[import] preserved leftover files");
    ok
}

async fn run_walk(ctx: &Arc<ImporterCtx>) -> ImportExit {
    let walk_file = ctx.cfg.state_dir.join("import-walk.json");
    let mut state: WalkState = fs::read_to_string(&walk_file)
        .ok()
        .and_then(|s| serde_json::from_str(&s).ok())
        .unwrap_or_default();

    let mut queue: VecDeque<String> = if state.queue.is_empty() {
        VecDeque::from([ctx.cfg.import_root.to_string_lossy().into_owned()])
    } else {
        state.queue.into_iter().collect()
    };
    let mut seen: HashSet<String> = queue.iter().cloned().collect();
    let sem = Arc::new(Semaphore::new(ctx.cfg.parallel.clamp(1, 8)));
    let deadline = Instant::now() + Duration::from_secs(ctx.cfg.run_seconds);
    let mut budget_hit = false;
    let mut skipped_in_row = 0usize;

    let save_walk = |q: &VecDeque<String>, delays: &HashMap<String, FailedEntry>| {
        let ws = WalkState {
            queue: q.iter().cloned().collect(),
            delays: delays.clone(),
        };
        let _ = write_json_atomic(&walk_file, &ws);
    };

    while let Some(current_str) = queue.pop_front() {
        if ctx.stop.load(Ordering::SeqCst) {
            queue.push_front(current_str);
            break;
        }
        if Instant::now() >= deadline {
            budget_hit = true;
            queue.push_front(current_str);
            info!(secs = ctx.cfg.run_seconds, "[import] run time budget reached");
            break;
        }
        if let Some(delay) = state.delays.get(&current_str) {
            if delay.next > now_epoch_f64() {
                queue.push_back(current_str);
                skipped_in_row += 1;
                if skipped_in_row >= queue.len() {
                    break;
                }
                continue;
            }
        }
        skipped_in_row = 0;

        let current = PathBuf::from(&current_str);
        if !current.is_dir() {
            seen.remove(&current_str);
            continue;
        }

        match scan_dir_and_import(ctx, &sem, &current, None, None).await {
            Ok(out) => {
                state.delays.remove(&current_str);
                for sub in out.subdirs {
                    let s = sub.to_string_lossy().into_owned();
                    if seen.insert(s.clone()) {
                        queue.push_back(s);
                    }
                }
                for arch in out.archives {
                    if ctx.stop.load(Ordering::SeqCst) {
                        break;
                    }
                    process_archive(ctx, &sem, &arch).await;
                }
                if current != ctx.cfg.import_root {
                    let _ = fs::remove_dir(&current); // succeeds only if empty
                }
                save_walk(&queue, &state.delays);
            }
            Err(err) => {
                let count = state.delays.get(&current_str).map(|d| d.n).unwrap_or(0) + 1;
                let backoff = (300.0 * 2f64.powi((count - 1).min(16) as i32)).min(21_600.0);
                state.delays.insert(
                    current_str.clone(),
                    FailedEntry {
                        n: count,
                        next: now_epoch_f64() + backoff,
                    },
                );
                warn!(dir = %current_str, error = %err, retry = count, "[import] dir scan stalled/failed");
                queue.push_back(current_str);
                save_walk(&queue, &state.delays);
            }
        }
    }

    if !budget_hit {
        queue.clear();
    }
    save_walk(&queue, &state.delays);

    if budget_hit {
        ImportExit::More
    } else if ctx.stats.done() > 0 || ctx.stats.failed_count() > 0 {
        ImportExit::Ok
    } else {
        ImportExit::Idle
    }
}

// --- Filesystem & metadata parsing helpers ---

pub fn sha256_file(path: &Path) -> io::Result<String> {
    let mut f = File::open(path)?;
    let mut hasher = Sha256::new();
    let mut buf = vec![0u8; HASH_CHUNK];
    loop {
        let n = f.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    Ok(hex::encode(hasher.finalize()))
}

pub fn safe_join_under(root: &Path, rel: &str) -> Option<PathBuf> {
    let trimmed = rel.trim_start_matches('/');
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
    let base = fs::canonicalize(root).unwrap_or_else(|_| root.to_path_buf());
    Some(base.join(clean))
}

fn move_into_gallery(src: &Path, dst: &Path, content_hash: &str) -> io::Result<()> {
    if let Some(parent) = dst.parent() {
        fs::create_dir_all(parent)?;
    }
    match fs::rename(src, dst) {
        Ok(()) => return Ok(()),
        Err(err) if err.raw_os_error() == Some(18) => {} // EXDEV cross-device link
        Err(err) => return Err(err),
    }
    let part = PathBuf::from(format!("{}.part", dst.display()));
    fs::copy(src, &part)?;
    let src_len = fs::metadata(src)?.len();
    let part_len = fs::metadata(&part)?.len();
    if part_len != src_len || sha256_file(&part)? != content_hash {
        let _ = fs::remove_file(&part);
        return Err(io::Error::other(format!("copy verification failed: {}", dst.display())));
    }
    fs::rename(&part, dst)?;
    fs::remove_file(src)?;
    Ok(())
}

fn move_back(src: &Path, dst: &Path) -> io::Result<bool> {
    if !dst.exists() || src.exists() {
        return Ok(false);
    }
    if let Some(parent) = src.parent() {
        fs::create_dir_all(parent)?;
    }
    fs::rename(dst, src)?;
    Ok(true)
}

pub fn sidecar_date(path: &Path) -> Option<String> {
    let stem = path.with_extension("");
    let candidates = [
        PathBuf::from(format!("{}.json", path.display())),
        PathBuf::from(format!("{}.json", stem.display())),
    ];
    for c in candidates {
        let Ok(raw) = fs::read_to_string(&c) else {
            continue;
        };
        let Ok(val) = serde_json::from_str::<Value>(&raw) else {
            continue;
        };
        for key in ["photoTakenTime", "creationTime"] {
            let ts = val
                .get(key)
                .and_then(|o| o.get("timestamp"))
                .and_then(|t| t.as_i64().or_else(|| t.as_str().and_then(|s| s.parse::<i64>().ok())));
            if let Some(epoch) = ts {
                if let Some(dt) = Utc.timestamp_opt(epoch, 0).single() {
                    return Some(dt.format("%Y-%m-%dT%H:%M:%S").to_string());
                }
            }
        }
    }
    None
}

pub fn filename_date(name: &str) -> Option<String> {
    static RE: OnceLock<Regex> = OnceLock::new();
    let re = RE.get_or_init(|| {
        Regex::new(r"(20[0-9]{2})[-_]?([01][0-9])[-_]?([0-3][0-9])[-_ ]?([0-2][0-9])[-.:]?([0-5][0-9])[-.:]?([0-5][0-9])?").unwrap()
    });
    let cap = re.captures(name)?;
    let s = cap.get(6).map(|m| m.as_str()).unwrap_or("00");
    Some(format!("{}-{}-{}T{}:{}:{s}", &cap[1], &cap[2], &cap[3], &cap[4], &cap[5]))
}

pub fn parse_csv_date(raw: &str) -> Option<String> {
    let val = raw.trim();
    if val.is_empty() {
        return None;
    }

    // Apple iCloud export: "Tuesday December 15,2020 5:24 PM GMT"
    static ICLOUD_RE: OnceLock<Regex> = OnceLock::new();
    let icloud_re = ICLOUD_RE.get_or_init(|| {
        Regex::new(r"(?i)^(?:[A-Za-z]+\s+)?([A-Za-z]+)\s+(\d{1,2}),\s*(\d{4})\s+(\d{1,2}):(\d{2})(?::(\d{2}))?\s*([AP]M)\s*(?:GMT|UTC)?$").unwrap()
    });
    if let Some(cap) = icloud_re.captures(val) {
        let month_short: String = cap[1].chars().take(3).collect();
        let sec = cap.get(6).map(|m| m.as_str()).unwrap_or("00");
        let ampm = cap[7].to_ascii_uppercase();
        let composed = format!("{month_short} {} {} {}:{}:{sec} {ampm}", &cap[2], &cap[3], &cap[4], &cap[5]);
        if let Ok(naive) = NaiveDateTime::parse_from_str(&composed, "%b %d %Y %I:%M:%S %p") {
            return Some(Utc.from_utc_datetime(&naive).to_rfc3339());
        }
        return None;
    }

    if val.bytes().all(|b| b.is_ascii_digit()) {
        if let Ok(epoch) = val.parse::<i64>() {
            if let Some(dt) = Utc.timestamp_opt(epoch, 0).single() {
                return Some(dt.to_rfc3339());
            }
        }
        return None;
    }

    static TZ_RE: OnceLock<Regex> = OnceLock::new();
    let tz_re = TZ_RE.get_or_init(|| Regex::new(r"(?i)\s*(UTC|GMT|Z)$").unwrap());
    let norm = tz_re.replace(val, "+00:00").into_owned();

    for cand in [norm.as_str(), &norm.replace('/', "-")] {
        if let Ok(dt) = DateTime::parse_from_rfc3339(cand) {
            return Some(dt.to_rfc3339());
        }
        if let Ok(naive) = NaiveDateTime::parse_from_str(cand, "%Y-%m-%dT%H:%M:%S") {
            return Some(Utc.from_utc_datetime(&naive).to_rfc3339());
        }
    }

    for fmt in [
        "%Y:%m:%d %H:%M:%S",
        "%Y-%m-%d %H:%M:%S",
        "%m/%d/%Y %H:%M:%S",
        "%B %d, %Y, %H:%M:%S",
        "%b %d, %Y, %H:%M:%S",
    ] {
        if let Ok(naive) = NaiveDateTime::parse_from_str(val, fmt) {
            return Some(Utc.from_utc_datetime(&naive).to_rfc3339());
        }
    }
    if let Ok(date) = NaiveDate::parse_from_str(val, "%Y-%m-%d") {
        if let Some(naive) = date.and_hms_opt(0, 0, 0) {
            return Some(Utc.from_utc_datetime(&naive).to_rfc3339());
        }
    }
    None
}

pub fn load_csv_metadata(root: &Path) -> HashMap<String, CsvMediaMeta> {
    let mut csv_paths = Vec::new();
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        let Ok(iter) = fs::read_dir(&dir) else { continue };
        for entry in iter.flatten() {
            let name = entry.file_name().to_string_lossy().into_owned();
            if name.starts_with('.') {
                continue;
            }
            let p = entry.path();
            if p.is_dir() {
                stack.push(p);
            } else if name.to_ascii_lowercase().ends_with(".csv") {
                csv_paths.push(p);
            }
        }
    }
    load_csv_files(&csv_paths)
}

pub fn load_csv_files(paths: &[PathBuf]) -> HashMap<String, CsvMediaMeta> {
    static NON_ALNUM: OnceLock<Regex> = OnceLock::new();
    let re = NON_ALNUM.get_or_init(|| Regex::new(r"[^a-z0-9]+").unwrap());
    let norm = |s: &str| re.replace_all(&s.to_ascii_lowercase(), " ").trim().to_string();

    let mut rows = HashMap::new();
    for path in paths {
        let Ok(raw_bytes) = fs::read(path) else { continue };
        let stripped = raw_bytes.strip_prefix(&[0xEF, 0xBB, 0xBF]).unwrap_or(&raw_bytes);
        let mut rdr = csv::ReaderBuilder::new().flexible(true).from_reader(stripped);
        let Ok(headers) = rdr.headers().cloned() else { continue };
        let fields: Vec<(usize, String)> = headers
            .iter()
            .enumerate()
            .filter(|(_, h)| !h.is_empty())
            .map(|(i, h)| (i, norm(h)))
            .collect();

        let pick = |pred: &dyn Fn(&str) -> bool| -> Option<usize> {
            fields.iter().find(|(_, k)| pred(k)).map(|(i, _)| *i)
        };

        let name_i = pick(&|k| {
            [
                "filename",
                "file name",
                "original filename",
                "original name",
                "media name",
                "imgname",
                "img name",
                "image name",
            ]
            .iter()
            .any(|w| k.contains(w))
        });
        let date_i = pick(&|k| {
            matches!(
                k,
                "date taken" | "photo taken" | "capture date" | "creation date" | "created date" | "date"
            )
        })
        .or_else(|| {
            pick(&|k| ["captured", "taken", "created", "creation"].iter().any(|w| k.contains(w)))
        })
        .or_else(|| pick(&|k| matches!(k, "time" | "capture time")));
        let time_i = pick(&|k| matches!(k, "time" | "capture time"));
        let fav_i = pick(&|k| ["favorite", "is favorite", "favourite"].iter().any(|w| k.contains(w)));
        let kw_i = pick(&|k| ["keywords", "keyword", "tags", "tag"].iter().any(|w| k.contains(w)));
        let ppl_i = pick(&|k| ["people", "person", "faces", "face names"].iter().any(|w| k.contains(w)));

        let (Some(ni), Some(di)) = (name_i, date_i) else { continue };
        for rec in rdr.records().flatten() {
            let raw_name = rec.get(ni).unwrap_or("").trim();
            let base_name = Path::new(raw_name)
                .file_name()
                .and_then(|s| s.to_str())
                .unwrap_or("")
                .to_string();
            let date_part = rec.get(di).unwrap_or("").trim();
            let time_part = match time_i {
                Some(ti) if ti != di => rec.get(ti).unwrap_or("").trim(),
                _ => "",
            };
            let combined = format!("{date_part} {time_part}").trim().to_string();
            let Some(parsed_date) = parse_csv_date(&combined) else { continue };
            if base_name.is_empty() {
                continue;
            }

            let fav_raw = fav_i.and_then(|i| rec.get(i)).unwrap_or("").trim().to_ascii_lowercase();
            let favorite = match fav_raw.as_str() {
                "yes" | "true" | "1" | "y" | "да" => Some(true),
                "no" | "false" | "0" | "n" | "нет" => Some(false),
                _ => None,
            };
            let keywords = kw_i
                .and_then(|i| rec.get(i))
                .map(|s| {
                    s.replace(';', ",")
                        .split(',')
                        .map(str::trim)
                        .filter(|x| !x.is_empty())
                        .map(ToString::to_string)
                        .collect::<Vec<_>>()
                })
                .filter(|v| !v.is_empty());
            let people = ppl_i
                .and_then(|i| rec.get(i))
                .map(|s| {
                    s.replace(';', ",")
                        .split(',')
                        .map(str::trim)
                        .filter(|x| !x.is_empty())
                        .map(|n| json!({"name": n}))
                        .collect::<Vec<_>>()
                })
                .filter(|v| !v.is_empty());

            rows.insert(
                base_name,
                CsvMediaMeta {
                    date: parsed_date,
                    favorite,
                    keywords,
                    people,
                },
            );
        }
    }
    rows
}

fn write_json_atomic<T: Serialize + ?Sized>(path: &Path, data: &T) -> io::Result<()> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let tmp = PathBuf::from(format!("{}.tmp", path.display()));
    let raw = serde_json::to_vec(data).map_err(io::Error::other)?;
    fs::write(&tmp, raw)?;
    fs::rename(&tmp, path)
}

fn file_name_str(path: &Path) -> String {
    path.file_name()
        .map(|s| s.to_string_lossy().into_owned())
        .unwrap_or_default()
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
    use tempfile::TempDir;

    #[test]
    fn parses_icloud_and_standard_csv_dates() {
        assert_eq!(
            parse_csv_date("Tuesday December 15,2020 5:24 PM GMT").as_deref(),
            Some("2020-12-15T17:24:00+00:00")
        );
        assert_eq!(
            parse_csv_date("2024:08:11 09:30:12").as_deref(),
            Some("2024-08-11T09:30:12+00:00")
        );
        assert_eq!(
            parse_csv_date("2024-08-11").as_deref(),
            Some("2024-08-11T00:00:00+00:00")
        );
        assert_eq!(
            filename_date("IMG_20250401_183045.jpg").as_deref(),
            Some("2025-04-01T18:30:45")
        );
    }

    #[test]
    fn loads_apple_photo_details_csv() {
        let dir = TempDir::new().unwrap();
        let csv_path = dir.path().join("Photo Details.csv");
        fs::write(
            &csv_path,
            "\u{feff}imgName,originalCreationDate,isFavorite,keywords,people\nIMG_001.HEIC,\"Tuesday December 15,2020 5:24 PM GMT\",yes,\"travel;china\",\"Vitaly,Anna\"\n",
        )
        .unwrap();
        let meta = load_csv_metadata(dir.path());
        let entry = meta.get("IMG_001.HEIC").unwrap();
        assert_eq!(entry.date, "2020-12-15T17:24:00+00:00");
        assert_eq!(entry.favorite, Some(true));
        assert_eq!(entry.keywords.as_ref().unwrap(), &vec!["travel", "china"]);
        assert_eq!(entry.people.as_ref().unwrap().len(), 2);
    }
}
