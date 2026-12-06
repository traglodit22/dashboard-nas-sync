use std::collections::{HashMap, HashSet};
use std::fs::{self, File};
use std::io::BufReader;
use std::net::SocketAddr;
use std::os::unix::fs::MetadataExt;
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use anyhow::{Context, Result};
use arc_swap::ArcSwap;
use axum::body::Body;
use axum::extract::{Path as AxumPath, Query, State};
use axum::http::header::{
    ACCEPT_RANGES, ACCESS_CONTROL_ALLOW_HEADERS, ACCESS_CONTROL_ALLOW_METHODS,
    ACCESS_CONTROL_ALLOW_ORIGIN, ACCESS_CONTROL_EXPOSE_HEADERS, ACCESS_CONTROL_MAX_AGE,
    AUTHORIZATION, CONTENT_DISPOSITION, CONTENT_LENGTH, CONTENT_RANGE, CONTENT_TYPE, ORIGIN,
    RANGE, VARY,
};
use axum::http::{HeaderMap, HeaderValue, Method, Request, StatusCode};
use axum::response::Response;
use axum::routing::{any, get, post};
use axum::Router;
use dashmap::DashMap;
use futures_util::StreamExt;
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto::Builder as AutoBuilder;
use hyper_util::service::TowerToHyperService;
use md5::{Digest, Md5};
use percent_encoding::percent_decode_str;
use rand::Rng;
use rustls::ServerConfig;
use serde::Deserialize;
use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::Mutex;
use tokio_rustls::TlsAcceptor;
use tokio_util::io::ReaderStream;
use tracing::{error, info, warn};

use crate::auth::TokenSource;
use crate::mount::MountGuard;

const CHUNK_SIZE: usize = 256 * 1024;

const DEFAULT_CORS_ORIGINS: &[&str] = &[
    "https://plansolo.ru",
    "https://www.plansolo.ru",
    "http://localhost:3000",
    "http://127.0.0.1:3000",
];

const UNSAFE_INLINE_EXTS: &[&str] = &[
    "svg", "svgz", "html", "htm", "xhtml", "xml", "js", "mjs",
];

#[derive(Debug, Clone)]
pub struct ApiConfig {
    pub listen_addr: SocketAddr,
    pub tls_addr: Option<SocketAddr>,
    pub tls_cert_dir: PathBuf,
    pub tls_reload_interval: Duration,
    pub files_enabled: bool,
    pub files_root: PathBuf,
    pub data_dir: PathBuf,
    pub mount_check_enabled: bool,
    pub mount_base: PathBuf,
    pub tokens: TokenSource,
    pub cors_origins: HashSet<String>,
}

impl ApiConfig {
    pub fn default_cors_origins(env_override: Option<&str>) -> HashSet<String> {
        let raw = env_override.unwrap_or("").trim();
        if !raw.is_empty() {
            raw.split(',')
                .map(|s| s.trim().trim_end_matches('/').to_string())
                .filter(|s| !s.is_empty())
                .collect()
        } else {
            DEFAULT_CORS_ORIGINS
                .iter()
                .map(|s| (*s).to_string())
                .collect()
        }
    }
}

pub struct ApiState {
    pub files_enabled: bool,
    pub files_root: PathBuf,
    pub data_dir: PathBuf,
    pub mount_guard: MountGuard,
    pub tokens: TokenSource,
    pub cors_origins: HashSet<String>,
    pub path_locks: DashMap<PathBuf, Arc<Mutex<()>>>,
}

impl ApiState {
    pub fn new(cfg: &ApiConfig) -> Self {
        let canonical_root = fs::canonicalize(&cfg.files_root).unwrap_or_else(|_| cfg.files_root.clone());
        Self {
            files_enabled: cfg.files_enabled,
            files_root: canonical_root,
            data_dir: cfg.data_dir.clone(),
            mount_guard: MountGuard::new(
                cfg.mount_check_enabled,
                cfg.mount_base.clone(),
                Duration::from_secs(5),
            ),
            tokens: cfg.tokens.clone(),
            cors_origins: cfg.cors_origins.clone(),
            path_locks: DashMap::new(),
        }
    }

    fn cors_origin_for(&self, headers: &HeaderMap) -> Option<String> {
        let origin = headers
            .get(ORIGIN)
            .and_then(|v| v.to_str().ok())
            .map(|s| s.trim().trim_end_matches('/'))
            .filter(|s| !s.is_empty())?;
        if self.cors_origins.contains(origin) {
            Some(origin.to_string())
        } else {
            None
        }
    }

    fn attach_cors(&self, req_headers: &HeaderMap, resp: &mut Response) {
        if let Some(origin) = self.cors_origin_for(req_headers) {
            if let Ok(val) = HeaderValue::from_str(&origin) {
                resp.headers_mut().insert(ACCESS_CONTROL_ALLOW_ORIGIN, val);
                resp.headers_mut()
                    .insert(VARY, HeaderValue::from_static("Origin"));
                resp.headers_mut().insert(
                    ACCESS_CONTROL_EXPOSE_HEADERS,
                    HeaderValue::from_static("Content-Length, Content-Range, Accept-Ranges"),
                );
            }
        }
    }

    fn json_response(&self, req_headers: &HeaderMap, status: StatusCode, payload: Value) -> Response {
        let body = serde_json::to_vec(&payload).unwrap_or_else(|_| b"{}".to_vec());
        let len = body.len();
        let mut resp = Response::builder()
            .status(status)
            .header(CONTENT_TYPE, "application/json")
            .header(CONTENT_LENGTH, len)
            .body(Body::from(body))
            .unwrap();
        self.attach_cors(req_headers, &mut resp);
        resp
    }

    fn guard_bearer(&self, req_headers: &HeaderMap) -> Result<(), Response> {
        let auth = req_headers.get(AUTHORIZATION).and_then(|v| v.to_str().ok());
        if self.tokens.verify_bearer(auth) {
            Ok(())
        } else {
            Err(self.json_response(req_headers, StatusCode::UNAUTHORIZED, json!({"error": "unauthorized"})))
        }
    }

    fn guard_files(&self, req_headers: &HeaderMap) -> Result<(), Response> {
        if !self.files_enabled {
            return Err(self.json_response(
                req_headers,
                StatusCode::FORBIDDEN,
                json!({"error": "files API disabled"}),
            ));
        }
        if self.mount_guard.state(&self.files_root).is_not_mounted() {
            return Err(self.json_response(
                req_headers,
                StatusCode::SERVICE_UNAVAILABLE,
                json!({"error": "storage not mounted"}),
            ));
        }
        Ok(())
    }

    /// Resolves a relative path under `files_root`, blocking traversal and symlink escapes.
    pub fn resolve_file_path(&self, raw_path: &str) -> Option<PathBuf> {
        let decoded = percent_decode_str(raw_path).decode_utf8().ok()?;
        let trimmed = decoded.trim_start_matches('/');
        if trimmed.is_empty() || trimmed.contains('\0') {
            return None;
        }

        // Normalize lexical components first.
        let mut rel = PathBuf::new();
        for comp in Path::new(trimmed).components() {
            match comp {
                Component::Normal(p) => rel.push(p),
                Component::CurDir => {}
                Component::ParentDir => {
                    if !rel.pop() {
                        return None;
                    }
                }
                Component::RootDir | Component::Prefix(_) => return None,
            }
        }
        if rel.as_os_str().is_empty() {
            return None;
        }

        let root = fs::canonicalize(&self.files_root).unwrap_or_else(|_| self.files_root.clone());
        let candidate = root.join(&rel);

        // Canonicalize the deepest existing ancestor to prevent symlink escape.
        let mut existing = candidate.clone();
        let mut tail = Vec::new();
        while !existing.exists() {
            let name = existing.file_name()?.to_os_string();
            tail.push(name);
            if !existing.pop() {
                return None;
            }
        }
        let mut resolved = fs::canonicalize(&existing).ok()?;
        for part in tail.into_iter().rev() {
            resolved.push(part);
        }

        if resolved == root || !resolved.starts_with(&root) {
            return None;
        }
        Some(resolved)
    }

    async fn lock_for_path(&self, path: &Path) -> Arc<Mutex<()>> {
        self.path_locks
            .entry(path.to_path_buf())
            .or_insert_with(|| Arc::new(Mutex::new(())))
            .clone()
    }
}

pub fn build_router(state: Arc<ApiState>) -> Router {
    Router::new()
        .route("/api/ping", get(handle_ping).options(handle_options))
        .route("/api/status", get(handle_status).options(handle_options))
        .route("/api/start", post(handle_control_start))
        .route("/api/pause", post(handle_control_pause))
        .route("/api/stop", post(handle_control_stop))
        .route("/api/resume", post(handle_control_resume))
        .route("/api/files/exists", get(handle_files_exists).options(handle_options))
        .route("/api/files/stat", get(handle_files_stat).options(handle_options))
        .route("/api/files/list", get(handle_files_list).options(handle_options))
        .route(
            "/files/{*rel}",
            get(handle_files_get)
                .head(handle_files_head)
                .put(handle_files_put)
                .delete(handle_files_delete)
                .options(handle_options),
        )
        .fallback(any(handle_fallback))
        .with_state(state)
}

pub async fn run_server(cfg: ApiConfig) -> Result<()> {
    let state = Arc::new(ApiState::new(&cfg));
    let app = build_router(state);

    let http_listener = TcpListener::bind(cfg.listen_addr)
        .await
        .with_context(|| format!("failed to bind HTTP {}", cfg.listen_addr))?;
    info!(addr = %cfg.listen_addr, "HTTP file API listening");

    if let Some(tls_addr) = cfg.tls_addr {
        let cert_path = cfg.tls_cert_dir.join("fullchain.pem");
        let key_path = cfg.tls_cert_dir.join("privkey.pem");
        if cert_path.is_file() && key_path.is_file() {
            match load_tls_config(&cert_path, &key_path) {
                Ok(initial_tls) => {
                    let tls_holder = Arc::new(ArcSwap::from_pointee(initial_tls));
                    spawn_tls_reloader(
                        cert_path.clone(),
                        key_path.clone(),
                        tls_holder.clone(),
                        cfg.tls_reload_interval,
                    );
                    let tls_listener = TcpListener::bind(tls_addr)
                        .await
                        .with_context(|| format!("failed to bind TLS {tls_addr}"))?;
                    info!(addr = %tls_addr, cert_dir = %cfg.tls_cert_dir.display(), "TLS file API listening (hot-reload enabled)");
                    let tls_app = app.clone();
                    tokio::spawn(async move {
                        serve_tls_loop(tls_listener, tls_holder, tls_app).await;
                    });
                }
                Err(err) => {
                    warn!(error = %err, cert_dir = %cfg.tls_cert_dir.display(), "TLS disabled: failed to load cert/key");
                }
            }
        } else {
            info!(cert = %cert_path.display(), "TLS disabled: certificate not found");
        }
    }

    axum::serve(http_listener, app)
        .await
        .context("HTTP server exited with error")
}

pub fn load_tls_config(cert_path: &Path, key_path: &Path) -> Result<ServerConfig> {
    // Use ring provider intentionally (no PQ ClientHello/key-share, matching deploy/node-tls-curves.cjs).
    #[allow(deprecated)]
    let _ = rustls::crypto::ring::default_provider().install_default();
    let cert_file = File::open(cert_path)
        .with_context(|| format!("failed to open TLS cert {}", cert_path.display()))?;
    let mut cert_reader = BufReader::new(cert_file);
    let certs: Vec<_> = rustls_pemfile::certs(&mut cert_reader)
        .collect::<std::result::Result<Vec<_>, _>>()
        .context("failed to parse TLS cert chain")?;
    if certs.is_empty() {
        anyhow::bail!("no certificates found in {}", cert_path.display());
    }

    let key_file = File::open(key_path)
        .with_context(|| format!("failed to open TLS key {}", key_path.display()))?;
    let mut key_reader = BufReader::new(key_file);
    let key = rustls_pemfile::private_key(&mut key_reader)
        .context("failed to parse TLS private key")?
        .context("no private key found")?;

    let mut config = ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(certs, key)
        .context("invalid TLS cert/key pair")?;
    config.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
    Ok(config)
}

fn spawn_tls_reloader(
    cert_path: PathBuf,
    key_path: PathBuf,
    holder: Arc<ArcSwap<ServerConfig>>,
    interval: Duration,
) {
    let initial_mtime = file_mtime(&cert_path);
    tokio::spawn(async move {
        let mut last_mtime = initial_mtime;
        let mut ticker = tokio::time::interval(interval);
        ticker.tick().await; // skip immediate first tick
        loop {
            ticker.tick().await;
            let cur_mtime = file_mtime(&cert_path);
            if cur_mtime.is_some() && cur_mtime != last_mtime {
                match load_tls_config(&cert_path, &key_path) {
                    Ok(new_cfg) => {
                        holder.store(Arc::new(new_cfg));
                        last_mtime = cur_mtime;
                        info!(cert = %cert_path.display(), "TLS certificate hot-reloaded without downtime");
                    }
                    Err(err) => {
                        warn!(error = %err, "TLS hot-reload failed; keeping previous certificate");
                    }
                }
            }
        }
    });
}

fn file_mtime(path: &Path) -> Option<SystemTime> {
    fs::metadata(path).ok()?.modified().ok()
}

pub async fn serve_tls_loop(
    listener: TcpListener,
    tls_holder: Arc<ArcSwap<ServerConfig>>,
    app: Router,
) {
    loop {
        let (stream, peer) = match listener.accept().await {
            Ok(conn) => conn,
            Err(err) => {
                warn!(error = %err, "TLS accept error");
                tokio::time::sleep(Duration::from_millis(50)).await;
                continue;
            }
        };
        let tls_cfg = tls_holder.load_full();
        let acceptor = TlsAcceptor::from(tls_cfg);
        let svc = app.clone();
        tokio::spawn(async move {
            let tls_stream = match tokio::time::timeout(Duration::from_secs(15), acceptor.accept(stream)).await {
                Ok(Ok(s)) => s,
                Ok(Err(err)) => {
                    warn!(%peer, error = %err, "TLS handshake failed");
                    return;
                }
                Err(_) => {
                    warn!(%peer, "TLS handshake timed out");
                    return;
                }
            };
            let io = TokioIo::new(tls_stream);
            let hyper_svc = TowerToHyperService::new(svc);
            if let Err(err) = AutoBuilder::new(TokioExecutor::new())
                .serve_connection(io, hyper_svc)
                .await
            {
                let msg = err.to_string();
                if !msg.contains("connection closed") && !msg.contains("broken pipe") {
                    warn!(%peer, error = %msg, "TLS HTTP connection error");
                }
            }
        });
    }
}

// --- Handlers ---

async fn handle_options(State(state): State<Arc<ApiState>>, headers: HeaderMap) -> Response {
    let mut resp = Response::builder()
        .status(StatusCode::NO_CONTENT)
        .header(ACCESS_CONTROL_ALLOW_METHODS, "GET, HEAD, OPTIONS")
        .header(ACCESS_CONTROL_ALLOW_HEADERS, "Range")
        .header(ACCESS_CONTROL_MAX_AGE, "86400")
        .header(CONTENT_LENGTH, 0)
        .body(Body::empty())
        .unwrap();
    state.attach_cors(&headers, &mut resp);
    resp
}

async fn handle_fallback(
    State(state): State<Arc<ApiState>>,
    method: Method,
    headers: HeaderMap,
) -> Response {
    if method == Method::OPTIONS {
        return handle_options(State(state), headers).await;
    }
    if let Err(resp) = state.guard_bearer(&headers) {
        return resp;
    }
    state.json_response(&headers, StatusCode::NOT_FOUND, json!({"error": "not found"}))
}

async fn handle_ping(State(state): State<Arc<ApiState>>, headers: HeaderMap) -> Response {
    state.json_response(&headers, StatusCode::OK, json!({"ok": true}))
}

async fn handle_status(State(state): State<Arc<ApiState>>, headers: HeaderMap) -> Response {
    if let Err(resp) = state.guard_bearer(&headers) {
        return resp;
    }
    let payload = read_worker_states(&state.data_dir);
    state.json_response(&headers, StatusCode::OK, payload)
}

async fn handle_control_start(State(state): State<Arc<ApiState>>, headers: HeaderMap) -> Response {
    handle_control(state, headers, "start").await
}
async fn handle_control_pause(State(state): State<Arc<ApiState>>, headers: HeaderMap) -> Response {
    handle_control(state, headers, "pause").await
}
async fn handle_control_stop(State(state): State<Arc<ApiState>>, headers: HeaderMap) -> Response {
    handle_control(state, headers, "stop").await
}
async fn handle_control_resume(State(state): State<Arc<ApiState>>, headers: HeaderMap) -> Response {
    handle_control(state, headers, "resume").await
}

async fn handle_control(state: Arc<ApiState>, headers: HeaderMap, command: &str) -> Response {
    if let Err(resp) = state.guard_bearer(&headers) {
        return resp;
    }
    if let Err(err) = write_control(&state.data_dir, command) {
        error!(error = %err, "failed to write control command");
        return state.json_response(
            &headers,
            StatusCode::INTERNAL_SERVER_ERROR,
            json!({"error": format!("control write failed: {err}")}),
        );
    }
    state.json_response(
        &headers,
        StatusCode::ACCEPTED,
        json!({"ok": true, "command": command}),
    )
}

#[derive(Deserialize)]
struct PathQuery {
    #[serde(default)]
    path: String,
    #[serde(default)]
    md5: Option<String>,
    #[serde(default)]
    limit: Option<String>,
}

async fn handle_files_exists(
    State(state): State<Arc<ApiState>>,
    headers: HeaderMap,
    Query(q): Query<PathQuery>,
) -> Response {
    if let Err(resp) = state.guard_bearer(&headers) {
        return resp;
    }
    if let Err(resp) = state.guard_files(&headers) {
        return resp;
    }
    let Some(target) = state.resolve_file_path(&q.path) else {
        return state.json_response(&headers, StatusCode::BAD_REQUEST, json!({"error": "bad path"}));
    };
    state.json_response(&headers, StatusCode::OK, json!({"exists": target.exists()}))
}

async fn handle_files_stat(
    State(state): State<Arc<ApiState>>,
    headers: HeaderMap,
    Query(q): Query<PathQuery>,
) -> Response {
    if let Err(resp) = state.guard_bearer(&headers) {
        return resp;
    }
    if let Err(resp) = state.guard_files(&headers) {
        return resp;
    }
    let Some(target) = state.resolve_file_path(&q.path) else {
        return state.json_response(&headers, StatusCode::BAD_REQUEST, json!({"error": "bad path"}));
    };
    let meta = match tokio::fs::metadata(&target).await {
        Ok(m) if m.is_file() => m,
        _ => return state.json_response(&headers, StatusCode::NOT_FOUND, json!({"error": "not found"})),
    };
    let size = meta.len();
    let mtime = meta.mtime();
    let mut obj = serde_json::Map::new();
    obj.insert("size".into(), json!(size));
    obj.insert("mtime".into(), json!(mtime));
    if q.md5.as_deref() == Some("1") {
        match md5_of_file(&target).await {
            Ok(hash) => {
                obj.insert("md5".into(), json!(hash));
            }
            Err(err) => {
                return state.json_response(
                    &headers,
                    StatusCode::INTERNAL_SERVER_ERROR,
                    json!({"error": format!("md5 failed: {err}")}),
                );
            }
        }
    }
    state.json_response(&headers, StatusCode::OK, Value::Object(obj))
}

async fn handle_files_list(
    State(state): State<Arc<ApiState>>,
    headers: HeaderMap,
    Query(q): Query<PathQuery>,
) -> Response {
    if let Err(resp) = state.guard_bearer(&headers) {
        return resp;
    }
    if let Err(resp) = state.guard_files(&headers) {
        return resp;
    }
    let Some(target) = state.resolve_file_path(&q.path) else {
        return state.json_response(&headers, StatusCode::BAD_REQUEST, json!({"error": "bad path"}));
    };
    match tokio::fs::metadata(&target).await {
        Ok(m) if m.is_dir() => {}
        _ => return state.json_response(&headers, StatusCode::NOT_FOUND, json!({"error": "not found"})),
    }

    let limit: usize = q
        .limit
        .as_deref()
        .and_then(|s| s.parse::<usize>().ok())
        .unwrap_or(0);

    let list_result = tokio::task::spawn_blocking(move || -> Result<Vec<Value>> {
        let mut entries = Vec::new();
        for item in fs::read_dir(&target)? {
            let Ok(entry) = item else { continue };
            let name = entry.file_name().to_string_lossy().into_owned();
            let full = entry.path();
            let Ok(lmeta) = fs::symlink_metadata(&full) else {
                continue;
            };
            let is_dir = fs::metadata(&full).map(|m| m.is_dir()).unwrap_or(false);
            entries.push((
                lmeta.mtime(),
                json!({
                    "name": name,
                    "dir": is_dir,
                    "size": lmeta.len(),
                    "mtime": lmeta.mtime(),
                }),
            ));
        }
        entries.sort_by_key(|a| std::cmp::Reverse(a.0));
        let mut values: Vec<Value> = entries.into_iter().map(|(_, v)| v).collect();
        if limit > 0 && values.len() > limit {
            values.truncate(limit);
        }
        Ok(values)
    })
    .await;

    match list_result {
        Ok(Ok(entries)) => state.json_response(&headers, StatusCode::OK, json!({"entries": entries})),
        Ok(Err(err)) => state.json_response(
            &headers,
            StatusCode::INTERNAL_SERVER_ERROR,
            json!({"error": format!("list failed: {err}")}),
        ),
        Err(err) => state.json_response(
            &headers,
            StatusCode::INTERNAL_SERVER_ERROR,
            json!({"error": format!("list task failed: {err}")}),
        ),
    }
}

async fn handle_files_get(
    State(state): State<Arc<ApiState>>,
    AxumPath(rel): AxumPath<String>,
    Query(qs): Query<HashMap<String, String>>,
    headers: HeaderMap,
) -> Response {
    serve_file(state, rel, qs, headers, false).await
}

async fn handle_files_head(
    State(state): State<Arc<ApiState>>,
    AxumPath(rel): AxumPath<String>,
    Query(qs): Query<HashMap<String, String>>,
    headers: HeaderMap,
) -> Response {
    serve_file(state, rel, qs, headers, true).await
}

async fn serve_file(
    state: Arc<ApiState>,
    raw_rel: String,
    qs: HashMap<String, String>,
    headers: HeaderMap,
    head_only: bool,
) -> Response {
    // Allow either Bearer token or valid read-only HMAC signed URL (?exp=...&sig=...).
    let auth_ok = if state
        .tokens
        .verify_bearer(headers.get(AUTHORIZATION).and_then(|v| v.to_str().ok()))
    {
        true
    } else if let (Some(exp), Some(sig)) = (qs.get("exp"), qs.get("sig")) {
        let decoded = percent_decode_str(&raw_rel).decode_utf8_lossy();
        state.tokens.verify_signed_url(&decoded, exp, sig)
    } else {
        false
    };

    if !auth_ok {
        return state.json_response(
            &headers,
            StatusCode::UNAUTHORIZED,
            json!({"error": "unauthorized"}),
        );
    }

    if let Err(resp) = state.guard_files(&headers) {
        return resp;
    }

    let Some(target) = state.resolve_file_path(&raw_rel) else {
        return state.json_response(&headers, StatusCode::BAD_REQUEST, json!({"error": "bad path"}));
    };
    let meta = match tokio::fs::metadata(&target).await {
        Ok(m) if m.is_file() => m,
        _ => return state.json_response(&headers, StatusCode::NOT_FOUND, json!({"error": "not found"})),
    };
    let size = meta.len();
    let range_header = headers.get(RANGE).and_then(|v| v.to_str().ok());
    let (start, end, status) = match parse_range(range_header, size) {
        Some((s, e)) => (s, e, StatusCode::PARTIAL_CONTENT),
        None => (0, size.saturating_sub(1), StatusCode::OK),
    };
    let length = if size > 0 { end - start + 1 } else { 0 };
    let (ctype, force_attachment) = content_type_for(&target);

    let body = if head_only || length == 0 {
        Body::empty()
    } else {
        let mut file = match tokio::fs::File::open(&target).await {
            Ok(f) => f,
            Err(_) => {
                return state.json_response(
                    &headers,
                    StatusCode::NOT_FOUND,
                    json!({"error": "not found"}),
                )
            }
        };
        if start > 0 {
            if let Err(err) = file.seek(std::io::SeekFrom::Start(start)).await {
                return state.json_response(
                    &headers,
                    StatusCode::INTERNAL_SERVER_ERROR,
                    json!({"error": format!("seek failed: {err}")}),
                );
            }
        }
        let limited = file.take(length);
        let stream = ReaderStream::with_capacity(limited, CHUNK_SIZE);
        Body::from_stream(stream)
    };

    let mut builder = Response::builder()
        .status(status)
        .header(CONTENT_TYPE, ctype)
        .header("X-Content-Type-Options", "nosniff")
        .header(ACCEPT_RANGES, "bytes")
        .header(CONTENT_LENGTH, length);

    if force_attachment {
        builder = builder.header(CONTENT_DISPOSITION, "attachment");
    }
    if status == StatusCode::PARTIAL_CONTENT {
        builder = builder.header(CONTENT_RANGE, format!("bytes {start}-{end}/{size}"));
    }

    let mut resp = builder.body(body).unwrap();
    state.attach_cors(&headers, &mut resp);
    resp
}

async fn handle_files_put(
    State(state): State<Arc<ApiState>>,
    AxumPath(raw_rel): AxumPath<String>,
    req: Request<Body>,
) -> Response {
    let headers = req.headers().clone();
    if let Err(resp) = state.guard_bearer(&headers) {
        return resp;
    }
    if let Err(resp) = state.guard_files(&headers) {
        return resp;
    }
    let Some(target) = state.resolve_file_path(&raw_rel) else {
        return state.json_response(&headers, StatusCode::BAD_REQUEST, json!({"error": "bad path"}));
    };

    let expected_len: u64 = match headers
        .get(CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.trim().parse::<u64>().ok())
    {
        Some(len) => len,
        None => {
            return state.json_response(
                &headers,
                StatusCode::LENGTH_REQUIRED,
                json!({"error": "Content-Length required"}),
            );
        }
    };

    let expected_md5 = headers
        .get("x-content-md5")
        .and_then(|v| v.to_str().ok())
        .map(|s| s.trim().to_ascii_lowercase())
        .filter(|s| !s.is_empty());

    let Some(parent) = target.parent() else {
        return state.json_response(&headers, StatusCode::BAD_REQUEST, json!({"error": "bad path"}));
    };
    if let Err(err) = tokio::fs::create_dir_all(parent).await {
        return state.json_response(
            &headers,
            StatusCode::INTERNAL_SERVER_ERROR,
            json!({"error": format!("upload failed: {err}")}),
        );
    }

    let file_name = target
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_else(|| "file".to_string());
    let nonce: u64 = rand::thread_rng().gen();
    let tmp_path = parent.join(format!(".{file_name}.{nonce:016x}.part"));

    let upload_outcome: std::result::Result<(u64, String), (StatusCode, String)> = async {
        let mut out = tokio::fs::File::create(&tmp_path)
            .await
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;

        let mut hasher = Md5::new();
        let mut written: u64 = 0;
        let mut body_stream = req.into_body().into_data_stream();

        while let Some(chunk_res) = body_stream.next().await {
            let chunk = chunk_res.map_err(|e| {
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    format!("client disconnected mid-upload: {e}"),
                )
            })?;
            written += chunk.len() as u64;
            if written > expected_len {
                return Err((
                    StatusCode::BAD_REQUEST,
                    "body exceeded Content-Length".to_string(),
                ));
            }
            out.write_all(&chunk)
                .await
                .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
            hasher.update(&chunk);
        }

        if written != expected_len {
            return Err((
                StatusCode::INTERNAL_SERVER_ERROR,
                "client disconnected mid-upload".to_string(),
            ));
        }

        out.flush()
            .await
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        out.sync_all()
            .await
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        drop(out);

        let actual_md5 = hex::encode(hasher.finalize());
        if let Some(want) = expected_md5 {
            if actual_md5 != want {
                return Err((
                    StatusCode::UNPROCESSABLE_ENTITY,
                    "checksum mismatch".to_string(),
                ));
            }
        }

        let lock = state.lock_for_path(&target).await;
        let _guard = lock.lock().await;
        tokio::fs::rename(&tmp_path, &target)
            .await
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;

        Ok((written, actual_md5))
    }
    .await;

    match upload_outcome {
        Ok((size, md5)) => state.json_response(
            &headers,
            StatusCode::CREATED,
            json!({"ok": true, "size": size, "md5": md5}),
        ),
        Err((status, msg)) => {
            let _ = tokio::fs::remove_file(&tmp_path).await;
            state.json_response(
                &headers,
                status,
                json!({"error": format!("upload failed: {msg}")}),
            )
        }
    }
}

async fn handle_files_delete(
    State(state): State<Arc<ApiState>>,
    AxumPath(raw_rel): AxumPath<String>,
    headers: HeaderMap,
) -> Response {
    if let Err(resp) = state.guard_bearer(&headers) {
        return resp;
    }
    if let Err(resp) = state.guard_files(&headers) {
        return resp;
    }
    let Some(target) = state.resolve_file_path(&raw_rel) else {
        return state.json_response(&headers, StatusCode::BAD_REQUEST, json!({"error": "bad path"}));
    };
    let meta = match tokio::fs::symlink_metadata(&target).await {
        Ok(m) => m,
        Err(_) => {
            return state.json_response(&headers, StatusCode::NOT_FOUND, json!({"error": "not found"}))
        }
    };
    if meta.is_dir() {
        return state.json_response(
            &headers,
            StatusCode::BAD_REQUEST,
            json!({"error": "is a directory"}),
        );
    }
    if let Err(err) = tokio::fs::remove_file(&target).await {
        return state.json_response(
            &headers,
            StatusCode::INTERNAL_SERVER_ERROR,
            json!({"error": format!("delete failed: {err}")}),
        );
    }
    state.json_response(&headers, StatusCode::OK, json!({"ok": true}))
}

// --- Helpers ---

pub fn parse_range(header: Option<&str>, size: u64) -> Option<(u64, u64)> {
    if size == 0 {
        return None;
    }
    let header = header?;
    let spec = header.strip_prefix("bytes=")?.split(',').next()?.trim();
    let (start_s, end_s) = spec.split_once('-')?;
    if start_s.is_empty() {
        let suffix: u64 = end_s.parse().ok()?;
        if suffix == 0 {
            return None;
        }
        return Some((size.saturating_sub(suffix), size - 1));
    }
    let start: u64 = start_s.parse().ok()?;
    let end: u64 = if end_s.is_empty() {
        size - 1
    } else {
        end_s.parse().ok()?
    };
    if start > end || start >= size {
        return None;
    }
    Some((start, end.min(size - 1)))
}

pub fn content_type_for(path: &Path) -> (&'static str, bool) {
    let ext = path
        .extension()
        .and_then(|e| e.to_str())
        .map(|s| s.to_ascii_lowercase());
    let Some(ext) = ext else {
        return ("application/octet-stream", false);
    };
    if UNSAFE_INLINE_EXTS.contains(&ext.as_str()) {
        return ("application/octet-stream", true);
    }
    let mime = match ext.as_str() {
        "mp4" => "video/mp4",
        "m4v" => "video/x-m4v",
        "mov" => "video/quicktime",
        "webm" => "video/webm",
        "mkv" => "video/x-matroska",
        "avi" => "video/x-msvideo",
        "3gp" => "video/3gpp",
        "mp3" => "audio/mpeg",
        "m4a" | "m4b" => "audio/mp4",
        "aac" => "audio/aac",
        "ogg" => "audio/ogg",
        "wav" => "audio/wav",
        "flac" => "audio/flac",
        "jpg" | "jpeg" => "image/jpeg",
        "png" => "image/png",
        "webp" => "image/webp",
        "gif" => "image/gif",
        "heic" => "image/heic",
        "heif" => "image/heif",
        "avif" => "image/avif",
        "pdf" => "application/pdf",
        _ => "application/octet-stream",
    };
    (mime, false)
}

fn read_worker_states(data_dir: &Path) -> Value {
    let mut entries: Vec<(String, PathBuf)> = fs::read_dir(data_dir)
        .ok()
        .into_iter()
        .flatten()
        .flatten()
        .filter_map(|e| {
            let name = e.file_name().to_string_lossy().into_owned();
            if name.starts_with("state") && name.ends_with(".json") {
                Some((name, e.path()))
            } else {
                None
            }
        })
        .collect();
    entries.sort_by(|a, b| a.0.cmp(&b.0));

    let mut states = serde_json::Map::new();
    for (name, path) in entries {
        let stem = name
            .strip_prefix("state")
            .unwrap_or(&name)
            .strip_suffix(".json")
            .unwrap_or(&name)
            .trim_start_matches('-');
        let key = if stem.is_empty() { "default" } else { stem };
        if let Ok(raw) = fs::read_to_string(&path) {
            if let Ok(val) = serde_json::from_str::<Value>(&raw) {
                states.insert(key.to_string(), val);
            }
        }
    }

    if states.is_empty() {
        return json!({"status": "idle", "synced": 0, "error": null});
    }
    if let Some(default_val) = states.remove("default") {
        return default_val;
    }
    json!({"workers": Value::Object(states)})
}

fn write_control(data_dir: &Path, command: &str) -> Result<()> {
    fs::create_dir_all(data_dir)?;
    fs::write(data_dir.join("control"), command)?;
    Ok(())
}

pub async fn md5_of_file(path: &Path) -> Result<String> {
    let mut file = tokio::fs::File::open(path).await?;
    let mut hasher = Md5::new();
    let mut buf = vec![0u8; CHUNK_SIZE];
    loop {
        let n = file.read(&mut buf).await?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    Ok(hex::encode(hasher.finalize()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_ranges_correctly() {
        assert_eq!(parse_range(Some("bytes=0-9"), 100), Some((0, 9)));
        assert_eq!(parse_range(Some("bytes=50-"), 100), Some((50, 99)));
        assert_eq!(parse_range(Some("bytes=-10"), 100), Some((90, 99)));
        assert_eq!(parse_range(Some("bytes=0-500"), 100), Some((0, 99)));
        assert_eq!(parse_range(Some("bytes=100-120"), 100), None);
        assert_eq!(parse_range(Some("bytes=50-10"), 100), None);
        assert_eq!(parse_range(Some("bytes=-0"), 100), None);
        assert_eq!(parse_range(None, 100), None);
        assert_eq!(parse_range(Some("bytes=0-0"), 0), None);
    }

    #[test]
    fn content_types_match_v0_13_9() {
        assert_eq!(content_type_for(Path::new("a.MP4")), ("video/mp4", false));
        assert_eq!(content_type_for(Path::new("a.mov")), ("video/quicktime", false));
        assert_eq!(content_type_for(Path::new("a.heic")), ("image/heic", false));
        assert_eq!(content_type_for(Path::new("x.svg")), ("application/octet-stream", true));
        assert_eq!(content_type_for(Path::new("x.html")), ("application/octet-stream", true));
        assert_eq!(content_type_for(Path::new("x.bin")), ("application/octet-stream", false));
    }
}
