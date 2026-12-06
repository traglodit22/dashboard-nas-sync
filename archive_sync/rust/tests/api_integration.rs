use std::fs;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use arc_swap::ArcSwap;
use hmac::{Hmac, Mac};
use md5::{Digest, Md5};
use reqwest::header::{AUTHORIZATION, ORIGIN, RANGE};
use reqwest::{Client, StatusCode};
use serde_json::Value;
use sha2::Sha256;
use tempfile::TempDir;
use tokio::net::TcpListener;

use nas_sync_worker::auth::TokenSource;
use nas_sync_worker::cmd::api::{
    build_router, load_tls_config, serve_tls_loop, ApiConfig, ApiState,
};
use nas_sync_worker::http_client::install_crypto_provider;

fn test_client() -> Client {
    install_crypto_provider();
    Client::new()
}

type HmacSha256 = Hmac<Sha256>;

fn sign_lan_url(token: &str, rel_path: &str, exp: u64) -> String {
    let mut mac = HmacSha256::new_from_slice(token.as_bytes()).unwrap();
    mac.update(format!("{rel_path}|{exp}").as_bytes());
    hex::encode(mac.finalize().into_bytes())
}

struct TestServer {
    base_url: String,
    token: String,
    files_dir: TempDir,
    data_dir: TempDir,
    _token_dir: TempDir,
}

async fn spawn_test_server(mount_check_enabled: bool, mount_base: PathBuf) -> TestServer {
    let files_dir = TempDir::new().unwrap();
    let data_dir = TempDir::new().unwrap();
    let token_dir = TempDir::new().unwrap();
    let token = "test-nas-files-token-12345".to_string();
    let token_file = token_dir.path().join("token");
    fs::write(&token_file, format!("{token}\n")).unwrap();

    let cfg = ApiConfig {
        listen_addr: SocketAddr::from(([127, 0, 0, 1], 0)),
        tls_addr: None,
        tls_cert_dir: token_dir.path().join("no-tls"),
        tls_reload_interval: Duration::from_secs(60),
        files_enabled: true,
        files_root: files_dir.path().to_path_buf(),
        data_dir: data_dir.path().to_path_buf(),
        mount_check_enabled,
        mount_base,
        tokens: TokenSource::from_files(vec![token_file]),
        cors_origins: ApiConfig::default_cors_origins(None),
    };

    let state = Arc::new(ApiState::new(&cfg));
    let app = build_router(state);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });

    TestServer {
        base_url: format!("http://{addr}"),
        token,
        files_dir,
        data_dir,
        _token_dir: token_dir,
    }
}

#[tokio::test]
async fn ping_and_cors_preflight() {
    let srv = spawn_test_server(false, PathBuf::from("/nonexistent")).await;
    let client = test_client();

    // Allowed origin receives CORS headers without auth.
    let resp = client
        .get(format!("{}/api/ping", srv.base_url))
        .header(ORIGIN, "https://plansolo.ru")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(
        resp.headers().get("access-control-allow-origin").unwrap(),
        "https://plansolo.ru"
    );
    assert_eq!(resp.json::<Value>().await.unwrap()["ok"], true);

    // Unknown origin does NOT receive CORS allow header.
    let resp = client
        .get(format!("{}/api/ping", srv.base_url))
        .header(ORIGIN, "https://evil.example")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert!(resp.headers().get("access-control-allow-origin").is_none());

    // OPTIONS preflight returns 204.
    let resp = client
        .request(
            reqwest::Method::OPTIONS,
            format!("{}/files/video.mp4", srv.base_url),
        )
        .header(ORIGIN, "https://plansolo.ru")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::NO_CONTENT);
    assert_eq!(
        resp.headers().get("access-control-allow-methods").unwrap(),
        "GET, HEAD, OPTIONS"
    );
    assert_eq!(
        resp.headers().get("access-control-allow-headers").unwrap(),
        "Range"
    );
}

#[tokio::test]
async fn file_crud_range_md5_mime_and_signed_url() {
    let srv = spawn_test_server(false, PathBuf::from("/nonexistent")).await;
    let client = test_client();
    let bearer = format!("Bearer {}", srv.token);

    // Unauthorized blocked.
    let resp = client
        .get(format!("{}/files/hello.mp4", srv.base_url))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);

    // PUT with valid X-Content-MD5.
    let payload = b"0123456789abcdef-video-bytes".to_vec();
    let expected_md5 = hex::encode(Md5::digest(&payload));
    let rel = "Галерея/2026/clip 1.mp4";
    let encoded_rel = "Галерея/2026/clip%201.mp4";

    let resp = client
        .put(format!("{}/files/{encoded_rel}", srv.base_url))
        .header(AUTHORIZATION, &bearer)
        .header("X-Content-MD5", &expected_md5)
        .body(payload.clone())
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::CREATED);
    let body: Value = resp.json().await.unwrap();
    assert_eq!(body["ok"], true);
    assert_eq!(body["size"], payload.len() as u64);
    assert_eq!(body["md5"], expected_md5);

    // PUT with wrong X-Content-MD5 -> 422, original file untouched.
    let resp = client
        .put(format!("{}/files/{encoded_rel}", srv.base_url))
        .header(AUTHORIZATION, &bearer)
        .header("X-Content-MD5", "00000000000000000000000000000000")
        .body(b"corrupted".to_vec())
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::UNPROCESSABLE_ENTITY);

    // exists + stat (with md5=1) + list.
    let resp = client
        .get(format!("{}/api/files/exists", srv.base_url))
        .query(&[("path", rel)])
        .header(AUTHORIZATION, &bearer)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.json::<Value>().await.unwrap()["exists"], true);

    let resp = client
        .get(format!("{}/api/files/stat", srv.base_url))
        .query(&[("path", rel), ("md5", "1")])
        .header(AUTHORIZATION, &bearer)
        .send()
        .await
        .unwrap();
    let stat: Value = resp.json().await.unwrap();
    assert_eq!(stat["size"], payload.len() as u64);
    assert_eq!(stat["md5"], expected_md5);

    let resp = client
        .get(format!("{}/api/files/list", srv.base_url))
        .query(&[("path", "Галерея/2026"), ("limit", "5")])
        .header(AUTHORIZATION, &bearer)
        .send()
        .await
        .unwrap();
    let list: Value = resp.json().await.unwrap();
    assert_eq!(list["entries"][0]["name"], "clip 1.mp4");
    assert_eq!(list["entries"][0]["dir"], false);

    // Range GET via signed LAN URL (no Bearer header!) + MIME + nosniff.
    let exp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs()
        + 3600;
    let sig = sign_lan_url(&srv.token, rel, exp);
    let resp = client
        .get(format!("{}/files/{encoded_rel}?exp={exp}&sig={sig}", srv.base_url))
        .header(RANGE, "bytes=2-7")
        .header(ORIGIN, "https://plansolo.ru")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(resp.headers().get("content-type").unwrap(), "video/mp4");
    assert_eq!(resp.headers().get("x-content-type-options").unwrap(), "nosniff");
    assert_eq!(
        resp.headers().get("content-range").unwrap(),
        &format!("bytes 2-7/{}", payload.len())
    );
    assert_eq!(resp.bytes().await.unwrap().as_ref(), &payload[2..=7]);

    // Unsafe inline SVG must force attachment download.
    client
        .put(format!("{}/files/test.svg", srv.base_url))
        .header(AUTHORIZATION, &bearer)
        .body(b"<svg/>".to_vec())
        .send()
        .await
        .unwrap();
    let resp = client
        .get(format!("{}/files/test.svg", srv.base_url))
        .header(AUTHORIZATION, &bearer)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(resp.headers().get("content-type").unwrap(), "application/octet-stream");
    assert_eq!(resp.headers().get("content-disposition").unwrap(), "attachment");

    // Path traversal rejected.
    let resp = client
        .get(format!("{}/api/files/exists", srv.base_url))
        .query(&[("path", "../../etc/passwd")])
        .header(AUTHORIZATION, &bearer)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);

    // DELETE removes file.
    let resp = client
        .delete(format!("{}/files/{encoded_rel}", srv.base_url))
        .header(AUTHORIZATION, &bearer)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert!(!srv.files_dir.path().join(rel).exists());
}

#[tokio::test]
async fn mount_guard_blocks_when_share_unmounted() {
    let base = TempDir::new().unwrap();
    let unmounted_root = base.path().join("NAS");
    fs::create_dir_all(&unmounted_root).unwrap();

    let token_dir = TempDir::new().unwrap();
    let token = "tok-mount".to_string();
    let token_file = token_dir.path().join("token");
    fs::write(&token_file, &token).unwrap();

    let cfg = ApiConfig {
        listen_addr: SocketAddr::from(([127, 0, 0, 1], 0)),
        tls_addr: None,
        tls_cert_dir: token_dir.path().join("no-tls"),
        tls_reload_interval: Duration::from_secs(60),
        files_enabled: true,
        files_root: unmounted_root,
        data_dir: token_dir.path().to_path_buf(),
        mount_check_enabled: true,
        mount_base: base.path().to_path_buf(),
        tokens: TokenSource::from_files(vec![token_file]),
        cors_origins: ApiConfig::default_cors_origins(None),
    };

    let app = build_router(Arc::new(ApiState::new(&cfg)));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let resp = test_client()
        .put(format!("http://{addr}/files/a.txt"))
        .header(AUTHORIZATION, format!("Bearer {token}"))
        .body(b"hello".to_vec())
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(resp.json::<Value>().await.unwrap()["error"], "storage not mounted");
}

#[tokio::test]
async fn status_and_control_endpoints() {
    let srv = spawn_test_server(false, PathBuf::from("/nonexistent")).await;
    let client = test_client();
    let bearer = format!("Bearer {}", srv.token);

    // Idle default when no state files exist.
    let resp = client
        .get(format!("{}/api/status", srv.base_url))
        .header(AUTHORIZATION, &bearer)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.json::<Value>().await.unwrap()["status"], "idle");

    // Multi-worker state files.
    fs::write(
        srv.data_dir.path().join("state-gallery.json"),
        r#"{"status":"running","synced":42}"#,
    )
    .unwrap();
    let resp = client
        .get(format!("{}/api/status", srv.base_url))
        .header(AUTHORIZATION, &bearer)
        .send()
        .await
        .unwrap();
    let body: Value = resp.json().await.unwrap();
    assert_eq!(body["workers"]["gallery"]["synced"], 42);

    // POST /api/pause writes control file.
    let resp = client
        .post(format!("{}/api/pause", srv.base_url))
        .header(AUTHORIZATION, &bearer)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::ACCEPTED);
    assert_eq!(
        fs::read_to_string(srv.data_dir.path().join("control")).unwrap(),
        "pause"
    );
}

#[tokio::test]
async fn tls_listener_serves_and_hot_reloads_certificate() {
    let cert_dir = TempDir::new().unwrap();
    let files_dir = TempDir::new().unwrap();
    let data_dir = TempDir::new().unwrap();
    let token_file = data_dir.path().join("tok");
    fs::write(&token_file, "tls-tok").unwrap();

    let cert1 = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let cert_path = cert_dir.path().join("fullchain.pem");
    let key_path = cert_dir.path().join("privkey.pem");
    fs::write(&cert_path, cert1.cert.pem()).unwrap();
    fs::write(&key_path, cert1.key_pair.serialize_pem()).unwrap();

    let cfg = ApiConfig {
        listen_addr: SocketAddr::from(([127, 0, 0, 1], 0)),
        tls_addr: None,
        tls_cert_dir: cert_dir.path().to_path_buf(),
        tls_reload_interval: Duration::from_secs(60),
        files_enabled: true,
        files_root: files_dir.path().to_path_buf(),
        data_dir: data_dir.path().to_path_buf(),
        mount_check_enabled: false,
        mount_base: PathBuf::from("/nonexistent"),
        tokens: TokenSource::from_files(vec![token_file]),
        cors_origins: ApiConfig::default_cors_origins(None),
    };

    let app = build_router(Arc::new(ApiState::new(&cfg)));
    let tls_cfg1 = load_tls_config(&cert_path, &key_path).unwrap();
    let holder = Arc::new(ArcSwap::from_pointee(tls_cfg1));

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let h_clone = holder.clone();
    tokio::spawn(async move {
        serve_tls_loop(listener, h_clone, app).await;
    });

    let client = Client::builder()
        .danger_accept_invalid_certs(true)
        .build()
        .unwrap();
    let r1 = client
        .get(format!("https://{addr}/api/ping"))
        .send()
        .await
        .unwrap();
    assert_eq!(r1.status(), StatusCode::OK);

    // Hot-swap to a brand-new certificate without restarting the listener.
    let cert2 = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    fs::write(&cert_path, cert2.cert.pem()).unwrap();
    fs::write(&key_path, cert2.key_pair.serialize_pem()).unwrap();
    let tls_cfg2 = load_tls_config(&cert_path, &key_path).unwrap();
    holder.store(Arc::new(tls_cfg2));

    let r2 = client
        .get(format!("https://{addr}/api/ping"))
        .send()
        .await
        .unwrap();
    assert_eq!(r2.status(), StatusCode::OK);
}
