use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::extract::State;
use axum::http::header::{CONTENT_LENGTH, CONTENT_RANGE, RANGE};
use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;
use axum::routing::{get, post};
use axum::{Json, Router};
use md5::{Digest, Md5};
use serde_json::{json, Value};
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio::sync::Mutex;

use nas_sync_worker::cmd::backup::{sync_project, BackupTarget};
use nas_sync_worker::http_client::build_http_client;
use nas_sync_worker::mount::MountGuard;

struct MockDashboard {
    payload: Vec<u8>,
    md5: String,
    download_calls: AtomicUsize,
    seen_range: Mutex<Option<String>>,
    receipts: Mutex<Vec<Value>>,
    base_url: Mutex<String>,
}

#[tokio::test]
async fn backup_resumes_part_file_verifies_md5_and_sends_receipt() {
    let payload: Vec<u8> = (0..128 * 1024).map(|i| (i % 251) as u8).collect();
    let md5 = hex::encode(Md5::digest(&payload));

    let state = Arc::new(MockDashboard {
        payload: payload.clone(),
        md5: md5.clone(),
        download_calls: AtomicUsize::new(0),
        seen_range: Mutex::new(None),
        receipts: Mutex::new(Vec::new()),
        base_url: Mutex::new(String::new()),
    });

    let app = Router::new()
        .route(
            "/api/sync/nas/backups/manifest",
            get(|State(st): State<Arc<MockDashboard>>| async move {
                let done = !st.receipts.lock().await.is_empty();
                let base = st.base_url.lock().await.clone();
                if done {
                    return Json(json!({"schemaVersion": 1, "runs": []}));
                }
                Json(json!({
                    "schemaVersion": 1,
                    "runs": [{
                        "runId": "run-2026-12-06",
                        "stamp": "20261206-0300",
                        "objects": [{
                            "role": "database",
                            "key": "backups/20261206/database.sql.gz",
                            "relativePath": "dashboard/20261206/database.sql.gz",
                            "sizeBytes": st.payload.len(),
                            "md5Hex": st.md5,
                            "gcsGeneration": "gen-42",
                            "downloadUrl": format!("{base}/download/db")
                        }]
                    }]
                }))
            }),
        )
        .route(
            "/download/db",
            get(|State(st): State<Arc<MockDashboard>>, headers: HeaderMap| async move {
                let call = st.download_calls.fetch_add(1, Ordering::SeqCst);
                if let Some(range) = headers.get(RANGE).and_then(|v| v.to_str().ok()) {
                    *st.seen_range.lock().await = Some(range.to_string());
                    let start: usize = range
                        .strip_prefix("bytes=")
                        .and_then(|s| s.strip_suffix('-'))
                        .unwrap()
                        .parse()
                        .unwrap();
                    let slice = st.payload[start..].to_vec();
                    let total = st.payload.len();
                    return Response::builder()
                        .status(StatusCode::PARTIAL_CONTENT)
                        .header(CONTENT_LENGTH, slice.len())
                        .header(
                            CONTENT_RANGE,
                            format!("bytes {start}-{}/{total}", total - 1),
                        )
                        .body(Body::from(slice))
                        .unwrap();
                }
                // First call returns full payload only if no .part existed.
                let _ = call;
                Response::builder()
                    .status(StatusCode::OK)
                    .header(CONTENT_LENGTH, st.payload.len())
                    .body(Body::from(st.payload.clone()))
                    .unwrap()
            }),
        )
        .route(
            "/api/sync/nas/backups/complete",
            post(|State(st): State<Arc<MockDashboard>>, Json(body): Json<Value>| async move {
                if let Some(arr) = body["receipts"].as_array() {
                    st.receipts.lock().await.extend(arr.clone());
                }
                Json(json!({"accepted": ["run-2026-12-06:database"]}))
            }),
        )
        .with_state(state.clone());

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    *state.base_url.lock().await = format!("http://{addr}");
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let backup_dir = TempDir::new().unwrap();
    let target_dest = backup_dir
        .path()
        .join("dashboard/20261206/database.sql.gz");
    fs::create_dir_all(target_dest.parent().unwrap()).unwrap();

    // Seed a partial `.archive-sync.part` (first 40 KiB) and a stale legacy `.archive-sync.tmp.999`.
    let partial_len = 40 * 1024;
    fs::write(
        format!("{}.archive-sync.part", target_dest.display()),
        &payload[..partial_len],
    )
    .unwrap();
    let legacy_tmp = format!("{}.archive-sync.tmp.999", target_dest.display());
    fs::write(&legacy_tmp, b"old-temp").unwrap();

    let api_client = build_http_client(Duration::from_secs(5), Some(Duration::from_secs(15))).unwrap();
    let dl_client = build_http_client(Duration::from_secs(5), None).unwrap();
    let guard = MountGuard::new(false, PathBuf::from("/nonexistent"), Duration::ZERO);
    let target = BackupTarget {
        service_url: format!("http://{addr}"),
        token: "sync-token".into(),
        agent_id: "test-agent".into(),
        project: "dashboard".into(),
        backup_root: backup_dir.path().to_path_buf(),
        batch_size: 10,
    };

    let stats = sync_project(&api_client, &dl_client, &guard, &target)
        .await
        .unwrap();
    assert_eq!(stats.downloaded, 1);
    assert_eq!(stats.failed, 0);

    // Resumed from exact partial offset!
    assert_eq!(
        state.seen_range.lock().await.as_deref(),
        Some("bytes=40960-")
    );
    // Final file verified and legacy temp cleaned up.
    assert_eq!(fs::read(&target_dest).unwrap(), payload);
    assert!(!PathBuf::from(&legacy_tmp).exists());
    assert!(!PathBuf::from(format!("{}.archive-sync.part", target_dest.display())).exists());

    // Exact receipt contract sent to Dashboard.
    let receipts = state.receipts.lock().await;
    assert_eq!(receipts.len(), 1);
    assert_eq!(receipts[0]["runId"], "run-2026-12-06");
    assert_eq!(receipts[0]["role"], "database");
    assert_eq!(receipts[0]["sizeBytes"], payload.len() as u64);
    assert_eq!(receipts[0]["md5Hex"], md5);
    assert_eq!(receipts[0]["gcsGeneration"], "gen-42");
}

#[tokio::test]
async fn backup_refuses_to_mkdir_on_unmounted_share() {
    let base = TempDir::new().unwrap();
    let unmounted_backup_root = base.path().join("NAS").join("backups");
    let api_client = build_http_client(Duration::from_secs(5), Some(Duration::from_secs(10))).unwrap();
    let dl_client = build_http_client(Duration::from_secs(5), None).unwrap();
    let guard = MountGuard::new(true, base.path().to_path_buf(), Duration::ZERO);

    let target = BackupTarget {
        service_url: "http://127.0.0.1:1".into(),
        token: "t".into(),
        agent_id: "a".into(),
        project: "dashboard".into(),
        backup_root: unmounted_backup_root.clone(),
        batch_size: 10,
    };

    let err = sync_project(&api_client, &dl_client, &guard, &target)
        .await
        .unwrap_err();
    assert!(err.to_string().contains("storage not mounted"));
    // Crucial invariant: directory was NEVER created on the unmounted mountpoint!
    assert!(!unmounted_backup_root.exists());
}
