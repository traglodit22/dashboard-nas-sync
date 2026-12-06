use std::fs;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use axum::extract::State;
use axum::routing::{get, post};
use axum::{Json, Router};
use dashmap::DashSet;
use serde_json::{json, Value};
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio::sync::Mutex;

use nas_sync_worker::cmd::gdrive::{run_gdrive_once, GdriveConfig, RunOutcome};
use nas_sync_worker::cmd::previews::{run_preview_batch, BatchOutcome, PreviewsConfig};
use nas_sync_worker::http_client::build_http_client;

#[tokio::test]
async fn previews_batch_reports_missing_files_and_handles_empty_queue() {
    let posted: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
    let posted_c = posted.clone();

    let app = Router::new()
        .route(
            "/api/sync/nas/previews",
            get(|State(st): State<Arc<Mutex<Vec<Value>>>>| async move {
                if !st.lock().await.is_empty() {
                    return Json(json!({"jobs": [], "remaining": 0}));
                }
                Json(json!({
                    "jobs": [
                        {
                            "fileId": "11111111-1111-4111-8111-111111111111",
                            "nasPath": "gallery/missing.jpg",
                            "mime": "image/jpeg",
                            "needPreview": true
                        },
                        {
                            "fileId": "22222222-2222-4222-8222-222222222222",
                            "nasPath": "../../etc/passwd",
                            "mime": "image/jpeg",
                            "needPreview": true
                        }
                    ],
                    "remaining": 2
                }))
            })
            .post(|State(st): State<Arc<Mutex<Vec<Value>>>>, Json(body): Json<Value>| async move {
                st.lock().await.push(body);
                Json(json!({"ok": true, "saved": 0, "failed": 2, "skipped": 0}))
            }),
        )
        .with_state(posted_c);

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let files_dir = TempDir::new().unwrap();
    let client = build_http_client(Duration::from_secs(5), Some(Duration::from_secs(15))).unwrap();
    let cfg = PreviewsConfig {
        dashboard_url: format!("http://{addr}"),
        token: "tok".into(),
        files_root: files_dir.path().to_path_buf(),
        parallel: 2,
    };
    let logged = Arc::new(DashSet::new());

    assert_eq!(run_preview_batch(&client, &cfg, &logged).await, BatchOutcome::Processed);
    // Second call sees empty queue -> Idle.
    assert_eq!(run_preview_batch(&client, &cfg, &logged).await, BatchOutcome::Idle);

    let payloads = posted.lock().await;
    assert_eq!(payloads.len(), 1);
    let results = payloads[0]["results"].as_array().unwrap();
    assert_eq!(results.len(), 2);
    assert_eq!(results[0]["fileId"], "11111111-1111-4111-8111-111111111111");
    assert_eq!(results[0]["ok"], false);
    assert_eq!(results[0]["error"], "file not found on NAS");
    assert_eq!(results[1]["ok"], false);
}

#[tokio::test]
async fn gdrive_reports_storage_unavailable_when_share_unmounted() {
    let reports: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
    let reports_c = reports.clone();

    let app = Router::new()
        .route(
            "/api/sync/nas/gdrive",
            post(|State(st): State<Arc<Mutex<Vec<Value>>>>, Json(body): Json<Value>| async move {
                st.lock().await.push(body);
                Json(json!({"ok": true, "alerts": []}))
            }),
        )
        .with_state(reports_c);

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let base = TempDir::new().unwrap();
    let unmounted_nas = base.path().join("NAS");
    fs::create_dir_all(unmounted_nas.join("Галерея")).unwrap();
    let rclone_conf = base.path().join("rclone.conf");
    fs::write(&rclone_conf, "[gdrive1]\ntype = drive\n").unwrap();

    let client = build_http_client(Duration::from_secs(5), Some(Duration::from_secs(15))).unwrap();
    let cfg = GdriveConfig {
        dashboard_url: format!("http://{addr}"),
        token: "tok".into(),
        files_root: unmounted_nas,
        rclone_config: rclone_conf,
        plan_json: r#"[{"dir": "Галерея", "remote": "gdrive1"}]"#.into(),
        max_transfer_gb: 700,
        max_delete: 2000,
        bwlimit: String::new(),
        versions_days: 90,
        window_end: None,
        mount_check_enabled: true,
        mount_base: base.path().to_path_buf(),
        state_file: base.path().join("gdrive-state.json"),
    };

    let outcome = run_gdrive_once(&client, &cfg).await;
    assert_eq!(outcome, RunOutcome::Unavailable);

    let saved = reports.lock().await;
    assert_eq!(saved.len(), 1);
    let rep = &saved[0];
    assert_eq!(rep["mode"], "sync");
    assert_eq!(rep["status"], "storage_unavailable");
    assert!(rep["error"].as_str().unwrap().contains("не смонтирован"));
    assert!(rep["runId"].as_str().unwrap().len() >= 32);
    assert!(rep["startedAt"].as_str().unwrap().ends_with('Z'));
    assert!(rep["finishedAt"].as_str().unwrap().ends_with('Z'));
    assert!(rep["dirs"].is_array());
    assert!(rep["accounts"].is_array());
}

#[tokio::test]
async fn gdrive_reports_error_on_missing_rclone_sections() {
    let reports: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
    let reports_c = reports.clone();

    let app = Router::new()
        .route(
            "/api/sync/nas/gdrive",
            post(|State(st): State<Arc<Mutex<Vec<Value>>>>, Json(body): Json<Value>| async move {
                st.lock().await.push(body);
                Json(json!({"ok": true, "alerts": []}))
            }),
        )
        .with_state(reports_c);

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let dir = TempDir::new().unwrap();
    let rclone_conf = dir.path().join("rclone.conf");
    fs::write(&rclone_conf, "[gdrive1]\ntype = drive\n").unwrap();

    let client = build_http_client(Duration::from_secs(5), Some(Duration::from_secs(15))).unwrap();
    let cfg = GdriveConfig {
        dashboard_url: format!("http://{addr}"),
        token: "tok".into(),
        files_root: dir.path().to_path_buf(),
        rclone_config: rclone_conf,
        plan_json: r#"[{"dir": "Видео", "remote": "gdrive2"}]"#.into(),
        max_transfer_gb: 700,
        max_delete: 2000,
        bwlimit: String::new(),
        versions_days: 90,
        window_end: None,
        mount_check_enabled: false,
        mount_base: PathBuf::from("/nonexistent"),
        state_file: dir.path().join("gdrive-state.json"),
    };

    let outcome = run_gdrive_once(&client, &cfg).await;
    assert_eq!(outcome, RunOutcome::Unavailable);

    let saved = reports.lock().await;
    assert_eq!(saved.len(), 1);
    assert_eq!(saved[0]["status"], "error");
    assert!(saved[0]["error"].as_str().unwrap().contains("gdrive2"));
}
