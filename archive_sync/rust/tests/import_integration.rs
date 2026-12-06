use std::fs::{self, File};
use std::io::Write;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use axum::extract::State;
use axum::routing::{get, post};
use axum::{Json, Router};
use serde_json::{json, Value};
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio::sync::Mutex;
use zip::write::SimpleFileOptions;

use nas_sync_worker::cmd::import::{run_import_once, ImportConfig, ImportExit};
use nas_sync_worker::http_client::build_http_client;

#[derive(Default)]
struct MockImportServer {
    actions: Mutex<Vec<Value>>,
    statuses: Mutex<Vec<String>>,
}

#[tokio::test]
async fn import_reserves_moves_commits_and_unpacks_zip_preserving_leftovers() {
    let state = Arc::new(MockImportServer::default());
    let app = Router::new()
        .route(
            "/api/sync/nas/import/register",
            post(|State(st): State<Arc<MockImportServer>>, Json(body): Json<Value>| async move {
                st.actions.lock().await.push(body.clone());
                let action = body["action"].as_str().unwrap_or("");
                match action {
                    "reserve" => {
                        let name = body["originalName"].as_str().unwrap_or("x.jpg");
                        if name == "dup.jpg" {
                            return Json(json!({"status": "duplicate"}));
                        }
                        Json(json!({
                            "status": "reserved",
                            "fileId": format!("id-{name}"),
                            "path": format!("gallery/2026/{name}")
                        }))
                    }
                    "commit" => Json(json!({"status": "committed"})),
                    _ => Json(json!({"status": "ok"})),
                }
            }),
        )
        .route(
            "/api/sync/nas/import/status",
            get(|State(st): State<Arc<MockImportServer>>| async move {
                st.statuses.lock().await.push("ok".into());
                Json(json!({"ok": true}))
            }),
        )
        .with_state(state.clone());

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let nas = TempDir::new().unwrap();
    let import_root = nas.path().join("apple-import");
    let data_dir = TempDir::new().unwrap();
    fs::create_dir_all(&import_root).unwrap();

    // 1. Loose photo + duplicate photo
    fs::write(import_root.join("IMG_20250401_183045.jpg"), b"jpeg-bytes-1").unwrap();
    fs::write(import_root.join("dup.jpg"), b"dup-bytes").unwrap();

    // 2. ZIP archive containing photo + Apple CSV + leftover .txt file
    let zip_path = import_root.join("export1.zip");
    {
        let f = File::create(&zip_path).unwrap();
        let mut zw = zip::ZipWriter::new(f);
        let opts = SimpleFileOptions::default();
        zw.start_file("Photos/from_zip.jpg", opts).unwrap();
        zw.write_all(b"zip-photo-bytes").unwrap();
        zw.start_file("Photo Details.csv", opts).unwrap();
        zw.write_all(b"imgName,originalCreationDate,isFavorite\nfrom_zip.jpg,\"Tuesday December 15,2020 5:24 PM GMT\",yes\n").unwrap();
        zw.start_file("notes/readme.txt", opts).unwrap();
        zw.write_all(b"keep me").unwrap();
        zw.finish().unwrap();
    }

    let client = build_http_client(Duration::from_secs(5), Some(Duration::from_secs(15))).unwrap();
    let cfg = ImportConfig {
        dashboard_url: format!("http://{addr}"),
        token: "tok".into(),
        import_root: import_root.clone(),
        files_root: nas.path().to_path_buf(),
        state_dir: data_dir.path().to_path_buf(),
        parallel: 2,
        skip_videos: false,
        mount_check_enabled: false,
        mount_base: PathBuf::from("/nonexistent"),
        probe_timeout_secs: 10,
        fail_limit: 3,
        dir_timeout_secs: 30,
        run_seconds: 60,
    };

    let exit = run_import_once(client, cfg).await;
    assert_eq!(exit, ImportExit::Ok);

    // Loose photo moved into gallery, duplicate deleted.
    assert!(nas.path().join("gallery/2026/IMG_20250401_183045.jpg").is_file());
    assert!(!import_root.join("IMG_20250401_183045.jpg").exists());
    assert!(!import_root.join("dup.jpg").exists());

    // Photo from ZIP moved into gallery, ZIP deleted, leftover preserved!
    assert!(nas.path().join("gallery/2026/from_zip.jpg").is_file());
    assert!(!zip_path.exists());
    assert!(import_root
        .join("export1 (не импортировано)/notes/readme.txt")
        .is_file());

    // Verify CSV metadata (date + favorite) was sent on reserve for from_zip.jpg.
    let actions = state.actions.lock().await;
    let zip_reserve = actions
        .iter()
        .find(|a| a["action"] == "reserve" && a["originalName"] == "from_zip.jpg")
        .unwrap();
    assert_eq!(zip_reserve["capturedAt"], "2020-12-15T17:24:00+00:00");
    assert_eq!(zip_reserve["photosMeta"]["favorite"], true);

    // Journal is completely empty after commits.
    assert_eq!(
        fs::read_dir(data_dir.path().join("import-journal"))
            .unwrap()
            .count(),
        0
    );
}
