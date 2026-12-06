use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use serde::Deserialize;

/// Mirrors Home Assistant add-on `/data/options.json` (`archive_sync/config.yaml`).
#[derive(Debug, Clone, Deserialize)]
pub struct AddonOptions {
    #[serde(default)]
    pub service_url: String,
    #[serde(default = "default_token_file")]
    pub token_file: PathBuf,
    #[serde(default = "default_worker_id")]
    pub worker_id: String,
    #[serde(default = "default_batch_size")]
    pub batch_size: usize,
    #[serde(default = "default_retry_delay")]
    pub retry_delay_seconds: u64,

    #[serde(default = "default_true")]
    pub backup_enabled: bool,
    #[serde(default = "default_backup_root")]
    pub backup_destination_root: PathBuf,
    #[serde(default = "default_backup_project")]
    pub backup_project_name: String,
    #[serde(default = "default_empty_json_array")]
    pub backup_projects_json: String,

    #[serde(default = "default_true")]
    pub mount_check_enabled: bool,

    #[serde(default)]
    pub files_enabled: bool,
    #[serde(default = "default_files_root")]
    pub files_root: PathBuf,
    #[serde(default)]
    pub files_token_file: Option<PathBuf>,
    #[serde(default = "default_tls_port")]
    pub tls_port: u16,
    #[serde(default = "default_tls_cert_dir")]
    pub tls_cert_dir: PathBuf,

    #[serde(default)]
    pub previews_enabled: bool,
    #[serde(default)]
    pub previews_parallel: Option<usize>,

    #[serde(default)]
    pub gdrive_enabled: Option<bool>,
    #[serde(default)]
    pub gdrive_rclone_config: Option<PathBuf>,
    #[serde(default)]
    pub gdrive_plan_json: Option<String>,
    #[serde(default)]
    pub gdrive_window_start_utc: Option<u32>,
    #[serde(default)]
    pub gdrive_window_hours: Option<u32>,
    #[serde(default)]
    pub gdrive_max_transfer_gb: Option<u64>,
    #[serde(default)]
    pub gdrive_max_delete: Option<u64>,
    #[serde(default)]
    pub gdrive_bwlimit: Option<String>,
    #[serde(default)]
    pub gdrive_versions_days: Option<i64>,

    #[serde(default)]
    pub import_enabled: bool,
    #[serde(default)]
    pub import_root: Option<PathBuf>,
    #[serde(default)]
    pub import_parallel: Option<usize>,
    #[serde(default)]
    pub import_skip_videos: bool,
    #[serde(default)]
    pub import_storage_probe_timeout_seconds: Option<u64>,
    #[serde(default)]
    pub import_storage_fail_limit: Option<usize>,
    #[serde(default)]
    pub import_dir_scan_timeout_seconds: Option<u64>,

    #[serde(default)]
    pub tunnel_enabled: bool,
    #[serde(default)]
    pub tunnel_host: Option<String>,
    #[serde(default)]
    pub tunnel_port: Option<u16>,
    #[serde(default)]
    pub tunnel_user: Option<String>,
    #[serde(default)]
    pub tunnel_remote_bind: Option<String>,
    #[serde(default)]
    pub tunnel_private_key: Option<String>,
    #[serde(default)]
    pub tunnel_key_file: Option<PathBuf>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct BackupProjectEntry {
    pub slug: String,
    pub service_url: String,
    pub token_file: PathBuf,
    pub worker_id: String,
}

impl AddonOptions {
    pub fn load(path: &Path) -> Result<Self> {
        let raw = fs::read_to_string(path)
            .with_context(|| format!("failed to read options file {}", path.display()))?;
        let opts: Self = serde_json::from_str(&raw)
            .with_context(|| format!("failed to parse options JSON {}", path.display()))?;
        Ok(opts)
    }

    /// Parses `backup_projects_json`, skipping entries that fail slug/field validation
    /// (matching the legacy `services.d/archive-sync/run` behavior).
    pub fn valid_extra_backup_projects(&self) -> Vec<BackupProjectEntry> {
        let parsed: Vec<BackupProjectEntry> =
            match serde_json::from_str(&self.backup_projects_json) {
                Ok(v) => v,
                Err(_) => return Vec::new(),
            };
        parsed
            .into_iter()
            .filter(|p| {
                is_valid_slug(&p.slug)
                    && !p.service_url.trim().is_empty()
                    && !p.token_file.as_os_str().is_empty()
                    && !p.worker_id.trim().is_empty()
            })
            .collect()
    }

    pub fn effective_previews_parallel(&self) -> usize {
        self.previews_parallel.unwrap_or(4).clamp(1, 8)
    }

    pub fn effective_gdrive_enabled(&self) -> bool {
        self.gdrive_enabled.unwrap_or(false)
    }

    pub fn effective_gdrive_rclone_config(&self) -> PathBuf {
        self.gdrive_rclone_config
            .as_ref()
            .filter(|p| !p.as_os_str().is_empty())
            .cloned()
            .unwrap_or_else(|| PathBuf::from("/homeassistant/.rclone/rclone.conf"))
    }

    pub fn effective_gdrive_plan_json(&self) -> &str {
        self.gdrive_plan_json
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("[]")
    }

    pub fn effective_gdrive_window_start_utc(&self) -> u32 {
        self.gdrive_window_start_utc.unwrap_or(22).min(23)
    }

    pub fn effective_gdrive_window_hours(&self) -> u32 {
        self.gdrive_window_hours.unwrap_or(6).clamp(1, 24)
    }

    pub fn effective_gdrive_max_transfer_gb(&self) -> u64 {
        self.gdrive_max_transfer_gb.unwrap_or(700).max(1)
    }

    pub fn effective_gdrive_max_delete(&self) -> u64 {
        self.gdrive_max_delete.unwrap_or(2000)
    }

    pub fn effective_gdrive_bwlimit(&self) -> String {
        self.gdrive_bwlimit
            .as_deref()
            .map(str::trim)
            .unwrap_or("")
            .to_string()
    }

    pub fn effective_gdrive_versions_days(&self) -> i64 {
        self.gdrive_versions_days.unwrap_or(90).max(1)
    }

    pub fn effective_import_root(&self) -> PathBuf {
        self.import_root
            .as_ref()
            .filter(|p| !p.as_os_str().is_empty())
            .cloned()
            .unwrap_or_else(|| PathBuf::from("/share/NAS/apple-import"))
    }

    pub fn effective_import_parallel(&self) -> usize {
        self.import_parallel.unwrap_or(4).clamp(1, 8)
    }

    pub fn effective_import_probe_timeout(&self) -> u64 {
        self.import_storage_probe_timeout_seconds
            .unwrap_or(30)
            .clamp(5, 600)
    }

    pub fn effective_import_fail_limit(&self) -> usize {
        self.import_storage_fail_limit.unwrap_or(3).clamp(1, 100)
    }

    pub fn effective_import_dir_scan_timeout(&self) -> u64 {
        self.import_dir_scan_timeout_seconds
            .unwrap_or(180)
            .clamp(30, 3600)
    }
}

pub fn is_valid_slug(slug: &str) -> bool {
    let bytes = slug.as_bytes();
    if bytes.is_empty() || bytes.len() > 64 {
        return false;
    }
    let first = bytes[0];
    if !(first.is_ascii_lowercase() || first.is_ascii_digit()) {
        return false;
    }
    bytes
        .iter()
        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'_' || *b == b'-')
}

/// Reads a single-line secret token from disk, stripping trailing CR/LF and whitespace.
pub fn read_token_file(path: &Path) -> Option<String> {
    if path.as_os_str().is_empty() {
        return None;
    }
    let raw = fs::read_to_string(path).ok()?;
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        None
    } else {
        Some(trimmed.to_string())
    }
}

fn default_true() -> bool {
    true
}
fn default_token_file() -> PathBuf {
    PathBuf::from("/homeassistant/.archive-sync-token")
}
fn default_worker_id() -> String {
    "home-assistant-nas".to_string()
}
fn default_batch_size() -> usize {
    100
}
fn default_retry_delay() -> u64 {
    30
}
fn default_backup_root() -> PathBuf {
    PathBuf::from("/share/NAS/backups")
}
fn default_backup_project() -> String {
    "dashboard".to_string()
}
fn default_empty_json_array() -> String {
    "[]".to_string()
}
fn default_files_root() -> PathBuf {
    PathBuf::from("/share/NAS")
}
fn default_tls_port() -> u16 {
    8443
}
fn default_tls_cert_dir() -> PathBuf {
    PathBuf::from("/share/NAS/.tls/nas.plansolo.ru")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validates_project_slugs() {
        assert!(is_valid_slug("dashboard"));
        assert!(is_valid_slug("proj_1-alpha"));
        assert!(!is_valid_slug(""));
        assert!(!is_valid_slug("-bad"));
        assert!(!is_valid_slug("Upper"));
        assert!(!is_valid_slug("a/b"));
        assert!(!is_valid_slug(&"a".repeat(65)));
    }

    #[test]
    fn parses_options_with_defaults() {
        let opts: AddonOptions = serde_json::from_str(
            r#"{
                "service_url": "https://plansolo.ru",
                "files_enabled": true,
                "mount_check_enabled": false,
                "backup_projects_json": "[{\"slug\":\"site2\",\"service_url\":\"https://s2.ru\",\"token_file\":\"/tmp/t\",\"worker_id\":\"w2\"},{\"slug\":\"BAD\",\"service_url\":\"https://x\",\"token_file\":\"/tmp/x\",\"worker_id\":\"w\"}]"
            }"#,
        )
        .unwrap();
        assert_eq!(opts.service_url, "https://plansolo.ru");
        assert!(opts.files_enabled);
        assert!(!opts.mount_check_enabled);
        assert_eq!(opts.tls_port, 8443);
        let extra = opts.valid_extra_backup_projects();
        assert_eq!(extra.len(), 1);
        assert_eq!(extra[0].slug, "site2");
    }
}
