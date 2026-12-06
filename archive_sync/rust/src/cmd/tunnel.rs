use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use anyhow::Result;
use tokio::process::Command;
use tracing::{info, warn};

use crate::config::AddonOptions;

const SSH_RESTART_DELAY: Duration = Duration::from_secs(15);

pub async fn run_tunnel_service(options_path: &Path, data_dir: PathBuf) -> Result<()> {
    let opts = AddonOptions::load(options_path)?;
    if !opts.tunnel_enabled {
        info!("[tunnel] disabled (tunnel_enabled != true)");
        std::future::pending::<()>().await;
    }

    let host = opts.tunnel_host.as_deref().unwrap_or("").trim().to_string();
    let port = opts.tunnel_port.unwrap_or(22);
    let user = opts
        .tunnel_user
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("nas-tunnel")
        .to_string();
    let remote_bind = opts
        .tunnel_remote_bind
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("127.0.0.1:18125")
        .to_string();

    if host.is_empty() {
        warn!("[tunnel] tunnel_host not set; sleeping indefinitely");
        std::future::pending::<()>().await;
    }

    fs::create_dir_all(&data_dir)?;
    let key_file = data_dir.join("tunnel_key");

    let key_loaded = prepare_key_file(
        opts.tunnel_key_file.as_deref(),
        opts.tunnel_private_key.as_deref(),
        &key_file,
    )
    .await;

    if !key_loaded {
        warn!("[tunnel] key missing or invalid; sleeping indefinitely");
        std::future::pending::<()>().await;
    }

    info!(
        remote_bind = %remote_bind,
        host = %host,
        port,
        user = %user,
        "[tunnel] starting reverse SSH tunnel -> 127.0.0.1:8099"
    );

    loop {
        let status = Command::new("ssh")
            .args([
                "-N",
                "-T",
                "-i",
                &key_file.to_string_lossy(),
                "-o",
                "IdentitiesOnly=yes",
                "-o",
                "BatchMode=yes",
                "-o",
                "PreferredAuthentications=publickey",
                "-o",
                "StrictHostKeyChecking=accept-new",
                "-o",
                "ServerAliveInterval=20",
                "-o",
                "ServerAliveCountMax=3",
                "-o",
                "ExitOnForwardFailure=yes",
                "-o",
                "ConnectTimeout=15",
                "-p",
                &port.to_string(),
                "-R",
                &format!("{remote_bind}:127.0.0.1:8099"),
                &format!("{user}@{host}"),
            ])
            .kill_on_drop(true)
            .status()
            .await;

        match status {
            Ok(s) => warn!(code = ?s.code(), "[tunnel] ssh exited; restarting in 15s"),
            Err(err) => warn!(error = %err, "[tunnel] failed to spawn ssh; retrying in 15s"),
        }
        tokio::time::sleep(SSH_RESTART_DELAY).await;
    }
}

async fn prepare_key_file(
    key_file_opt: Option<&Path>,
    private_key_opt: Option<&str>,
    dest: &Path,
) -> bool {
    if let Some(src) = key_file_opt.filter(|p| !p.as_os_str().is_empty()) {
        if let Ok(meta) = fs::metadata(src) {
            if meta.len() > 0 && fs::copy(src, dest).is_ok() {
                set_mode_600(dest);
                info!(src = %src.display(), "[tunnel] loaded SSH key from file");
                return validate_ssh_key(dest).await;
            }
        }
    }

    let Some(raw) = private_key_opt.map(str::trim).filter(|s| !s.is_empty()) else {
        warn!("[tunnel] neither tunnel_key_file nor tunnel_private_key is configured");
        return false;
    };

    let normalized = normalize_pem(raw);
    if fs::write(dest, format!("{normalized}\n")).is_err() {
        return false;
    }
    set_mode_600(dest);
    if validate_ssh_key(dest).await {
        return true;
    }

    // Re-wrap flattened OpenSSH PEM body to 70 chars/line.
    let rewrapped = rewrap_openssh_pem(&normalized);
    if fs::write(dest, rewrapped).is_err() {
        return false;
    }
    set_mode_600(dest);
    validate_ssh_key(dest).await
}

pub fn normalize_pem(raw: &str) -> String {
    let mut s = raw
        .replace("\\r\\n", "\n")
        .replace("\\n", "\n")
        .trim()
        .to_string();
    if (s.starts_with('"') && s.ends_with('"')) || (s.starts_with('\'') && s.ends_with('\'')) {
        s = s[1..s.len() - 1].to_string();
    }
    s
}

pub fn rewrap_openssh_pem(normalized: &str) -> String {
    let body: String = normalized
        .replace("-----BEGIN OPENSSH PRIVATE KEY-----", "")
        .replace("-----END OPENSSH PRIVATE KEY-----", "")
        .chars()
        .filter(|c| !c.is_whitespace())
        .collect();
    let mut out = String::from("-----BEGIN OPENSSH PRIVATE KEY-----\n");
    for chunk in body.as_bytes().chunks(70) {
        if let Ok(line) = std::str::from_utf8(chunk) {
            out.push_str(line);
            out.push('\n');
        }
    }
    out.push_str("-----END OPENSSH PRIVATE KEY-----\n");
    out
}

fn set_mode_600(path: &Path) {
    let _ = fs::set_permissions(path, fs::Permissions::from_mode(0o600));
}

async fn validate_ssh_key(path: &Path) -> bool {
    Command::new("ssh-keygen")
        .args(["-y", "-f", &path.to_string_lossy()])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .await
        .map(|s| s.success())
        .unwrap_or(false)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalizes_and_rewraps_pem() {
        let raw = r#""-----BEGIN OPENSSH PRIVATE KEY-----\nABCDEF\n123456\n-----END OPENSSH PRIVATE KEY-----""#;
        let norm = normalize_pem(raw);
        assert!(norm.starts_with("-----BEGIN OPENSSH PRIVATE KEY-----\n"));
        let wrapped = rewrap_openssh_pem(&norm);
        assert_eq!(
            wrapped,
            "-----BEGIN OPENSSH PRIVATE KEY-----\nABCDEF123456\n-----END OPENSSH PRIVATE KEY-----\n"
        );
    }
}
