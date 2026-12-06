use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

use anyhow::Result;
use clap::{Parser, Subcommand};
use tracing::info;
use tracing_subscriber::EnvFilter;

use nas_sync_worker::auth::TokenSource;
use nas_sync_worker::cmd::api::{run_server, ApiConfig};
use nas_sync_worker::cmd::backup::run_backup_service;
use nas_sync_worker::cmd::gdrive::run_gdrive_service;
use nas_sync_worker::cmd::import::run_import_service;
use nas_sync_worker::cmd::previews::run_previews_service;
use nas_sync_worker::cmd::tunnel::run_tunnel_service;
use nas_sync_worker::config::AddonOptions;

#[derive(Parser, Debug)]
#[command(name = "nas-sync-worker", version, about = "Unified Home Assistant Archive Sync worker")]
struct Cli {
    /// Path to Home Assistant add-on options.json
    #[arg(long, global = true, default_value = "/data/options.json", env = "NAS_OPTIONS_FILE")]
    options: PathBuf,

    /// Mount base directory for st_dev mount-check
    #[arg(long, global = true, default_value = "/share", env = "NAS_MOUNT_BASE")]
    mount_base: PathBuf,

    /// Persistent data directory (/data in HA add-on)
    #[arg(long, global = true, default_value = "/data", env = "NAS_DATA_DIR")]
    data_dir: PathBuf,

    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand, Debug)]
enum Commands {
    /// Run HTTP (:8099) + optional TLS (:8443) file API and sync control server
    Api {
        #[arg(long, default_value = "0.0.0.0:8099", env = "NAS_API_BIND")]
        bind: SocketAddr,
    },
    /// Run resumable multi-project backup sync worker
    Backup {
        /// Run a single sync pass and exit
        #[arg(long)]
        once: bool,
    },
    /// Run gallery previews and video metadata worker
    Previews {
        /// Process a single batch and exit
        #[arg(long)]
        once: bool,
    },
    /// Run nightly NAS -> Google Drive rclone backup worker
    Gdrive {
        /// Run a single pass immediately (ignoring window) and exit
        #[arg(long)]
        once: bool,
    },
    /// Run streaming Apple/NAS gallery media importer
    Import {
        /// Run a single walk pass and exit
        #[arg(long)]
        once: bool,
    },
    /// Run reverse SSH tunnel supervisor to Dashboard VPS
    Tunnel,
}

#[tokio::main]
async fn main() -> Result<()> {
    nas_sync_worker::http_client::install_crypto_provider();
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .with_target(false)
        .init();

    let cli = Cli::parse();

    match cli.command {
        Commands::Api { bind } => {
            let opts = AddonOptions::load(&cli.options)?;
            if !opts.files_enabled {
                info!("File API disabled (files_enabled != true); sleeping indefinitely");
                std::future::pending::<()>().await;
            }
            let mut token_files = vec![opts.token_file.clone()];
            if let Some(extra) = opts.files_token_file.clone() {
                token_files.push(extra);
            }
            let tls_addr = if opts.tls_port > 0 {
                Some(SocketAddr::from(([0, 0, 0, 0], opts.tls_port)))
            } else {
                None
            };
            let cors_env = std::env::var("NAS_CORS_ORIGINS").ok();
            let cfg = ApiConfig {
                listen_addr: bind,
                tls_addr,
                tls_cert_dir: opts.tls_cert_dir,
                tls_reload_interval: Duration::from_secs(60),
                files_enabled: opts.files_enabled,
                files_root: opts.files_root,
                data_dir: cli.data_dir,
                mount_check_enabled: opts.mount_check_enabled,
                mount_base: cli.mount_base,
                tokens: TokenSource::from_files(token_files),
                cors_origins: ApiConfig::default_cors_origins(cors_env.as_deref()),
            };
            run_server(cfg).await?;
        }
        Commands::Backup { once } => {
            run_backup_service(&cli.options, cli.mount_base, once).await?;
        }
        Commands::Previews { once } => {
            run_previews_service(&cli.options, once).await?;
        }
        Commands::Gdrive { once } => {
            run_gdrive_service(&cli.options, cli.mount_base, cli.data_dir, once).await?;
        }
        Commands::Import { once } => {
            run_import_service(&cli.options, cli.mount_base, cli.data_dir, once).await?;
        }
        Commands::Tunnel => {
            run_tunnel_service(&cli.options, cli.data_dir).await?;
        }
    }

    Ok(())
}
