use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

use clap::Parser;
use krs_control::{start_control_plane, ControlPlaneConfig};
use krs_store::Store;
use tracing::info;

#[derive(Parser)]
#[command(name = "krs-control", about = "Lightweight Rust container orchestrator control plane")]
struct Args {
    /// HTTP API listen address for krsctl.
    #[arg(long, default_value = "127.0.0.1:8080")]
    http_addr: SocketAddr,

    /// Agent hub listen address for krs-agent nodes.
    #[arg(long, default_value = "127.0.0.1:9090")]
    agent_addr: SocketAddr,

    /// Path to redb persistent state file. Omit for ephemeral in-memory mode.
    #[arg(long)]
    data_file: Option<PathBuf>,

    /// Heartbeat interval (seconds) advertised to agents.
    #[arg(long, default_value_t = 2)]
    heartbeat_secs: u64,

    /// Node lease timeout (seconds) before rescheduling pods.
    #[arg(long, default_value_t = 10)]
    lease_timeout_secs: u64,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "info".into()),
        )
        .init();

    let args = Args::parse();
    let store = match args.data_file {
        Some(path) => {
            info!(path = %path.display(), "opening persistent redb store");
            Store::open(path)?
        }
        None => {
            info!("starting with ephemeral in-memory store");
            Store::in_memory()
        }
    };

    let cfg = ControlPlaneConfig {
        http_addr: args.http_addr,
        agent_addr: args.agent_addr,
        heartbeat_interval: Duration::from_secs(args.heartbeat_secs),
        lease_timeout: Duration::from_secs(args.lease_timeout_secs),
        lease_check_interval: Duration::from_secs(1),
    };

    let cp = start_control_plane(store, cfg).await?;
    tokio::signal::ctrl_c().await?;
    info!("shutting down krs-control");
    cp.shutdown();
    Ok(())
}
