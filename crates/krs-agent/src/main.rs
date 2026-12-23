use std::net::SocketAddr;
use std::sync::Arc;

use clap::{Parser, ValueEnum};
use krs_agent::{run_agent, AgentConfig};
use krs_core::Resources;
use krs_runtime::{ContainerRuntime, MockRuntime, ProcessRuntime};
use tracing::info;

#[derive(Debug, Clone, ValueEnum)]
enum RuntimeKind {
    Mock,
    Process,
    #[cfg(all(feature = "nucleus", target_os = "linux"))]
    Nucleus,
}

#[derive(Parser)]
#[command(name = "krs-agent", about = "Lightweight Rust container orchestrator worker agent")]
struct Args {
    /// Node name advertised to krs-control.
    #[arg(long)]
    node_name: String,

    /// Control plane agent hub address.
    #[arg(long, default_value = "127.0.0.1:9090")]
    control_addr: SocketAddr,

    /// Container runtime backend.
    #[arg(long, value_enum, default_value_t = RuntimeKind::Process)]
    runtime: RuntimeKind,

    /// Node CPU capacity in millicores (1000 = 1 core).
    #[arg(long, default_value_t = 4000)]
    cpu_millis: u64,

    /// Node memory capacity in MiB.
    #[arg(long, default_value_t = 4096)]
    memory_mib: u64,
}

fn main() -> anyhow::Result<()> {
    #[cfg(all(feature = "nucleus", target_os = "linux"))]
    krs_runtime::nucleus::maybe_run_internal_subcommand();

    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?
        .block_on(async_main())
}

async fn async_main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "info".into()),
        )
        .init();

    let args = Args::parse();
    let runtime: Arc<dyn ContainerRuntime> = match args.runtime {
        RuntimeKind::Mock => {
            info!("using simulated MockRuntime");
            Arc::new(MockRuntime::new())
        }
        RuntimeKind::Process => {
            info!("using native OS ProcessRuntime");
            Arc::new(ProcessRuntime::new())
        }
        #[cfg(all(feature = "nucleus", target_os = "linux"))]
        RuntimeKind::Nucleus => {
            info!("using Linux NucleusRuntime (nucleus-core)");
            Arc::new(krs_runtime::NucleusRuntime::new())
        }
    };

    let cfg = AgentConfig {
        node_name: args.node_name,
        control_addr: args.control_addr,
        capacity: Resources::new(args.cpu_millis, args.memory_mib * 1024 * 1024),
    };

    run_agent(cfg, runtime).await?;
    Ok(())
}
