use std::path::PathBuf;

use anyhow::{Context, Result};
use clap::{Parser, Subcommand, ValueEnum};
use futures_util::StreamExt;
use krs_core::{Deployment, Manifest, Node, Pod, Service};
use serde::Deserialize;

#[derive(Parser)]
#[command(name = "krsctl", about = "CLI for the krs lightweight container orchestrator")]
struct Cli {
    /// Base URL of krs-control HTTP API.
    #[arg(long, default_value = "http://127.0.0.1:8080", global = true)]
    server: String,

    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Apply a YAML or JSON manifest (Pod, Deployment, or Service).
    Apply {
        #[arg(short = 'f', long)]
        file: PathBuf,
    },
    /// List cluster resources.
    Get {
        #[arg(value_enum)]
        resource: GetResource,
    },
    /// Scale a Deployment's desired replicas.
    Scale {
        name: String,
        #[arg(long)]
        replicas: u32,
    },
    /// Delete a Pod, Deployment, or Service.
    Delete {
        #[arg(value_enum)]
        resource: DeleteResource,
        name: String,
    },
    /// Fetch logs from a running Pod.
    Logs {
        name: String,
        #[arg(long, default_value_t = 100)]
        tail: usize,
    },
    /// Execute a command inside a running Pod.
    Exec {
        name: String,
        #[arg(last = true, required = true)]
        command: Vec<String>,
    },
    /// Stream live cluster watch events (SSE).
    Watch {
        #[arg(long, default_value_t = 0)]
        since: u64,
    },
}

#[derive(Debug, Clone, ValueEnum)]
enum GetResource {
    Nodes,
    Pods,
    Deployments,
    Services,
}

#[derive(Debug, Clone, ValueEnum)]
enum DeleteResource {
    Pod,
    Deployment,
    Service,
}

#[derive(Deserialize)]
struct ExecApiResponse {
    exit_code: i32,
    stdout: String,
    stderr: String,
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    let client = reqwest::Client::new();
    let base = cli.server.trim_end_matches('/');

    match cli.command {
        Commands::Apply { file } => {
            let content = std::fs::read_to_string(&file)
                .with_context(|| format!("reading manifest {}", file.display()))?;
            let manifest: Manifest = if file.extension().and_then(|s| s.to_str()) == Some("json") {
                serde_json::from_str(&content)?
            } else {
                serde_yaml::from_str(&content)?
            };
            let resp = client
                .post(format!("{base}/v1/apply"))
                .json(&manifest)
                .send()
                .await?
                .error_for_status()?;
            let body: serde_json::Value = resp.json().await?;
            println!("{}", serde_json::to_string_pretty(&body)?);
        }
        Commands::Get { resource } => match resource {
            GetResource::Nodes => {
                let nodes: Vec<Node> = client
                    .get(format!("{base}/v1/nodes"))
                    .send()
                    .await?
                    .error_for_status()?
                    .json()
                    .await?;
                println!("{:<20} {:<10} {:<12} {:<12}", "NAME", "STATE", "CPU(m)", "MEM(MiB)");
                for n in nodes {
                    println!(
                        "{:<20} {:<10} {:<12} {:<12}",
                        n.meta.name,
                        format!("{:?}", n.state),
                        n.capacity.cpu_millis,
                        n.capacity.memory_bytes / (1024 * 1024)
                    );
                }
            }
            GetResource::Pods => {
                let pods: Vec<Pod> = client
                    .get(format!("{base}/v1/pods"))
                    .send()
                    .await?
                    .error_for_status()?
                    .json()
                    .await?;
                println!(
                    "{:<24} {:<10} {:<7} {:<9} {:<14} {:<12} {:<16}",
                    "NAME", "PHASE", "READY", "RESTARTS", "IP", "NODE", "CONTAINER"
                );
                for p in pods {
                    println!(
                        "{:<24} {:<10} {:<7} {:<9} {:<14} {:<12} {:<16}",
                        p.meta.name,
                        format!("{:?}", p.status.phase),
                        if p.status.ready { "yes" } else { "no" },
                        p.status.restart_count,
                        p.status.pod_ip.unwrap_or_else(|| "-".into()),
                        p.status.node_name.unwrap_or_else(|| "-".into()),
                        p.status.container_id.unwrap_or_else(|| "-".into())
                    );
                }
            }
            GetResource::Deployments => {
                let deps: Vec<Deployment> = client
                    .get(format!("{base}/v1/deployments"))
                    .send()
                    .await?
                    .error_for_status()?
                    .json()
                    .await?;
                println!("{:<20} {:<10} {:<10} {:<10}", "NAME", "DESIRED", "READY", "PENDING");
                for d in deps {
                    println!(
                        "{:<20} {:<10} {:<10} {:<10}",
                        d.meta.name, d.replicas, d.status.ready_replicas, d.status.pending_replicas
                    );
                }
            }
            GetResource::Services => {
                let svcs: Vec<Service> = client
                    .get(format!("{base}/v1/services"))
                    .send()
                    .await?
                    .error_for_status()?
                    .json()
                    .await?;
                println!("{:<20} {:<8} {:<12} {:<24}", "NAME", "PORT", "TARGET_PORT", "SELECTOR");
                for s in svcs {
                    let sel = s
                        .selector
                        .iter()
                        .map(|(k, v)| format!("{k}={v}"))
                        .collect::<Vec<_>>()
                        .join(",");
                    println!("{:<20} {:<8} {:<12} {:<24}", s.meta.name, s.port, s.target_port, sel);
                }
            }
        },
        Commands::Scale { name, replicas } => {
            let dep: Deployment = client
                .post(format!("{base}/v1/deployments/{name}/scale"))
                .json(&serde_json::json!({ "replicas": replicas }))
                .send()
                .await?
                .error_for_status()?
                .json()
                .await?;
            println!(
                "deployment '{}' scaled to {} (ready={}, pending={})",
                dep.meta.name, dep.replicas, dep.status.ready_replicas, dep.status.pending_replicas
            );
        }
        Commands::Delete { resource, name } => {
            let path = match resource {
                DeleteResource::Pod => format!("{base}/v1/pods/{name}"),
                DeleteResource::Deployment => format!("{base}/v1/deployments/{name}"),
                DeleteResource::Service => format!("{base}/v1/services/{name}"),
            };
            client.delete(path).send().await?.error_for_status()?;
            println!("deleted {resource:?} '{name}'");
        }
        Commands::Logs { name, tail } => {
            let text = client
                .get(format!("{base}/v1/pods/{name}/logs?tail={tail}"))
                .send()
                .await?
                .error_for_status()?
                .text()
                .await?;
            print!("{text}");
        }
        Commands::Exec { name, command } => {
            let res: ExecApiResponse = client
                .post(format!("{base}/v1/pods/{name}/exec"))
                .json(&serde_json::json!({ "command": command }))
                .send()
                .await?
                .error_for_status()?
                .json()
                .await?;
            if !res.stdout.is_empty() {
                print!("{}", res.stdout);
            }
            if !res.stderr.is_empty() {
                eprint!("{}", res.stderr);
            }
            if res.exit_code != 0 {
                std::process::exit(res.exit_code);
            }
        }
        Commands::Watch { since } => {
            let resp = client
                .get(format!("{base}/v1/watch?since={since}"))
                .send()
                .await?
                .error_for_status()?;
            let mut stream = resp.bytes_stream();
            while let Some(chunk) = stream.next().await {
                let bytes = chunk?;
                print!("{}", String::from_utf8_lossy(&bytes));
            }
        }
    }

    Ok(())
}
