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
        resource: ResourceArg,
        name: String,
    },
    /// Show detailed status and configuration for a resource.
    Describe {
        #[arg(value_enum)]
        resource: ResourceArg,
        name: String,
    },
    /// Fetch logs from a running Pod (use -f to follow).
    Logs {
        name: String,
        #[arg(long, default_value_t = 100)]
        tail: usize,
        #[arg(short = 'f', long)]
        follow: bool,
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
    /// Check host requirements for running krs + Nucleus on Linux.
    Doctor,
    /// Start krs-control and a local krs-agent together in one terminal.
    Up {
        /// Node name advertised by the local agent.
        #[arg(long, default_value = "local-1")]
        node_name: String,
        /// Container runtime backend passed to krs-agent (nucleus, process, mock).
        #[arg(long, default_value = "nucleus")]
        runtime: String,
        /// Optional path to redb persistent state file.
        #[arg(long, default_value = "state.redb")]
        data_file: PathBuf,
        /// HTTP API listen address for krs-control.
        #[arg(long, default_value = "127.0.0.1:8080")]
        http_addr: String,
        /// Agent hub listen address for krs-control.
        #[arg(long, default_value = "127.0.0.1:9090")]
        agent_addr: String,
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
enum ResourceArg {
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
            let manifests: Vec<Manifest> =
                if file.extension().and_then(|s| s.to_str()) == Some("json") {
                    vec![serde_json::from_str(&content)?]
                } else {
                    let mut list = Vec::new();
                    for doc in serde_yaml::Deserializer::from_str(&content) {
                        let val = serde_yaml::Value::deserialize(doc)?;
                        if val.is_null() {
                            continue;
                        }
                        let m: Manifest = serde_yaml::from_value(val)?;
                        list.push(m);
                    }
                    list
                };
            if manifests.is_empty() {
                anyhow::bail!("no manifests found in {}", file.display());
            }
            for manifest in manifests {
                let resp = client
                    .post(format!("{base}/v1/apply"))
                    .json(&manifest)
                    .send()
                    .await?
                    .error_for_status()?;
                let body: serde_json::Value = resp.json().await?;
                println!("{}", serde_json::to_string_pretty(&body)?);
            }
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
                ResourceArg::Pod => format!("{base}/v1/pods/{name}"),
                ResourceArg::Deployment => format!("{base}/v1/deployments/{name}"),
                ResourceArg::Service => format!("{base}/v1/services/{name}"),
            };
            client.delete(path).send().await?.error_for_status()?;
            println!("deleted {resource:?} '{name}'");
        }
        Commands::Describe { resource, name } => match resource {
            ResourceArg::Pod => {
                let p: Pod = client
                    .get(format!("{base}/v1/pods/{name}"))
                    .send()
                    .await?
                    .error_for_status()?
                    .json()
                    .await?;
                print_pod_details(&p);
            }
            ResourceArg::Deployment => {
                let d: Deployment = client
                    .get(format!("{base}/v1/deployments/{name}"))
                    .send()
                    .await?
                    .error_for_status()?
                    .json()
                    .await?;
                print_deployment_details(&d);
            }
            ResourceArg::Service => {
                let s: Service = client
                    .get(format!("{base}/v1/services/{name}"))
                    .send()
                    .await?
                    .error_for_status()?
                    .json()
                    .await?;
                print_service_details(&s);
            }
        },
        Commands::Logs { name, tail, follow } => {
            if !follow {
                let text = client
                    .get(format!("{base}/v1/pods/{name}/logs?tail={tail}"))
                    .send()
                    .await?
                    .error_for_status()?
                    .text()
                    .await?;
                print!("{text}");
            } else {
                let mut seen_len = 0usize;
                let mut prev_text = String::new();
                loop {
                    tokio::select! {
                        _ = tokio::signal::ctrl_c() => break,
                        _ = tokio::time::sleep(std::time::Duration::from_millis(500)) => {
                            let resp = match client
                                .get(format!("{base}/v1/pods/{name}/logs?tail={tail}"))
                                .send()
                                .await
                            {
                                Ok(r) => r,
                                Err(_) => continue,
                            };
                            if resp.status() == reqwest::StatusCode::NOT_FOUND {
                                eprintln!("\npod '{name}' was deleted");
                                break;
                            }
                            if !resp.status().is_success() {
                                continue;
                            }
                            let text = resp.text().await.unwrap_or_default();
                            if text.starts_with(&prev_text) && text.len() >= seen_len {
                                let delta = &text[seen_len..];
                                if !delta.is_empty() {
                                    print!("{delta}");
                                    let _ = std::io::Write::flush(&mut std::io::stdout());
                                }
                            } else if text != prev_text {
                                // Log rotated/tailed window shifted; print lines after overlap.
                                let new_lines: Vec<&str> = text.lines().collect();
                                let old_lines: Vec<&str> = prev_text.lines().collect();
                                let overlap = (0..=old_lines.len().min(new_lines.len()))
                                    .rev()
                                    .find(|&k| old_lines[old_lines.len() - k..] == new_lines[..k])
                                    .unwrap_or(0);
                                for line in &new_lines[overlap..] {
                                    println!("{line}");
                                }
                            }
                            seen_len = text.len();
                            prev_text = text;
                        }
                    }
                }
            }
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
        Commands::Doctor => {
            run_doctor();
        }
        Commands::Up {
            node_name,
            runtime,
            data_file,
            http_addr,
            agent_addr,
        } => {
            run_up(node_name, runtime, data_file, http_addr, agent_addr).await?;
        }
    }

    Ok(())
}

fn find_sibling_binary(name: &str) -> Result<PathBuf> {
    let exe = std::env::current_exe().context("locating krsctl binary")?;
    let dir = exe
        .parent()
        .ok_or_else(|| anyhow::anyhow!("krsctl has no parent directory"))?;
    let candidate = dir.join(name);
    if candidate.is_file() {
        return Ok(candidate);
    }
    anyhow::bail!(
        "could not find '{name}' next to krsctl ({}). Build it first with:\n  cargo build --release -p krs-control -p krs-cli\n  cargo build --release -p krs-agent --features nucleus",
        candidate.display()
    )
}

async fn run_up(
    node_name: String,
    runtime: String,
    data_file: PathBuf,
    http_addr: String,
    agent_addr: String,
) -> Result<()> {
    let control_bin = find_sibling_binary("krs-control")?;
    let agent_bin = find_sibling_binary("krs-agent")?;

    println!("Starting krs-control ({http_addr}, agent hub {agent_addr})...");
    let mut control = tokio::process::Command::new(&control_bin)
        .args([
            "--http-addr",
            &http_addr,
            "--agent-addr",
            &agent_addr,
            "--data-file",
            data_file.to_string_lossy().as_ref(),
        ])
        .spawn()
        .with_context(|| format!("starting {}", control_bin.display()))?;

    // Wait briefly for /healthz to come up.
    let client = reqwest::Client::new();
    let health_url = format!("http://{http_addr}/healthz");
    for _ in 0..30 {
        if let Ok(r) = client.get(&health_url).send().await {
            if r.status().is_success() {
                break;
            }
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }

    println!("Starting krs-agent (node={node_name}, runtime={runtime})...");
    let mut agent = tokio::process::Command::new(&agent_bin)
        .args([
            "--node-name",
            &node_name,
            "--control-addr",
            &agent_addr,
            "--runtime",
            &runtime,
        ])
        .spawn()
        .with_context(|| format!("starting {}", agent_bin.display()))?;

    println!("krs is up! In another terminal run:\n  krsctl apply -f examples/stack.yaml\nPress Ctrl+C to stop.");

    tokio::select! {
        _ = tokio::signal::ctrl_c() => {
            println!("\nShutting down krs-agent and krs-control...");
        }
        status = agent.wait() => {
            eprintln!("krs-agent exited: {status:?}");
        }
        status = control.wait() => {
            eprintln!("krs-control exited: {status:?}");
        }
    }

    let _ = agent.start_kill();
    let _ = control.start_kill();
    let _ = agent.wait().await;
    let _ = control.wait().await;
    Ok(())
}

fn check_cmd(cmd: &str, args: &[&str]) -> bool {
    std::process::Command::new(cmd)
        .args(args)
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status()
        .is_ok_and(|s| s.success())
}

fn run_doctor() {
    println!("krs doctor");
    println!("----------");
    let os = std::env::consts::OS;
    let arch = std::env::consts::ARCH;
    let is_linux = os == "linux";
    println!(
        "{} OS/arch: {os}/{arch}{}",
        if is_linux { "[ok]" } else { "[warn]" },
        if is_linux {
            ""
        } else {
            " (Nucleus requires Linux; use process/mock on macOS)"
        }
    );

    if is_linux {
        let kernel = std::fs::read_to_string("/proc/sys/kernel/osrelease")
            .unwrap_or_else(|_| "unknown".into());
        println!("[ok] Kernel: {}", kernel.trim());

        let cgroup_v2 = std::path::Path::new("/sys/fs/cgroup/cgroup.controllers").exists();
        println!(
            "{} cgroups v2: {}",
            if cgroup_v2 { "[ok]" } else { "[fail]" },
            if cgroup_v2 { "enabled" } else { "not detected" }
        );

        let overlay = std::fs::read_to_string("/proc/filesystems")
            .map(|s| s.contains("overlay"))
            .unwrap_or(false);
        println!(
            "{} OverlayFS: {}",
            if overlay { "[ok]" } else { "[warn]" },
            if overlay { "available" } else { "not listed in /proc/filesystems" }
        );

        for tool in [("ip", &["-V"][..]), ("iptables", &["--version"][..]), ("nsenter", &["--version"][..])] {
            let ok = check_cmd(tool.0, tool.1);
            println!(
                "{} {}: {}",
                if ok { "[ok]" } else { "[fail]" },
                tool.0,
                if ok { "found" } else { "missing from PATH" }
            );
        }

        let seccomp = check_cmd("pkg-config", &["--exists", "libseccomp"]);
        println!(
            "{} libseccomp-dev: {}",
            if seccomp { "[ok]" } else { "[warn]" },
            if seccomp { "found (build ready)" } else { "not found via pkg-config (needed to compile --features nucleus)" }
        );

        let is_root = std::process::Command::new("id")
            .arg("-u")
            .output()
            .ok()
            .map(|o| String::from_utf8_lossy(&o.stdout).trim() == "0")
            .unwrap_or(false);
        println!(
            "{} Privileges: {}",
            if is_root { "[ok]" } else { "[warn]" },
            if is_root { "running as root" } else { "not root (use sudo for krs-agent --runtime nucleus)" }
        );
    }

    for bin in ["krs-control", "krs-agent"] {
        let found = find_sibling_binary(bin).is_ok();
        println!(
            "{} sibling binary '{bin}': {}",
            if found { "[ok]" } else { "[warn]" },
            if found { "found" } else { "not found next to krsctl" }
        );
    }
}

fn format_labels(labels: &std::collections::BTreeMap<String, String>) -> String {
    if labels.is_empty() {
        "<none>".to_string()
    } else {
        labels
            .iter()
            .map(|(k, v)| format!("{k}={v}"))
            .collect::<Vec<_>>()
            .join(", ")
    }
}

fn print_pod_details(p: &Pod) {
    println!("Name:           {}", p.meta.name);
    println!("UID:            {}", p.meta.uid);
    println!("Revision:       {}", p.meta.revision);
    println!(
        "Owner:          {}",
        p.meta.owner_deployment.as_deref().unwrap_or("<none>")
    );
    println!("Labels:         {}", format_labels(&p.meta.labels));
    println!("Phase:          {:?}", p.status.phase);
    println!("Ready:          {}", if p.status.ready { "yes" } else { "no" });
    println!("Restarts:       {}", p.status.restart_count);
    println!(
        "Node:           {}",
        p.status.node_name.as_deref().unwrap_or("-")
    );
    println!(
        "Pod IP:         {}",
        p.status.pod_ip.as_deref().unwrap_or("-")
    );
    println!(
        "Container ID:   {}",
        p.status.container_id.as_deref().unwrap_or("-")
    );
    if let Some(ref msg) = p.status.message {
        println!("Message:        {msg}");
    }
    println!("Image:          {}", p.spec.image);
    if !p.spec.command.is_empty() {
        println!("Command:        {:?}", p.spec.command);
    }
    if !p.spec.args.is_empty() {
        println!("Args:           {:?}", p.spec.args);
    }
    println!(
        "Resources:      cpu={}m, mem={}MiB",
        p.spec.resources.cpu_millis,
        p.spec.resources.memory_bytes / (1024 * 1024)
    );
    println!("Restart Policy: {:?}", p.spec.restart_policy);
    if !p.spec.ports.is_empty() {
        let ps = p
            .spec
            .ports
            .iter()
            .map(|pt| format!("{}:{}/{}", pt.host_port, pt.container_port, pt.protocol))
            .collect::<Vec<_>>()
            .join(", ");
        println!("Ports:          {ps}");
    }
    if !p.spec.volumes.is_empty() {
        println!("Volumes:        {}", p.spec.volumes.join(", "));
    }
    if let Some(ref lp) = p.spec.liveness_probe {
        println!("Liveness:       {lp:?}");
    }
    if let Some(ref rp) = p.spec.readiness_probe {
        println!("Readiness:      {rp:?}");
    }
}

fn print_deployment_details(d: &Deployment) {
    println!("Name:           {}", d.meta.name);
    println!("UID:            {}", d.meta.uid);
    println!("Revision:       {}", d.meta.revision);
    println!("Labels:         {}", format_labels(&d.meta.labels));
    println!(
        "Replicas:       {} desired | {} active | {} ready | {} pending",
        d.replicas, d.status.replicas, d.status.ready_replicas, d.status.pending_replicas
    );
    println!("Image:          {}", d.template.image);
    println!(
        "Resources:      cpu={}m, mem={}MiB",
        d.template.resources.cpu_millis,
        d.template.resources.memory_bytes / (1024 * 1024)
    );
    if !d.template.volumes.is_empty() {
        println!("Volumes:        {}", d.template.volumes.join(", "));
    }
}

fn print_service_details(s: &Service) {
    println!("Name:           {}", s.meta.name);
    println!("UID:            {}", s.meta.uid);
    println!("Revision:       {}", s.meta.revision);
    println!("Selector:       {}", format_labels(&s.selector));
    println!("Port:           {} -> {}", s.port, s.target_port);
}
