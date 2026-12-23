use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use krs_control::protocol::{read_frame, write_frame};
use krs_core::{
    now_millis, AgentMessage, ControlMessage, Pod, PodPhase, Probe, Resources, RestartPolicy,
};
use krs_runtime::{ContainerRuntime, ContainerState};
use tokio::net::TcpStream;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tracing::{info, warn};

struct AbortOnDrop(JoinHandle<()>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

struct ManagedPod {
    pod: Pod,
    container_id: String,
    pod_ip: Option<String>,
    restart_count: u32,
    ready: bool,
    liveness_failures: u32,
    readiness_failures: u32,
    last_probe_ms: u64,
}

pub struct AgentConfig {
    pub node_name: String,
    pub control_addr: SocketAddr,
    pub capacity: Resources,
}

/// Run a single worker agent loop until the connection drops or the task is aborted.
pub async fn run_agent(
    cfg: AgentConfig,
    runtime: Arc<dyn ContainerRuntime>,
) -> std::io::Result<()> {
    let stream = TcpStream::connect(cfg.control_addr).await?;
    let _ = stream.set_nodelay(true);
    let local_addr = stream.local_addr()?.to_string();
    let (mut reader, mut writer) = stream.into_split();

    let (out_tx, mut out_rx) = mpsc::unbounded_channel::<AgentMessage>();

    let _writer_task = AbortOnDrop(tokio::spawn(async move {
        while let Some(msg) = out_rx.recv().await {
            if write_frame(&mut writer, &msg).await.is_err() {
                break;
            }
        }
    }));

    let _ = out_tx.send(AgentMessage::Register {
        node_name: cfg.node_name.clone(),
        address: local_addr,
        capacity: cfg.capacity,
    });

    let mut managed: HashMap<String, ManagedPod> = HashMap::new();
    let mut _hb_task: Option<AbortOnDrop> = None;
    let mut monitor_tick = tokio::time::interval(Duration::from_secs(1));

    loop {
        tokio::select! {
            _ = monitor_tick.tick() => {
                reconcile_running_pods(&runtime, &out_tx, &mut managed).await;
            }
            frame = read_frame::<_, ControlMessage>(&mut reader) => {
                let Ok(Some(msg)) = frame else {
                    break;
                };
                match msg {
                    ControlMessage::Registered {
                        node_name,
                        heartbeat_interval_ms,
                    } => {
                        info!(node = %node_name, heartbeat_ms = heartbeat_interval_ms, "registered with control plane");
                        _hb_task = None;
                        let tx = out_tx.clone();
                        let name = cfg.node_name.clone();
                        let interval = Duration::from_millis(heartbeat_interval_ms.max(200));
                        _hb_task = Some(AbortOnDrop(tokio::spawn(async move {
                            let mut ticker = tokio::time::interval(interval);
                            loop {
                                ticker.tick().await;
                                if tx
                                    .send(AgentMessage::Heartbeat {
                                        node_name: name.clone(),
                                        timestamp_ms: now_millis(),
                                    })
                                    .is_err()
                                {
                                    break;
                                }
                            }
                        })));
                    }
                    ControlMessage::SyncPods { pods } => {
                        let desired_names: std::collections::HashSet<String> =
                            pods.iter().map(|p| p.meta.name.clone()).collect();
                        let to_remove: Vec<String> = managed
                            .keys()
                            .filter(|name| !desired_names.contains(*name))
                            .cloned()
                            .collect();
                        for name in to_remove {
                            if let Some(mp) = managed.remove(&name) {
                                let _ = runtime.stop(&mp.container_id, Duration::from_secs(2)).await;
                            }
                        }
                        for pod in pods {
                            start_pod_if_needed(&runtime, &out_tx, &mut managed, pod, 0).await;
                        }
                    }
                    ControlMessage::AssignPod { pod } => {
                        start_pod_if_needed(&runtime, &out_tx, &mut managed, pod, 0).await;
                    }
                    ControlMessage::RemovePod { pod_name } => {
                        if let Some(mp) = managed.remove(&pod_name) {
                            let _ = runtime.stop(&mp.container_id, Duration::from_secs(2)).await;
                            info!(pod = %pod_name, container = %mp.container_id, "stopped pod");
                        }
                    }
                    ControlMessage::GetLogs { req_id, pod_name, tail_lines } => {
                        let rt = runtime.clone();
                        let tx = out_tx.clone();
                        let cid = managed.get(&pod_name).map(|m| m.container_id.clone());
                        tokio::spawn(async move {
                            let Some(container_id) = cid else {
                                let _ = tx.send(AgentMessage::LogsResponse {
                                    req_id,
                                    content: String::new(),
                                    error: Some(format!("pod '{pod_name}' is not running on this node")),
                                });
                                return;
                            };
                            match rt.logs(&container_id, tail_lines).await {
                                Ok(content) => {
                                    let _ = tx.send(AgentMessage::LogsResponse {
                                        req_id,
                                        content,
                                        error: None,
                                    });
                                }
                                Err(e) => {
                                    let _ = tx.send(AgentMessage::LogsResponse {
                                        req_id,
                                        content: String::new(),
                                        error: Some(e.to_string()),
                                    });
                                }
                            }
                        });
                    }
                    ControlMessage::Exec { req_id, pod_name, command } => {
                        let rt = runtime.clone();
                        let tx = out_tx.clone();
                        let cid = managed.get(&pod_name).map(|m| m.container_id.clone());
                        tokio::spawn(async move {
                            let Some(container_id) = cid else {
                                let _ = tx.send(AgentMessage::ExecResponse {
                                    req_id,
                                    exit_code: -1,
                                    stdout: String::new(),
                                    stderr: String::new(),
                                    error: Some(format!("pod '{pod_name}' is not running on this node")),
                                });
                                return;
                            };
                            match rt.exec(&container_id, &command).await {
                                Ok(out) => {
                                    let _ = tx.send(AgentMessage::ExecResponse {
                                        req_id,
                                        exit_code: out.exit_code,
                                        stdout: out.stdout,
                                        stderr: out.stderr,
                                        error: None,
                                    });
                                }
                                Err(e) => {
                                    let _ = tx.send(AgentMessage::ExecResponse {
                                        req_id,
                                        exit_code: -1,
                                        stdout: String::new(),
                                        stderr: String::new(),
                                        error: Some(e.to_string()),
                                    });
                                }
                            }
                        });
                    }
                }
            }
        }
    }

    Ok(())
}

async fn start_pod_if_needed(
    runtime: &Arc<dyn ContainerRuntime>,
    out_tx: &mpsc::UnboundedSender<AgentMessage>,
    managed: &mut HashMap<String, ManagedPod>,
    pod: Pod,
    restart_count: u32,
) {
    if managed.contains_key(&pod.meta.name) {
        return;
    }

    match runtime.start(&pod.meta.uid, &pod.spec).await {
        Ok(handle) => {
            info!(pod = %pod.meta.name, container = %handle.id, pid = ?handle.pid, ip = ?handle.ip, "started pod");
            let ready = pod.spec.readiness_probe.is_none();
            let pod_name = pod.meta.name.clone();
            let cid = handle.id.clone();
            let pod_ip = handle.ip.clone();
            managed.insert(
                pod_name.clone(),
                ManagedPod {
                    pod,
                    container_id: cid.clone(),
                    pod_ip: pod_ip.clone(),
                    restart_count,
                    ready,
                    liveness_failures: 0,
                    readiness_failures: 0,
                    last_probe_ms: 0,
                },
            );
            let _ = out_tx.send(AgentMessage::PodStatusUpdate {
                pod_name,
                phase: PodPhase::Running,
                ready: Some(ready),
                restart_count: Some(restart_count),
                pod_ip,
                container_id: Some(cid),
                message: None,
            });
        }
        Err(e) => {
            warn!(pod = %pod.meta.name, error = %e, "failed to start pod");
            let _ = out_tx.send(AgentMessage::PodStatusUpdate {
                pod_name: pod.meta.name,
                phase: PodPhase::Failed,
                ready: Some(false),
                restart_count: Some(restart_count),
                pod_ip: None,
                container_id: None,
                message: Some(e.to_string()),
            });
        }
    }
}

async fn reconcile_running_pods(
    runtime: &Arc<dyn ContainerRuntime>,
    out_tx: &mpsc::UnboundedSender<AgentMessage>,
    managed: &mut HashMap<String, ManagedPod>,
) {
    let now = now_millis();
    let names: Vec<String> = managed.keys().cloned().collect();

    for name in names {
        let Some(entry) = managed.get(&name) else {
            continue;
        };
        let cid = entry.container_id.clone();
        let state = runtime.status(&cid).await.unwrap_or(ContainerState::Unknown);

        match state {
            ContainerState::Running => {
                let mut should_restart = false;
                let mut readiness_changed = None;
                let mut pod_clone = None;
                let mut new_restart_count = 0;

                if let Some(mp) = managed.get_mut(&name) {
                    let probe_interval_ms = mp
                        .pod
                        .spec
                        .liveness_probe
                        .as_ref()
                        .or(mp.pod.spec.readiness_probe.as_ref())
                        .map(|p| p.interval_secs.max(1) * 1000);

                    if let Some(interval_ms) = probe_interval_ms {
                        if now.saturating_sub(mp.last_probe_ms) >= interval_ms {
                            mp.last_probe_ms = now;
                            let ip = mp.pod_ip.as_deref().unwrap_or("127.0.0.1");

                            if let Some(ref lp) = mp.pod.spec.liveness_probe {
                                if check_probe(ip, lp).await {
                                    mp.liveness_failures = 0;
                                } else {
                                    mp.liveness_failures += 1;
                                    if mp.liveness_failures >= lp.failure_threshold.max(1) {
                                        warn!(pod = %name, failures = mp.liveness_failures, "liveness probe failed; restarting");
                                        should_restart = true;
                                        pod_clone = Some(mp.pod.clone());
                                        new_restart_count = mp.restart_count + 1;
                                    }
                                }
                            }

                            if !should_restart {
                                if let Some(ref rp) = mp.pod.spec.readiness_probe {
                                    if check_probe(ip, rp).await {
                                        mp.readiness_failures = 0;
                                        if !mp.ready {
                                            mp.ready = true;
                                            readiness_changed = Some(true);
                                        }
                                    } else {
                                        mp.readiness_failures += 1;
                                        if mp.readiness_failures >= rp.failure_threshold.max(1)
                                            && mp.ready
                                        {
                                            mp.ready = false;
                                            readiness_changed = Some(false);
                                        }
                                    }
                                }
                            }
                        }
                    }
                }

                if let Some(ready) = readiness_changed {
                    let _ = out_tx.send(AgentMessage::PodStatusUpdate {
                        pod_name: name.clone(),
                        phase: PodPhase::Running,
                        ready: Some(ready),
                        restart_count: None,
                        pod_ip: None,
                        container_id: None,
                        message: None,
                    });
                }

                if should_restart {
                    if let Some(old) = managed.remove(&name) {
                        let _ = runtime.stop(&old.container_id, Duration::from_secs(2)).await;
                    }
                    if let Some(pod) = pod_clone {
                        start_pod_if_needed(runtime, out_tx, managed, pod, new_restart_count).await;
                    }
                }
            }
            ContainerState::Exited(code) => {
                let Some(old) = managed.remove(&name) else {
                    continue;
                };
                let policy = old.pod.spec.restart_policy;
                let restart = match policy {
                    RestartPolicy::Always => true,
                    RestartPolicy::OnFailure => code != 0,
                    RestartPolicy::Never => false,
                };
                let _ = runtime.stop(&old.container_id, Duration::from_secs(1)).await;

                if restart && old.restart_count < 5 {
                    let next_rc = old.restart_count + 1;
                    info!(pod = %name, exit_code = code, restart_count = next_rc, "container exited; restarting");
                    start_pod_if_needed(runtime, out_tx, managed, old.pod, next_rc).await;
                } else {
                    let phase = if code == 0 {
                        PodPhase::Succeeded
                    } else {
                        PodPhase::Failed
                    };
                    let _ = out_tx.send(AgentMessage::PodStatusUpdate {
                        pod_name: name,
                        phase,
                        ready: Some(false),
                        restart_count: Some(old.restart_count),
                        pod_ip: None,
                        container_id: None,
                        message: Some(format!("container exited with code {code}")),
                    });
                }
            }
            ContainerState::Stopped | ContainerState::Unknown => {
                let Some(old) = managed.remove(&name) else {
                    continue;
                };
                if old.pod.spec.restart_policy == RestartPolicy::Always && old.restart_count < 5 {
                    let next_rc = old.restart_count + 1;
                    info!(pod = %name, restart_count = next_rc, "container stopped unexpectedly; restarting");
                    start_pod_if_needed(runtime, out_tx, managed, old.pod, next_rc).await;
                } else {
                    let _ = out_tx.send(AgentMessage::PodStatusUpdate {
                        pod_name: name,
                        phase: PodPhase::Failed,
                        ready: Some(false),
                        restart_count: Some(old.restart_count),
                        pod_ip: None,
                        container_id: None,
                        message: Some("container stopped unexpectedly".into()),
                    });
                }
            }
        }
    }
}

async fn check_probe(pod_ip: &str, probe: &Probe) -> bool {
    if let Some(port) = probe.tcp_port {
        let addr = format!("{pod_ip}:{port}");
        return tokio::time::timeout(Duration::from_secs(2), TcpStream::connect(addr))
            .await
            .map(|res| res.is_ok())
            .unwrap_or(false);
    }
    if let Some(ref url) = probe.http_get {
        let stripped = url
            .strip_prefix("http://")
            .unwrap_or(url.as_str());
        let (host_port, path) = match stripped.split_once('/') {
            Some((hp, p)) => (hp, format!("/{p}")),
            None => (stripped, "/".to_string()),
        };
        let connect_target = if host_port.contains(':') {
            host_port.to_string()
        } else {
            format!("{host_port}:80")
        };
        let ok = tokio::time::timeout(Duration::from_secs(2), async {
            use tokio::io::{AsyncReadExt, AsyncWriteExt};
            let mut stream = TcpStream::connect(&connect_target).await.ok()?;
            let req = format!("GET {path} HTTP/1.1\r\nHost: {host_port}\r\nConnection: close\r\n\r\n");
            stream.write_all(req.as_bytes()).await.ok()?;
            let mut buf = [0u8; 64];
            let n = stream.read(&mut buf).await.ok()?;
            let line = std::str::from_utf8(&buf[..n]).ok()?;
            let code: u16 = line.split_whitespace().nth(1)?.parse().ok()?;
            Some((200..400).contains(&code))
        })
        .await;
        return matches!(ok, Ok(Some(true)));
    }
    true
}
