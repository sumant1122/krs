use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use krs_control::protocol::{read_frame, write_frame};
use krs_core::{now_millis, AgentMessage, ControlMessage, Pod, PodPhase, Resources};
use krs_runtime::ContainerRuntime;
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

    let mut running: HashMap<String, String> = HashMap::new(); // pod_name -> container_id
    let mut _hb_task: Option<AbortOnDrop> = None;

    while let Ok(Some(msg)) = read_frame::<_, ControlMessage>(&mut reader).await {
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
                let to_remove: Vec<String> = running
                    .keys()
                    .filter(|name| !desired_names.contains(*name))
                    .cloned()
                    .collect();
                for name in to_remove {
                    if let Some(cid) = running.remove(&name) {
                        let _ = runtime.stop(&cid, Duration::from_secs(2)).await;
                    }
                }
                for pod in pods {
                    start_pod_if_needed(&runtime, &out_tx, &mut running, pod).await;
                }
            }
            ControlMessage::AssignPod { pod } => {
                start_pod_if_needed(&runtime, &out_tx, &mut running, pod).await;
            }
            ControlMessage::RemovePod { pod_name } => {
                if let Some(cid) = running.remove(&pod_name) {
                    let _ = runtime.stop(&cid, Duration::from_secs(2)).await;
                    info!(pod = %pod_name, container = %cid, "stopped pod");
                }
            }
        }
    }

    Ok(())
}

async fn start_pod_if_needed(
    runtime: &Arc<dyn ContainerRuntime>,
    out_tx: &mpsc::UnboundedSender<AgentMessage>,
    running: &mut HashMap<String, String>,
    pod: Pod,
) {
    if running.contains_key(&pod.meta.name) {
        return;
    }

    match runtime.start(&pod.meta.uid, &pod.spec).await {
        Ok(handle) => {
            info!(pod = %pod.meta.name, container = %handle.id, pid = ?handle.pid, "started pod");
            running.insert(pod.meta.name.clone(), handle.id.clone());
            let _ = out_tx.send(AgentMessage::PodStatusUpdate {
                pod_name: pod.meta.name,
                phase: PodPhase::Running,
                container_id: Some(handle.id),
                message: None,
            });
        }
        Err(e) => {
            warn!(pod = %pod.meta.name, error = %e, "failed to start pod");
            let _ = out_tx.send(AgentMessage::PodStatusUpdate {
                pod_name: pod.meta.name,
                phase: PodPhase::Failed,
                container_id: None,
                message: Some(e.to_string()),
            });
        }
    }
}
