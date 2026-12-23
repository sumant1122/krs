use std::collections::HashMap;
use std::sync::Arc;

use krs_core::{
    now_millis, AgentMessage, ControlMessage, EventKind, Node, NodeState, PodPhase, ResourceObject,
};
use krs_store::Store;
use parking_lot::Mutex;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::broadcast::error::RecvError;
use tokio::sync::mpsc;
use tracing::{info, warn};

use crate::protocol::{read_frame, write_frame};

type AgentSender = mpsc::UnboundedSender<ControlMessage>;

#[derive(Clone, Default)]
pub struct AgentHub {
    senders: Arc<Mutex<HashMap<String, AgentSender>>>,
}

impl AgentHub {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn send_to(&self, node_name: &str, msg: ControlMessage) {
        if let Some(tx) = self.senders.lock().get(node_name) {
            let _ = tx.send(msg);
        }
    }

    fn register(&self, node_name: String, tx: AgentSender) {
        self.senders.lock().insert(node_name, tx);
    }

    fn unregister(&self, node_name: &str) {
        self.senders.lock().remove(node_name);
    }
}

/// Dispatch Pod watch events directly to connected worker agents (push-based).
pub async fn run_agent_dispatcher(store: Store, hub: AgentHub) {
    let (_replay, mut rx) = store.watch_from(store.current_revision());

    loop {
        match rx.recv().await {
            Ok(ev) => {
                if let ResourceObject::Pod(pod) = ev.object {
                    match ev.kind {
                        EventKind::Deleted => {
                            if let Some(node_name) = pod.status.node_name {
                                hub.send_to(
                                    &node_name,
                                    ControlMessage::RemovePod {
                                        pod_name: pod.meta.name,
                                    },
                                );
                            }
                        }
                        EventKind::Added | EventKind::Modified => {
                            if pod.status.phase == PodPhase::Scheduled {
                                if let Some(node_name) = pod.status.node_name.clone() {
                                    hub.send_to(&node_name, ControlMessage::AssignPod { pod });
                                }
                            }
                        }
                    }
                }
            }
            Err(RecvError::Lagged(_)) => {
                // Full resync of all connected nodes.
                let nodes: Vec<String> = hub.senders.lock().keys().cloned().collect();
                for node_name in nodes {
                    let pods = store
                        .list_pods_on_node(&node_name)
                        .into_iter()
                        .filter(|p| p.status.phase.is_active())
                        .collect();
                    hub.send_to(&node_name, ControlMessage::SyncPods { pods });
                }
            }
            Err(RecvError::Closed) => break,
        }
    }
}

pub async fn serve_agents(
    listener: TcpListener,
    store: Store,
    hub: AgentHub,
    heartbeat_interval_ms: u64,
) {
    loop {
        match listener.accept().await {
            Ok((stream, peer)) => {
                let store = store.clone();
                let hub = hub.clone();
                tokio::spawn(async move {
                    if let Err(e) =
                        handle_agent_connection(stream, store, hub, heartbeat_interval_ms).await
                    {
                        warn!(%peer, error = %e, "agent connection closed with error");
                    }
                });
            }
            Err(e) => {
                warn!(error = %e, "agent listener accept error");
            }
        }
    }
}

async fn handle_agent_connection(
    stream: TcpStream,
    store: Store,
    hub: AgentHub,
    heartbeat_interval_ms: u64,
) -> std::io::Result<()> {
    let _ = stream.set_nodelay(true);
    let (mut reader, mut writer) = stream.into_split();

    let Some(AgentMessage::Register {
        node_name,
        address,
        capacity,
    }) = read_frame::<_, AgentMessage>(&mut reader).await?
    else {
        return Ok(());
    };

    let mut node = Node::new(&node_name, address, capacity);
    node.state = NodeState::Ready;
    node.last_heartbeat_ms = now_millis();
    let _ = store.put_node(node);
    info!(node = %node_name, "agent registered");

    let (tx, mut rx) = mpsc::unbounded_channel::<ControlMessage>();
    hub.register(node_name.clone(), tx.clone());

    let _ = tx.send(ControlMessage::Registered {
        node_name: node_name.clone(),
        heartbeat_interval_ms,
    });

    // Push any already-assigned active pods immediately on (re)connect.
    let initial_pods = store
        .list_pods_on_node(&node_name)
        .into_iter()
        .filter(|p| p.status.phase.is_active())
        .collect();
    let _ = tx.send(ControlMessage::SyncPods { pods: initial_pods });

    let write_task = tokio::spawn(async move {
        while let Some(msg) = rx.recv().await {
            if write_frame(&mut writer, &msg).await.is_err() {
                break;
            }
        }
    });

    while let Ok(Some(msg)) = read_frame::<_, AgentMessage>(&mut reader).await {
        match msg {
            AgentMessage::Heartbeat {
                node_name: hb_node,
                timestamp_ms,
            } => {
                if let Some(mut existing) = store.get_node(&hb_node) {
                    existing.last_heartbeat_ms = now_millis().max(timestamp_ms);
                    existing.state = NodeState::Ready;
                    let _ = store.put_node(existing);
                }
            }
            AgentMessage::PodStatusUpdate {
                pod_name,
                phase,
                container_id,
                message,
            } => {
                let now = now_millis();
                let _ = store.update_pod(&pod_name, |p| {
                    // Only accept status updates if this node still owns the pod.
                    if p.status.node_name.as_deref() != Some(node_name.as_str()) {
                        return false;
                    }
                    p.status.phase = phase;
                    if container_id.is_some() {
                        p.status.container_id = container_id.clone();
                    }
                    if message.is_some() {
                        p.status.message = message.clone();
                    }
                    if phase == PodPhase::Running && p.status.started_at_ms.is_none() {
                        p.status.started_at_ms = Some(now);
                    }
                    p.status.updated_at_ms = now;
                    true
                });
            }
            AgentMessage::Register { .. } => {}
        }
    }

    hub.unregister(&node_name);
    write_task.abort();
    info!(node = %node_name, "agent disconnected");
    Ok(())
}
