use std::time::Duration;

use krs_core::{now_millis, DeploymentStatus, NodeState, Pod, PodPhase, ResourceObject};
use krs_store::Store;
use tokio::sync::broadcast::error::RecvError;
use tracing::{info, warn};
use uuid::Uuid;

/// Reconcile a single deployment's active pods to match `dep.replicas`.
pub fn reconcile_deployment(store: &Store, dep_name: &str) {
    let Some(dep) = store.get_deployment(dep_name) else {
        // Deployment deleted: garbage-collect owned pods.
        for pod in store.list_pods() {
            if pod.meta.owner_deployment.as_deref() == Some(dep_name) {
                let _ = store.delete_pod(&pod.meta.name);
            }
        }
        return;
    };

    let mut owned: Vec<Pod> = store
        .list_pods()
        .into_iter()
        .filter(|p| p.meta.owner_deployment.as_deref() == Some(dep_name) && p.status.phase.is_active())
        .collect();
    owned.sort_by(|a, b| a.meta.created_at_ms.cmp(&b.meta.created_at_ms));

    let desired = dep.replicas as usize;
    let current = owned.len();

    if current < desired {
        let to_create = desired - current;
        for _ in 0..to_create {
            let suffix = &Uuid::new_v4().to_string()[..8];
            let mut pod = Pod::new(format!("{dep_name}-{suffix}"), dep.template.clone());
            pod.meta.owner_deployment = Some(dep_name.to_string());
            for (k, v) in &dep.meta.labels {
                pod.meta.labels.insert(k.clone(), v.clone());
            }
            if let Err(e) = store.put_pod(pod) {
                warn!(deployment = %dep_name, error = %e, "failed to create pod");
            }
        }
    } else if current > desired {
        let to_delete = current - desired;
        for pod in owned.into_iter().rev().take(to_delete) {
            if let Err(e) = store.delete_pod(&pod.meta.name) {
                warn!(deployment = %dep_name, pod = %pod.meta.name, error = %e, "failed to delete pod");
            }
        }
    }

    // Recompute deployment status.
    let updated_owned: Vec<Pod> = store
        .list_pods()
        .into_iter()
        .filter(|p| p.meta.owner_deployment.as_deref() == Some(dep_name))
        .collect();

    let status = DeploymentStatus {
        replicas: updated_owned
            .iter()
            .filter(|p| p.status.phase.is_active())
            .count() as u32,
        ready_replicas: updated_owned
            .iter()
            .filter(|p| p.status.phase == PodPhase::Running)
            .count() as u32,
        pending_replicas: updated_owned
            .iter()
            .filter(|p| p.status.phase == PodPhase::Pending)
            .count() as u32,
    };

    let _ = store.update_deployment(dep_name, |d| {
        if d.status == status {
            return false;
        }
        d.status = status;
        true
    });
}

pub fn reconcile_all_deployments(store: &Store) {
    for dep in store.list_deployments() {
        reconcile_deployment(store, &dep.meta.name);
    }
}

/// Event-driven Deployment controller.
pub async fn run_deployment_controller(store: Store) {
    let (_replay, mut rx) = store.watch_from(store.current_revision());
    reconcile_all_deployments(&store);

    loop {
        match rx.recv().await {
            Ok(ev) => match ev.object {
                ResourceObject::Deployment(d) => {
                    reconcile_deployment(&store, &d.meta.name);
                }
                ResourceObject::Pod(p) => {
                    if let Some(owner) = p.meta.owner_deployment {
                        reconcile_deployment(&store, &owner);
                    }
                }
                ResourceObject::Node(_) => {}
            },
            Err(RecvError::Lagged(_)) => {
                reconcile_all_deployments(&store);
            }
            Err(RecvError::Closed) => break,
        }
    }
}

/// Check node heartbeats once, flipping expired nodes to NotReady and rescheduling their pods.
pub fn check_node_leases_once(store: &Store, lease_timeout_ms: u64) -> usize {
    let now = now_millis();
    let mut evicted_pods = 0usize;

    for mut node in store.list_nodes() {
        if node.state == NodeState::Ready && now.saturating_sub(node.last_heartbeat_ms) > lease_timeout_ms {
            warn!(node = %node.meta.name, "node lease expired; marking NotReady");
            node.state = NodeState::NotReady;
            let _ = store.put_node(node.clone());

            for pod in store.list_pods_on_node(&node.meta.name) {
                if pod.status.phase.is_active() {
                    if let Ok(Some(_)) = store.update_pod(&pod.meta.name, |p| {
                        p.status.node_name = None;
                        p.status.container_id = None;
                        p.status.phase = PodPhase::Pending;
                        p.status.message = Some(format!("rescheduled from expired node {}", node.meta.name));
                        p.status.updated_at_ms = now;
                        true
                    }) {
                        info!(pod = %pod.meta.name, from_node = %node.meta.name, "pod reset to Pending for reschedule");
                        evicted_pods += 1;
                    }
                }
            }
        }
    }

    evicted_pods
}

/// Periodic node lease monitor.
pub async fn run_node_lease_controller(store: Store, lease_timeout: Duration, check_interval: Duration) {
    let timeout_ms = lease_timeout.as_millis() as u64;
    let mut ticker = tokio::time::interval(check_interval);
    loop {
        ticker.tick().await;
        let _ = check_node_leases_once(&store, timeout_ms);
    }
}
