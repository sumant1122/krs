use std::collections::HashMap;
use std::time::Duration;

use krs_core::{
    now_millis, DeploymentStatus, NodeState, Pod, PodPhase, ResourceObject, SPEC_HASH_LABEL,
};
use krs_store::Store;
use parking_lot::Mutex;
use tokio::sync::broadcast::error::RecvError;
use tracing::{debug, info, warn};
use uuid::Uuid;

const BASE_BACKOFF_MS: u64 = 1_000;
const MAX_BACKOFF_MS: u64 = 30_000;

#[derive(Default, Clone, Copy)]
struct BackoffState {
    consecutive_failures: u32,
    next_retry_ms: u64,
    last_seen_failed_rev: u64,
}

#[derive(Default)]
pub struct FailureBackoff {
    inner: Mutex<HashMap<String, BackoffState>>,
}

impl FailureBackoff {
    pub fn record_failure(&self, dep_name: &str, pod_rev: u64, now_ms: u64) {
        let mut map = self.inner.lock();
        let entry = map.entry(dep_name.to_string()).or_default();
        if pod_rev <= entry.last_seen_failed_rev {
            return;
        }
        entry.last_seen_failed_rev = pod_rev;
        entry.consecutive_failures = entry.consecutive_failures.saturating_add(1);
        let shift = (entry.consecutive_failures.saturating_sub(1)).min(5);
        let delay = (BASE_BACKOFF_MS.saturating_mul(1u64 << shift)).min(MAX_BACKOFF_MS);
        entry.next_retry_ms = now_ms.saturating_add(delay);
        debug!(deployment = %dep_name, failures = entry.consecutive_failures, delay_ms = delay, "backed off replacement pod creation");
    }

    pub fn record_healthy(&self, dep_name: &str) {
        let mut map = self.inner.lock();
        if let Some(entry) = map.get_mut(dep_name) {
            entry.consecutive_failures = 0;
            entry.next_retry_ms = 0;
        }
    }

    pub fn can_create(&self, dep_name: &str, now_ms: u64) -> bool {
        let map = self.inner.lock();
        match map.get(dep_name) {
            Some(entry) => now_ms >= entry.next_retry_ms,
            None => true,
        }
    }

    pub fn clear(&self, dep_name: &str) {
        self.inner.lock().remove(dep_name);
    }
}

/// Reconcile a single deployment's active pods to match `dep.replicas`.
pub fn reconcile_deployment(store: &Store, dep_name: &str) {
    reconcile_deployment_with_backoff(store, dep_name, None);
}

pub fn reconcile_deployment_with_backoff(
    store: &Store,
    dep_name: &str,
    backoff: Option<&FailureBackoff>,
) {
    let Some(dep) = store.get_deployment(dep_name) else {
        // Deployment deleted: garbage-collect owned pods.
        for pod in store.list_pods() {
            if pod.meta.owner_deployment.as_deref() == Some(dep_name) {
                let _ = store.delete_pod(&pod.meta.name);
            }
        }
        if let Some(b) = backoff {
            b.clear(dep_name);
        }
        return;
    };

    let all_owned: Vec<Pod> = store
        .list_pods()
        .into_iter()
        .filter(|p| p.meta.owner_deployment.as_deref() == Some(dep_name))
        .collect();

    let now = now_millis();

    if let Some(b) = backoff {
        if all_owned.iter().any(|p| p.status.phase == PodPhase::Running) {
            b.record_healthy(dep_name);
        } else if let Some(max_failed_rev) = all_owned
            .iter()
            .filter(|p| p.status.phase == PodPhase::Failed)
            .map(|p| p.meta.revision)
            .max()
        {
            b.record_failure(dep_name, max_failed_rev, now);
        }
    }

    let mut active: Vec<Pod> = all_owned
        .iter()
        .filter(|p| p.status.phase.is_active())
        .cloned()
        .collect();
    active.sort_by(|a, b| a.meta.created_at_ms.cmp(&b.meta.created_at_ms));

    let desired_hash = dep.template.spec_hash();
    let desired = dep.replicas as usize;

    let spawn_one = |store: &Store| {
        let suffix = &Uuid::new_v4().to_string()[..8];
        let mut pod = Pod::new(format!("{dep_name}-{suffix}"), dep.template.clone());
        pod.meta.owner_deployment = Some(dep_name.to_string());
        for (k, v) in &dep.meta.labels {
            pod.meta.labels.insert(k.clone(), v.clone());
        }
        pod.meta
            .labels
            .insert(SPEC_HASH_LABEL.to_string(), desired_hash.clone());
        if let Err(e) = store.put_pod(pod) {
            warn!(deployment = %dep_name, error = %e, "failed to create pod");
        }
    };

    let current = active.len();
    let allowed = backoff.map(|b| b.can_create(dep_name, now)).unwrap_or(true);

    if current < desired {
        if allowed {
            for _ in 0..(desired - current) {
                spawn_one(store);
            }
        }
    } else if current > desired {
        // Prefer deleting outdated pods first when scaling down / completing a rollout.
        let outdated_active: Vec<&Pod> = active
            .iter()
            .filter(|p| p.meta.labels.get(SPEC_HASH_LABEL).map(String::as_str) != Some(&desired_hash))
            .collect();
        let up_to_date_ready = active
            .iter()
            .filter(|p| {
                p.meta.labels.get(SPEC_HASH_LABEL).map(String::as_str) == Some(&desired_hash)
                    && p.status.phase == PodPhase::Running
                    && p.status.ready
            })
            .count();

        if !outdated_active.is_empty() && current == desired + 1 && up_to_date_ready == 0 {
            // Surge pod is still starting up — wait for it to become Ready before evicting an old pod.
        } else {
            let to_delete = current - desired;
            let mut deleted = 0usize;
            for pod in outdated_active.iter().rev() {
                if deleted >= to_delete {
                    break;
                }
                if let Err(e) = store.delete_pod(&pod.meta.name) {
                    warn!(deployment = %dep_name, pod = %pod.meta.name, error = %e, "failed to delete pod");
                }
                deleted += 1;
            }
            if deleted < to_delete {
                for pod in active.iter().rev() {
                    if deleted >= to_delete {
                        break;
                    }
                    if pod.meta.labels.get(SPEC_HASH_LABEL).map(String::as_str) == Some(&desired_hash) {
                        if let Err(e) = store.delete_pod(&pod.meta.name) {
                            warn!(deployment = %dep_name, pod = %pod.meta.name, error = %e, "failed to delete pod");
                        }
                        deleted += 1;
                    }
                }
            }
        }
    } else if desired > 0 && allowed {
        // current == desired: check for outdated pods and perform a 1-surge rolling update.
        let has_outdated = active
            .iter()
            .any(|p| p.meta.labels.get(SPEC_HASH_LABEL).map(String::as_str) != Some(&desired_hash));
        if has_outdated {
            info!(deployment = %dep_name, new_hash = %desired_hash, "rolling update: spawning surge pod");
            spawn_one(store);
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
            .filter(|p| p.status.phase == PodPhase::Running && p.status.ready)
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

pub fn reconcile_all_deployments(store: &Store, backoff: Option<&FailureBackoff>) {
    for dep in store.list_deployments() {
        reconcile_deployment_with_backoff(store, &dep.meta.name, backoff);
    }
}

/// Event-driven Deployment controller with exponential failure backoff.
pub async fn run_deployment_controller(store: Store) {
    let backoff = FailureBackoff::default();
    let (_replay, mut rx) = store.watch_from(store.current_revision());
    reconcile_all_deployments(&store, Some(&backoff));

    // Periodic tick so backed-off deployments retry once their timer expires.
    let mut tick = tokio::time::interval(Duration::from_secs(1));

    loop {
        tokio::select! {
            _ = tick.tick() => {
                reconcile_all_deployments(&store, Some(&backoff));
            }
            ev = rx.recv() => match ev {
                Ok(ev) => match ev.object {
                    ResourceObject::Deployment(d) => {
                        reconcile_deployment_with_backoff(&store, &d.meta.name, Some(&backoff));
                    }
                    ResourceObject::Pod(p) => {
                        if let Some(owner) = p.meta.owner_deployment {
                            reconcile_deployment_with_backoff(&store, &owner, Some(&backoff));
                        }
                    }
                    ResourceObject::Node(_) | ResourceObject::Service(_) => {}
                },
                Err(RecvError::Lagged(_)) => {
                    reconcile_all_deployments(&store, Some(&backoff));
                }
                Err(RecvError::Closed) => break,
            }
        }
    }
}

/// Check node heartbeats once, flipping expired nodes to NotReady and rescheduling their pods.
pub fn check_node_leases_once(store: &Store, lease_timeout_ms: u64) -> usize {
    let now = now_millis();
    let mut evicted_pods = 0usize;

    for mut node in store.list_nodes() {
        if node.state == NodeState::Ready
            && now.saturating_sub(node.last_heartbeat_ms) > lease_timeout_ms
        {
            warn!(node = %node.meta.name, "node lease expired; marking NotReady");
            node.state = NodeState::NotReady;
            let _ = store.put_node(node.clone());

            for pod in store.list_pods_on_node(&node.meta.name) {
                if pod.status.phase.is_active() {
                    if let Ok(Some(_)) = store.update_pod(&pod.meta.name, |p| {
                        p.status.node_name = None;
                        p.status.container_id = None;
                        p.status.pod_ip = None;
                        p.status.ready = false;
                        p.status.phase = PodPhase::Pending;
                        p.status.message =
                            Some(format!("rescheduled from expired node {}", node.meta.name));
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
pub async fn run_node_lease_controller(
    store: Store,
    lease_timeout: Duration,
    check_interval: Duration,
) {
    let timeout_ms = lease_timeout.as_millis() as u64;
    let mut ticker = tokio::time::interval(check_interval);
    loop {
        ticker.tick().await;
        let _ = check_node_leases_once(&store, timeout_ms);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn failure_backoff_exponential_and_reset() {
        let backoff = FailureBackoff::default();
        assert!(backoff.can_create("web", 0));

        backoff.record_failure("web", 1, 1_000);
        assert!(!backoff.can_create("web", 1_500));
        assert!(backoff.can_create("web", 2_000));

        // Same revision is ignored (idempotent).
        backoff.record_failure("web", 1, 2_000);
        assert!(backoff.can_create("web", 2_000));

        // Second failure backs off 2s.
        backoff.record_failure("web", 2, 2_000);
        assert!(!backoff.can_create("web", 3_500));
        assert!(backoff.can_create("web", 4_000));

        backoff.record_healthy("web");
        assert!(backoff.can_create("web", 0));
    }

    #[test]
    fn rolling_update_replaces_outdated_pods_zero_downtime() {
        use krs_core::{Deployment, PodSpec};

        let store = Store::in_memory();
        let dep = Deployment::new(
            "api",
            1,
            PodSpec {
                image: "nginx:1.26".into(),
                ..Default::default()
            },
        );
        store.put_deployment(dep).unwrap();
        reconcile_deployment(&store, "api");

        let pods = store.list_pods();
        assert_eq!(pods.len(), 1);
        let old_name = pods[0].meta.name.clone();
        store
            .update_pod(&old_name, |p| {
                p.status.phase = PodPhase::Running;
                p.status.ready = true;
                true
            })
            .unwrap();

        // Update deployment image -> triggers surge pod.
        store
            .update_deployment("api", |d| {
                d.template.image = "nginx:alpine".into();
                true
            })
            .unwrap();
        reconcile_deployment(&store, "api");

        let pods = store.list_pods();
        assert_eq!(pods.len(), 2, "surge pod should be created alongside old pod");
        let new_name = pods
            .iter()
            .find(|p| p.meta.name != old_name)
            .unwrap()
            .meta
            .name
            .clone();

        // Before new pod is ready, old pod stays alive.
        reconcile_deployment(&store, "api");
        assert!(store.get_pod(&old_name).is_some());

        // Once new pod is Running + Ready, old pod is removed.
        store
            .update_pod(&new_name, |p| {
                p.status.phase = PodPhase::Running;
                p.status.ready = true;
                true
            })
            .unwrap();
        reconcile_deployment(&store, "api");

        let final_pods = store.list_pods();
        assert_eq!(final_pods.len(), 1);
        assert_eq!(final_pods[0].meta.name, new_name);
        assert_eq!(final_pods[0].spec.image, "nginx:alpine");
    }
}
