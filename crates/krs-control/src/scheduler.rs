use std::collections::HashMap;

use krs_core::{now_millis, Node, NodeState, Pod, PodPhase, ResourceObject, Resources};
use krs_store::Store;
use tokio::sync::broadcast::error::RecvError;
use tracing::{debug, warn};

/// Pick the best Ready node for `pod` using capacity filtering + least-allocated scoring.
///
/// Pure function so it can be unit-tested and benchmarked directly without network I/O.
pub fn select_node(pod: &Pod, nodes: &[Node], existing_pods: &[Pod]) -> Option<String> {
    // Aggregate allocated resources per node.
    let mut used: HashMap<&str, Resources> = HashMap::with_capacity(nodes.len());
    for p in existing_pods {
        if !p.status.phase.is_active() {
            continue;
        }
        if let Some(ref node_name) = p.status.node_name {
            let entry = used.entry(node_name.as_str()).or_default();
            *entry = entry.add(&p.spec.resources);
        }
    }

    let mut best: Option<(&str, f64)> = None;

    for node in nodes {
        if node.state != NodeState::Ready {
            continue;
        }
        let alloc = used.get(node.meta.name.as_str()).copied().unwrap_or_default();
        let available = node.capacity.saturating_sub(&alloc);
        if !pod.spec.resources.fits_within(&available) {
            continue;
        }

        // Score: higher is better (more free headroom, averaged over CPU & memory).
        let cpu_free_ratio = if node.capacity.cpu_millis > 0 {
            let after = available.cpu_millis.saturating_sub(pod.spec.resources.cpu_millis);
            after as f64 / node.capacity.cpu_millis as f64
        } else {
            1.0
        };
        let mem_free_ratio = if node.capacity.memory_bytes > 0 {
            let after = available
                .memory_bytes
                .saturating_sub(pod.spec.resources.memory_bytes);
            after as f64 / node.capacity.memory_bytes as f64
        } else {
            1.0
        };
        let score = 0.5 * (cpu_free_ratio + mem_free_ratio);

        match best {
            Some((best_name, best_score)) => {
                if score > best_score + 1e-9
                    || ((score - best_score).abs() <= 1e-9 && node.meta.name.as_str() < best_name)
                {
                    best = Some((node.meta.name.as_str(), score));
                }
            }
            None => best = Some((node.meta.name.as_str(), score)),
        }
    }

    best.map(|(name, _)| name.to_string())
}

/// Try to schedule all currently pending pods once. Returns number of pods bound.
pub fn schedule_pending_once(store: &Store) -> usize {
    let nodes = store.list_nodes();
    if nodes.is_empty() {
        return 0;
    }
    let mut pods = store.list_pods();
    let mut bound = 0usize;

    let pending_indices: Vec<usize> = pods
        .iter()
        .enumerate()
        .filter(|(_, p)| p.status.phase == PodPhase::Pending && p.status.node_name.is_none())
        .map(|(i, _)| i)
        .collect();

    for idx in pending_indices {
        let pod_name = pods[idx].meta.name.clone();
        if let Some(target_node) = select_node(&pods[idx], &nodes, &pods) {
            let now = now_millis();
            match store.update_pod(&pod_name, |p| {
                if p.status.phase != PodPhase::Pending || p.status.node_name.is_some() {
                    return false;
                }
                p.status.node_name = Some(target_node.clone());
                p.status.phase = PodPhase::Scheduled;
                p.status.scheduled_at_ms = Some(now);
                p.status.updated_at_ms = now;
                p.status.message = None;
                true
            }) {
                Ok(Some(updated)) => {
                    debug!(pod = %pod_name, node = %target_node, "scheduled pod");
                    pods[idx] = updated;
                    bound += 1;
                }
                Ok(None) => {}
                Err(e) => warn!(pod = %pod_name, error = %e, "failed to bind pod"),
            }
        }
    }

    bound
}

/// Event-driven scheduler loop. Wakes immediately on any Pod or Node event.
pub async fn run_scheduler(store: Store) {
    let (_replay, mut rx) = store.watch_from(store.current_revision());
    let _ = schedule_pending_once(&store);

    loop {
        match rx.recv().await {
            Ok(ev) => {
                let should_run = match ev.object {
                    ResourceObject::Pod(p) => {
                        p.status.phase == PodPhase::Pending && p.status.node_name.is_none()
                    }
                    ResourceObject::Node(n) => n.state == NodeState::Ready,
                    ResourceObject::Deployment(_) | ResourceObject::Service(_) => false,
                };
                if should_run {
                    let _ = schedule_pending_once(&store);
                }
            }
            Err(RecvError::Lagged(_)) => {
                let _ = schedule_pending_once(&store);
            }
            Err(RecvError::Closed) => break,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use krs_core::PodSpec;

    #[test]
    fn spreads_pods_across_ready_nodes() {
        let n1 = Node::new("n1", "127.0.0.1:1", Resources::new(4000, 4096));
        let n2 = Node::new("n2", "127.0.0.1:2", Resources::new(4000, 4096));
        let spec = PodSpec {
            resources: Resources::new(1000, 512),
            ..Default::default()
        };

        let mut p1 = Pod::new("p1", spec.clone());
        let chosen1 = select_node(&p1, &[n1.clone(), n2.clone()], &[]).unwrap();
        assert_eq!(chosen1, "n1");
        p1.status.node_name = Some(chosen1);
        p1.status.phase = PodPhase::Scheduled;

        let p2 = Pod::new("p2", spec.clone());
        let chosen2 = select_node(&p2, &[n1, n2], &[p1]).unwrap();
        assert_eq!(chosen2, "n2");
    }

    #[test]
    fn respects_capacity_and_ready_state() {
        let mut n1 = Node::new("n1", "127.0.0.1:1", Resources::new(500, 512));
        n1.state = NodeState::Ready;
        let mut n2 = Node::new("n2", "127.0.0.1:2", Resources::new(4000, 4096));
        n2.state = NodeState::NotReady;

        let big_pod = Pod::new(
            "big",
            PodSpec {
                resources: Resources::new(1000, 512),
                ..Default::default()
            },
        );
        assert!(select_node(&big_pod, &[n1, n2], &[]).is_none());
    }
}
