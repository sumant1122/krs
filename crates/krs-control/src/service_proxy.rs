use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use krs_core::{PodPhase, ResourceObject, Service};
use krs_store::Store;
use tokio::io::copy_bidirectional;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::broadcast::error::RecvError;
use tokio::task::JoinHandle;
use tracing::{info, warn};

/// Lightweight L4 TCP round-robin proxy for `Service` objects.
///
/// For each `Service` in the store, binds `127.0.0.1:<service.port>` and forwards
/// connections round-robin to matching `Running && ready` pods at `pod_ip:target_port`.
pub async fn run_service_proxy(store: Store) {
    let mut listeners: HashMap<String, (u16, JoinHandle<()>)> = HashMap::new();
    let (_replay, mut rx) = store.watch_from(store.current_revision());

    reconcile_listeners(&store, &mut listeners).await;

    loop {
        match rx.recv().await {
            Ok(ev) => {
                if matches!(ev.object, ResourceObject::Service(_)) {
                    reconcile_listeners(&store, &mut listeners).await;
                }
            }
            Err(RecvError::Lagged(_)) => {
                reconcile_listeners(&store, &mut listeners).await;
            }
            Err(RecvError::Closed) => break,
        }
    }

    for (_, (_, handle)) in listeners {
        handle.abort();
    }
}

async fn reconcile_listeners(
    store: &Store,
    listeners: &mut HashMap<String, (u16, JoinHandle<()>)>,
) {
    let services = store.list_services();
    let desired: HashMap<String, Service> = services
        .into_iter()
        .map(|s| (s.meta.name.clone(), s))
        .collect();

    // Stop removed or changed-port services.
    let to_remove: Vec<String> = listeners
        .iter()
        .filter(|(name, (port, _))| desired.get(*name).map(|s| s.port) != Some(*port))
        .map(|(name, _)| name.clone())
        .collect();
    for name in to_remove {
        if let Some((_, handle)) = listeners.remove(&name) {
            handle.abort();
            info!(service = %name, "stopped service proxy");
        }
    }

    // Start new services.
    for (name, svc) in desired {
        if listeners.contains_key(&name) {
            continue;
        }
        let bind_addr = format!("127.0.0.1:{}", svc.port);
        match TcpListener::bind(&bind_addr).await {
            Ok(listener) => {
                info!(service = %name, addr = %bind_addr, target_port = svc.target_port, "started service proxy");
                let store_clone = store.clone();
                let svc_name = name.clone();
                let handle = tokio::spawn(async move {
                    serve_service(listener, store_clone, svc_name).await;
                });
                listeners.insert(name, (svc.port, handle));
            }
            Err(e) => {
                warn!(service = %name, addr = %bind_addr, error = %e, "failed to bind service proxy");
            }
        }
    }
}

async fn serve_service(listener: TcpListener, store: Store, svc_name: String) {
    let counter = Arc::new(AtomicUsize::new(0));
    loop {
        let Ok((mut inbound, _peer)) = listener.accept().await else {
            break;
        };
        let Some(svc) = store.get_service(&svc_name) else {
            continue;
        };
        let backends: Vec<String> = store
            .list_pods()
            .into_iter()
            .filter(|p| {
                p.status.phase == PodPhase::Running
                    && p.status.ready
                    && svc.matches_pod(p)
                    && p.status.pod_ip.is_some()
            })
            .filter_map(|p| p.status.pod_ip.map(|ip| format!("{ip}:{}", svc.target_port)))
            .collect();

        if backends.is_empty() {
            continue;
        }

        let idx = counter.fetch_add(1, Ordering::Relaxed) % backends.len();
        let target = backends[idx].clone();

        tokio::spawn(async move {
            if let Ok(mut outbound) = TcpStream::connect(&target).await {
                let _ = copy_bidirectional(&mut inbound, &mut outbound).await;
            }
        });
    }
}
