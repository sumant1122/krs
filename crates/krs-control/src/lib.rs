pub mod agent_hub;
pub mod api;
pub mod controller;
pub mod protocol;
pub mod scheduler;
pub mod service_proxy;

use std::net::SocketAddr;
use std::time::Duration;

use agent_hub::{run_agent_dispatcher, serve_agents, AgentHub};
use api::build_router;
use controller::{run_deployment_controller, run_node_lease_controller};
use krs_store::Store;
use scheduler::run_scheduler;
use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use tracing::info;

#[derive(Debug, Clone)]
pub struct ControlPlaneConfig {
    pub http_addr: SocketAddr,
    pub agent_addr: SocketAddr,
    pub heartbeat_interval: Duration,
    pub lease_timeout: Duration,
    pub lease_check_interval: Duration,
}

impl Default for ControlPlaneConfig {
    fn default() -> Self {
        Self {
            http_addr: "127.0.0.1:8080".parse().unwrap(),
            agent_addr: "127.0.0.1:9090".parse().unwrap(),
            heartbeat_interval: Duration::from_secs(2),
            lease_timeout: Duration::from_secs(10),
            lease_check_interval: Duration::from_secs(2),
        }
    }
}

pub struct RunningControlPlane {
    pub http_addr: SocketAddr,
    pub agent_addr: SocketAddr,
    pub store: Store,
    tasks: Vec<JoinHandle<()>>,
}

impl RunningControlPlane {
    pub fn shutdown(self) {
        for t in self.tasks {
            t.abort();
        }
    }
}

/// Start all control-plane subsystems in one process using the supplied `Store`.
pub async fn start_control_plane(
    store: Store,
    cfg: ControlPlaneConfig,
) -> std::io::Result<RunningControlPlane> {
    let http_listener = TcpListener::bind(cfg.http_addr).await?;
    let http_addr = http_listener.local_addr()?;

    let agent_listener = TcpListener::bind(cfg.agent_addr).await?;
    let agent_addr = agent_listener.local_addr()?;

    let hub = AgentHub::new();

    let mut tasks = Vec::new();
    tasks.push(tokio::spawn(run_scheduler(store.clone())));
    tasks.push(tokio::spawn(run_deployment_controller(store.clone())));
    tasks.push(tokio::spawn(run_node_lease_controller(
        store.clone(),
        cfg.lease_timeout,
        cfg.lease_check_interval,
    )));
    tasks.push(tokio::spawn(run_agent_dispatcher(
        store.clone(),
        hub.clone(),
    )));
    tasks.push(tokio::spawn(service_proxy::run_service_proxy(
        store.clone(),
    )));
    tasks.push(tokio::spawn(serve_agents(
        agent_listener,
        store.clone(),
        hub.clone(),
        cfg.heartbeat_interval.as_millis() as u64,
    )));

    let router = build_router(store.clone(), hub);
    tasks.push(tokio::spawn(async move {
        if let Err(e) = axum::serve(http_listener, router).await {
            tracing::error!(error = %e, "HTTP API server exited");
        }
    }));

    info!(%http_addr, %agent_addr, "krs-control started");
    Ok(RunningControlPlane {
        http_addr,
        agent_addr,
        store,
        tasks,
    })
}
