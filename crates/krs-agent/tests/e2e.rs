use std::sync::Arc;
use std::time::Duration;

use krs_agent::{run_agent, AgentConfig};
use krs_control::{start_control_plane, ControlPlaneConfig};
use krs_core::{Deployment, PodPhase, PodSpec, Resources};
use krs_runtime::MockRuntime;
use krs_store::Store;

async fn wait_until<F>(timeout: Duration, mut cond: F)
where
    F: FnMut() -> bool,
{
    let deadline = tokio::time::Instant::now() + timeout;
    while tokio::time::Instant::now() < deadline {
        if cond() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("condition not met within {timeout:?}");
}

#[tokio::test]
async fn deployment_scale_balance_and_failover() {
    let store = Store::in_memory();
    let cfg = ControlPlaneConfig {
        http_addr: "127.0.0.1:0".parse().unwrap(),
        agent_addr: "127.0.0.1:0".parse().unwrap(),
        heartbeat_interval: Duration::from_millis(200),
        lease_timeout: Duration::from_millis(700),
        lease_check_interval: Duration::from_millis(150),
    };
    let cp = start_control_plane(store.clone(), cfg).await.unwrap();

    let agent1 = tokio::spawn(run_agent(
        AgentConfig {
            node_name: "node-1".into(),
            control_addr: cp.agent_addr,
            capacity: Resources::new(4000, 4 * 1024 * 1024 * 1024),
        },
        Arc::new(MockRuntime::new()),
    ));
    let agent2 = tokio::spawn(run_agent(
        AgentConfig {
            node_name: "node-2".into(),
            control_addr: cp.agent_addr,
            capacity: Resources::new(4000, 4 * 1024 * 1024 * 1024),
        },
        Arc::new(MockRuntime::new()),
    ));

    wait_until(Duration::from_secs(3), || store.list_nodes().len() == 2).await;

    let dep = Deployment::new(
        "web",
        10,
        PodSpec {
            image: "nginx:alpine".into(),
            resources: Resources::new(100, 64 * 1024 * 1024),
            ..Default::default()
        },
    );
    store.put_deployment(dep).unwrap();

    wait_until(Duration::from_secs(3), || {
        let pods = store.list_pods();
        pods.len() == 10 && pods.iter().all(|p| p.status.phase == PodPhase::Running)
    })
    .await;

    let pods = store.list_pods();
    let on_n1 = pods
        .iter()
        .filter(|p| p.status.node_name.as_deref() == Some("node-1"))
        .count();
    let on_n2 = pods
        .iter()
        .filter(|p| p.status.node_name.as_deref() == Some("node-2"))
        .count();
    assert_eq!(on_n1, 5);
    assert_eq!(on_n2, 5);

    // Scale down to 4.
    store
        .update_deployment("web", |d| {
            d.replicas = 4;
            true
        })
        .unwrap();

    wait_until(Duration::from_secs(3), || store.list_pods().len() == 4).await;

    // Kill node-1 and verify all 4 pods migrate to node-2 and become Running again.
    agent1.abort();

    wait_until(Duration::from_secs(5), || {
        let pods = store.list_pods();
        pods.len() == 4
            && pods.iter().all(|p| {
                p.status.phase == PodPhase::Running
                    && p.status.node_name.as_deref() == Some("node-2")
            })
    })
    .await;

    agent2.abort();
    cp.shutdown();
}
