use std::time::Instant;

use krs_control::scheduler::schedule_pending_once;
use krs_core::{Node, Pod, PodSpec, Resources};
use krs_store::Store;

fn main() {
    let store = Store::in_memory();
    let num_nodes = 50;
    let num_pods = 1_000;

    for i in 0..num_nodes {
        store
            .put_node(Node::new(
                format!("node-{i:02}"),
                format!("10.0.0.{i}:9090"),
                Resources::new(16_000, 32 * 1024 * 1024 * 1024),
            ))
            .unwrap();
    }

    for i in 0..num_pods {
        store
            .put_pod(Pod::new(
                format!("pod-{i:04}"),
                PodSpec {
                    image: "busybox".into(),
                    resources: Resources::new(100, 64 * 1024 * 1024),
                    ..Default::default()
                },
            ))
            .unwrap();
    }

    let start = Instant::now();
    let scheduled = schedule_pending_once(&store);
    let elapsed = start.elapsed();

    let pods_per_sec = scheduled as f64 / elapsed.as_secs_f64();
    println!(
        "Scheduled {scheduled}/{num_pods} pods across {num_nodes} nodes in {:.2?} ({pods_per_sec:.0} pods/sec)",
        elapsed
    );
}
