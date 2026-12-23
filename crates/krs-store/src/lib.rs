use std::collections::{BTreeMap, VecDeque};
use std::path::Path;
use std::sync::Arc;

use krs_core::{
    Deployment, EventKind, KrsError, Node, Pod, ResourceObject, Result, Service, WatchEvent,
};
use parking_lot::RwLock;
use redb::{Database, ReadableTable, TableDefinition};
use tokio::sync::broadcast;

const NODES_TABLE: TableDefinition<&str, &[u8]> = TableDefinition::new("nodes");
const PODS_TABLE: TableDefinition<&str, &[u8]> = TableDefinition::new("pods");
const DEPLOYMENTS_TABLE: TableDefinition<&str, &[u8]> = TableDefinition::new("deployments");
const SERVICES_TABLE: TableDefinition<&str, &[u8]> = TableDefinition::new("services");
const META_TABLE: TableDefinition<&str, u64> = TableDefinition::new("meta");
const REV_KEY: &str = "revision";

const DEFAULT_RING_CAPACITY: usize = 4096;
const DEFAULT_BROADCAST_CAPACITY: usize = 4096;

#[derive(Default)]
struct InnerState {
    revision: u64,
    nodes: BTreeMap<String, Node>,
    pods: BTreeMap<String, Pod>,
    deployments: BTreeMap<String, Deployment>,
    services: BTreeMap<String, Service>,
    history: VecDeque<WatchEvent>,
}

/// Embedded, lock-light state store backed by an in-memory hot cache and
/// optional durable `redb` persistence.
///
/// Designed as a single-leader store for v0.1; callers depend on this concrete
/// type (or a future `StateStore` trait) so Raft consensus can be layered in later
/// without changing the scheduler or controllers.
#[derive(Clone)]
pub struct Store {
    inner: Arc<RwLock<InnerState>>,
    tx: broadcast::Sender<WatchEvent>,
    db: Option<Arc<Database>>,
    ring_capacity: usize,
}

impl Store {
    /// Ephemeral in-memory store for fast unit tests and benchmarks.
    pub fn in_memory() -> Self {
        let (tx, _) = broadcast::channel(DEFAULT_BROADCAST_CAPACITY);
        Self {
            inner: Arc::new(RwLock::new(InnerState::default())),
            tx,
            db: None,
            ring_capacity: DEFAULT_RING_CAPACITY,
        }
    }

    /// Persistent store backed by an embedded `redb` database file.
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        let db = Database::create(path.as_ref())
            .map_err(|e| KrsError::Storage(format!("open redb: {e}")))?;

        let mut state = InnerState::default();

        // Ensure tables exist and load existing state into the hot cache.
        {
            let write_txn = db
                .begin_write()
                .map_err(|e| KrsError::Storage(format!("begin init write: {e}")))?;
            {
                let _ = write_txn
                    .open_table(NODES_TABLE)
                    .map_err(|e| KrsError::Storage(e.to_string()))?;
                let _ = write_txn
                    .open_table(PODS_TABLE)
                    .map_err(|e| KrsError::Storage(e.to_string()))?;
                let _ = write_txn
                    .open_table(DEPLOYMENTS_TABLE)
                    .map_err(|e| KrsError::Storage(e.to_string()))?;
                let _ = write_txn
                    .open_table(SERVICES_TABLE)
                    .map_err(|e| KrsError::Storage(e.to_string()))?;
                let _ = write_txn
                    .open_table(META_TABLE)
                    .map_err(|e| KrsError::Storage(e.to_string()))?;
            }
            write_txn
                .commit()
                .map_err(|e| KrsError::Storage(e.to_string()))?;
        }

        {
            let read_txn = db
                .begin_read()
                .map_err(|e| KrsError::Storage(format!("begin read: {e}")))?;

            if let Ok(table) = read_txn.open_table(META_TABLE) {
                if let Some(rev) = table
                    .get(REV_KEY)
                    .map_err(|e| KrsError::Storage(e.to_string()))?
                {
                    state.revision = rev.value();
                }
            }

            let nodes = read_txn
                .open_table(NODES_TABLE)
                .map_err(|e| KrsError::Storage(e.to_string()))?;
            for entry in nodes.iter().map_err(|e| KrsError::Storage(e.to_string()))? {
                let (k, v) = entry.map_err(|e| KrsError::Storage(e.to_string()))?;
                let node: Node = serde_json::from_slice(v.value())
                    .map_err(|e| KrsError::Storage(format!("decode node: {e}")))?;
                state.nodes.insert(k.value().to_string(), node);
            }

            let pods = read_txn
                .open_table(PODS_TABLE)
                .map_err(|e| KrsError::Storage(e.to_string()))?;
            for entry in pods.iter().map_err(|e| KrsError::Storage(e.to_string()))? {
                let (k, v) = entry.map_err(|e| KrsError::Storage(e.to_string()))?;
                let pod: Pod = serde_json::from_slice(v.value())
                    .map_err(|e| KrsError::Storage(format!("decode pod: {e}")))?;
                state.pods.insert(k.value().to_string(), pod);
            }

            let deps = read_txn
                .open_table(DEPLOYMENTS_TABLE)
                .map_err(|e| KrsError::Storage(e.to_string()))?;
            for entry in deps.iter().map_err(|e| KrsError::Storage(e.to_string()))? {
                let (k, v) = entry.map_err(|e| KrsError::Storage(e.to_string()))?;
                let dep: Deployment = serde_json::from_slice(v.value())
                    .map_err(|e| KrsError::Storage(format!("decode deployment: {e}")))?;
                state.deployments.insert(k.value().to_string(), dep);
            }

            let svcs = read_txn
                .open_table(SERVICES_TABLE)
                .map_err(|e| KrsError::Storage(e.to_string()))?;
            for entry in svcs.iter().map_err(|e| KrsError::Storage(e.to_string()))? {
                let (k, v) = entry.map_err(|e| KrsError::Storage(e.to_string()))?;
                let svc: Service = serde_json::from_slice(v.value())
                    .map_err(|e| KrsError::Storage(format!("decode service: {e}")))?;
                state.services.insert(k.value().to_string(), svc);
            }
        }

        let (tx, _) = broadcast::channel(DEFAULT_BROADCAST_CAPACITY);
        Ok(Self {
            inner: Arc::new(RwLock::new(state)),
            tx,
            db: Some(Arc::new(db)),
            ring_capacity: DEFAULT_RING_CAPACITY,
        })
    }

    pub fn current_revision(&self) -> u64 {
        self.inner.read().revision
    }

    /// Subscribe to live watch events. Returns `(replay_events, receiver)`.
    /// Any events with `revision > since_revision` still in the ring buffer are
    /// returned in order for catch-up without missing transitions.
    pub fn watch_from(&self, since_revision: u64) -> (Vec<WatchEvent>, broadcast::Receiver<WatchEvent>) {
        let rx = self.tx.subscribe();
        let replay = {
            let guard = self.inner.read();
            guard
                .history
                .iter()
                .filter(|ev| ev.revision > since_revision)
                .cloned()
                .collect()
        };
        (replay, rx)
    }

    fn persist_put(
        &self,
        table_def: TableDefinition<&str, &[u8]>,
        key: &str,
        bytes: &[u8],
        rev: u64,
    ) -> Result<()> {
        let Some(db) = &self.db else {
            return Ok(());
        };
        let txn = db
            .begin_write()
            .map_err(|e| KrsError::Storage(e.to_string()))?;
        {
            let mut table = txn
                .open_table(table_def)
                .map_err(|e| KrsError::Storage(e.to_string()))?;
            table
                .insert(key, bytes)
                .map_err(|e| KrsError::Storage(e.to_string()))?;
            let mut meta = txn
                .open_table(META_TABLE)
                .map_err(|e| KrsError::Storage(e.to_string()))?;
            meta.insert(REV_KEY, rev)
                .map_err(|e| KrsError::Storage(e.to_string()))?;
        }
        txn.commit()
            .map_err(|e| KrsError::Storage(e.to_string()))?;
        Ok(())
    }

    fn persist_delete(
        &self,
        table_def: TableDefinition<&str, &[u8]>,
        key: &str,
        rev: u64,
    ) -> Result<()> {
        let Some(db) = &self.db else {
            return Ok(());
        };
        let txn = db
            .begin_write()
            .map_err(|e| KrsError::Storage(e.to_string()))?;
        {
            let mut table = txn
                .open_table(table_def)
                .map_err(|e| KrsError::Storage(e.to_string()))?;
            table
                .remove(key)
                .map_err(|e| KrsError::Storage(e.to_string()))?;
            let mut meta = txn
                .open_table(META_TABLE)
                .map_err(|e| KrsError::Storage(e.to_string()))?;
            meta.insert(REV_KEY, rev)
                .map_err(|e| KrsError::Storage(e.to_string()))?;
        }
        txn.commit()
            .map_err(|e| KrsError::Storage(e.to_string()))?;
        Ok(())
    }

    fn record_event(&self, state: &mut InnerState, ev: WatchEvent) {
        if state.history.len() >= self.ring_capacity {
            state.history.pop_front();
        }
        state.history.push_back(ev.clone());
        let _ = self.tx.send(ev);
    }

    // ---- Nodes ----

    pub fn put_node(&self, mut node: Node) -> Result<Node> {
        let event = {
            let mut guard = self.inner.write();
            guard.revision += 1;
            let rev = guard.revision;
            node.meta.revision = rev;
            let kind = if guard.nodes.contains_key(&node.meta.name) {
                EventKind::Modified
            } else {
                EventKind::Added
            };
            if self.db.is_some() {
                let bytes = serde_json::to_vec(&node)
                    .map_err(|e| KrsError::Storage(e.to_string()))?;
                self.persist_put(NODES_TABLE, &node.meta.name, &bytes, rev)?;
            }
            guard.nodes.insert(node.meta.name.clone(), node.clone());
            let ev = WatchEvent {
                revision: rev,
                kind,
                object: ResourceObject::Node(node.clone()),
            };
            self.record_event(&mut guard, ev.clone());
            ev
        };
        let _ = event;
        Ok(node)
    }

    pub fn get_node(&self, name: &str) -> Option<Node> {
        self.inner.read().nodes.get(name).cloned()
    }

    pub fn list_nodes(&self) -> Vec<Node> {
        self.inner.read().nodes.values().cloned().collect()
    }

    pub fn delete_node(&self, name: &str) -> Result<Option<Node>> {
        let mut guard = self.inner.write();
        let Some(removed) = guard.nodes.remove(name) else {
            return Ok(None);
        };
        guard.revision += 1;
        let rev = guard.revision;
        if self.db.is_some() {
            self.persist_delete(NODES_TABLE, name, rev)?;
        }
        self.record_event(
            &mut guard,
            WatchEvent {
                revision: rev,
                kind: EventKind::Deleted,
                object: ResourceObject::Node(removed.clone()),
            },
        );
        Ok(Some(removed))
    }

    // ---- Pods ----

    pub fn put_pod(&self, mut pod: Pod) -> Result<Pod> {
        let mut guard = self.inner.write();
        guard.revision += 1;
        let rev = guard.revision;
        pod.meta.revision = rev;
        let kind = if guard.pods.contains_key(&pod.meta.name) {
            EventKind::Modified
        } else {
            EventKind::Added
        };
        if self.db.is_some() {
            let bytes =
                serde_json::to_vec(&pod).map_err(|e| KrsError::Storage(e.to_string()))?;
            self.persist_put(PODS_TABLE, &pod.meta.name, &bytes, rev)?;
        }
        guard.pods.insert(pod.meta.name.clone(), pod.clone());
        self.record_event(
            &mut guard,
            WatchEvent {
                revision: rev,
                kind,
                object: ResourceObject::Pod(pod.clone()),
            },
        );
        Ok(pod)
    }

    /// Atomically update a pod in place under the write lock.
    /// Returns `Ok(None)` if the pod does not exist or if `f` returns `false` (no-op).
    pub fn update_pod<F>(&self, name: &str, f: F) -> Result<Option<Pod>>
    where
        F: FnOnce(&mut Pod) -> bool,
    {
        let mut guard = self.inner.write();
        let Some(existing) = guard.pods.get(name).cloned() else {
            return Ok(None);
        };
        let mut updated = existing;
        if !f(&mut updated) {
            return Ok(None);
        }
        guard.revision += 1;
        let rev = guard.revision;
        updated.meta.revision = rev;
        if self.db.is_some() {
            let bytes = serde_json::to_vec(&updated)
                .map_err(|e| KrsError::Storage(e.to_string()))?;
            self.persist_put(PODS_TABLE, name, &bytes, rev)?;
        }
        guard.pods.insert(name.to_string(), updated.clone());
        self.record_event(
            &mut guard,
            WatchEvent {
                revision: rev,
                kind: EventKind::Modified,
                object: ResourceObject::Pod(updated.clone()),
            },
        );
        Ok(Some(updated))
    }

    pub fn get_pod(&self, name: &str) -> Option<Pod> {
        self.inner.read().pods.get(name).cloned()
    }

    pub fn list_pods(&self) -> Vec<Pod> {
        self.inner.read().pods.values().cloned().collect()
    }

    pub fn list_pods_on_node(&self, node_name: &str) -> Vec<Pod> {
        self.inner
            .read()
            .pods
            .values()
            .filter(|p| p.status.node_name.as_deref() == Some(node_name))
            .cloned()
            .collect()
    }

    pub fn delete_pod(&self, name: &str) -> Result<Option<Pod>> {
        let mut guard = self.inner.write();
        let Some(removed) = guard.pods.remove(name) else {
            return Ok(None);
        };
        guard.revision += 1;
        let rev = guard.revision;
        if self.db.is_some() {
            self.persist_delete(PODS_TABLE, name, rev)?;
        }
        self.record_event(
            &mut guard,
            WatchEvent {
                revision: rev,
                kind: EventKind::Deleted,
                object: ResourceObject::Pod(removed.clone()),
            },
        );
        Ok(Some(removed))
    }

    // ---- Deployments ----

    pub fn put_deployment(&self, mut dep: Deployment) -> Result<Deployment> {
        let mut guard = self.inner.write();
        guard.revision += 1;
        let rev = guard.revision;
        dep.meta.revision = rev;
        let kind = if guard.deployments.contains_key(&dep.meta.name) {
            EventKind::Modified
        } else {
            EventKind::Added
        };
        if self.db.is_some() {
            let bytes =
                serde_json::to_vec(&dep).map_err(|e| KrsError::Storage(e.to_string()))?;
            self.persist_put(DEPLOYMENTS_TABLE, &dep.meta.name, &bytes, rev)?;
        }
        guard
            .deployments
            .insert(dep.meta.name.clone(), dep.clone());
        self.record_event(
            &mut guard,
            WatchEvent {
                revision: rev,
                kind,
                object: ResourceObject::Deployment(dep.clone()),
            },
        );
        Ok(dep)
    }

    pub fn update_deployment<F>(&self, name: &str, f: F) -> Result<Option<Deployment>>
    where
        F: FnOnce(&mut Deployment) -> bool,
    {
        let mut guard = self.inner.write();
        let Some(mut updated) = guard.deployments.get(name).cloned() else {
            return Ok(None);
        };
        if !f(&mut updated) {
            return Ok(None);
        }
        guard.revision += 1;
        let rev = guard.revision;
        updated.meta.revision = rev;
        if self.db.is_some() {
            let bytes = serde_json::to_vec(&updated)
                .map_err(|e| KrsError::Storage(e.to_string()))?;
            self.persist_put(DEPLOYMENTS_TABLE, name, &bytes, rev)?;
        }
        guard.deployments.insert(name.to_string(), updated.clone());
        self.record_event(
            &mut guard,
            WatchEvent {
                revision: rev,
                kind: EventKind::Modified,
                object: ResourceObject::Deployment(updated.clone()),
            },
        );
        Ok(Some(updated))
    }

    pub fn get_deployment(&self, name: &str) -> Option<Deployment> {
        self.inner.read().deployments.get(name).cloned()
    }

    pub fn list_deployments(&self) -> Vec<Deployment> {
        self.inner.read().deployments.values().cloned().collect()
    }

    pub fn delete_deployment(&self, name: &str) -> Result<Option<Deployment>> {
        let mut guard = self.inner.write();
        let Some(removed) = guard.deployments.remove(name) else {
            return Ok(None);
        };
        guard.revision += 1;
        let rev = guard.revision;
        if self.db.is_some() {
            self.persist_delete(DEPLOYMENTS_TABLE, name, rev)?;
        }
        self.record_event(
            &mut guard,
            WatchEvent {
                revision: rev,
                kind: EventKind::Deleted,
                object: ResourceObject::Deployment(removed.clone()),
            },
        );
        Ok(Some(removed))
    }

    // ---- Services ----

    pub fn put_service(&self, mut svc: Service) -> Result<Service> {
        let mut guard = self.inner.write();
        guard.revision += 1;
        let rev = guard.revision;
        svc.meta.revision = rev;
        let kind = if guard.services.contains_key(&svc.meta.name) {
            EventKind::Modified
        } else {
            EventKind::Added
        };
        if self.db.is_some() {
            let bytes =
                serde_json::to_vec(&svc).map_err(|e| KrsError::Storage(e.to_string()))?;
            self.persist_put(SERVICES_TABLE, &svc.meta.name, &bytes, rev)?;
        }
        guard.services.insert(svc.meta.name.clone(), svc.clone());
        self.record_event(
            &mut guard,
            WatchEvent {
                revision: rev,
                kind,
                object: ResourceObject::Service(svc.clone()),
            },
        );
        Ok(svc)
    }

    pub fn get_service(&self, name: &str) -> Option<Service> {
        self.inner.read().services.get(name).cloned()
    }

    pub fn list_services(&self) -> Vec<Service> {
        self.inner.read().services.values().cloned().collect()
    }

    pub fn delete_service(&self, name: &str) -> Result<Option<Service>> {
        let mut guard = self.inner.write();
        let Some(removed) = guard.services.remove(name) else {
            return Ok(None);
        };
        guard.revision += 1;
        let rev = guard.revision;
        if self.db.is_some() {
            self.persist_delete(SERVICES_TABLE, name, rev)?;
        }
        self.record_event(
            &mut guard,
            WatchEvent {
                revision: rev,
                kind: EventKind::Deleted,
                object: ResourceObject::Service(removed.clone()),
            },
        );
        Ok(Some(removed))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use krs_core::{PodSpec, Resources};

    #[test]
    fn revision_and_watch_replay() {
        let store = Store::in_memory();
        let p1 = store.put_pod(Pod::new("p1", PodSpec::default())).unwrap();
        let p2 = store.put_pod(Pod::new("p2", PodSpec::default())).unwrap();
        assert_eq!(p1.meta.revision, 1);
        assert_eq!(p2.meta.revision, 2);

        let (replay, _rx) = store.watch_from(1);
        assert_eq!(replay.len(), 1);
        assert_eq!(replay[0].revision, 2);
        assert_eq!(replay[0].object.name(), "p2");
    }

    #[test]
    fn persistence_round_trip() {
        let dir = std::env::temp_dir().join(format!("krs-store-test-{}", krs_core::new_uid()));
        std::fs::create_dir_all(&dir).unwrap();
        let db_path = dir.join("state.redb");

        {
            let store = Store::open(&db_path).unwrap();
            store
                .put_node(Node::new("node-1", "127.0.0.1:9001", Resources::new(4000, 4_000_000_000)))
                .unwrap();
            store.put_pod(Pod::new("web-0", PodSpec::default())).unwrap();
            store
                .put_deployment(Deployment::new("web", 3, PodSpec::default()))
                .unwrap();
        }

        {
            let reopened = Store::open(&db_path).unwrap();
            assert_eq!(reopened.current_revision(), 3);
            assert!(reopened.get_node("node-1").is_some());
            assert!(reopened.get_pod("web-0").is_some());
            assert_eq!(reopened.get_deployment("web").unwrap().replicas, 3);
        }

        let _ = std::fs::remove_dir_all(&dir);
    }
}
