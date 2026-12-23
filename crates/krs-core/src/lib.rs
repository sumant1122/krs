use std::collections::BTreeMap;
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use thiserror::Error;
use uuid::Uuid;

pub fn now_millis() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

pub fn new_uid() -> String {
    Uuid::new_v4().to_string()
}

#[derive(Debug, Error)]
pub enum KrsError {
    #[error("not found: {0}")]
    NotFound(String),
    #[error("already exists: {0}")]
    AlreadyExists(String),
    #[error("invalid manifest or spec: {0}")]
    Invalid(String),
    #[error("storage error: {0}")]
    Storage(String),
    #[error("runtime error: {0}")]
    Runtime(String),
    #[error("network/protocol error: {0}")]
    Protocol(String),
}

pub type Result<T> = std::result::Result<T, KrsError>;

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct ResourceMeta {
    pub name: String,
    #[serde(default = "new_uid")]
    pub uid: String,
    #[serde(default)]
    pub revision: u64,
    #[serde(default)]
    pub labels: BTreeMap<String, String>,
    #[serde(default)]
    pub owner_deployment: Option<String>,
    #[serde(default = "now_millis")]
    pub created_at_ms: u64,
}

impl ResourceMeta {
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            uid: new_uid(),
            revision: 0,
            labels: BTreeMap::new(),
            owner_deployment: None,
            created_at_ms: now_millis(),
        }
    }
}

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct Resources {
    /// CPU in millicores (1000 = 1 core).
    #[serde(default)]
    pub cpu_millis: u64,
    /// Memory in bytes.
    #[serde(default)]
    pub memory_bytes: u64,
}

impl Resources {
    pub const fn new(cpu_millis: u64, memory_bytes: u64) -> Self {
        Self {
            cpu_millis,
            memory_bytes,
        }
    }

    pub fn fits_within(&self, available: &Resources) -> bool {
        self.cpu_millis <= available.cpu_millis && self.memory_bytes <= available.memory_bytes
    }

    pub fn saturating_sub(&self, other: &Resources) -> Resources {
        Resources {
            cpu_millis: self.cpu_millis.saturating_sub(other.cpu_millis),
            memory_bytes: self.memory_bytes.saturating_sub(other.memory_bytes),
        }
    }

    pub fn add(&self, other: &Resources) -> Resources {
        Resources {
            cpu_millis: self.cpu_millis.saturating_add(other.cpu_millis),
            memory_bytes: self.memory_bytes.saturating_add(other.memory_bytes),
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub enum NodeState {
    Ready,
    NotReady,
}

impl Default for NodeState {
    fn default() -> Self {
        Self::Ready
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Node {
    pub meta: ResourceMeta,
    pub address: String,
    pub capacity: Resources,
    pub state: NodeState,
    pub last_heartbeat_ms: u64,
}

impl Node {
    pub fn new(name: impl Into<String>, address: impl Into<String>, capacity: Resources) -> Self {
        Self {
            meta: ResourceMeta::new(name),
            address: address.into(),
            capacity,
            state: NodeState::Ready,
            last_heartbeat_ms: now_millis(),
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub enum RestartPolicy {
    Always,
    OnFailure,
    Never,
}

impl Default for RestartPolicy {
    fn default() -> Self {
        Self::Always
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct PortMapping {
    pub host_port: u16,
    pub container_port: u16,
    #[serde(default = "default_tcp")]
    pub protocol: String,
}

fn default_tcp() -> String {
    "tcp".to_string()
}

fn default_probe_interval() -> u64 {
    5
}

fn default_failure_threshold() -> u32 {
    3
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Probe {
    /// Optional HTTP GET URL (e.g. "http://127.0.0.1:8080/healthz").
    #[serde(default)]
    pub http_get: Option<String>,
    /// Optional TCP port on the container/pod IP to connect-check.
    #[serde(default)]
    pub tcp_port: Option<u16>,
    #[serde(default = "default_probe_interval")]
    pub interval_secs: u64,
    #[serde(default = "default_failure_threshold")]
    pub failure_threshold: u32,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct PodSpec {
    #[serde(default)]
    pub image: String,
    #[serde(default)]
    pub command: Vec<String>,
    #[serde(default)]
    pub args: Vec<String>,
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    #[serde(default)]
    pub ports: Vec<PortMapping>,
    /// Bind mounts / named volumes in `source:destination[:ro]` format.
    #[serde(default)]
    pub volumes: Vec<String>,
    #[serde(default)]
    pub resources: Resources,
    #[serde(default)]
    pub restart_policy: RestartPolicy,
    #[serde(default)]
    pub liveness_probe: Option<Probe>,
    #[serde(default)]
    pub readiness_probe: Option<Probe>,
}

impl PodSpec {
    /// Deterministic hex hash of this spec, used by `DeploymentController` to detect
    /// template changes and perform rolling updates.
    pub fn spec_hash(&self) -> String {
        use std::hash::{Hash, Hasher};
        let mut h = std::collections::hash_map::DefaultHasher::new();
        // FNV-1a-style deterministic mixing over fields in fixed order (BTreeMap is sorted).
        fn mix_str(h: &mut impl Hasher, s: &str) {
            s.len().hash(h);
            s.as_bytes().hash(h);
        }
        mix_str(&mut h, &self.image);
        self.command.len().hash(&mut h);
        for c in &self.command {
            mix_str(&mut h, c);
        }
        self.args.len().hash(&mut h);
        for a in &self.args {
            mix_str(&mut h, a);
        }
        self.env.len().hash(&mut h);
        for (k, v) in &self.env {
            mix_str(&mut h, k);
            mix_str(&mut h, v);
        }
        self.ports.len().hash(&mut h);
        for p in &self.ports {
            p.host_port.hash(&mut h);
            p.container_port.hash(&mut h);
            mix_str(&mut h, &p.protocol);
        }
        self.volumes.len().hash(&mut h);
        for v in &self.volumes {
            mix_str(&mut h, v);
        }
        self.resources.cpu_millis.hash(&mut h);
        self.resources.memory_bytes.hash(&mut h);
        format!("{:?}", self.restart_policy).hash(&mut h);
        format!("{:?}", self.liveness_probe).hash(&mut h);
        format!("{:?}", self.readiness_probe).hash(&mut h);
        format!("{:016x}", h.finish())
    }
}

pub const SPEC_HASH_LABEL: &str = "krs.spec_hash";

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub enum PodPhase {
    Pending,
    Scheduled,
    Running,
    Succeeded,
    Failed,
    Unknown,
}

impl Default for PodPhase {
    fn default() -> Self {
        Self::Pending
    }
}

impl PodPhase {
    pub fn is_active(&self) -> bool {
        matches!(self, PodPhase::Pending | PodPhase::Scheduled | PodPhase::Running)
    }

    pub fn is_terminal(&self) -> bool {
        matches!(self, PodPhase::Succeeded | PodPhase::Failed)
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct PodStatus {
    pub phase: PodPhase,
    #[serde(default)]
    pub ready: bool,
    #[serde(default)]
    pub restart_count: u32,
    #[serde(default)]
    pub pod_ip: Option<String>,
    #[serde(default)]
    pub node_name: Option<String>,
    #[serde(default)]
    pub container_id: Option<String>,
    #[serde(default)]
    pub message: Option<String>,
    #[serde(default)]
    pub scheduled_at_ms: Option<u64>,
    #[serde(default)]
    pub started_at_ms: Option<u64>,
    #[serde(default)]
    pub updated_at_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Pod {
    pub meta: ResourceMeta,
    pub spec: PodSpec,
    #[serde(default)]
    pub status: PodStatus,
}

impl Pod {
    pub fn new(name: impl Into<String>, spec: PodSpec) -> Self {
        Self {
            meta: ResourceMeta::new(name),
            spec,
            status: PodStatus {
                phase: PodPhase::Pending,
                updated_at_ms: now_millis(),
                ..Default::default()
            },
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct DeploymentStatus {
    pub replicas: u32,
    pub ready_replicas: u32,
    pub pending_replicas: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Deployment {
    pub meta: ResourceMeta,
    pub replicas: u32,
    pub template: PodSpec,
    #[serde(default)]
    pub status: DeploymentStatus,
}

impl Deployment {
    pub fn new(name: impl Into<String>, replicas: u32, template: PodSpec) -> Self {
        Self {
            meta: ResourceMeta::new(name),
            replicas,
            template,
            status: DeploymentStatus::default(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Service {
    pub meta: ResourceMeta,
    #[serde(default)]
    pub selector: BTreeMap<String, String>,
    /// Local port exposed by the control-plane lightweight L4 round-robin proxy.
    pub port: u16,
    /// Target port on backing Ready pods.
    pub target_port: u16,
}

impl Service {
    pub fn new(
        name: impl Into<String>,
        selector: BTreeMap<String, String>,
        port: u16,
        target_port: u16,
    ) -> Self {
        Self {
            meta: ResourceMeta::new(name),
            selector,
            port,
            target_port,
        }
    }

    pub fn matches_pod(&self, pod: &Pod) -> bool {
        if self.selector.is_empty() {
            return false;
        }
        self.selector
            .iter()
            .all(|(k, v)| pod.meta.labels.get(k) == Some(v))
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub enum ResourceKind {
    Node,
    Pod,
    Deployment,
    Service,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub enum EventKind {
    Added,
    Modified,
    Deleted,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", content = "data")]
pub enum ResourceObject {
    Node(Node),
    Pod(Pod),
    Deployment(Deployment),
    Service(Service),
}

impl ResourceObject {
    pub fn kind(&self) -> ResourceKind {
        match self {
            ResourceObject::Node(_) => ResourceKind::Node,
            ResourceObject::Pod(_) => ResourceKind::Pod,
            ResourceObject::Deployment(_) => ResourceKind::Deployment,
            ResourceObject::Service(_) => ResourceKind::Service,
        }
    }

    pub fn name(&self) -> &str {
        match self {
            ResourceObject::Node(n) => &n.meta.name,
            ResourceObject::Pod(p) => &p.meta.name,
            ResourceObject::Deployment(d) => &d.meta.name,
            ResourceObject::Service(s) => &s.meta.name,
        }
    }

    pub fn revision(&self) -> u64 {
        match self {
            ResourceObject::Node(n) => n.meta.revision,
            ResourceObject::Pod(p) => p.meta.revision,
            ResourceObject::Deployment(d) => d.meta.revision,
            ResourceObject::Service(s) => s.meta.revision,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WatchEvent {
    pub revision: u64,
    pub kind: EventKind,
    pub object: ResourceObject,
}

/// Declarative YAML/JSON manifest accepted by `krsctl apply -f`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind")]
pub enum Manifest {
    Pod {
        name: String,
        #[serde(default)]
        labels: BTreeMap<String, String>,
        spec: PodSpec,
    },
    Deployment {
        name: String,
        #[serde(default)]
        labels: BTreeMap<String, String>,
        replicas: u32,
        template: PodSpec,
    },
    Service {
        name: String,
        #[serde(default)]
        selector: BTreeMap<String, String>,
        port: u16,
        target_port: u16,
    },
}

/// Messages sent from `krs-agent` -> `krs-control` over the framed TCP stream.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum AgentMessage {
    Register {
        node_name: String,
        address: String,
        capacity: Resources,
    },
    Heartbeat {
        node_name: String,
        timestamp_ms: u64,
    },
    PodStatusUpdate {
        pod_name: String,
        phase: PodPhase,
        #[serde(default)]
        ready: Option<bool>,
        #[serde(default)]
        restart_count: Option<u32>,
        #[serde(default)]
        pod_ip: Option<String>,
        container_id: Option<String>,
        message: Option<String>,
    },
    LogsResponse {
        req_id: String,
        content: String,
        #[serde(default)]
        error: Option<String>,
    },
    ExecResponse {
        req_id: String,
        exit_code: i32,
        stdout: String,
        stderr: String,
        #[serde(default)]
        error: Option<String>,
    },
}

/// Messages pushed from `krs-control` -> `krs-agent`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum ControlMessage {
    Registered {
        node_name: String,
        heartbeat_interval_ms: u64,
    },
    /// Full or incremental desired assignment for this node.
    SyncPods {
        pods: Vec<Pod>,
    },
    AssignPod {
        pod: Pod,
    },
    RemovePod {
        pod_name: String,
    },
    GetLogs {
        req_id: String,
        pod_name: String,
        tail_lines: usize,
    },
    Exec {
        req_id: String,
        pod_name: String,
        command: Vec<String>,
    },
}
