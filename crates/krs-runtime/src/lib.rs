use std::collections::HashMap;
use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use krs_core::{KrsError, PodSpec, Result};
use parking_lot::Mutex;
use tokio::process::{Child, Command};
use uuid::Uuid;

pub mod oci;

#[cfg(all(feature = "nucleus", target_os = "linux"))]
pub mod nucleus;
#[cfg(all(feature = "nucleus", target_os = "linux"))]
pub use nucleus::NucleusRuntime;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ContainerHandle {
    pub id: String,
    pub pid: Option<u32>,
    pub ip: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExecOutput {
    pub exit_code: i32,
    pub stdout: String,
    pub stderr: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ContainerState {
    Running,
    Exited(i32),
    Stopped,
    Unknown,
}

#[derive(Debug, Clone)]
pub struct ContainerSummary {
    pub id: String,
    pub pod_uid: String,
    pub state: ContainerState,
}

/// Pluggable container runtime abstraction.
///
/// Ships with:
/// - `MockRuntime`: instant in-memory simulation for fast dev and benchmarking.
/// - `ProcessRuntime`: spawns real OS processes (works natively on macOS and Linux).
/// - `NucleusRuntime` (`--features nucleus`, Linux): embeds `nucleus-core` in-process.
#[async_trait]
pub trait ContainerRuntime: Send + Sync {
    async fn start(&self, pod_uid: &str, spec: &PodSpec) -> Result<ContainerHandle>;
    async fn stop(&self, id: &str, grace_period: Duration) -> Result<()>;
    async fn status(&self, id: &str) -> Result<ContainerState>;
    async fn list(&self) -> Result<Vec<ContainerSummary>>;

    async fn logs(&self, id: &str, _tail_lines: usize) -> Result<String> {
        Err(KrsError::Runtime(format!(
            "logs not supported by this runtime for container '{id}'"
        )))
    }

    async fn exec(&self, id: &str, _command: &[String]) -> Result<ExecOutput> {
        Err(KrsError::Runtime(format!(
            "exec not supported by this runtime for container '{id}'"
        )))
    }
}

// ---------------------------------------------------------------------------
// MockRuntime (Simulated)
// ---------------------------------------------------------------------------

struct MockEntry {
    pod_uid: String,
    state: ContainerState,
}

#[derive(Clone, Default)]
pub struct MockRuntime {
    entries: Arc<Mutex<HashMap<String, MockEntry>>>,
}

impl MockRuntime {
    pub fn new() -> Self {
        Self::default()
    }
}

#[async_trait]
impl ContainerRuntime for MockRuntime {
    async fn start(&self, pod_uid: &str, _spec: &PodSpec) -> Result<ContainerHandle> {
        let id = format!("sim-{}", &Uuid::new_v4().to_string()[..12]);
        self.entries.lock().insert(
            id.clone(),
            MockEntry {
                pod_uid: pod_uid.to_string(),
                state: ContainerState::Running,
            },
        );
        Ok(ContainerHandle {
            id,
            pid: None,
            ip: Some("127.0.0.1".to_string()),
        })
    }

    async fn stop(&self, id: &str, _grace_period: Duration) -> Result<()> {
        let mut guard = self.entries.lock();
        guard.remove(id);
        Ok(())
    }

    async fn status(&self, id: &str) -> Result<ContainerState> {
        Ok(self
            .entries
            .lock()
            .get(id)
            .map(|e| e.state)
            .unwrap_or(ContainerState::Unknown))
    }

    async fn list(&self) -> Result<Vec<ContainerSummary>> {
        Ok(self
            .entries
            .lock()
            .iter()
            .map(|(id, e)| ContainerSummary {
                id: id.clone(),
                pod_uid: e.pod_uid.clone(),
                state: e.state,
            })
            .collect())
    }
}

// ---------------------------------------------------------------------------
// ProcessRuntime (Real local OS processes)
// ---------------------------------------------------------------------------

struct ProcessEntry {
    pod_uid: String,
    child: Option<Child>,
    last_state: ContainerState,
}

#[derive(Clone, Default)]
pub struct ProcessRuntime {
    entries: Arc<Mutex<HashMap<String, ProcessEntry>>>,
}

impl ProcessRuntime {
    pub fn new() -> Self {
        Self::default()
    }

    fn resolve_command(spec: &PodSpec) -> (String, Vec<String>) {
        if let Some((cmd, rest)) = spec.command.split_first() {
            let mut args = rest.to_vec();
            args.extend(spec.args.iter().cloned());
            (cmd.clone(), args)
        } else {
            // Default lightweight placeholder process if no command is supplied
            // (useful when testing image-only manifests on macOS without a container engine).
            ("sh".to_string(), vec!["-c".to_string(), "sleep 3600".to_string()])
        }
    }
}

#[async_trait]
impl ContainerRuntime for ProcessRuntime {
    async fn start(&self, pod_uid: &str, spec: &PodSpec) -> Result<ContainerHandle> {
        let (program, args) = Self::resolve_command(spec);
        let mut cmd = Command::new(&program);
        cmd.args(&args)
            .envs(&spec.env)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .kill_on_drop(true);

        let child = cmd
            .spawn()
            .map_err(|e| KrsError::Runtime(format!("spawn '{program}': {e}")))?;
        let pid = child.id();
        let id = format!("proc-{}", &Uuid::new_v4().to_string()[..12]);

        self.entries.lock().insert(
            id.clone(),
            ProcessEntry {
                pod_uid: pod_uid.to_string(),
                child: Some(child),
                last_state: ContainerState::Running,
            },
        );
        Ok(ContainerHandle {
            id,
            pid,
            ip: Some("127.0.0.1".to_string()),
        })
    }

    async fn stop(&self, id: &str, _grace_period: Duration) -> Result<()> {
        let maybe_child = {
            let mut guard = self.entries.lock();
            guard.remove(id).and_then(|e| e.child)
        };
        if let Some(mut child) = maybe_child {
            let _ = child.start_kill();
            let _ = tokio::time::timeout(Duration::from_secs(2), child.wait()).await;
        }
        Ok(())
    }

    async fn status(&self, id: &str) -> Result<ContainerState> {
        let mut guard = self.entries.lock();
        let Some(entry) = guard.get_mut(id) else {
            return Ok(ContainerState::Unknown);
        };
        if let Some(child) = entry.child.as_mut() {
            match child.try_wait() {
                Ok(Some(status)) => {
                    let code = status.code().unwrap_or(-1);
                    entry.last_state = ContainerState::Exited(code);
                    entry.child = None;
                }
                Ok(None) => {
                    entry.last_state = ContainerState::Running;
                }
                Err(_) => {
                    entry.last_state = ContainerState::Unknown;
                }
            }
        }
        Ok(entry.last_state)
    }

    async fn list(&self) -> Result<Vec<ContainerSummary>> {
        let mut guard = self.entries.lock();
        let mut out = Vec::with_capacity(guard.len());
        for (id, entry) in guard.iter_mut() {
            if let Some(child) = entry.child.as_mut() {
                if let Ok(Some(status)) = child.try_wait() {
                    entry.last_state = ContainerState::Exited(status.code().unwrap_or(-1));
                    entry.child = None;
                }
            }
            out.push(ContainerSummary {
                id: id.clone(),
                pod_uid: entry.pod_uid.clone(),
                state: entry.last_state,
            });
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn mock_runtime_lifecycle() {
        let rt = MockRuntime::new();
        let h = rt.start("pod-1", &PodSpec::default()).await.unwrap();
        assert_eq!(rt.status(&h.id).await.unwrap(), ContainerState::Running);
        assert_eq!(rt.list().await.unwrap().len(), 1);
        rt.stop(&h.id, Duration::from_secs(1)).await.unwrap();
        assert_eq!(rt.status(&h.id).await.unwrap(), ContainerState::Unknown);
    }

    #[tokio::test]
    async fn process_runtime_lifecycle() {
        let rt = ProcessRuntime::new();
        let spec = PodSpec {
            command: vec!["sleep".into()],
            args: vec!["30".into()],
            ..Default::default()
        };
        let h = rt.start("pod-2", &spec).await.unwrap();
        assert!(h.pid.is_some());
        assert_eq!(rt.status(&h.id).await.unwrap(), ContainerState::Running);
        rt.stop(&h.id, Duration::from_secs(1)).await.unwrap();
        assert_eq!(rt.status(&h.id).await.unwrap(), ContainerState::Unknown);
    }
}
