use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use krs_core::{KrsError, PodSpec, Result};
use nucleus_core::{
    create_container, destroy_container, get_container_state, is_container_alive, list_containers,
    pull_image_with, resolve_image_path, start_container, stop_container, ContainerConfig,
    NetworkOptions, NetworkPolicy,
};
use parking_lot::Mutex;

use crate::{ContainerHandle, ContainerRuntime, ContainerState, ContainerSummary};

/// Handle `nucleus-core`'s `/proc/self/exe` re-exec subcommands (`internal-child`,
/// `internal-reaper`) when embedded directly inside a host daemon such as `krs-agent`.
///
/// Call this at the very start of `main()` before CLI argument parsing.
pub fn maybe_run_internal_subcommand() {
    let sub = std::env::args().nth(1);
    if matches!(sub.as_deref(), Some("internal-child") | Some("internal-reaper")) {
        if let Err(e) = nucleus_core::cli::run() {
            eprintln!("nucleus internal subcommand error: {e:#}");
            std::process::exit(1);
        }
        std::process::exit(0);
    }
}

/// Real Linux container runtime powered by `nucleus-core` (in-process, daemonless).
#[derive(Clone, Default)]
pub struct NucleusRuntime {
    /// Tracks container_name -> pod_uid for `list()` reporting.
    pod_uids: Arc<Mutex<HashMap<String, String>>>,
}

impl NucleusRuntime {
    pub fn new() -> Self {
        Self::default()
    }

    fn container_name(pod_uid: &str) -> String {
        let clean: String = pod_uid
            .chars()
            .filter(|c| c.is_ascii_alphanumeric() || *c == '-')
            .take(12)
            .collect();
        format!("krs-{clean}")
    }

    fn format_memory(memory_bytes: u64) -> String {
        if memory_bytes == 0 {
            return "256m".to_string();
        }
        let mib = (memory_bytes / (1024 * 1024)).max(16);
        format!("{mib}m")
    }

    fn spec_to_config(name: String, spec: &PodSpec) -> ContainerConfig {
        let image = if spec.image.is_empty() {
            "alpine".to_string()
        } else {
            spec.image.clone()
        };

        let mut command = spec.command.clone();
        command.extend(spec.args.iter().cloned());
        if command.is_empty() {
            command = vec!["/bin/sh".into(), "-c".into(), "sleep 3600".into()];
        }

        let env = spec.env.iter().map(|(k, v)| format!("{k}={v}")).collect();

        let cpus = if spec.resources.cpu_millis > 0 {
            Some(spec.resources.cpu_millis as f64 / 1000.0)
        } else {
            None
        };

        ContainerConfig {
            name,
            image,
            command,
            env,
            workdir: None,
            memory: Self::format_memory(spec.resources.memory_bytes),
            cpus,
            pids_limit: Some(128),
            rootless: false,
            readonly: false,
            network: NetworkPolicy::Open,
            network_options: NetworkOptions::default(),
            ip: None,
            ports: Vec::new(),
            volumes: Vec::new(),
            created_at: 0,
        }
    }
}

#[async_trait]
impl ContainerRuntime for NucleusRuntime {
    async fn start(&self, pod_uid: &str, spec: &PodSpec) -> Result<ContainerHandle> {
        let name = Self::container_name(pod_uid);
        let config = Self::spec_to_config(name.clone(), spec);
        let name_for_task = name.clone();

        let state = tokio::task::spawn_blocking(move || -> anyhow::Result<_> {
            // Auto-pull the image if Nucleus doesn't have it locally yet.
            if resolve_image_path(&config.image).is_none() {
                pull_image_with(&config.image, false)?;
            }
            // Ensure clean slate if a stale config with the same name exists.
            let _ = destroy_container(&name_for_task);
            create_container(&config)?;
            start_container(&name_for_task)
        })
        .await
        .map_err(|e| KrsError::Runtime(format!("nucleus join error: {e}")))?
        .map_err(|e| KrsError::Runtime(format!("nucleus start '{name}': {e:#}")))?;

        self.pod_uids
            .lock()
            .insert(name.clone(), pod_uid.to_string());

        Ok(ContainerHandle {
            id: name,
            pid: if state.pid > 0 {
                Some(state.pid as u32)
            } else {
                None
            },
        })
    }

    async fn stop(&self, id: &str, grace_period: Duration) -> Result<()> {
        let name = id.to_string();
        let timeout_secs = grace_period.as_secs().max(1);

        tokio::task::spawn_blocking(move || -> anyhow::Result<()> {
            if let Some(state) = get_container_state(&name)? {
                let _ = stop_container(&state, timeout_secs);
            }
            destroy_container(&name)?;
            Ok(())
        })
        .await
        .map_err(|e| KrsError::Runtime(format!("nucleus join error: {e}")))?
        .map_err(|e| KrsError::Runtime(format!("nucleus stop '{id}': {e:#}")))?;

        self.pod_uids.lock().remove(id);
        Ok(())
    }

    async fn status(&self, id: &str) -> Result<ContainerState> {
        let name = id.to_string();
        let state = tokio::task::spawn_blocking(move || get_container_state(&name))
            .await
            .map_err(|e| KrsError::Runtime(format!("nucleus join error: {e}")))?
            .map_err(|e| KrsError::Runtime(format!("nucleus status '{id}': {e:#}")))?;

        Ok(match state {
            Some(s) if is_container_alive(&s) => ContainerState::Running,
            Some(_) => ContainerState::Stopped,
            None => ContainerState::Unknown,
        })
    }

    async fn list(&self) -> Result<Vec<ContainerSummary>> {
        let containers = tokio::task::spawn_blocking(list_containers)
            .await
            .map_err(|e| KrsError::Runtime(format!("nucleus join error: {e}")))?
            .map_err(|e| KrsError::Runtime(format!("nucleus list: {e:#}")))?;

        let map = self.pod_uids.lock();
        Ok(containers
            .into_iter()
            .filter(|c| c.name.starts_with("krs-"))
            .map(|c| {
                let state = if is_container_alive(&c) {
                    ContainerState::Running
                } else {
                    ContainerState::Stopped
                };
                let pod_uid = map.get(&c.name).cloned().unwrap_or_else(|| c.name.clone());
                ContainerSummary {
                    id: c.name,
                    pod_uid,
                    state,
                }
            })
            .collect())
    }
}
