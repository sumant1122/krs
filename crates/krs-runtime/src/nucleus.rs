use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use krs_core::{KrsError, PodSpec, Result};
use nucleus_core::{
    create_container, destroy_container, exec_command, get_container_state, get_nucleus_data_dir,
    get_nucleus_log_dir, is_container_alive, list_containers, parse_port_mapping, pull_image_with,
    resolve_image_path, start_container, stop_container, ContainerConfig, NetworkOptions,
    NetworkPolicy,
};
use parking_lot::Mutex;

use crate::oci::{ensure_oci_image, ImageDefaults};
use crate::{ContainerHandle, ContainerRuntime, ContainerState, ContainerSummary, ExecOutput};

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

    fn spec_to_config(
        name: String,
        local_image: String,
        defaults: &ImageDefaults,
        spec: &PodSpec,
    ) -> ContainerConfig {
        let mut command = Vec::new();
        if !spec.command.is_empty() {
            command.extend(spec.command.iter().cloned());
            command.extend(spec.args.iter().cloned());
        } else if !defaults.entrypoint.is_empty() || !defaults.cmd.is_empty() {
            command.extend(defaults.entrypoint.iter().cloned());
            if !spec.args.is_empty() {
                command.extend(spec.args.iter().cloned());
            } else {
                command.extend(defaults.cmd.iter().cloned());
            }
        } else {
            command = vec!["/bin/sh".into(), "-c".into(), "sleep 3600".into()];
        }

        // Start with image ENV defaults, then let PodSpec env override them.
        let mut env_map: std::collections::BTreeMap<String, String> =
            std::collections::BTreeMap::new();
        for kv in &defaults.env {
            if let Some((k, v)) = kv.split_once('=') {
                env_map.insert(k.to_string(), v.to_string());
            }
        }
        for (k, v) in &spec.env {
            env_map.insert(k.clone(), v.clone());
        }
        let env = env_map.into_iter().map(|(k, v)| format!("{k}={v}")).collect();

        let cpus = if spec.resources.cpu_millis > 0 {
            Some(spec.resources.cpu_millis as f64 / 1000.0)
        } else {
            None
        };

        let ports = spec
            .ports
            .iter()
            .filter_map(|p| {
                let raw = format!("{}:{}/{}", p.host_port, p.container_port, p.protocol);
                parse_port_mapping(&raw).ok()
            })
            .collect();

        // Ensure host directories exist for absolute bind-mount sources.
        for vol in &spec.volumes {
            if let Some((src, _)) = vol.split_once(':') {
                if src.starts_with('/') {
                    let _ = std::fs::create_dir_all(src);
                }
            }
        }

        ContainerConfig {
            name,
            image: local_image,
            command,
            env,
            workdir: defaults.working_dir.clone().filter(|s| !s.is_empty() && s != "/"),
            memory: Self::format_memory(spec.resources.memory_bytes),
            cpus,
            pids_limit: Some(128),
            rootless: false,
            readonly: false,
            network: NetworkPolicy::Open,
            network_options: NetworkOptions::default(),
            ip: None,
            ports,
            volumes: spec.volumes.clone(),
            created_at: 0,
        }
    }

    fn is_oci_ref(image: &str) -> bool {
        image.contains('/') || image.contains(':') || image.contains('@')
    }
}

#[async_trait]
impl ContainerRuntime for NucleusRuntime {
    async fn start(&self, pod_uid: &str, spec: &PodSpec) -> Result<ContainerHandle> {
        let name = Self::container_name(pod_uid);
        let raw_image = if spec.image.is_empty() {
            "alpine".to_string()
        } else {
            spec.image.clone()
        };

        // Resolve image: use OCI registry puller for Docker Hub / GHCR / tagged refs,
        // or Nucleus's built-in distro puller for bare names (falling back to OCI).
        let (local_image, defaults) = if Self::is_oci_ref(&raw_image) {
            let images_dir = get_nucleus_data_dir().join("images");
            let pulled = ensure_oci_image(&raw_image, &images_dir).await?;
            (pulled.local_name, pulled.defaults)
        } else if resolve_image_path(&raw_image).is_some() {
            (raw_image, ImageDefaults::default())
        } else {
            let img_clone = raw_image.clone();
            let built_in_ok = tokio::task::spawn_blocking(move || pull_image_with(&img_clone, false))
                .await
                .map_err(|e| KrsError::Runtime(format!("nucleus pull join error: {e}")))?
                .is_ok();
            if built_in_ok {
                (raw_image, ImageDefaults::default())
            } else {
                let images_dir = get_nucleus_data_dir().join("images");
                let pulled = ensure_oci_image(&raw_image, &images_dir).await?;
                (pulled.local_name, pulled.defaults)
            }
        };

        let config = Self::spec_to_config(name.clone(), local_image, &defaults, spec);
        let name_for_task = name.clone();

        let state = tokio::task::spawn_blocking(move || -> anyhow::Result<_> {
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
            ip: if state.ip.is_empty() {
                None
            } else {
                Some(state.ip)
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

    async fn logs(&self, id: &str, tail_lines: usize) -> Result<String> {
        let log_path = get_nucleus_log_dir().join(format!("{id}.log"));
        let content = tokio::fs::read_to_string(&log_path)
            .await
            .map_err(|e| KrsError::Runtime(format!("read log {}: {e}", log_path.display())))?;
        if tail_lines == 0 {
            return Ok(content);
        }
        let lines: Vec<&str> = content.lines().collect();
        let start = lines.len().saturating_sub(tail_lines);
        let mut out = lines[start..].join("\n");
        if !out.is_empty() {
            out.push('\n');
        }
        Ok(out)
    }

    async fn exec(&self, id: &str, command: &[String]) -> Result<ExecOutput> {
        let name = id.to_string();
        let cmd = command.to_vec();
        let res = tokio::task::spawn_blocking(move || {
            exec_command(&name, &cmd, &[], None, Some(30), Some(1024 * 1024))
        })
            .await
            .map_err(|e| KrsError::Runtime(format!("nucleus exec join error: {e}")))?
            .map_err(|e| KrsError::Runtime(format!("nucleus exec '{id}': {e:#}")))?;

        Ok(ExecOutput {
            exit_code: res.exit_code,
            stdout: res.stdout,
            stderr: res.stderr,
        })
    }
}
