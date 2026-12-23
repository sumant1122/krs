use std::fs::{self, File};
use std::io::Cursor;
use std::path::{Component, Path, PathBuf};

use flate2::read::GzDecoder;
use krs_core::{KrsError, Result};
use oci_client::client::{ClientConfig, ClientProtocol};
use oci_client::manifest::{OciImageManifest, OciManifest};
use oci_client::secrets::RegistryAuth;
use oci_client::{Client, Reference};
use serde::{Deserialize, Serialize};
use tar::Archive;

/// Subset of the OCI image config (`config` field) needed to launch an app container.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ImageDefaults {
    #[serde(default)]
    pub entrypoint: Vec<String>,
    #[serde(default)]
    pub cmd: Vec<String>,
    #[serde(default)]
    pub env: Vec<String>,
    #[serde(default)]
    pub working_dir: Option<String>,
}

/// Result of ensuring an OCI image is unpacked locally.
#[derive(Debug, Clone)]
pub struct PulledImage {
    /// Directory name under `images_dir` (safe for `Nucleus` path resolution).
    pub local_name: String,
    /// Full path to the unpacked rootfs directory.
    pub rootfs_dir: PathBuf,
    /// Default entrypoint/cmd/env/workdir from the OCI image config.
    pub defaults: ImageDefaults,
}

/// Sanitize an image reference like `docker.io/library/nginx:alpine` into a
/// flat directory name safe for `Nucleus` (`docker.io_library_nginx_alpine`).
pub fn sanitize_image_name(image_ref: &str) -> String {
    let trimmed = image_ref.trim();
    trimmed
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '.' || c == '-' {
                c
            } else {
                '_'
            }
        })
        .collect()
}

/// Normalize a short image name (e.g. `nginx:alpine`, `busybox`) to a full OCI reference.
pub fn parse_reference(image: &str) -> Result<Reference> {
    let normalized = if !image.contains('/') {
        if image.contains(':') {
            format!("docker.io/library/{image}")
        } else {
            format!("docker.io/library/{image}:latest")
        }
    } else if !image.contains(':') && !image.contains('@') {
        format!("{image}:latest")
    } else {
        image.to_string()
    };

    normalized
        .parse::<Reference>()
        .map_err(|e| KrsError::Runtime(format!("invalid image reference '{image}': {e}")))
}

fn current_oci_arch() -> &'static str {
    match std::env::consts::ARCH {
        "aarch64" => "arm64",
        "x86_64" => "amd64",
        other => other,
    }
}

fn meta_path(images_dir: &Path, local_name: &str) -> PathBuf {
    images_dir
        .join(".krs-meta")
        .join(format!("{local_name}.json"))
}

fn load_cached_defaults(images_dir: &Path, local_name: &str) -> Option<ImageDefaults> {
    let data = fs::read_to_string(meta_path(images_dir, local_name)).ok()?;
    serde_json::from_str(&data).ok()
}

fn save_cached_defaults(
    images_dir: &Path,
    local_name: &str,
    defaults: &ImageDefaults,
) -> Result<()> {
    let dir = images_dir.join(".krs-meta");
    fs::create_dir_all(&dir).map_err(|e| KrsError::Runtime(format!("create meta dir: {e}")))?;
    let bytes = serde_json::to_vec_pretty(defaults)
        .map_err(|e| KrsError::Runtime(format!("serialize image defaults: {e}")))?;
    fs::write(meta_path(images_dir, local_name), bytes)
        .map_err(|e| KrsError::Runtime(format!("write image defaults: {e}")))?;
    Ok(())
}

/// Pull an OCI image (Docker Hub, GHCR, or any OCI registry) and unpack all layers
/// into `<images_dir>/<sanitized-name>`, returning its unpacked path and config defaults.
///
/// If the image directory and metadata cache already exist, returns immediately.
pub async fn ensure_oci_image(image: &str, images_dir: &Path) -> Result<PulledImage> {
    let local_name = sanitize_image_name(image);
    let rootfs_dir = images_dir.join(&local_name);

    if rootfs_dir.is_dir() {
        let defaults = load_cached_defaults(images_dir, &local_name).unwrap_or_default();
        return Ok(PulledImage {
            local_name,
            rootfs_dir,
            defaults,
        });
    }

    let reference = parse_reference(image)?;
    let arch = current_oci_arch();

    let client = Client::new(ClientConfig {
        protocol: ClientProtocol::Https,
        ..Default::default()
    });
    let auth = RegistryAuth::Anonymous;

    // 1. Pull manifest (resolve multi-arch index if needed).
    let (manifest, _digest) = client
        .pull_manifest(&reference, &auth)
        .await
        .map_err(|e| KrsError::Runtime(format!("pull manifest '{reference}': {e}")))?;

    let image_manifest: OciImageManifest = match manifest {
        OciManifest::Image(img) => img,
        OciManifest::ImageIndex(index) => {
            let desc = index
                .manifests
                .into_iter()
                .find(|m| {
                    m.platform
                        .as_ref()
                        .is_some_and(|p| p.os == "linux" && p.architecture == arch)
                })
                .ok_or_else(|| {
                    KrsError::Runtime(format!(
                        "image '{reference}' has no manifest for linux/{arch}"
                    ))
                })?;
            let child_ref = reference.clone_with_digest(desc.digest);
            let (child_manifest, _) = client
                .pull_manifest(&child_ref, &auth)
                .await
                .map_err(|e| KrsError::Runtime(format!("pull platform manifest '{child_ref}': {e}")))?;
            match child_manifest {
                OciManifest::Image(img) => img,
                OciManifest::ImageIndex(_) => {
                    return Err(KrsError::Runtime(format!(
                        "nested image index not supported for '{reference}'"
                    )));
                }
            }
        }
    };

    // 2. Pull image config blob for ENTRYPOINT / CMD / ENV / WorkingDir.
    let mut config_bytes = Vec::new();
    client
        .pull_blob(&reference, &image_manifest.config, &mut config_bytes)
        .await
        .map_err(|e| KrsError::Runtime(format!("pull image config '{reference}': {e}")))?;
    let defaults = extract_image_defaults(&config_bytes);

    // 3. Stage extraction into a hidden temp directory, then rename atomically.
    fs::create_dir_all(images_dir)
        .map_err(|e| KrsError::Runtime(format!("create images dir: {e}")))?;
    let tmp_dir = images_dir.join(format!(".tmp-{local_name}-{}", uuid::Uuid::new_v4()));
    fs::create_dir_all(&tmp_dir)
        .map_err(|e| KrsError::Runtime(format!("create tmp dir: {e}")))?;

    for (idx, layer) in image_manifest.layers.iter().enumerate() {
        let mut layer_bytes = Vec::new();
        if let Err(e) = client.pull_blob(&reference, layer, &mut layer_bytes).await {
            let _ = fs::remove_dir_all(&tmp_dir);
            return Err(KrsError::Runtime(format!(
                "pull layer {idx} for '{reference}': {e}"
            )));
        }

        let media_type = layer.media_type.as_str();
        let tmp_clone = tmp_dir.clone();
        let is_gzip = media_type.contains("gzip") || media_type.ends_with("+gzip")
            || (layer_bytes.len() >= 2 && layer_bytes[0] == 0x1f && layer_bytes[1] == 0x8b);

        let unpack_res = tokio::task::spawn_blocking(move || {
            unpack_layer(&tmp_clone, &layer_bytes, is_gzip)
        })
        .await
        .map_err(|e| KrsError::Runtime(format!("unpack join error: {e}")))?;

        if let Err(e) = unpack_res {
            let _ = fs::remove_dir_all(&tmp_dir);
            return Err(e);
        }
    }

    // Move into place (handle concurrent pull race gracefully).
    if rootfs_dir.exists() {
        let _ = fs::remove_dir_all(&tmp_dir);
    } else if let Err(e) = fs::rename(&tmp_dir, &rootfs_dir) {
        let _ = fs::remove_dir_all(&tmp_dir);
        return Err(KrsError::Runtime(format!(
            "finalize image dir '{}': {e}",
            rootfs_dir.display()
        )));
    }

    save_cached_defaults(images_dir, &local_name, &defaults)?;

    Ok(PulledImage {
        local_name,
        rootfs_dir,
        defaults,
    })
}

fn extract_image_defaults(config_bytes: &[u8]) -> ImageDefaults {
    let Ok(val) = serde_json::from_slice::<serde_json::Value>(config_bytes) else {
        return ImageDefaults::default();
    };
    let Some(cfg) = val.get("config") else {
        return ImageDefaults::default();
    };
    let to_vec = |key: &str| -> Vec<String> {
        cfg.get(key)
            .and_then(|v| v.as_array())
            .map(|arr| {
                arr.iter()
                    .filter_map(|item| item.as_str().map(String::from))
                    .collect()
            })
            .unwrap_or_default()
    };
    let working_dir = cfg
        .get("WorkingDir")
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty() && *s != "/")
        .map(String::from);

    ImageDefaults {
        entrypoint: to_vec("Entrypoint"),
        cmd: to_vec("Cmd"),
        env: to_vec("Env"),
        working_dir,
    }
}

/// Unpack a single OCI tar layer (gzip or uncompressed) into `dest`, applying
/// `.wh..wh..opq` (opaque directory) and `.wh.<name>` (deletion) whiteouts.
fn unpack_layer(dest: &Path, bytes: &[u8], is_gzip: bool) -> Result<()> {
    let reader: Box<dyn std::io::Read> = if is_gzip {
        Box::new(GzDecoder::new(Cursor::new(bytes)))
    } else {
        Box::new(Cursor::new(bytes))
    };

    let mut archive = Archive::new(reader);
    archive.set_preserve_permissions(true);
    archive.set_preserve_ownerships(false);
    archive.set_overwrite(true);

    let entries = archive
        .entries()
        .map_err(|e| KrsError::Runtime(format!("read tar entries: {e}")))?;

    for entry in entries {
        let mut entry = entry.map_err(|e| KrsError::Runtime(format!("read tar entry: {e}")))?;
        let raw_path = entry
            .path()
            .map_err(|e| KrsError::Runtime(format!("read entry path: {e}")))?
            .into_owned();

        // Sanitize: strip leading `/` and reject `..` traversal.
        let mut clean = PathBuf::new();
        for comp in raw_path.components() {
            match comp {
                Component::Normal(p) => clean.push(p),
                Component::CurDir => {}
                Component::RootDir => {}
                Component::ParentDir | Component::Prefix(_) => {
                    return Err(KrsError::Runtime(format!(
                        "unsafe path in image layer: {}",
                        raw_path.display()
                    )));
                }
            }
        }
        if clean.as_os_str().is_empty() {
            continue;
        }

        // Handle OCI whiteouts.
        if let Some(file_name) = clean.file_name().and_then(|n| n.to_str()) {
            let parent = clean.parent().map(|p| dest.join(p)).unwrap_or_else(|| dest.to_path_buf());
            if file_name == ".wh..wh..opq" {
                if let Ok(rd) = fs::read_dir(&parent) {
                    for child in rd.flatten() {
                        let p = child.path();
                        if p.is_dir() {
                            let _ = fs::remove_dir_all(&p);
                        } else {
                            let _ = fs::remove_file(&p);
                        }
                    }
                }
                continue;
            }
            if let Some(target_name) = file_name.strip_prefix(".wh.") {
                let target = parent.join(target_name);
                if target.is_dir() {
                    let _ = fs::remove_dir_all(&target);
                } else {
                    let _ = fs::remove_file(&target);
                }
                continue;
            }
        }

        let target = dest.join(&clean);
        if let Some(parent) = target.parent() {
            let _ = fs::create_dir_all(parent);
        }

        // Replace existing conflicting file/symlink before unpacking so tar doesn't error.
        if entry.header().entry_type().is_file() || entry.header().entry_type().is_symlink() {
            if let Ok(meta) = fs::symlink_metadata(&target) {
                if meta.is_dir() {
                    let _ = fs::remove_dir_all(&target);
                } else {
                    let _ = fs::remove_file(&target);
                }
            }
        }

        if let Err(e) = entry.unpack(&target) {
            // Fall back to copying regular files if special metadata fails.
            if entry.header().entry_type().is_file() {
                if let Ok(mut out) = File::create(&target) {
                    let _ = std::io::copy(&mut entry, &mut out);
                }
            } else {
                let _ = e;
            }
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sanitize_and_parse_references() {
        assert_eq!(sanitize_image_name("nginx:alpine"), "nginx_alpine");
        assert_eq!(
            sanitize_image_name("ghcr.io/foo/bar:1.2"),
            "ghcr.io_foo_bar_1.2"
        );
        let r = parse_reference("nginx:alpine").unwrap();
        assert_eq!(r.registry(), "docker.io");
        assert_eq!(r.repository(), "library/nginx");
        assert_eq!(r.tag(), Some("alpine"));

        let r2 = parse_reference("ghcr.io/org/app:v2").unwrap();
        assert_eq!(r2.registry(), "ghcr.io");
        assert_eq!(r2.repository(), "org/app");
        assert_eq!(r2.tag(), Some("v2"));
    }

    #[test]
    fn extract_defaults_from_config_json() {
        let json = br#"{
            "config": {
                "Entrypoint": ["/docker-entrypoint.sh"],
                "Cmd": ["nginx", "-g", "daemon off;"],
                "Env": ["PATH=/usr/local/sbin:/usr/bin", "NGINX_VERSION=1.27"],
                "WorkingDir": "/app"
            }
        }"#;
        let defs = extract_image_defaults(json);
        assert_eq!(defs.entrypoint, vec!["/docker-entrypoint.sh"]);
        assert_eq!(defs.cmd, vec!["nginx", "-g", "daemon off;"]);
        assert_eq!(defs.env.len(), 2);
        assert_eq!(defs.working_dir.as_deref(), Some("/app"));
    }
}
