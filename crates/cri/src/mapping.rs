use crate::pb;
use std::{
    collections::HashMap,
    path::{Component, Path, PathBuf},
};
use oci_systemd as core;
use tonic::Status;

pub type Result<T> = std::result::Result<T, Status>;
fn supported(ok: bool, what: &str) -> Result<()> {
    if !ok {
        return Err(Status::unimplemented(format!("unsupported {what}")));
    }
    Ok(())
}
pub fn require(value: bool, what: &str) -> Result<()> {
    if !value {
        return Err(Status::invalid_argument(what));
    }
    Ok(())
}
pub fn labels_match(actual: &HashMap<String, String>, want: &HashMap<String, String>) -> bool {
    want.iter().all(|(k, v)| actual.get(k) == Some(v))
}
fn id(parts: &[&str]) -> String {
    let seed = serde_json::to_vec(parts).expect("strings serialize");
    uuid::Uuid::new_v5(&uuid::Uuid::NAMESPACE_OID, &seed)
        .simple()
        .to_string()
}
fn path_is_absolute(p: &Path) -> bool {
    p.is_absolute() && p.components().all(|c| !matches!(c, Component::ParentDir))
}
fn single_line(v: &str) -> bool {
    !v.is_empty() && !v.chars().any(char::is_whitespace)
}
fn profile(v: Option<&pb::SecurityProfile>) -> Result<()> {
    supported(
        v.is_none_or(|v| v.profile_type == 0 && v.localhost_ref.is_empty()),
        "security profile",
    )
}
fn namespace(v: Option<&pb::NamespaceOption>, host: bool) -> Result<()> {
    let Some(x) = v else { return Ok(()) };
    supported(x.network == if host { 2 } else { 0 }, "network namespace")?;
    supported(
        x.pid == pb::NamespaceMode::Container as i32,
        "PID namespace (only a private PID namespace is supported)",
    )?;
    supported(
        x.ipc == pb::NamespaceMode::Pod as i32 && x.target_id.is_empty(),
        "IPC or target namespace",
    )?;
    supported(
        x.userns_options
            .as_ref()
            .is_none_or(|u| u.mode == 2 && u.uids.is_empty() && u.gids.is_empty()),
        "user namespace",
    )
}
fn pod_slice(parent: &str, uid: &str, default: &str) -> Result<Option<String>> {
    if parent.is_empty() || parent == default || parent.strip_prefix('/') == Some(default) {
        return Ok(None);
    }
    // systemd interprets dashes as slice hierarchy separators. Match both
    // the Pod UID and every directory so a caller cannot select a host slice.
    let pod = format!("pod{}", uid.replace('-', "_"));
    for class in ["", "burstable", "besteffort"] {
        let mut parts = vec!["kubepods.slice".to_string()];
        let stem = if class.is_empty() {
            "kubepods".to_string()
        } else {
            let stem = format!("kubepods-{class}");
            parts.push(format!("{stem}.slice"));
            stem
        };
        let leaf = format!("{stem}-{pod}.slice");
        parts.push(leaf.clone());
        if parent == leaf || parent == format!("/{}", parts.join("/")) {
            return Ok(Some(leaf));
        }
    }
    Err(Status::unimplemented(
        "runtime requires a kubelet systemd Pod cgroup under kubepods.slice",
    ))
}
pub fn sandbox_with_config(
    req: pb::RunPodSandboxRequest,
    config: &core::Config,
) -> Result<core::SandboxSpec> {
    let c = req
        .config
        .ok_or_else(|| Status::invalid_argument("missing sandbox config"))?;
    let m = c
        .metadata
        .ok_or_else(|| Status::invalid_argument("missing sandbox metadata"))?;
    require(
        !m.uid.is_empty() && !m.name.is_empty() && !m.namespace.is_empty(),
        "namespace, name and UID required",
    )?;
    supported(
        req.runtime_handler.is_empty() || req.runtime_handler == "systemd",
        "runtime handler",
    )?;
    supported(c.windows.is_none(), "Windows sandbox")?;
    let l = c.linux.unwrap_or_default();
    supported(l.sysctls.is_empty(), "sandbox sysctls")?;
    let cgroup_parent = pod_slice(&l.cgroup_parent, &m.uid, &config.slice)?;
    let sec = l.security_context.unwrap_or_default();
    supported(
        sec.supplemental_groups_policy == 0,
        "Strict supplementalGroupsPolicy",
    )?;
    let host = sec
        .namespace_options
        .as_ref()
        .is_some_and(|n| n.network == 2);
    supported(
        c.port_mappings.iter().all(|p| {
            p.host_port == 0
                || (host
                    && p.host_port == p.container_port
                    && (p.host_ip.is_empty() || p.host_ip == "0.0.0.0" || p.host_ip == "::"))
        }),
        "hostPort translation",
    )?;
    namespace(sec.namespace_options.as_ref(), host)?;
    supported(
        !sec.privileged && sec.selinux_options.is_none(),
        "privileged or SELinux sandbox",
    )?;
    profile(sec.seccomp.as_ref())?;
    profile(sec.apparmor.as_ref())?;
    let mut dns = Vec::new();
    if let Some(d) = c.dns_config {
        for ip in d.servers {
            require(ip.parse::<std::net::IpAddr>().is_ok(), "invalid nameserver")?;
            dns.push(format!("nameserver {ip}"));
        }
        for (key, list) in [("search", d.searches), ("options", d.options)] {
            require(
                list.iter().all(|v| single_line(v)),
                "invalid DNS configuration",
            )?;
            if !list.is_empty() {
                dns.push(format!("{key} {}", list.join(" ")))
            }
        }
    }
    let sandbox_id = id(&["sandbox", &m.uid, &m.attempt.to_string()]);
    let log_directory = if c.log_directory.is_empty() {
        config
            .state_dir
            .join("sandboxes")
            .join(&sandbox_id)
            .join("logs")
    } else {
        let path = PathBuf::from(c.log_directory);
        require(
            path_is_absolute(&path),
            "sandbox log directory must be absolute",
        )?;
        path
    };
    Ok(core::SandboxSpec {
        id: sandbox_id,
        uid: m.uid,
        cgroup_parent,
        name: m.name,
        namespace: m.namespace,
        attempt: m.attempt,
        hostname: c.hostname,
        host_network: host,
        dns,
        labels: c.labels,
        annotations: c.annotations,
        log_directory,
        runtime_handler: req.runtime_handler,
    })
}
// The runtime has no per-cgroup hugetlb limit API. An empty system-wide pool
// already enforces zero; a provisioned pool requires per-cgroup enforcement.
fn hugepages_unavailable() -> bool {
    let entries = match std::fs::read_dir("/sys/kernel/mm/hugepages") {
        Ok(entries) => entries,
        Err(e) => return e.kind() == std::io::ErrorKind::NotFound,
    };
    entries.into_iter().all(|entry| {
        let Ok(entry) = entry else { return false };
        ["nr_hugepages", "nr_overcommit_hugepages"]
            .iter()
            .all(|file| {
                std::fs::read_to_string(entry.path().join(file)).is_ok_and(|s| s.trim() == "0")
            })
    })
}
pub fn container(req: pb::ContainerConfig, s: &core::SandboxSpec) -> Result<core::ContainerSpec> {
    let m = req
        .metadata
        .ok_or_else(|| Status::invalid_argument("missing container metadata"))?;
    let image = req
        .image
        .ok_or_else(|| Status::invalid_argument("missing image"))?
        .image;
    require(
        !m.name.is_empty() && !image.is_empty(),
        "name and image required",
    )?;
    supported(
        req.windows.is_none()
            && req.devices.is_empty()
            && req.cdi_devices.is_empty()
            && req.stop_signal == 0
            && (!req.stdin_once || (req.stdin && !req.tty)),
        "devices, Windows, custom stop signal or stdinOnce without non-TTY stdin",
    )?;
    let container_id = id(&["container", &s.id, &m.name, &m.attempt.to_string()]);
    let log = if req.log_path.is_empty() {
        PathBuf::from(format!("{container_id}.log"))
    } else {
        PathBuf::from(req.log_path)
    };
    require(
        !log.as_os_str().is_empty() && log.components().all(|c| matches!(c, Component::Normal(_))),
        "invalid relative log_path",
    )?;
    let linux = req.linux.unwrap_or_default();
    let sec = linux.security_context.unwrap_or_default();
    supported(
        sec.supplemental_groups_policy == 0,
        "Strict supplementalGroupsPolicy",
    )?;
    namespace(sec.namespace_options.as_ref(), s.host_network)?;
    supported(
        !sec.privileged && sec.selinux_options.is_none() && sec.run_as_username.is_empty(),
        "container security context",
    )?;
    profile(sec.seccomp.as_ref())?;
    profile(sec.apparmor.as_ref())?;
    let caps = sec.capabilities.unwrap_or_default();
    supported(
        caps.add_capabilities
            .iter()
            .all(|c| c.eq_ignore_ascii_case("NET_BIND_SERVICE"))
            && caps.add_ambient_capabilities.is_empty()
            && caps
                .drop_capabilities
                .iter()
                .all(|c| c.eq_ignore_ascii_case("ALL")),
        "capability set",
    )?;
    let ids =
        |v: i64| u32::try_from(v).map_err(|_| Status::invalid_argument("invalid user/group ID"));
    let resources = linux.resources.unwrap_or_default();
    supported(
        resources.cpuset_cpus.is_empty()
            && resources.cpuset_mems.is_empty()
            && resources.memory_swap_limit_in_bytes <= 0,
        "cpuset or combined memory/swap limits",
    )?;
    if !resources.hugepage_limits.is_empty() {
        supported(
            resources.hugepage_limits.iter().all(|h| h.limit == 0) && hugepages_unavailable(),
            "hugepage limits on a host with a hugepage pool",
        )?;
    }
    let mut memory_swap_max = None;
    let mut oom_group = None;
    for (key, value) in &resources.unified {
        match key.as_str() {
            "memory.swap.max" => {
                memory_swap_max = Some(if value == "max" {
                    u64::MAX
                } else {
                    value
                        .parse()
                        .map_err(|_| Status::invalid_argument("invalid memory.swap.max"))?
                })
            }
            "memory.oom.group" => {
                oom_group = Some(match value.as_str() {
                    "0" => false,
                    "1" => true,
                    _ => return Err(Status::invalid_argument("invalid memory.oom.group")),
                })
            }
            _ => {
                return Err(Status::unimplemented(format!(
                    "unsupported cgroup setting {key}"
                )));
            }
        }
    }
    require(
        resources.cpu_period >= 0
            && resources.cpu_shares >= 0
            && (-1000..=1000).contains(&resources.oom_score_adj),
        "invalid CPU or OOM settings",
    )?;
    let quota = if resources.cpu_quota > 0 {
        let period = if resources.cpu_period > 0 {
            resources.cpu_period as u64
        } else {
            100_000
        };
        Some(
            u64::try_from(((resources.cpu_quota as u128) * 100_000).div_ceil(period as u128))
                .map_err(|_| Status::invalid_argument("CPU quota too large"))?,
        )
    } else {
        None
    };
    let mut mounts = Vec::new();
    for v in req.mounts {
        supported(
            !v.selinux_relabel
                && v.propagation == 0
                && v.uid_mappings.is_empty()
                && v.gid_mappings.is_empty()
                && !v.recursive_read_only
                && v.image.is_none()
                && v.image_sub_path.is_empty(),
            "mount options",
        )?;
        require(
            path_is_absolute(Path::new(&v.container_path))
                && path_is_absolute(Path::new(&v.host_path)),
            "mount paths must be absolute",
        )?;
        mounts.push(core::Mount {
            source: v.host_path.into(),
            target: v.container_path.into(),
            read_only: v.readonly,
        });
    }
    let path_list = |paths: Vec<String>| -> Result<Vec<PathBuf>> {
        paths
            .into_iter()
            .map(|p| {
                require(
                    path_is_absolute(Path::new(&p)),
                    "mask path must be absolute",
                )?;
                Ok(p.into())
            })
            .collect()
    };
    Ok(core::ContainerSpec {
        id: container_id,
        sandbox_id: s.id.clone(),
        name: m.name,
        image,
        attempt: m.attempt,
        command: req.command,
        args: req.args,
        env: req
            .envs
            .into_iter()
            .map(|e| {
                require(
                    !e.key.is_empty() && !e.key.contains(['=', '\0']) && !e.value.contains(&0),
                    "invalid environment variable",
                )?;
                let value = String::from_utf8(e.value)
                    .map_err(|_| Status::unimplemented("non-UTF8 environment value"))?;
                Ok((e.key, value))
            })
            .collect::<Result<_>>()?,
        working_dir: (!req.working_dir.is_empty()).then_some(req.working_dir),
        uid: sec.run_as_user.map(|i| ids(i.value)).transpose()?,
        gid: sec.run_as_group.map(|i| ids(i.value)).transpose()?,
        supplemental_groups: sec
            .supplemental_groups
            .into_iter()
            .map(ids)
            .collect::<Result<_>>()?,
        no_new_privileges: sec.no_new_privs,
        drop_all_caps: !caps.drop_capabilities.is_empty(),
        net_bind_service: !caps.add_capabilities.is_empty(),
        read_only: sec.readonly_rootfs,
        mounts,
        memory_max: (resources.memory_limit_in_bytes > 0)
            .then_some(resources.memory_limit_in_bytes as u64),
        cpu_quota_us: quota,
        memory_swap_max,
        oom_group,
        cpu_shares: (resources.cpu_shares > 0).then_some(resources.cpu_shares as u64),
        oom_score_adj: resources.oom_score_adj as i32,
        masked_paths: path_list(sec.masked_paths)?,
        readonly_paths: path_list(sec.readonly_paths)?,
        log_path: s.log_directory.join(log),
        tty: req.tty,
        stdin: req.stdin,
        stdin_once: req.stdin_once,
        labels: req.labels,
        annotations: req.annotations,
        ..Default::default()
    })
}
pub fn pod_meta(s: &core::SandboxSpec) -> pb::PodSandboxMetadata {
    pb::PodSandboxMetadata {
        name: s.name.clone(),
        uid: s.uid.clone(),
        namespace: s.namespace.clone(),
        attempt: s.attempt,
    }
}
pub fn pod(s: &core::Sandbox) -> pb::PodSandbox {
    pb::PodSandbox {
        id: s.spec.id.clone(),
        metadata: Some(pod_meta(&s.spec)),
        state: if s.ready { 0 } else { 1 },
        created_at: s.created_at,
        labels: s.spec.labels.clone(),
        annotations: s.spec.annotations.clone(),
        runtime_handler: s.spec.runtime_handler.clone(),
    }
}
pub fn pod_status(s: &core::Sandbox) -> pb::PodSandboxStatus {
    let p = pod(s);
    let ns = pb::NamespaceOption {
        network: if s.spec.host_network { 2 } else { 0 },
        pid: 1,
        ipc: 0,
        ..Default::default()
    };
    pb::PodSandboxStatus {
        id: p.id,
        metadata: p.metadata,
        state: p.state,
        created_at: p.created_at,
        network: Some(pb::PodSandboxNetworkStatus {
            ip: s.ip.clone().unwrap_or_default(),
            ..Default::default()
        }),
        linux: Some(pb::LinuxPodSandboxStatus {
            namespaces: Some(pb::Namespace { options: Some(ns) }),
        }),
        labels: p.labels,
        annotations: p.annotations,
        runtime_handler: p.runtime_handler,
    }
}
pub fn ctr_status(c: &core::Container) -> pb::ContainerStatus {
    let s = &c.spec;
    let state = match c.state {
        core::State::Created => 0,
        core::State::Running => 1,
        core::State::Exited => 2,
    };
    pb::ContainerStatus {
        id: s.id.clone(),
        metadata: Some(pb::ContainerMetadata {
            name: s.name.clone(),
            attempt: s.attempt,
        }),
        state,
        created_at: c.created_at,
        started_at: c.started_at,
        finished_at: c.finished_at,
        exit_code: c.exit_code,
        image: Some(pb::ImageSpec {
            image: s.image.clone(),
            ..Default::default()
        }),
        image_id: c.image_ref.clone(),
        image_ref: c.image_ref.clone(),
        reason: if state == 2 {
            if c.exit_code == 0 {
                "Completed"
            } else {
                "Error"
            }
        } else {
            ""
        }
        .to_owned(),
        labels: s.labels.clone(),
        annotations: s.annotations.clone(),
        log_path: s.log_path.to_string_lossy().into_owned(),
        mounts: s
            .mounts
            .iter()
            .map(|m| pb::Mount {
                container_path: m.target.to_string_lossy().into_owned(),
                host_path: m.source.to_string_lossy().into_owned(),
                readonly: m.read_only,
                ..Default::default()
            })
            .collect(),
        ..Default::default()
    }
}
pub fn ctr(c: &core::Container) -> pb::Container {
    let r = ctr_status(c);
    pb::Container {
        id: r.id,
        pod_sandbox_id: c.spec.sandbox_id.clone(),
        metadata: r.metadata,
        image: r.image,
        image_ref: r.image_ref,
        image_id: r.image_id,
        state: r.state,
        created_at: r.created_at,
        labels: r.labels,
        annotations: r.annotations,
    }
}
pub fn image(i: core::Image) -> pb::Image {
    pb::Image {
        id: i.id,
        repo_tags: i.tags,
        repo_digests: i.digests,
        size: i.size,
        uid: i.uid.map(|u| pb::Int64Value { value: u as i64 }),
        ..Default::default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sandbox(req: pb::RunPodSandboxRequest) -> Result<core::SandboxSpec> {
        sandbox_with_config(req, &core::Config::default())
    }
    fn request() -> pb::RunPodSandboxRequest {
        pb::RunPodSandboxRequest {
            config: Some(pb::PodSandboxConfig {
                metadata: Some(pb::PodSandboxMetadata {
                    uid: "pod1".into(),
                    name: "web".into(),
                    namespace: "default".into(),
                    attempt: 0,
                }),
                log_directory: "/var/log/pods/probe".into(),
                ..Default::default()
            }),
            ..Default::default()
        }
    }
    #[test]
    fn never_downgrades_strict_supplemental_groups() {
        let mut req = request();
        req.config.as_mut().unwrap().linux = Some(pb::LinuxPodSandboxConfig {
            security_context: Some(pb::LinuxSandboxSecurityContext {
                supplemental_groups_policy: 1,
                ..Default::default()
            }),
            ..Default::default()
        });
        assert_eq!(sandbox(req).unwrap_err().code(), tonic::Code::Unimplemented);
        let sandbox = sandbox(request()).unwrap();
        let c = pb::ContainerConfig {
            metadata: Some(pb::ContainerMetadata {
                name: "c".into(),
                attempt: 0,
            }),
            image: Some(pb::ImageSpec {
                image: "busybox".into(),
                ..Default::default()
            }),
            log_path: "c/0.log".into(),
            linux: Some(pb::LinuxContainerConfig {
                security_context: Some(pb::LinuxContainerSecurityContext {
                    supplemental_groups_policy: 1,
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        };
        assert_eq!(
            container(c, &sandbox).unwrap_err().code(),
            tonic::Code::Unimplemented
        );
    }
    #[test]
    fn enforces_the_kubelet_pod_slice_hierarchy() {
        assert!(pod_slice("/test.slice", "abc-123", "systemd-runner.slice").is_err());
        assert_eq!(
            pod_slice("/test.slice", "abc-123", "test.slice").unwrap(),
            None
        );
        let leaf = "kubepods-besteffort-podabc_123.slice";
        let parent = format!("/kubepods.slice/kubepods-besteffort.slice/{leaf}");
        assert_eq!(
            pod_slice(&parent, "abc-123", "systemd-runner.slice")
                .unwrap()
                .as_deref(),
            Some(leaf)
        );
        assert!(pod_slice(&parent, "other-uid", "systemd-runner.slice").is_err());
        assert!(
            pod_slice(
                &format!("/system.slice/{leaf}"),
                "abc-123",
                "systemd-runner.slice"
            )
            .is_err()
        );
    }
    #[test]
    fn container_ports_do_not_request_host_port_forwarding() {
        let mut req = request();
        let config = req.config.as_mut().unwrap();
        config.port_mappings.push(pb::PortMapping {
            container_port: 53,
            ..Default::default()
        });
        assert!(sandbox(req.clone()).is_ok());
        req.config.as_mut().unwrap().port_mappings[0].host_port = 53;
        assert_eq!(sandbox(req).unwrap_err().code(), tonic::Code::Unimplemented);
    }
    #[test]
    fn retry_identity_is_stable_until_attempt_changes() {
        let spec = sandbox(request()).unwrap();
        assert_eq!(sandbox(request()).unwrap().id, spec.id);
        let mut next = request();
        next.config
            .as_mut()
            .unwrap()
            .metadata
            .as_mut()
            .unwrap()
            .attempt = 1;
        assert_ne!(sandbox(next).unwrap().id, spec.id);
    }
    #[test]
    fn rejects_unsupported_namespaces_and_dns_injection() {
        let mut request = request();
        request.config.as_mut().unwrap().dns_config = Some(pb::DnsConfig {
            options: vec!["valid\nnameserver".into()],
            ..Default::default()
        });
        assert_eq!(
            sandbox(request).unwrap_err().code(),
            tonic::Code::InvalidArgument
        );
        let host_pid = pb::NamespaceOption {
            network: 0,
            pid: 2,
            ipc: 0,
            ..Default::default()
        };
        assert_eq!(
            namespace(Some(&host_pid), false).unwrap_err().code(),
            tonic::Code::Unimplemented
        );
    }
}
