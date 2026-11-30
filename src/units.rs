use crate::*;
use std::{
    io::Read,
    os::unix::net::UnixListener,
    time::{Duration, Instant},
};
use zbus::{
    blocking::{Connection, Proxy, proxy::Builder},
    proxy::CacheProperties,
    zvariant::{Fd, OwnedObjectPath, Value},
};

const MANAGER: &str = "org.freedesktop.systemd1.Manager";
const SERVICE: &str = "org.freedesktop.systemd1.Service";
const UNIT: &str = "org.freedesktop.systemd1.Unit";
struct Bus(Connection);

impl Bus {
    fn manager(&self) -> Result<Proxy<'_>> {
        self.proxy("/org/freedesktop/systemd1", MANAGER)
    }
    fn unit(&self, name: &str) -> Result<Option<OwnedObjectPath>> {
        match self.manager()?.call("GetUnit", &(name,)) {
            Ok(path) => Ok(Some(path)),
            Err(zbus::Error::MethodError(name, _, _))
                if name.as_str() == "org.freedesktop.systemd1.NoSuchUnit" =>
            {
                Ok(None)
            }
            Err(error) => Err(error.into()),
        }
    }
    fn properties<'a>(
        &'a self,
        path: &'a OwnedObjectPath,
        interface: &'static str,
    ) -> Result<Proxy<'a>> {
        self.proxy(path.as_str(), interface)
    }
    fn proxy<'a>(&'a self, path: &'a str, interface: &'static str) -> Result<Proxy<'a>> {
        Ok(Builder::<Proxy<'_>>::new(&self.0)
            .destination("org.freedesktop.systemd1")?
            .path(path)?
            .interface(interface)?
            .cache_properties(CacheProperties::No)
            .build()?)
    }
}

impl Runtime {
    fn bus(&self) -> Result<Bus> {
        let mut connection = self.connection.lock().unwrap();
        if let Some(connection) = connection.as_ref() {
            return Ok(Bus(connection.clone()));
        }
        let connected = Connection::system()?;
        *connection = Some(connected.clone());
        Ok(Bus(connected))
    }

    fn unit(&self, id: &str) -> String {
        format!("systemd-runner-{}.service", images::stable_id(id))
    }
    pub(crate) fn container_dir(&self, id: &str) -> Result<PathBuf> {
        Ok(self
            .record("containers", id)?
            .parent()
            .context("container directory")?
            .to_path_buf())
    }
    pub(crate) fn socket(&self, id: &str) -> PathBuf {
        self.config
            .run_dir
            .join("exec")
            .join(format!("{}.sock", &images::stable_id(id)[..40]))
    }

    pub fn create(&self, mut spec: ContainerSpec) -> Result<Container> {
        ensure!(
            !spec.stdin_once || (spec.stdin && !spec.tty),
            "stdinOnce requires non-TTY stdin"
        );
        let _lock = self.lock()?;
        let record = self.record("containers", &spec.id)?;
        if let Some(current) = read::<Container>(&record)? {
            ensure!(
                current.spec.name == spec.name
                    && current.spec.sandbox_id == spec.sandbox_id
                    && current.spec.attempt == spec.attempt,
                "container identifier already belongs to another attempt"
            );
            return Ok(current);
        }
        let pod = self
            .sandbox_status(&spec.sandbox_id)?
            .filter(|p| p.ready)
            .context("sandbox is not ready")?;
        if spec.log_path.is_relative() {
            spec.log_path = pod.spec.log_directory.join(&spec.log_path);
        }
        validate_path(&spec.log_path)?;
        let image = self
            .image_status(&spec.image)?
            .context("image has not been pulled")?;
        for mount in &spec.mounts {
            validate_path(&mount.source)?;
            validate_path(&mount.target)?;
            let termination_log = mount.target == Path::new("/dev/termination-log")
                && fs::symlink_metadata(&mount.source)?.is_file();
            ensure!(
                mount.target != Path::new("/")
                    && !mount.target.starts_with("/proc")
                    && !mount.target.starts_with("/sys")
                    && (!mount.target.starts_with("/dev") || termination_log),
                "reserved container mount target: {}",
                mount.target.display()
            );
            ensure!(
                mount.source.exists(),
                "volume source does not exist: {}",
                mount.source.display()
            );
        }
        for path in spec.masked_paths.iter().chain(&spec.readonly_paths) {
            validate_path(path)?;
            ensure!(
                path != Path::new("/"),
                "cannot mask or protect the root mount"
            );
        }
        let container = Container {
            spec,
            state: State::Created,
            created_at: now(),
            started_at: 0,
            finished_at: 0,
            exit_code: 0,
            image_ref: image.id,
            boot_id: self.boot_id.clone(),
        };
        write(&record, &container)?;
        Ok(container)
    }

    pub fn start(&self, id: &str) -> Result<()> {
        let _lock = self.lock()?;
        let mut container = self.container_status(id)?.context("unknown container")?;
        if container.state == State::Running {
            return Ok(());
        }
        ensure!(
            container.state == State::Created,
            "container attempt already exited"
        );
        let spec = &container.spec;
        let sandbox = self
            .sandbox_status(&spec.sandbox_id)?
            .filter(|p| p.ready)
            .context("sandbox is not ready")?;
        let record = self.record("containers", id)?;
        let directory = self.container_dir(id)?;
        let stack = directory.join("root.mstack");
        fs::create_dir_all(&stack)?;
        let bundle = self.image_dir(&container.image_ref)?.join("bundle");
        let base = bundle.join("rootfs");
        let lower = stack.join("layer@0");
        if !lower.is_symlink() {
            std::os::unix::fs::symlink(&base, lower)?;
        }
        // A single lower would let systemd bind the image directory directly.
        fs::create_dir_all(stack.join("rw"))?;
        let process = images::bundle_process(&bundle)?;
        let mut command = if spec.command.is_empty() {
            if spec.args.is_empty() {
                process.args().clone().unwrap_or_default()
            } else {
                self.image_entrypoint(&container.image_ref)?
            }
        } else {
            spec.command.clone()
        };
        command.extend_from_slice(&spec.args);
        ensure!(
            !command.is_empty() && !command[0].is_empty(),
            "container has no command"
        );
        let mut env: HashMap<_, _> = process
            .env()
            .as_deref()
            .unwrap_or_default()
            .iter()
            .filter_map(|s| s.split_once('='))
            .map(|(k, v)| (k.to_owned(), v.to_owned()))
            .collect();
        env.extend(spec.env.iter().cloned());
        env.entry("HOSTNAME".into())
            .or_insert_with(|| sandbox.spec.hostname.clone());
        let slice = sandbox
            .spec
            .cgroup_parent
            .as_deref()
            .unwrap_or(&self.config.slice);
        if sandbox.spec.cgroup_parent.is_some() {
            ensure!(
                slice.starts_with("kubepods-")
                    && slice.ends_with(".slice")
                    && slice.len() <= 255
                    && slice
                        .bytes()
                        .all(|c| c.is_ascii_alphanumeric() || b"-_.".contains(&c)),
                "unsupported kubelet cgroup parent"
            );
        }
        // Volume mount destinations are resolved inside the image. Allocate
        // private mount names after the image and requested mounts are fixed.
        let mut entropy = [0u8; 16];
        File::open("/dev/urandom")?.read_exact(&mut entropy)?;
        let token = format!("{:032x}", u128::from_ne_bytes(entropy));
        let executable = format!("/.sdcr-{token}-init");
        let launch_config = format!("/.sdcr-{token}-spec");
        let uid = spec.uid.unwrap_or(process.user().uid());
        let mut groups = if uid == process.user().uid() {
            process.user().additional_gids().clone().unwrap_or_default()
        } else {
            Vec::new()
        };
        groups.extend_from_slice(&spec.supplemental_groups);
        groups.sort_unstable();
        groups.dedup();
        let caps = [0, 1, 3, 4, 5, 6, 7, 8, 10, 13, 18, 29, 31]
            .into_iter()
            .fold(0u64, |mask, bit| mask | (1u64 << bit));
        let ambient = if spec.net_bind_service { 1u64 << 10 } else { 0 };
        let permitted = if spec.drop_all_caps { ambient } else { caps };
        let credentials = process::Credentials {
            uid,
            gid: spec.gid.unwrap_or(process.user().gid()),
            groups,
            permitted,
            ambient,
            host_userns: fs::metadata("/proc/self/ns/user")?.ino(),
        };
        let request = directory.join("launch.json");
        write(
            &request,
            &process::Launch {
                command,
                env,
                working_dir: spec
                    .working_dir
                    .clone()
                    .unwrap_or_else(|| process.cwd().to_string_lossy().into_owned()),
                stdin: spec.stdin,
                stdin_once: spec.stdin_once,
                tty: spec.tty,
                credentials,
            },
        )?;
        fs::set_permissions(&request, fs::Permissions::from_mode(0o444))?;
        fs::create_dir_all(spec.log_path.parent().context("log requires parent")?)?;
        let log = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&spec.log_path)?;
        let socket = self.socket(id);
        remove_file(&socket)?;
        let listener = UnixListener::bind(&socket)?;
        let bus = self.bus()?;
        let unit = self.unit(id);
        let launcher = self.config.launcher.to_str().context("launcher path")?;
        let request_path = request.to_str().context("launch config path")?;
        let resolv_path = self
            .record("sandboxes", &spec.sandbox_id)?
            .with_file_name("resolv.conf");
        let mut readonly_binds = vec![
            (launcher.to_owned(), executable.clone(), false, 0u64),
            (request_path.to_owned(), launch_config.clone(), false, 0u64),
            (
                resolv_path.to_string_lossy().into_owned(),
                "/etc/resolv.conf".into(),
                false,
                0u64,
            ),
        ];
        let mut writable_binds = Vec::new();
        for mount in &spec.mounts {
            let pair = (
                mount.source.to_str().context("mount source")?.to_owned(),
                mount.target.to_str().context("mount target")?.to_owned(),
                false,
                libc::MS_REC,
            );
            if mount.read_only {
                readonly_binds.push(pair);
            } else {
                writable_binds.push(pair);
            }
        }
        let missing_ok = |paths: &[PathBuf]| {
            paths
                .iter()
                .map(|path| format!("-+{}", path.display()))
                .collect::<Vec<_>>()
        };
        let mut readonly_paths = missing_ok(&spec.readonly_paths);
        let mut writable_paths = Vec::new();
        if spec.read_only {
            readonly_paths.push("+/".to_owned());
            writable_paths.push("+/dev/shm".to_owned());
            writable_paths.extend(
                spec.mounts
                    .iter()
                    .filter(|m| !m.read_only)
                    .map(|m| format!("+{}", m.target.display())),
            );
        }
        let mut properties = vec![
            (
                "Description",
                Value::from(format!(
                    "Container {} in Pod {}",
                    spec.name, sandbox.spec.name
                )),
            ),
            ("Type", Value::from("exec")),
            ("Restart", Value::from("no")),
            ("RemainAfterExit", Value::from(true)),
            ("Slice", Value::from(slice)),
            (
                "RootMStack",
                Value::from(stack.to_string_lossy().into_owned()),
            ),
            (
                "ExecStart",
                Value::from(vec![(
                    executable.as_str(),
                    vec!["sdoci-init", launch_config.as_str()],
                    false,
                )]),
            ),
            ("PrivateUsersEx", Value::from("full")),
            ("PrivatePIDs", Value::from("yes")),
            ("PrivateDevices", Value::from(true)),
            ("ProtectKernelTunables", Value::from(true)),
            ("ProtectKernelModules", Value::from(true)),
            ("ProtectControlGroups", Value::from(true)),
            ("NoNewPrivileges", Value::from(true)),
            ("RestrictNamespaces", Value::from(0u64)),
            (
                "CapabilityBoundingSet",
                Value::from(permitted | process::CREDENTIAL_CAPS),
            ),
            (
                "SystemCallFilter",
                Value::from((
                    false,
                    vec![
                        "@mount",
                        "@reboot",
                        "@swap",
                        "@obsolete",
                        "@debug",
                        "@module",
                        "bpf",
                        "keyctl",
                        "add_key",
                        "request_key",
                    ],
                )),
            ),
            ("SystemCallErrorNumber", Value::from(libc::EPERM)),
            ("KillMode", Value::from("mixed")),
            ("TimeoutStopUSec", Value::from(30_000_000u64)),
            (
                "IPCNamespacePath",
                Value::from(self.ipc_path(&sandbox).to_string_lossy().into_owned()),
            ),
            ("BindReadOnlyPaths", Value::from(readonly_binds)),
            (
                "InaccessiblePaths",
                Value::from(missing_ok(&spec.masked_paths)),
            ),
            ("ReadOnlyPaths", Value::from(readonly_paths)),
            (
                "TemporaryFileSystem",
                Value::from(vec![("/dev/shm", "mode=1777,nosuid,nodev,noexec,size=64M")]),
            ),
            (
                "StandardInputFileDescriptor",
                Value::from(Fd::from(&listener)),
            ),
            ("StandardOutputFileDescriptor", Value::from(Fd::from(&log))),
            ("StandardError", Value::from("journal")),
            ("MemoryAccounting", Value::from(true)),
            ("CPUAccounting", Value::from(true)),
            ("OOMScoreAdjust", Value::from(spec.oom_score_adj)),
        ];
        if !writable_paths.is_empty() {
            properties.push(("ReadWritePaths", Value::from(writable_paths)));
        }
        if !writable_binds.is_empty() {
            properties.push(("BindPaths", Value::from(writable_binds)));
        }
        if sandbox.spec.cgroup_parent.is_some() {
            // Retain kubelet's required controllers in the Pod cgroup tree.
            // ProtectControlGroups keeps that tree read-only in the workload.
            properties.push((
                "DelegateControllers",
                Value::from(vec!["cpu", "cpuset", "memory", "pids"]),
            ));
        }
        if let Some(netns) = self.netns_path(&sandbox) {
            let hostname = sandbox.spec.hostname.as_str();
            properties.push(("ProtectHostnameEx", Value::from(("yes", hostname))));
            properties.push((
                "NetworkNamespacePath",
                Value::from(netns.to_string_lossy().into_owned()),
            ));
        }

        if let Some(value) = spec.memory_swap_max {
            properties.push(("MemorySwapMax", Value::from(value)));
        }
        if let Some(grouped) = spec.oom_group {
            properties.push((
                "OOMPolicy",
                Value::from(if grouped { "kill" } else { "continue" }),
            ));
        }
        if let Some(value) = spec.memory_max {
            properties.push(("MemoryMax", Value::from(value)));
        }
        if let Some(value) = spec.cpu_quota_us {
            properties.push(("CPUQuotaPerSecUSec", Value::from(value.saturating_mul(10))));
        }
        if let Some(value) = spec.cpu_shares {
            let weight = if value == 0 {
                100
            } else {
                (value.saturating_mul(100) / 1024).clamp(1, 10_000)
            };
            properties.push(("CPUWeight", Value::from(weight)));
        }
        container.started_at = now();
        container.boot_id = self.boot_id.clone();
        write(&record, &container)?;
        let aux: Vec<(&str, Vec<(&str, Value<'_>)>)> = vec![];
        let response: Result<OwnedObjectPath, _> = bus
            .manager()?
            .call("StartTransientUnit", &(&unit, "fail", properties, aux));
        if let Err(error) = response {
            container.started_at = 0;
            write(&record, &container)?;
            return Err(error.into());
        }
        let deadline = Instant::now() + Duration::from_secs(15);
        while Instant::now() < deadline {
            if let Some(path) = bus.unit(&unit)? {
                let unit_props = bus.properties(&path, UNIT)?;
                let state: String = unit_props.get_property("SubState")?;
                if state == "running" || state == "exited" {
                    return Ok(());
                }
                if state == "failed" {
                    if unit_props.get_property::<u64>("ActiveEnterTimestamp")? > 0 {
                        return Ok(());
                    }
                    bail!("container unit {unit} failed. Inspect its journal");
                }
            }
            std::thread::sleep(Duration::from_millis(25));
        }
        bail!("timeout starting {unit}")
    }

    pub fn container_status(&self, id: &str) -> Result<Option<Container>> {
        let record = self.record("containers", id)?;
        let Some(mut c) = read::<Container>(&record)? else {
            return Ok(None);
        };
        if c.state == State::Exited || c.started_at == 0 {
            return Ok(Some(c));
        }
        let bus = self.bus()?;
        let path = if c.boot_id == self.boot_id {
            bus.unit(&self.unit(id))?
        } else {
            None
        };
        if let Some(path) = path {
            let p = bus.properties(&path, SERVICE)?;
            let finished: u64 = p.get_property("ExecMainExitTimestamp")?;
            if finished != 0 {
                let status: i32 = p.get_property("ExecMainStatus")?;
                let code: i32 = p.get_property("ExecMainCode")?;
                c.state = State::Exited;
                c.finished_at = finished.saturating_mul(1000) as i64;
                c.exit_code = if code == libc::CLD_EXITED {
                    status
                } else {
                    128 + status
                };
            } else {
                let state: String = bus.properties(&path, UNIT)?.get_property("SubState")?;
                if state == "running" {
                    c.state = State::Running;
                }
            }
        } else {
            c.state = State::Exited;
            c.finished_at = now();
            c.exit_code = 137;
        }
        Ok(Some(c))
    }

    pub fn containers(&self) -> Result<Vec<Container>> {
        let mut containers = Vec::new();
        for c in self.container_records()? {
            if let Some(c) = self.container_status(&c.spec.id)? {
                containers.push(c);
            }
        }
        Ok(containers)
    }

    /// Read persisted container metadata without querying current unit state.
    pub fn container_records(&self) -> Result<Vec<Container>> {
        self.records("containers")
    }

    pub fn stop(&self, id: &str, grace: Duration) -> Result<()> {
        let _lock = self.lock()?;
        self.stop_unlocked(id, grace)
    }

    pub(crate) fn stop_unlocked(&self, id: &str, grace: Duration) -> Result<()> {
        let Some(mut c) = self.container_status(id)? else {
            return Ok(());
        };
        if c.started_at == 0 {
            return Ok(());
        }
        let unit = self.unit(id);
        let bus = self.bus()?;
        if c.state == State::Running {
            let manager = bus.manager()?;
            let kill = |target: &str, signal: i32| -> Result<()> {
                match manager.call::<_, _, ()>("KillUnit", &(&unit, target, signal)) {
                    Ok(()) => Ok(()),
                    Err(zbus::Error::MethodError(name, _, _))
                        if matches!(
                            name.as_str(),
                            "org.freedesktop.systemd1.NoSuchProcess"
                                | "org.freedesktop.systemd1.NoSuchUnit"
                        ) =>
                    {
                        Ok(())
                    }
                    Err(error) => Err(error.into()),
                }
            };
            let signal = if grace.is_zero() {
                libc::SIGKILL
            } else {
                libc::SIGTERM
            };
            kill("main", signal)?;
            let deadline = Instant::now() + grace;
            while c.state == State::Running && Instant::now() < deadline {
                std::thread::sleep(Duration::from_millis(25));
                c = self
                    .container_status(id)?
                    .context("container disappeared during stop")?;
            }
            if c.state == State::Running && signal != libc::SIGKILL {
                kill("all", libc::SIGKILL)?;
            }
            for _ in 0..80 {
                c = self
                    .container_status(id)?
                    .context("container disappeared during stop")?;
                if c.state != State::Running {
                    break;
                }
                std::thread::sleep(Duration::from_millis(25));
            }
            ensure!(c.state == State::Exited, "container failed to exit");
        }
        write(&self.record("containers", id)?, &c)?;
        if bus.unit(&unit)?.is_some() {
            let _: OwnedObjectPath = bus.manager()?.call("StopUnit", &(&unit, "replace"))?;
            let deadline = Instant::now() + Duration::from_secs(5);
            loop {
                let Some(path) = bus.unit(&unit)? else { break };
                let state: String = bus.properties(&path, UNIT)?.get_property("ActiveState")?;
                if matches!(state.as_str(), "inactive" | "failed") {
                    break;
                }
                ensure!(Instant::now() < deadline, "timed out stopping {unit}");
                std::thread::sleep(Duration::from_millis(25));
            }
            let _ = bus
                .manager()?
                .call::<_, _, ()>("ResetFailedUnit", &(&unit,));
        }
        Ok(())
    }

    pub fn remove(&self, id: &str) -> Result<()> {
        let _lock = self.lock()?;
        self.remove_unlocked(id)
    }

    pub(crate) fn remove_unlocked(&self, id: &str) -> Result<()> {
        self.stop_unlocked(id, Duration::ZERO)?;
        remove_file(&self.socket(id))?;
        remove_dir(&self.container_dir(id)?)
    }

    pub fn stats(&self, id: &str) -> Result<Stats> {
        let bus = self.bus()?;
        let path = bus
            .unit(&self.unit(id))?
            .context("container has no active cgroup")?;
        let unit = bus.properties(&path, SERVICE)?;
        let cgroup: String = unit.get_property("ControlGroup")?;
        ensure!(cgroup.starts_with('/'), "invalid container cgroup");
        let path = Path::new("/sys/fs/cgroup").join(cgroup.trim_start_matches('/'));
        let memory = fs::read_to_string(path.join("memory.current"))?
            .trim()
            .parse::<u64>()?;
        let read_stat = |file: &str, key: &str| -> Result<u64> {
            let data = fs::read_to_string(path.join(file))?;
            Ok(data
                .lines()
                .find_map(|line| line.strip_prefix(key).and_then(|v| v.trim().parse().ok()))
                .unwrap_or(0))
        };
        Ok(Stats {
            timestamp: now(),
            memory_bytes: memory,
            cpu_nanos: read_stat("cpu.stat", "usage_usec ")?.saturating_mul(1000),
            working_set_bytes: memory.saturating_sub(read_stat("memory.stat", "inactive_file ")?),
        })
    }
}

fn remove_file(path: &Path) -> Result<()> {
    match fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e.into()),
    }
}
