use crate::*;
use std::{
    io::{Read, Write},
    net::{IpAddr, Ipv4Addr, Shutdown, SocketAddr, TcpStream},
    os::unix::net::UnixStream,
    process::{Command, Stdio},
    time::Duration,
};

impl Runtime {
    fn netns_id(&self, id: &str) -> String {
        format!("sdcr-{}", &images::stable_id(id)[..32])
    }

    pub(crate) fn netns_path(&self, sandbox: &Sandbox) -> Option<PathBuf> {
        (!sandbox.spec.host_network)
            .then(|| Path::new("/run/netns").join(self.netns_id(&sandbox.spec.id)))
    }

    pub(crate) fn ipc_path(&self, sandbox: &Sandbox) -> PathBuf {
        self.config
            .run_dir
            .join(format!("{}.ipc", self.netns_id(&sandbox.spec.id)))
    }

    pub fn sandbox(&self, spec: SandboxSpec) -> Result<Sandbox> {
        let _lock = self.lock()?;
        let record = self.record("sandboxes", &spec.id)?;
        if let Some(existing) = self.sandbox_status(&spec.id)? {
            if existing.ready {
                ensure!(
                    existing.spec.uid == spec.uid && existing.spec.attempt == spec.attempt,
                    "sandbox identifier already belongs to another attempt"
                );
                return Ok(existing);
            }
            self.teardown_network(&existing)?;
        }
        ensure!(
            spec.runtime_handler.is_empty() || spec.runtime_handler == "systemd",
            "unsupported runtime handler"
        );
        ensure!(
            spec.dns
                .iter()
                .all(|line| !line.contains(['\r', '\n', '\0'])
                    && ["nameserver ", "search ", "options "]
                        .iter()
                        .any(|prefix| line.starts_with(prefix))),
            "invalid DNS entry"
        );
        let mut sandbox = Sandbox {
            spec,
            ip: None,
            created_at: now(),
            ready: false,
            boot_id: self.boot_id.clone(),
            cni_config: None,
        };
        if !sandbox.spec.host_network {
            sandbox.cni_config =
                Some(read(&self.config.cni_config)?.context("missing bridge CNI configuration")?);
            ensure!(
                sandbox.cni_config.as_ref().unwrap()["type"] == "bridge",
                "expected a bridge CNI configuration"
            );
        }
        write(&record, &sandbox)?;
        let ipc = self.ipc_path(&sandbox);
        File::create(&ipc)?;
        run(Command::new("unshare")
            .arg(format!("--ipc={}", ipc.display()))
            .arg("/usr/bin/true"))?;
        if let Some(netns) = self.netns_path(&sandbox) {
            let ns = self.netns_id(&sandbox.spec.id);
            run(Command::new("ip").args(["netns", "add", &ns]))?;
            run(Command::new("ip").args(["-n", &ns, "link", "set", "lo", "up"]))?;
            run(Command::new("ip").args([
                "netns",
                "exec",
                &ns,
                "sysctl",
                "-q",
                "-w",
                "net.ipv4.ip_unprivileged_port_start=0",
            ]))?;
            let result = self.cni("ADD", &sandbox, Some(&netns))?;
            let result: serde_json::Value = serde_json::from_slice(&result)?;
            sandbox.ip = result["ips"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|ip| ip["address"].as_str()?.split('/').next())
                .find(|ip| ip.parse::<Ipv4Addr>().is_ok())
                .map(str::to_owned);
            ensure!(sandbox.ip.is_some(), "bridge CNI allocated no IPv4 address");
        }
        let resolv = record.with_file_name("resolv.conf");
        if !sandbox.spec.dns.is_empty() {
            fs::write(&resolv, format!("{}\n", sandbox.spec.dns.join("\n")))?;
        } else {
            let source = if Path::new("/run/systemd/resolve/resolv.conf").is_file() {
                "/run/systemd/resolve/resolv.conf"
            } else {
                "/etc/resolv.conf"
            };
            fs::copy(source, &resolv)?;
        }
        sandbox.ready = true;
        write(&record, &sandbox)?;
        Ok(sandbox)
    }

    fn cni(&self, action: &str, sandbox: &Sandbox, netns: Option<&Path>) -> Result<Vec<u8>> {
        let mut child = Command::new(self.config.cni_bin.join("bridge"))
            .env("CNI_COMMAND", action)
            .env("CNI_CONTAINERID", self.netns_id(&sandbox.spec.id))
            .env("CNI_NETNS", netns.map(Path::as_os_str).unwrap_or_default())
            .env("CNI_IFNAME", "eth0")
            .env("CNI_PATH", &self.config.cni_bin)
            .env("CNI_ARGS", "IgnoreUnknown=1")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()?;
        let input = serde_json::to_vec(&sandbox.cni_config)?;
        child.stdin.take().context("CNI stdin")?.write_all(&input)?;
        let output = child.wait_with_output()?;
        ensure!(
            output.status.success(),
            "CNI {action} failed: {} {}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        Ok(output.stdout)
    }

    pub fn sandbox_status(&self, id: &str) -> Result<Option<Sandbox>> {
        let Some(mut sandbox) = read::<Sandbox>(&self.record("sandboxes", id)?)? else {
            return Ok(None);
        };
        sandbox.ready = sandbox.ready
            && sandbox.boot_id == self.boot_id
            && self.ipc_path(&sandbox).exists()
            && self.netns_path(&sandbox).is_none_or(|netns| netns.exists());
        Ok(Some(sandbox))
    }

    pub fn sandboxes(&self) -> Result<Vec<Sandbox>> {
        let mut sandboxes = Vec::new();
        for sandbox in self.records::<Sandbox>("sandboxes")? {
            if let Some(sandbox) = self.sandbox_status(&sandbox.spec.id)? {
                sandboxes.push(sandbox);
            }
        }
        Ok(sandboxes)
    }

    fn teardown_network(&self, sandbox: &Sandbox) -> Result<()> {
        if let Some(netns) = self.netns_path(sandbox) {
            if sandbox.cni_config.is_some() {
                self.cni("DEL", sandbox, netns.exists().then_some(netns.as_path()))?;
            }
            if netns.exists() {
                run(Command::new("ip").args(["netns", "del", &self.netns_id(&sandbox.spec.id)]))?;
            }
        }
        let ipc = self.ipc_path(sandbox);
        if ipc.exists() {
            if let Err(error) = umount(&ipc) {
                if error.raw_os_error() != Some(libc::EINVAL) {
                    return Err(error.into());
                }
            }
            fs::remove_file(ipc)?;
        }
        Ok(())
    }

    pub fn stop_sandbox(&self, id: &str) -> Result<()> {
        let _lock = self.lock()?;
        self.stop_sandbox_unlocked(id)
    }

    fn stop_sandbox_unlocked(&self, id: &str) -> Result<()> {
        if let Some(mut sandbox) = self.sandbox_status(id)? {
            sandbox.ready = false;
            write(&self.record("sandboxes", id)?, &sandbox)?;
            for c in self
                .records::<Container>("containers")?
                .into_iter()
                .filter(|c| c.spec.sandbox_id == id)
            {
                self.stop_unlocked(&c.spec.id, Duration::ZERO)?;
            }
            self.teardown_network(&sandbox)?;
        }
        Ok(())
    }

    pub fn remove_sandbox(&self, id: &str) -> Result<()> {
        let _lock = self.lock()?;
        self.stop_sandbox_unlocked(id)?;
        for c in self
            .records::<Container>("containers")?
            .into_iter()
            .filter(|c| c.spec.sandbox_id == id)
        {
            self.remove_unlocked(&c.spec.id)?;
        }
        remove_dir(
            self.record("sandboxes", id)?
                .parent()
                .context("sandbox directory")?,
        )
    }

    pub fn port_stream(&self, id: &str, port: u16) -> Result<UnixStream> {
        let sandbox = self
            .sandbox_status(id)?
            .filter(|s| s.ready)
            .context("sandbox is not running")?;
        let netns = self.netns_path(&sandbox).map(File::open).transpose()?;
        let tcp = std::thread::spawn(move || -> io::Result<TcpStream> {
            if let Some(netns) = netns {
                if unsafe { libc::setns(netns.as_raw_fd(), libc::CLONE_NEWNET) } < 0 {
                    return Err(io::Error::last_os_error());
                }
            }
            TcpStream::connect_timeout(
                &SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port),
                Duration::from_secs(5),
            )
        })
        .join()
        .map_err(|_| anyhow::anyhow!("port forwarding connection worker failed"))??;
        let (bridge, client) = UnixStream::pair()?;
        let (mut bridge_in, mut tcp_out) = (bridge.try_clone()?, tcp.try_clone()?);
        std::thread::spawn(move || {
            let _ = io::copy(&mut bridge_in, &mut tcp_out);
            let _ = tcp_out.shutdown(Shutdown::Write);
        });
        std::thread::spawn(move || {
            let _ = io::copy(&mut tcp.take(u64::MAX), &mut &bridge);
            let _ = bridge.shutdown(Shutdown::Write);
        });
        Ok(client)
    }
}

fn umount(path: &Path) -> io::Result<()> {
    let path = std::ffi::CString::new(path.as_os_str().as_encoded_bytes())?;
    if unsafe { libc::umount(path.as_ptr()) } == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}
