mod images;
mod network;
mod process;
mod units;
pub use process::launch;

use anyhow::{Context, Result, bail, ensure};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::{
    collections::HashMap,
    fs::{self, File, OpenOptions},
    io,
    os::{
        fd::AsRawFd,
        unix::fs::{MetadataExt, PermissionsExt},
    },
    path::{Path, PathBuf},
    time::{SystemTime, UNIX_EPOCH},
};

#[derive(Clone, Debug)]
pub struct Config {
    pub state_dir: PathBuf,
    pub run_dir: PathBuf,
    pub launcher: PathBuf,
    pub cni_bin: PathBuf,
    pub cni_config: PathBuf,
    pub slice: String,
}
impl Default for Config {
    fn default() -> Self {
        Self {
            state_dir: "/var/lib/systemd-runner".into(),
            run_dir: "/run/systemd-runner".into(),
            launcher: "/usr/local/libexec/oci-systemd-init".into(),
            cni_bin: if Path::new("/opt/cni/bin/bridge").is_file() {
                "/opt/cni/bin".into()
            } else {
                "/usr/lib/cni".into()
            },
            cni_config: "/etc/systemd-runner/bridge.json".into(),
            slice: "systemd-runner.slice".into(),
        }
    }
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(default)]
pub struct SandboxSpec {
    pub id: String,
    pub uid: String,
    pub name: String,
    pub namespace: String,
    pub hostname: String,
    pub attempt: u32,
    pub dns: Vec<String>,
    pub host_network: bool,
    pub log_directory: PathBuf,
    pub runtime_handler: String,
    pub cgroup_parent: Option<String>,
    pub labels: HashMap<String, String>,
    pub annotations: HashMap<String, String>,
}
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct Sandbox {
    pub spec: SandboxSpec,
    pub ip: Option<String>,
    pub created_at: i64,
    pub ready: bool,
    boot_id: String,
    cni_config: Option<serde_json::Value>,
}
#[derive(Clone, Debug, Default, Deserialize, Serialize)]
pub struct Mount {
    pub source: PathBuf,
    pub target: PathBuf,
    pub read_only: bool,
}
#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(default)]
pub struct ContainerSpec {
    pub id: String,
    pub sandbox_id: String,
    pub name: String,
    pub image: String,
    pub attempt: u32,
    pub command: Vec<String>,
    pub args: Vec<String>,
    pub env: Vec<(String, String)>,
    pub working_dir: Option<String>,
    pub uid: Option<u32>,
    pub gid: Option<u32>,
    pub read_only: bool,
    pub mounts: Vec<Mount>,
    pub memory_max: Option<u64>,
    pub memory_swap_max: Option<u64>,
    pub oom_group: Option<bool>,
    pub cpu_quota_us: Option<u64>,
    pub cpu_shares: Option<u64>,
    pub oom_score_adj: i32,
    pub masked_paths: Vec<PathBuf>,
    pub readonly_paths: Vec<PathBuf>,
    pub log_path: PathBuf,
    pub tty: bool,
    pub stdin: bool,
    pub stdin_once: bool,
    pub no_new_privileges: bool,
    pub supplemental_groups: Vec<u32>,
    pub drop_all_caps: bool,
    pub net_bind_service: bool,
    pub labels: HashMap<String, String>,
    pub annotations: HashMap<String, String>,
}
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub enum State {
    Created,
    Running,
    Exited,
}
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct Container {
    pub spec: ContainerSpec,
    pub state: State,
    pub created_at: i64,
    pub started_at: i64,
    pub finished_at: i64,
    pub exit_code: i32,
    pub image_ref: String,
    boot_id: String,
}
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct Image {
    pub id: String,
    pub tags: Vec<String>,
    pub digests: Vec<String>,
    pub size: u64,
    pub uid: Option<u32>,
}
#[derive(Deserialize)]
pub struct Auth {
    pub username: String,
    pub password: String,
}
#[derive(Debug)]
pub struct ExecOutput {
    pub stdout: Vec<u8>,
    pub stderr: Vec<u8>,
    pub exit_code: i32,
}
#[derive(Default, Debug)]
pub struct Stats {
    pub timestamp: i64,
    pub cpu_nanos: u64,
    pub memory_bytes: u64,
    pub working_set_bytes: u64,
}

pub struct Runtime {
    config: Config,
    boot_id: String,
    connection: std::sync::Mutex<Option<zbus::blocking::Connection>>,
}

impl Runtime {
    pub fn open(config: Config) -> Result<Self> {
        ensure!(unsafe { libc::geteuid() } == 0, "the runtime requires root");
        for path in [&config.state_dir, &config.run_dir] {
            validate_path(path)?;
            fs::create_dir_all(path)?;
            let metadata = fs::symlink_metadata(path)?;
            ensure!(
                metadata.is_dir() && metadata.uid() == 0 && metadata.mode() & 0o022 == 0,
                "runtime directory must be root owned: {}",
                path.display()
            );
            fs::set_permissions(path, fs::Permissions::from_mode(0o700))?;
        }
        for name in ["images", "containers", "sandboxes"] {
            fs::create_dir_all(config.state_dir.join(name))?;
        }
        fs::create_dir_all(config.run_dir.join("exec"))?;
        let boot_id = fs::read_to_string("/proc/sys/kernel/random/boot_id")?
            .trim()
            .to_owned();
        Ok(Self {
            config,
            boot_id,
            connection: std::sync::Mutex::new(None),
        })
    }

    fn lock(&self) -> Result<File> {
        let file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(self.config.state_dir.join("lock"))?;
        loop {
            if unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX) } == 0 {
                return Ok(file);
            }
            let error = io::Error::last_os_error();
            if error.kind() != io::ErrorKind::Interrupted {
                return Err(error.into());
            }
        }
    }

    fn record(&self, kind: &str, id: &str) -> Result<PathBuf> {
        validate_id(id)?;
        Ok(self
            .config
            .state_dir
            .join(kind)
            .join(id)
            .join("record.json"))
    }

    fn records<T: DeserializeOwned>(&self, kind: &str) -> Result<Vec<T>> {
        let mut records = Vec::new();
        for entry in fs::read_dir(self.config.state_dir.join(kind))? {
            if let Some(record) = read(&entry?.path().join("record.json"))? {
                records.push(record);
            }
        }
        Ok(records)
    }
}

fn now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos() as i64
}
fn validate_id(id: &str) -> Result<()> {
    ensure!(
        !id.is_empty()
            && id.len() <= 64
            && id.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'-'),
        "invalid runtime identifier"
    );
    Ok(())
}
fn validate_path(path: &Path) -> Result<()> {
    use std::path::Component::{Normal, RootDir};
    ensure!(
        path.is_absolute() && path.components().all(|c| matches!(c, RootDir | Normal(_))),
        "invalid absolute path: {}",
        path.display()
    );
    Ok(())
}
fn read<T: DeserializeOwned>(path: &Path) -> Result<Option<T>> {
    match File::open(path) {
        Ok(file) => {
            serde_json::from_reader(file).with_context(|| format!("read {}", path.display()))
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error).with_context(|| format!("open {}", path.display())),
    }
}
fn write(path: &Path, record: &impl Serialize) -> Result<()> {
    let parent = path.parent().context("record requires parent")?;
    fs::create_dir_all(parent)?;
    let mut file = tempfile::NamedTempFile::new_in(parent)?;
    serde_json::to_writer(file.as_file_mut(), record)?;
    file.as_file().sync_all()?;
    file.persist(path)?;
    File::open(parent)?.sync_all()?;
    Ok(())
}
fn run(command: &mut std::process::Command) -> Result<Vec<u8>> {
    let output = command
        .output()
        .with_context(|| format!("start {:?}", command.get_program()))?;
    if !output.status.success() {
        bail!(
            "{:?} exited {}: {}",
            command.get_program(),
            output.status,
            String::from_utf8_lossy(&output.stderr).trim()
        );
    }
    Ok(output.stdout)
}
fn remove_dir(path: &Path) -> Result<()> {
    match fs::remove_dir_all(path) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error).with_context(|| format!("remove {}", path.display())),
    }
}
