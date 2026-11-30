mod mapping;
mod service;
mod spdy;
mod streaming;
pub mod pb {
    tonic::include_proto!("runtime.v1");
}

use anyhow::{Context, Result, ensure};
use std::os::unix::fs::{FileTypeExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use oci_systemd::{Config, Runtime};
use tokio::net::{TcpListener, UnixListener, UnixStream};
use tokio_stream::wrappers::UnixListenerStream;
use tonic::transport::Server;

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> Result<()> {
    let mut config = Config::default();
    if let Some(path) = std::env::var_os("SYSTEMD_RUNNER_STATE_DIR") {
        config.state_dir = path.into();
    }
    if let Some(path) = std::env::var_os("SYSTEMD_RUNNER_RUN_DIR") {
        config.run_dir = path.into();
    }
    if let Some(path) = std::env::var_os("SYSTEMD_RUNNER_LAUNCHER") {
        config.launcher = path.into();
    }
    if let Ok(slice) = std::env::var("SYSTEMD_RUNNER_SLICE") {
        ensure!(
            slice.len() <= 255
                && slice.ends_with(".slice")
                && slice
                    .as_bytes()
                    .first()
                    .is_some_and(u8::is_ascii_alphanumeric)
                && slice
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || b"-_.".contains(&c)),
            "invalid runtime slice"
        );
        config.slice = slice;
    }
    let settings = config.clone();
    let runtime = Runtime::open(config)?;
    let path = std::env::var_os("CRI_SOCKET")
        .map(PathBuf::from)
        .unwrap_or_else(|| settings.run_dir.join("cri.sock"));
    let parent = path
        .parent()
        .context("CRI socket requires a parent directory")?;
    std::fs::create_dir_all(parent)?;
    let _lock = guard_socket(&path)?;
    if let Ok(meta) = std::fs::symlink_metadata(&path) {
        ensure!(
            meta.file_type().is_socket(),
            "CRI endpoint already exists and is not a Unix socket"
        );
        match UnixStream::connect(&path).await {
            Ok(_) => anyhow::bail!("CRI endpoint already serves connections"),
            Err(e) if e.kind() == std::io::ErrorKind::ConnectionRefused => {
                std::fs::remove_file(&path)?
            }
            Err(e) => return Err(e.into()),
        }
    }
    let uds = UnixListener::bind(&path)?;
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600))?;
    let http = TcpListener::bind(("127.0.0.1", 0)).await?;
    let service = service::Adapter::new(Arc::new(runtime), settings, http.local_addr()?);
    let router = streaming::router(service.clone());
    tokio::select! {
        res = Server::builder()
          .add_service(pb::runtime_service_server::RuntimeServiceServer::new(service.clone()))
          .add_service(pb::image_service_server::ImageServiceServer::new(service))
          .serve_with_incoming(UnixListenerStream::new(uds)) => res?,
        res = axum::serve(http, router) => res?,
    }
    Ok(())
}

fn guard_socket(path: &Path) -> Result<std::fs::File> {
    let lock = std::fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(false)
        .open(path.with_extension("sock.lock"))?;
    lock.try_lock()
        .context("another CRI server owns this endpoint")?;
    Ok(lock)
}
