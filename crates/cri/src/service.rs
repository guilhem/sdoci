use crate::{
    mapping as map,
    pb::{self, *},
    streaming::{Operation, Sessions},
};
use std::{
    net::SocketAddr,
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use oci_systemd as core;
use tokio::sync::Semaphore;
use tonic::{Request, Response, Status};
type Rpc<T> = Result<Response<T>, Status>;
#[derive(Clone)]
pub struct Adapter {
    pub rt: Arc<core::Runtime>,
    permits: Arc<Semaphore>,
    settings: core::Config,
    pub sessions: Sessions,
}
impl Adapter {
    pub fn new(rt: Arc<core::Runtime>, settings: core::Config, addr: SocketAddr) -> Self {
        Self {
            rt,
            settings,
            permits: Arc::new(Semaphore::new(8)),
            sessions: Sessions::new(addr),
        }
    }
    pub async fn call<T: Send + 'static>(
        &self,
        f: impl FnOnce(&core::Runtime) -> Result<T, Status> + Send + 'static,
    ) -> Result<T, Status> {
        let lease = self
            .permits
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| Status::unavailable("shutting down"))?;
        let rt = self.rt.clone();
        tokio::task::spawn_blocking(move || {
            let _lease = lease;
            f(&rt)
        })
        .await
        .map_err(|_| Status::internal("runtime worker stopped"))?
    }
    async fn ctrs(&self, f: ContainerFilter) -> Result<Vec<core::Container>, Status> {
        self.call(move |rt| {
            Ok(rt
                .containers()
                .map_err(err)?
                .into_iter()
                .filter(|c| {
                    let i = map::ctr(c);
                    (f.id.is_empty() || i.id == f.id)
                        && (f.pod_sandbox_id.is_empty() || i.pod_sandbox_id == f.pod_sandbox_id)
                        && f.state.is_none_or(|s| s.state == i.state)
                        && map::labels_match(&i.labels, &f.label_selector)
                })
                .collect())
        })
        .await
    }
    async fn pods(&self, f: PodSandboxFilter) -> Result<Vec<core::Sandbox>, Status> {
        self.call(move |rt| {
            Ok(rt
                .sandboxes()
                .map_err(err)?
                .into_iter()
                .filter(|s| {
                    let i = map::pod(s);
                    (f.id.is_empty() || i.id == f.id)
                        && f.state.is_none_or(|s| s.state == i.state)
                        && map::labels_match(&i.labels, &f.label_selector)
                })
                .collect())
        })
        .await
    }
    pub async fn ready_container(&self, id: String) -> Result<(), Status> {
        self.call(move |rt| {
            let c = rt
                .container_status(&id)
                .map_err(err)?
                .ok_or_else(|| missing("container"))?;
            if c.state != core::State::Running {
                return Err(Status::failed_precondition("container is not running"));
            }
            Ok(())
        })
        .await
    }
    async fn stats_for(&self, c: core::Container) -> Result<ContainerStats, Status> {
        self.call(move |rt| {
            let r = rt.stats(&c.spec.id).map_err(err)?;
            let i = map::ctr(&c);
            Ok(ContainerStats {
                attributes: Some(ContainerAttributes {
                    id: i.id,
                    metadata: i.metadata,
                    labels: i.labels,
                    annotations: i.annotations,
                }),
                cpu: Some(cpu(r.timestamp, r.cpu_nanos)),
                memory: Some(mem(r.timestamp, r.memory_bytes, r.working_set_bytes)),
                ..Default::default()
            })
        })
        .await
    }
    async fn pod_stats(&self, s: core::Sandbox) -> Result<PodSandboxStats, Status> {
        let p = map::pod(&s);
        let cs = self
            .ctrs(ContainerFilter {
                pod_sandbox_id: p.id.clone(),
                ..Default::default()
            })
            .await?;
        let mut linux = LinuxPodSandboxStats::default();
        let (mut ns, mut bytes, mut working) = (0u64, 0u64, 0u64);
        let mut ts = now();
        for c in cs.into_iter().filter(|c| c.state == core::State::Running) {
            let stats = self.stats_for(c).await?;
            if let Some(x) = &stats.cpu {
                ts = x.timestamp;
                ns = ns.saturating_add(x.usage_core_nano_seconds.unwrap_or_default().value)
            }
            if let Some(x) = &stats.memory {
                bytes = bytes.saturating_add(x.usage_bytes.unwrap_or_default().value);
                working = working.saturating_add(x.working_set_bytes.unwrap_or_default().value)
            }
            linux.containers.push(stats);
        }
        linux.cpu = Some(cpu(ts, ns));
        linux.memory = Some(mem(ts, bytes, working));
        Ok(PodSandboxStats {
            attributes: Some(PodSandboxAttributes {
                id: p.id,
                metadata: p.metadata,
                labels: p.labels,
                annotations: p.annotations,
            }),
            linux: Some(linux),
            ..Default::default()
        })
    }
}
fn now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos() as i64
}
fn cpu(timestamp: i64, value: u64) -> CpuUsage {
    CpuUsage {
        timestamp,
        usage_core_nano_seconds: Some(UInt64Value { value }),
        ..Default::default()
    }
}
fn mem(timestamp: i64, bytes: u64, working: u64) -> MemoryUsage {
    MemoryUsage {
        timestamp,
        working_set_bytes: Some(UInt64Value { value: working }),
        usage_bytes: Some(UInt64Value { value: bytes }),
        ..Default::default()
    }
}
fn fs_usage(path: &std::path::Path, timestamp: i64, bytes: u64) -> FilesystemUsage {
    FilesystemUsage {
        timestamp,
        fs_id: Some(FilesystemIdentifier {
            mountpoint: path.to_string_lossy().into_owned(),
        }),
        used_bytes: Some(UInt64Value { value: bytes }),
        ..Default::default()
    }
}
pub fn err(e: anyhow::Error) -> Status {
    if let Some(io) = e.downcast_ref::<std::io::Error>() {
        match io.kind() {
            std::io::ErrorKind::NotFound => return Status::not_found(e.to_string()),
            std::io::ErrorKind::Unsupported => return Status::unimplemented(e.to_string()),
            _ => (),
        }
    }
    Status::failed_precondition(format!("{e:#}"))
}
fn missing(name: &str) -> Status {
    Status::not_found(format!("{name} does not exist"))
}
fn response<T>(msg: T) -> Rpc<T> {
    Ok(Response::new(msg))
}
#[tonic::async_trait]
impl pb::runtime_service_server::RuntimeService for Adapter {
    async fn stream_pod_sandboxes(
        &self,
        request: Request<StreamPodSandboxesRequest>,
    ) -> Rpc<tonic::codegen::BoxStream<StreamPodSandboxesResponse>> {
        let items = self
            .list_pod_sandbox(Request::new(ListPodSandboxRequest {
                filter: request.into_inner().filter,
            }))
            .await?
            .into_inner()
            .items;
        stream_batches(items, |items| StreamPodSandboxesResponse {
            pod_sandboxes: items,
        })
    }
    async fn stream_containers(
        &self,
        request: Request<StreamContainersRequest>,
    ) -> Rpc<tonic::codegen::BoxStream<StreamContainersResponse>> {
        let items = self
            .list_containers(Request::new(ListContainersRequest {
                filter: request.into_inner().filter,
            }))
            .await?
            .into_inner()
            .containers;
        stream_batches(items, |items| StreamContainersResponse {
            containers: items,
        })
    }
    async fn stream_container_stats(
        &self,
        request: Request<StreamContainerStatsRequest>,
    ) -> Rpc<tonic::codegen::BoxStream<StreamContainerStatsResponse>> {
        let items = self
            .list_container_stats(Request::new(ListContainerStatsRequest {
                filter: request.into_inner().filter,
            }))
            .await?
            .into_inner()
            .stats;
        stream_batches(items, |items| StreamContainerStatsResponse {
            container_stats: items,
        })
    }
    async fn stream_pod_sandbox_stats(
        &self,
        request: Request<StreamPodSandboxStatsRequest>,
    ) -> Rpc<tonic::codegen::BoxStream<StreamPodSandboxStatsResponse>> {
        let items = self
            .list_pod_sandbox_stats(Request::new(ListPodSandboxStatsRequest {
                filter: request.into_inner().filter,
            }))
            .await?
            .into_inner()
            .stats;
        stream_batches(items, |items| StreamPodSandboxStatsResponse {
            pod_sandbox_stats: items,
        })
    }
    async fn version(&self, _: Request<VersionRequest>) -> Rpc<VersionResponse> {
        response(VersionResponse {
            version: "0.1.0".into(),
            runtime_name: "oci-systemd".into(),
            runtime_version: env!("CARGO_PKG_VERSION").into(),
            runtime_api_version: "v1".into(),
        })
    }
    async fn status(&self, _: Request<StatusRequest>) -> Rpc<StatusResponse> {
        let settings = self.settings.clone();
        let conditions = self
            .call(move |_| {
                let bridge = std::fs::read(&settings.cni_config)
                    .ok()
                    .and_then(|data| serde_json::from_slice::<serde_json::Value>(&data).ok());
                let network = bridge.as_ref().is_some_and(|c| {
                    c["type"] == "bridge"
                        && c["ipam"]["type"]
                            .as_str()
                            .is_some_and(|ipam| settings.cni_bin.join(ipam).is_file())
                }) && settings.cni_bin.join("bridge").is_file();
                Ok([
                    (
                        "RuntimeReady",
                        settings.launcher.is_file(),
                        "LauncherMissing",
                    ),
                    ("NetworkReady", network, "CNINotConfigured"),
                ]
                .map(|(ty, ready, reason)| RuntimeCondition {
                    r#type: ty.into(),
                    status: ready,
                    reason: if ready { String::new() } else { reason.into() },
                    ..Default::default()
                }))
            })
            .await?;
        response(StatusResponse {
            status: Some(RuntimeStatus {
                conditions: conditions.into(),
            }),
            runtime_handlers: vec![
                RuntimeHandler::default(),
                RuntimeHandler {
                    name: "systemd".into(),
                    ..Default::default()
                },
            ],
            ..Default::default()
        })
    }
    async fn runtime_config(&self, _: Request<RuntimeConfigRequest>) -> Rpc<RuntimeConfigResponse> {
        response(RuntimeConfigResponse {
            linux: Some(LinuxRuntimeConfiguration {
                cgroup_driver: CgroupDriver::Systemd as i32,
            }),
        })
    }
    async fn update_runtime_config(
        &self,
        r: Request<UpdateRuntimeConfigRequest>,
    ) -> Rpc<UpdateRuntimeConfigResponse> {
        let r = r.into_inner();
        if r.runtime_config
            .and_then(|r| r.network_config)
            .is_some_and(|n| !n.pod_cidr.is_empty())
        {
            return Err(Status::unimplemented("CNI config owns the Pod CIDR"));
        }
        response(UpdateRuntimeConfigResponse {})
    }
    async fn run_pod_sandbox(
        &self,
        r: Request<RunPodSandboxRequest>,
    ) -> Rpc<RunPodSandboxResponse> {
        let spec = map::sandbox_with_config(r.into_inner(), &self.settings)?;
        let s = self.call(move |rt| rt.sandbox(spec).map_err(err)).await?;
        response(RunPodSandboxResponse {
            pod_sandbox_id: s.spec.id,
        })
    }
    async fn pod_sandbox_status(
        &self,
        r: Request<PodSandboxStatusRequest>,
    ) -> Rpc<PodSandboxStatusResponse> {
        let id = r.into_inner().pod_sandbox_id;
        let s = self
            .call(move |rt| rt.sandbox_status(&id).map_err(err))
            .await?
            .ok_or_else(|| missing("sandbox"))?;
        response(PodSandboxStatusResponse {
            status: Some(map::pod_status(&s)),
            ..Default::default()
        })
    }
    async fn stop_pod_sandbox(
        &self,
        r: Request<StopPodSandboxRequest>,
    ) -> Rpc<StopPodSandboxResponse> {
        let id = r.into_inner().pod_sandbox_id;
        self.call(move |rt| rt.stop_sandbox(&id).map_err(err))
            .await?;
        response(StopPodSandboxResponse {})
    }
    async fn remove_pod_sandbox(
        &self,
        r: Request<RemovePodSandboxRequest>,
    ) -> Rpc<RemovePodSandboxResponse> {
        let id = r.into_inner().pod_sandbox_id;
        self.call(move |rt| rt.remove_sandbox(&id).map_err(err))
            .await?;
        response(RemovePodSandboxResponse {})
    }
    async fn list_pod_sandbox(
        &self,
        r: Request<ListPodSandboxRequest>,
    ) -> Rpc<ListPodSandboxResponse> {
        let pods = self.pods(r.into_inner().filter.unwrap_or_default()).await?;
        response(ListPodSandboxResponse {
            items: pods.iter().map(map::pod).collect(),
        })
    }
    async fn create_container(
        &self,
        r: Request<CreateContainerRequest>,
    ) -> Rpc<CreateContainerResponse> {
        let r = r.into_inner();
        let id = self
            .call(move |rt| {
                let s = rt
                    .sandbox_status(&r.pod_sandbox_id)
                    .map_err(err)?
                    .ok_or_else(|| missing("sandbox"))?;
                if !s.ready {
                    return Err(Status::failed_precondition("sandbox is stopped"));
                }
                let spec = map::container(
                    r.config
                        .ok_or_else(|| Status::invalid_argument("missing container config"))?,
                    &s.spec,
                )?;
                Ok(rt.create(spec).map_err(err)?.spec.id)
            })
            .await?;
        response(CreateContainerResponse { container_id: id })
    }
    async fn start_container(
        &self,
        r: Request<StartContainerRequest>,
    ) -> Rpc<StartContainerResponse> {
        let id = r.into_inner().container_id;
        self.call(move |rt| rt.start(&id).map_err(err)).await?;
        response(StartContainerResponse {})
    }
    async fn stop_container(&self, r: Request<StopContainerRequest>) -> Rpc<StopContainerResponse> {
        let r = r.into_inner();
        map::require(r.timeout >= 0, "negative stop timeout")?;
        self.call(move |rt| {
            rt.stop(&r.container_id, Duration::from_secs(r.timeout as u64))
                .map_err(err)
        })
        .await?;
        response(StopContainerResponse {})
    }
    async fn remove_container(
        &self,
        r: Request<RemoveContainerRequest>,
    ) -> Rpc<RemoveContainerResponse> {
        let id = r.into_inner().container_id;
        self.call(move |rt| rt.remove(&id).map_err(err)).await?;
        response(RemoveContainerResponse {})
    }
    async fn list_containers(
        &self,
        r: Request<ListContainersRequest>,
    ) -> Rpc<ListContainersResponse> {
        let cs = self.ctrs(r.into_inner().filter.unwrap_or_default()).await?;
        response(ListContainersResponse {
            containers: cs.iter().map(map::ctr).collect(),
        })
    }
    async fn container_status(
        &self,
        r: Request<ContainerStatusRequest>,
    ) -> Rpc<ContainerStatusResponse> {
        let id = r.into_inner().container_id;
        let c = self
            .call(move |rt| rt.container_status(&id).map_err(err))
            .await?
            .ok_or_else(|| missing("container"))?;
        response(ContainerStatusResponse {
            status: Some(map::ctr_status(&c)),
            ..Default::default()
        })
    }
    async fn reopen_container_log(
        &self,
        r: Request<ReopenContainerLogRequest>,
    ) -> Rpc<ReopenContainerLogResponse> {
        let id = r.into_inner().container_id;
        self.call(move |rt| rt.reopen_log(&id).map_err(err)).await?;
        response(ReopenContainerLogResponse {})
    }
    async fn exec_sync(&self, r: Request<ExecSyncRequest>) -> Rpc<ExecSyncResponse> {
        let r = r.into_inner();
        map::require(
            r.timeout >= 0 && !r.cmd.is_empty(),
            "invalid exec command or timeout",
        )?;
        let o = self
            .call(move |rt| {
                rt.exec_sync(
                    &r.container_id,
                    &r.cmd,
                    Duration::from_secs(r.timeout as u64),
                )
                .map_err(err)
            })
            .await?;
        response(ExecSyncResponse {
            stdout: o.stdout,
            stderr: o.stderr,
            exit_code: o.exit_code,
        })
    }
    async fn exec(&self, r: Request<ExecRequest>) -> Rpc<ExecResponse> {
        let r = r.into_inner();
        map::require(!r.cmd.is_empty(), "empty exec command")?;
        self.ready_container(r.container_id.clone()).await?;
        response(ExecResponse {
            url: self.sessions.issue(Operation::exec(r)?)?,
        })
    }
    async fn attach(&self, r: Request<AttachRequest>) -> Rpc<AttachResponse> {
        let r = r.into_inner();
        self.ready_container(r.container_id.clone()).await?;
        response(AttachResponse {
            url: self.sessions.issue(Operation::attach(r)?)?,
        })
    }
    async fn port_forward(&self, r: Request<PortForwardRequest>) -> Rpc<PortForwardResponse> {
        let r = r.into_inner();
        let id = r.pod_sandbox_id.clone();
        if !self
            .call(move |rt| rt.sandbox_status(&id).map_err(err))
            .await?
            .is_some_and(|s| s.ready)
        {
            return Err(missing("ready sandbox"));
        }
        response(PortForwardResponse {
            url: self.sessions.issue(Operation::ports(r)?)?,
        })
    }
    async fn container_stats(
        &self,
        r: Request<ContainerStatsRequest>,
    ) -> Rpc<ContainerStatsResponse> {
        let id = r.into_inner().container_id;
        let c = self
            .call(move |rt| rt.container_status(&id).map_err(err))
            .await?
            .ok_or_else(|| missing("container"))?;
        response(ContainerStatsResponse {
            stats: Some(self.stats_for(c).await?),
        })
    }
    async fn list_container_stats(
        &self,
        r: Request<ListContainerStatsRequest>,
    ) -> Rpc<ListContainerStatsResponse> {
        let f = r.into_inner().filter.unwrap_or_default();
        let cs = self
            .ctrs(ContainerFilter {
                id: f.id,
                pod_sandbox_id: f.pod_sandbox_id,
                label_selector: f.label_selector,
                ..Default::default()
            })
            .await?;
        let mut stats = Vec::new();
        for c in cs.into_iter().filter(|c| c.state == core::State::Running) {
            stats.push(self.stats_for(c).await?)
        }
        response(ListContainerStatsResponse { stats })
    }
    async fn pod_sandbox_stats(
        &self,
        r: Request<PodSandboxStatsRequest>,
    ) -> Rpc<PodSandboxStatsResponse> {
        let id = r.into_inner().pod_sandbox_id;
        let s = self
            .call(move |rt| rt.sandbox_status(&id).map_err(err))
            .await?
            .ok_or_else(|| missing("sandbox"))?;
        response(PodSandboxStatsResponse {
            stats: Some(self.pod_stats(s).await?),
        })
    }
    async fn list_pod_sandbox_stats(
        &self,
        r: Request<ListPodSandboxStatsRequest>,
    ) -> Rpc<ListPodSandboxStatsResponse> {
        let f = r.into_inner().filter.unwrap_or_default();
        let pods = self
            .pods(PodSandboxFilter {
                id: f.id,
                label_selector: f.label_selector,
                ..Default::default()
            })
            .await?;
        let mut stats = Vec::new();
        for s in pods.into_iter().filter(|s| s.ready) {
            stats.push(self.pod_stats(s).await?)
        }
        response(ListPodSandboxStatsResponse { stats })
    }
}
#[tonic::async_trait]
impl pb::image_service_server::ImageService for Adapter {
    async fn stream_images(
        &self,
        request: Request<StreamImagesRequest>,
    ) -> Rpc<tonic::codegen::BoxStream<StreamImagesResponse>> {
        let items = self
            .list_images(Request::new(ListImagesRequest {
                filter: request.into_inner().filter,
            }))
            .await?
            .into_inner()
            .images;
        stream_batches(items, |items| StreamImagesResponse { images: items })
    }
    async fn image_status(&self, r: Request<ImageStatusRequest>) -> Rpc<ImageStatusResponse> {
        let reference = image_name(r.into_inner().image)?;
        let i = self
            .call(move |rt| rt.image_status(&reference).map_err(err))
            .await?;
        response(ImageStatusResponse {
            image: i.map(map::image),
            ..Default::default()
        })
    }
    async fn pull_image(&self, r: Request<PullImageRequest>) -> Rpc<PullImageResponse> {
        let r = r.into_inner();
        let reference = image_name(r.image)?;
        if r.auth.as_ref().is_some_and(|a| {
            !a.auth.is_empty() || !a.registry_token.is_empty() || !a.identity_token.is_empty()
        }) {
            return Err(Status::unimplemented(
                "encoded or token registry credential",
            ));
        }
        let auth = r.auth.map(|a| core::Auth {
            username: a.username,
            password: a.password,
        });
        let i = self
            .call(move |rt| rt.pull(&reference, auth.as_ref()).map_err(err))
            .await?;
        response(PullImageResponse { image_ref: i.id })
    }
    async fn list_images(&self, r: Request<ListImagesRequest>) -> Rpc<ListImagesResponse> {
        let f = r
            .into_inner()
            .filter
            .and_then(|x| x.image)
            .map(|x| x.image)
            .filter(|v| !v.is_empty());
        let images = self
            .call(move |rt| match f {
                None => rt.images().map_err(err),
                Some(r) => Ok(rt.image_status(&r).map_err(err)?.into_iter().collect()),
            })
            .await?;
        response(ListImagesResponse {
            images: images.into_iter().map(map::image).collect(),
        })
    }
    async fn remove_image(&self, r: Request<RemoveImageRequest>) -> Rpc<RemoveImageResponse> {
        let reference = image_name(r.into_inner().image)?;
        self.call(move |rt| rt.remove_image(&reference).map_err(err))
            .await?;
        response(RemoveImageResponse {})
    }
    async fn image_fs_info(&self, _: Request<ImageFsInfoRequest>) -> Rpc<ImageFsInfoResponse> {
        let fs = self.settings.state_dir.clone();
        let bytes = self
            .call(move |rt| {
                Ok(rt
                    .images()
                    .map_err(err)?
                    .iter()
                    .fold(0u64, |s, i| s.saturating_add(i.size)))
            })
            .await?;
        response(ImageFsInfoResponse {
            image_filesystems: vec![fs_usage(&fs, now(), bytes)],
            ..Default::default()
        })
    }
}
/// Keep individual gRPC messages bounded when a kubelet enables CRIListStreaming.
fn stream_batches<I: Send + 'static, O: Send + 'static>(
    items: Vec<I>,
    batch: fn(Vec<I>) -> O,
) -> Rpc<tonic::codegen::BoxStream<O>> {
    let mut items = items.into_iter();
    let iter = std::iter::from_fn(move || {
        let chunk: Vec<_> = items.by_ref().take(32).collect();
        (!chunk.is_empty()).then(|| Ok(batch(chunk)))
    });
    response(Box::pin(tokio_stream::iter(iter)))
}
fn image_name(v: Option<ImageSpec>) -> Result<String, Status> {
    v.map(|x| x.image)
        .filter(|x| !x.is_empty())
        .ok_or_else(|| Status::invalid_argument("image reference required"))
}
