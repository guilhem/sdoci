# sdoci

Run OCI containers as systemd services. Use the CLI or embed the Rust crate to start an image, run commands inside it and read its exit status. The CLI can exit while systemd keeps the container running.

![The sdoci CLI or Rust API prepares the image and requests a transient systemd service. Systemd owns the container cgroup and starts sdoci-init as PID 1. The init process runs the workload.](assets/readme/architecture.svg)

## Run two containers on one node

Start a BusyBox HTTP server and fetch its response from a second container. Both containers see the same localhost address and have separate writable filesystems.

Use a disposable VM with root access, systemd 261, cgroup v2 and OverlayFS. The original VM tests used Ubuntu 26.10 amd64, systemd 261.3 and Rust 1.93.1. Run these commands from the repository root **inside the guest** with Rust and Cargo installed. The example pulls from `mirror.gcr.io` and uses the subnet `10.89.0.0/24`. Choose a guest where that subnet is free.

```sh
sudo apt-get update
sudo apt-get install -y build-essential containernetworking-plugins skopeo umoci iproute2 util-linux jq

cargo build --locked --release --bin sdoci
cargo rustc --locked --release --bin sdoci-init -- -C target-feature=+crt-static
sudo install -Dm755 target/release/sdoci /usr/local/bin/sdoci
sudo install -Dm755 target/release/sdoci-init /usr/local/libexec/sdoci-init
sudo install -Dm644 tests/bridge.json /etc/systemd-runner/bridge.json
sudo sysctl -w net.ipv4.ip_forward=1
```

These install paths assume Cargo's default target directory. The companion `sdoci-init` is statically linked so it can run in images without a dynamic loader.

```sh
sudo bash tests/probe-direct.sh setup
sudo sdoci exec probe-client wget -qO- http://127.0.0.1:8080/
```

The client prints **`server`**, the content served by its neighbor. From a fresh CLI process, check the server's state, then remove the sandbox and both containers.

```sh
sudo sdoci status probe-server | jq -r .state   # Running
sudo bash tests/probe-direct.sh cleanup
```

## How a container runs

The runtime uses `StartTransientUnit` over D-Bus to create one service per container. systemd mounts the root with `RootMStack=` and applies the cgroup and namespace settings. Inside the container, `sdoci-init` starts the workload, reaps children, handles exec and attach, and drains stdout and stderr to the CRI log before reporting the exit code.

| Where to look | What it controls |
| --- | --- |
| [Image preparation](src/images.rs) | Skopeo pulls the host platform’s image and umoci unpacks it. Containers share the base by manifest digest and get separate upper layers. |
| [Sandbox networking](src/network.rs) | Bridge CNI and host-local IPAM assign a sandbox IP. Its containers share network and IPC namespaces and keep separate PID and mount namespaces. |
| [Service lifecycle](src/units.rs) and [process I/O](src/process.rs) | Transient unit settings, container status, exec sessions, logs and exit handling. |

The runtime writes persistent records to `/var/lib/systemd-runner` and keeps control sockets and other transient state under `/run/systemd-runner`.

## Embed the runtime in Rust

The synchronous `Runtime` API can reopen an existing container. Run this example as root before cleaning up the quick start to see `Running`.

```rust
use sdoci::{Config, Runtime};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let runtime = Runtime::open(Config::default())?;
    if let Some(container) = runtime.container_status("probe-server")? {
        println!("{:?}", container.state);
    }
    Ok(())
}
```

To add the crate to another Cargo project, set `SDOCI_REV` to the full commit SHA from `git rev-parse HEAD` in this checkout. Run the command below in the consuming project. Build and install `sdoci-init` from that same revision on each node. [Runtime API and configuration](src/lib.rs)

```sh
cargo add sdoci --git https://github.com/guilhem/sdoci.git --rev "$SDOCI_REV"
```

## Connect Kubernetes

The optional `cri-sdoci` adapter exposes CRI v1 runtime and image services on `/run/systemd-runner/cri.sock`. The adapter repository includes the systemd unit, kubelet setup and kubeadm tests. The tested profile covers isolated Pods and host networking. Privileged Pods, shared Pod PID namespaces, device passthrough and custom seccomp profiles are outside its scope. [Kubernetes adapter and test guide](https://github.com/guilhem/cri-sdoci)

## Verify behavior and resource use

Run `cargo test --locked` for the local Rust tests. To exercise real containers, repeat the following sequence in the prepared guest. The exec probe pulls from `registry.k8s.io` and tests a shell-free image, a non-root user and a read-only root with a writable mount. The streaming probe checks attach, log rotation and terminal resizing.

```sh
sudo bash tests/probe-direct.sh setup
sudo bash tests/probe-exec.sh
sudo python3 tests/probe-stream.py
sudo bash tests/probe-direct.sh cleanup
```

For registry authentication, install `docker-registry`, `apache2-utils`, `openssl` and `curl`, then run `sudo bash tests/probe-auth.sh`. It starts a temporary loopback TLS registry and checks that only the authenticated pull succeeds. [Direct test fixtures](tests)

The original VM study recorded these probes and measured two standalone containers separately from a full Rūsternetes cluster. Its report gives the workload, reference guest, memory accounting and CPU cost for each comparison. Both links require access to the single-node lab repository. [Recorded runtime probes](https://github.com/guilhem/kubernetes-single-node/blob/0ef400e1531cabd705a95a5422a0570f7ef1c2be/results/systemd/direct-validation.txt) · [Memory results and method](https://github.com/guilhem/kubernetes-single-node/blob/0ef400e1531cabd705a95a5422a0570f7ef1c2be/results/systemd/RESULTS.md)
