# sdoci

Run OCI containers as systemd services. Use `sdoci` from the command line or embed the runtime in a Rust application. The host's systemd supervises each container and owns its cgroup. The CLI can exit while the containers continue running.

The CLI accepts OCI image references and its own sandbox and container JSON. Kubernetes operators can connect a kubelet through a separate CRI v1 adapter. [cri-sdoci](https://github.com/guilhem/cri-sdoci)

## Run two containers on one node

Use a disposable Linux VM with systemd 261, cgroup v2, OverlayFS and root access. The probes ran on Ubuntu 26.10 amd64 with systemd 261.3. The commands below run **inside the VM**, from the repository root, with Rust 1.93.1 and Cargo installed. The example downloads a BusyBox image from `mirror.gcr.io` and uses `10.89.0.0/24` for its CNI bridge. Choose a guest where that subnet is free.

Build the CLI and its static companion from the same checkout. The init binary runs inside the container, including in images that have no shell or dynamic loader.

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

The install commands assume Cargo's default target directory. Start an HTTP server and a client in one sandbox. They share localhost and have independent writable filesystems.

```sh
sudo bash tests/probe-direct.sh setup
sudo sdoci exec probe-client wget -qO- http://127.0.0.1:8080/
```

The last command prints `server`. The setup probe also checks separate stdout and stderr, exit code 42, and the server's CRI log. To inspect the running server from a new CLI process, then remove the sandbox and both containers, run these commands.

```sh
sudo sdoci status probe-server | jq -r .state   # Running
sudo bash tests/probe-direct.sh cleanup
```

## Connect a kubelet

The private `cri-sdoci` repository supplies the adapter and its systemd unit. The adapter exposes runtime and image services on `/run/systemd-runner/cri.sock`. Its Kubernetes fixtures include a static Pod you can reach by IP, a kubeadm Deployment that stays reachable by Service DNS after replacement, and the results of selected upstream `critest` cases. [Kubelet setup and test results](https://github.com/guilhem/cri-sdoci)

## Embed the runtime in Rust

The CLI and CRI server both call the `sdoci` crate. Its synchronous `Runtime` API persists sandbox, image and container records. An application can reopen the runtime and inspect a container created by another process. This example prints `Running` for the HTTP server above when run before cleanup.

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

To pin the library, record the output of `git rev-parse HEAD` in this checkout. In your Cargo project, set `SDOCI_REV` to that full commit SHA and run `cargo add sdoci --git https://github.com/guilhem/sdoci.git --rev "$SDOCI_REV"`. Cargo needs Git access to this private repository. Build and install `sdoci-init` from the same commit on each node. The default runtime paths require root access. [Rust API and configuration](src/lib.rs)

## Execution profile

| Responsibility | Implementation |
| --- | --- |
| Image transfer and storage | Skopeo fetches the host platform's image. umoci unpacks it. Containers share the unpacked image by manifest digest. Each container has its own upper layer and can mount its root read-only. |
| Container supervision | The runtime sends `StartTransientUnit` over D-Bus. systemd mounts the root with `RootMStack=` and applies cgroup and namespace settings. |
| Pod networking | CNI bridge and host-local IPAM allocate a Pod address. Containers in the sandbox share network and IPC namespaces and have separate PID and mount namespaces. |
| Application I/O | `sdoci-init` is PID 1 inside each container. It starts the application, reaps children, services exec and attach, drains CRI logs and reports the application exit code. |

The runtime stores persistent records in `/var/lib/systemd-runner` and private control sockets and runtime data in `/run/systemd-runner`. The current Kubernetes profile supports ordinary isolated Pods and host networking. Privileged Pods, shared Pod PID namespaces, device passthrough and custom seccomp profiles are outside that profile. [Kubernetes adapter](https://github.com/guilhem/cri-sdoci)

The single-node Kubernetes study measured the cost of two standalone containers and compared the full Rūsternetes stack across paired cold boots. Its tables report the measured processes, guest RAM and CPU for each workload. [Memory results and measurement method](https://github.com/guilhem/kubernetes-single-node/blob/0ef400e1531cabd705a95a5422a0570f7ef1c2be/results/systemd/RESULTS.md)

## Verify changes

Run the Rust tests from the repository root. They run without starting containers.

```sh
cargo test --locked
```

For live checks, run the following sequence in the prepared VM. It checks shell-free exec as a non-root user, a read-only filesystem with a writable mount, namespace isolation, attach, log rotation and terminal resizing. The exec probe also pulls an image from `registry.k8s.io`.

```sh
sudo bash tests/probe-direct.sh setup
sudo bash tests/probe-exec.sh
sudo python3 tests/probe-stream.py
sudo bash tests/probe-direct.sh cleanup
```

The registry probe is independent. With `docker-registry`, `apache2-utils`, `openssl` and `curl` installed, `sudo bash tests/probe-auth.sh` starts a temporary TLS registry on loopback and checks anonymous rejection and authenticated pull. It removes the test registry and its credentials on exit.
