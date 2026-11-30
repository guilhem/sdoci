# Run the upstream kubelet against oci-systemd

These fixtures exercise Kubernetes v1.36.6 through the Unix CRI endpoint. Prepare a disposable Linux guest with the static `oci-systemd-init` launcher, systemd 261, the bridge and host-local CNI plugins, and the repository's bridge configuration. Follow the setup in the [runtime guide](../../README.md). The static Pod test needs BusyBox access from Docker Hub. The full control plane also needs access to registry.k8s.io. The kubeadm path needs two CPUs, at least 2 GB RAM and disk space for images and etcd.

From the repository root, install the daemon and enable its systemd unit. The socket defaults to `/run/systemd-runner/cri.sock`. The runtime and image services share this socket. Keep the service running for both tests.

```sh
cargo build --locked --release --manifest-path crates/cri/Cargo.toml
sudo install -m755 crates/cri/target/release/oci-systemd-cri /usr/local/bin/
sudo install -m644 tests/kubelet/oci-systemd-cri.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now oci-systemd-cri
```

The build command assumes Cargo's default target directory. Install kubelet v1.36.6, crictl v1.36.0, jq and curl in the guest. Check the socket before starting a kubelet.

```sh
sudo crictl --runtime-endpoint=unix:///run/systemd-runner/cri.sock version
```

The response should report runtime API version `v1`.

## Standalone static Pod

Run from the repository root on an empty runtime endpoint, with no kubelet already running. The fixture starts a kubelet with its HTTP server disabled, launches BusyBox in an isolated Pod, fetches a file using its Pod IP, exercises synchronous and streaming exec, and checks container stats.

```sh
sudo bash tests/kubelet/standalone.sh
```

A successful run prints `PASS`. Set `KEEP_KUBELET_FIXTURE=1` to retain the kubelet log and its manifest directory. An upstream kubelet garbage-collects runtime objects outside its configuration. Use `ALLOW_KUBELET_GC=1` only in a disposable guest where deleting every pre-existing Pod is acceptable.

## Authenticated kubeadm cluster

Use the same Kubernetes version for kubeadm, kubectl and kube-proxy. The fixture units expect all three plus kubelet under `/usr/local/bin`. Verify each binary against its upstream SHA-256 checksum before installation. Start with a fresh guest that has completed runtime setup, has IPv4 forwarding enabled, and has no existing kubelet unit, Kubernetes configuration or etcd data.

This experiment runs kube-proxy as a host service. It programs the node's Service forwarding rules while the runtime continues to reject privileged workload Pods. The dedicated kube-proxy client certificate uses Kubernetes' standard `system:kube-proxy` identity. The kubeadm configuration installs stock local etcd, API server, controller manager, scheduler and CoreDNS. The bridge CNI configuration supplies Pod IP addresses.

```sh
cd tests/kubelet
sudo modprobe br_netfilter
sudo sysctl -w net.ipv4.ip_forward=1 net.bridge.bridge-nf-call-iptables=1
sudo install -m644 kubelet.service kube-proxy.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable kubelet
sudo kubeadm init --config kubeadm.yaml --skip-phases=addon/kube-proxy
sudo sh -c 'umask 077; kubeadm kubeconfig user --config kubeadm.yaml --client-name=system:kube-proxy > /etc/kubernetes/kube-proxy.conf'
sudo kubectl --kubeconfig=/etc/kubernetes/kube-proxy.conf auth can-i watch services --all-namespaces
sudo systemctl enable --now kube-proxy
sudo bash verify-kubeadm.sh
```

The bridge netfilter setting lets conntrack reverse Service DNAT when the client and backend share the same bridge. For a guest that must survive reboots, put `br_netfilter` in a file under `/etc/modules-load.d/` and both sysctls in a file under `/etc/sysctl.d/`.

The authorization check should print `yes`. The verifier waits for the four static control-plane Pods and CoreDNS, creates a Deployment and a Service, and compares the responding backend's identity over the direct Pod IP and Service DNS. It then deletes the backend, waits for the Deployment to replace it, and checks traffic, streaming stdin and port forwarding. Its temporary namespace is deleted on exit. The control plane and host services continue running.

The runtime reads container CPU time, memory usage and working set from cgroup v2. Writable-layer size is unmeasured and omitted from CRI container stats. The standalone and kubeadm checks exercise the API paths described here. Optional runtime events, dynamic container resource updates, privileged containers, shared Pod PID namespaces, SELinux profiles, user-specified seccomp profiles and hostPort translation are outside the current adapter's supported profile. The vendored protobuf is the upstream CRI v1 API from `k8s.io/cri-api v0.36.6` (SHA-256 `6d130c2651d335bfc755d25efc63072a1cd1eba3591ead6422dc0a27f20167f3`).

## Run selected upstream CRI tests

Use the official `critest v1.36.0` binary. Its suite may create and delete runtime objects. A second daemon can run alongside kubelet with a separate state directory, run directory and socket. Its default slice must match the suite's requested `/test.slice`. The default CNI subnet can be shared with the first daemon because host-local IPAM allocates addresses per sandbox.

```sh
sudo systemd-run --unit=oci-systemd-critest \
  --setenv=SYSTEMD_RUNNER_STATE_DIR=/var/lib/systemd-runner-critest \
  --setenv=SYSTEMD_RUNNER_RUN_DIR=/run/systemd-runner-critest \
  --setenv=SYSTEMD_RUNNER_SLICE=test.slice \
  /usr/local/bin/oci-systemd-cri
endpoint=unix:///run/systemd-runner-critest/cri.sock
sudo crictl --runtime-endpoint="$endpoint" version
focus='Runtime info|Idempotence|PodSandbox runtime should support basic operations|Streaming runtime should support streaming interfaces|Networking runtime should support networking runtime should support (DNS config|set hostname|port mapping with only container port)'
sudo critest --runtime-endpoint="$endpoint" --image-endpoint="$endpoint" \
  --ginkgo.focus="$focus" --ginkgo.seed=36 --ginkgo.v --ginkgo.no-color
```

On the tested build, 20 of the 21 selected assertions passed, including non-TTY attach, TTY exec, isolated Pod port forwarding and sandbox lifecycle. The host-network forwarding fixture also asks for a shared Pod PID namespace. Sandbox creation rejects that request. The other 101 upstream cases were deselected.

Use the same endpoint to repeat the WebSocket and log selection, then stop the test daemon.

```sh
sudo critest --runtime-endpoint="$endpoint" --image-endpoint="$endpoint" \
  --websocket-exec --websocket-attach --websocket-portforward \
  --ginkgo.focus='Streaming runtime should support streaming interfaces|Container runtime should support log' \
  --ginkgo.seed=36 --ginkgo.v --ginkgo.no-color
sudo systemctl stop oci-systemd-critest.service
```

Six of seven assertions passed on that selection, including direct WebSocket exec, attach and port forwarding plus creating and reopening CRI logs. The same host-network fixture failed. The results cover overlapping cases. [Default transport results](evidence/critest-v1.36.0.txt) · [WebSocket and logging results](evidence/critest-websocket-v1.36.0.txt).

The transcripts below come from the original VM runs, when the executables and service carried the earlier `systemd-runner` names. The initial functional run, warm restart and cold boot each passed the kubeadm workload checks. The recovery transcripts record the Node, Kubernetes Service, DNS Service and CoreDNS Deployment UIDs, boot identifiers and binary SHA-256 digests. These runs preceded the non-TTY `stdinOnce`, WebSocket close handshake and writable-layer reporting changes. The final binary pair in those runs passed the workload checks again and returned measured CPU and memory stats with `writableLayer` absent. [Initial run](evidence/kubeadm-v1.36.6.log) · [Warm restart](evidence/kubeadm-warm.log) · [Cold boot](evidence/kubeadm-cold.log) · [Final build](evidence/kubeadm-delivery.log).
