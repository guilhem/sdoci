#!/usr/bin/env bash
# Run in a disposable Linux guest with a running oci-systemd-cri service.
set -euo pipefail
test "$(id -u)" = 0 || { echo 'Run as root in the test guest.' >&2; exit 1; }
socket=${CRI_SOCKET:-/run/systemd-runner/cri.sock}
[[ -S "$socket" ]]
for tool in kubelet crictl timeout jq curl; do command -v "$tool" >/dev/null; done
kubelet --version | grep -Fx 'Kubernetes v1.36.6'
if pgrep -x kubelet >/dev/null; then echo 'The fixture requires a guest without another kubelet.' >&2; exit 1; fi
dir=$(mktemp -d /var/lib/kubelet-runner-test.XXXXXX)
name=runner-test-${dir##*.}
name=${name,,}
pid=
cat > "$dir/crictl.yaml" <<YAML
runtime-endpoint: unix://$socket
image-endpoint: unix://$socket
YAML
cri() { crictl --config="$dir/crictl.yaml" "$@"; }
# A standalone kubelet garbage-collects runtime objects outside its manifest directory.
if [[ ${ALLOW_KUBELET_GC:-0} != 1 && -n "$(cri pods -q)" ]]; then
  rm -- "$dir/crictl.yaml"
  rmdir "$dir"
  echo 'Use an empty runtime endpoint. A kubelet garbage-collects unrelated Pods.' >&2
  exit 1
fi
cleanup() {
  if [[ -n "$pid" ]]; then kill "$pid" 2>/dev/null || true; wait "$pid" || true; fi
  while IFS= read -r sid; do
    [[ -n "$sid" ]] || continue
    cri stopp "$sid" >/dev/null && cri rmp "$sid" >/dev/null || true
  done < <(cri pods --name "$name" -q)
  if [[ "${KEEP_KUBELET_FIXTURE:-0}" = 1 ]]; then echo "Fixture retained in $dir"; else rm -rf -- "$dir"; fi
}
trap cleanup EXIT
mkdir -p "$dir/pods" "$dir/root"
cat > "$dir/kubelet.yaml" <<YAML
apiVersion: kubelet.config.k8s.io/v1beta1
kind: KubeletConfiguration
staticPodPath: $dir/pods
fileCheckFrequency: 2s
syncFrequency: 10s
containerRuntimeEndpoint: unix://$socket
cgroupDriver: systemd
seccompDefault: true
failSwapOn: false
enableServer: false
authentication:
  anonymous:
    enabled: false
  webhook:
    enabled: false
authorization:
  mode: AlwaysAllow
healthzPort: 0
readOnlyPort: 0
YAML
cat > "$dir/pods/probe.yaml" <<YAML
apiVersion: v1
kind: Pod
metadata:
  name: $name
  namespace: default
spec:
  restartPolicy: Always
  containers:
    - name: echo
      image: docker.io/library/busybox:1.37.0
      command: ["/bin/sh","-c","printf runner-ok > /tmp/index.html; exec httpd -f -p 8080 -h /tmp"]
      readinessProbe:
        exec:
          command: ["/bin/test","-f","/tmp/index.html"]
YAML
kubelet --config="$dir/kubelet.yaml" --root-dir="$dir/root" --cert-dir="$dir/certs" >"$dir/kubelet.log" 2>&1 &
pid=$!
cid=
for _ in $(seq 1 120); do
  if ! kill -0 "$pid" 2>/dev/null; then cat "$dir/kubelet.log" >&2; exit 1; fi
  sid=$(cri pods --name "$name" --state ready -q | head -1)
  [[ -z "$sid" ]] || cid=$(cri ps --pod "$sid" --name echo -q | head -1)
  [[ -z "$cid" ]] || break
  sleep 2
done
if [[ -z "$cid" ]]; then tail -100 "$dir/kubelet.log" >&2; exit 1; fi
ip=$(cri inspectp "$sid" | jq -er '.status.network.ip | select(length > 0)')
for _ in $(seq 1 30); do
  [[ $(curl -fsS --max-time 2 "http://$ip:8080" || true) == runner-ok ]] && break
  sleep 1
done
[[ $(curl -fsS --max-time 3 "http://$ip:8080") == runner-ok ]]
[[ $(cri exec --sync "$cid" cat /tmp/index.html) == runner-ok ]]
[[ $(cri exec "$cid" cat /tmp/index.html) == runner-ok ]]
cri stats -o json | jq -e --arg id "$cid" '[.stats[] | select(.attributes.id == $id)] | length == 1' >/dev/null
echo "PASS $name (real kubelet, isolated Pod IP, synchronous and streaming exec, CRI stats)"
