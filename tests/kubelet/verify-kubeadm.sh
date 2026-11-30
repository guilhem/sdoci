#!/usr/bin/env bash
# Run after kubeadm init in a disposable, single-node cluster using this CRI socket.
set -euo pipefail
export KUBECONFIG=${KUBECONFIG:-/etc/kubernetes/admin.conf}
kubeadm version -o short | grep -Fx v1.36.6
kubectl get --raw='/readyz' | grep -Fx ok
node=$(kubectl get nodes -o json | jq -er 'select(.items|length==1) | .items[0].metadata.name')
kubectl wait --for=condition=Ready "node/$node" --timeout=180s
kubectl get "node/$node" -o json | jq -e '.status.nodeInfo.containerRuntimeVersion | startswith("oci-systemd://")' >/dev/null
for component in kube-apiserver kube-controller-manager kube-scheduler etcd; do
  kubectl -n kube-system wait --for=condition=Ready "pod/$component-$node" --timeout=180s
done
kubectl -n kube-system rollout status deployment/coredns --timeout=240s
ns=$(kubectl create -f - -o jsonpath='{.metadata.name}' <<'YAML'
apiVersion: v1
kind: Namespace
metadata: {generateName: runner-check-}
YAML
)
forward_pid=
forward_log=$(mktemp)
cleanup() {
  if [[ -n "$forward_pid" ]]; then kill "$forward_pid" 2>/dev/null || true; wait "$forward_pid" 2>/dev/null || true; fi
  rm -f -- "$forward_log"
  kubectl delete namespace "$ns" --wait=false >/dev/null
}
trap cleanup EXIT
# The namespace controller provisions its default service account asynchronously.
for _ in $(seq 1 60); do
  if kubectl -n "$ns" get serviceaccount default >/dev/null 2>&1; then break; fi
  sleep 1
done
kubectl -n "$ns" get serviceaccount default >/dev/null
kubectl -n "$ns" create -f - <<'YAML'
apiVersion: apps/v1
kind: Deployment
metadata: {name: backend}
spec:
  replicas: 1
  selector: {matchLabels: {app: runner-backend}}
  template:
    metadata: {labels: {app: runner-backend}}
    spec:
      tolerations:
        - {key: node-role.kubernetes.io/control-plane, operator: Exists, effect: NoSchedule}
      containers:
        - name: web
          image: docker.io/library/busybox:1.37.0
          command: ["/bin/sh","-c","printf '%s' $HOSTNAME >/tmp/index.html; exec httpd -f -p 8080 -h /tmp"]
          readinessProbe: {httpGet: {path: /, port: 8080}}
---
apiVersion: v1
kind: Service
metadata: {name: backend}
spec:
  selector: {app: runner-backend}
  ports: [{name: http, port: 80, targetPort: 8080}]
---
apiVersion: v1
kind: Pod
metadata: {name: client}
spec:
  tolerations:
    - {key: node-role.kubernetes.io/control-plane, operator: Exists, effect: NoSchedule}
  containers:
    - name: client
      image: docker.io/library/busybox:1.37.0
      command: ["/bin/sleep","3600"]
YAML
kubectl -n "$ns" wait --for=condition=Ready pod/client --timeout=180s
backend() { kubectl -n "$ns" get pod -l app=runner-backend -o json | jq -er '.items[] | select(.metadata.deletionTimestamp==null and any(.status.conditions[]?; .type=="Ready" and .status=="True")) | .metadata.name' | head -1; }
check_traffic() {
  local expected=$1
  local ip
  ip=$(kubectl -n "$ns" get pod "$expected" -o jsonpath='{.status.podIP}')
  [[ $(kubectl -n "$ns" exec client -- wget -qO- -T 2 "http://$ip:8080") == "$expected" ]] &&
  [[ $(kubectl -n "$ns" exec client -- wget -qO- -T 2 "http://backend.$ns.svc.cluster.local") == "$expected" ]]
}
kubectl -n "$ns" rollout status deployment/backend --timeout=180s
old=$(backend)
for _ in $(seq 1 45); do
  if check_traffic "$old"; then break; fi
  sleep 2
done
check_traffic "$old"
kubectl -n "$ns" delete pod "$old" --wait=true
new=
for _ in $(seq 1 90); do
  new=$(backend || true)
  if [[ -n "$new" && "$old" != "$new" ]] && check_traffic "$new"; then break; fi
  sleep 2
done
[[ -n "$new" && "$new" != "$old" ]]
check_traffic "$new"
# kubectl v1.36 negotiates WebSockets to the API endpoint. The kubelet may
# translate that to SPDY for the CRI streaming server.
[[ "$(printf 'stdin-proof' | timeout 15 kubectl -n "$ns" exec -i client -- cat)" == stdin-proof ]]
kubectl -n "$ns" port-forward --address=127.0.0.1 "$new" :8080 >"$forward_log" 2>&1 &
forward_pid=$!
port=
for _ in $(seq 1 50); do
  port=$(sed -n 's/^Forwarding from 127\.0\.0\.1:\([0-9]*\) -> 8080$/\1/p' "$forward_log" | head -1)
  [[ -z "$port" ]] || break
  kill -0 "$forward_pid" || { cat "$forward_log" >&2; exit 1; }
  sleep 0.2
done
[[ -n "$port" && "$(curl -fsS --max-time 5 "http://127.0.0.1:$port")" == "$new" ]]
echo "PASS kubeadm control plane, CRI, Pod IP, Service DNS, streaming stdin, port forwarding, Deployment replacement ($old -> $new)"
