#!/usr/bin/env bash
set -euo pipefail

runner=${RUNNER:-oci-systemd}
image='mirror.gcr.io/library/busybox@sha256:a7dbc319b1438115a207e11930dc4bb3e643dcb3ec0bdd694bb36cd8fad289ec'
state=/var/lib/systemd-runner/probe
install -d -m 700 "$state"
cd "$state"

case ${1:-verify} in
  setup|start)
    if [[ $1 == setup ]]; then "$runner" pull "$image"; fi
    printf '%s\n' '{"id":"probe-pod","uid":"probe-pod","name":"probe-pod","namespace":"default","hostname":"probe-pod","log_directory":"/var/lib/systemd-runner/probe"}' > pod.json
    "$runner" sandbox pod.json
    cat > server.json <<JSON
{"id":"probe-server","sandbox_id":"probe-pod","name":"server","image":"$image","log_path":"server.log","command":["sh","-ec","mkdir -p /www; echo server > /www/index.html; echo ready; exec httpd -f -p 8080 -h /www"]}
JSON
    cat > client.json <<JSON
{"id":"probe-client","sandbox_id":"probe-pod","name":"client","image":"$image","log_path":"client.log","command":["sleep","9999999"]}
JSON
    for instance in server client; do
      "$runner" create "$instance.json"
      "$runner" start "probe-$instance"
    done
    ;;
  cleanup)
    "$runner" remove-sandbox probe-pod
    exit
    ;;
  verify) ;;
  *) exit 2 ;;
esac

test "$("$runner" exec probe-client wget -qO- http://127.0.0.1:8080/)" = server
"$runner" exec probe-client test ! -e /www/index.html
"$runner" exec probe-client sh -c 'echo application-owned > /marker'
test "$("$runner" exec probe-client cat /marker)" = application-owned
"$runner" exec probe-client sh -c 'echo stdout; echo stderr >&2; exit 42' > exec.out 2> exec.err && exit 1
test "$?" = 42
test "$(cat exec.out)" = stdout
test "$(cat exec.err)" = stderr
grep -q 'stdout F ready' server.log
printf '%s\n' 'Shared localhost, isolated rootfs, live exec, separate streams, exit 42 and CRI logs passed.'
