#!/usr/bin/env bash
set -euo pipefail

runner=${RUNNER:-oci-systemd}
state=/var/lib/systemd-runner/probe
image='registry.k8s.io/pause:3.10.2'
cd "$state"

"$runner" pull "$image"
cat > shellless.json <<JSON
{"id":"probe-shellless","sandbox_id":"probe-pod","name":"shellless","image":"$image","uid":65532,"gid":65532,"read_only":true,"drop_all_caps":true,"log_path":"shellless.log"}
JSON
"$runner" remove probe-shellless
"$runner" create shellless.json
"$runner" start probe-shellless
[[ $("$runner" exec probe-shellless /pause -v) == pause.c* ]]
if "$runner" exec probe-shellless /bin/sh -c true; then
    echo 'The shell-free image unexpectedly ran /bin/sh.' >&2
    exit 1
fi
pid=$(systemctl show --value -p MainPID "systemd-runner-$(printf %s probe-shellless | sha256sum | cut -d' ' -f1).service")
grep -Eq '^Uid:\s+65532\s+65532\s+65532\s+65532$' "/proc/$pid/status"
grep -Eq '^Gid:\s+65532\s+65532\s+65532\s+65532$' "/proc/$pid/status"
grep -Eq '^CapBnd:\s+0+$' "/proc/$pid/status"
awk '$5 == "/" && $6 ~ /^ro(,|$)/ { found = 1 } END { exit !found }' "/proc/$pid/mountinfo"
grep -Eq '^Seccomp:\s+2$' "/proc/$pid/status"
grep -Eq '^NoNewPrivs:\s+1$' "/proc/$pid/status"
"$runner" stop probe-shellless
"$runner" status probe-shellless | jq -e '.state == "Exited" and .exit_code == 0'

busybox=$(jq -r '.image' client.json)
install -m 666 /dev/null termination-log
cat > short.json <<JSON
{"id":"probe-short","sandbox_id":"probe-pod","name":"short","image":"$busybox","read_only":true,"log_path":"short.log","mounts":[{"source":"$state/termination-log","target":"/dev/termination-log","read_only":false}],"command":["sh","-ec","if touch /should-be-readonly 2>/dev/null; then exit 1; fi; echo done > /dev/termination-log; echo short-out; echo short-err >&2; exit 42"]}
JSON
"$runner" remove probe-short
"$runner" create short.json
"$runner" start probe-short
for i in {1..12}; do
    if "$runner" status probe-short | jq -e '.state == "Exited" and .exit_code == 42'; then break; fi
    sleep 1
done
"$runner" status probe-short | jq -e '.state == "Exited" and .exit_code == 42'
grep -Fxq done termination-log
grep -q 'stdout F short-out' short.log
grep -q 'stderr F short-err' short.log
for ns in net ipc; do
    [[ $("$runner" exec probe-server readlink "/proc/self/ns/$ns") == \
       "$("$runner" exec probe-client readlink "/proc/self/ns/$ns")" ]]
done
for ns in pid mnt; do
    [[ $("$runner" exec probe-server readlink "/proc/self/ns/$ns") != \
       "$("$runner" exec probe-client readlink "/proc/self/ns/$ns")" ]]
done
[[ $("$runner" exec probe-client hostname) == probe-pod ]]
"$runner" exec probe-client sh -ec 'p=$(sh -c "sleep 0.2 </dev/null >/dev/null 2>&1 & echo \$!"); sleep 1; test ! -e "/proc/$p/stat"'
printf '%s\n' 'Non-root shell-free exec, read-only root with a writable volume, seccomp, namespace isolation, graceful stop, orphan reaping, and immediate exit 42 passed.'
