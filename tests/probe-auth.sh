#!/usr/bin/env bash
set -euo pipefail

[[ $EUID == 0 ]] || exit 2
umask 077
work=$(mktemp -d /var/lib/runner-registry-probe.XXXXXX)
authority=127.0.0.1:55123
trust="/etc/containers/certs.d/$authority"
[[ ! -e $trust ]] || { rmdir "$work"; exit 1; }
pid=
cleanup() {
    if [[ -n $pid ]]; then kill "$pid" 2>/dev/null || true; wait "$pid" || true; fi
    rm -r -- "$work" "$trust"
}
trap cleanup EXIT

openssl req -x509 -nodes -newkey rsa:2048 -days 1 -subj '/CN=runner-registry-probe' \
    -addext 'subjectAltName=IP:127.0.0.1' -keyout "$work/key.pem" -out "$work/cert.pem" 2>/dev/null
install -D -m 644 "$work/cert.pem" "$trust/ca.crt"
password=$(openssl rand -hex 16)
printf '%s\n' "$password" | htpasswd -Bni probe > "$work/htpasswd"
printf '%s' "$password" | jq -Rs '{username: "probe", password: .}' > "$work/credentials.json"
printf 'probe:%s' "$password" | base64 -w0 | jq -Rs --arg a "$authority" '{auths: {($a): {auth: .}}}' > "$work/auth.json"
unset password
cat > "$work/registry.yml" <<YAML
version: 0.1
storage:
  filesystem:
    rootdirectory: $work/storage
auth:
  htpasswd:
    realm: "Runtime registry fixture"
    path: $work/htpasswd
http:
  addr: $authority
  tls:
    certificate: $work/cert.pem
    key: $work/key.pem
YAML
docker-registry serve "$work/registry.yml" >"$work/registry.log" 2>&1 &
pid=$!
for attempt in $(seq 1 30); do
    if [[ $(curl --silent --cacert "$work/cert.pem" -o /dev/null -w '%{http_code}' "https://$authority/v2/") == 401 ]]; then break; fi
    if ! kill -0 "$pid" 2>/dev/null; then cat "$work/registry.log" >&2; exit 1; fi
    sleep 0.2
done

image="$authority/runner-fixture:stable"
source='mirror.gcr.io/library/busybox@sha256:a7dbc319b1438115a207e11930dc4bb3e643dcb3ec0bdd694bb36cd8fad289ec'
skopeo copy --dest-authfile "$work/auth.json" "docker://$source" "docker://$image" >/dev/null
if [[ -n ${REGISTRY_PROBE_CLIENT:-} ]]; then
    "$REGISTRY_PROBE_CLIENT" "$image" "$work/auth.json"
    exit
fi
if oci-systemd pull "$image" >"$work/unauthorized.log" 2>&1; then
    echo 'The private image pulled without credentials.' >&2
    exit 1
fi
grep -Eqi '(unauthorized|authentication required)' "$work/unauthorized.log"
oci-systemd pull "$image" --auth-stdin < "$work/credentials.json" | \
    jq -e --arg image "$image" '.tags | index($image) != null'
printf '%s\n' 'OCI registry rejected an anonymous transfer and accepted the authenticated runtime pull over TLS.'
