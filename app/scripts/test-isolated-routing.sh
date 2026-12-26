#!/bin/sh
set -eu
# Run only against the explicitly verified local Docker VM.
root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
endpoint=$(docker context inspect --format '{{.Endpoints.docker.Host}}')
[ "$(docker context show)" = orbstack ] || { echo 'verified Orbstack context required' >&2; exit 1; }
[ "$endpoint" = "unix://$HOME/.orbstack/run/docker.sock" ] || { echo 'unexpected Docker socket' >&2; exit 1; }
[ "$(docker info --format '{{.OSType}}')" = linux ] || exit 1
case "$(docker info --format '{{.Architecture}}')" in aarch64|arm64) arch=arm64;; x86_64|amd64) arch=amd64;; *) exit 1;; esac
name="hurdly07-test-$$"
binary=$(mktemp "${TMPDIR:-/tmp}/hurdly07-test.XXXXXX")
resolver=$(mktemp "${TMPDIR:-/tmp}/hurdly07-dns.XXXXXX")
network_created=0
peer_created=0
cleanup() {
 if [ "$peer_created" = 1 ]; then docker stop "$name-peer" >/dev/null; docker rm "$name-peer" >/dev/null; fi
 if [ "$network_created" = 1 ]; then docker network rm "$name" >/dev/null; fi
 unlink "$binary"
 unlink "$resolver"
}
trap cleanup EXIT
trap 'exit 1' HUP INT TERM
(cd "$root" && GOOS=linux GOARCH="$arch" CGO_ENABLED=0 go test -tags with_quic,with_utls -c -o "$binary" ./internal/engine)
docker network create --internal --driver bridge --label "hurdly.fixture=$name" "$name" >/dev/null
network_created=1
network=$(docker network inspect "$name")
printf '%s' "$network" | python3 -c 'import json,sys; n=json.load(sys.stdin)[0]; assert n["Internal"] and n["Driver"]=="bridge" and n["Labels"].get("hurdly.fixture")==sys.argv[1] and not n["Containers"]' "$name"
gateway=$(printf '%s' "$network" | python3 -c 'import json,sys; print(json.load(sys.stdin)[0]["IPAM"]["Config"][0]["Gateway"])')
docker run -d --pull never --name "$name-peer" --network "$name" --cap-drop ALL -e HURDLY_TUN_PEER=1 --mount "type=bind,src=$binary,dst=/hurdly-test,readonly" golang:1.27.5-alpine /hurdly-test -test.run '^TestPortableTUNPeer$' -test.v >/dev/null
peer_created=1
peer=$(docker inspect "$name-peer" --format '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}')
docker inspect "$name-peer" | python3 -c 'import json,sys; c=json.load(sys.stdin)[0]; assert c["State"]["Running"] and not c["HostConfig"]["PortBindings"] and list(c["NetworkSettings"]["Networks"])==[sys.argv[1]] and "ALL" in c["HostConfig"]["CapDrop"]' "$name"
printf 'nameserver %s\noptions timeout:1 attempts:1\n' "$peer" > "$resolver"
# Gateway-only mode needs neither privileges nor a TUN device.
docker run --rm --pull never --network "$name" --cap-drop ALL -e HURDLY_GATEWAY_ROUTES=1 --mount "type=bind,src=$binary,dst=/hurdly-test,readonly" golang:1.27.5-alpine /hurdly-test -test.run '^TestPortableGatewayRoutesUnchanged$' -test.v
# The route is installed only inside this disposable gateway namespace.
docker run --rm --pull never --network "$name" --cap-drop ALL --cap-add NET_ADMIN --device /dev/net/tun -e "HURDLY_TUN_TARGET=$peer" -e "HURDLY_GATEWAY=$gateway" --mount "type=bind,src=$binary,dst=/hurdly-test,readonly" --mount "type=bind,src=$resolver,dst=/etc/resolv.conf,readonly" golang:1.27.5-alpine sh -c 'ip route add default via "$HURDLY_GATEWAY" && exec /hurdly-test -test.run "^TestPortableTUNBypass$" -test.v'
docker logs "$name-peer"
