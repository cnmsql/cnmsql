#!/usr/bin/env bash
#
# e2e-registry-mirrors.sh — pull-through registry caches for the e2e Kind nodes.
#
# Every e2e Kind cluster is new, so without a cache each node pulls cert-manager,
# SeaweedFS, rclone, curl, VPA and metrics-server from the internet again. This
# runs one `registry` proxy per upstream as a long-lived container on the host and
# points the nodes' containerd at them, so each image crosses the network once per
# host. containerd falls back to the upstream when a mirror is unreachable.
#
# Docker Hub throttles anonymous pulls. To authenticate the docker.io mirror, set
# E2E_DOCKERHUB_USERNAME and E2E_DOCKERHUB_TOKEN (in CI, in the runner's .env
# file). The token is readable by anyone with access to the host's Docker daemon,
# so use a read-only one from a dedicated account. A mirror that is already
# running keeps its settings: `docker rm -f cnmsql-mirror-docker-io` to apply.
#
# The Kind configs in test/e2e enable containerd's registry config_path; this
# script only fills it in, so a cluster created without it ignores the mirrors.
#
# Usage:
#   hack/e2e-registry-mirrors.sh up                 start the mirrors (idempotent)
#   hack/e2e-registry-mirrors.sh configure <cluster> point a Kind cluster's nodes at them

set -euo pipefail

KIND="${KIND:-kind}"
# renovate: datasource=docker depName=registry
REGISTRY_IMAGE="${E2E_REGISTRY_MIRROR_IMAGE:-docker.io/library/registry:3.0.0}"

# <registry host> <upstream URL>. The container and its cache volume are named
# cnmsql-mirror-<host with dots replaced>.
UPSTREAMS=(
	"docker.io https://registry-1.docker.io"
	"quay.io https://quay.io"
	"ghcr.io https://ghcr.io"
	"registry.k8s.io https://registry.k8s.io"
)

mirror_name() { echo "cnmsql-mirror-${1//./-}"; }

# Concurrent lanes on one host share the mirrors, so creating them and joining
# them to the kind network is serialized with a host-wide lock. Not under TMPDIR:
# CI points that at each runner's own temp dir.
lock() {
	exec 9>"/tmp/cnmsql-e2e-registry-mirrors.lock"
	flock 9
}

up() {
	local entry host url name
	lock
	for entry in "${UPSTREAMS[@]}"; do
		read -r host url <<<"$entry"
		name="$(mirror_name "$host")"
		if [[ "$(docker inspect -f '{{.State.Running}}' "$name" 2>/dev/null)" == true ]]; then
			continue
		fi
		docker rm -f "$name" >/dev/null 2>&1 || true
		local auth=()
		if [[ "$host" == docker.io && -n "${E2E_DOCKERHUB_USERNAME:-}" && -n "${E2E_DOCKERHUB_TOKEN:-}" ]]; then
			# Passed by name, so the values stay out of the process arguments.
			export REGISTRY_PROXY_USERNAME="$E2E_DOCKERHUB_USERNAME"
			export REGISTRY_PROXY_PASSWORD="$E2E_DOCKERHUB_TOKEN"
			auth=(-e REGISTRY_PROXY_USERNAME -e REGISTRY_PROXY_PASSWORD)
		fi
		echo "==> starting registry mirror $name for $host"
		docker run -d --restart=always --name "$name" \
			-v "$name:/var/lib/registry" \
			-e REGISTRY_PROXY_REMOTEURL="$url" \
			"${auth[@]}" \
			-e REGISTRY_LOG_LEVEL=info \
			-e OTEL_TRACES_EXPORTER=none \
			"$REGISTRY_IMAGE" >/dev/null
	done
}

configure() {
	local cluster="$1" entry host url name node
	lock
	for entry in "${UPSTREAMS[@]}"; do
		read -r host url <<<"$entry"
		name="$(mirror_name "$host")"
		# Kind nodes resolve the mirrors by container name on the `kind` network,
		# which exists once the first cluster is created.
		if ! docker inspect -f '{{json .NetworkSettings.Networks}}' "$name" | grep -q '"kind"'; then
			docker network connect kind "$name"
		fi
	done
	for node in $("$KIND" get nodes --name "$cluster"); do
		for entry in "${UPSTREAMS[@]}"; do
			read -r host url <<<"$entry"
			name="$(mirror_name "$host")"
			docker exec -i "$node" sh -c "mkdir -p /etc/containerd/certs.d/$host && cat >/etc/containerd/certs.d/$host/hosts.toml" <<EOF
server = "$url"

[host."http://$name:5000"]
  capabilities = ["pull", "resolve"]
EOF
		done
	done
	echo "==> Kind cluster $cluster pulls through the registry mirrors"
}

case "${1:-}" in
up) up ;;
configure)
	[[ -n "${2:-}" ]] || { echo "usage: $0 configure <cluster>" >&2; exit 2; }
	configure "$2"
	;;
*) echo "usage: $0 up | configure <cluster>" >&2; exit 2 ;;
esac
