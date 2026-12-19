#!/usr/bin/env bash
# integration-env.sh — Kind single-host full-chain integration environment.
#
# Builds the fast-sandbox Firecracker on-demand loading chain on a bare-metal
# KVM host: SandboxTemplate golden-image build (builder Pod in-cluster) →
# publish MinIO → node runtime-agent (DaemonSet) → fastlet sandbox restore →
# execd /ping delivery verification.
#
# See docs/guides/firecracker-integration-env.md for the deployment guide and
# production notes for this environment.
#
# Usage:
#   ./scripts/integration-env.sh up            # full environment + chain
#   ./scripts/integration-env.sh status        # component/template/pool health
#   ./scripts/integration-env.sh verify        # sandbox create + execd /ping
#   ./scripts/integration-env.sh verify-resource-aware # native Firecracker resource ledger
#   ./scripts/integration-env.sh verify-cgroup-oom # VM memcg OOM; Fastlet survives
#   ./scripts/integration-env.sh verify-snapshot # live sandbox snapshot E2E
#     (requires the egress image in local docker:
#      docker pull opensandbox/egress:latest)
#   ./scripts/integration-env.sh verify-p2p    # P2P data-plane evidence (stage 2)
#   ./scripts/integration-env.sh down          # teardown, host left clean
#   ./scripts/integration-env.sh --cleanup     # down after an interrupted run
#   ./scripts/integration-env.sh up --auto-clean   # down automatically on failure
#
# Environment overrides (all optional):
#   WORK (script state/logs/caches; default /data/fast-sandbox-env when
#   /data exists, else $PWD/.integration-env),
#   DOCKER_DATA_ROOT (default /data/docker when /data exists; opt OUT with
#   DOCKER_DATA_ROOT= — restarts docker, existing images are re-pulled),
#   KIND_CLUSTER, MINIO_PORT, MINIO_AK, MINIO_SK, MINIO_IMAGE,
#   MINIO_ENDPOINT, MINIO_DATA (default /data/fast-sandbox-minio),
#   XFS_LOOP_FILE (default /data/fast-sandbox.img),
#   GOCACHE/GOMODCACHE/TMPDIR (default /data/cache/{go-build,go-mod,tmp} when
#   /data exists; explicit values win),
#   IMAGE_<NAME> (image tags), FC_VERSION, SBX_IMAGE,
#   WARM_IMAGES (=1: restore the preheat; default 0 = on-demand pulls)
#
# Every task logs to $WORK/logs/; failures dump component logs to
# logs/failure-<task>-<ts>.txt before exiting (never silently).
#
# Output: numbered milestone banners (==> [n] ...), per-stage durations,
# a stage-timings table and an environment summary after up/verify, plus the
# per-sandbox golden-restore breakdown (total/acquire/rootfs/launch/boot)
# extracted from the fastlet driver logs during verify.

set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
# Default the whole environment to /data when the host has it: run state,
# logs, helper binaries, Go caches, the MinIO data directory, the XFS loop
# image, and (below) the docker data-root all grow with the workload, which
# a small root disk cannot absorb. Hosts without /data fall back to the
# repo workdir.
if [[ -d /data ]] && [[ -z "${WORK:-}" ]]; then
	WORK="/data/fast-sandbox-env"
else
	WORK="${WORK:-$PWD/.integration-env}"
fi
LOGS_DIR="$WORK/logs"
GEN_DIR="$REPO_ROOT/.integration-env-gen"

KIND_CLUSTER="${KIND_CLUSTER:-firecracker}"
KIND_CONFIG="$REPO_ROOT/config/dev/kind-firecracker.yaml"
# P2P is the standard topology: the kind config carries TWO nodes (one
# fastlet per node, the second warm pull is a peer hit). KIND_SINGLE=1
# strips the worker for resource-constrained hosts (cache-only, no peer).
KIND_SINGLE="${KIND_SINGLE:-0}"
NS="fast-sandbox-system"

MINIO_IMAGE="${MINIO_IMAGE:-minio/minio:latest}"
MINIO_PORT="${MINIO_PORT:-9000}"
MINIO_AK="${MINIO_AK:-integration-env}"
MINIO_SK="${MINIO_SK:-integration-env-secret}"
MINIO_BUCKET="sandbox-images"
MINIO_CONTAINER="integration-env-minio"
# MinIO data lives on /data by default: the artifact store holds multi-GiB
# sets and MinIO refuses writes (XMinioStorageFull) when the backing
# filesystem runs low — the repo workdir usually shares the root disk with
# docker images and build caches. Override MINIO_DATA to relocate.
MINIO_DATA="${MINIO_DATA:-/data/fast-sandbox-minio}"
MINIO_ENDPOINT="${MINIO_ENDPOINT:-}"   # auto-derived from the Kind network
STORE_ROOT="s3://$MINIO_BUCKET/publish"

FC_VERSION="${FC_VERSION:-v1.16.1}"
# The template source image doubles as the artifact key (the builder pulls
# it from a registry; index/digest16 are keyed by sha256 of this reference).
SBX_IMAGE="${SBX_IMAGE:-opensandbox/fsb-sandbox-golden:latest}"
EXECD="${EXECD:-opensandbox/execd:1.1.0}"

# Docker Hub is unreachable from many hosts. The docker.io mirror baked into
# the kind nodes (config/dev/kind-firecracker.yaml) only covers in-cluster
# containerd pulls; the SandboxTemplate builder fetches the source image with
# go-containerregistry, which talks straight to the registry named in the
# reference and ignores containerd/daemon mirrors. So the mirror host has to be
# spelled into the reference itself. REGISTRY_MIRROR is that host and it only
# rewrites implicit docker.io references (one that already names a registry is
# left as is). The mirror is OPT-IN: the default is direct Docker Hub; hosts
# that need a mirror set it explicitly, e.g.
#   REGISTRY_MIRROR=docker.m.daocloud.io ./scripts/integration-env.sh up
REGISTRY_MIRROR="${REGISTRY_MIRROR-}"
ROOTFS_SIZE="${ROOTFS_SIZE:-2Gi}"
SBX_TEMPLATE="ai-office-sandbox"
SBX_POOL="firecracker-pool"
SBX_SANDBOX="sandbox-firecracker"

# WARM_IMAGES=1 restores the pool warmImages preheat (optional). Default 0:
# on-demand is the standard stage-2 flow — the agent cache starts empty and
# the FIRST sandbox create on each node triggers the PinImage pull through
# the P2P data plane (peer distribution across the two nodes), which
# `verify` measures.
WARM_IMAGES="${WARM_IMAGES:-0}"

# Node labels. The KVM label key is hardcoded by the SandboxTemplate
# reconciler (sandbox.fast.io/kvm); the firecracker label selects agent/
# fastlet placement. Both are applied BY the firecracker-runtime agent once
# its host-readiness pass (KVM/TUN/kernel/storage + FC asset install)
# succeeds — the script only waits for them in agent_up.
KVM_NODE_LABEL="sandbox.fast.io/kvm"
FC_NODE_LABEL="fast-sandbox.io/firecracker-node"

INOTIFY_VALUE="${INOTIFY_VALUE:-8192}"
SYSCTL_BACKUP="$WORK/sysctl-backup"

# Image tags (env-overridable per component).
IMG_CONTROLLER="${IMAGE_CONTROLLER:-fast-sandbox/controller:dev}"
IMG_FASTLET="${IMAGE_FASTLET:-fast-sandbox/fastlet:dev}"
IMG_FASTLET_PROXY="${IMAGE_FASTLET_PROXY:-fast-sandbox/fastlet-proxy:dev}"
IMG_SANDBOX_PROXY="${IMAGE_SANDBOX_PROXY:-fast-sandbox/sandbox-proxy:dev}"
IMG_JANITOR="${IMAGE_JANITOR:-fast-sandbox/janitor:dev}"
IMG_BUILDER="${IMAGE_BUILDER:-fast-sandbox/sandboxtemplate-builder:dev}"
IMG_AGENT="${IMAGE_AGENT:-fast-sandbox/firecracker-runtime:dev}"

AUTO_CLEAN=0
ACTION=""

log() { printf '\033[1;34m[firecracker-integration]\033[0m %s\n' "$*" | tee -a "$WORK/run.log" >&2; }
die() { printf '\033[1;31m[firecracker-integration] ERROR:\033[0m %s\n' "$*" >&2; exit 1; }
pass() { printf '\033[1;32m[firecracker-integration] PASS\033[0m %s\n' "$*" | tee -a "$WORK/run.log" >&2; }
fail() { printf '\033[1;31m[firecracker-integration] FAIL\033[0m %s\n' "$*" >&2; exit 1; }
# highlight() marks a key milestone in the output (bold cyan). It is also
# appended to run.log so path/URL highlights stay greppable after the run.
highlight() { printf '\033[1;36m%s\033[0m\n' "$*" | tee -a "$WORK/run.log"; }

# --- Go environment (sudo-aware) ----------------------------------------------
# The environment needs root (kind, loop devices, XFS mount, sysctl), so the
# script is normally invoked through sudo. sudo resets the environment and root
# has its own HOME, so `go env` loses the invoking user's module configuration:
# host builds then fail with "GOPROXY list is not the empty string, but contains
# no entries", or hang on an unreachable default proxy. Re-export the caller's
# Go settings so `make images`, `go build` and `go run` behave as they do outside
# sudo, and hand the resolved proxy to every docker build too (the builder stages
# compile Go inside the image and never see the host configuration).
#
# GOMODCACHE/GOCACHE are deliberately NOT inherited: root writing into the
# caller's caches leaves root-owned directories that break their later builds.
# Root re-downloads into its own cache, which persists across runs. When the
# heavy-data root exists, redirect_go_env puts those root caches (and TMPDIR)
# on it instead of the root filesystem.
GO_INHERITED_VARS=(GOPROXY GOSUMDB GOPRIVATE GOINSECURE GOFLAGS)

inherit_go_env() {
	command -v go >/dev/null || return 0
	local go_bin name value i
	local -a values=()
	go_bin="$(command -v go)"
	if [[ "$(id -u)" == 0 && -n "${SUDO_USER:-}" ]]; then
		# `go env` prints one line per requested name, so the indexes line up.
		mapfile -t values < <(sudo -u "$SUDO_USER" -H "$go_bin" env "${GO_INHERITED_VARS[@]}" 2>/dev/null || true)
		for i in "${!GO_INHERITED_VARS[@]}"; do
			name="${GO_INHERITED_VARS[$i]}"
			value="${values[$i]:-}"
			# An explicit `sudo NAME=... ./integration-env.sh` keeps priority.
			[[ -n "${!name:-}" || -z "$value" ]] && continue
			export "$name=$value"
			log "inherited $name=$value from $SUDO_USER"
		done
	fi
	# Prefer an explicit process-level override. Besides matching normal Go
	# precedence, this keeps sudo-driven runs reliable when the invoking user's
	# persisted go env is empty or cannot be read.
	value="${GOPROXY:-}"
	if [[ -z "$value" ]]; then
		value="$("$go_bin" env GOPROXY 2>/dev/null || true)"
	fi
	if [[ -n "$value" ]]; then
		# `make images` reads DOCKER_BUILD_FLAGS as well; a caller-supplied
		# --build-arg comes later on the command line and still wins.
		export DOCKER_BUILD_FLAGS="--build-arg GOPROXY=$value ${DOCKER_BUILD_FLAGS:-}"
	else
		log "warning: go env GOPROXY is empty; module downloads will fail unless every module is already cached (fix with: go env -w GOPROXY=...)"
	fi
}

# redirect_go_env keeps the host-side Go build/module caches and TMPDIR off the
# root filesystem (a 59G root disk + root's default ~3GiB caches is a recurring
# ENOSPC source). Defaults land under the heavy-data root; explicit GOCACHE /
# GOMODCACHE / TMPDIR and a missing /data are left untouched.
redirect_go_env() {
	[[ -d /data ]] || return 0
	local cache_root=/data/cache
	: "${GOCACHE:=$cache_root/go-build}"
	: "${GOMODCACHE:=$cache_root/go-mod}"
	: "${TMPDIR:=$cache_root/tmp}"
	export GOCACHE GOMODCACHE TMPDIR
	if ! mkdir -p "$GOCACHE" "$GOMODCACHE" "$TMPDIR" 2>/dev/null; then
		log "warning: cannot create $cache_root/*; set GOCACHE/GOMODCACHE/TMPDIR explicitly"
	fi
	log "go/tmp caches: GOCACHE=$GOCACHE GOMODCACHE=$GOMODCACHE TMPDIR=$TMPDIR"
}

# render_firecracker_pool_spec rewrites a pool sample's warmImages entry to
# the environment's image reference. The golden template is built from
# SBX_IMAGE (possibly mirror-rewritten) and warm lookups are byte-exact
# (agent index/<sha256(image)>), so applying a sample as-is points the
# preheat at a reference that was never published and the pool status loops
# on "image is not ready" forever. Every firecracker pool apply in this
# script must go through this renderer.
render_firecracker_pool_spec() { # sample output
	local sample="$1" output="$2"
	sed -e "s|^  - alpine:3.19$|  - $SBX_IMAGE|" "$sample" > "$output"
	grep -q "^  - $SBX_IMAGE\$" "$output" \
		|| fail "could not render image=$SBX_IMAGE into $sample warmImages"
}

# mirror_ref rewrites an implicit Docker Hub reference to go through
# $REGISTRY_MIRROR (see the REGISTRY_MIRROR comment above). A reference that
# already names a registry -- a host with a dot or colon before the first '/'
# (e.g. myreg.io/x, localhost:5000/x) -- is returned unchanged, as is anything
# when REGISTRY_MIRROR is empty.
mirror_ref() {
	local ref="$1"
	[[ -n "$REGISTRY_MIRROR" ]] || { printf '%s' "$ref"; return; }
	local first="${ref%%/*}"
	if [[ "$ref" == */* && "$first" == *[.:]* ]]; then
		printf '%s' "$ref"; return
	fi
	# Docker Hub official images ("alpine:3.19") live under the library/ path.
	[[ "$ref" == */* ]] || ref="library/$ref"
	printf '%s/%s' "$REGISTRY_MIRROR" "$ref"
}

# Route the builder's source images through the mirror. Done once, in place, so
# the rendered template spec and the published-artifact assertions (which key
# off SBX_IMAGE) stay consistent.
apply_registry_mirror() {
	local image="$SBX_IMAGE" execd="$EXECD"
	SBX_IMAGE="$(mirror_ref "$SBX_IMAGE")"
	EXECD="$(mirror_ref "$EXECD")"
	[[ "$SBX_IMAGE" == "$image" ]] || log "image via mirror: $image -> $SBX_IMAGE"
	[[ "$EXECD" == "$execd" ]] || log "execd via mirror: $execd -> $EXECD"
}

# --- milestone + timing ------------------------------------------------------
# run_stage wraps every task with a numbered milestone banner and records the
# elapsed time; up/verify print a stage-summary table at the end.
now_ms() { date +%s%N; }   # GNU date (Linux); the script targets the test node
ms2s() { awk -v ms="$1" 'BEGIN { printf "%.1f", ms / 1000 }'; }

declare -a STAGE_ORDER=()     # stage names in insertion order
declare -a STAGE_MS_LIST=()   # parallel durations in ms
STAGE_CUR=""
STAGE_START_NS=0
STAGE_N=0

stage_begin() { # description
	STAGE_N=$((STAGE_N + 1))
	STAGE_CUR="$1"
	STAGE_START_NS="$(now_ms)"
	printf '\n\033[1;36m==> [%d] %s\033[0m\n' "$STAGE_N" "$1"
}

stage_done() { # [status-detail]
	local ms
	ms=$(( ($(now_ms) - STAGE_START_NS) / 1000000 ))
	STAGE_ORDER+=("$STAGE_CUR")
	STAGE_MS_LIST+=("$ms")
	printf '\033[1;32m    OK in %ss\033[0m %s\n' "$(ms2s "$ms")" "${1:-}"
}

run_stage() { # description function [args...]
	local description="$1" func="$2"
	shift 2
	stage_begin "$description"
	"$func" "$@"
	stage_done
}

stage_summary() {
	local index name ms total=0
	highlight "== stage timings =="
	printf '  \033[1m%-40s %10s\033[0m\n' "stage" "duration"
	for index in "${!STAGE_ORDER[@]}"; do
		name="${STAGE_ORDER[$index]}"
		ms="${STAGE_MS_LIST[$index]}"
		total=$((total + ms))
		printf '  %-40s %9ss\n' "$name" "$(ms2s "$ms")"
	done
	printf '  \033[1m%-40s %9ss\033[0m\n' "TOTAL" "$(ms2s "$total")"
}

wait_for() { # description attempts command [args...]
	local description="$1" attempts="$2" attempt=0
	shift 2
	while ! "$@" >/dev/null 2>&1; do
		attempt=$((attempt + 1))
		if [[ "$attempt" -ge "$attempts" ]]; then
			fail "$description (after $attempts attempts)"
		fi
		sleep 2
	done
	pass "$description"
}

# wait_until polls at 10ms granularity up to a millisecond deadline — used
# for the delivery-baseline waits (sandbox Ready, execd /ping), where the
# 2s polling of wait_for would drown the measurement. Requires GNU sleep
# (fractional seconds; the script targets the Linux test node).
wait_until() { # description timeout-ms command [args...]
	local description="$1" timeout_ms="$2"
	shift 2
	# now_ms returns epoch NANOSECONDS (date +%s%N) despite the name — the
	# latency reports divide by 1e6. Convert here, or the deadline is
	# 120000ns = 0.12ms and every probe gets exactly one attempt.
	local deadline=$(( $(now_ms) / 1000000 + timeout_ms ))
	while ! "$@" >/dev/null 2>&1; do
		if [[ $(( $(now_ms) / 1000000 )) -ge "$deadline" ]]; then
			if [[ "${#PROBE_LOG[@]}" -gt 0 ]]; then
				log "last probes: ${PROBE_LOG[@]: -5}"
			fi
			fail "$description (after ${timeout_ms}ms)"
		fi
		sleep 0.01
	done
	pass "$description"
}

kubectl_get() { kubectl -n "$NS" get "$1" -o jsonpath="$2"; }

# --- condition helpers (plain functions, safe for wait_for) ------------------
template_succeeded() {
	[[ "$(kubectl_get "sandboxtemplate/$SBX_TEMPLATE" '{.status.phase}')" == "Succeeded" ]]
}

template_failed() {
	[[ "$(kubectl_get "sandboxtemplate/$SBX_TEMPLATE" '{.status.phase}')" == "Failed" ]]
}

fastlet_pod_ready() {
	local pod
	pod="$(kubectl -n "$NS" get pods -l app=sandbox-fastlet -o jsonpath='{.items[0].metadata.name}' 2>/dev/null)"
	[[ -n "$pod" ]] && kubectl -n "$NS" get pod "$pod" -o jsonpath='{.status.conditions[?(@.type=="Ready")].status}' | grep -q True
}

warm_images_ready() {
	kubectl -n "$NS" get sandboxpool "$SBX_POOL" -o jsonpath='{.status.warmImages[*].cachedFastlets}' 2>/dev/null | grep -qv '^0*$'
}

agent_pod() {
	kubectl -n "$NS" get pods -l component=firecracker-runtime -o jsonpath='{.items[0].metadata.name}' 2>/dev/null
}

agent_leases_drained() {
	local pod uid
	pod="$(agent_pod)"
	uid="$(kubectl -n "$NS" get pod "$pod" -o jsonpath='{.metadata.uid}')"
	kubectl exec -n "$NS" "$pod" -c firecracker-agent -- sh -c \
		"curl -fsS --unix-socket /run/fast-sandbox/firecracker/runtime.sock -H 'Content-Type: application/json' -d '{\"podUid\":\"$uid\",\"namespace\":\"$NS\"}' http://firecracker-agent/v1/list-leases" \
		| grep -q '"leases":\[\]'
}

# p2p_roster_ready reports whether the node-local P2P daemon (dart) has
# joined the cluster: its admin /admin/members must list all agent pods
# (each hostNetwork pod IP == a node, so every member is a peer).
p2p_roster_ready() { # pod expected-members
	local pod="$1" expected="$2"
	local members
	members="$(kubectl exec -n "$NS" "$pod" -c firecracker-agent -- sh -c \
		'curl -fsS --noproxy "*" http://127.0.0.1:8147/admin/members' 2>/dev/null || true)"
	[[ "$(printf '%s' "$members" | grep -o '"id":' | wc -l | tr -d ' ')" == "$expected" ]]
}

jails_cleaned() {
	local node
	node="$(kind_node)"
	# removeJailRoot removes <state>/jails/<exec>/<id> per sandbox; the
	# exec-level dir (jails/firecracker) is permanent and must be empty.
	[[ -z "$(docker exec "$node" sh -c 'ls -A /var/lib/fast-sandbox/firecracker/jails/firecracker 2>/dev/null' || true)" ]]
}

# --- failure dump --------------------------------------------------------------
on_error() { # task
	local task="$1"
	if [[ "$AUTO_CLEAN" == 1 ]]; then
		log "up failed at $task; --auto-clean: running down"
		down >/dev/null 2>&1 || true
	fi
	failure_dump "$task"
	printf '\033[1;31m[firecracker-integration] FAILED at %s; dump: %s\033[0m\n' \
		"$task" "$LOGS_DIR/failure-$task-*.txt" >&2
}

failure_dump() { # task
	# Separate declarations: bash expands every word of a `local` command
	# before assigning, so referencing $task in the same statement would be an
	# unbound variable under set -u (the dump would die instead of dumping).
	local task="$1"
	local dump="$LOGS_DIR/failure-$task-$(date +%s).txt"
	mkdir -p "$LOGS_DIR"
	{
		echo "=== integration-env failure: $task ($(date -u +%FT%TZ)) ==="
		env | grep -E '^(MINIO|KIND|FC_|SBX|IMG_|EXECD|WORK)=' || true
		echo "--- kind nodes ---"
		kind get nodes --name "$KIND_CLUSTER" 2>&1 || true
		echo "--- kind-create.log (tail) ---"
		tail -40 "$LOGS_DIR/kind-create.log" 2>&1 || true
		echo "--- pods ---"
		kubectl get pods -n "$NS" -o wide 2>&1 || true
		echo "--- controller logs (tail) ---"
		kubectl logs -n "$NS" deploy/fast-sandbox-controller --tail=80 2>&1 || true
		echo "--- agent logs (tail) ---"
		kubectl logs -n "$NS" daemonset/firecracker-runtime --tail=80 2>&1 || true
		echo "--- node readiness (labels + FirecrackerReady conditions) ---"
		kubectl get nodes -o custom-columns='NAME:.metadata.name,KVM:.metadata.labels.sandbox\.fast\.io/kvm,FC:.metadata.labels.fast-sandbox\.io/firecracker-node,READY:.status.conditions[?(@.type=="FirecrackerReady")].status' 2>&1 || true
		echo "--- fastlet logs (tail) ---"
		kubectl logs -n "$NS" -l app=sandbox-fastlet --tail=80 2>&1 || true
		echo "--- builder pods + logs (tail) ---"
		kubectl get pods -n "$NS" -l sandbox.fast.io/sandboxtemplate --show-labels 2>&1 || true
		kubectl logs -n "$NS" -l sandbox.fast.io/sandboxtemplate --tail=80 2>&1 || true
		echo "--- template ---"
		kubectl get sandboxtemplate -n "$NS" -o yaml 2>&1 || true
		echo "--- pool ---"
		kubectl get sandboxpool -n "$NS" "$SBX_POOL" -o yaml 2>&1 || true
		echo "--- minio docker logs (tail) ---"
		docker logs "$MINIO_CONTAINER" --tail=80 2>&1 || true
		echo "--- node kvm ---"
		local node
		node="$(kind get nodes --name "$KIND_CLUSTER" 2>/dev/null | head -1 || true)"
		[[ -n "$node" ]] && docker exec "$node" sh -c 'ls -l /dev/kvm; grep -c vmx /proc/cpuinfo' 2>&1 || true
	} > "$dump" 2>&1 || true
	log "failure dump: $dump"
}

# --- helpers ---------------------------------------------------------------------
kind_node() { kind get nodes --name "$KIND_CLUSTER" 2>/dev/null | head -1; }

kind_network() { # name of the docker network the node container is on
	local node
	node="$(kind_node)" || return 1
	docker inspect -f '{{range $k,$v := .NetworkSettings.Networks}}{{$k}} {{end}}' "$node" | tr ' ' '\n' | grep -v '^$' | head -1
}

mc() { docker run --rm --network host -v "$WORK/mc-config:/root/.mc" minio/mc "$@"; }

# gen-registry: compiled registryconfig JSON for one S3 credential (same
# pattern as scripts/firecracker-chain-e2e.sh).
gen_registry() { # host username password endpoint > registry.json
	mkdir -p "$GEN_DIR"
	cat > "$GEN_DIR/gen-registry.go" <<'EOF'
package main

import (
	"fmt"
	"os"

	"fast-sandbox/internal/registryconfig"
)

func main() {
	if len(os.Args) != 5 && len(os.Args) != 7 {
		fmt.Fprintln(os.Stderr, "usage: gen-registry <host> <username> <password> <endpoint> [write-username write-password]")
		os.Exit(1)
	}
	credential := registryconfig.Credential{
		Host: os.Args[1], Username: os.Args[2], Password: os.Args[3], Endpoint: os.Args[4],
	}
	if len(os.Args) == 7 {
		// Optional publish (write) pair: empty keeps the store read-only.
		credential.WriteUsername, credential.WritePassword = os.Args[5], os.Args[6]
	}
	compiled, err := registryconfig.NewCompiled([]registryconfig.Credential{credential})
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	payload, err := compiled.Marshal()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	os.Stdout.Write(payload)
}
EOF
	(cd "$REPO_ROOT" && GOTOOLCHAIN=local go run .integration-env-gen/gen-registry.go "$@")
}

# --- task 0: optional docker data-root relocation ---------------------------------
# DOCKER_DATA_ROOT (e.g. /data/docker) relocates /var/lib/docker — the
# images, build cache, and kind node container layers that dominate a small
# root disk. Opt-in: restarting docker affects everything running on the
# host, and existing images are NOT migrated (they are re-pulled/rebuilt).
ensure_docker_data_root() {
	# Opt-out with DOCKER_DATA_ROOT= (empty): hosts that must keep
	# /var/lib/docker on the root filesystem set it explicitly empty.
	if [[ -z "${DOCKER_DATA_ROOT+x}" ]]; then
		[[ -d /data ]] && DOCKER_DATA_ROOT="/data/docker" || return 0
	elif [[ -z "$DOCKER_DATA_ROOT" ]]; then
		return 0
	fi
	local current cfg=/etc/docker/daemon.json tmp
	current="$(docker info --format '{{.DockerRootDir}}' 2>/dev/null || true)"
	[[ "$current" == "$DOCKER_DATA_ROOT" ]] && return 0
	log "relocating docker data-root $current -> $DOCKER_DATA_ROOT (existing images are NOT migrated)"
	sudo_ mkdir -p "$DOCKER_DATA_ROOT"
	if [[ -f "$cfg" ]]; then
		tmp="$(mktemp)"
		jq --arg dr "$DOCKER_DATA_ROOT" '.["data-root"] = $dr' "$cfg" > "$tmp" \
			|| die "cannot merge $cfg (invalid JSON?); set data-root manually and re-run"
		sudo_ cp "$tmp" "$cfg"
		rm -f "$tmp"
	else
		printf '{"data-root": %s}\n' "$(jq -Rn --arg dr "$DOCKER_DATA_ROOT" '$dr')" | sudo_ tee "$cfg" >/dev/null
	fi
	sudo_ systemctl restart docker 2>/dev/null || sudo_ service docker restart
	wait_for "docker daemon ready after data-root move" 60 docker_info_ok
	pass "docker data-root at $DOCKER_DATA_ROOT"
}

docker_info_ok() { docker info >/dev/null 2>&1; }

# --- task 1: preflight + sysctl ----------------------------------------------------
# Missing tooling is installed automatically (kind/kubectl from official
# release binaries, jq from the package manager). Set SKIP_TOOL_INSTALL=1 to
# only verify and point at the manual install steps instead.
KIND_VERSION="${KIND_VERSION:-v0.24.0}"
KUBECTL_VERSION="${KUBECTL_VERSION:-v1.31.0}"
SKIP_TOOL_INSTALL="${SKIP_TOOL_INSTALL:-0}"
SKIP_LEFTOVER_CLEAN="${SKIP_LEFTOVER_CLEAN:-0}"
KIND_RETAIN="${KIND_RETAIN:-0}"

sudo_() { if [[ "$(id -u)" == 0 ]]; then "$@"; else sudo "$@"; fi; }

# docker_ensure_image pulls ref only when it is not already present locally:
# hosts without Docker Hub access preload images once and every later run
# skips the (failing) pull.
docker_ensure_image() { # ref
	if docker image inspect "$1" >/dev/null 2>&1; then
		log "using local image $1 (skipping pull)"
		return 0
	fi
	log "pulling image $1"
	docker pull -q "$1" >/dev/null \
		|| die "image $1 is not present locally and the pull failed (preload it: docker pull $1)"
}

install_release_binary() { # name version url
	local name="$1" version="$2" url="$3" tmp
	log "installing $name $version -> /usr/local/bin/$name"
	tmp="$(mktemp -d)"
	curl -fL --retry 3 -o "$tmp/$name" "$url" \
		|| die "download $name failed ($url); install it manually or retry"
	sudo_ install -m 0755 "$tmp/$name" "/usr/local/bin/$name"
	rm -rf "$tmp"
}

ensure_tool() { # name
	local name="$1"
	if command -v "$name" >/dev/null 2>&1; then
		return 0
	fi
	if [[ "$SKIP_TOOL_INSTALL" == 1 ]]; then
		die "$name is required (SKIP_TOOL_INSTALL=1: install it manually, see logs/environment.txt)"
	fi
	case "$name" in
		kind)
			install_release_binary kind "$KIND_VERSION" \
				"https://github.com/kubernetes-sigs/kind/releases/download/$KIND_VERSION/kind-linux-amd64"
			;;
		kubectl)
			install_release_binary kubectl "${KUBECTL_VERSION#v}" \
				"https://dl.k8s.io/release/$KUBECTL_VERSION/bin/linux/amd64/kubectl"
			;;
		jq)
			log "installing jq via package manager"
			if command -v apt-get >/dev/null 2>&1; then
				sudo_ apt-get install -y jq >/dev/null
			elif command -v yum >/dev/null 2>&1; then
				sudo_ yum install -y jq >/dev/null
			elif command -v apk >/dev/null 2>&1; then
				sudo_ apk add --no-cache jq >/dev/null
			else
				die "no supported package manager to install jq; install it manually"
			fi
			;;
		*)
			die "$name is required; install it manually"
			;;
	esac
	command -v "$name" >/dev/null 2>&1 || die "$name installation failed"
}

preflight() {
	command -v docker >/dev/null || die "docker is required"
	command -v go >/dev/null || die "go is required (>=1.25, used by make images and gen-registry)"
	ensure_tool kind
	ensure_tool kubectl
	ensure_tool jq
	docker info >/dev/null 2>&1 || die "docker daemon is not reachable"
	local cgdriver cgver
	cgdriver="$(docker info --format '{{.CgroupDriver}}' 2>/dev/null || true)"
	cgver="$(docker info --format '{{.CgroupVersion}}' 2>/dev/null || true)"
	log "docker cgroup driver=$cgdriver version=$cgver"
	# kind requires cgroup v2: on v1 hosts kubelet fails to create the
	# kubepods cgroup ("failed to initialize top level QOS containers")
	# regardless of the docker cgroup driver.
	if [[ "$cgver" == "1" ]]; then
		die "docker cgroup Version is 1; kind requires cgroup v2. Enable it with the kernel cmdline 'systemd.unified_cgroup_hierarchy=1' (update-grub / grub2-mkconfig) and reboot, then verify 'docker info' shows Cgroup Version: 2"
	fi
	[[ -e /dev/kvm ]] || die "/dev/kvm is missing on this host (KVM required)"
	docker_ensure_image "$MINIO_IMAGE"
	docker_ensure_image minio/mc
	preflight_disk
	pass "preflight"
}

# preflight_disk fails fast when the filesystems that will hold the heavy
# data (docker images/build cache, kind nodes, MinIO artifact sets, the 60G
# sparse XFS state root) lack headroom — an ENOSPC mid-build or mid-snapshot
# is far more expensive to recover from than an upfront error. It also warns
# when /data is not a separate mount, because then every "under /data" path
# still consumes the root filesystem.
preflight_disk() {
	local target avail_kb
	local min_kb=$((20 * 1024 * 1024))
	local -a targets=("$WORK" "$MINIO_DATA" "${XFS_LOOP_FILE%/*}")
	if [[ -d /data ]] && [[ "$(findmnt -no TARGET --target /data 2>/dev/null)" == "/" ]]; then
		log "note: /data is not a separate mount; WORK/MinIO/XFS/docker still consume the root filesystem"
	fi
	for target in "${targets[@]}"; do
		[[ -e "$target" ]] || continue
		avail_kb="$(df -Pk "$target" 2>/dev/null | awk 'NR==2 {print $4}')"
		[[ "$avail_kb" =~ ^[0-9]+$ ]] || continue
		if [[ "$avail_kb" -lt "$min_kb" ]]; then
			die "$target has $((avail_kb / 1024))MiB free; at least 20GiB is required (docker images/build cache, kind nodes, a multi-GiB artifact set, XFS state root). Free space (docker system prune -af, old /data logs and published sets) or move WORK/MINIO_DATA/XFS_LOOP_FILE/DOCKER_DATA_ROOT onto a larger mount"
		fi
		log "disk headroom: $target has $((avail_kb / 1024 / 1024))GiB free"
	done
}

sysctl_set() {
	local current
	current="$(sysctl -n fs.inotify.max_user_instances)"
	[[ "$current" -ge "$INOTIFY_VALUE" ]] && return 0
	echo "$current" > "$SYSCTL_BACKUP"
	log "sysctl fs.inotify.max_user_instances: $current -> $INOTIFY_VALUE"
	sudo sysctl -w fs.inotify.max_user_instances="$INOTIFY_VALUE" >/dev/null
}

sysctl_restore() {
	[[ -f "$SYSCTL_BACKUP" ]] || return 0
	local previous
	previous="$(cat "$SYSCTL_BACKUP")"
	log "restoring fs.inotify.max_user_instances -> $previous"
	sudo sysctl -w fs.inotify.max_user_instances="$previous" >/dev/null || true
	rm -f "$SYSCTL_BACKUP"
}

# --- XFS StateRoot (reflink CoW per-sandbox rootfs) ---------------------------
# The per-instance rootfs copy is a full copy on ext4 (~2.5s per sandbox,
# images.go copyReflinkOrCopy). Mounting an XFS loop image at
# /var/lib/fast-sandbox (passed into the kind node, the runtime plan's
# StateRoot lives under it) turns the copy into a CoW reflink (~ms).
# Disable with XFS_STATEROOT=0; the plain directory then works as before.
XFS_STATEROOT="${XFS_STATEROOT:-1}"
# The loop image backing the StateRoot lives on /data for the same reason
# as MINIO_DATA: it is SPARSE and grows with every artifact the node caches
# (golden set, snapshot staging, P2P block caches). On a full root disk the
# sparse file cannot extend and XFS turns write failures into EIO even
# while reporting free space. Override XFS_LOOP_FILE to relocate.
XFS_LOOP_FILE="${XFS_LOOP_FILE:-/data/fast-sandbox.img}"
# The default comfortably covers the snapshot workflows: the golden set
# (~3G) + two 8GiB P2P block caches + transient dump staging (~4G) + the
# cold pull of a second multi-GiB published snapshot set, with headroom for
# repeated verify-snapshot runs. Override down for constrained hosts.
XFS_SIZE="${XFS_SIZE:-60G}"
XFS_MOUNT_POINT="${XFS_MOUNT_POINT:-/var/lib/fast-sandbox}"

ensure_xfsprogs() {
	command -v mkfs.xfs >/dev/null 2>&1 && return 0
	log "installing xfsprogs (mkfs.xfs)"
	if command -v apt-get >/dev/null 2>&1; then
		sudo_ apt-get install -y xfsprogs >/dev/null
	elif command -v yum >/dev/null 2>&1; then
		sudo_ yum install -y xfsprogs >/dev/null
	else
		die "xfsprogs not installed and no supported package manager"
	fi
}

stateroot_xfs_up() {
	[[ "$XFS_STATEROOT" == 1 ]] || {
		log "XFS StateRoot disabled (XFS_STATEROOT=0); per-sandbox rootfs pays a full copy"
		return 0
	}
	if findmnt -no FSTYPE "$XFS_MOUNT_POINT" 2>/dev/null | grep -qx xfs; then
		log "XFS StateRoot already mounted at $XFS_MOUNT_POINT: $(findmnt -no SOURCE,FSTYPE "$XFS_MOUNT_POINT")"
		xfs_assert_size "$(findmnt -no SOURCE "$XFS_MOUNT_POINT")"
		pass "XFS StateRoot ready (reflink CoW rootfs)"
		return 0
	fi
	ensure_xfsprogs
	if [[ -f "$XFS_LOOP_FILE" ]]; then
		xfs_assert_size "$XFS_LOOP_FILE"
	fi
	if [[ ! -f "$XFS_LOOP_FILE" ]]; then
		log "creating sparse XFS image $XFS_LOOP_FILE (virtual $XFS_SIZE)"
		truncate -s "$XFS_SIZE" "$XFS_LOOP_FILE"
		sudo_ mkfs.xfs -f "$XFS_LOOP_FILE" >/dev/null 2>&1 || die "mkfs.xfs failed on $XFS_LOOP_FILE"
	fi
	sudo_ mkdir -p "$XFS_MOUNT_POINT"
	sudo_ mount -o noatime "$XFS_LOOP_FILE" "$XFS_MOUNT_POINT" \
		|| die "mount $XFS_LOOP_FILE at $XFS_MOUNT_POINT failed (loop support? try XFS_STATEROOT=0)"
	# probe: reflink must actually work on the resulting filesystem. The
	# fresh mount is root-owned, so the probe file is written through sudo_
	# as well (a non-root runner cannot write it directly).
	local a b
	a="$XFS_MOUNT_POINT/.reflink-a"
	b="$XFS_MOUNT_POINT/.reflink-b"
	printf 'probe' | sudo_ tee "$a" >/dev/null
	if sudo_ cp --reflink=always "$a" "$b"; then
		sudo_ rm -f "$a" "$b"
		pass "XFS StateRoot ready (reflink CoW rootfs)"
	else
		sudo_ rm -f "$a" "$b"
		die "reflink probe failed on $XFS_MOUNT_POINT (CoW rootfs would not work)"
	fi
}

# xfs_assert_size fails loudly when an existing image (or mounted source)
# is smaller than XFS_SIZE: up reuses present images, so a size bump after a
# partial down would otherwise be silently ignored.
xfs_assert_size() { # path-or-loop-source
	local source="$1" actual_bytes want_bytes
	if [[ -b "$source" ]]; then
		# A mounted loop device: the backing file may already be gone (an
		# orphaned mount from an interrupted down); blockdev still reports
		# the attached size.
		actual_bytes="$(blockdev --getsize64 "$source" 2>/dev/null || echo 0)"
	elif [[ -f "$source" ]]; then
		actual_bytes="$(stat -c%s "$source" 2>/dev/null || echo 0)"
	else
		return 0
	fi
	want_bytes="$(numfmt --from=iec "$XFS_SIZE" 2>/dev/null || echo 0)"
	[[ "$actual_bytes" -gt 0 && "$want_bytes" -gt 0 ]] || return 0
	if [[ "$actual_bytes" -lt "$want_bytes" ]]; then
		die "existing XFS image $source is $actual_bytes bytes but XFS_SIZE=$XFS_SIZE; it would be silently reused. Run 'integration-env.sh down' (and remove $XFS_LOOP_FILE if it survives) to recreate it"
	fi
}

stateroot_xfs_down() {
	[[ "$XFS_STATEROOT" == 1 ]] || return 0
	if findmnt -no SOURCE "$XFS_MOUNT_POINT" 2>/dev/null | grep -q "$(basename "$XFS_LOOP_FILE")"; then
		log "unmounting XFS StateRoot $XFS_MOUNT_POINT"
		sudo_ umount "$XFS_MOUNT_POINT"
	fi
	rm -f "$XFS_LOOP_FILE"
}

build_images() {
	log "building images (controller/fastlet/fastlet-proxy/sandbox-proxy/janitor/agent)"
	(cd "$REPO_ROOT" && make images COMPONENT=controller >/dev/null)
	(cd "$REPO_ROOT" && make images COMPONENT=fastlet >/dev/null)
	(cd "$REPO_ROOT" && make images COMPONENT=fastlet-proxy >/dev/null)
	(cd "$REPO_ROOT" && make images COMPONENT=sandbox-proxy >/dev/null)
	(cd "$REPO_ROOT" && make images COMPONENT=janitor >/dev/null)
	(cd "$REPO_ROOT" && make images COMPONENT=firecracker-runtime >/dev/null)
	log "building sandboxtemplate-builder image"
	# The Dockerfile defaults GOPROXY to proxy.golang.org, which is unreachable
	# on some hosts. Inherit the host's `go env GOPROXY` (same mirror the rest of
	# the build uses) so no manual --build-arg is needed. A GOPROXY in
	# DOCKER_BUILD_FLAGS still wins because it appears later on the command line;
	# an empty host value is skipped so it never overrides the Dockerfile default.
	builder_goproxy="$(go env GOPROXY)"
	builder_goproxy_arg=()
	if [[ -n "$builder_goproxy" ]]; then
		builder_goproxy_arg=(--build-arg "GOPROXY=$builder_goproxy")
	fi
	# shellcheck disable=SC2086
	docker build "${builder_goproxy_arg[@]}" ${DOCKER_BUILD_FLAGS:-} --quiet --platform linux/amd64 \
		--build-arg "OCI_TOOLS_IMAGE=${OCI_TOOLS_IMAGE:-fast-sandbox/oci-tools:dev}" -t "$IMG_BUILDER" \
		-f "$REPO_ROOT/build/Dockerfile.sandboxtemplate-builder" "$REPO_ROOT" >/dev/null
	log "building fastctl (host CLI)"
	mkdir -p "$WORK/bin"
	(cd "$REPO_ROOT" && GOTOOLCHAIN=local go build -o "$WORK/bin/fastctl" ./cmd/fastctl)
	log "building gen-endpoint (proxy route helper)"
	write_gen_endpoint_source
	(cd "$REPO_ROOT" && GOTOOLCHAIN=local go build -o "$WORK/bin/gen-endpoint" .integration-env-gen/gen-endpoint.go)
	pass "images built"
}

write_gen_endpoint_source() {
	mkdir -p "$GEN_DIR" "$WORK/bin"
	cat > "$GEN_DIR/gen-endpoint.go" <<'EOF'
// Command gen-endpoint resolves the central-proxy route of a Sandbox port.
//
// Daemon mode (--daemon <socket> <grpc-endpoint>) keeps the FastPath gRPC
// connection warm and serves resolves over a unix-socket HTTP endpoint, so
// latency measurement does not pay process spawn / connection setup per
// probe:
//
//	GET http://localhost/resolve?ns=<ns>&name=<name>&port=<port>
//	-> "<proxy endpoint path>\t<route credential>" (text/plain)
//
// One-shot mode prints the same line for the given arguments.
package main

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"os"
	"strconv"
	"time"

	fastpathv2 "fast-sandbox/api/proto/v2"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func resolve(client fastpathv2.FastPathServiceClient, ns, name string, port uint32) (string, string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	resp, err := client.ResolveEndpoint(ctx, &fastpathv2.ResolveEndpointRequest{
		Sandbox: &fastpathv2.SandboxReference{NamespacedName: &fastpathv2.NamespacedName{Namespace: ns, Name: name}},
		Target:  &fastpathv2.EndpointTarget{Target: &fastpathv2.EndpointTarget_Port{Port: port}},
		// DIRECT_FASTLET_PROXY: the endpoint is the assigned fastlet's
		// fastlet-proxy (:5780), resolved from the durable assignment
		// ANNOTATION — no dependency on the eventually-consistent
		// status.placement projection or the central sandbox-proxy.
		AccessMode: fastpathv2.EndpointAccessMode_DIRECT_FASTLET_PROXY,
	})
	if err != nil {
		return "", "", err
	}
	credential := ""
	for header, value := range resp.GetRequiredHeaders() {
		if header == "X-Fast-Sandbox-Route-Credential" {
			credential = value
		}
	}
	return resp.GetProxyEndpoint(), credential, nil
}

func dial(endpoint string) *grpc.ClientConn {
	conn, err := grpc.Dial(endpoint, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	return conn
}

func daemon(socketPath, endpoint string) {
	_ = os.Remove(socketPath)
	listener, err := net.Listen("unix", socketPath)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	_ = os.Chmod(socketPath, 0o660)
	conn := dial(endpoint)
	defer conn.Close()
	client := fastpathv2.NewFastPathServiceClient(conn)
	// Warm the connection before any measurement starts.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	_, _ = client.ListSandboxes(ctx, &fastpathv2.ListSandboxesRequest{})
	cancel()

	mux := http.NewServeMux()
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	mux.HandleFunc("/resolve", func(w http.ResponseWriter, r *http.Request) {
		query := r.URL.Query()
		ns, name, portValue := query.Get("ns"), query.Get("name"), query.Get("port")
		port, err := strconv.ParseUint(portValue, 10, 32)
		if err != nil || ns == "" || name == "" {
			http.Error(w, "ns/name/port are required", http.StatusBadRequest)
			return
		}
		// The third output field is the ResolveEndpoint wall time, so the
		// probe can split control-plane resolve cost from the curl data
		// path without relying on curl header support.
		started := time.Now()
		path, credential, err := resolve(client, ns, name, uint32(port))
		if err != nil {
			http.Error(w, err.Error(), http.StatusServiceUnavailable)
			return
		}
		fmt.Fprintf(w, "%s\t%s\t%dms\n", path, credential, time.Since(started).Milliseconds())
	})
	server := &http.Server{Handler: mux}
	if err := server.Serve(listener); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func main() {
	if len(os.Args) == 4 && os.Args[1] == "--daemon" {
		daemon(os.Args[2], os.Args[3])
		return
	}
	if len(os.Args) != 5 {
		fmt.Fprintln(os.Stderr, "usage: gen-endpoint <grpc-endpoint> <namespace> <sandbox-name> <port> | gen-endpoint --daemon <socket> <grpc-endpoint>")
		os.Exit(1)
	}
	conn := dial(os.Args[1])
	defer conn.Close()
	port, err := strconv.ParseUint(os.Args[4], 10, 32)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	path, credential, err := resolve(fastpathv2.NewFastPathServiceClient(conn), os.Args[2], os.Args[3], uint32(port))
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	fmt.Printf("%s\t%s\n", path, credential)
}
EOF
}

# --- task 2: kind cluster -------------------------------------------------------------
# KIND_NODE_IMAGE overrides the kindest/node image (e.g. a local mirror when
# registry.k8s.io is unreachable); the script pulls it explicitly first so a
# slow/blocked pull fails loudly instead of inside kind create.
# KIND_RETAIN=1 keeps the failed node container for diagnosis (kind --retain).
kind_up() {
	local create_args=() kind_config="$KIND_CONFIG"
	[[ "$KIND_RETAIN" == 1 ]] && create_args+=(--retain)
	if [[ "$KIND_SINGLE" == "1" ]]; then
		# KIND_SINGLE=1 strips the worker node (P2P becomes cache-only).
		kind_config="$WORK/kind-firecracker-single.yaml"
		sed '/^- role: worker/,$d' "$KIND_CONFIG" > "$kind_config"
		log "single-node topology (KIND_SINGLE=1: no worker, no peer traffic)"
	fi
	if [[ -n "$(kind get clusters 2>/dev/null | grep -x "$KIND_CLUSTER" || true)" ]]; then
		local node_count
		node_count="$(kubectl get nodes --no-headers 2>/dev/null | wc -l | tr -d ' ')"
		if [[ "$KIND_SINGLE" != "1" && "$node_count" -lt 2 ]]; then
			log "WARNING: existing $node_count-node cluster cannot grow a worker; run 'integration-env.sh down' first for the two-node P2P topology"
		fi
		log "cluster $KIND_CLUSTER already exists; reusing (run down first for a clean rebuild)"
	else
		if [[ -n "${KIND_NODE_IMAGE:-}" ]]; then
			log "pulling kind node image $KIND_NODE_IMAGE (this can take minutes)"
			docker_ensure_image "$KIND_NODE_IMAGE"
			log "creating cluster with node image $KIND_NODE_IMAGE"
			kind create cluster --name "$KIND_CLUSTER" --image "$KIND_NODE_IMAGE" \
				"${create_args[@]}" --config "$kind_config" > "$LOGS_DIR/kind-create.log" 2>&1 \
				|| fail "kind create failed (full log: $LOGS_DIR/kind-create.log)"
		else
			log "creating cluster (pulling kindest/node may take minutes; set KIND_NODE_IMAGE to a mirror if it fails)"
			kind create cluster --name "$KIND_CLUSTER" --config "$kind_config" \
				"${create_args[@]}" > "$LOGS_DIR/kind-create.log" 2>&1 \
				|| fail "kind create failed (full log: $LOGS_DIR/kind-create.log)"
		fi
		pass "kind cluster created"
	fi
	local node
	for node in $(kubectl get nodes -o jsonpath='{.items[*].metadata.name}'); do
		docker exec "$node" sh -c 'test -e /dev/kvm' || die "KVM not visible inside the kind node container $node"
		log "node $node: KVM visible (readiness labels are applied by the firecracker-runtime agent)"
	done
	if [[ "$KIND_SINGLE" != "1" ]]; then
		# Multi-node kind keeps the control-plane tainted (NoSchedule),
		# which would strand half the topology: every firecracker workload
		# (agent DaemonSet, fastlet pool, builder) must be schedulable on
		# BOTH nodes for the P2P assertions to see two peers.
		kubectl taint nodes --all node-role.kubernetes.io/control-plane- >/dev/null 2>&1 || true
		log "control-plane taint removed (both nodes schedulable for the P2P topology)"
	fi
	pass "kind cluster ready (kvm passthrough + labels on every node)"
}

# --- task 3: MinIO + credentials -------------------------------------------------------
minio_up() {
	docker rm -f "$MINIO_CONTAINER" >/dev/null 2>&1 || true
	# The MinIO container writes its object store as root, so a previous
	# run's data can only be purged through sudo_ (a non-root runner would
	# fail on every part.* file and abort the whole up).
	sudo_ rm -rf "$MINIO_DATA"
	sudo_ mkdir -p "$MINIO_DATA"
	local net
	net="$(kind_network)"
	# Joining the kind network avoids docker-proxy/hairpin reachability
	# issues: pods and the node container talk to the container IP directly,
	# while 127.0.0.1 publishing keeps host-side mc/curl working.
	docker run -d --name "$MINIO_CONTAINER" --network "$net" \
		-p 127.0.0.1:"$MINIO_PORT":9000 -p 127.0.0.1:9001:9001 \
		-e MINIO_ROOT_USER="$MINIO_AK" -e MINIO_ROOT_PASSWORD="$MINIO_SK" \
		-v "$MINIO_DATA:/data" \
		"$MINIO_IMAGE" server /data --console-address ":9001" >/dev/null
	for attempt in $(seq 1 30); do
		if curl -fsS "http://127.0.0.1:$MINIO_PORT/minio/health/live" >/dev/null 2>&1; then break; fi
		sleep 1
		[[ "$attempt" == 30 ]] && die "MinIO did not become healthy"
	done
	# /health/live answers before the S3 API finishes initializing; retry the
	# mc alias until the server really accepts credentials.
	for attempt in $(seq 1 30); do
		if mc alias set chain "http://127.0.0.1:$MINIO_PORT" "$MINIO_AK" "$MINIO_SK" >/dev/null 2>&1; then break; fi
		sleep 1
		[[ "$attempt" == 30 ]] && die "MinIO S3 API not initialized (mc alias failed)"
	done
	mc mb "chain/$MINIO_BUCKET" >/dev/null
	pass "MinIO up (bucket=$MINIO_BUCKET)"
}

# resolve the endpoint pods inside the kind node container use for MinIO:
# the container's own IP on the kind network (container-to-container on the
# docker bridge needs no port publishing). Override with MINIO_ENDPOINT.
resolve_minio_endpoint() {
	if [[ -n "$MINIO_ENDPOINT" ]]; then
		log "task 3: MinIO endpoint (env): $MINIO_ENDPOINT"
	else
		local net ips ip
		net="$(kind_network)"
		ips="$(docker inspect -f '{{range $k,$v := .NetworkSettings.Networks}}{{$k}} {{$v.IPAddress}} {{end}}' "$MINIO_CONTAINER")"
		ip="$(printf '%s' "$ips" | tr ' ' '\n' | grep -A1 -x "^$net$" | tail -1)"
		[[ -n "$ip" ]] || die "could not find the MinIO IP on network $net (inspect: $ips)"
		MINIO_ENDPOINT="http://$ip:$MINIO_PORT"
		log "task 3: MinIO endpoint (kind network IP): $MINIO_ENDPOINT"
	fi
	local net
	net="$(kind_network)"
	docker run --rm --network "$net" minio/mc alias set chain \
		"$MINIO_ENDPOINT" "$MINIO_AK" "$MINIO_SK" >/dev/null 2>&1 \
		|| die "MinIO unreachable from the kind network at $MINIO_ENDPOINT (override MINIO_ENDPOINT; check host firewalld/iptables if the container IP also fails)"
	pass "MinIO reachable from the kind network"
}

# artifact_store_config writes the shared artifact-store ConfigMap
# (config/artifact-store): the single source of truth for the builder
# publish target, the agent pull root and the control-plane policy
# resolution. Callers re-apply it after a kustomize sweep so the repo
# defaults never overwrite the local MinIO values.
artifact_store_config() {
	kubectl -n "$NS" create configmap fast-sandbox-artifact-store \
		--from-literal=store="$STORE_ROOT" \
		--from-literal=endpoint="$MINIO_ENDPOINT" \
		--dry-run=client -o yaml | kubectl apply -f - >/dev/null
}

# agent_write_credential_up installs the write-credential registry secret the
# runtime-agent publishes snapshots/checkpoints with. MinIO root keys are
# already read-write, so the same pair is reused as the write pair. Shared by
# verify-snapshot and verify-pause (both roll the agent + publish).
agent_write_credential_up() {
	local host
	host="${MINIO_ENDPOINT#http://}"
	host="${host#https://}"
	gen_registry "$host" "$MINIO_AK" "$MINIO_SK" "$MINIO_ENDPOINT" "$MINIO_AK" "$MINIO_SK" \
		> "$WORK/agent-registry-write.json"
	jq -e '.credentials[0].writeUsername' "$WORK/agent-registry-write.json" >/dev/null \
		|| fail "generated agent registry carries no write credential"
	kubectl -n "$NS" create secret generic fast-sandbox-agent-registry \
		--from-file=registry.json="$WORK/agent-registry-write.json" \
		--dry-run=client -o yaml | kubectl apply -f - >/dev/null
}

credentials_up() {
	# The secrets land in the platform namespace; make sure it exists even
	# when controller_up has not run yet (e.g. resume after a partial up).
	kubectl create namespace "$NS" --dry-run=client -o yaml | kubectl apply -f - >/dev/null
	local host
	host="${MINIO_ENDPOINT#http://}"
	host="${host#https://}"
	# Publish credentials: SecretKeyRef'd by the builder Pod (same namespace
	# as the template).
	kubectl -n "$NS" create secret generic sandbox-oss-credentials \
		--from-literal=accessKeyId="$MINIO_AK" \
		--from-literal=secretAccessKey="$MINIO_SK" \
		--from-literal=endpoint="$MINIO_ENDPOINT" \
		--from-literal=region=us-east-1 \
		--dry-run=client -o yaml | kubectl apply -f - >/dev/null
	# Pull credentials for the runtime-agent (compiled registryconfig).
	gen_registry "$host" "$MINIO_AK" "$MINIO_SK" "$MINIO_ENDPOINT" > "$WORK/agent-registry.json"
	jq -e . "$WORK/agent-registry.json" >/dev/null || die "generated agent registry.json is invalid"
	kubectl -n "$NS" create secret generic fast-sandbox-agent-registry \
		--from-file=registry.json="$WORK/agent-registry.json" \
		--dry-run=client -o yaml | kubectl apply -f - >/dev/null
	# Shared artifact store: the builder publish target, agent pull root and
	# control-plane store all come from this one ConfigMap.
	artifact_store_config
	# Pull credentials for the fastlet (pool-compiled registry).
	kubectl -n "$NS" create secret docker-registry registry-minio \
		--docker-server="$host" --docker-username="$MINIO_AK" --docker-password="$MINIO_SK" \
		--dry-run=client -o yaml | kubectl apply -f - >/dev/null
	kubectl -n "$NS" create configmap fast-sandbox-registry \
		--from-literal="registries.yaml=registries:
  - host: $host
    secretRef:
      name: registry-minio
" \
		--dry-run=client -o yaml | kubectl apply -f - >/dev/null
	pass "credentials written"
}

# --- task 4: CRDs + controller ----------------------------------------------------------
controller_up() {
	kubectl apply -k "$REPO_ROOT/config/crd" >/dev/null
	kubectl apply -k "$REPO_ROOT/config/all-in-one" >/dev/null
	# The kustomization carries the repo default store; restore the local
	# MinIO values. Components read the mount per use, so the order relative
	# to pod start does not matter.
	artifact_store_config
	for image in "$IMG_CONTROLLER" "$IMG_FASTLET" "$IMG_FASTLET_PROXY" "$IMG_SANDBOX_PROXY" "$IMG_JANITOR" "$IMG_BUILDER" "$IMG_AGENT"; do
		kind load docker-image "$image" --name "$KIND_CLUSTER" >/dev/null
	done
	wait_for "controller deployment ready" 120 \
		kubectl -n "$NS" rollout status deploy/fast-sandbox-controller --timeout=10s
	for crd in sandboxpools sandboxtemplates sandboxes; do
		kubectl get crd "$crd.sandbox.fast.io" >/dev/null 2>&1 || die "CRD $crd missing"
	done
	pass "CRDs + controller ready"
}

# --- task 5: firecracker node assets + runtime DaemonSet --------------------
# (the agent readiness loop installs the firecracker assets and applies
# the node labels; this task also waits for both per node)
node_label_ready() { # node — the agent-applied firecracker scheduling label
	[[ "$(kubectl get node "$1" -o jsonpath='{.metadata.labels.fast-sandbox\.io/firecracker-node}')" == "true" ]]
}

node_condition_ready() { # node — the FirecrackerReady condition is True
	[[ "$(kubectl get node "$1" -o jsonpath='{.status.conditions[?(@.type=="FirecrackerReady")].status}')" == "True" ]]
}

agent_up() {
	kubectl apply -f "$REPO_ROOT/config/dev/agent-config.yaml" >/dev/null
	kubectl apply -f "$REPO_ROOT/config/dev/dart-service.yaml" >/dev/null
	kubectl apply -f "$REPO_ROOT/config/dev/agent-daemonset.yaml" >/dev/null
	# The merged installer DaemonSet is gone: the agent installs the
	# firecracker assets itself (superseded config/runtime-installers).
	kubectl -n "$NS" delete daemonset/firecracker-runtime-installer --ignore-not-found >/dev/null 2>&1 || true
	# The standalone janitor DaemonSet is superseded by the firecracker-
	# runtime sidecar on this cluster: two janitors would race on the same
	# node-cleanup control socket and double-sweep the same resources.
	# (Left here by a previous e2e-env setup on a reused cluster.)
	kubectl -n "$NS" delete daemonset/fast-sandbox-janitor --ignore-not-found >/dev/null 2>&1 || true
	wait_for "firecracker-runtime DaemonSet ready" 120 \
		kubectl -n "$NS" rollout status daemonset/firecracker-runtime --timeout=10s

	# Node readiness (the agent's own duty): every node must be labeled by
	# its agent pass — the labels gate the fastlet pool and the template
	# builder below, and they also prove the FC asset install succeeded.
	local node
	for node in $(kubectl get nodes -o jsonpath='{.items[*].metadata.name}'); do
		wait_for "node $node labeled ready by the agent" 300 node_label_ready "$node"
		# The condition rides the agent's recheck cadence (default 5m), so
		# the wait must cover a full period (300 attempts x 2s).
		wait_for "node $node FirecrackerReady condition" 300 node_condition_ready "$node"
		log "node $node: readiness labels + condition applied by the agent"
	done

	# P2P daemon (stage 2, node-local dart child): every agent pod must
	# have the daemon answering on the admin plane, and agent /v1/health
	# must report p2pUp=true (a missing daemon only degrades pulls to
	# direct S3, so this is a positive wiring assertion, not a readiness
	# gate).
	local pod uid node pods
	pods="$(kubectl -n "$NS" get pods -l component=firecracker-runtime -o jsonpath='{.items[*].metadata.name}')"
	for pod in $pods; do
		uid="$(kubectl -n "$NS" get pod "$pod" -o jsonpath='{.metadata.uid}')"
		node="$(kubectl -n "$NS" get pod "$pod" -o jsonpath='{.spec.nodeName}')"
		wait_for "dart admin /healthz on $node" 30 \
			kubectl exec -n "$NS" "$pod" -c firecracker-agent -- sh -c \
				"curl -fsS --noproxy '*' http://127.0.0.1:8147/healthz | grep -q ok"
		wait_for "agent health p2pUp on $node" 30 \
			kubectl exec -n "$NS" "$pod" -c firecracker-agent -- sh -c \
				"curl -fsS --noproxy '*' --unix-socket /run/fast-sandbox/firecracker/runtime.sock -H 'Content-Type: application/json' -d '{\"podUid\":\"$uid\",\"namespace\":\"$NS\"}' http://firecracker-agent/v1/health | grep -q '\"p2pUp\":true'"
		log "p2p: $node dart pid=$(kubectl exec -n "$NS" "$pod" -c firecracker-agent -- sh -c 'pgrep -x dart')"
	done
	# P2P roster: every daemon must see every other agent pod as a peer
	# before any warm pull, so the second node's pull can be served by the
	# first node's dart instead of the origin.
	local expected_members
	expected_members="$(printf '%s' "$pods" | wc -w | tr -d ' ')"
	for pod in $pods; do
		node="$(kubectl -n "$NS" get pod "$pod" -o jsonpath='{.spec.nodeName}')"
		wait_for "p2p roster full on $node ($expected_members members)" 90 \
			p2p_roster_ready "$pod" "$expected_members"
	done
	pass "firecracker-runtime agent healthy (UDS /v1/health) + P2P daemons up, roster=$expected_members"
}

# --- task 7: SandboxTemplate build -----------------------------------------------------------
# wait_succeeded waits for a condition while bailing out early (with a log
# dump) as soon as the probe reports the terminal Failed state.
wait_succeeded() { # description attempts probe probe_failed
	local description="$1" attempts="$2" probe="$3" probe_failed="$4" attempt=0
	while ! "$probe" >/dev/null 2>&1; do
		if "$probe_failed" >/dev/null 2>&1; then
			failure_dump "template-failed"
			fail "$description (template entered Failed)"
		fi
		attempt=$((attempt + 1))
		if [[ "$attempt" -ge "$attempts" ]]; then
			failure_dump "template-timeout"
			fail "$description (after $attempts attempts)"
		fi
		sleep 2
	done
	pass "$description"
}

template_up() {
	# Render SBX_IMAGE / EXECD into the sample so the documented overrides
	# really select what gets built (the builder pulls with
	# go-containerregistry, which ignores the docker daemon registry-mirrors,
	# so a mirror has to be spelled out in the reference itself). Defaults
	# reproduce the sample verbatim.
	local template_spec="$WORK/sandboxtemplate-firecracker.yaml"
	sed -e "s|^  image: .*|  image: $SBX_IMAGE|" \
		-e "s|^  execd: .*|  execd: $EXECD|" \
		"$REPO_ROOT/config/samples/sandboxtemplate-firecracker.yaml" > "$template_spec"
	grep -q "^  image: $SBX_IMAGE\$" "$template_spec" || die "could not render image=$SBX_IMAGE into the template spec"
	grep -q "^  execd: $EXECD\$" "$template_spec" || die "could not render execd=$EXECD into the template spec"
	kubectl apply -f "$template_spec" >/dev/null
	wait_succeeded "template phase=Succeeded" 300 template_succeeded template_failed
	local manifest_ref
	manifest_ref="$(kubectl_get "sandboxtemplate/$SBX_TEMPLATE" '{.status.manifestRef}')"
	[[ -n "$manifest_ref" ]] || fail "template manifestRef is empty"
	log "template manifestRef: $manifest_ref"
	assert_publish_layout
	pass "SandboxTemplate Succeeded + artifacts published"
}

assert_publish_layout() {
	local image_sha index_key index_json manifest_ref manifest_key manifest_json build_dir_key digest_size
	image_sha="$(printf '%s' "$SBX_IMAGE" | sha256sum | awk '{print $1}')"
	index_key="publish/index/$image_sha.json"
	index_json="$(mc cat "chain/$MINIO_BUCKET/$index_key")" || fail "index object missing: $index_key"
	[[ "$(printf '%s' "$index_json" | jq -r .image)" == "$SBX_IMAGE" ]] || fail "index.image does not match $SBX_IMAGE"
	manifest_ref="$(printf '%s' "$index_json" | jq -r .manifestRef)"
	[[ "$manifest_ref" == s3://* ]] || fail "manifestRef is not an s3 URL: $manifest_ref"
	manifest_key="${manifest_ref#s3://$MINIO_BUCKET/}"
	manifest_json="$(mc cat "chain/$MINIO_BUCKET/$manifest_key")" || fail "manifest object missing: $manifest_key"
	# index.artifactDigest is the sha256 of the manifest document. Hash the
	# raw object bytes (command substitution would strip the trailing
	# newline the digest was computed over).
	digest_size="$(printf '%s' "$index_json" | jq -r .artifactDigest)"
	[[ "$(mc cat "chain/$MINIO_BUCKET/$manifest_key" | sha256sum | awk '{print $1}')" == "$digest_size" ]] \
		|| fail "index.artifactDigest does not match sha256(manifest)"
	build_dir_key="$(dirname "$manifest_key")"
	for object in rootfs.ext4 vmstate.snap memory.snap SHA256SUMS manifest.json; do
		mc stat "chain/$MINIO_BUCKET/$build_dir_key/$object" >/dev/null 2>&1 \
			|| fail "artifact missing: $object"
	done
	# The manifest declares machine + guestNetwork (baked 172.30.0.3) and a
	# per-file sha256/sizeBytes list that must agree with the stored objects.
	[[ "$(printf '%s' "$manifest_json" | jq -r .guestNetwork.ip)" == "172.30.0.3" ]] \
		|| fail "manifest.guestNetwork.ip != 172.30.0.3"
	[[ "$(printf '%s' "$manifest_json" | jq -r .machine.vcpu)" == "1" ]] \
		|| fail "manifest.machine.vcpu != 1"
	local object
	while IFS= read -r object; do
		[[ -n "$object" ]] || continue
		local want_size stored_size
		want_size="$(printf '%s' "$manifest_json" | jq -r --arg n "$object" '.files[$n].sizeBytes')"
		[[ "$want_size" != "null" && -n "$want_size" ]] || fail "manifest.files has no entry for $object"
		stored_size="$(mc stat --json "chain/$MINIO_BUCKET/$build_dir_key/$object" 2>/dev/null | jq -r .size)"
		[[ "$stored_size" == "$want_size" ]] || fail "stored $object size $stored_size != manifest $want_size"
	done < <(printf '%s' "$manifest_json" | jq -r '.files | keys[]')
	pass "publish layout complete (index + manifest + artifacts, sizes match)"
}

# --- task 8: SandboxPool -----------------------------------------------------------------------
pool_up() {
	if [[ "$WARM_IMAGES" == "1" ]]; then
		# Optional preheat mode: warmImages pull the artifact set on every
		# fastlet node during up (fast delivery baselines; the second node
		# is still served by the first node's P2P peer).
		local warm_spec="$WORK/pool-firecracker-warm.yaml"
		render_firecracker_pool_spec "$REPO_ROOT/config/samples/pool-firecracker.yaml" "$warm_spec"
		kubectl apply -f "$warm_spec" >/dev/null
		wait_for "fastlet pod running" 150 fastlet_pod_ready
		wait_for "pool warmImages Ready" 300 warm_images_ready
		p2p_evidence "warm preheat"
		pass "fastlet Running + warmImages Ready (agent PinImage closed loop, P2P evidence captured)"
	else
		# On-demand is the standard stage-2 flow: apply the pool spec
		# WITHOUT the warmImages entry (it is the last section of the
		# manifest). No preheat — the first sandbox create on each node
		# pulls the artifact set through the P2P gateway; the evidence lands in the
		# verify stage (verify 5: P2P evidence).
		local cold_spec="$WORK/pool-firecracker-cold.yaml"
		sed '/^  warmImages:/,$d' "$REPO_ROOT/config/samples/pool-firecracker.yaml" > "$cold_spec"
		kubectl apply -f "$cold_spec" >/dev/null
		wait_for "fastlet pod running" 150 fastlet_pod_ready
		pass "fastlet Running, on-demand pull (default: first sandbox pulls through P2P)"
	fi
}

# p2p_evidence asserts the stage-2 outcome from the dart block-source
# counters (the metric itself stays DART-named): the
# published artifact set (rootfs/vmstate/memory) is pulled once per 4MiB
# block from the origin cluster-wide, and when more than one node served
# traffic the second node must have been fed by the first node's peer
# (block_source{peer} > 0). P2P is the standard data plane, so this runs as
# part of the environment flow, not as a separate experiment.
p2p_evidence() { # description
	local description="$1"
	local pods pod manifest_ref manifest_key build_dir expected_blocks=0
	local origin_total=0 peer_total=0 cache_total=0 size value source active_nodes=0 node_total
	manifest_ref="$(kubectl_get "sandboxtemplate/$SBX_TEMPLATE" '{.status.manifestRef}')"
	manifest_key="${manifest_ref#s3://$MINIO_BUCKET/}"
	build_dir="$(dirname "$manifest_key")"
	for object in rootfs.ext4 vmstate.snap memory.snap; do
		size="$(mc stat --json "chain/$MINIO_BUCKET/$build_dir/$object" 2>/dev/null | jq -r .size)"
		[[ "$size" =~ ^[0-9]+$ ]] || die "cannot stat published $object (publish incomplete?)"
		expected_blocks=$((expected_blocks + (size + 4194303) / 4194304))
	done
	pods="$(kubectl -n "$NS" get pods -l component=firecracker-runtime -o jsonpath='{.items[*].metadata.name}')"
	for pod in $pods; do
		node_total=0
		while read -r source value; do
			case "$source" in
				origin) origin_total=$((origin_total + value)); node_total=$((node_total + value)) ;;
				peer) peer_total=$((peer_total + value)); node_total=$((node_total + value)) ;;
				cache) cache_total=$((cache_total + value)); node_total=$((node_total + value)) ;;
			esac
		done < <(p2p_source_counters "$pod")
		[[ "$node_total" -gt 0 ]] && active_nodes=$((active_nodes + 1))
	done
	log "p2p evidence ($description): expected origin=$expected_blocks blocks; cluster origin=$origin_total peer=$peer_total cache=$cache_total active-nodes=$active_nodes"
	[[ "$origin_total" -ge "$expected_blocks" ]] || fail "cluster origin $origin_total < expected $expected_blocks blocks"
	[[ "$origin_total" -le $((expected_blocks + 4)) ]] \
		|| fail "origin amplified: $origin_total > $((expected_blocks + 4)): pulls were not deduplicated by the P2P layer"
	if [[ "$active_nodes" -ge 2 ]]; then
		[[ "$peer_total" -gt 0 ]] || fail "no peer traffic across $active_nodes nodes: the second node was not served by the peer"
		pass "P2P evidence ($description): origin ~1 fetch per block (cluster=$origin_total/$expected_blocks), peer=$peer_total, nodes=$active_nodes"
	else
		pass "P2P evidence ($description): origin ~1 fetch per block (cluster=$origin_total/$expected_blocks) on $active_nodes node (no peer needed)"
	fi
}

# --- task 9: sandbox + delivery ------------------------------------------------------------------
# --- fastctl: end-to-end driver through the central proxy ----------------------
# verify drives the full public surface with the host fastctl CLI: create /
# status / execd exec / delete all go through the Fast-Path gRPC API and the
# sandbox-proxy -> fastlet-proxy chain (never kubectl exec inside the
# fastlet). Port-forwards expose the in-cluster services to the host.
FASTCTL="$WORK/bin/fastctl"
GEN_ENDPOINT="$WORK/bin/gen-endpoint"
FASTPATH_LOCAL="127.0.0.1:19090"
SANDBOX_PROXY_LOCAL="http://127.0.0.1:18080"
FASTCTL_FLAGS=(--namespace "$NS" --endpoint "$FASTPATH_LOCAL" --proxy-endpoint "$SANDBOX_PROXY_LOCAL")

fastctl() { "$FASTCTL" "${FASTCTL_FLAGS[@]}" "$@"; }

PF_PIDS=()
GEN_DAEMON_PID=""
GEN_SOCKET="$WORK/gen-endpoint.sock"
FASTLET_IPS=()
FASTLET_PORTS=()
FASTLET_PIDS=()
FASTLET_ALLOCATED_PORT=""
FASTLET_RESOLVED_PORT=""
# FASTLET_NEXT_PORT hands out local forward ports; reset on every sweep and
# bumped by allocate_next_local_port so mid-verify additions never collide
# with ports that are still mapped to another pod.
FASTLET_NEXT_PORT=18081

port_forward_up() {
	local pid
	# tcp_listening degrades to "assume alive" without nc, and
	# allocate_next_local_port then cannot detect occupied ports: a stale
	# kubectl holding 18081 would silently answer every probe (observed as
	# persistent HTTP 400 from the wrong listener). Fail loudly instead.
	command -v nc >/dev/null 2>&1 || die "nc is required for local port-forward liveness checks (yum install -y nc)"
	[[ -x "$FASTCTL" ]] || die "fastctl not built ($FASTCTL); run up first"
	# A stale forward from an interrupted run holds the local ports and makes
	# the new kubectl port-forward exit immediately ("address already in
	# use"); sweep only forwards for OUR ports before starting. TERM first,
	# then KILL the stragglers: a forward whose process survives the TERM
	# keeps its local listener alive and makes the recreated forward fail
	# its bind while the STALE listener keeps answering probes on that port.
	pkill -f "kubectl -n $NS port-forward .* 19090:9090" 2>/dev/null || true
	sleep 0.2
	kubectl -n "$NS" port-forward deploy/fast-sandbox-controller 19090:9090 >/dev/null 2>&1 &
	pid=$!
	PF_PIDS+=("$pid")
	rebuild_fastlet_forwards
	wait_for "fastpath reachable via port-forward" 30 fastpath_reachable
}

# rebuild_fastlet_forwards kills every local fastlet-proxy forward and
# re-establishes one per CURRENT live fastlet pod, rebuilding the IP -> port
# map from scratch. It is the deterministic recovery for any drift between
# the map and the actual listeners (a straggler kubectl holding a local port
# makes probes land on a fastlet that lacks the new sandbox routes).
rebuild_fastlet_forwards() {
	# TERM first, then KILL the stragglers: a forward whose process survives
	# the TERM keeps its local listener alive and makes the recreated
	# forward fail its bind while the STALE listener keeps answering probes
	# on that port.
	pkill -f "kubectl -n $NS port-forward .*:5780" 2>/dev/null || true
	sleep 0.5
	pkill -9 -f "kubectl -n $NS port-forward .*:5780" 2>/dev/null || true
	sleep 0.2
	# The map is REBUILT from the current pod list on every sweep: entries
	# from a replaced pod incarnation would otherwise keep resolving onto a
	# dead forward (curl http=000) or onto a port a later sweep re-pointed
	# at a DIFFERENT live pod, whose fastlet-proxy answers 404 for the uid.
	FASTLET_IPS=()
	FASTLET_PORTS=()
	FASTLET_PIDS=()
	FASTLET_NEXT_PORT=18081
	local name ip port pid
	while read -r name ip; do
		[[ -n "$name" && -n "$ip" ]] || continue
		allocate_next_local_port
		if read -r port pid < <(start_fastlet_forward "$name" "$ip" "$FASTLET_ALLOCATED_PORT"); then
			fastlet_record_forward "$ip" "$port" "$pid"
		else
			log "port-forward for fastlet pod $name ($ip) could not be established"
		fi
	done < <(fastlet_pod_ip_list)
}

# fastlet_pod_ip_list prints the current "podName podIP" pairs of every
# live fastlet pod (all pools share the app=sandbox-fastlet label). Pods
# that are terminating (deletionTimestamp set) or not Running are excluded:
# a replacing pool pod appears while the old one is still draining, and a
# forward to the old pod would keep answering on the local port with a
# proxy store that never holds the NEW sandbox routes (issue #37 404s).
fastlet_pod_ip_list() {
	kubectl -n "$NS" get pods -l app=sandbox-fastlet -o json 2>/dev/null \
		| jq -r '.items[]
			| select(.metadata.deletionTimestamp == null)
			| select(.status.phase == "Running")
			| [.metadata.name, .status.podIP] | @tsv' 2>/dev/null
}

# fastlet_pod_name_for_ip resolves a pod IP (the DIRECT endpoint authority)
# back to the live pod name so a forward can be (re)established for it.
fastlet_pod_name_for_ip() { # ip
	local ip="$1"
	fastlet_pod_ip_list | awk -v ip="$ip" '$2 == ip { print $1; exit }'
}

# tcp_listening reports whether something answers on 127.0.0.1:$1. Without nc
# (probe tool missing) it assumes the forward is alive so healthy forwards
# are never churned.
tcp_listening() { # port
	if command -v nc >/dev/null 2>&1; then
		nc -z -w 1 127.0.0.1 "$1" >/dev/null 2>&1
	else
		return 0
	fi
}

# fastlet_mapped_port looks up the local forward port recorded for a pod IP
# together with the kubectl pid that serves it.
fastlet_mapped_port() { # ip -> "port pid"; rc 1 when not mapped
	local ip="$1" i
	for i in "${!FASTLET_IPS[@]}"; do
		if [[ "${FASTLET_IPS[$i]}" == "$ip" ]]; then
			printf '%s %s' "${FASTLET_PORTS[$i]}" "${FASTLET_PIDS[$i]}"
			return 0
		fi
	done
	return 1
}

# fastlet_unmap_ip drops the mapping of a pod IP and kills the forward that
# served it so the port can be reused by the replacement pod. Must be called
# in the shell that owns the map arrays (never inside a command substitution).
fastlet_unmap_ip() { # ip
	local ip="$1" i port
	for i in "${!FASTLET_IPS[@]}"; do
		[[ "${FASTLET_IPS[$i]}" != "$ip" ]] && continue
		port="${FASTLET_PORTS[$i]}"
		pkill -f "kubectl -n $NS port-forward .* $port:5780" 2>/dev/null || true
		unset 'FASTLET_IPS[i]' 'FASTLET_PORTS[i]' 'FASTLET_PIDS[i]'
	done
}

# fastlet_record_forward records a live forward in the map arrays (owner
# shell only — the arrays are otherwise lost to a command-substitution child).
fastlet_record_forward() { # ip port pid
	FASTLET_IPS+=("$1")
	FASTLET_PORTS+=("$2")
	FASTLET_PIDS+=("$3")
	PF_PIDS+=("$3")
}

# allocate_next_local_port picks the next free local port (owner shell only:
# FASTLET_NEXT_PORT must advance in the same shell that starts the forwards).
allocate_next_local_port() { # -> FASTLET_ALLOCATED_PORT
	local port="${FASTLET_NEXT_PORT:-18081}"
	if command -v nc >/dev/null 2>&1; then
		while nc -z -w 1 127.0.0.1 "$port" >/dev/null 2>&1; do
			port=$((port + 1))
		done
	fi
	FASTLET_NEXT_PORT=$((port + 1))
	FASTLET_ALLOCATED_PORT="$port"
}

# start_fastlet_forward starts one local forward to the pod's fastlet-proxy
# on the GIVEN local port and prints "port pid" once it answers. It has no
# side effects on the map arrays (callers record the mapping in their own
# shell), so it is safe under command substitution / process substitution.
# A kubectl that exits right away (bind collision, dead pod) is detected via
# kill -0 and treated as failure — a surviving STALE listener must never be
# mistaken for this forward (it would proxy to a pod that lacks the routes).
start_fastlet_forward() { # pod-name pod-ip local-port -> stdout "port pid"
	local name="$1" ip="$2" port="$3" pid attempt errf
	errf="$WORK/pf-start-${port}.err"
	kubectl -n "$NS" port-forward "pod/$name" "$port:5780" >/dev/null 2>"$errf" &
	pid=$!
	for attempt in $(seq 1 25); do
		if kill -0 "$pid" 2>/dev/null; then
			if tcp_listening "$port"; then
				rm -f "$errf"
				# Trailing newline is REQUIRED: read returns non-zero on EOF
				# when the last line lacks one, which made every caller's
				# "read -r port pid < <(start_fastlet_forward ...)" fail even
				# though the forward had started successfully.
				printf '%s %s\n' "$port" "$pid"
				return 0
			fi
		else
			break
		fi
		sleep 0.2
	done
	{
		printf '[firecracker-integration] start_fastlet_forward: FAILED pod=%s ip=%s port=%s (kubectl exited or never answered)\n' "$name" "$ip" "$port"
		sed 's/^/    pf> /' "$errf" 2>/dev/null || true
		rm -f "$errf"
	} | tee -a "$WORK/run.log" >&2
	kill "$pid" >/dev/null 2>&1 || true
	pkill -f "kubectl -n $NS port-forward .* $port:5780" 2>/dev/null || true
	return 1
}

# ensure_fastlet_forward maps a fastlet pod IP (the DIRECT endpoint
# authority) to a LIVE local port-forward, re-establishing the forward when
# needed and recording the mapping in the OWNER shell:
#   - the pod appeared after the last sweep (pool pod recreated mid-verify):
#     open its forward on demand;
#   - the recorded forward died with its pod (nothing listens on the port):
#     drop the stale mapping and forward to the replacement pod;
#   - the port answers but the mapped kubectl is gone (a straggler forward
#     holds the port): kill the straggler and rebuild, otherwise probes would
#     land on a fastlet that lacks the new routes.
# On success FASTLET_RESOLVED_PORT holds the local port. Must be called as a
# plain function (NOT in a command substitution) so the map updates stick.
ensure_fastlet_forward() { # pod-ip
	local ip="$1" port_pid port pid name
	if port_pid="$(fastlet_mapped_port "$ip")"; then
		port="${port_pid%% *}"
		pid="${port_pid#* }"
		if kill -0 "$pid" 2>/dev/null && tcp_listening "$port"; then
			FASTLET_RESOLVED_PORT="$port"
			return 0
		fi
		log "ensure_fastlet_forward: stale mapping for $ip (port ${port:-?}); re-establishing"
		fastlet_unmap_ip "$ip"
	fi
	name="$(fastlet_pod_name_for_ip "$ip")"
	if [[ -z "$name" ]]; then
		log "ensure_fastlet_forward: no live fastlet pod has IP $ip (stale assignment?)"
		return 1
	fi
	allocate_next_local_port
	port="$FASTLET_ALLOCATED_PORT"
	if read -r port pid < <(start_fastlet_forward "$name" "$ip" "$port"); then
		fastlet_record_forward "$ip" "$port" "$pid"
		FASTLET_RESOLVED_PORT="$port"
		return 0
	fi
	return 1
}

# resolve_daemon_up starts the resident route resolver: the FastPath gRPC
# connection is established once (no process spawn / HTTP2 dial per probe),
# so the measured data-plane latency reflects the chain, not the plumbing.
# Leftover daemons from interrupted runs are swept first (they hold the
# socket path); a stale binary is rebuilt on the spot.
resolve_daemon_up() {
	# A leftover daemon from an interrupted run keeps listening on the
	# socket path and interferes with readiness; sweep all of ours.
	pkill -f "gen-endpoint --daemon" 2>/dev/null || true
	sleep 0.3
	# grep without -q: -q closes the pipe on the first match and the writer
	# dies with SIGPIPE, which pipefail turns into a false "stale" verdict.
	if [[ ! -x "$GEN_ENDPOINT" ]] || ! "$GEN_ENDPOINT" 2>&1 | grep -- "--daemon" >/dev/null; then
		log "gen-endpoint binary missing or stale; rebuilding"
		write_gen_endpoint_source
		(cd "$REPO_ROOT" && GOTOOLCHAIN=local go build -o "$WORK/bin/gen-endpoint" .integration-env-gen/gen-endpoint.go)
	fi
	rm -f "$GEN_SOCKET"
	"$GEN_ENDPOINT" --daemon "$GEN_SOCKET" "127.0.0.1:19090" >/dev/null 2>&1 &
	GEN_DAEMON_PID=$!
	# readiness = the resolver actually answers, not just the socket node.
	wait_until "gen-endpoint daemon resolve" 10000 \
		sh -c "curl -fsS --unix-socket '$GEN_SOCKET' http://localhost/readyz >/dev/null 2>&1"
}

resolve_daemon_down() {
	if [[ -n "$GEN_DAEMON_PID" ]]; then
		kill "$GEN_DAEMON_PID" >/dev/null 2>&1 || true
		GEN_DAEMON_PID=""
	fi
	rm -f "$GEN_SOCKET"
}

# gen_endpoint_for resolves one port route through the resident daemon and
# prints "<proxy endpoint path>\t<route credential>".
gen_endpoint_for() { # sandbox-name port
	curl -fsS -m 15 --unix-socket "$GEN_SOCKET" \
		"http://localhost/resolve?ns=$NS&name=$1&port=$2" 2>/dev/null
}

port_forward_down() {
	local pid
	for pid in "${PF_PIDS[@]}"; do
		kill "$pid" >/dev/null 2>&1 || true
	done
	PF_PIDS=()
}

fastpath_reachable() {
	fastctl list >/dev/null 2>&1
}

sandbox_exists() { # sandbox-name
	fastctl get "$1" -o json >/dev/null 2>&1
}

sandbox_ready() { # sandbox-name
	# fastctl get -o json encodes the full GetSandboxResponse: the state
	# lives at .sandbox.runtime.state / .sandbox.data_plane.state (standard
	# encoding/json: underscore keys, numeric enums; READY == 4). The defs
	# also tolerate the bare SandboxInfo / protojson forms.
	fastctl get "$1" -o json 2>/dev/null | jq -e '
		def rt: (.runtime.state // .sandbox.runtime.state);
		def dp: ((.dataPlane.state // .data_plane.state) // (.sandbox.dataPlane.state // .sandbox.data_plane.state));
		(rt == 4 or rt == "RUNTIME_STATE_READY")
		and (dp == 4 or dp == "DATA_PLANE_STATE_READY")' >/dev/null 2>&1
}

fastctl_run_sandbox() { # sandbox-name [image]
	local name="$1" image="${2:-$SBX_IMAGE}" attempt=0
	# Cold-start guarantee: a leftover sandbox from an interrupted run is
	# already warm and would invalidate the delivery-baseline measurement
	# (a 9ms run RPC with a 33ms restore is the tell-tale). Delete first;
	# leftovers of interrupted runs can tear down slowly, so after 90s the
	# cleanup finalizer is force-removed as a last resort.
	if sandbox_exists "$name"; then
		fastctl delete "$name" >/dev/null 2>&1 || true
		while ! sandbox_gone "$name"; do
			attempt=$((attempt + 1))
			if [[ "$attempt" -eq 90 ]]; then
				log "leftover $name still terminating after 90s; force-removing the cleanup finalizer"
				kubectl -n "$NS" patch sandbox "$name" --type=merge \
					-p '{"metadata":{"finalizers":[]}}' >/dev/null 2>&1 || true
			fi
			if [[ "$attempt" -ge 120 ]]; then
				fail "leftover $name could not be removed"
			fi
			sleep 1
		done
	fi
	# Creation can transiently fail while the pool scales out ("no eligible
	# Fastlet": the first fastlet is full and the second has not heartbeated
	# yet). Retry; a succeeded create that errored on the wire surfaces as
	# AlreadyExists on the next attempt, which is also success. The final
	# attempt's error is surfaced so a failed run shows the real cause.
	local attempt output
	for attempt in $(seq 1 30); do
		if output="$(fastctl run "$name" --image "$image" --pool "$SBX_POOL" 2>&1)" \
			|| sandbox_exists "$name"; then
			return 0
		fi
		[[ "$attempt" -eq 30 ]] && log "fastctl run $name last error: ${output:-<empty>}"
		sleep 2
	done
	die "fastctl run $name failed"
}

sandbox_gone() { # sandbox-name
	! fastctl get "$1" -o json >/dev/null 2>&1
}

# probe_execd checks execd /ping END-TO-END through the central proxy: the
# resident resolver issues the sandbox PORT route (ResolveEndpoint 44772),
# then curl hits the sandbox-proxy with the credential — sandbox-proxy ->
# fastlet-proxy -> guest execd. The successful attempt records the resolve
# vs curl split in PROBE_RESOLVE_MS / PROBE_CURL_MS.
PROBE_RESOLVE_MS=""
PROBE_CURL_MS=""
PROBE_CONNECT_MS=""
PROBE_TTFB_MS=""
PROBE_LOG=()
probe_execd() { # sandbox-name
	local name="$1" out path cred uri host lport t0 timing t_abs
	t_abs=$(( $(now_ms) / 1000000 ))
	out="$(gen_endpoint_for "$name" 44772 2>/dev/null)" || {
		log "probe_execd $name: route resolve failed"
		if [[ "${DEBUG_PROBE:-0}" == 1 ]]; then
			local errbody
			errbody="$(curl -s --unix-socket "$GEN_SOCKET" \
				"http://localhost/resolve?ns=$NS&name=$name&port=44772" 2>/dev/null)"
			echo "  [DEBUG_PROBE] $name: resolve FAILED body=${errbody:0:120}" >&2
		fi
		PROBE_LOG+=("t=${t_abs}ms resolve=FAILED")
		return 1
	}
	path="$(printf '%s' "$out" | cut -f1)"
	cred="$(printf '%s' "$out" | cut -f2)"
	if [[ -z "$path" || -z "$cred" ]]; then
		log "probe_execd $name: resolve returned empty route (out='$(printf '%s' "$out" | head -c 120)')"
		return 1
	fi
	PROBE_RESOLVE_MS="$(printf '%s' "$out" | cut -f3)"
	# strip scheme://authority -> /v1/sandboxes/{uid}/ports/{port}
	uri="$(printf '%s' "$path" | sed 's|^[a-z]*://[^/]*||')"
	# the DIRECT endpoint authority is the assigned fastlet pod IP; dial the
	# matching local port-forward instead.
	host="$(printf '%s' "$path" | sed 's|^[a-z]*://\([^/:]*\).*|\1|')"
	if ! ensure_fastlet_forward "$host"; then
		log "probe_execd $name: no local forward for host=$host"
		PROBE_LOG+=("t=${t_abs}ms host=${host} NO-LOCAL-PORT")
		return 1
	fi
	lport="$FASTLET_RESOLVED_PORT"
	t0="$(now_ms)"
	timing="$(curl -fsS -m 5 -o /dev/null \
		-w '%{time_connect} %{time_starttransfer}' \
		-H "X-Fast-Sandbox-Route-Credential: $cred" \
		"http://127.0.0.1:$lport$uri/ping" 2>/dev/null)" || {
		# Surface the failure window (code) on EVERY failed probe so a
		# run.log alone shows whether the local port refused (000), the
		# reached proxy lacks the route (404) or rejects the credential
		# (401/403).
		local code
		code="$(curl -s -o /dev/null -w '%{http_code}' -m 3 \
			-H "X-Fast-Sandbox-Route-Credential: $cred" \
			"http://127.0.0.1:$lport$uri/ping" 2>/dev/null)"
		log "probe_execd $name: curl failed host=$host lport=$lport http=${code:-000}"
		PROBE_LOG+=("t=${t_abs}ms resolve=${PROBE_RESOLVE_MS} host=${host} lport=$lport curl=HTTP${code:-000}")
		return 1
	}
	PROBE_CURL_MS=$(( ($(now_ms) - t0) / 1000000 ))
	# time_connect / time_starttransfer are seconds since the request start.
	PROBE_CONNECT_MS="$(printf '%s' "$timing" | awk '{printf "%d", $1 * 1000}')"
	PROBE_TTFB_MS="$(printf '%s' "$timing" | awk '{printf "%d", $2 * 1000}')"
	PROBE_LOG+=("t=${t_abs}ms resolve=${PROBE_RESOLVE_MS} host=${host} curl=200 ttfb=${PROBE_TTFB_MS}")
}

# show_ping_latency splits the proxy-chain /ping cost: one route resolution
# through the resident resolver, then a COLD curl (fresh TCP through
# port-forward + sandbox-proxy + fastlet-proxy) and a WARM curl reusing the
# same route and connection setup path (still a new TCP per hop, but no
# resolve/sign).
show_ping_latency() { # sandbox-name
	local name="$1" out path cred uri host lport t0 cold_ms warm_ms
	out="$(gen_endpoint_for "$name" 44772 2>/dev/null)" || return 0
	path="$(printf '%s' "$out" | cut -f1)"
	cred="$(printf '%s' "$out" | cut -f2)"
	[[ -n "$path" && -n "$cred" ]] || return 0
	uri="$(printf '%s' "$path" | sed 's|^[a-z]*://[^/]*||')"
	host="$(printf '%s' "$path" | sed 's|^[a-z]*://\([^/:]*\).*|\1|')"
	ensure_fastlet_forward "$host" || return 0
	lport="$FASTLET_RESOLVED_PORT"
	t0="$(now_ms)"
	curl -fsS -m 5 -o /dev/null \
		-H "X-Fast-Sandbox-Route-Credential: $cred" \
		"http://127.0.0.1:$lport$uri/ping" 2>/dev/null || return 0
	cold_ms=$(( ($(now_ms) - t0) / 1000000 ))
	t0="$(now_ms)"
	curl -fsS -m 5 -o /dev/null \
		-H "X-Fast-Sandbox-Route-Credential: $cred" \
		"http://127.0.0.1:$lport$uri/ping" 2>/dev/null || return 0
	warm_ms=$(( ($(now_ms) - t0) / 1000000 ))
	highlight "  key node: proxy-chain /ping latency of '$name' (same route reused)"
	printf '    cold /ping = %sms   warm /ping = %sms\n' "$cold_ms" "$warm_ms" | tee -a "$WORK/run.log"
}

# klog_field extracts one key="value" (or key=value for ints) pair from a
# klog text line.
klog_field() { # line key
	local raw
	raw="$(printf '%s' "$1" | grep -o "$2=\"[^\"]*\"\|$2=[0-9a-zA-Z._-]*" | head -1)"
	[[ -n "$raw" ]] || return 0
	printf '%s' "${raw#*=}" | tr -d '"'
}

# show_restore_timings highlights the driver's per-sandbox creation breakdown
# (total/acquire/rootfs/infra/launch/configure/boot) from the fastlet logs.
show_restore_timings() { # sandbox-name
	local name="$1" fastlet line
	fastlet="$(kubectl_get "sandbox/$name" '{.status.placement.fastletName}')"
	[[ -n "$fastlet" ]] || return 0
	line="$(kubectl -n "$NS" logs --request-timeout=10s --tail=300 "$fastlet" 2>/dev/null | grep -i 'firecracker sandbox created' | tail -1)"
	[[ -n "$line" ]] || return 0
	highlight "  key node: golden restore of '$name'"
	printf '    total=%s  acquire=%s  rootfs=%s  infra=%s  launch=%s  configure=%s  boot=%s  vmStatePolls=%s\n' \
		"$(klog_field "$line" total)" "$(klog_field "$line" acquire)" \
		"$(klog_field "$line" rootfs)" "$(klog_field "$line" infra)" \
		"$(klog_field "$line" launch)" "$(klog_field "$line" configure)" \
		"$(klog_field "$line" boot)" "$(klog_field "$line" vmStatePolls)"
}

# report_create_tail derives the end-to-end create tail from three
# independent clocks: fastctl run RPC (client), fastpath create (controller),
# golden restore (fastlet driver). tail = everything after the VM resumed
# until the client sees READY. restore_total and fastpath_total are parsed
# from their own components' logs (no shared instrumentation).
report_create_tail() { # name t0-ns t-run-done-ns
	local name="$1" t0="$2" t_done="$3"
	local run_rpc fp_total dr_total fp_line dr_line fastlet
	run_rpc=$(( (t_done - t0) / 1000000 ))
	# The fastpath completion log carries the identity-injected snake_case
	# key (request_id=...), not the ad-hoc camelCase from earlier revisions.
	fp_line="$(kubectl -n "$NS" logs --request-timeout=10s --tail=500 deploy/fast-sandbox-controller 2>/dev/null | grep 'fastpath sandbox created' | grep "request_id=\"$name\"" | tail -1)"
	[[ -n "$fp_line" ]] || return 0
	fp_total="$(klog_field "$fp_line" total | tr -d 'ms')"
	fp_total="${fp_total%%.*}"
	[[ -n "$fp_total" ]] || return 0
	fastlet="$(kubectl_get "sandbox/$name" '{.status.placement.fastletName}')"
	[[ -n "$fastlet" ]] || return 0
	dr_line="$(kubectl -n "$NS" logs --request-timeout=10s --tail=300 "$fastlet" 2>/dev/null | grep -i 'firecracker sandbox created' | tail -1)"
	dr_total="$(klog_field "$dr_line" total | tr -d 'ms')"
	dr_total="${dr_total%%.*}"
	[[ -n "$dr_total" ]] || dr_total=0
	highlight "  key node: end-to-end create tail of '$name' (post-restore)"
	printf '    create tail = %sms   fastlet-side = %sms   client gap = %sms   (run RPC %sms + restore %sms)\n' \
		"$(( run_rpc - dr_total ))" "$(( fp_total - dr_total ))" "$(( run_rpc - fp_total ))" \
		"$run_rpc" "$dr_total" | tee -a "$WORK/run.log"
}

# show_e2e_latency reports the true end-to-end timeline of one sandbox:
# fastctl run (fastpath create + fastlet restore, completion=READY blocks
# until the runtime reports ready) -> first successful execd /ping through
# the central proxy. Availability is judged by the probe, NOT by the
# eventually-consistent CR status. Timestamps in epoch-ms, deltas in ms.
show_e2e_latency() { # sandbox-name t0-ns t-run-done-ns t-ping-ns t-probe-start-ns
	local name="$1" t0="$2" t_run_done="$3" t_ping="$4" t_probe_start="$5"
	local e0 er ep run_rpc queue first200 total
	e0=$(( t0 / 1000000 ))
	er=$(( t_run_done / 1000000 ))
	ep=$(( t_ping / 1000000 ))
	run_rpc=$(( (t_run_done - t0) / 1000000 ))
	# queue = time between the create returning and THIS sandbox's probe
	# beginning (sequential probing: earlier sandboxes' probes/reporting
	# land here, so the first-200 wait below is the honest per-sandbox cost).
	queue=$(( (t_probe_start - t_run_done) / 1000000 ))
	first200=$(( (t_ping - t_probe_start) / 1000000 ))
	total=$(( (t_ping - t0) / 1000000 ))
	highlight "  key node: end-to-end latency of '$name' (run → execd /ping)"
	printf '    t(run)=%sms  t(run-done)=%sms  t(probe)=%sms  t(ping)=%sms\n' "$e0" "$er" "$(( t_probe_start / 1000000 ))" "$ep"
	printf '    run RPC = %sms   queue-to-probe = %sms   first-200 = %sms   total = %sms\n' \
		"$run_rpc" "$queue" "$first200" "$total" | tee -a "$WORK/run.log"
	if [[ -n "$PROBE_RESOLVE_MS" ]]; then
		printf '    first probe: resolve = %sms   connect = %sms   ttfb = %sms   curl-total = %sms\n' \
			"$PROBE_RESOLVE_MS" "$PROBE_CONNECT_MS" "$PROBE_TTFB_MS" "$PROBE_CURL_MS" | tee -a "$WORK/run.log"
	fi
	if [[ "${DEBUG_PROBE:-0}" == 1 && ${#PROBE_LOG[@]} -gt 1 ]]; then
		printf '    probe attempts: %s\n' "${PROBE_LOG[*]}" >&2
	fi
}

verify() {
	local second="${SBX_SANDBOX}-2"

	port_forward_up
	resolve_daemon_up
	trap 'port_forward_down; resolve_daemon_down' EXIT
	run_stage "verify 1: sandbox create + execd /ping (fastctl)" verify_sandbox "$SBX_SANDBOX"
	run_stage "verify 2: clone sandbox (shared snapshot, per-clone netns)" verify_sandbox "$second"
	run_stage "verify 3: max concurrency (2 fastlets, 10 slots)" verify_concurrent
	run_stage "verify 4: P2P evidence (origin ~1 fetch/block via P2P)" p2p_evidence "verify delivery"
	run_stage "verify 5: delete all ($((CONCURRENCY + 2))) + cleanup" verify_delete_all
	trap - EXIT
	resolve_daemon_down
	port_forward_down

	stage_summary
	highlight "== verify complete: 2 + $CONCURRENCY sandboxes delivered via fastctl (central proxy); teardown clean =="
}

# --- ResourceAware native Firecracker ---------------------------------------
# This is intentionally separate from the legacy firecracker-pool used by the
# delivery/concurrency battery. It proves that a real direct-Firecracker VM is
# admitted through the ResourceAware ledger without changing the compatibility
# contract of the standard sample Pool.
RESOURCE_AWARE_POOL="firecracker-resource-aware-pool"
RESOURCE_AWARE_SANDBOX="sandbox-firecracker-resource-aware"
RESOURCE_AWARE_OOM_POOL="firecracker-resource-aware-oom-pool"
RESOURCE_AWARE_OOM_SANDBOX_A="sandbox-firecracker-oom-a"
RESOURCE_AWARE_OOM_SANDBOX_B="sandbox-firecracker-oom-b"

resource_aware_fastlet_ready() {
	[[ "$(kubectl -n "$NS" get pods -l "fast-sandbox.io/pool=$RESOURCE_AWARE_POOL" -o json 2>/dev/null | jq '[.items[] | select(any(.status.conditions[]?; .type == "Ready" and .status == "True"))] | length')" -eq 1 ]]
}

resource_aware_runtime_contract_ready() {
	kubectl -n "$NS" get pods -l "fast-sandbox.io/pool=$RESOURCE_AWARE_POOL" -o json 2>/dev/null | jq -e '
		(.items | length) == 1 and
		.items[0].metadata.annotations["fast-sandbox.io/commitment-capacity"] != null and
		.items[0].spec.containers[0].resources.requests.cpu == .items[0].spec.containers[0].resources.limits.cpu and
		.items[0].spec.containers[0].resources.requests.memory == .items[0].spec.containers[0].resources.limits.memory
	' >/dev/null
}

resource_aware_heartbeat_matches() { # pod request-cpu request-memory
	local pod="$1" request_cpu="$2" request_memory="$3" port pid attempt payload
	allocate_next_local_port
	port="$FASTLET_ALLOCATED_PORT"
	kubectl -n "$NS" port-forward "pod/$pod" "$port:5758" >/dev/null 2>&1 &
	pid=$!
	for attempt in $(seq 1 50); do
		if kill -0 "$pid" 2>/dev/null && tcp_listening "$port"; then
			break
		fi
		sleep 0.1
	done
	if ! kill -0 "$pid" 2>/dev/null || ! tcp_listening "$port"; then
		kill "$pid" >/dev/null 2>&1 || true
		wait "$pid" 2>/dev/null || true
		return 1
	fi
	payload="$(curl -fsS -m 3 "http://127.0.0.1:$port/api/v2/fastlet/heartbeat" 2>/dev/null || true)"
	kill "$pid" >/dev/null 2>&1 || true
	wait "$pid" 2>/dev/null || true
	printf '%s' "$payload" | jq -e --arg cpu "$request_cpu" --arg memory "$request_memory" '
		.admission.used == 1 and
		.admission.resources.version == "v2" and
		.admission.resources.state == "OPEN" and
		.admission.resources.committed.cpu == $cpu and
		.admission.resources.committed.memory == $memory
	' >/dev/null
}

resource_aware_cleanup() {
	kubectl -n "$NS" delete sandbox "$RESOURCE_AWARE_SANDBOX" \
		--ignore-not-found --wait=false >/dev/null 2>&1 || true
	kubectl -n "$NS" delete sandboxpool "$RESOURCE_AWARE_POOL" \
		--ignore-not-found --wait=false >/dev/null 2>&1 || true
	resolve_daemon_down
	port_forward_down
}

verify_resource_aware() {
	local pool_json pod request_cpu request_memory
	[[ -n "$(kubectl_get "sandboxtemplate/$SBX_TEMPLATE" '{.status.manifestRef}' 2>/dev/null)" ]] \
		|| die "no built golden image (run 'integration-env.sh up' first)"
	pool_json="$(kubectl -n "$NS" get sandboxpool "$SBX_POOL" -o json | jq --arg name "$RESOURCE_AWARE_POOL" '
		del(
			.metadata.uid,
			.metadata.resourceVersion,
			.metadata.generation,
			.metadata.creationTimestamp,
			.metadata.managedFields,
			.status
		) |
		del(.metadata.annotations["kubectl.kubernetes.io/last-applied-configuration"]) |
		.metadata.name = $name |
		.spec.capacity = {poolMin: 1, poolMax: 1, bufferMin: 0, bufferMax: 0} |
		.spec.maxSandboxesPerPod = 2 |
		.spec.sandboxResources = {
			mode: "ResourceAware",
			cpu: "1",
			memory: "512Mi",
			pids: 128,
			overcommitRatio: {cpu: "4", memory: "1.25"}
		}
	')"
	trap 'resource_aware_cleanup' EXIT
	printf '%s' "$pool_json" | kubectl apply -f - >/dev/null
	wait_for "ResourceAware Firecracker Fastlet ready" 120 resource_aware_fastlet_ready
	wait_for "derived runtime-owner envelope installed" 30 resource_aware_runtime_contract_ready

	port_forward_up
	resolve_daemon_up
	local SBX_POOL="$RESOURCE_AWARE_POOL"
	fastctl_run_sandbox "$RESOURCE_AWARE_SANDBOX"
	wait_until "ResourceAware Firecracker execd /ping" 120000 probe_execd "$RESOURCE_AWARE_SANDBOX"

	request_cpu="$(kubectl_get "sandbox/$RESOURCE_AWARE_SANDBOX" '{.metadata.annotations.fast-sandbox\.io/resolved-request-cpu}')"
	request_memory="$(kubectl_get "sandbox/$RESOURCE_AWARE_SANDBOX" '{.metadata.annotations.fast-sandbox\.io/resolved-request-memory}')"
	[[ "$request_cpu" == "250m" && -n "$request_memory" ]] \
		|| fail "unexpected resolved commitment request: cpu=$request_cpu memory=$request_memory"
	[[ "$(kubectl_get "sandbox/$RESOURCE_AWARE_SANDBOX" '{.metadata.annotations.fast-sandbox\.io/resolved-limit-cpu}')" == "1" ]] \
		|| fail "resolved Firecracker CPU limit does not match the Pool default"
	[[ "$(kubectl_get "sandbox/$RESOURCE_AWARE_SANDBOX" '{.metadata.annotations.fast-sandbox\.io/resolved-limit-memory}')" == "512Mi" ]] \
		|| fail "resolved Firecracker memory limit does not match the Pool default"
	pod="$(kubectl_get "sandbox/$RESOURCE_AWARE_SANDBOX" '{.status.placement.fastletName}')"
	wait_for "Fastlet heartbeat reports the admitted Firecracker commitment" 30 \
		resource_aware_heartbeat_matches "$pod" "$request_cpu" "$request_memory"
	pass "native Firecracker VM created through ResourceAware admission and reported its commitment ledger"

	fastctl delete "$RESOURCE_AWARE_SANDBOX" >/dev/null 2>&1 || true
	wait_for "ResourceAware Firecracker Sandbox deleted" 90 sandbox_gone "$RESOURCE_AWARE_SANDBOX"
	kubectl -n "$NS" delete sandboxpool "$RESOURCE_AWARE_POOL" --wait=true --timeout=120s >/dev/null
	trap - EXIT
	resolve_daemon_down
	port_forward_down
}

# --- ResourceAware native Firecracker cgroup/OOM isolation ------------------
# Exercise the same pool contract with deterministic injection and real guest
# tmpfs growth. The guest path never changes a cgroup limit.

resource_aware_oom_fastlet_ready() {
	[[ "$(kubectl -n "$NS" get pods -l "fast-sandbox.io/pool=$RESOURCE_AWARE_OOM_POOL" -o json 2>/dev/null | jq '[.items[] | select(any(.status.conditions[]?; .type == "Ready" and .status == "True"))] | length')" -eq 1 ]]
}

resource_aware_oom_cleanup() {
	if [[ -n "${pod:-}" && -n "${aggregate:-}" ]]; then
		resource_aware_stop_runtime_cpu_load "$pod" "$aggregate" >/dev/null 2>&1 || true
	fi
	kubectl -n "$NS" delete sandbox "$RESOURCE_AWARE_OOM_SANDBOX_A" "$RESOURCE_AWARE_OOM_SANDBOX_B" "$recovery_name" \
		--ignore-not-found --wait=false >/dev/null 2>&1 || true
	kubectl -n "$NS" delete sandboxpool "$RESOURCE_AWARE_OOM_POOL" \
		--ignore-not-found --wait=false >/dev/null 2>&1 || true
	resolve_daemon_down
	port_forward_down
}

resource_aware_runtime_cgroup() { # fastlet-pod
	local pod="$1" uid uid_systemd
	uid="$(kubectl_get "pod/$pod" '{.metadata.uid}')"
	uid_systemd="${uid//-/_}"
	kubectl -n "$NS" exec "$pod" -c fastlet -- \
		find /host/sys/fs/cgroup -type d -name fast-sandbox 2>/dev/null \
		| grep -E "($uid|$uid_systemd)" | head -1
}

resource_aware_runtime_leaf_count() { # fastlet-pod aggregate-path
	kubectl -n "$NS" exec "$1" -c fastlet -- \
		find "$2" -mindepth 1 -maxdepth 1 -type d 2>/dev/null | wc -l | tr -d ' '
}

resource_aware_runtime_leaf_count_matches() { # fastlet-pod aggregate-path expected
	local count
	count="$(resource_aware_runtime_leaf_count "$1" "$2")" || return 1
	[[ "$count" =~ ^[0-9]+$ && "$count" -eq "$3" ]]
}

resource_aware_runtime_jail_absent() { # fastlet-pod sandbox-uid
	local jail_id="${2:0:32}"
	kubectl -n "$NS" exec "$1" -c fastlet -- \
		test ! -d "/var/lib/fast-sandbox/firecracker/jails/firecracker/$jail_id"
}

resource_aware_runtime_live_vm_count() { # fastlet-pod aggregate-path
	kubectl -n "$NS" exec "$1" -c fastlet -- sh -ceu '
		count=0
		for group in "$1"/fsb-*; do
			[ -d "$group" ] || continue
			for pid in $(cat "$group/cgroup.procs" 2>/dev/null); do
				[ "$(cat "/proc/$pid/comm" 2>/dev/null)" = firecracker ] && count=$((count + 1))
			done
		done
		echo "$count"
	' sh "$2"
}

resource_aware_runtime_leaf_limits_match() { # fastlet-pod aggregate-path
	kubectl -n "$NS" exec "$1" -c fastlet -- sh -ceu '
		count=0
		for group in "$1"/fsb-*; do
			[ -d "$group" ] || continue
			[ "$(cat "$group/cpu.max")" = "100000 100000" ]
			[ "$(cat "$group/memory.max")" = max ]
			[ "$(cat "$group/cpu.weight")" = 10 ]
			[ "$(cat "$group/pids.max")" = "128" ]
			count=$((count + 1))
		done
		[ "$count" -eq 2 ]
	' sh "$2"
}

resource_aware_runtime_oom_kills() { # fastlet-pod aggregate-path
	kubectl -n "$NS" exec "$1" -c fastlet -- \
		awk '$1 == "oom_kill" { print $2 }' "$2/memory.events" 2>/dev/null
}

resource_aware_runtime_cpu_throttles() { # fastlet-pod aggregate-path
	kubectl -n "$NS" exec "$1" -c fastlet -- \
		awk '$1 == "nr_throttled" { print $2 }' "$2/cpu.stat" 2>/dev/null
}

resource_aware_runtime_oom_observed() { # fastlet-pod aggregate-path previous-count
	local current
	current="$(resource_aware_runtime_oom_kills "$1" "$2")"
	[[ "${current:-0}" -gt "$3" ]]
}

resource_aware_runtime_cpu_throttled() { # fastlet-pod aggregate-path previous-count
	local current
	current="$(resource_aware_runtime_cpu_throttles "$1" "$2")"
	[[ "${current:-0}" -gt "$3" ]]
}

resource_aware_fastlet_heartbeat_responds() { # fastlet-pod
	local port pid payload
	allocate_next_local_port
	port="$FASTLET_ALLOCATED_PORT"
	kubectl -n "$NS" port-forward "pod/$1" "$port:5758" >"$WORK/oom-heartbeat-forward.log" 2>&1 &
	pid=$!
	PF_PIDS+=("$pid")
	for _ in $(seq 1 20); do
		payload="$(curl -fsS -m 2 "http://127.0.0.1:$port/api/v2/fastlet/heartbeat" 2>/dev/null || true)"
		if printf '%s' "$payload" | jq -e '.admission.resources.version == "v2"' >/dev/null 2>&1; then
			kill "$pid" >/dev/null 2>&1 || true
			wait "$pid" >/dev/null 2>&1 || true
			return 0
		fi
		sleep 0.5
	done
	kill "$pid" >/dev/null 2>&1 || true
	wait "$pid" >/dev/null 2>&1 || true
	return 1
}

resource_aware_start_runtime_cpu_load() { # fastlet-pod aggregate-path
	kubectl -n "$NS" exec "$1" -c fastlet -- sh -ceu '
		count=0
		for group in "$1"/fsb-*; do
			[ -d "$group" ] || continue
			sh -c "while :; do :; done" </dev/null >/dev/null 2>&1 &
			pid=$!
			echo "$pid" >"$group/cgroup.procs"
			count=$((count + 1))
		done
		[ "$count" -eq 2 ]
	' sh "$2"
}

resource_aware_stop_runtime_cpu_load() { # fastlet-pod aggregate-path
	kubectl -n "$NS" exec "$1" -c fastlet -- sh -ceu '
		for group in "$1"/fsb-*; do
			[ -d "$group" ] || continue
			for pid in $(cat "$group/cgroup.procs" 2>/dev/null); do
				[ "$(cat "/proc/$pid/comm" 2>/dev/null)" = firecracker ] || kill "$pid" 2>/dev/null || true
			done
		done
	' sh "$2"
}

# Execd writes the multipart payload into /tmp in the guest. Holding files on
# tmpfs faults and retains guest-backed pages without depending on shell exec.
resource_aware_guest_pressure() (
	local pod="$1" aggregate="$2" before="$3" payload name batch
	payload="$(mktemp "$WORK/guest-tmpfs.XXXXXXXX")"
	trap 'rm -f -- "$payload"' EXIT
	dd if=/dev/urandom of="$payload" bs=1M count=8 status=none
	for batch in $(seq 1 32); do
		for name in "$RESOURCE_AWARE_OOM_SANDBOX_A" "$RESOURCE_AWARE_OOM_SANDBOX_B"; do
			if resource_aware_runtime_oom_observed "$pod" "$aggregate" "$before"; then
				return 0
			fi
			execd_route_resolve "$name" || fail "lost guest route during pressure"
			if ! curl --fail-with-body -sS -m 30 -H "X-Fast-Sandbox-Route-Credential: $EXECD_API_CRED" \
				-F 'metadata=@-;filename=metadata;type=application/json' -F "file=@$payload;filename=pages" \
				"$(execd_base_url)/files/upload" <<<"{\"path\":\"/tmp/oom-pages-$batch\",\"mode\":600}"; then
				wait_for "guest upload interrupted by shared-pool OOM" 10 resource_aware_runtime_oom_observed "$pod" "$aggregate" "$before"
				return 0
			fi
		done
		log "guest tmpfs writes: $((batch * 8)) MiB per VM, pool memory.current=$(kubectl -n "$NS" exec "$pod" -c fastlet -- cat "$aggregate/memory.current")"
	done
)

resource_aware_dead_reservation_released() {
	kubectl get --raw "/api/v1/namespaces/$NS/pods/$1:5758/proxy/api/v2/fastlet/heartbeat" |
		jq -e '.admission | (.resources.version == "v2") and
			((.used == 0 and .resources.committed.memory == "0") or
			 (.used == 1 and .resources.committed.memory == "256Mi"))' >/dev/null
}

# Freeze the Fastlet before killing its sole test VMM so only startup
# recovery can remove the persisted runtime record and its reservation.
resource_aware_verify_restart() (
	local pod="$1" node="$2" pool_path="$3" name="$4" cid sandbox_uid new_cid init_pid
	fastctl_run_sandbox "$name"
	wait_until "restart fixture guest Ready" 120000 probe_execd "$name"
	sandbox_uid="$(kubectl_get "sandbox/$name" '{.metadata.uid}')"
	cid="$(kubectl_get "pod/$pod" '{.status.containerStatuses[?(@.name=="fastlet")].containerID}')"
	[[ "$cid" == containerd://* ]] || fail "expected a containerd Fastlet"
	init_pid="$(docker exec "$node" crictl inspect --output go-template --template '{{.info.pid}}' "${cid#containerd://}")"
	[[ "$init_pid" =~ ^[0-9]+$ && "$init_pid" -gt 1 ]] || fail "invalid Fastlet init PID"
	docker exec "$node" kill -STOP "$init_pid"
	trap 'docker exec "$node" kill -CONT "$init_pid" 2>/dev/null || true' EXIT
	# Remove durable Create intent while the old Fastlet cannot process
	# Delete. Otherwise the controller may legitimately recreate the VM.
	kubectl -n "$NS" delete sandbox "$name" --wait=false >/dev/null
	docker exec "$node" sh -ceu '
		set -- "$1"/fsb-*/cgroup.kill
		[ "$#" -eq 1 ] && [ -w "$1" ]
		echo 1 >"$1"
	' sh "$pool_path"
	docker exec "$node" test -f "/var/lib/fast-sandbox/firecracker/sandboxes/$sandbox_uid/meta.json"
	docker exec "$node" kill -KILL "$init_pid"
	trap - EXIT
	for _ in $(seq 1 90); do
		new_cid="$(kubectl_get "pod/$pod" '{.status.containerStatuses[?(@.name=="fastlet")].containerID}')"
		[[ -n "$new_cid" && "$new_cid" != "$cid" ]] && break
		sleep 1
	done
	[[ -n "$new_cid" && "$new_cid" != "$cid" ]] || fail "Fastlet container was not replaced"
	kubectl -n "$NS" wait --for=condition=Ready "pod/$pod" --timeout=90s
	resource_aware_fastlet_heartbeat_responds "$pod" || fail "restarted Fastlet has no heartbeat"
	kubectl get --raw "/api/v1/namespaces/$NS/pods/$pod:5758/proxy/api/v2/fastlet/heartbeat" |
		jq -e '.admission | .used == 0 and .resources.committed.memory == "0"' >/dev/null || fail "restart recovered a dead reservation"
	resource_aware_runtime_jail_absent "$pod" "$sandbox_uid" || fail "restart retained the dead VM jail"
	kubectl -n "$NS" exec "$pod" -c fastlet -- test ! -e "/var/lib/fast-sandbox/firecracker/sandboxes/$sandbox_uid/meta.json" || fail "dead runtime record still exists"
	wait_for "restart released the dead VM leaf" 30 resource_aware_runtime_leaf_count_matches "$pod" "/host$pool_path" 0
	wait_for "restart fixture deleted" 90 sandbox_gone "$name"
)

verify_resource_aware_cgroup_oom() (
	local mode
	for mode in injected guest; do verify_one_resource_aware_oom "$mode"; done
)

verify_one_resource_aware_oom() (
	local mode="$1" id="$BASHPID" pool_json pod pod_uid restart_count aggregate cpu_before cpu_after oom_before oom_after live_after
	local sandbox_uid_a sandbox_uid_b node elapsed_ns start_ns sample local_oom_before local_oom_after uid leaf_ns create_ns fastlet_cgroup
	local RESOURCE_AWARE_OOM_POOL="fc-oom-$mode-$id" RESOURCE_AWARE_OOM_SANDBOX_A="fc-oom-a-$id" RESOURCE_AWARE_OOM_SANDBOX_B="fc-oom-b-$id"
	local recovery_name="fc-recovery-$id"
	[[ -n "$(kubectl_get "sandboxtemplate/$SBX_TEMPLATE" '{.status.manifestRef}' 2>/dev/null)" ]] \
		|| die "no built golden image (run 'integration-env.sh up' first)"
	pool_json="$(kubectl -n "$NS" get sandboxpool "$SBX_POOL" -o json | jq --arg name "$RESOURCE_AWARE_OOM_POOL" --arg fastlet "$IMG_FASTLET" '
		del(
			.metadata.uid,
			.metadata.resourceVersion,
			.metadata.generation,
			.metadata.creationTimestamp,
			.metadata.managedFields,
			.status
		) |
		del(.metadata.annotations["kubectl.kubernetes.io/last-applied-configuration"]) |
		.metadata.name = $name |
		.spec.fastletTemplate.spec.containers[0].image = $fastlet |
		.spec.capacity = {poolMin: 1, poolMax: 1, bufferMin: 0, bufferMax: 0} |
		.spec.maxSandboxesPerPod = 2 |
		.spec.sandboxResources = {
			mode: "ResourceAware",
			cpu: "1",
			memory: "512Mi",
			pids: 128,
			overcommitRatio: {cpu: "4", memory: "2"}
		}
	')"
	printf '%s' "$pool_json" | kubectl create -f - >/dev/null
	trap 'resource_aware_oom_cleanup' EXIT
	wait_for "OOM-test ResourceAware Fastlet ready" 120 resource_aware_oom_fastlet_ready

	port_forward_up
	resolve_daemon_up
	local SBX_POOL="$RESOURCE_AWARE_OOM_POOL"
	fastctl_run_sandbox "$RESOURCE_AWARE_OOM_SANDBOX_A"
	fastctl_run_sandbox "$RESOURCE_AWARE_OOM_SANDBOX_B"
	wait_until "OOM-test Sandbox A execd ready" 120000 probe_execd "$RESOURCE_AWARE_OOM_SANDBOX_A"
	wait_until "OOM-test Sandbox B execd ready" 120000 probe_execd "$RESOURCE_AWARE_OOM_SANDBOX_B"

	pod="$(kubectl_get "sandbox/$RESOURCE_AWARE_OOM_SANDBOX_A" '{.status.placement.fastletName}')"
	[[ "$pod" == "$(kubectl_get "sandbox/$RESOURCE_AWARE_OOM_SANDBOX_B" '{.status.placement.fastletName}')" ]] \
		|| fail "OOM-test Sandboxes were not placed on the same Fastlet"
	sandbox_uid_a="$(kubectl_get "sandbox/$RESOURCE_AWARE_OOM_SANDBOX_A" '{.metadata.uid}')"
	sandbox_uid_b="$(kubectl_get "sandbox/$RESOURCE_AWARE_OOM_SANDBOX_B" '{.metadata.uid}')"
	pod_uid="$(kubectl_get "pod/$pod" '{.metadata.uid}')"
	restart_count="$(kubectl -n "$NS" get pod "$pod" -o json | jq -r '.status.containerStatuses[] | select(.name == "fastlet") | .restartCount')"
	aggregate="$(resource_aware_runtime_cgroup "$pod")" \
		|| fail "could not observe the bounded fast-sandbox cgroup for Fastlet $pod"
	[[ -n "$aggregate" ]] || fail "bounded fast-sandbox cgroup was not found below the Fastlet Pod"
	[[ "$(kubectl -n "$NS" exec "$pod" -c fastlet -- cat "$aggregate/cpu.max")" == "100000 100000" ]] \
		|| fail "aggregate Sandbox CPU budget is not 1 CPU"
	[[ "$(kubectl -n "$NS" exec "$pod" -c fastlet -- cat "$aggregate/memory.max")" == "536870912" ]] \
		|| fail "aggregate Sandbox memory budget is not 512Mi"
	resource_aware_runtime_leaf_count_matches "$pod" "$aggregate" 2 \
		|| fail "expected two per-Sandbox cgroup leaves"
	[[ "$(resource_aware_runtime_live_vm_count "$pod" "$aggregate")" -eq 2 ]] \
		|| fail "each Firecracker VMM must start inside its assigned cgroup leaf"
	resource_aware_runtime_leaf_limits_match "$pod" "$aggregate" \
		|| fail "per-Sandbox cgroup leaves do not carry the resolved CPU/memory/PID limits"
	fastlet_cgroup="$(kubectl -n "$NS" exec "$pod" -c fastlet -- cat /proc/1/cgroup)" \
		|| fail "could not read the Fastlet process cgroup for $pod"
	[[ -n "$fastlet_cgroup" ]] || fail "Fastlet process cgroup is empty for $pod"
	if [[ "$fastlet_cgroup" == *fast-sandbox* ]]; then
		fail "Fastlet process unexpectedly belongs to the Sandbox runtime subtree"
	fi

	cpu_before="$(resource_aware_runtime_cpu_throttles "$pod" "$aggregate")"
	resource_aware_start_runtime_cpu_load "$pod" "$aggregate"
	wait_for "shared Sandbox cgroup records aggregate CPU throttling" 30 \
		resource_aware_runtime_cpu_throttled "$pod" "$aggregate" "${cpu_before:-0}"
	cpu_after="$(resource_aware_runtime_cpu_throttles "$pod" "$aggregate")"
	resource_aware_stop_runtime_cpu_load "$pod" "$aggregate"

	node="$(kubectl_get "pod/$pod" '{.spec.nodeName}')"
	local pod_cg mountpath
	pod_cg="$(dirname "$aggregate")"
	[[ "${pod_cg##*/}" == *"$pod_uid"* || "${pod_cg##*/}" == *"${pod_uid//-/_}"* ]] || fail "shared VM pool is not a direct child of the Pod cgroup"
	mountpath="/sys/fs/cgroup${aggregate#/host/sys/fs/cgroup}"
	kubectl -n "$NS" exec "$pod" -c fastlet -- sh -ceu '
		pool_limit=$(cat "$1/memory.max")
		pod_limit=$(cat "$2/memory.max")
		[ "$pod_limit" != max ] && [ "$pod_limit" -gt "$pool_limit" ]
		if [ -e "$1/memory.swap.max" ]; then [ "$(cat "$1/memory.swap.max")" = 0 ]; else [ "$(wc -l < /proc/swaps)" -eq 1 ]; fi
		echo "Verified outer Pod memory.max=$pod_limit, shared pool memory.max=$pool_limit, Pod cpu.max=$(cat "$2/cpu.max")"
	' sh "$aggregate" "$pod_cg"
	kubectl get --raw "/api/v1/namespaces/$NS/pods/$pod:5758/proxy/metrics" |
		grep -F "fast_sandbox_runtime_cgroup_memory_bytes{sandbox_uid=\"$sandbox_uid_a\"}" >/dev/null || fail "Sandbox A host memory metric is missing"
	oom_before="$(resource_aware_runtime_oom_kills "$pod" "$aggregate")"
	local_oom_before="$(kubectl -n "$NS" exec "$pod" -c fastlet -- awk '$1=="oom"{print $2}' "$aggregate/memory.events.local")"
	if [[ "$mode" == guest ]]; then
		resource_aware_guest_pressure "$pod" "$aggregate" "$oom_before"
	else
		kubectl -n "$NS" exec "$pod" -c fastlet -- sh -ceu 'echo 1 >"$1/memory.max"' sh "$aggregate"
	fi
	wait_for "$mode pressure causes pool memcg OOM" 60 resource_aware_runtime_oom_observed "$pod" "$aggregate" "$oom_before"
	if [[ "$mode" == injected ]]; then
		kubectl -n "$NS" exec "$pod" -c fastlet -- sh -ceu 'echo 536870912 >"$1/memory.max"' sh "$aggregate"
	fi
	local_oom_after="$(kubectl -n "$NS" exec "$pod" -c fastlet -- awk '$1=="oom"{print $2}' "$aggregate/memory.events.local")"
	[[ "$local_oom_after" -gt "$local_oom_before" ]] || fail "OOM was not triggered at the shared pool"
	[[ "$(kubectl -n "$NS" exec "$pod" -c fastlet -- cat "$aggregate/memory.max")" == "536870912" ]] || fail "wrong final pool limit"
	oom_after="$(resource_aware_runtime_oom_kills "$pod" "$aggregate")"
	live_after="$(resource_aware_runtime_live_vm_count "$pod" "$aggregate")"
	[[ "$live_after" -lt 2 ]] || fail "memcg OOM did not kill a Firecracker VMM"

	[[ "$(kubectl_get "pod/$pod" '{.metadata.uid}')" == "$pod_uid" ]] \
		|| fail "Fastlet Pod was replaced after Sandbox memcg OOM"
	[[ "$(kubectl -n "$NS" get pod "$pod" -o json | jq -r '.status.containerStatuses[] | select(.name == "fastlet") | .restartCount')" == "$restart_count" ]] \
		|| fail "Fastlet container restarted after Sandbox memcg OOM"
	kubectl -n "$NS" wait --for=condition=Ready "pod/$pod" --timeout=20s >/dev/null
	resource_aware_fastlet_heartbeat_responds "$pod" \
		|| fail "Fastlet heartbeat stopped responding after Sandbox memcg OOM"

	pass "aggregate CPU throttling enforced (nr_throttled $cpu_before -> $cpu_after)"
	wait_for "dead VMM commitment released before explicit Delete" 90 resource_aware_dead_reservation_released "$pod"
	pass "Sandbox memcg OOM killed VMM(s) but Fastlet stayed Ready (oom_kill $oom_before -> $oom_after, live VMMs=$live_after)"
	fastctl delete "$RESOURCE_AWARE_OOM_SANDBOX_A" >/dev/null 2>&1 || true
	fastctl delete "$RESOURCE_AWARE_OOM_SANDBOX_B" >/dev/null 2>&1 || true
	wait_for "OOM-test Sandbox A deleted" 90 sandbox_gone "$RESOURCE_AWARE_OOM_SANDBOX_A"
	wait_for "OOM-test Sandbox B deleted" 90 sandbox_gone "$RESOURCE_AWARE_OOM_SANDBOX_B"
	wait_for "per-Sandbox runtime cgroups removed" 30 \
		resource_aware_runtime_leaf_count_matches "$pod" "$aggregate" 0
	wait_for "OOM-test Sandbox A jail removed" 30 \
		resource_aware_runtime_jail_absent "$pod" "$sandbox_uid_a"
	wait_for "OOM-test Sandbox B jail removed" 30 \
		resource_aware_runtime_jail_absent "$pod" "$sandbox_uid_b"
	# First Create includes normal pressure recovery and placement backoff.
	# Measure subsequent creates against a warm, open Fastlet.
	for sample in $(seq 0 "${CGROUP_CREATE_SAMPLES:-1}"); do
		start_ns="$(date +%s%N)"
		if (( sample == 0 )); then
			fastctl_run_sandbox "$recovery_name"
		else
			fastctl run "$recovery_name" --image "$SBX_IMAGE" --pool "$SBX_POOL" >/dev/null
		fi
		create_ns=$(( $(date +%s%N) - start_ns ))
		wait_until "replacement guest Ready" 120000 probe_execd "$recovery_name"
		elapsed_ns=$(( $(date +%s%N) - start_ns ))
		[[ "$(kubectl_get "sandbox/$recovery_name" '{.status.placement.fastletName}')" == "$pod" ]] || fail "replacement was placed on a different Fastlet"
		uid="$(kubectl_get "sandbox/$recovery_name" '{.metadata.uid}')"
		leaf_ns="$(kubectl -n "$NS" exec "$pod" -c fastlet -- cat "/var/lib/fast-sandbox/firecracker/sandboxes/$uid/meta.json" | jq -e '.stageDurations.cgroup | select(type == "number" and . > 0)')" \
			|| fail "replacement Sandbox $recovery_name ($uid) metadata lacks a positive numeric cgroup stage duration"
		fastctl delete "$recovery_name" >/dev/null
		wait_for "replacement Sandbox deleted" 90 sandbox_gone "$recovery_name"
		wait_for "replacement cgroup released" 30 resource_aware_runtime_leaf_count_matches "$pod" "$aggregate" 0
		pass "$mode Create/Delete sample=$sample concurrency=1 leaf_ns=$leaf_ns create_ns=$create_ns guest_ready_ns=$elapsed_ns"
	done
	[[ "$(kubectl_get "pod/$pod" '{.metadata.uid}')" == "$pod_uid" && "$(kubectl -n "$NS" get pod "$pod" -o json | jq -r '.status.containerStatuses[] | select(.name == "fastlet") | .restartCount')" == "$restart_count" ]] || fail "Fastlet changed during recovery Create/Delete"
	if [[ "$mode" == injected ]]; then
		resource_aware_verify_restart "$pod" "$node" "$mountpath" "$recovery_name"
	fi
	kubectl -n "$NS" delete sandboxpool "$RESOURCE_AWARE_OOM_POOL" --wait=true --timeout=120s >/dev/null
	wait_for "Pod-owned cgroup removed from node" 150 docker exec "$node" test ! -d "$mountpath"
	trap - EXIT
	resolve_daemon_down
	port_forward_down
	highlight "== verify-cgroup-oom complete: VM OOM isolated below live Fastlet =="
)

# --- max-concurrency soak (part of verify) ------------------------------------
# CONCURRENCY (default 5) is the per-fastlet slot capacity
# (maxSandboxesPerPod). The batch runs while the two probe sandboxes are
# still alive: 7 sandboxes exceed one fastlet's 5 slots, so the pool keeps
# two fastlet pods (poolMin=2, 10 slots) and the batch lands on both —
# proving concurrent restore across multiple fastlets on the shared golden
# snapshot. (Dynamic scale-out cannot trigger via the fastpath create: a
# full pool is rejected with ResourceExhausted BEFORE the Sandbox CR exists,
# so the controller never sees the pending demand.)
# Names use the sbx-stress- prefix so they never collide with the verify
# sandboxes.
CONCURRENCY="${CONCURRENCY:-5}"

stress_name() { printf 'sbx-stress-%d' "$1"; }

fastlet_pod_count() { # expected-count
	local got
	got="$(kubectl -n "$NS" get pods -l app=sandbox-fastlet -o jsonpath='{.items[*].metadata.name}' 2>/dev/null | wc -w | tr -d ' ')"
	[[ "$got" -eq "$1" ]]
}

verify_concurrent() {
	local i name t_run_done t_probe_start t_ping
	local -a t0s=() t_dones=() t_probes=() t_pings=()
	if [[ "$CONCURRENCY" -gt 5 ]]; then
		die "CONCURRENCY=$CONCURRENCY exceeds the pool's maxSandboxesPerPod=5"
	fi
	for i in $(seq 1 "$CONCURRENCY"); do
		name="$(stress_name "$i")"
		t0s+=("$(now_ms)")
		fastctl_run_sandbox "$name"
		t_dones+=("$(now_ms)")
	done
	log "created $CONCURRENCY sandboxes on top of 2 running sandboxes"
	wait_for "two fastlet pods ready (poolMin=2 topology)" 180 fastlet_pod_count 2
	pass "2 fastlet pods serving $((CONCURRENCY + 2)) sandboxes (2 x 5 slots)"
	# Sequential probing with probe-start-relative timing: every sandbox
	# records its own first-200 wait from the moment ITS probe began, so the
	# reported value is never polluted by the earlier sandboxes' probes or
	# reporting. (Parallel subshell probing was dropped: it kept hanging on
	# the shared daemon/port-forward background jobs.)
	for i in $(seq 1 "$CONCURRENCY"); do
		name="$(stress_name "$i")"
		t_probe_start="$(now_ms)"
		wait_until "execd /ping $name" 120000 probe_execd "$name"
		t_ping="$(now_ms)"
		show_e2e_latency "$name" "${t0s[$((i - 1))]}" "${t_dones[$((i - 1))]}" "$t_ping" "$t_probe_start"
		show_restore_timings "$name"
		report_create_tail "$name" "${t0s[$((i - 1))]}" "${t_dones[$((i - 1))]}"
		show_ping_latency "$name"
	done
	pass "$CONCURRENCY sandboxes Ready (concurrent VMs from the shared snapshot)"
	pass "execd /ping reachable on all $CONCURRENCY sandboxes (via central proxy)"
}

verify_sandbox() { # sandbox-name
	local name="$1" t0 t_run_done t_probe_start t_ping
	t0="$(now_ms)"
	fastctl_run_sandbox "$name"
	t_run_done="$(now_ms)"
	# Availability is judged END-TO-END: the first successful execd /ping
	# through the central proxy, not the eventually-consistent CR status
	# (fastpath create already blocked on completion=READY, so the route is
	# resolvable as soon as run returns).
	t_probe_start="$(now_ms)"
	wait_until "execd /ping" 120000 probe_execd "$name"
	t_ping="$(now_ms)"
	show_e2e_latency "$name" "$t0" "$t_run_done" "$t_ping" "$t_probe_start"
	show_restore_timings "$name"
	report_create_tail "$name" "$t0" "$t_run_done"
	show_ping_latency "$name"
	if sandbox_ready "$name"; then
		log "    CR status Ready confirmed (eventual consistency)"
	fi
	pass "execd /ping reachable on $name (via central proxy)"
}

verify_delete_all() {
	local i name
	for name in "$SBX_SANDBOX" "${SBX_SANDBOX}-2"; do
		fastctl delete "$name" >/dev/null 2>&1 || true
	done
	for i in $(seq 1 "$CONCURRENCY"); do
		name="$(stress_name "$i")"
		fastctl delete "$name" >/dev/null 2>&1 || true
	done
	wait_for "agent leases drained" 120 agent_leases_drained
	wait_for "jail dirs cleaned" 120 jails_cleaned
	pass "delete cleaned leases + jails ($((CONCURRENCY + 2)) sandboxes)"
}

# --- verify-execd-api: execd HTTP API usability in the Firecracker guest ----
# Dedicated execd protocol battery for the golden snapshot (OpenSandbox issue
# #1695): POST /command reportedly hangs in the Firecracker guest (connection
# up, SSE never streams, curl times out with 0 bytes) while GET /ping on the
# same listener answers instantly and a malformed body returns 400 — proving
# the request reaches execd and the stall sits in the runCommand path
# (stdlog descriptor/tail -> getShell -> launchManaged).
#
# The battery drives the execd HTTP API over the SAME DIRECT_FASTLET_PROXY
# route the /ping probes use (no central sandbox-proxy), and adds a
# no-proxy-at-all control that curls the guest execd (172.30.0.3:44772)
# straight from the sandbox's slot netns inside the fastlet pod.
#
# Root-cause signal (not just red/green): cases that write NOTHING to stdout
# (/bin/false, a missing binary) complete whenever the synchronous init
# sequence does not stall, while output-producing cases (echo / pipe / sleep)
# additionally exercise the stdout-file + tail pipeline. So:
#   everything HANGs                    -> init-sequence stall (stdlog/getShell)
#   only output-producing cases HANG    -> stdout file/tail pipeline suspect
#   everything completes                -> execd API usable (not reproduced)
EXECD_API_SBX="${EXECD_API_SBX:-sandbox-execd-api}"
# EXECD_API_KEEP_SANDBOX=1 keeps the sandbox (and its jail) after the battery
# so the guest serial console — execd logs included — can be read from
# firecracker.log before the jail is removed.
EXECD_API_KEEP_SANDBOX="${EXECD_API_KEEP_SANDBOX:-0}"
EXECD_API_CASES=()
EXECD_API_URI=""
EXECD_API_CRED=""
EXECD_API_LPORT=""
EXECD_API_HOST=""

# execd_route_resolve resolves the execd port route of a sandbox
# (DIRECT_FASTLET_PROXY, the durable-assignment fastlet) and maps the fastlet
# authority to the local port-forward — the same plumbing probe_execd uses.
# Sets EXECD_API_URI / EXECD_API_CRED / EXECD_API_LPORT / EXECD_API_HOST.
execd_route_resolve() { # sandbox-name
	local name="$1" out path cred uri host
	out="$(gen_endpoint_for "$name" 44772 2>/dev/null)" || return 1
	path="$(printf '%s' "$out" | cut -f1)"
	cred="$(printf '%s' "$out" | cut -f2)"
	[[ -n "$path" && -n "$cred" ]] || return 1
	uri="$(printf '%s' "$path" | sed 's|^[a-z]*://[^/]*||')"
	host="$(printf '%s' "$path" | sed 's|^[a-z]*://\([^/:]*\).*|\1|')"
	EXECD_API_URI="$uri"
	EXECD_API_CRED="$cred"
	EXECD_API_HOST="$host"
	ensure_fastlet_forward "$host" || return 1
	EXECD_API_LPORT="$FASTLET_RESOLVED_PORT"
}

# execd_base_url prints the base curl URL of the resolved execd route
# (http://127.0.0.1:<forwarded-port><route-path>).
execd_base_url() {
	printf 'http://127.0.0.1:%s%s' "$EXECD_API_LPORT" "$EXECD_API_URI"
}

record_api_row() { # name verdict detail
	EXECD_API_CASES+=("$1|$2|$3")
	printf '  %-16s %-9s %s\n' "$1" "$2" "$3" | tee -a "$WORK/run.log"
}

# execd_ping_case: GET /ping control on the resolved route (must answer
# instantly with 200; the issue's baseline).
execd_ping_case() {
	local meta rc=0 http elapsed
	meta="$(curl -sS -m 5 -H "X-Fast-Sandbox-Route-Credential: $EXECD_API_CRED" \
		-o /dev/null -w '%{http_code} %{time_total}' "$(execd_base_url)/ping" 2>/dev/null)" \
		|| rc=$?
	http="$(awk '{print $1}' <<<"$meta")"
	elapsed="$(awk '{print $2}' <<<"$meta")"
	if [[ "$http" == "200" ]]; then
		record_api_row "ping" PASS "HTTP 200 in ${elapsed}s"
	else
		record_api_row "ping" FAIL "http=${http:-000} rc=$rc"
	fi
}

# execd_command_case posts one JSON /command body over the resolved route and
# classifies the outcome. Row verdicts:
#   PASS       expected outcome arrived: execution_complete SSE (exit 0),
#              OR the structured error SSE execd sends for non-zero exits
#              (expect=error-event), OR the fast 400 (expect=error400)
#   RESPONDED  HTTP 200 with SSE bytes but neither completion nor error event
#   HANG       nothing received until the curl timeout (issue #1695 symptom)
#   FAIL       outcome mismatched the expectation / other transport error
execd_command_case() { # name timeout-s expect body
	local name="$1" timeout_s="$2" expect="$3" body="$4"
	local meta rc=0 http bytes elapsed snippet has_complete has_error
	meta="$(curl -sS -N -m "$timeout_s" \
		-H "X-Fast-Sandbox-Route-Credential: $EXECD_API_CRED" \
		-H 'Content-Type: application/json' -H 'Accept: text/event-stream' \
		--data-binary "$body" \
		-o "$WORK/execd-api-$name.out" \
		-w '%{http_code} %{size_download} %{time_total}' \
		"$(execd_base_url)/command" 2>"$WORK/execd-api-$name.err")" \
		|| rc=$?
	http="$(awk '{print $1}' <<<"$meta")"; http="${http:-000}"
	bytes="$(awk '{print $2}' <<<"$meta")"; bytes="${bytes:-0}"
	elapsed="$(awk '{print $3}' <<<"$meta")"
	# Keep the RAW execd response for every case in the run log (assertions
	# alone would hide what execd actually answered).
	{
		printf 'execd-api case %-9s raw response (http=%s rc=%s):\n' "$name" "$http" "$rc"
		sed 's/^/    execd> /' "$WORK/execd-api-$name.out" 2>/dev/null
		sed 's/^/    execd> /' "$WORK/execd-api-$name.err" 2>/dev/null
	} >> "$WORK/run.log" 2>/dev/null || true
	if [[ "$expect" == "error400" ]]; then
		if [[ "$http" == "400" ]]; then
			record_api_row "$name" PASS "malformed JSON -> HTTP 400 in ${elapsed}s (request reaches execd)"
		elif [[ "$http" == "000" && "$rc" == "28" ]]; then
			record_api_row "$name" HANG "malformed JSON ALSO hangs (${timeout_s}s, no response)"
		else
			record_api_row "$name" FAIL "expected HTTP 400, got $http (rc=$rc)"
		fi
		return 0
	fi
	has_complete="$(grep -c "execution_complete" "$WORK/execd-api-$name.out" 2>/dev/null || true)"
	has_error="$(grep -c '"type":"error"' "$WORK/execd-api-$name.out" 2>/dev/null || true)"
	if [[ "$has_complete" -gt 0 ]]; then
		# execd streams execution_complete only for exit code 0.
		if [[ "$expect" == "error-event" ]]; then
			record_api_row "$name" FAIL "expected an error SSE for a non-zero exit, got execution_complete"
		else
			record_api_row "$name" PASS "execution_complete in ${elapsed}s (http=$http, $bytes bytes)"
		fi
	elif [[ "$has_error" -gt 0 ]]; then
		# execd reports non-zero exits / launch failures via a structured
		# SSE error event (no execution_complete) — correct protocol.
		if [[ "$expect" == "error-event" ]]; then
			record_api_row "$name" PASS "structured error SSE in ${elapsed}s (non-zero exit, http=$http, $bytes bytes)"
		else
			snippet="$(head -c 160 "$WORK/execd-api-$name.out" 2>/dev/null | tr '\n|' ' ;' | cut -c1-160)"
			record_api_row "$name" FAIL "error SSE where completion was expected: $snippet"
		fi
	elif [[ "$http" == "200" && "$bytes" -gt 0 ]]; then
		snippet="$(head -c 160 "$WORK/execd-api-$name.out" 2>/dev/null | tr '\n|' ' ;' | cut -c1-160)"
		record_api_row "$name" RESPONDED "SSE bytes but no completion/error event: $snippet"
	elif [[ "$rc" == "28" ]]; then
		record_api_row "$name" HANG "curl timeout ${timeout_s}s, $bytes bytes (http=$http)"
	else
		snippet="$(head -c 160 "$WORK/execd-api-$name.err" 2>/dev/null | tr '\n|' ' ;' | cut -c1-160)"
		record_api_row "$name" FAIL "http=$http rc=$rc bytes=$bytes err: $snippet"
	fi
}

# execd_slot_netns finds a live per-sandbox slot netns inside the sandbox's
# fastlet pod (the netns whose VM tap vmtap0 is UP). Prints "pod netns".
execd_slot_netns() { # sandbox-name
	local sbx="$1" pod lines ns
	pod="$(kubectl -n "$NS" get sandbox "$sbx" -o jsonpath='{.status.placement.fastletName}' 2>/dev/null)"
	[[ -n "$pod" ]] || return 1
	lines="$(kubectl -n "$NS" exec -c fastlet "pod/$pod" -- ip netns list 2>/dev/null)" || return 1
	while read -r ns _; do
		[[ -n "$ns" ]] || continue
		if kubectl -n "$NS" exec -c fastlet "pod/$pod" -- ip netns exec "$ns" ip link show vmtap0 2>/dev/null | grep -q "state UP"; then
			printf '%s %s\n' "$pod" "$ns"
			return 0
		fi
	done <<<"$lines"
	return 1
}

# execd_netns_control probes the guest execd straight from the slot netns
# (guest 172.30.0.3:44772 — zero proxies) with the fastlet image's busybox
# wget. The /ping control runs FIRST and gates the /command probe: when the
# guest is not reachable from the netns at all (netns/ping also fails) the
# rows are SKIP — that is a data-plane/path issue, not execd, and must not
# pollute the API verdict. Skipped entirely when the applet is unavailable.
execd_netns_control() { # sandbox-name
	local sbx="$1" pod ns ping_out cmd_out rc=0
	read -r pod ns < <(execd_slot_netns "$sbx") || {
		record_api_row "netns" SKIP "no live slot netns found in the fastlet pod"
		return 0
	}
	if ! kubectl -n "$NS" exec -c fastlet "pod/$pod" -- busybox wget --help 2>&1 | grep -q -- "--post-data"; then
		record_api_row "netns" SKIP "busybox wget (--post-data) unavailable in the fastlet image"
		return 0
	fi
	ping_out="$(kubectl -n "$NS" exec -c fastlet "pod/$pod" -- ip netns exec "$ns" \
		busybox wget -S -T 8 -qO - \
		--header 'Content-Type: application/json' \
		"http://172.30.0.3:44772/ping" 2>&1)" || rc=$?
	if ! grep -q "HTTP/1.1 200\|HTTP/1.0 200" <<<"$ping_out"; then
		record_api_row "netns" SKIP "guest not reachable from slot netns $ns (netns/ping fails: data-plane path, not execd)"
		return 0
	fi
	record_api_row "netns/ping" PASS "guest execd answered 200 directly in netns $ns"
	cmd_out="$(kubectl -n "$NS" exec -c fastlet "pod/$pod" -- ip netns exec "$ns" \
		busybox wget -S -T 8 -qO - \
		--header 'Content-Type: application/json' \
		--header 'Accept: text/event-stream' \
		--post-data '{"command":"echo probe-ok"}' \
		"http://172.30.0.3:44772/command" 2>&1)" || rc=$?
	if grep -q "execution_complete" <<<"$cmd_out"; then
		record_api_row "netns/command" PASS "guest execd completed directly in netns $ns"
	elif grep -q '"type":"error"' <<<"$cmd_out"; then
		record_api_row "netns/command" PASS "guest execd answered with a structured error SSE in netns $ns"
	else
		record_api_row "netns/command" HANG "no guest /command response in netns $ns (rc=$rc): $(head -c 120 <<<"$cmd_out")"
	fi
}

# execd_api_dump_console captures execd's own log lines from the guest
# serial console (firecracker.log) BEFORE the sandbox is deleted (cleanup
# removes the jail). execd logs to /dev/console and the jailer stores the
# firecracker stdout (the console) under
# <StateRoot>/jails/firecracker/<uid[:32]>/root/firecracker.log, readable
# from the fastlet pod. Best effort — a missing/unreadable log only warns.
execd_api_dump_console() { # sandbox-name
	local name="$1" pod uid32 logfile
	pod="$(kubectl -n "$NS" get sandbox "$name" -o jsonpath='{.status.placement.fastletName}' 2>/dev/null)" || return 0
	uid32="$(kubectl -n "$NS" get sandbox "$name" -o jsonpath='{.metadata.uid}' 2>/dev/null | cut -c1-32)"
	[[ -n "$pod" && -n "$uid32" ]] || return 0
	logfile="/var/lib/fast-sandbox/firecracker/jails/firecracker/$uid32/root/firecracker.log"
	if ! kubectl -n "$NS" exec -c fastlet "pod/$pod" -- sh -c "test -s '$logfile'" >/dev/null 2>&1; then
		log "execd-api: guest console $logfile not found on $pod (evidence capture skipped)"
		return 0
	fi
	highlight "  key node: guest console evidence for '$name' (execd logs from firecracker.log)"
	log "execd-api: execd-relevant console lines ($logfile):"
	kubectl -n "$NS" exec -c fastlet "pod/$pod" -- sh -c \
		"grep -aE 'Requested: (POST|GET)|crypto/rand|received command|StreamEvent|CommandExecError|starting OpenSandbox| error' '$logfile' | tail -60" \
		| sed 's/^/    /' | tee -a "$WORK/run.log" || true
	log "execd-api: raw console tail (last 25 lines):"
	kubectl -n "$NS" exec -c fastlet "pod/$pod" -- sh -c "tail -25 '$logfile'" \
		| sed 's/^/    /' | tee -a "$WORK/run.log" || true
	pass "guest console evidence dumped before teardown"
}

verify_execd_api_sandbox() { # sandbox-name
	local name="$1"
	fastctl_run_sandbox "$name"
	wait_until "execd /ping on $name" 120000 probe_execd "$name"
	execd_route_resolve "$name" || fail "execd route resolve failed for $name"
	log "execd-api: route $(execd_base_url) (DIRECT_FASTLET_PROXY, credential route)"
	pass "sandbox $name running, execd /ping reachable end-to-end"
}

verify_execd_api_battery() {
	local body_pipe
	EXECD_API_CASES=()
	execd_ping_case
	execd_command_case "bad-json" 5 error400 '{not-json'
	execd_command_case "echo" 8 completed '{"command":"echo probe-ok"}'
	body_pipe="{\"command\":\"printf 'a b c\\n' | wc -w\"}"
	execd_command_case "pipe" 8 completed "$body_pipe"
	execd_command_case "sleep" 10 completed '{"command":"sleep 1 && echo done-after-sleep"}'
	execd_command_case "false" 8 error-event '{"command":"/bin/false"}'
	execd_command_case "missing" 8 error-event '{"command":"definitely-not-a-real-binary-xyz"}'
	pass "route battery complete (see rows above)"
}

verify_execd_api_netns() { # sandbox-name
	execd_netns_control "$1"
	pass "slot-netns controls complete (no proxy; SKIP when the guest is unreachable from the netns)"
}

verify_execd_api_cleanup() { # sandbox-name
	local name="$1" pod uid32
	if [[ "$EXECD_API_KEEP_SANDBOX" == "1" ]]; then
		# The battery hung (issue #1695). Keep the VM alive so the execd
		# side can be inspected: execd logs to /dev/console, the jailer
		# captures firecracker stdout (the serial console) in
		# <StateRoot>/jails/firecracker/<sandbox-id[:32]>/root/firecracker.log.
		# The battery's own hang attempts are ALREADY in that log — read it
		# first (look for "received command", "StreamEvent.OnExecuteInit",
		# "CommandExecError"); for a live replay, tail BEFORE re-running the
		# battery (the next run's leftover removal recycles this sandbox).
		pod="$(kubectl -n "$NS" get sandbox "$name" -o jsonpath='{.status.placement.fastletName}' 2>/dev/null)"
		uid32="$(kubectl -n "$NS" get sandbox "$name" -o jsonpath='{.metadata.uid}' 2>/dev/null | cut -c1-32)"
		log "diagnosis: sandbox $name KEPT (EXECD_API_KEEP_SANDBOX=1)"
		log "diagnosis: this battery's execd log lines are in firecracker.log on pod $pod:"
		log "  kubectl -n $NS exec -c fastlet pod/$pod -- sh -c 'grep -aE \"starting OpenSandbox|received command|StreamEvent|CommandExecError|error\" /var/lib/fast-sandbox/firecracker/jails/firecracker/$uid32/root/firecracker.log | tail -80'"
		log "diagnosis: for a LIVE replay, run this tail in one terminal BEFORE the next battery:"
		log "  kubectl -n $NS exec -c fastlet pod/$pod -- sh -c 'tail -f /var/lib/fast-sandbox/firecracker/jails/firecracker/*/root/firecracker.log'"
		log "  then: EXECD_API_KEEP_SANDBOX=1 ./scripts/integration-env.sh verify-execd-api"
		log "diagnosis: teardown afterwards with:  fastctl delete $name  (or re-run verify-execd-api)"
		rm -f "$WORK"/execd-api-*.out "$WORK"/execd-api-*.err
		return 0
	fi
	fastctl delete "$name" >/dev/null 2>&1 || true
	wait_for "execd-api sandbox gone" 120 sandbox_gone "$name"
	rm -f "$WORK"/execd-api-*.out "$WORK"/execd-api-*.err
	pass "sandbox $name deleted; workspace clean"
}

# --- verify-p2p: P2P data-plane evidence (stage 2, against the dart node) -----
# Proves the wiring end to end on the real store: agent-signed presigned URL
# -> node-local DART prefix route -> origin fetch (first read) -> DART block
# cache (second read, zero new origin blocks). Cross-node peer hits need a
# second worker; on the single-node topology the cache-hit half is asserted
# and the origin counter is recorded as the baseline.
p2p_source_counters() { # pod  (stdout: "cache <n>"; "peer <n>"; "origin <n>"; parses DART's own metric)
	local pod="$1" metrics
	metrics="$(kubectl exec -n "$NS" "$pod" -c firecracker-agent -- sh -c 'curl -fsS --noproxy "*" http://127.0.0.1:8147/metrics' 2>/dev/null || true)"
	printf '%s\n' "$metrics" | grep -E '^dart_block_source_total' \
		| sed -E 's/^dart_block_source_total\{source="([a-z]+)"\} ([0-9]+)$/\1 \2/' || true
}

p2p_source_delta() { # before-file after-file -> "cache <n> peer <n> origin <n>"
	local source delta line_before line_after value_before value_after
	for source in cache peer origin; do
		line_before="$(grep "^$source " "$1" || true)"
		line_after="$(grep "^$source " "$2" || true)"
		value_before="${line_before##* }"; value_after="${line_after##* }"
		delta=$(( ${value_after:-0} - ${value_before:-0} ))
		printf '%s %d\n' "$source" "$delta"
	done
}

verify_p2p() {
	local manifest_ref manifest_key build_key probe_key presigned probe_url
	local pods pod node before after cache_delta origin_delta peer_delta
	manifest_ref="$(kubectl_get "sandboxtemplate/$SBX_TEMPLATE" '{.status.manifestRef}')"
	[[ "$manifest_ref" == s3://* ]] || die "manifestRef is not an s3 URL: $manifest_ref"
	manifest_key="${manifest_ref#s3://$MINIO_BUCKET/}"
	build_key="$(dirname "$manifest_key")"
	probe_key="$build_key/rootfs.ext4"

	# The presigned URL must name the MinIO container IP on the kind network
	# (the node containers' view of the store), not the host loopback the
	# dev alias signs for. A fresh shell has no MINIO_ENDPOINT (up derived
	# it in its own process), so resolve it here like verify-snapshot does.
	local endpoint_host
	[[ -n "$MINIO_ENDPOINT" ]] || resolve_minio_endpoint
	endpoint_host="${MINIO_ENDPOINT#http://}"
	[[ -n "$endpoint_host" ]] || die "MINIO_ENDPOINT could not be resolved (is the MinIO container up?)"
	mc alias set chain-net "$MINIO_ENDPOINT" "$MINIO_AK" "$MINIO_SK" >/dev/null 2>&1 || true
	# mc has no "presign" subcommand; "share download" is its presigned-URL
	# generator (the JSON field is "share"). Tolerate older builds that only
	# print the human "Share: <url>" form.
	local share_out
	share_out="$(mc --json share download --expire 1h "chain-net/$MINIO_BUCKET/$probe_key" 2>/dev/null || true)"
	presigned="$(printf '%s' "$share_out" | jq -r '.share // empty' 2>/dev/null || true)"
	if [[ "$presigned" != http* ]]; then
		presigned="$(printf '%s' "$share_out" | sed -n 's/^Share: //p')"
	fi
	[[ "$presigned" == http* ]] || die "mc share download returned no presigned URL for $probe_key (got '$share_out')"
	log "verify-p2p probe object: $probe_key ($(mc stat --json "chain-net/$MINIO_BUCKET/$probe_key" 2>/dev/null | jq -r '.size' 2>/dev/null || echo '?' ) bytes)"

	pods="$(kubectl -n "$NS" get pods -l component=firecracker-runtime -o jsonpath='{.items[*].metadata.name}')"
	[[ -n "$pods" ]] || die "no agent pods"
	for pod in $pods; do
		node="$(kubectl -n "$NS" get pod "$pod" -o jsonpath='{.spec.nodeName}')"
		before="$(mktemp)"; after="$(mktemp)"
		p2p_source_counters "$pod" > "$before"
		# First read: cold blocks must come from the origin.
		log "p2p $node: first read (cold, origin expected)"
		kubectl exec -n "$NS" "$pod" -c firecracker-agent -- sh -c \
			"curl -fsS --noproxy '*' -o /dev/null 'http://127.0.0.1:8145/dart/$presigned'" \
			|| die "first DART read failed on $node"
		# Second read: served from the DART block cache, origin delta = 0.
		log "p2p $node: second read (warm, cache expected)"
		kubectl exec -n "$NS" "$pod" -c firecracker-agent -- sh -c \
			"curl -fsS --noproxy '*' -o /dev/null 'http://127.0.0.1:8145/dart/$presigned'" \
			|| die "second DART read failed on $node"
		p2p_source_counters "$pod" > "$after"
		while read -r source delta; do
			case "$source" in
				cache) cache_delta="$delta" ;;
				peer) peer_delta="$delta" ;;
				origin) origin_delta="$delta" ;;
			esac
		done < <(p2p_source_delta "$before" "$after")
		log "p2p $node: block_source deltas cache=+$cache_delta peer=+$peer_delta origin=+$origin_delta"
		if [[ "$cache_delta" -gt 0 && "$origin_delta" -eq 0 ]]; then
			pass "p2p $node: warm read served by the P2P block cache (origin delta = 0)"
		else
			fail "p2p $node: warm read did not hit the cache (cache=+$cache_delta origin=+$origin_delta)"
		fi
		rm -f "$before" "$after"
	done
	highlight "== verify-p2p complete: presign -> DART -> origin (cold) -> block cache (warm) =="
	highlight "   cross-node peer hits require a 2-worker cluster (see docs/guides/firecracker-integration-env.md §8)"
}

verify_execd_api() {
	local name="$EXECD_API_SBX" row verdict
	local api_hang=0 api_pass=0 api_other=0 api_skip=0 api_total=0
	port_forward_up
	resolve_daemon_up
	trap 'port_forward_down; resolve_daemon_down' EXIT
	run_stage "execd-api 1: sandbox create + execd /ping (route plumbing)" \
		verify_execd_api_sandbox "$name"
	run_stage "execd-api 2: API battery over the fastlet-proxy route" \
		verify_execd_api_battery
	run_stage "execd-api 3: no-proxy controls (slot netns -> guest 172.30.0.3)" \
		verify_execd_api_netns "$name"
	for row in "${EXECD_API_CASES[@]}"; do
		verdict="${row#*|}"
		verdict="${verdict%%|*}"
		case "$verdict" in
			HANG) api_hang=$((api_hang + 1)) ;;
			PASS) api_pass=$((api_pass + 1)) ;;
			SKIP) api_skip=$((api_skip + 1)) ;;
			*) api_other=$((api_other + 1)) ;;
		esac
		api_total=$((api_total + 1))
	done
	highlight "  key node: execd API verdict on '$name' (execd protocol, issue #1695)"
	if [[ "$api_hang" -gt 0 ]]; then
		printf '    REPRODUCED #1695: %d/%d API cases hang (0 bytes) while /ping stays up\n' \
			"$api_hang" "$api_total" | tee -a "$WORK/run.log"
		printf '    root-cause read: all command cases HANG -> synchronous init stall (stdlog\n    descriptor / getShell / launchManaged); only echo/pipe/sleep HANG -> stdout\n    file/tail pipeline\n' | tee -a "$WORK/run.log" >/dev/null
	elif [[ "$api_other" -eq 0 ]]; then
		printf '    NOT REPRODUCED: execd API fully usable (%d/%d PASS, %d SKIP control rows)\n' \
			"$api_pass" "$api_total" "$api_skip" | tee -a "$WORK/run.log"
	else
		printf '    PARTIAL: %d PASS, %d HANG, %d other, %d SKIP of %d — inspect rows above\n' \
			"$api_pass" "$api_hang" "$api_other" "$api_skip" "$api_total" | tee -a "$WORK/run.log"
	fi
	run_stage "execd-api 4: guest console evidence (firecracker.log, auto-captured)" \
		execd_api_dump_console "$name"
	run_stage "execd-api 5: sandbox delete + cleanup" verify_execd_api_cleanup "$name"
	trap - EXIT
	resolve_daemon_down
	port_forward_down
	stage_summary
	highlight "== verify-execd-api complete: execd protocol battery + no-proxy controls =="
}

# --- verify-egress: egress Actions-channel integration -----------------------
# Network policy is delivered over the Sandbox Actions channel only this
# phase (SET_BINDING binding.input / LIFECYCLE_HOOK / REMOVE_BINDING); the
# credential channel (proxy route / UID / vault) is deferred. Requires the
# requirement-owned egress image loaded into Kind.
EGRESS_POOL="firecracker-egress-pool"
EGRESS_IMAGE="docker.io/opensandbox/egress:latest"
EGRESS_SBX="sandbox-egress"

egress_image_ready() {
	# docker images reports repositories without the docker.io registry
	# prefix (docker pull opensandbox/egress:latest lands as
	# opensandbox/egress:latest), so match either spelling.
	local local_ref
	local_ref="$(docker images --format '{{.Repository}}:{{.Tag}}' 2>/dev/null | grep -E '(^|/)opensandbox/egress:latest$' | head -n 1)" || {
		fail "egress image opensandbox/egress:latest is not present in local docker; load it first (docker pull opensandbox/egress:latest)"
		return 1
	}
	# Skip the (slow) re-load when the image is already inside the Kind
	# nodes; kind load is otherwise repeated on every verify-egress run.
	if kind_node_image_present "$EGRESS_IMAGE"; then
		log "egress image already loaded into Kind (skipping kind load)"
		return 0
	fi
	log "loading egress image into Kind (this can take minutes for large images)..."
	timeout 600 kind load docker-image "$local_ref" --name "$KIND_CLUSTER"
}

kind_node_image_present() { # image
	local node images image="$1" bare="${1#docker.io/}"
	node="$(kind get nodes --name "$KIND_CLUSTER" 2>/dev/null | head -n 1)"
	[[ -n "$node" ]] || return 1
	images="$(docker exec "$node" crictl images --output json 2>/dev/null)"
	grep -q "\"$image\"" <<< "$images" || grep -q "\"$bare\"" <<< "$images"
}

egress_fastlet_pod() {
	# Fallback used before the sandbox exists (pool readiness): pick a live
	# pod of this pool — every fastlet pod carries an egress sidecar. sed
	# reads the whole list (no SIGPIPE under pipefail) and prints the first.
	egress_pool_pods_live | sed -n '1p'
}

# egress_sandbox_pod resolves the fastlet pod a sandbox is placed on (the
# pool runs multiple pods; e.g. the restart stage must kill the egress
# sidecar the sandbox actually uses so the Fastlet replay happens there).
egress_sandbox_pod() { # sandbox
	kubectl -n "$NS" get sandbox "$1" -o jsonpath='{.status.placement.fastletName}' 2>/dev/null
}

# egress_pool_pods lists every fastlet pod of the egress pool. The pool runs
# poolMin=2 pods and a sandbox can land on either, so log/count assertions
# must scan all of them instead of pinning one pod.
egress_pool_pods() {
	local out attempt
	for attempt in 1 2 3; do
		out="$(kubectl -n "$NS" get pods \
			-l "app=sandbox-fastlet,fast-sandbox.io/pool=$EGRESS_POOL" \
			-o jsonpath='{.items[*].metadata.name}' 2>/dev/null)"
		if [[ -n "$out" ]]; then
			echo "$out"
			return 0
		fi
		sleep 1
	done
	return 1
}

# egress_pool_pods_live lists the pool's fastlet pods that are NOT
# terminating. A pool replacement (delete + apply) leaves the old pod behind
# in Terminating while the replacement starts, so readiness, exec and log
# checks must never pick the corpse.
egress_pool_pods_live() {
	kubectl -n "$NS" get pods \
		-l "app=sandbox-fastlet,fast-sandbox.io/pool=$EGRESS_POOL" -o json 2>/dev/null \
		| jq -r '[.items[] | select(.metadata.deletionTimestamp == null) | .metadata.name] | .[]' 2>/dev/null || true
}

# egress_fastlets_gone reports that no fastlet pod of the pool is left
# (terminating ones included); verify-egress waits on it after the delete so
# the replacement never races the old pod's teardown.
egress_fastlets_gone() {
	[[ "$(kubectl -n "$NS" get pods \
		-l "app=sandbox-fastlet,fast-sandbox.io/pool=$EGRESS_POOL" \
		-o name 2>/dev/null | wc -l | tr -d ' ')" -eq 0 ]]
}

egress_container_ready() {
	local pod
	for pod in $(egress_pool_pods_live); do
		if kubectl -n "$NS" get pod "$pod" -o jsonpath='{range .status.containerStatuses[*]}{.name}{"="}{.ready}{" "}{end}' 2>/dev/null | grep -q 'egress=true'; then
			return 0
		fi
	done
	return 1
}

# egress_warm_ready reports whether the recreated egress pool has cached its
# warm image (the fastlet can only accept Sandboxes after the agent pull +
# capacity heartbeat; creating earlier races into ResourceExhausted).
egress_warm_ready() {
	kubectl -n "$NS" get sandboxpool "$EGRESS_POOL" -o jsonpath='{.status.warmImages[*].cachedFastlets}' 2>/dev/null | grep -qv '^0*$'
}

# Protocol cross-verification (live): GET /_fastlet/v1/actions/status must
# echo the shared apiVersion, ready=true, and a non-empty instanceId. The
# egress Handler binds Pod loopback only (127.0.0.1:18080), so the probe
# runs inside the egress container (the image ships curl + nftables).
egress_status_ready() {
	local pod out
	pod="$(egress_fastlet_pod)"
	[[ -n "$pod" ]] || return 1
	out="$(kubectl -n "$NS" exec "pod/$pod" -c egress -- \
		curl -fsS -m 5 "http://127.0.0.1:18080/_fastlet/v1/actions/status" 2>/dev/null)"
	[[ "$out" == *'"apiVersion":"sandbox.fast.io/actions/v1"'* && "$out" == *'"ready":true'* && "$out" == *'"instanceId":'* ]]
}

# egress_template_state_capable reports whether the live egress Handler
# declares the TemplateStateExport capability (seal-free template carry +
# land-for-next-registration, opensandbox#2312). Without it, template
# snapshots REFUSE to publish state-less (by design, loud failure), so the
# template+clone stage is skipped rather than failed.
egress_template_state_capable() {
	local pod out
	pod="$(egress_fastlet_pod)"
	[[ -n "$pod" ]] || return 1
	out="$(kubectl -n "$NS" exec "pod/$pod" -c egress -- \
		curl -fsS -m 5 "http://127.0.0.1:18080/_fastlet/v1/actions/status" 2>/dev/null)" || return 1
	jq -e '.templateStateExport == true' >/dev/null 2>&1 <<<"$out"
}

# egress_relay_capable reports whether the live egress Handler declares the
# policyTransfer capability. A relay-native egress (policyTransfer=true)
# honors runtime policy mutations ONLY through PUT /policy/{uid} — the
# binding-input update path (fastctl update -> SET_BINDING) seeds fresh
# subjects only, so updating an existing subject through it silently leaves
# the enforcement stale. Older egress builds (flag absent/false) keep the
# legacy contract where SET_BINDING applies the new input in place.
egress_relay_capable() {
	local pod out
	pod="$(egress_fastlet_pod)"
	[[ -n "$pod" ]] || return 1
	out="$(kubectl -n "$NS" exec "pod/$pod" -c egress -- \
		curl -fsS -m 5 "http://127.0.0.1:18080/_fastlet/v1/actions/status" 2>/dev/null)" || return 1
	jq -e '.policyTransfer == true' >/dev/null 2>&1 <<<"$out"
}

egress_log_has() { # pattern
	local pod found="" lines
	for pod in $(egress_pool_pods_live); do
		lines="$(kubectl -n "$NS" logs "pod/$pod" -c egress --tail=300 2>/dev/null)"
		log "egress log check $pod: lines=$(grep -c . <<< "$lines") match=$(grep -c "$1" <<< "$lines")"
		if grep -q "$1" <<< "$lines"; then
			found=1
			break
		fi
	done
	if [[ -z "$found" ]]; then
		log "egress log pattern '$1' not found (pool pods: $(egress_pool_pods 2>/dev/null | tr '\n' ' '))"
	fi
	[[ -n "$found" ]]
}

# Count of SET_BINDING-applied lines across every pool pod's egress log.
# Used to distinguish a policy-update SET_BINDING from the initial one.
egress_set_binding_count() {
	local total=0 pod n
	for pod in $(egress_pool_pods_live); do
		n="$(kubectl -n "$NS" logs "pod/$pod" -c egress --tail=2000 2>/dev/null | grep -c "SET_BINDING applied")"
		total=$((total + n))
	done
	echo "$total"
}

# egress_patch_policy switches the Sandbox's egress policy, speaking the
# contract of the LIVE egress image:
#   - relay-native egress (policyTransfer=true): PUT /policy/{uid} through
#     the full InvokeHandlerAction chain — the only honored mutation path
#     (binding-input updates are seed-only and would leave the enforcement
#     stale). The CR binding is a CREATE-TIME seed and is deliberately NOT
#     maintained afterward: relay mutations are subject-local, so the
#     switch emits NO SET_BINDING and the caller must gate SET_BINDING
#     replay count assertions on egress_relay_capable.
#   - legacy egress: fastctl update re-delivers SET_BINDING and the handler
#     applies the new input in place.
egress_patch_policy() { # sandbox policy-json
	if egress_relay_capable; then
		local uid raw status
		uid="$(sandbox_uid "$1")" || fail "cannot resolve the uid of $1 for the policy relay"
		# The relay PUT body is the wrapped relay document (egress
		# policyRelayDocument: {policy: <binding-input shape>}), decoded
		# with DisallowUnknownFields — the bare binding input answers 400.
		local body
		body="$(jq -nc --argjson p "$2" '{policy: $p}')" || fail "invalid policy JSON for $1"
		raw="$(policy_relay "$1" PUT "/policy/$uid" "$body")" || fail "policy relay PUT failed for $1"
		status="$(policy_relay_status "$raw")"
		[[ "$status" == 2* ]] || fail "policy relay PUT for $1 answered HTTP $status: $(policy_relay_body "$raw")"
		log "policy switch via relay: $1 -> HTTP $status (subject-local; the CR seed is not maintained)"
		return 0
	fi
	# Output is kept: a silent update failure otherwise stalls the policy
	# wait below for no reason.
	fastctl update "$1" --action "egress=$2"
}

# Egress policy probes run INSIDE the sandbox guest through execd POST
# /command (full end-to-end: user command -> guest kernel -> slot gateway ->
# egress DNS proxy + per-subject nft enforcement) — no more emitting traffic
# from the fastlet pod's slot netns. For egress pools the driver injects the
# guest resolver (nameserver <slot gateway>), so DNS queries reach the
# egress DNS proxy via the gateway redirect; execd /command itself only
# became usable on the firecracker snapshot after the golden kernel switched
# to the 6.1 microvm kernel (VMGenID reseeds the guest CRNG at every
# restore — see verify-execd-api and OpenSandbox #1695).
EGRESS_PROBE_URL="http://example.com/"
EGRESS_DENY_POLICY='{"defaultAction":"deny"}'
# allow example.com (domain, resolved IPs land in the dyn_v4 set) plus a
# static IP (1.1.1.1, allow_v4) so IP-direct probing has a stable,
# reliably reachable target.
EGRESS_ALLOW_POLICY='{"egress":[{"action":"allow","target":"example.com"},{"action":"allow","target":"1.1.1.1"}],"defaultAction":"deny"}'

# --- egress policy assertions run IN-GUEST (end-to-end) -------------------
# DNS deny/allow, dyn_v4 probe IP and IP-direct assertions execute commands
# INSIDE the guest via execd /command (pod->guest direct at the current slot
# IP), so they traverse the guest -> egress data plane end-to-end — the
# delivery semantics users get. The subject netns helpers are kept ONLY as
# the plane-liveness readiness gate (a netns query exercises the egress
# plane without touching execd).
# execd control-path checks under an active egress policy (issue #1704
# discriminator): /ping + /command echo from the pod DIRECTLY into the guest
# execd (slot IP DNAT). If these succeed while guest-originated DNS replies
# are lost, the failure is the egress reply path — NOT egress blocking the
# execd control connection. Single-shot (no hammering).
# egress_print_raw prints the raw execd SSE response line-by-line (one
# frame per output line, blank frames preserved) inside a labeled fence so
# nothing is flattened or truncated. Emits on stderr (console + run.log);
# stdout is reserved for the decoded probe data.
egress_print_raw() { # label (reads lines on stdin)
	local label="$1"
	{
		printf '  --- execd raw: %s ---\n' "$label"
		cat
		printf '  --- end %s ---\n' "$label"
	} | tee -a "$WORK/run.log" >&2
}

egress_execd_run() { # sandbox-name command timeout-s -> command stdout; rc 0 on execution_complete
	local sbx="$1" body="$2" timeout_s="$3" url out rc http body_out attempt
	attempt=0
	while :; do
		attempt=$((attempt + 1))
		if ! execd_route_resolve "$sbx"; then
			log "egress proxy probe for $sbx: route resolve failed (attempt $attempt)"
			[[ "$attempt" -ge 8 ]] && return 1
			sleep 3
			continue
		fi
		url="$(execd_base_url)/command"
		out="$(curl -sS -m "$timeout_s" -N \
			-H "X-Fast-Sandbox-Route-Credential: $EXECD_API_CRED" \
			-H 'Content-Type: application/json' -H 'Accept: text/event-stream' \
			--data-binary "$body" -w $'\nHTTP=%{http_code}' \
			"$url" 2>/dev/null)"
		rc=$?
		http="$(sed -n 's/^HTTP=//p' <<<"$out" | tail -1)"
		body_out="$(sed '$d' <<<"$out")"
		log "egress proxy probe for $sbx (POST $url): rc=$rc http=${http:-000} cmd=$body"
		printf '%s\n' "$body_out" | egress_print_raw "POST $url cmd=$body http=$http rc=$rc" || true
		if [[ "$rc" -eq 0 && "$http" == "200" ]]; then
			break
		fi
		# Transient route/hang window after subject activation; poll.
		if [[ "$attempt" -ge 8 ]]; then
			log "egress proxy probe for $sbx: still failing after $attempt attempts"
			return 1
		fi
		sleep 3
	done
	jq -r 'select(.type == "stdout") | .text' <<<"$body_out" 2>/dev/null
	grep -q "execution_complete" <<<"$body_out"
}

egress_execd_ping() { # sandbox -> rc 0 when /ping answers 200 (through fastlet-proxy)
	local sbx="$1" url http no_cred attempt
	attempt=0
	while :; do
		attempt=$((attempt + 1))
		if ! execd_route_resolve "$sbx"; then
			log "egress proxy ping for $sbx: route resolve failed (attempt $attempt)"
			[[ "$attempt" -ge 8 ]] && return 1
			sleep 3
			continue
		fi
		url="$(execd_base_url)/ping"
		http="$(curl -sS -m 8 -o /dev/null -w '%{http_code}' \
			-H "X-Fast-Sandbox-Route-Credential: $EXECD_API_CRED" "$url" 2>/dev/null)"
		log "execd control path for $sbx (GET $url): http=${http:-000}"
		if [[ "$http" == "200" ]]; then
			return 0
		fi
		# Route-absent vs wrong-target discriminator: the fastlet-proxy
		# looks the route up BEFORE validating the credential, so an
		# unauthenticated probe answers 401/403 only when the route exists
		# in the store of the proxy actually reached — and 404 (route not
		# found) when it does not. A 401/403 here while the credential
		# probe 404s means the forwarded local port lands on a DIFFERENT proxy
		# than the sandbox's fastlet (issue #37 forward-target drift), not a
		# missing route.
		no_cred="$(curl -sS -m 5 -o /dev/null -w '%{http_code}' "$url" 2>/dev/null)"
		log "egress proxy ping for $sbx: diag no-credential on same local port -> http=${no_cred:-000} (401/403=route present here, 404=route absent here)"
		# Resolve-host vs forward-target vs placement cross-check: the resolve
		# host comes from the controller Registry entry of the sandbox's
		# ASSIGNMENT ANNOTATION, which can lag or disagree with the pod the
		# sandbox actually runs on (status.placement). Print who the probe
		# intended to reach, who the local forward actually lands on, and who
		# the sandbox reports as its placement.
		log "egress proxy ping for $sbx: diag resolve-host=$EXECD_API_HOST ($(fastlet_pod_name_for_ip "$EXECD_API_HOST" 2>/dev/null || echo 'no-such-pod')) placement=$(egress_sandbox_pod "$sbx" 2>/dev/null || echo '?') fwd=$(ps -eo args 2>/dev/null | grep -E "[k]ubectl -n $NS port-forward .*$EXECD_API_LPORT:5780" | head -1 | sed 's/^/[/;s/$/]/' || echo 'no-forward')"
		# Full map state: index-aligned IP/port/pid triples vs the real
		# kubectl port-forward processes. If the pid recorded for the
		# resolve host is alive but the port is served by a DIFFERENT
		# process, the map has drifted from the listener it created.
		local -i diag_i
		for diag_i in "${!FASTLET_IPS[@]}"; do
			local fwd_line
			fwd_line="$(ps -eo pid,args 2>/dev/null | grep -E "[k]ubectl -n $NS port-forward .*${FASTLET_PORTS[$diag_i]}:5780" | head -1 || true)"
			log "egress proxy ping for $sbx: diag map[$diag_i] ip=${FASTLET_IPS[$diag_i]} port=${FASTLET_PORTS[$diag_i]} pid=${FASTLET_PIDS[$diag_i]} alive=$(kill -0 "${FASTLET_PIDS[$diag_i]}" 2>/dev/null && echo yes || echo no) port-listening=$(tcp_listening "${FASTLET_PORTS[$diag_i]}" && echo yes || echo no) fwd=${fwd_line:-none}"
		done
		if [[ "$attempt" -ge 8 ]]; then
			log "egress proxy ping for $sbx: still failing after $attempt attempts"
			ps -eo args 2>/dev/null | grep -E "[k]ubectl -n $NS port-forward .*:5780" | sed 's/^/    forward> /' >&2 || true
			return 1
		fi
		if [[ "$attempt" -eq 2 ]]; then
			# A single failed probe can be a stale/foreign forward owning the
			# local port (the probe reached the WRONG fastlet). Deterministic
			# recovery: kill every forward and rebuild the map from the live
			# pod list, then keep polling on the fresh mapping.
			log "egress proxy ping for $sbx: rebuilding fastlet port-forwards after attempt $attempt"
			rebuild_fastlet_forwards
		fi
		sleep 3
	done
}

egress_execd_control() { # sandbox
	egress_execd_ping "$1" && egress_execd_run "$1" '{"command":"echo execd-control-ok"}' 12 >/dev/null
}

# egress_subject_netns() etc. — the slot netns name and gateway are read
# from the driver state meta.json.
egress_subject_netns() { # sandbox -> "netns gateway"
	local sbx="$1" pod uid meta ns gw
	pod="$(egress_sandbox_pod "$sbx")" || return 1
	uid="$(kubectl -n "$NS" get sandbox "$sbx" -o jsonpath='{.metadata.uid}' 2>/dev/null)"
	[[ -n "$pod" && -n "$uid" ]] || return 1
	meta="/var/lib/fast-sandbox/firecracker/sandboxes/$uid/meta.json"
	ns="$(kubectl -n "$NS" exec -c fastlet "pod/$pod" -- sh -c \
		"grep -m1 -oE '\"namespacePath\"[: ]*\"[^\"]+' $meta | sed 's#.*/##'" 2>/dev/null)"
	gw="$(kubectl -n "$NS" exec -c fastlet "pod/$pod" -- sh -c \
		"grep -m1 -oE '\"gateway\"[: ]*\"[0-9.]+' $meta | grep -oE '[0-9.]+$'" 2>/dev/null)"
	[[ -n "$ns" && -n "$gw" ]] || return 1
	printf '%s %s\n' "$ns" "$gw"
}

egress_subject_dns() { # sandbox dnsname -> rc (0 = resolved)
	local sbx="$1" dnsname="$2" ns gw out rc
	read -r ns gw < <(egress_subject_netns "$sbx") || return 1
	out="$(kubectl -n "$NS" exec -c fastlet "pod/$(egress_sandbox_pod "$sbx")" -- \
		ip netns exec "$ns" timeout 6 nslookup "$dnsname" "$gw" 2>&1)"
	rc=$?
	log "egress netns probe for $sbx (netns $ns, gw $gw, nslookup $dnsname): rc=$rc $(tr '\n' ' ' <<<"$out")"
	[[ "$rc" -eq 0 ]] && grep -q "Name:" <<<"$out"
}

egress_plane_ready() { # sandbox  (netns liveness; gate only, never assert policy through it)
	egress_subject_dns "$1" "example.com"
}

# --- IN-GUEST (end-to-end) policy assertions via execd /command ----------
# DNS deny/allow, dyn_v4 probe IP and IP-direct probes execute INSIDE the
# guest through execd (pod->guest direct at the current slot IP), so they
# traverse the guest -> egress data plane end-to-end. The netns helpers
# above remain only as the plane-liveness readiness gate.

egress_guest_reachable() { # sandbox  (IN-GUEST end-to-end)
	local out rc=0
	if out="$(egress_execd_run "$1" \
		'{"command":"timeout 6 sh -c '\''nslookup example.com 2>&1 || /usr/local/lib/sandbox-busybox/busybox nslookup example.com 2>&1'\''"}' 12)"; then
		rc=0
	else
		rc=1
	fi
	log "egress in-guest probe for $1 (execd /command nslookup example.com): rc=$rc $(tr '\n' ' ' <<<"$out")"
	[[ "$rc" -eq 0 ]] && grep -q "Name:" <<<"$out"
}

# egress_probe_ip extracts the first IPv4 A record resolved IN-GUEST (the
# proxy's Server line carries ':53'; busybox prints results as "Address N:").
egress_probe_ip() { # sandbox -> ip
	local out
	if ! out="$(egress_execd_run "$1" \
		'{"command":"timeout 6 sh -c '\''nslookup example.com 2>&1 || /usr/local/lib/sandbox-busybox/busybox nslookup example.com 2>&1'\''"}' 12)"; then
		return 1
	fi
	awk '$1 == "Address:" || $1 == "Address" { if ($NF ~ /^[0-9.]+$/) { print $NF; exit } }' <<<"$out"
}

# egress_ip_reachable asserts IP-direct (DNS-free) TCP from the guest is
# accepted: only the subj_ chain governs (dyn/allow sets accept, final drop
# otherwise). A deny drops the SYN silently, so nc -w bounds the probe.
egress_ip_reachable() { # sandbox ip
	egress_execd_run "$1" "{\"command\":\"nc -w 6 $2 80 </dev/null >/dev/null 2>&1\"}" 20 >/dev/null
}

# egress_dyn_v4_has asserts the DNS-resolved IP landed in the subject's
# dynamic nft set (dyn_v4), which is what makes the follow-up TCP accepted.
egress_dyn_v4_has() { # sandbox ip
	local pod uid set
	pod="$(egress_sandbox_pod "$1")" || return 1
	uid="$(kubectl -n "$NS" get sandbox "$1" -o jsonpath='{.metadata.uid}' 2>/dev/null)"
	[[ -n "$uid" ]] || return 1
	set="subj_s_${uid//-/_}_dyn_v4"
	kubectl -n "$NS" exec "pod/$pod" -c egress -- nft list set inet opensandbox-fast-sandbox "$set" 2>/dev/null | grep -q "$2"
}

# EGRESS_IP is a well-known, reliably reachable public address used for
# IP-direct probing; deny-first drops it via the subj_ chain regardless
# of DNS.
EGRESS_IP="1.1.1.1"

egress_binding_state() { # sandbox
	kubectl -n "$NS" get sandbox "$1" -o jsonpath="{.status.actionBindings[?(@.handler=='egress')].state}" 2>/dev/null
}

egress_binding_ready() { # sandbox
	[[ "$(egress_binding_state "$1")" == "Ready" ]]
}

# egress_nft_subjects_clean asserts the per-subject chains are really gone
# from the host data plane on every pool pod. The egress image implements
# enforcement with nft (table opensandbox-fast-sandbox, per-subject chain
# subj_<id>), so the CLI must be present; a missing CLI fails the stage
# instead of skipping the assertion.
egress_nft_subjects_clean() {
	local pod rules any
	any=""
	for pod in $(egress_pool_pods_live); do
		rules="$(kubectl -n "$NS" exec "pod/$pod" -c egress -- nft list ruleset 2>/dev/null)"
		[[ -n "$rules" ]] || { fail "nft CLI unavailable in the egress container; cannot verify rule unload"; return 1; }
		any+="$rules"
	done
	! grep -q 'subj_' <<< "$any"
}

# Create the egress sandbox after removing any leftover of the same name.
# A stale Sandbox keeps its placement pointing at a replaced Fastlet pod
# (assignedPodLost), so the controller never reconciles its bindings —
# policy updates via fastctl update would silently not reach the Fastlet.
# Deletion uses kubectl directly: fastctl delete goes through fastpath,
# which consults the (possibly dead) assigned Fastlet and can wedge.
egress_run_sandbox() { # sandbox policy-json
	local name="$1" attempt=0
	if kubectl -n "$NS" get sandbox "$name" >/dev/null 2>&1; then
		fastctl delete "$name" >/dev/null 2>&1 \
			|| kubectl -n "$NS" delete sandbox "$name" --ignore-not-found >/dev/null 2>&1 \
			|| true
		while kubectl -n "$NS" get sandbox "$name" >/dev/null 2>&1; do
			attempt=$((attempt + 1))
			if [[ "$attempt" -ge 30 ]]; then
				# Last resort: drop the cleanup finalizer so a dead
				# assigned Fastlet cannot wedge the delete.
				kubectl -n "$NS" patch sandbox "$name" --type=merge \
					-p '{"metadata":{"finalizers":[]}}' >/dev/null 2>&1 || true
			fi
			if [[ "$attempt" -ge 60 ]]; then
				fail "leftover $name could not be removed"
			fi
			sleep 1
		done
	fi
	# The pool was just (re)created: the controller may not have the new
	# fastlet's capacity/heartbeat yet ("no eligible Fastlet"), so retry —
	# mirrors fastctl_run_sandbox. Output is kept for diagnosis.
	attempt=0
	for attempt in $(seq 1 30); do
		if out="$(fastctl run "$name" --image "$SBX_IMAGE" --pool "$EGRESS_POOL" --action "egress=$2" 2>&1)"; then
			[[ -n "$out" ]] && printf '%s\n' "$out"
			return 0
		fi
		if sandbox_exists "$name"; then
			# A create that succeeded but errored on the wire: already exists.
			printf '%s\n' "$out"
			return 0
		fi
		printf '%s\n' "$out" >&2
		log "egress_run_sandbox $name: attempt $attempt failed (pool recreated?); retrying"
		sleep 2
	done
	fail "fastctl run $name failed after 30 attempts"
}

# egress_restart_worker kills the egress worker process so the Fastlet
# detects the instance change and replays SET_BINDING. Killing the egress
# main process takes the container (and the exec session) down with it, so
# the kubectl exec exit code is not meaningful — the replay assertions
# follow separately.
egress_restart_worker() { # pod
	kubectl -n "$NS" exec "pod/$1" -c egress -- \
		sh -c 'for p in /proc/[0-9]*; do [ "$(cat $p/comm 2>/dev/null)" = "egress" ] && kill ${p#/proc/}; done' \
		>/dev/null 2>&1 || true
}

verify_egress() {
	local sbx_a="$EGRESS_SBX" sbx_b="$EGRESS_SBX-2" sbx_pod probe_ip binding_n

	port_forward_up
	resolve_daemon_up

	run_stage "egress 0: egress image available + loaded into Kind" egress_image_ready

	# A fresh single-fastlet pool guarantees BOTH sandboxes land on the SAME
	# egress instance — the core scenario under test is multiple subjects
	# with different policies on one egress control plane.
	run_stage "egress 1: reset egress pool (single fastlet) + egress container ready" \
		kubectl -n "$NS" delete sandboxpool "$EGRESS_POOL" --ignore-not-found
	# The pool delete is asynchronous for its fastlet pods: wait until they
	# are fully gone before applying the replacement, otherwise the old pod
	# (still Terminating, still matching the label selector) satisfies the
	# readiness waits below and stage 2 execs into the new ContainerCreating
	# pod. verify-snapshot leaves this pool behind, so verify-all hits it.
	wait_for "egress pool fastlets drained before replacement" 180 egress_fastlets_gone
	local egress_spec="$WORK/pool-firecracker-egress.yaml"
	render_firecracker_pool_spec "$REPO_ROOT/config/samples/pool-firecracker-egress.yaml" "$egress_spec"
	kubectl -n "$NS" apply -f "$egress_spec"
	wait_for "exactly one egress fastlet pod" 180 egress_single_pod
	wait_for "egress container ready in the fastlet pod" 180 egress_container_ready
	wait_for "egress pool warm image cached (fastlet can accept sandboxes)" \
		300 egress_warm_ready
	pass "egress (host-process) container running in a single fastlet pod; pool warm"

	# The initial forward sweep ran before this pool existed; the execd
	# probes deliver through the fastlet-proxy PORT route, so sweep again
	# now that the egress fastlet pod is up and warm.
	log "egress: re-sweeping port-forwards to cover the egress pool fastlet"
	port_forward_up

	trap 'port_forward_down; resolve_daemon_down' EXIT
	run_stage "egress 2: actions/status protocol cross-verification" egress_status_ready
	pass "GET /_fastlet/v1/actions/status: apiVersion + ready + instanceId (protocol agreement)"

	# The policy-switch stages below must speak the contract of the LIVE
	# egress image: relay-native (policyTransfer=true) mutates subject-
	# locally through PUT /policy/{uid} (the CR seed is not maintained);
	# legacy builds apply SET_BINDING input in place. policyctl (the relay
	# helper) is built unconditionally — a ~1s no-op rebuild on the warm Go
	# cache.
	run_stage "egress 3: policyctl relay helper" policy_helpers_up
	if egress_relay_capable; then
		log "egress is relay-native (policyTransfer=true): policy switches go through PUT /policy/{uid} (subject-local; no SET_BINDING follows)"
	fi

	run_stage "egress 3: create A (deny) and B (allow) on the same fastlet" \
		egress_run_sandbox "$sbx_a" "$EGRESS_DENY_POLICY"
	wait_for "egress binding Ready on A" 120 egress_binding_ready "$sbx_a"
	wait_for "egress log: SET_BINDING applied" 15 egress_log_has "SET_BINDING applied"
	run_stage "egress 3: create B" \
		egress_run_sandbox "$sbx_b" "$EGRESS_ALLOW_POLICY"
	wait_for "egress binding Ready on B" 120 egress_binding_ready "$sbx_b"
	sbx_pod="$(egress_sandbox_pod "$sbx_a")"
	[[ -n "$sbx_pod" && "$sbx_pod" == "$(egress_sandbox_pod "$sbx_b")" ]] || {
		fail "A and B landed on different fastlet pods ($sbx_pod vs $(egress_sandbox_pod "$sbx_b")) — single-pool assumption broken"
	}
	pass "A and B co-located on fastlet $sbx_pod (one egress instance)"

	# READINESS GATE: the egress DNS plane must demonstrably serve before any
	# policy assertion is meaningful (the plane intermittently does not
	# answer DNS for a stretch right after pool/subject activation). Wait
	# until B(allow) genuinely resolves from the subject netns with a long
	# deadline; everything below (A deny included) runs only after this gate.
	wait_for "egress DNS plane serving (netns liveness): B resolves" \
		300 egress_plane_ready "$sbx_b"
	pass "egress readiness gate: DNS plane serving (netns liveness)"

	# Control (AFTER the plane gate: pod->guest connections are reset while
	# the plane is still settling, so in-guest checks must not run before
	# it): is execd itself reachable in the guest while an egress policy is
	# ACTIVE? /ping + /command echo from the pod directly into the guest
	# discriminate "egress blocks the execd control path" from "egress
	# replies to guest-originated traffic are lost" (issue #1704).
	run_stage "egress 3c: execd control path intact under egress policy (ping + echo)" \
		egress_execd_control "$sbx_b"
	pass "execd reachable in the guest under an active egress policy"

	# Default state: two subjects, different policies, on the same egress.
	run_stage "egress 4: A deny (DNS + IP blocked)" test_egress_denied "$sbx_a"
	run_stage "egress 4: A IP-direct blocked" test_egress_ip_denied "$sbx_a" "$EGRESS_IP"
	pass "subject A: example.com blocked and $EGRESS_IP dropped (deny)"
	wait_for "egress 4: B allow (DNS resolves)" 60 egress_guest_reachable "$sbx_b"
	pass "subject B: example.com allowed (DNS) on the same egress"
	probe_ip="$(egress_probe_ip "$sbx_b")"
	[[ -n "$probe_ip" ]] || fail "could not resolve example.com for B"
	wait_for "resolved IP $probe_ip in B's dyn_v4 set" 15 egress_dyn_v4_has "$sbx_b" "$probe_ip"
	pass "B: DNS-resolved IP $probe_ip entered dyn_v4"
	wait_for "B: IP-direct $EGRESS_IP accepted" 30 egress_ip_reachable "$sbx_b" "$EGRESS_IP"
	pass "per-subject isolation on one egress: A denied while B allowed"

	# Switch A deny -> allow; B must stay unaffected. A relay-native egress
	# switches subject-locally (no SET_BINDING follows); a legacy one
	# re-delivers SET_BINDING.
	binding_n="$(egress_set_binding_count)"
	run_stage "egress 5: A -> allow policy" egress_patch_policy "$sbx_a" "$EGRESS_ALLOW_POLICY"
	wait_for "A binding Ready after policy switch" 120 egress_binding_ready "$sbx_a"
	if ! egress_relay_capable; then
		wait_for "A: SET_BINDING re-applied" 30 egress_count_gt "$binding_n"
	fi
	wait_for "A: egress allowed after switch" 90 egress_guest_reachable "$sbx_a"
	wait_for "A: IP-direct $EGRESS_IP accepted after switch" 90 egress_ip_reachable "$sbx_a" "$EGRESS_IP"
	wait_for "B: still allowed while A switched" 90 egress_guest_reachable "$sbx_b"
	pass "A allow applied; B unaffected on the same egress"

	# Switch B allow -> deny; A must stay unaffected.
	binding_n="$(egress_set_binding_count)"
	run_stage "egress 6: B -> deny policy" egress_patch_policy "$sbx_b" "$EGRESS_DENY_POLICY"
	wait_for "B binding Ready after deny switch" 120 egress_binding_ready "$sbx_b"
	if ! egress_relay_capable; then
		wait_for "B: SET_BINDING re-applied" 30 egress_count_gt "$binding_n"
	fi
	run_stage "egress 6: B blocked after switch" test_egress_denied "$sbx_b"
	run_stage "egress 6: B IP-direct blocked after switch" test_egress_ip_denied "$sbx_b" "$EGRESS_IP"
	wait_for "A: still allowed while B switched to deny" 90 egress_guest_reachable "$sbx_a"
	pass "B deny applied; A unaffected (per-subject policy isolation)"

	# Restart the egress worker: the Fastlet replays BOTH subjects; each
	# keeps its own policy.
	binding_n="$(egress_set_binding_count)"
	run_stage "egress 7: egress worker restart -> Fastlet replays A and B" \
		egress_restart_worker "$sbx_pod"
	wait_for "egress log: SET_BINDING replayed after restart" 30 egress_count_gt "$binding_n"
	pass "Handler restart replay observed (new instanceId; A and B re-bound)"
	wait_for "A: still allowed after replay" 90 egress_guest_reachable "$sbx_a"
	run_stage "egress 7: B still denied after replay" test_egress_denied "$sbx_b"
	pass "per-subject policies survive the egress restart"

	# Delete A: its subject rules unload; B's must stay until B is deleted.
	run_stage "egress 8: delete A; A rules unload while B's remain" \
		fastctl delete "$sbx_a"
	wait_for "A gone" 60 egress_sandbox_gone "$sbx_a"
	wait_for "egress log: REMOVE_BINDING complete" 15 egress_log_has "REMOVE_BINDING complete"
	wait_for "A subject chain unloaded" 30 egress_subject_absent "$sbx_a" "$sbx_pod"
	wait_for "B subject chain still present" 15 egress_subject_present "$sbx_b" "$sbx_pod"
	pass "deleting A unloaded A's subj_ chain only (B untouched)"

	run_stage "egress 9: delete B; all subject rules unloaded" \
		fastctl delete "$sbx_b"
	wait_for "B gone" 60 egress_sandbox_gone "$sbx_b"
	wait_for "no subject chains left in nft" 60 egress_nft_subjects_clean
	pass "deleting B unloaded the remaining per-subject nft rules"

	run_stage "egress 10: cleanup — egress pool removed" \
		kubectl -n "$NS" delete sandboxpool "$EGRESS_POOL" --ignore-not-found

	trap - EXIT
	port_forward_down
	resolve_daemon_down
	stage_summary
	highlight "== verify-egress complete: multi-subject policies on one egress green =="
}
# --- verify-egress helpers ---------------------------------------------------

egress_sandboxes_gone() { # a b
	! sandbox_exists "$1" && ! sandbox_exists "$2"
}

egress_sandbox_gone() { # sandbox
	! sandbox_exists "$1"
}

egress_single_pod() {
	[[ "$(egress_pool_pods_live | grep -c . || true)" -eq 1 ]]
}

# egress_subject_present / egress_subject_absent assert whether the sandbox's
# per-subject nft chain exists on the (single) egress fastlet pod. Used for
# the per-sandbox rule-unload checks during staged deletion.
egress_subject_present() { # sandbox pod
	local uid
	uid="$(kubectl -n "$NS" get sandbox "$1" -o jsonpath='{.metadata.uid}' 2>/dev/null)"
	[[ -n "$uid" ]] || return 1
	kubectl -n "$NS" exec "pod/$2" -c egress -- \
		nft list chain inet opensandbox-fast-sandbox "subj_s_${uid//-/_}" 2>/dev/null | grep -q "chain subj_s_"
}

egress_subject_absent() { # sandbox pod
	local uid
	uid="$(kubectl -n "$NS" get sandbox "$1" -o jsonpath='{.metadata.uid}' 2>/dev/null)"
	[[ -n "$uid" ]] || return 0
	! kubectl -n "$NS" exec "pod/$2" -c egress -- \
		nft list chain inet opensandbox-fast-sandbox "subj_s_${uid//-/_}" 2>/dev/null | grep -q "chain subj_s_"
}

egress_count_gt() { # count
	[[ "$(egress_set_binding_count)" -gt "$1" ]]
}

# test_egress_denied fails the stage if the guest unexpectedly reaches the
# probe URL (policy leak), passes when egress is really blocked.
test_egress_denied() { # sandbox
	if egress_guest_reachable "$1"; then
		fail "guest egress to $EGRESS_PROBE_URL was NOT blocked (policy leak)"
	fi
	pass "guest egress to $EGRESS_PROBE_URL blocked"
}

# test_egress_ip_denied asserts the per-subject nft chain drops IP-direct
# traffic under a deny policy.
test_egress_ip_denied() { # sandbox ip
	if egress_ip_reachable "$1" "$2"; then
		fail "IP-direct egress to $2 was NOT blocked (nft rule leak)"
	fi
	pass "IP-direct egress to $2 blocked"
}


# --- verify-policy: relayed-policy lifecycle across pause/resume ----------------
#
# Drives the egress policy contract end to end (issue fast-sandbox#129):
#
#   create with a bootstrap (deny) binding -> handler-relay
#   PUT /policy/{uid} (allow; the FULL fastpath InvokeHandlerAction chain:
#   ownership validation -> assignment resolution -> Fastlet -> egress on
#   Pod loopback) -> GET /policy/{uid} revision -> fastctl pause (the
#   checkpoint carries POLICY_EXPORT: the egress copies its persisted
#   policy record into the bundle as an OPAQUE policy.json — the manifest
#   only references it) ->
#   fastctl resume (POLICY_IMPORT lands the re-stamped record before
#   data-plane-ready; the RELAYED allow policy — not the CRD bootstrap —
#   is enforced in-guest) -> egress worker restart (the subject recovers
#   from the persisted file; the SET_BINDING replay only re-registers) ->
#   CR convergence (fastctl update: make the relayed policy the durable
#   desired state) -> template snapshot + clone with the OPPOSITE create
#   binding (deny) as the channel discriminator: with the
#   templateStateExport capability the bundle's landed record (allow,
#   source revision preserved) beats the deny seed; without it the
#   create-time deny seed is what the clone enforces.
#
# Requires opensandbox/egress:latest in local docker (like verify-snapshot /
# verify-pause). Reuses the pause flow's image roll + egress pool staging;
# POLICY_SKIP_IMAGE_REBUILD (falls back to PAUSE_SKIP_IMAGE_REBUILD) skips
# the roll.
POLICY_SANDBOX="${POLICY_SANDBOX:-sandbox-policy-e2e}"
POLICY_CLONE="${POLICY_CLONE:-sandbox-policy-clone}"
POLICY_SNAPSHOT_NAME="${POLICY_SNAPSHOT_NAME:-e2e-policy-snapshot}"
POLICY_TEMPLATE="${POLICY_TEMPLATE:-e2e-policy-snapshot}"
POLICY_TIMEOUT_S="${POLICY_TIMEOUT_S:-900}"
# Falls back to PAUSE_SKIP_IMAGE_REBUILD so the documented
# "PAUSE_SKIP_IMAGE_REBUILD=1 skips the image roll" keeps holding here.
POLICY_SKIP_IMAGE_REBUILD="${POLICY_SKIP_IMAGE_REBUILD:-${PAUSE_SKIP_IMAGE_REBUILD:-0}}"
POLICYCTL_BIN="$WORK/bin/policyctl"
POLICY_DENY_DOMAIN="example.org"
POLICY_DENY_IP="8.8.8.8"
POLICY_E2E_DIR=""
POLICY_CHECKPOINT_ID=""
POLICY_CHECKPOINT_REF=""
POLICY_RECORD=""
POLICY_RECORD_INCARNATION=""
POLICY_RECORD_REVISION=""

# write_policyctl_source emits the generated handler-relay helper (the
# snapshotctl generation pattern: one per-run source under $GEN_DIR).
write_policyctl_source() {
	mkdir -p "$GEN_DIR" "$WORK/bin"
	cat > "$GEN_DIR/policyctl.go" <<'POLICYCTL_EOF'
// Command policyctl drives the FastPath handler relay (InvokeHandlerAction)
// for the E2E script: the full control-plane chain that lands one opaque
// payload on a Pool-declared Action Handler through the assigned Fastlet.
//
//	invoke <endpoint> <ns> <sandbox> <handler> <method> <path> [body-file]
package main

import (
	"context"
	"fmt"
	"os"

	fastpathv2 "fast-sandbox/api/proto/v2"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func dial(endpoint string) fastpathv2.FastPathServiceClient {
	conn, err := grpc.Dial(endpoint, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	return fastpathv2.NewFastPathServiceClient(conn)
}

func main() {
	if len(os.Args) < 8 || len(os.Args) > 9 || os.Args[1] != "invoke" {
		fmt.Fprintln(os.Stderr, "usage: policyctl invoke <endpoint> <ns> <sandbox> <handler> <method> <path> [body-file]")
		os.Exit(1)
	}
	var payload []byte
	if len(os.Args) == 9 {
		data, err := os.ReadFile(os.Args[8])
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		payload = data
	}
	client := dial(os.Args[2])
	response, err := client.InvokeHandlerAction(context.Background(), &fastpathv2.InvokeHandlerActionRequest{
		Sandbox: &fastpathv2.SandboxReference{
			NamespacedName: &fastpathv2.NamespacedName{Namespace: os.Args[3], Name: os.Args[4]},
		},
		Handler: os.Args[5],
		Method:  os.Args[6],
		Path:    os.Args[7],
		Payload: payload,
	})
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	result := response.GetResult()
	fmt.Printf("status=%d\n", result.GetStatus())
	if len(result.GetBody()) > 0 {
		fmt.Println(string(result.GetBody()))
	}
}
POLICYCTL_EOF
}

policy_helpers_up() {
	write_policyctl_source
	log "building policyctl (handler relay helper)"
	(cd "$REPO_ROOT" && GOTOOLCHAIN=local go build -o "$POLICYCTL_BIN" .integration-env-gen/policyctl.go)
	pass "policyctl built"
}

sandbox_uid() { # sandbox -> cr uid
	kubectl -n "$NS" get sandbox "$1" -o jsonpath='{.metadata.uid}' 2>/dev/null
}

policy_path() { # sandbox -> /policy/{uid}
	printf '/policy/%s' "$(sandbox_uid "$1")"
}

# policy_relay relays one request to the egress policy surface through the
# full InvokeHandlerAction chain. Prints the raw policyctl output on stdout
# (first line "status=<http code>", then the handler body); rc 0 iff the RPC
# itself succeeded — any handler HTTP status is a result, so callers parse
# the status line from the captured output (a command substitution runs the
# callee in a subshell: assignments inside it never reach the caller).
policy_relay() { # sandbox method path [body-json]
	local sbx="$1" method="$2" path="$3" body="${4:-}" out body_file=""
	local args=(invoke "$FASTPATH_LOCAL" "$NS" "$sbx" egress "$method" "$path")
	if [[ -n "$body" ]]; then
		body_file="$WORK/policy-relay-body.json"
		printf '%s' "$body" > "$body_file"
		args+=("$body_file")
	fi
	log "policy relay: $method $path (sandbox $sbx)"
	if ! out="$("$POLICYCTL_BIN" "${args[@]}" 2>&1)"; then
		printf '%s\n' "$out" >&2
		return 1
	fi
	printf '%s\n' "$out"
}

policy_relay_status() { # raw-output -> HTTP status of the handler answer
	sed -n 's/^status=//p' <<<"$1" | tail -1
}

policy_relay_body() { # raw-output -> handler body (everything below the status line)
	tail -n +2 <<<"$1"
}

# egress_domain_denied asserts a NON-allowed domain is NXDOMAIN-denied by
# the egress DNS proxy (the allow policy only admits its own entries).
egress_domain_denied() { # sandbox domain
	local out
	if ! out="$(egress_execd_run "$1" \
		"{\"command\":\"timeout 6 sh -c 'nslookup $2 2>&1 || /usr/local/lib/sandbox-busybox/busybox nslookup $2 2>&1'\"}" 12)"; then
		return 1
	fi
	grep -q "can't find" <<<"$out"
}

# policy_matrix asserts the RELAYED policy is in effect EXACTLY: the
# allowed domain resolves and the allowed IP accepts, while a non-allowed
# domain and a non-allowed IP are still denied. Allow-only checks would
# also pass for a policy that broke egress entirely — the deny side is
# what proves the record CONTENT survived the channel being tested.
policy_matrix() { # sandbox label
	local sbx="$1" label="$2"
	wait_for "$label: allowed domain resolves" 90 egress_guest_reachable "$sbx"
	wait_for "$label: allowed IP $EGRESS_IP accepted" 90 egress_ip_reachable "$sbx" "$EGRESS_IP"
	wait_for "$label: non-allowed domain $POLICY_DENY_DOMAIN denied" 60 egress_domain_denied "$sbx" "$POLICY_DENY_DOMAIN"
	if egress_ip_reachable "$sbx" "$POLICY_DENY_IP"; then
		fail "$label: non-allowed IP $POLICY_DENY_IP was NOT blocked (policy leak)"
	fi
	pass "$label: allowed domain+IP pass, non-allowed domain+IP denied (exact record in effect)"
}

policy_source_up() {
	wait_for "egress pool placement converged (idle fastlets >= 1)" 180 pool_idle_fastlets "$EGRESS_POOL"
	snapshot_cleanup_sandbox "$POLICY_SANDBOX"
	snapshot_cleanup_sandbox "$POLICY_CLONE"
	snapshot_policy_run "$POLICY_SANDBOX" "$SBX_IMAGE" "$EGRESS_DENY_POLICY"
	wait_for "policy source sandbox Ready" 600 sandbox_ready "$POLICY_SANDBOX"
	wait_for "source egress binding Ready" 120 egress_binding_ready "$POLICY_SANDBOX"
	wait_for "source execd control intact under deny" 120 egress_execd_control "$POLICY_SANDBOX"
	test_egress_denied "$POLICY_SANDBOX"
	pass "bootstrap deny policy in effect (CR binding seeded the subject)"
}

policy_relay_update() {
	local raw status body revision spec_input
	# Mutate the live subject through the relay: PUT /policy/{uid} with the
	# allow policy. The relay body is the wrapped relay document
	# (policyRelayDocument: {policy: <binding-input shape>}, decoded with
	# DisallowUnknownFields). The CR binding stays the bootstrap deny — from
	# here on the CRD record is deliberately stale.
	raw="$(policy_relay "$POLICY_SANDBOX" PUT "$(policy_path "$POLICY_SANDBOX")" \
		"$(jq -nc --argjson p "$EGRESS_ALLOW_POLICY" '{policy: $p}')")" \
		|| fail "handler relay PUT failed"
	status="$(policy_relay_status "$raw")"
	[[ "$status" == 2* ]] || fail "handler relay PUT answered HTTP ${status:-<none>}: $(policy_relay_body "$raw")"
	pass "PUT /policy/{uid} -> HTTP $status (relayed policy accepted)"

	# The relayed record carries a revision the GET surface exposes.
	raw="$(policy_relay "$POLICY_SANDBOX" GET "$(policy_path "$POLICY_SANDBOX")")" \
		|| fail "handler relay GET failed"
	status="$(policy_relay_status "$raw")"
	[[ "$status" == 2* ]] || fail "handler relay GET answered HTTP ${status:-<none>}"
	body="$(policy_relay_body "$raw")"
	revision="$(jq -r '.revision // empty' <<<"$body" 2>/dev/null)"
	[[ -n "$revision" && "$revision" != "null" ]] || fail "GET /policy/{uid} returned no revision (body: ${body:0:200})"
	pass "GET /policy/{uid} -> revision $revision"

	# The relay mutates the LIVE subject in place (no Hook replay): the allow
	# policy takes effect in-guest while the CR still holds the deny binding.
	spec_input="$(kubectl -n "$NS" get sandbox "$POLICY_SANDBOX" -o jsonpath='{.spec.actionBindings[?(@.handler=="egress")].input}')"
	[[ "$spec_input" == "$EGRESS_DENY_POLICY" ]] || fail "CR binding changed unexpectedly: $spec_input"
	policy_matrix "$POLICY_SANDBOX" "relay applied"
	pass "relay mutation enforced live, exact policy (CR binding still the bootstrap deny)"
}

policy_pause() {
	local t0 deadline_ns state out recorded
	t0="$(now_ms)"
	deadline_ns=$(( t0 + POLICY_TIMEOUT_S * 1000000000 ))
	out="$(fastctl pause "$POLICY_SANDBOX" 2>&1)" || fail "PauseSandbox failed: $out"
	log "PauseSandbox: $out"
	# POLICY_EXPORT runs inside the pause flow, strictly before the runtime
	# release: the egress copies the RELAYED policy file into the bundle.
	wait_for "egress log: policy exported" 120 egress_log_has "policy exported"
	until [[ "$(kubectl_get "sandbox/$POLICY_SANDBOX" '{.status.runtime.state}' 2>/dev/null || true)" == "Paused" ]]; do
		state="$(kubectl_get "sandbox/$POLICY_SANDBOX" '{.status.runtime.state}' 2>/dev/null || true)"
		case "$state" in Failed | Stopped) fail "pause terminated as $state" ;; esac
		[[ "$(now_ms)" -gt "$deadline_ns" ]] && fail "pause did not reach Paused within ${POLICY_TIMEOUT_S}s (state=$state)"
		sleep 2
	done
	POLICY_CHECKPOINT_ID="$(kubectl_get "sandbox/$POLICY_SANDBOX" '{.status.runtime.checkpoint.checkpointID}')"
	POLICY_CHECKPOINT_REF="$(kubectl_get "sandbox/$POLICY_SANDBOX" '{.status.runtime.checkpoint.manifestRef}')"
	[[ -n "$POLICY_CHECKPOINT_ID" && -n "$POLICY_CHECKPOINT_REF" ]] || fail "checkpoint facts missing after pause"
	# The bundle carries the persisted policy record as an OPAQUE member
	# (the manifest only references it; the driver never parses the record).
	mc cat "chain/${POLICY_CHECKPOINT_REF#s3://}" 2>/dev/null | jq -e '.files["policy.json"]' >/dev/null \
		|| fail "checkpoint manifest does not list policy.json (POLICY_EXPORT missing)"

	# Cat the opaque record out of the bundle (store copy; byte-identical to
	# the egress-local file and the node-local cache copy): the egress-sealed
	# {v, incarnation, attachmentId, revision, policy} document. The driver
	# verified sha256+size only — this is the first human read.
	local bundle_dir
	bundle_dir="$(dirname "${POLICY_CHECKPOINT_REF#s3://$MINIO_BUCKET/}")"
	POLICY_RECORD="$(mc cat "chain/$MINIO_BUCKET/$bundle_dir/policy.json" 2>/dev/null)"
	[[ -n "$POLICY_RECORD" ]] || fail "cannot read the bundle policy.json from the store: $bundle_dir/policy.json"
	POLICY_RECORD_INCARNATION="$(jq -r '.incarnation // empty' <<<"$POLICY_RECORD")"
	POLICY_RECORD_REVISION="$(jq -r '.revision // empty' <<<"$POLICY_RECORD")"
	highlight "  policy.json (opaque sealed record from the checkpoint bundle — v/incarnation/attachmentId/revision/policy):"
	jq . <<<"$POLICY_RECORD" | tee -a "$WORK/run.log" >&2
	printf '%s' "$POLICY_RECORD" > "$POLICY_E2E_DIR/policy-record.json" 2>/dev/null || true
	pass "pause exported the policy record (opaque bundle policy.json; the manifest only references it)"
}

policy_resume() {
	local t0 deadline_ns out state
	t0="$(now_ms)"
	deadline_ns=$(( t0 + POLICY_TIMEOUT_S * 1000000000 ))
	out="$(fastctl resume "$POLICY_SANDBOX" --checkpoint-id "$POLICY_CHECKPOINT_ID" 2>&1)" \
		|| fail "ResumeSandbox failed: $out"
	log "ResumeSandbox: $out"
	# POLICY_IMPORT lands the re-stamped bundle before the data plane becomes
	# ready; the egress reloads the record from the imported file.
	wait_for "egress log: reloaded from file" 120 egress_log_has "reloaded from file"
	until sandbox_ready "$POLICY_SANDBOX"; do
		state="$(kubectl_get "sandbox/$POLICY_SANDBOX" '{.status.runtime.state}' 2>/dev/null || true)"
		case "$state" in Failed | Stopped) fail "resume terminated as $state" ;; esac
		[[ "$(now_ms)" -gt "$deadline_ns" ]] && fail "resume did not reach Ready within ${POLICY_TIMEOUT_S}s (state=$state)"
		sleep 2
	done
	wait_for "resumed execd control intact" 120 egress_execd_control "$POLICY_SANDBOX"

	# Cat the egress-local record: POLICY_IMPORT re-stamped the incarnation
	# to the restored runtime's fence and preserved the relayed revision —
	# the on-node proof that the opaque record landed and was re-owned.
	local pod record_after after_incarnation after_revision
	pod="$(egress_sandbox_pod "$POLICY_SANDBOX")"
	record_after="$(kubectl -n "$NS" exec "pod/$pod" -c egress -- \
		cat "/var/lib/opensandbox-egress/policy/$(sandbox_uid "$POLICY_SANDBOX").json" 2>/dev/null)"
	[[ -n "$record_after" ]] || fail "cannot read the egress-local policy record after the resume"
	after_incarnation="$(jq -r '.incarnation // empty' <<<"$record_after")"
	after_revision="$(jq -r '.revision // empty' <<<"$record_after")"
	highlight "  policy record after resume (re-stamped by POLICY_IMPORT):"
	jq . <<<"$record_after" | tee -a "$WORK/run.log" >&2
	[[ -n "$after_incarnation" && "$after_incarnation" != "$POLICY_RECORD_INCARNATION" ]] \
		|| fail "the imported record was not re-stamped (incarnation unchanged: ${after_incarnation:-<none>})"
	[[ "$after_revision" == "$POLICY_RECORD_REVISION" ]] \
		|| fail "the imported record lost the revision (want $POLICY_RECORD_REVISION, got ${after_revision:-<none>})"
	pass "imported record re-stamped: incarnation $POLICY_RECORD_INCARNATION -> $after_incarnation, revision $after_revision preserved"

	# The record is authoritative over the SET_BINDING replay: the guest is
	# allowed even though the CR binding still says deny — and the deny
	# side proves the WHOLE record landed, not just working DNS.
	policy_matrix "$POLICY_SANDBOX" "resume"
	pass "resume enforces the RELAYED policy, exact record (CR binding still deny)"
}

policy_restart() {
	local pod binding_n
	pod="$(egress_sandbox_pod "$POLICY_SANDBOX")"
	[[ -n "$pod" ]] || fail "cannot resolve the policy sandbox's fastlet pod"
	binding_n="$(egress_set_binding_count)"
	egress_restart_worker "$pod"
	wait_for "egress log: SET_BINDING replayed after restart" 30 egress_count_gt "$binding_n"
	# The replay re-seeds the bootstrap binding, but the policy-dir volume
	# keeps the relayed record: the file is the truth on top of the replay.
	wait_for "relayed policy survived the egress restart" 120 egress_guest_reachable "$POLICY_SANDBOX"
	pass "relayed policy survived the egress restart + SET_BINDING replay"
}

policy_snapshot_succeeded() {
	[[ "$(kubectl_get "sandboxsnapshot/$POLICY_SNAPSHOT_NAME" '{.status.phase}' 2>/dev/null || true)" == "Succeeded" ]]
}

policy_snapshot_gone() {
	! kubectl -n "$NS" get sandboxsnapshot "$POLICY_SNAPSHOT_NAME" >/dev/null 2>&1
}

policy_clone() {
	local out manifest_dir clone_input
	# Converge the CR desired state to the relayed policy BEFORE the
	# snapshot: the CRD seed is what a clone's create request replays, so
	# "the previous policy" must be the CRD's. This is the documented
	# make-it-durable step — relay mutations are subject-local until
	# converged. It works on EVERY egress generation.
	fastctl update "$POLICY_SANDBOX" --action "egress=$EGRESS_ALLOW_POLICY" >/dev/null 2>&1 \
		|| fail "CR convergence (fastctl update) failed before the snapshot"
	wait_for "source CR converged to the relayed policy" 120 egress_binding_ready "$POLICY_SANDBOX"

	# Template snapshot of the running source: NO policy export on egresses
	# without the template-carry capability (an export seals the subject);
	# WITH the capability the bundle also carries the opaque record.
	kubectl -n "$NS" delete sandboxsnapshot "$POLICY_SNAPSHOT_NAME" --ignore-not-found >/dev/null 2>&1 || true
	wait_for "leftover policy snapshot CR gone" 90 policy_snapshot_gone
	out="$("$SNAPSHOTCTL_BIN" create "$FASTPATH_LOCAL" "$NS" "$POLICY_SANDBOX" "$POLICY_SNAPSHOT_NAME" "$POLICY_TEMPLATE" 2>&1)" \
		|| fail "template snapshot create failed: $out"
	log "CreateSandboxSnapshot: $out"
	wait_for "snapshot CR Succeeded" "$POLICY_TIMEOUT_S" policy_snapshot_succeeded

	manifest_dir="$(kubectl_get "sandboxsnapshot/$POLICY_SNAPSHOT_NAME" '{.status.manifestRef}' | sed 's#^s3://##' | xargs dirname)"

	# Clone-create with the OPPOSITE binding (deny) while the template's
	# record is allow — this is the channel discriminator:
	#   - egress WITH templateStateExport: the bundle's landed record wins
	#     (the clone enforces the template's allow with the source's
	#     revision; the deny seed never decides);
	#   - egress WITHOUT it: the create-time deny seed is all there is.
	snapshot_cleanup_sandbox "$POLICY_CLONE"
	snapshot_policy_run "$POLICY_CLONE" "$POLICY_TEMPLATE" "$EGRESS_DENY_POLICY"
	wait_for "clone sandbox Ready (cold pull of the template set)" 900 sandbox_ready "$POLICY_CLONE"
	wait_for "clone egress binding Ready" 120 egress_binding_ready "$POLICY_CLONE"
	clone_input="$(kubectl -n "$NS" get sandbox "$POLICY_CLONE" -o jsonpath='{.spec.actionBindings[?(@.handler=="egress")].input}')"
	[[ "$clone_input" == "$EGRESS_DENY_POLICY" ]] \
		|| fail "clone spec binding is '${clone_input:-<none>}' (want the create-time deny seed)"
	wait_for "clone execd control intact" 120 egress_execd_control "$POLICY_CLONE"

	# Template-state carry (capability-gated, opensandbox#2312): the bundle
	# carries the opaque sealed record and lands it for the clone's first
	# registration (pre-data-plane-ready) — authoritative over the deny seed.
	if egress_template_state_capable; then
		mc cat "chain/$manifest_dir/policy.json" 2>/dev/null | jq -e '.policy' >/dev/null \
			|| fail "template bundle does not carry the opaque policy.json (complete-capture violation)"
		local pod clone_record clone_revision clone_action
		pod="$(egress_sandbox_pod "$POLICY_CLONE")"
		clone_record="$(kubectl -n "$NS" exec "pod/$pod" -c egress -- \
			cat "/var/lib/opensandbox-egress/policy/$(sandbox_uid "$POLICY_CLONE").json" 2>/dev/null)"
		[[ -n "$clone_record" ]] || fail "the clone has no egress policy record (template state did not land)"
		clone_revision="$(jq -r '.revision // empty' <<<"$clone_record")"
		[[ "$clone_revision" == "$POLICY_RECORD_REVISION" ]] \
			|| fail "the clone's record revision is ${clone_revision:-<none>} (want the template's $POLICY_RECORD_REVISION — the landed record, not the revision-1 deny seed)"
		clone_action="$(jq -r '.policy.egress[]? | select(.target=="example.com") | .action' <<<"$clone_record")"
		[[ "$clone_action" == "allow" ]] \
			|| fail "the clone's record action for example.com is '${clone_action:-<none>}' (want the template's allow — the landed record must beat the deny seed)"
		highlight "  clone policy record (landed from the template, beat the deny create binding):"
		jq . <<<"$clone_record" | tee -a "$WORK/run.log" >&2
		pass "template record beat the deny create binding (revision $clone_revision preserved from the source)"
		policy_matrix "$POLICY_CLONE" "clone"
	else
		log "template state carry SKIPPED: egress lacks templateStateExport (opensandbox#2312)"
		test_egress_denied "$POLICY_CLONE"
		pass "no template state: the clone enforces the create-time deny seed"
	fi
}

policy_cleanup() {
	snapshot_cleanup_sandbox "$POLICY_SANDBOX" || true
	snapshot_cleanup_sandbox "$POLICY_CLONE" || true
	kubectl -n "$NS" delete sandboxsnapshot "$POLICY_SNAPSHOT_NAME" --ignore-not-found >/dev/null 2>&1 || true
}

policy_evidence() {
	{
		echo "=== verify-policy evidence ($(date -u +%FT%TZ)) ==="
		echo "sandbox=$POLICY_SANDBOX clone=$POLICY_CLONE template=$POLICY_TEMPLATE"
		echo "checkpoint_id=$POLICY_CHECKPOINT_ID"
		echo "checkpoint_manifest=$POLICY_CHECKPOINT_REF"
	} > "$POLICY_E2E_DIR/summary.txt"
	kubectl -n "$NS" get sandbox "$POLICY_SANDBOX" -o yaml > "$POLICY_E2E_DIR/sandbox.yaml" 2>&1 || true
	kubectl -n "$NS" get sandbox "$POLICY_CLONE" -o yaml > "$POLICY_E2E_DIR/clone.yaml" 2>&1 || true
	kubectl -n "$NS" get sandboxsnapshot "$POLICY_SNAPSHOT_NAME" -o yaml > "$POLICY_E2E_DIR/snapshot.yaml" 2>&1 || true
	local pod
	for pod in $(egress_pool_pods_live 2>/dev/null); do
		kubectl -n "$NS" logs "pod/$pod" -c egress --tail=1000 > "$POLICY_E2E_DIR/egress-$pod.log" 2>&1 || true
	done
	kubectl -n "$NS" logs deploy/fast-sandbox-controller --tail=400 > "$POLICY_E2E_DIR/controller.log" 2>&1 || true
	log "verify-policy evidence: $POLICY_E2E_DIR"
}

policy_on_error() {
	[[ -n "$POLICY_E2E_DIR" ]] || return 0
	mkdir "$POLICY_E2E_DIR/.on-error" 2>/dev/null || return 0
	policy_evidence || true
	failure_dump "verify-policy" || true
	port_forward_down || true
	resolve_daemon_down || true
	printf '\033[1;31m[policy-e2e] FAILED; evidence: %s\033[0m\n' "$POLICY_E2E_DIR" >&2
}

verify_policy() {
	POLICY_E2E_DIR="$LOGS_DIR/policy-e2e-$(date +%s)"
	mkdir -p "$POLICY_E2E_DIR"

	trap 'policy_on_error' EXIT
	# Stage 1 rolls the policy/pause-capable images (shared with verify-pause)
	# and brings up the egress pool; run it BEFORE the forward/daemon attach.
	PAUSE_SKIP_IMAGE_REBUILD="$POLICY_SKIP_IMAGE_REBUILD" \
		run_stage "policy 1: policy-capable images + egress pool" pause_env_up
	snapshot_helpers_up
	policy_helpers_up
	port_forward_up
	resolve_daemon_up

	run_stage "policy 2: source sandbox Ready (bootstrap deny)" policy_source_up
	run_stage "policy 3: handler relay PUT /policy/{uid} + GET revision" policy_relay_update
	run_stage "policy 4: pause exports the relayed policy" policy_pause
	run_stage "policy 5: resume enforces the relayed policy (not bootstrap)" policy_resume
	run_stage "policy 6: egress restart keeps the relayed policy" policy_restart
	run_stage "policy 7: snapshot + clone inherits the policy" policy_clone

	policy_cleanup
	trap - EXIT
	resolve_daemon_down
	port_forward_down

	policy_evidence
	stage_summary
	highlight "== verify-policy complete: relayed policy survived pause/resume + restart + clone =="
}


# --- verify-snapshot: live Sandbox snapshot E2E ---------------------------------
#
# Drives the full snapshot chain against the environment this script built:
#
#   fastpath CreateSandboxSnapshot (gRPC via the generated snapshotctl helper)
#   -> SandboxSnapshot CR -> controller -> fastlet /snapshots/create ->
#   firecracker driver (pause -> dump -> resume) -> runtime-agent
#   /v1/publish-image -> MinIO artifact set -> restore a NEW sandbox from
#   image=<templateName> -> execd /ping.
#
# Evidence collected into logs/snapshot-e2e-<ts>/ on success AND failure:
# key timings (fastpath RPC, CR phase transitions, VM pauseWindow and agent
# publish from the fastlet driver logs, the business-visible /ping
# unavailability gap from a background probe, restore latencies), component
# logs (controller/fastlet/agent/firecracker), CR manifests, and the
# artifact-set validation report (index + digest + per-object sizes).
#
# Env overrides: SNAPSHOT_TEMPLATE (published index key), SNAPSHOT_NAME (CR
# name), SNAPSHOT_TARGET / SNAPSHOT_RESTORE (sandbox names),
# SNAPSHOT_TIMEOUT_S, SNAPSHOT_PING_INTERVAL_MS,
# SNAPSHOT_SKIP_IMAGE_REBUILD=1 (skip rolling controller/fastlet/agent images
# when the deployed ones already carry the snapshot chain),
# SNAPSHOT_NATIVE_MEMORY_DIFF=1 requires Diff, SNAPSHOT_COLD_RESTORE=1 clears
# the test template cache before using the published snapshot.
SNAPSHOT_TEMPLATE="${SNAPSHOT_TEMPLATE:-e2e-live-snapshot}"
SNAPSHOT_NAME="${SNAPSHOT_NAME:-e2e-live-snapshot}"
SNAPSHOT_TARGET="${SNAPSHOT_TARGET:-sandbox-snap-src}"
SNAPSHOT_RESTORE="${SNAPSHOT_RESTORE:-sandbox-snap-restore}"
SNAPSHOT_TIMEOUT_S="${SNAPSHOT_TIMEOUT_S:-600}"
SNAPSHOT_PING_INTERVAL_MS="${SNAPSHOT_PING_INTERVAL_MS:-500}"
SNAPSHOT_SKIP_IMAGE_REBUILD="${SNAPSHOT_SKIP_IMAGE_REBUILD:-0}"
SNAPSHOT_NATIVE_MEMORY_DIFF="${SNAPSHOT_NATIVE_MEMORY_DIFF:-0}"
SNAPSHOT_COLD_RESTORE="${SNAPSHOT_COLD_RESTORE:-0}"
SNAPSHOTCTL_BIN="$WORK/bin/snapshotctl"
SNAP_E2E_DIR=""
SNAP_TIMINGS=""
SNAP_PHASES_LOG=""
SNAP_PING_LOG=""
SNAP_PING_PID=""

# duration_to_ms converts a Go duration string (259.538772ms, 2m3s, 1.5s)
# to whole milliseconds. The alternation order and the exclusive if/else
# chain matter: "ms" must not fall through to the "s" branch (the earlier
# version double-counted and reported 259798ms for a 259ms window).
duration_to_ms() { # value
	awk -v d="$1" 'BEGIN {
		total = 0
		rest = d
		gsub(/\305\265/, "u", rest)  # µs -> us (klog emits the unicode micro sign)
		while (match(rest, /[0-9.]+(ns|us|ms|m|s)/)) {
			v = substr(rest, RSTART, RLENGTH)
			n = v + 0
			if (v ~ /ns$/) total += n / 1000000
			else if (v ~ /us$/) total += n / 1000
			else if (v ~ /ms$/) total += n
			else if (v ~ /m$/) total += n * 60000
			else if (v ~ /s$/) total += n * 1000
			rest = substr(rest, RSTART + RLENGTH)
		}
		printf "%d", total
	}'
}

# --- snapshotctl: the gRPC helper (same per-run generation pattern as the
# other gen-* helpers; created only by verify-snapshot).
write_snapshotctl_source() {
	mkdir -p "$GEN_DIR" "$WORK/bin"
	cat > "$GEN_DIR/snapshotctl.go" <<'SNAPCTL_EOF'
// Command snapshotctl drives the FastPath snapshot RPCs for the E2E script.
//
//	create <endpoint> <ns> <sandbox> <request-id> <template-name>
//	get    <endpoint> <ns> <request-id>
package main

import (
	"context"
	"fmt"
	"os"
	"time"

	fastpathv2 "fast-sandbox/api/proto/v2"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func dial(endpoint string) fastpathv2.FastPathServiceClient {
	conn, err := grpc.Dial(endpoint, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	return fastpathv2.NewFastPathServiceClient(conn)
}

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: snapshotctl <create|get> ...")
		os.Exit(1)
	}
	switch os.Args[1] {
	case "create":
		if len(os.Args) != 7 {
			fmt.Fprintln(os.Stderr, "usage: create <endpoint> <ns> <sandbox> <request-id> <template-name>")
			os.Exit(1)
		}
		client := dial(os.Args[2])
		started := time.Now()
		response, err := client.CreateSandboxSnapshot(context.Background(), &fastpathv2.CreateSandboxSnapshotRequest{
			RequestId: os.Args[5],
			Sandbox: &fastpathv2.SandboxReference{
				NamespacedName: &fastpathv2.NamespacedName{Namespace: os.Args[3], Name: os.Args[4]},
			},
			TemplateName: os.Args[6],
		})
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		snapshot := response.GetSnapshot()
		fmt.Printf("rpc_ms=%d\tphase=%d\tmessage=%s\n",
			time.Since(started).Milliseconds(), snapshot.GetPhase(), snapshot.GetMessage())
	case "get":
		if len(os.Args) != 5 {
			fmt.Fprintln(os.Stderr, "usage: get <endpoint> <ns> <request-id>")
			os.Exit(1)
		}
		client := dial(os.Args[2])
		response, err := client.GetSandboxSnapshot(context.Background(), &fastpathv2.GetSandboxSnapshotRequest{
			Snapshot: &fastpathv2.NamespacedName{Namespace: os.Args[3], Name: os.Args[4]},
		})
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		snapshot := response.GetSnapshot()
		fmt.Printf("phase=%d\tmessage=%s\tmanifestRef=%s\tartifactDigest=%s\tsizeBytes=%d\tfastletName=%s\n",
			snapshot.GetPhase(), snapshot.GetMessage(), snapshot.GetManifestRef(),
			snapshot.GetArtifactDigest(), snapshot.GetSizeBytes(), snapshot.GetFastletName())
	default:
		fmt.Fprintln(os.Stderr, "unknown subcommand", os.Args[1])
		os.Exit(1)
	}
}
SNAPCTL_EOF
}

snapshot_env_up() {
	# The snapshot chain is new code: rebuild + roll the three carrying
	# images and apply the new CRD so a pre-snapshot environment converges.
	if [[ "$SNAPSHOT_SKIP_IMAGE_REBUILD" != 1 ]]; then
		log "verify-snapshot: rebuilding controller/fastlet/agent images"
		(cd "$REPO_ROOT" && make images COMPONENT=controller >/dev/null)
		(cd "$REPO_ROOT" && make images COMPONENT=fastlet >/dev/null)
		(cd "$REPO_ROOT" && make images COMPONENT=firecracker-runtime >/dev/null)
		for image in "$IMG_CONTROLLER" "$IMG_FASTLET" "$IMG_AGENT"; do
			kind load docker-image "$image" --name "$KIND_CLUSTER" >/dev/null
		done
	else
		log "verify-snapshot: SNAPSHOT_SKIP_IMAGE_REBUILD=1 (assuming deployed images carry the chain)"
	fi
	kubectl apply -k "$REPO_ROOT/config/crd" >/dev/null
	kubectl get crd sandboxsnapshots.sandbox.fast.io >/dev/null 2>&1 \
		|| fail "SandboxSnapshot CRD missing after apply"

	# MINIO_ENDPOINT is derived during `up` and does not survive into this
	# process; resolve it (kind-network IP) when the env did not pin it.
	[[ -n "$MINIO_ENDPOINT" ]] || resolve_minio_endpoint

	# Agent write credential: publish requires it. MinIO root keys are
	# already read-write, so the same pair is reused as the write pair.
	agent_write_credential_up

	# Re-apply the pool so fastletTemplate changes (the snapshot spill
	# volume/env) reach the recreated fastlet pods — stage 1 deletes the
	# pods, but their template comes from the pool CR. Keep up's warmImages
	# handling (default: on-demand, warmImages stripped).
	local pool_spec="$WORK/pool-firecracker-snapshot.yaml"
	if [[ "$WARM_IMAGES" == "1" ]]; then
		cp "$REPO_ROOT/config/samples/pool-firecracker.yaml" "$pool_spec"
	else
		sed '/^  warmImages:/,$d' "$REPO_ROOT/config/samples/pool-firecracker.yaml" > "$pool_spec"
	fi
	kubectl apply -f "$pool_spec" >/dev/null

	snapshot_prune_store
	# Re-apply the control-plane manifests so deployment-level changes
	# (artifact-store env for the manifest policy resolution, RBAC) reach
	# the running controller, not just the container image.
	kubectl apply -k "$REPO_ROOT/config/all-in-one" >/dev/null
	# Restore the local MinIO artifact-store values the kustomize sweep
	# just reset to the repo defaults (components read the mount per use,
	# so no restart is needed for the store itself).
	artifact_store_config
	kubectl -n "$NS" rollout restart deploy/fast-sandbox-controller >/dev/null
	kubectl -n "$NS" rollout restart daemonset/firecracker-runtime >/dev/null
	# Fastlet pods are pool-managed: deleting them lets the pool controller
	# recreate them with the freshly loaded image.
	kubectl -n "$NS" delete pod -l app=sandbox-fastlet --wait=true >/dev/null 2>&1 || true
	wait_for "controller rollout ready" 120 \
		kubectl -n "$NS" rollout status deploy/fast-sandbox-controller --timeout=10s
	wait_for "agent rollout ready (write credential)" 180 \
		kubectl -n "$NS" rollout status daemonset/firecracker-runtime --timeout=10s
	wait_for "fastlet pod ready (recreated)" 180 fastlet_pod_ready
	# Egress plane for the policy checks: image, single-fastlet pool (one
	# deterministic plane; the sample pins poolMin=poolMax=1), warm image
	# cached (creates before the fastlet heartbeat would race into
	# ResourceExhausted). The pool is applied IN PLACE: deleting it would
	# stop every egress container, letting the kubelet image GC evict the
	# image (a minutes-long reload) and dropping the warm cache.
	egress_image_ready
	snapshot_policy_render_pool
	kubectl -n "$NS" apply -f "$WORK/pool-firecracker-egress-snapshot.yaml" >/dev/null
	wait_for "exactly one egress fastlet pod" 180 egress_single_pod
	wait_for "egress container ready" 180 egress_container_ready
	wait_for "egress pool warm image cached" 300 egress_warm_ready
	pass "snapshot-capable images rolled + egress pool ready (policy checks live)"
}

# snapshot_prune_store drops artifact sets previously published by
# verify-snapshot runs: every run publishes a fresh ~3.5GiB set, and the
# MinIO data directory lives on the host root disk — stale sets eventually
# push MinIO into XMinioStorageFull (507). The golden set (and its index)
# is preserved; the current run republishes its own index anyway.
snapshot_prune_store() {
	local golden_ref golden_dir index dir pruned=0 indexes=0
	golden_ref="$(kubectl_get "sandboxtemplate/$SBX_TEMPLATE" '{.status.manifestRef}' 2>/dev/null || true)"
	golden_dir=""
	if [[ "$golden_ref" == s3://* ]]; then
		golden_dir="$(dirname "${golden_ref#s3://$MINIO_BUCKET/}")"
	fi
	while IFS= read -r dir; do
		[[ -z "$dir" ]] && continue
		[[ -n "$golden_dir" && "$dir" == "$golden_dir" ]] && continue
		mc rm --recursive --force "chain/$MINIO_BUCKET/$dir" >/dev/null 2>&1 || true
		pruned=$((pruned + 1))
	done < <(mc ls "chain/$MINIO_BUCKET/publish/" 2>/dev/null | awk '{print $NF}' | sed 's:/$::')
	local golden_index
	golden_index="$(printf '%s' "$SBX_IMAGE" | sha256sum | awk '{print $1}').json"
	while IFS= read -r index; do
		[[ -z "$index" ]] && continue
		[[ "$(basename "$index")" == "$golden_index" ]] && continue
		mc rm --force "chain/$MINIO_BUCKET/$index" >/dev/null 2>&1 || true
		indexes=$((indexes + 1))
	done < <(mc ls "chain/$MINIO_BUCKET/publish/index/" 2>/dev/null | awk '{print $NF}')
	[[ "$pruned" -gt 0 || "$indexes" -gt 0 ]] \
		&& log "verify-snapshot: pruned $pruned old artifact set(s) and $indexes stale index object(s) from MinIO"
	return 0
}

snapshot_helpers_up() {
	write_snapshotctl_source
	log "building snapshotctl (shared snapshot/pause fence helper)"
	(cd "$REPO_ROOT" && GOTOOLCHAIN=local go build -o "$SNAPSHOTCTL_BIN" .integration-env-gen/snapshotctl.go)
	pass "snapshotctl built"
}

snapshot_snapshot_cr_gone() {
	! kubectl -n "$NS" get sandboxsnapshot "$SNAPSHOT_NAME" >/dev/null 2>&1
}

# snapshot_sandbox_cr_exists/gone check the CR directly: a sandbox whose
# assigned fastlet disappeared (pool recreation) fails fastctl get with
# "assignment is not ready", so fastctl-based existence checks would skip
# cleaning exactly the wedged objects that block a re-run.
snapshot_sandbox_cr_exists() { # name
	kubectl -n "$NS" get sandbox "$1" >/dev/null 2>&1
}

snapshot_sandbox_cr_gone() { # name
	! snapshot_sandbox_cr_exists "$1"
}

# snapshot_cleanup_sandbox deletes a sandbox CR even when it is wedged on a
# lost fastlet (fastctl delete only reads the CR, so it works there); the
# cleanup finalizer is force-removed as a last resort.
snapshot_cleanup_sandbox() { # name
	snapshot_sandbox_cr_exists "$1" || return 0
	log "verify-snapshot: removing leftover sandbox $1"
	fastctl delete "$1" >/dev/null 2>&1 || true
	local attempt=0
	until snapshot_sandbox_cr_gone "$1"; do
		attempt=$((attempt + 1))
		if [[ "$attempt" -ge 60 ]]; then
			log "leftover $1 still terminating after 120s; force-removing the cleanup finalizer"
			kubectl -n "$NS" patch sandbox "$1" --type=merge \
				-p '{"metadata":{"finalizers":[]}}' >/dev/null 2>&1 || true
		fi
		[[ "$attempt" -ge 90 ]] && fail "leftover sandbox $1 could not be removed"
		sleep 2
	done
}

# pool_idle_fastlets: >=1 idle fastlet means the heartbeat-fed placement
# view has converged after the stage-1 restarts (the pool status is a
# projection of the controller's in-memory registry hints).
pool_idle_fastlets() { # [pool]
	local pool="${1:-$SBX_POOL}"
	[[ "$(kubectl_get "sandboxpool/$pool" '{.status.idleFastlets}' 2>/dev/null || echo 0)" -ge 1 ]]
}

snapshot_source_up() {
	# Stage 1 restarted the controller and recreated the fastlets: the
	# replacement controller's in-memory placement registry only learns the
	# egress pool through heartbeats. Gate the first create on the pool
	# reporting an idle fastlet instead of burning the retry window blind.
	wait_for "egress pool placement converged (idle fastlets >= 1)" 180 pool_idle_fastlets "$EGRESS_POOL"
	snapshot_cleanup_sandbox "$SNAPSHOT_TARGET"
	snapshot_cleanup_sandbox "$SNAPSHOT_RESTORE"
	snapshot_cleanup_sandbox "$SNAPSHOT_POLICY_CTRL"
	snapshot_cleanup_sandbox "$SNAPSHOT_RESTORE_ALLOW"
	kubectl -n "$NS" delete sandboxsnapshot "$SNAPSHOT_NAME" >/dev/null 2>&1 || true
	wait_for "leftover snapshot CR gone" 90 snapshot_snapshot_cr_gone

	# Control (allow): the egress plane must demonstrably serve before any
	# deny assertion — blocked is the policy, not network breakage.
	snapshot_policy_run "$SNAPSHOT_POLICY_CTRL" "$SBX_IMAGE" "$EGRESS_ALLOW_POLICY"
	wait_for "control sandbox Ready" 300 sandbox_ready "$SNAPSHOT_POLICY_CTRL"
	wait_for "control egress binding Ready" 120 egress_binding_ready "$SNAPSHOT_POLICY_CTRL"
	wait_for "egress plane serving (control resolves example.com)" 300 egress_plane_ready "$SNAPSHOT_POLICY_CTRL"
	wait_for "control reachable in-guest" 120 egress_guest_reachable "$SNAPSHOT_POLICY_CTRL"
	pass "control: allow policy in effect (egress plane serving)"

	# The source Sandbox carries a deny policy and it must be effective
	# BEFORE the snapshot captures it.
	snapshot_policy_run "$SNAPSHOT_TARGET" "$SBX_IMAGE" "$EGRESS_DENY_POLICY"
	wait_for "source sandbox $SNAPSHOT_TARGET Ready" 300 sandbox_ready "$SNAPSHOT_TARGET"
	wait_for "source egress binding Ready" 120 egress_binding_ready "$SNAPSHOT_TARGET"
	wait_for "source execd control intact under deny" 120 egress_execd_control "$SNAPSHOT_TARGET"
	test_egress_denied "$SNAPSHOT_TARGET"
	SNAP_SOURCE_UPTIME_BEFORE="$(snapshot_guest_uptime "$SNAPSHOT_TARGET")" \
		|| fail "cannot read the guest uptime before the snapshot"
	log "source guest uptime before the snapshot: ${SNAP_SOURCE_UPTIME_BEFORE}s"
	pass "source sandbox $SNAPSHOT_TARGET Ready with an effective deny policy"
}

# snapshot_ping_warm resolves the source route once and makes sure the
# assigned fastlet has a local port-forward; it prints the "ip port" pair the
# monitor reuses for the whole run.
snapshot_ping_warm() { # sandbox-name
	local out path host
	out="$(gen_endpoint_for "$1" 44772 2>/dev/null)" || fail "warm resolve failed for $1"
	path="$(printf '%s' "$out" | cut -f1)"
	host="$(printf '%s' "$path" | sed 's|^[a-z]*://\([^/:]*\).*|\1|')"
	ensure_fastlet_forward "$host" || fail "no local forward for fastlet $host"
	echo "$host $FASTLET_RESOLVED_PORT"
}

# snapshot_ping_monitor probes /ping at ms granularity across the whole
# snapshot, re-resolving the (cheap, daemon-served) route every iteration and
# reusing the pre-warmed fastlet port-forward. Output: "<ts_ms>\t<200|FAIL>".
snapshot_ping_monitor_start() { # sandbox-name ip port
	local target="$1" fwd_ip="$2" fwd_port="$3"
	SNAP_PING_LOG="$SNAP_E2E_DIR/ping-monitor.log"
	: > "$SNAP_PING_LOG"
	(
		while :; do
			ts="$(date +%s%3N)"
			status=FAIL
			out="$(gen_endpoint_for "$target" 44772 2>/dev/null)" || out=""
			if [[ -n "$out" ]]; then
				path="$(printf '%s' "$out" | cut -f1)"
				cred="$(printf '%s' "$out" | cut -f2)"
				host="$(printf '%s' "$path" | sed 's|^[a-z]*://\([^/:]*\).*|\1|')"
				if [[ "$host" == "$fwd_ip" && -n "$cred" ]]; then
					uri="$(printf '%s' "$path" | sed 's|^[a-z]*://[^/]*||')"
					if curl -fsS -m 3 -o /dev/null \
						-H "X-Fast-Sandbox-Route-Credential: $cred" \
						"http://127.0.0.1:$fwd_port$uri/ping" 2>/dev/null; then
						status=200
					fi
				fi
			fi
			printf '%s\t%s\n' "$ts" "$status" >> "$SNAP_PING_LOG"
			sleep "$(awk -v ms="$SNAPSHOT_PING_INTERVAL_MS" 'BEGIN { printf "%.3f", ms / 1000 }')"
		done
	) &
	SNAP_PING_PID=$!
}

snapshot_ping_monitor_stop() {
	[[ -n "$SNAP_PING_PID" ]] && {
		kill "$SNAP_PING_PID" 2>/dev/null || true
		wait "$SNAP_PING_PID" 2>/dev/null || true
		SNAP_PING_PID=""
	}
}

# snapshot_ping_gap reports "failures=<n> max_gap_ms=<ms>" — the longest FAIL
# streak is the business-visible pause window of the snapshot.
snapshot_ping_gap() {
	awk -F'\t' '
		$2 == "FAIL" {
			failures++
			if (!in_gap) { in_gap = 1; gap_start = $1 }
			next
		}
		{
			if (in_gap) {
				gap = $1 - gap_start
				if (gap > max_gap) max_gap = gap
				in_gap = 0
			}
		}
		END {
			if (in_gap) max_gap = -1  # still failing when the monitor stopped
			printf "failures=%d max_gap_ms=%d\n", failures + 0, max_gap + 0
		}' "$SNAP_PING_LOG"
}

snapshot_record() { # key value
	printf '%s\t%s\n' "$1" "$2" >> "$SNAP_TIMINGS"
}

# snapshot_run triggers the snapshot through fastpath, polls the CR to a
# terminal phase, and extracts the driver-side pause/publish timings.
snapshot_run() {
	local fwd fwd_ip fwd_port t0 rpc_out rpc_ms phase last_phase="" t_terminal fastlet snapshot_id gap line ref dir recorded captured_type
	fwd="$(snapshot_ping_warm "$SNAPSHOT_TARGET")"
	fwd_ip="${fwd%% *}"
	fwd_port="${fwd##* }"
	wait_until "warm execd /ping on $SNAPSHOT_TARGET" 120000 probe_execd "$SNAPSHOT_TARGET"

	snapshot_ping_monitor_start "$SNAPSHOT_TARGET" "$fwd_ip" "$fwd_port"
	t0="$(now_ms)"
	rpc_out="$("$SNAPSHOTCTL_BIN" create "$FASTPATH_LOCAL" "$NS" "$SNAPSHOT_TARGET" "$SNAPSHOT_NAME" "$SNAPSHOT_TEMPLATE")"
	log "CreateSandboxSnapshot: $rpc_out"
	rpc_ms="$(printf '%s' "$rpc_out" | grep -o 'rpc_ms=[0-9]*' | cut -d= -f2)"
	snapshot_record "fastpath_create_rpc_ms" "${rpc_ms:-0}"

	: > "$SNAP_PHASES_LOG"
	local deadline_ns=$(( t0 + SNAPSHOT_TIMEOUT_S * 1000000000 ))
	while :; do
		phase="$(kubectl_get "sandboxsnapshot/$SNAPSHOT_NAME" '{.status.phase}' 2>/dev/null || true)"
		if [[ -n "$phase" && "$phase" != "$last_phase" ]]; then
			printf '%s\t+%s\t%s\n' "$(date +%s%3N)" "$(ms2s $(( ($(now_ms) - t0) / 1000000 )))s" "$phase" >> "$SNAP_PHASES_LOG"
			log "snapshot phase -> $phase ($(ms2s $(( ($(now_ms) - t0) / 1000000 )))s after create)"
			last_phase="$phase"
		fi
		if [[ "$phase" == "Succeeded" || "$phase" == "Failed" ]]; then
			t_terminal="$(now_ms)"
			break
		fi
		if [[ "$(now_ms)" -gt "$deadline_ns" ]]; then
			snapshot_ping_monitor_stop
			fail "snapshot did not terminate within ${SNAPSHOT_TIMEOUT_S}s (phase=$phase)"
		fi
		sleep 1
	done
	snapshot_record "create_to_terminal_ms" "$(( (t_terminal - t0) / 1000000 ))"
	snapshot_ping_monitor_stop
	[[ "$phase" == "Succeeded" ]] || {
		kubectl -n "$NS" get sandboxsnapshot "$SNAPSHOT_NAME" -o yaml >&2 || true
		fail "snapshot terminated as $phase: $(kubectl_get "sandboxsnapshot/$SNAPSHOT_NAME" '{.status.message}')"
	}

	# Business-visible pause: the longest /ping failure streak.
	gap="$(snapshot_ping_gap)"
	log "ping monitor: $gap"
	snapshot_record "ping_max_gap_ms" "$(printf '%s' "$gap" | grep -o 'max_gap_ms=-\?[0-9]*' | cut -d= -f2)"
	snapshot_record "ping_failures" "$(printf '%s' "$gap" | grep -o 'failures=[0-9]*' | cut -d= -f2)"

	fastlet="$(kubectl_get "sandboxsnapshot/$SNAPSHOT_NAME" '{.status.fastletName}')"
	snapshot_id="$(kubectl_get "sandboxsnapshot/$SNAPSHOT_NAME" '{.status.snapshotID}')"
	log "snapshotID=$snapshot_id fastlet=$fastlet"
	snapshot_report_manifest "$SNAPSHOT_NAME"
	ref="$(kubectl_get "sandboxsnapshot/$SNAPSHOT_NAME" '{.status.manifestRef}')"

	# Driver timings: pause window + publish duration from the fastlet logs.
	log "driver timings (fastlet $fastlet):"
	captured_type=""
	while IFS= read -r line; do
		[[ "$(klog_field "$line" snapshotID)" == "$snapshot_id" ]] || continue
		log "  $line"
		case "$line" in
			*sandbox\ dumped*)
				snapshot_record "vm_pause_window_ms" "$(duration_to_ms "$(klog_field "$line" pauseWindow)")"
				captured_type="$(klog_field "$line" snapshotType)"
				snapshot_record "vm_snapshot_type" "$captured_type"
				snapshot_record "vm_memory_merge_ms" "$(duration_to_ms "$(klog_field "$line" memoryMerge)")"
				snapshot_record "vm_spill_move_ms" "$(duration_to_ms "$(klog_field "$line" spillMove)")"
				log "  spilled=$(klog_field "$line" spilled)"
				;;
			*artifact\ published*)
				snapshot_record "agent_publish_ms" "$(duration_to_ms "$(klog_field "$line" publish)")"
				;;
		esac
	done < <(kubectl -n "$NS" logs "$fastlet" --since=30m --tail=2000 2>/dev/null \
		| grep -E "sandbox dumped|artifact published")
	if [[ "$SNAPSHOT_NATIVE_MEMORY_DIFF" == 1 && "$captured_type" != Diff ]]; then
		fail "expected Diff for snapshot $snapshot_id, observed ${captured_type:-no capture log}"
	fi
	pass "snapshot Succeeded in $(ms2s $(( (t_terminal - t0) / 1000000 )))s"

	# The source Sandbox must still be ALIVE after the snapshot: aggregate
	# Ready, in-guest /ping, an in-guest command execution, and a monotonic
	# guest clock — a resumed VM keeps its uptime while a restart resets it.
	sandbox_ready "$SNAPSHOT_TARGET" \
		|| fail "source sandbox is not Ready after the snapshot"
	wait_for "source /ping after the snapshot" 60 probe_execd "$SNAPSHOT_TARGET"
	wait_for "source in-guest execution after the snapshot" 60 egress_execd_control "$SNAPSHOT_TARGET"
	local uptime_after
	uptime_after="$(snapshot_guest_uptime "$SNAPSHOT_TARGET")" \
		|| fail "cannot read the guest uptime after the snapshot"
	awk -v before="$SNAP_SOURCE_UPTIME_BEFORE" -v after="$uptime_after" 'BEGIN { exit !(after >= before) }' \
		|| fail "guest uptime went backwards ($SNAP_SOURCE_UPTIME_BEFORE -> $uptime_after): the VM was restarted, not resumed"
	highlight "  source guest uptime: ${SNAP_SOURCE_UPTIME_BEFORE}s -> ${uptime_after}s (resumed, not restarted)"
	pass "source sandbox alive after the snapshot (Ready, /ping, in-guest exec, monotonic uptime)"
}

# --- reentrancy fencing: rejected inside the pause window, admitted during
# Publishing. Three objects: A (the long one), B (fired while A holds the
# sandbox fence — must be rejected before any CR write), C (fired while A is
# Publishing, different template name — must be admitted and succeed).
FENCE_SNAPSHOT_A="e2e-fence-a"
FENCE_SNAPSHOT_B="e2e-fence-b"
FENCE_SNAPSHOT_C="e2e-fence-c"
FENCE_TEMPLATE_A="e2e-fence-tpl-a"
FENCE_TEMPLATE_B="e2e-fence-tpl-b"
FENCE_TEMPLATE_C="e2e-fence-tpl-c"

snapshot_cr_phase() { # name
	kubectl_get "sandboxsnapshot/$1" '{.status.phase}' 2>/dev/null || true
}

# Keep the working set resident in guest tmpfs across the two captures.
snapshot_dirty_memory() {
	local cmd out
	case "$1" in
		64MiB) cmd='grep -q " /tmp tmpfs " /proc/mounts && dd if=/dev/urandom of=/tmp/fsb-snapshot-dirty bs=1048576 count=64 && echo DIRTY_READY' ;;
		4KiB) cmd='test "$(stat -c %s /tmp/fsb-snapshot-dirty)" -eq 67108864 && dd if=/dev/zero of=/tmp/fsb-snapshot-dirty bs=4096 count=1 conv=notrunc && echo DIRTY_READY' ;;
		*) return 1 ;;
	esac
	out="$(egress_execd_run "$SNAPSHOT_TARGET" "$(jq -nc --arg command "$cmd" '{command:$command}')" 45)"
	grep -qx DIRTY_READY <<<"$out" || fail "guest could not dirty $1 of tmpfs"
}

snapshot_payload_hash() {
	local out digest
	out="$(egress_execd_run "$1" '{"command":"sha256sum /tmp/fsb-snapshot-dirty"}' 120)" || return 1
	digest="$(awk '$2 == "/tmp/fsb-snapshot-dirty" {print $1}' <<<"$out")"
	[[ "$digest" =~ ^[0-9a-f]{64}$ ]] || return 1
	printf '%s\n' "$digest"
}

snapshot_record_source_hash() {
	snapshot_payload_hash "$SNAPSHOT_TARGET" > "$SNAP_E2E_DIR/source-$1.sha256" || fail "could not hash the $1 source payload"
	if [[ "$1" == 4KiB ]] && cmp -s "$SNAP_E2E_DIR/source-64MiB.sha256" "$SNAP_E2E_DIR/source-4KiB.sha256"; then
		fail "clearing the first page did not change the payload"
	fi
}

snapshot_check_payload() {
	local actual expected
	actual="$(snapshot_payload_hash "$1")" || fail "missing payload digest in $1"
	expected="$(cat "$SNAP_E2E_DIR/source-$2.sha256")"
	[[ "$actual" == "$expected" ]] || fail "$1 payload differs from the $2 source capture"
	pass "$1 restored the $2 source payload (sha256=$actual)"
}

snapshot_check_diff_pair() {
	local fastlet id line first second pause
	fastlet="$(kubectl_get "sandboxsnapshot/$FENCE_SNAPSHOT_A" '{.status.fastletName}')"
	id="$(kubectl_get "sandboxsnapshot/$FENCE_SNAPSHOT_A" '{.status.snapshotID}')"
	line="$(kubectl -n "$NS" logs "$fastlet" --since=30m | grep -F 'firecracker sandbox dumped' | grep -F "snapshotID=\"$id\"" | tail -1)"
	[[ -n "$id" && "$(klog_field "$line" snapshotType)" == Diff ]] || fail "second capture missing Diff timing for $id"
	first="$(awk '$1 == "vm_pause_window_ms" {print $2; exit}' "$SNAP_TIMINGS")"
	pause="$(klog_field "$line" pauseWindow)"
	[[ -n "$pause" ]] || fail "second capture missing pauseWindow for $id"
	second="$(duration_to_ms "$pause")"
	snapshot_record "dirty_64m_vm_pause_window_ms" "$first"
	snapshot_record "dirty_4k_vm_pause_window_ms" "$second"
	[[ "$first" =~ ^[0-9]+$ && "$second" =~ ^[0-9]+$ ]] || fail "missing paired pause timings"
	(( first > 0 && second > 0 )) || fail "paired pause measurements must both be positive"
	(( second < first )) || fail "4 KiB Diff pause (${second}ms) did not decrease from 64 MiB Diff pause (${first}ms)"
	pass "paired Diff pause: 64 MiB ${first}ms, 4 KiB ${second}ms"
}

snapshot_fence_cleanup() {
	local name
	for name in "$FENCE_SNAPSHOT_A" "$FENCE_SNAPSHOT_B" "$FENCE_SNAPSHOT_C"; do
		kubectl -n "$NS" delete sandboxsnapshot "$name" >/dev/null 2>&1 || true
	done
	for name in "$FENCE_SNAPSHOT_A" "$FENCE_SNAPSHOT_B" "$FENCE_SNAPSHOT_C"; do
		local attempt=0
		while kubectl -n "$NS" get sandboxsnapshot "$name" >/dev/null 2>&1; do
			attempt=$((attempt + 1))
			if [[ "$attempt" -ge 45 ]]; then
				kubectl -n "$NS" patch sandboxsnapshot "$name" --type=merge \
					-p '{"metadata":{"finalizers":[]}}' >/dev/null 2>&1 || true
				fail "fence leftover $name could not be removed"
			fi
			sleep 2
		done
	done
}

snapshot_phase_reaches() { # name phase
	[[ "$(snapshot_cr_phase "$1")" == "$2" ]]
}

snapshot_fencing() {
	snapshot_fence_cleanup
	local out_a out_b out_c rejected_cr rc t0

	# A: the reference snapshot.
	t0="$(now_ms)"
	out_a="$("$SNAPSHOTCTL_BIN" create "$FASTPATH_LOCAL" "$NS" "$SNAPSHOT_TARGET" "$FENCE_SNAPSHOT_A" "$FENCE_TEMPLATE_A")"
	log "fence A create: $out_a"

	# B: fired one second in — A is still Pending (or just entered Creating):
	# the sandbox fence must reject it BEFORE any CR write.
	sleep 1
	rc=0
	out_b="$("$SNAPSHOTCTL_BIN" create "$FASTPATH_LOCAL" "$NS" "$SNAPSHOT_TARGET" "$FENCE_SNAPSHOT_B" "$FENCE_TEMPLATE_B" 2>&1)" || rc=$?
	log "fence B create (expected rejection): rc=$rc out=${out_b:0:140}"
	[[ "$rc" -ne 0 ]] || fail "fence B was admitted while A held the pause window (phase=$(snapshot_cr_phase "$FENCE_SNAPSHOT_A"))"
	printf '%s' "$out_b" | grep -q "retry once it reaches Publishing" \
		|| fail "fence B rejection is not the sandbox-fence error: $out_b"
	if kubectl -n "$NS" get sandboxsnapshot "$FENCE_SNAPSHOT_B" >/dev/null 2>&1; then
		fail "rejected fence B must not persist a CR"
	fi
	pass "fence B rejected during A's pause window (no CR persisted)"

	# Publishing releases the sandbox fence while A still owns its template.
	local waited=0
	until snapshot_phase_reaches "$FENCE_SNAPSHOT_A" "Publishing"; do
		if [[ "$(snapshot_cr_phase "$FENCE_SNAPSHOT_A")" == "Succeeded" ]]; then
			fail "A reached Succeeded before Publishing was observed (publish too fast to fence-test?)"
		fi
		[[ "$waited" -ge 120 ]] && fail "A never reached Publishing (phase=$(snapshot_cr_phase "$FENCE_SNAPSHOT_A"))"
		sleep 0.5
		waited=$((waited + 1))
	done
	snapshot_record "fence_a_to_publishing_ms" "$(( ($(now_ms) - t0) / 1000000 ))"
	rc=0
	out_b="$("$SNAPSHOTCTL_BIN" create "$FASTPATH_LOCAL" "$NS" "$SNAPSHOT_TARGET" "$FENCE_SNAPSHOT_B" "$FENCE_TEMPLATE_A" 2>&1)" || rc=$?
	[[ "$rc" -ne 0 && "$out_b" == *"template name \"$FENCE_TEMPLATE_A\" is held by snapshot $NS/$FENCE_SNAPSHOT_A"* ]] \
		|| fail "expected A's template fence during Publishing: rc=$rc out=$out_b"
	rejected_cr="$(kubectl -n "$NS" get sandboxsnapshot "$FENCE_SNAPSHOT_B" --ignore-not-found -o name)" \
		|| fail "could not check whether the same-template request persisted"
	[[ -z "$rejected_cr" ]] || fail "same-template rejection persisted a snapshot"
	pass "same template rejected during Publishing; no snapshot created"

	out_c="$("$SNAPSHOTCTL_BIN" create "$FASTPATH_LOCAL" "$NS" "$SNAPSHOT_TARGET" "$FENCE_SNAPSHOT_C" "$FENCE_TEMPLATE_C")"
	log "fence C create (expected admission): $out_c"

	# Both must terminate Succeeded; C's dump overlapped A's upload.
	for name in "$FENCE_SNAPSHOT_A" "$FENCE_SNAPSHOT_C"; do
		wait_for "fence $name Succeeded" 240 snapshot_phase_reaches "$name" "Succeeded"
	done
	snapshot_record "fence_c_to_succeeded_ms" "$(( ($(now_ms) - t0) / 1000000 ))"

	local ref_a ref_c
	ref_a="$(kubectl_get "sandboxsnapshot/$FENCE_SNAPSHOT_A" '{.status.manifestRef}')"
	ref_c="$(kubectl_get "sandboxsnapshot/$FENCE_SNAPSHOT_C" '{.status.manifestRef}')"
	[[ -n "$ref_a" && -n "$ref_c" && "$ref_a" != "$ref_c" ]] \
		|| fail "fence snapshots lack distinct manifestRefs (a=$ref_a c=$ref_c)"

	# The sandbox kept serving through the overlapping dump+upload.
	probe_execd "$SNAPSHOT_TARGET" || fail "execd /ping failed after the fenced snapshots"
	egress_execd_control "$SNAPSHOT_TARGET" || fail "in-guest execution failed after the fenced snapshots"
	pass "fence C admitted during A's Publishing; both Succeeded, distinct artifacts, sandbox alive and executing"
}

# --- network policy: the snapshot source Sandbox carries a deny policy; the
# snapshot must record it in the manifest and the restore must auto-apply it.
# A control sandbox (allow) proves the egress plane serves, so "blocked" is
# policy, not breakage; an explicit-allow restore proves override.
SNAPSHOT_POLICY_CTRL="${SNAPSHOT_POLICY_CTRL:-sandbox-snap-ctrl}"
SNAPSHOT_RESTORE_ALLOW="${SNAPSHOT_RESTORE_ALLOW:-sandbox-snap-restore-allow}"
# Guest uptime captured before the snapshot: the post-snapshot check proves
# the VM was PAUSED/RESUMED, not restarted (a reboot resets the clock).
SNAP_SOURCE_UPTIME_BEFORE=""

# snapshot_guest_uptime reads /proc/uptime seconds inside the guest through
# execd (the raw line is fetched and parsed host-side: embedded quotes in a
# JSON command body are a trap). Callers guard against empty output.
snapshot_guest_uptime() { # sandbox -> seconds (may be empty)
	local out value attempt
	for attempt in 1 2 3; do
		out="$(egress_execd_run "$1" '{"command":"cat /proc/uptime"}' 12 2>/dev/null)"
		value="$(printf '%s' "$out" | awk '{print $1}' | tr -d ' \r\n')"
		[[ "$value" =~ ^[0-9]+(\.[0-9]+)?$ ]] && { printf '%s' "$value"; return 0; }
		sleep 2
	done
	return 1
}

# snapshot_policy_render_pool renders the egress pool sample with the
# mirrored warm image (the golden template was built from the mirrored
# reference; a raw "alpine:3.19" warm entry would never resolve).
snapshot_policy_render_pool() {
	local rendered="$WORK/pool-firecracker-egress-snapshot.yaml"
	render_firecracker_pool_spec "$REPO_ROOT/config/samples/pool-firecracker-egress.yaml" "$rendered"
	if [[ "$SNAPSHOT_NATIVE_MEMORY_DIFF" == 1 ]]; then
		# The sample spill is tmpfs. Exercise sparse Diff capture on StateRoot.
		awk '
			/^[[:space:]]*- name: FAST_SANDBOX_SNAPSHOT_SPILL_DIR$/ {
				sub(/FAST_SANDBOX_SNAPSHOT_SPILL_DIR$/, "FAST_SANDBOX_NATIVE_MEMORY_DIFF")
				print
				if (getline != 1 || !sub(/value: \/spill$/, "value: \"1\"")) exit 1
				count++
			}
			{ print }
			END { if (count != 1) exit 1 }
		' "$rendered" > "$rendered.diff" || fail "could not locate the egress Fastlet env"
		mv "$rendered.diff" "$rendered"
	fi
	pass "egress pool spec rendered (warmImages -> $SBX_IMAGE)"
}

# snapshot_policy_run creates a sandbox on the egress pool, optionally with
# an egress binding, with the same retry handling as the other helpers.
snapshot_policy_run() { # name image [policy-json]
	local name="$1" image="$2" policy="${3:-}" attempt out
	local args=(run "$name" --image "$image" --pool "$EGRESS_POOL")
	[[ -n "$policy" ]] && args+=(--action "egress=$policy")
	for attempt in $(seq 1 30); do
		if out="$(fastctl "${args[@]}" 2>&1)" || kubectl -n "$NS" get sandbox "$name" >/dev/null 2>&1; then
			return 0
		fi
		log "snapshot_policy_run $name: attempt $attempt failed (${out:0:160})"
		sleep 2
	done
	fail "snapshot_policy_run $name failed: $out"
}

# snapshot_report_manifest prints the published manifest location (s3 URI +
# the mc-addressable path) and asserts the object exists.
snapshot_report_manifest() { # snapshot-cr-name
	local ref digest path dir
	ref="$(kubectl_get "sandboxsnapshot/$1" '{.status.manifestRef}')"
	digest="$(kubectl_get "sandboxsnapshot/$1" '{.status.artifactDigest}')"
	[[ -n "$ref" && "$ref" == s3://* ]] || fail "snapshot $1 has no s3 manifestRef"
	path="${ref#s3://}"
	dir="$(dirname "${path#*/}")"
	highlight "  snapshot manifest (store): $ref"
	highlight "  artifact directory: s3://$MINIO_BUCKET/$dir/   (mc: chain/$MINIO_BUCKET/$dir/)"
	log "  artifactDigest: $digest"
	mc stat "chain/$path" >/dev/null 2>&1 || fail "manifest object missing: $path"
	# Local, directly readable copies for inspection.
	mc cat "chain/$path" > "$SNAP_E2E_DIR/manifest-$1.json" 2>/dev/null \
		|| log "  warning: could not copy the manifest into the evidence directory"
	highlight "  manifest locally: $SNAP_E2E_DIR/manifest-$1.json"
	highlight "  store data on host: $MINIO_DATA/$MINIO_BUCKET/$dir/  (MinIO internal format; read via mc above)"
	mc ls "chain/$MINIO_BUCKET/$dir/" 2>/dev/null | tee -a "$WORK/run.log" >&2 || true
}

# snapshot_validate_artifacts mirrors the builder's assert_publish_layout
# against the published snapshot set.
snapshot_validate_artifacts() {
	local manifest_ref digest template_sha index_key index_json manifest_key manifest_json build_dir
	manifest_ref="$(kubectl_get "sandboxsnapshot/$SNAPSHOT_NAME" '{.status.manifestRef}')"
	digest="$(kubectl_get "sandboxsnapshot/$SNAPSHOT_NAME" '{.status.artifactDigest}')"
	template_sha="$(printf '%s' "$SNAPSHOT_TEMPLATE" | sha256sum | awk '{print $1}')"
	index_key="publish/index/$template_sha.json"

	index_json="$(mc cat "chain/$MINIO_BUCKET/$index_key")" || fail "snapshot index object missing: $index_key"
	[[ "$(printf '%s' "$index_json" | jq -r .image)" == "$SNAPSHOT_TEMPLATE" ]] \
		|| fail "index.image != $SNAPSHOT_TEMPLATE"
	[[ "$(printf '%s' "$index_json" | jq -r .manifestRef)" == "$manifest_ref" ]] \
		|| fail "index.manifestRef != CR status.manifestRef"

	manifest_key="${manifest_ref#s3://$MINIO_BUCKET/}"
	manifest_json="$(mc cat "chain/$MINIO_BUCKET/$manifest_key")" || fail "snapshot manifest missing: $manifest_key"
	[[ "$(mc cat "chain/$MINIO_BUCKET/$manifest_key" | sha256sum | awk '{print $1}')" == "$digest" ]] \
		|| fail "index.artifactDigest != sha256(manifest)"
	[[ "$(printf '%s' "$index_json" | jq -r .artifactDigest)" == "$digest" ]] \
		|| fail "CR artifactDigest != index artifactDigest"

	build_dir="$(dirname "$manifest_key")"
	for object in rootfs.ext4 vmstate.snap memory.snap SHA256SUMS manifest.json; do
		mc stat "chain/$MINIO_BUCKET/$build_dir/$object" >/dev/null 2>&1 \
			|| fail "snapshot artifact missing: $object"
	done

	# Manifest facts: the baked guest network is copied from the source
	# image. A native Full manifest names Firecracker and includes both
	# memory.snap and vmstate.snap in its files map.
	[[ "$(printf '%s' "$manifest_json" | jq -r .guestNetwork.ip)" == "172.30.0.3" ]] \
		|| fail "manifest.guestNetwork.ip != 172.30.0.3 (source facts not copied)"
	printf '%s' "$manifest_json" | jq -e '
		.schemaVersion == 1 and .runtime == "firecracker" and
		(.platform.snapshotMode // "") == "" and
		(.files | has("rootfs.ext4") and has("memory.snap") and has("vmstate.snap"))
	' >/dev/null || fail "snapshot manifest is not a native Firecracker Full artifact"

	# Per-object sizes against manifest.files, and the total against the CR.
	local object want_size stored_size total=0
	while IFS= read -r object; do
		[[ -n "$object" ]] || continue
		want_size="$(printf '%s' "$manifest_json" | jq -r --arg n "$object" '(.files + (.platform.stateFiles // {}))[$n].sizeBytes')"
		[[ "$want_size" != "null" && -n "$want_size" ]] || fail "manifest.files has no entry for $object"
		stored_size="$(mc stat --json "chain/$MINIO_BUCKET/$build_dir/$object" 2>/dev/null | jq -r .size)"
		[[ "$stored_size" == "$want_size" ]] || fail "stored $object size $stored_size != manifest $want_size"
		total=$((total + want_size))
	done < <(printf '%s' "$manifest_json" | jq -r '(.files + (.platform.stateFiles // {})) | keys[]')
	[[ "$total" == "$(kubectl_get "sandboxsnapshot/$SNAPSHOT_NAME" '{.status.sizeBytes}')" ]] \
		|| fail "CR sizeBytes != sum(manifest.files.sizeBytes)"

	mc ls --recursive "chain/$MINIO_BUCKET/$build_dir" > "$SNAP_E2E_DIR/artifact-listing.txt" || true
	pass "artifact set complete and consistent (index, artifact sizes including state files, source facts)"
}

# snapshot_restore boots a NEW sandbox whose image IS the snapshot's template
# name: the agent pull resolves it through the index this run published — the
# end-to-end proof that the snapshot is restorable.
# snapshot_restore_progress prints the sandbox's current condition so a slow
# cold pull (multi-GiB artifact set through the agent) is visible in the log.
snapshot_restore_progress() { # sandbox
	local message
	message="$(kubectl -n "$NS" get sandbox "$1" -o jsonpath='{.status.conditions[?(@.type=="Ready")].message}' 2>/dev/null || true)"
	log "restore progress: ${message:-<no condition yet>}"
}

# snapshot_ensure_disk reclaims space before the restore's cold pull: the
# P2P block caches (8GiB per node, both under the shared StateRoot) are the
# biggest safe-to-drop chunk, and stale snapshot staging directories may
# survive interrupted runs. Threshold: 8GiB free (the artifact set is
# multi-GiB and the pull writes it as a non-sparse temp file).
snapshot_ensure_disk() {
	local mount="$XFS_MOUNT_POINT" avail_kb need_kb=$((8 * 1024 * 1024))
	avail_kb="$(df -Pk "$mount" 2>/dev/null | awk 'NR==2 {print $4}')"
	[[ "$avail_kb" =~ ^[0-9]+$ ]] || return 0
	if [[ "$avail_kb" -lt "$need_kb" ]]; then
		log "verify-snapshot: low space on $mount ($((avail_kb / 1024))MiB free); purging P2P block caches, stale staging, and stale pull temp files"
		sudo_ rm -rf "$mount"/firecracker/cache/p2p-* 2>/dev/null || true
		sudo_ rm -rf "$mount"/firecracker/snapshots/* 2>/dev/null || true
		sudo_ find "$mount"/firecracker/images -maxdepth 2 -name '*.tmp-*' -delete 2>/dev/null || true
	fi
	avail_kb="$(df -Pk "$mount" 2>/dev/null | awk 'NR==2 {print $4}')"
	log "verify-snapshot: $mount has $((avail_kb / 1024))MiB free"
}

snapshot_prepare_cache() {
	local cache_key cache_dir
	cache_key="$(printf '%s' "$1" | sha256sum | awk '{print $1}')"
	cache_dir="$XFS_MOUNT_POINT/firecracker/images/$cache_key"
	if [[ "$SNAPSHOT_COLD_RESTORE" == 1 ]]; then
		[[ "$cache_key" =~ ^[[:xdigit:]]{64}$ ]] || fail "invalid snapshot cache key"
		sudo_ rm -rf -- "$cache_dir"
		[[ ! -e "$cache_dir" ]] || fail "snapshot cache still exists before restore"
		pass "published snapshot absent from the node image cache before restore" >&2
	fi
	printf '%s\n' "$cache_dir"
}

snapshot_check_cached_manifest() {
	local manifest_digest
	if [[ "$SNAPSHOT_COLD_RESTORE" == 1 ]]; then
		manifest_digest="$(sudo_ sha256sum "$1/manifest.json" | awk '{print $1}')"
		[[ "$manifest_digest" =~ ^[0-9a-f]{64}$ && "$manifest_digest" == "$(kubectl_get "sandboxsnapshot/$2" '{.status.artifactDigest}')" ]] \
			|| fail "cold-restored manifest digest differs from the published snapshot"
		pass "cold restore repopulated the node cache with the published manifest"
	fi
}

snapshot_restore() {
	snapshot_ensure_disk
	local t0 elapsed=0 applied cache_dir allow_template="$SNAPSHOT_TEMPLATE"
	cache_dir="$(snapshot_prepare_cache "$SNAPSHOT_TEMPLATE")" || fail "could not prepare snapshot cache"
	t0="$(now_ms)"
	# A clone from a snapshot image is a new policy subject: pass the deny
	# binding explicitly on the create.
	snapshot_policy_run "$SNAPSHOT_RESTORE" "$SNAPSHOT_TEMPLATE" "$EGRESS_DENY_POLICY"
	snapshot_record "restore_run_cmd_ms" "$(( ($(now_ms) - t0) / 1000000 ))"
	# The restored sandbox cold-pulls the just-published 3.5GiB artifact set
	# through the agent (P2P with direct-S3 fallback): allow 10 minutes and
	# surface the Ready condition every 15s instead of blocking silently.
	until sandbox_ready "$SNAPSHOT_RESTORE"; do
		if (( elapsed % 15 == 0 )); then
			snapshot_restore_progress "$SNAPSHOT_RESTORE"
		fi
		sleep 2
		elapsed=$((elapsed + 2))
		[[ "$elapsed" -ge 600 ]] && fail "restored sandbox $SNAPSHOT_RESTORE not Ready after 600s"
	done
	pass "restored sandbox $SNAPSHOT_RESTORE Ready"
	snapshot_record "restore_to_ready_ms" "$(( ($(now_ms) - t0) / 1000000 ))"
	wait_for "execd /ping on restored sandbox" 120 probe_execd "$SNAPSHOT_RESTORE"
	snapshot_record "restore_first_ping_ms" "$(( ($(now_ms) - t0) / 1000000 ))"
	[[ "$(kubectl -n "$NS" get sandbox "$SNAPSHOT_RESTORE" -o jsonpath='{.spec.image}')" == "$SNAPSHOT_TEMPLATE" ]] \
		|| fail "restored sandbox image is not $SNAPSHOT_TEMPLATE"
	show_restore_timings "$SNAPSHOT_RESTORE"
	pass "restored sandbox Ready + /ping (image=$SNAPSHOT_TEMPLATE pulled through the snapshot index)"
	snapshot_check_cached_manifest "$cache_dir" "$SNAPSHOT_NAME"
	if [[ "$SNAPSHOT_NATIVE_MEMORY_DIFF" == 1 ]]; then
		snapshot_check_payload "$SNAPSHOT_RESTORE" 64MiB
	fi
	highlight "  restored manifest on the host (node cache): $cache_dir/manifest.json"

	# The create passed the deny binding explicitly; it must be EFFECTIVE on
	# the restored sandbox.
	applied="$(kubectl -n "$NS" get sandbox "$SNAPSHOT_RESTORE" -o jsonpath='{.spec.actionBindings[?(@.handler=="egress")].input}')"
	[[ "$applied" == "$EGRESS_DENY_POLICY" ]] \
		|| fail "restored sandbox spec binding is '${applied:-<none>}' (want the create-time deny seed)"
	wait_for "restored egress binding Ready" 120 egress_binding_ready "$SNAPSHOT_RESTORE"
	wait_for "restored execd control intact under deny" 120 egress_execd_control "$SNAPSHOT_RESTORE"
	test_egress_denied "$SNAPSHOT_RESTORE"
	pass "restore enforces the create-time deny policy"

	# A conflicting allow seed tests precedence of the captured deny record.
	if [[ "$SNAPSHOT_NATIVE_MEMORY_DIFF" == 1 ]]; then
		allow_template="$FENCE_TEMPLATE_A"
		cache_dir="$(snapshot_prepare_cache "$allow_template")" || fail "could not prepare second snapshot cache"
	fi
	snapshot_policy_run "$SNAPSHOT_RESTORE_ALLOW" "$allow_template" "$EGRESS_ALLOW_POLICY"
	wait_for "allow-seeded sandbox Ready" 300 sandbox_ready "$SNAPSHOT_RESTORE_ALLOW"
	if [[ "$SNAPSHOT_NATIVE_MEMORY_DIFF" == 1 ]]; then
		snapshot_check_cached_manifest "$cache_dir" "$FENCE_SNAPSHOT_A"
		snapshot_check_payload "$SNAPSHOT_RESTORE_ALLOW" 4KiB
	fi
	wait_for "allow-seeded egress binding Ready" 120 egress_binding_ready "$SNAPSHOT_RESTORE_ALLOW"
	if egress_template_state_capable; then
		wait_for "allow-seeded execd control intact" 120 egress_execd_control "$SNAPSHOT_RESTORE_ALLOW"
		test_egress_denied "$SNAPSHOT_RESTORE_ALLOW"
		pass "recorded deny policy takes precedence over the allow seed"
	else
		wait_for "allow-seeded sandbox reachable in-guest" 180 egress_guest_reachable "$SNAPSHOT_RESTORE_ALLOW"
		pass "legacy egress applies the allow seed"
	fi
}

snapshot_evidence() {
	local fastlet node sandbox_uid
	fastlet="$(kubectl_get "sandboxsnapshot/$SNAPSHOT_NAME" '{.status.fastletName}' 2>/dev/null || true)"
	{
		echo "=== verify-snapshot evidence ($(date -u +%FT%TZ)) ==="
		echo "snapshot=$SNAPSHOT_NAME template=$SNAPSHOT_TEMPLATE source=$SNAPSHOT_TARGET restore=$SNAPSHOT_RESTORE"
		local ref
		ref="$(kubectl_get "sandboxsnapshot/$SNAPSHOT_NAME" '{.status.manifestRef}' 2>/dev/null || true)"
		[[ "$ref" == s3://* ]] && echo "manifest=$ref"
		echo "manifest-evidence-copy=$SNAP_E2E_DIR/manifest-$SNAPSHOT_NAME.json"
		echo "manifest-host-store=$MINIO_DATA/$MINIO_BUCKET/$(dirname "${ref#s3://$MINIO_BUCKET/}")/"
	} > "$SNAP_E2E_DIR/summary.txt"
	kubectl -n "$NS" get sandboxsnapshot -o yaml > "$SNAP_E2E_DIR/sandboxsnapshots-all.yaml" 2>&1 || true
	kubectl -n "$NS" get sandboxsnapshot "$SNAPSHOT_NAME" -o yaml > "$SNAP_E2E_DIR/sandboxsnapshot.yaml" 2>&1 || true
	kubectl -n "$NS" describe sandboxsnapshot "$SNAPSHOT_NAME" > "$SNAP_E2E_DIR/sandboxsnapshot.describe.txt" 2>&1 || true
	kubectl -n "$NS" get sandbox "$SNAPSHOT_TARGET" -o yaml > "$SNAP_E2E_DIR/sandbox-source.yaml" 2>&1 || true
	kubectl -n "$NS" get sandbox "$SNAPSHOT_RESTORE" -o yaml > "$SNAP_E2E_DIR/sandbox-restore.yaml" 2>&1 || true
	kubectl -n "$NS" logs deploy/fast-sandbox-controller --tail=400 > "$SNAP_E2E_DIR/controller.log" 2>&1 || true
	kubectl -n "$NS" logs deploy/fast-sandbox-controller --tail=2000 2>/dev/null \
		| grep -iE "snapshot" > "$SNAP_E2E_DIR/controller-snapshot.log" || true
	[[ -n "$fastlet" ]] && kubectl -n "$NS" logs "$fastlet" --since=30m --tail=600 > "$SNAP_E2E_DIR/fastlet.log" 2>&1 || true
	kubectl -n "$NS" logs daemonset/firecracker-runtime -c firecracker-agent --tail=300 > "$SNAP_E2E_DIR/agent.log" 2>&1 || true
	sandbox_uid="$(kubectl -n "$NS" get sandbox "$SNAPSHOT_TARGET" -o jsonpath='{.metadata.uid}' 2>/dev/null || true)"
	node="$(kind_node)"
	if [[ -n "$node" && -n "$sandbox_uid" ]]; then
		docker exec "$node" sh -c \
			"cat /var/lib/fast-sandbox/firecracker/sandboxes/$sandbox_uid/firecracker.log 2>/dev/null" \
			> "$SNAP_E2E_DIR/firecracker-source.log" 2>&1 || true
	fi
	log "verify-snapshot evidence: $SNAP_E2E_DIR"
}

snapshot_timing_report() {
	highlight "== snapshot key timings =="
	local key ms
	while IFS=$'\t' read -r key value; do
		[[ -n "$key" ]] || continue
		case "$key" in
			*failures|vm_snapshot_type) printf '  %-32s %8s\n' "$key" "$value" ;;
			*) printf '  %-32s %8sms\n' "$key" "$value" ;;
		esac
	done < "$SNAP_TIMINGS"
	highlight "== phase transitions (wallclock ms / offset / phase) =="
	cat "$SNAP_PHASES_LOG" 2>/dev/null || true
}

verify_snapshot() {
	SNAP_E2E_DIR="$LOGS_DIR/snapshot-e2e-$(date +%s)"
	mkdir -p "$SNAP_E2E_DIR"
	SNAP_TIMINGS="$SNAP_E2E_DIR/timings.tsv"
	SNAP_PHASES_LOG="$SNAP_E2E_DIR/phase-transitions.log"
	: > "$SNAP_TIMINGS"

	trap 'snapshot_on_error' EXIT
	# Stage 1 restarts the controller and fastlet: run it BEFORE the
	# port-forward/daemon attach, or the rollout kills the forward mid-run.
	run_stage "snapshot 1: snapshot-capable images + write credential" snapshot_env_up
	snapshot_helpers_up
	port_forward_up
	resolve_daemon_up
	run_stage "snapshot 2: source sandbox Ready" snapshot_source_up
	if [[ "$SNAPSHOT_NATIVE_MEMORY_DIFF" == 1 ]]; then
		snapshot_dirty_memory 64MiB
		snapshot_record_source_hash 64MiB
	fi
	run_stage "snapshot 3: live snapshot (pause/dump/resume/publish)" snapshot_run
	if [[ "$SNAPSHOT_NATIVE_MEMORY_DIFF" == 1 ]]; then snapshot_dirty_memory 4KiB; fi
	run_stage "snapshot 4: reentrancy fencing (reject in window / admit in Publishing)" snapshot_fencing
	if [[ "$SNAPSHOT_NATIVE_MEMORY_DIFF" == 1 ]]; then
		# Read the unchanged payload after capture to keep hashing out of the one-page workload.
		snapshot_record_source_hash 4KiB
	fi
	run_stage "snapshot 5: artifact validation (MinIO)" snapshot_validate_artifacts
	run_stage "snapshot 6: restore from snapshot image (+ policy auto-apply)" snapshot_restore
	if [[ "$SNAPSHOT_NATIVE_MEMORY_DIFF" == 1 ]]; then snapshot_check_diff_pair; fi
	trap - EXIT
	resolve_daemon_down
	port_forward_down

	snapshot_evidence
	snapshot_timing_report
	stage_summary
	highlight "== verify-snapshot complete; evidence: $SNAP_E2E_DIR =="
}

snapshot_on_error() {
	# The ERR trap can fire inside a subshell (gen_registry builds in a
	# ( ) subshell) where a variable guard would not persist to the parent:
	# mkdir is the atomic cross-context check-and-set.
	[[ -n "$SNAP_E2E_DIR" ]] || return 0
	mkdir "$SNAP_E2E_DIR/.on-error" 2>/dev/null || return 0
	snapshot_ping_monitor_stop || true
	snapshot_evidence || true
	failure_dump "verify-snapshot" || true
	port_forward_down || true
	resolve_daemon_down || true
	printf '\033[1;31m[snapshot-e2e] FAILED; evidence: %s\033[0m\n' "$SNAP_E2E_DIR" >&2
}


# --- verify-pause: cross-host pause/resume E2E ---------------------------------
#
# Drives the pause/resume chain against the environment this script built:
#
#   fastctl pause (fastpath PauseSandbox) -> Sandbox spec.state=Paused ->
#   controller -> fastlet checkpoint task -> firecracker driver (pause ->
#   dump -> resume) -> runtime-agent publish to MinIO -> checkpoint address
#   persisted in status.runtime.checkpoint -> runtime + assignment released
#   -> (the pausing Fastlet Pod is deleted: cross-host) -> fastctl resume ->
#   new placement pulls the checkpoint from the store -> guest memory
#   restored (uptime + in-guest marker survive) -> execd /ping.
#
# The source runs on the egress pool with a deny policy, so the run also
# proves the policy continuity contract: the published checkpoint manifest
# records the binding verbatim, and the resume re-applies it from the
# (authoritative) Sandbox spec with egress still blocked afterwards. The
# resume runs twice: cycle 5 drops the node-local checkpoint cache and
# replaces the pausing Fastlet (store-pull fallback + cross-host placement),
# cycle 6 keeps both (local cache hit, no agent pull). Requires
# opensandbox/egress:latest in local docker, like verify-snapshot.
#
# Evidence collected into logs/pause-e2e-<ts>/ on success AND failure: key
# timings (pause RPC -> Pausing -> checkpoint durable -> Paused, driver dump
# window and publish, resume -> Resuming -> Ready, first /ping, total offline
# window, restore breakdown), component logs (controller/fastlet/agent/
# firecracker), CR manifests for the paused and resumed states, and the
# checkpoint store location.
#
# Env overrides: PAUSE_SANDBOX (sandbox name), PAUSE_TIMEOUT_S,
# PAUSE_MAX_ATTEMPTS (retry-loop bound before failing fast),
# PAUSE_SKIP_IMAGE_REBUILD=1 (skip rolling controller/fastlet/agent images
# when the deployed ones already carry the pause chain).
PAUSE_SANDBOX="${PAUSE_SANDBOX:-sandbox-pause-e2e}"
PAUSE_TIMEOUT_S="${PAUSE_TIMEOUT_S:-900}"
# PAUSE_MAX_ATTEMPTS bounds the transactional retry loop (each attempt re-dumps
# the VM after a transient failure): once exceeded the flow fails fast with the
# controller's recorded reason instead of waiting for the timeout.
PAUSE_MAX_ATTEMPTS="${PAUSE_MAX_ATTEMPTS:-3}"
PAUSE_SKIP_IMAGE_REBUILD="${PAUSE_SKIP_IMAGE_REBUILD:-0}"
PAUSE_E2E_DIR=""
PAUSE_TIMINGS=""
PAUSE_PHASE_LOG=""
PAUSE_RESUME_PHASE_LOG=""
PAUSE_LOCAL_PHASE_LOG=""
PAUSE_LOCAL_DIGEST=""
PAUSE_SOURCE_UPTIME_BEFORE=""
PAUSE_MARKER_VALUE=""
PAUSE_OLD_FASTLET=""
PAUSE_OLD_FASTLET_UID=""
PAUSE_CHECKPOINT_ID=""
PAUSE_CHECKPOINT_REF=""
PAUSE_CHECKPOINT_DIGEST=""
PAUSE_PAUSED_AT_MS=""
PAUSE_FIRST_PING_AT_MS=""

pause_record() { # key value
	printf '%s\t%s\n' "$1" "$2" >> "$PAUSE_TIMINGS"
}

# pause_guest_run executes one shell command in the guest through execd.
pause_guest_run() { # sandbox command
	local body
	body="$(jq -nc --arg c "$2" '{command:$c}')"
	egress_execd_run "$1" "$body" 12 2>/dev/null
}

# pause_guest_marker prints the in-guest marker value (empty when missing).
pause_guest_marker() { # sandbox
	local out
	out="$(pause_guest_run "$1" 'cat /tmp/e2e-pause-marker')" || return 1
	printf '%s\n' "$out" | grep -o 'pause-marker-[0-9]*-[0-9]*' | head -1
}

# pause_env_up rolls pause-capable images and the standard firecracker pool
# (no egress dependency; this flow needs no network policy).
pause_env_up() {
	# A pre-pause environment carries an older fastctl: rebuild the host CLI
	# so the pause/resume subcommands exist before the flow uses them.
	log "verify-pause: rebuilding fastctl (pause/resume subcommands)"
	mkdir -p "$WORK/bin"
	(cd "$REPO_ROOT" && GOTOOLCHAIN=local go build -o "$WORK/bin/fastctl" ./cmd/fastctl)
	if [[ "$PAUSE_SKIP_IMAGE_REBUILD" != 1 ]]; then
		log "verify-pause: rebuilding controller/fastlet/agent images"
		(cd "$REPO_ROOT" && make images COMPONENT=controller >/dev/null)
		(cd "$REPO_ROOT" && make images COMPONENT=fastlet >/dev/null)
		(cd "$REPO_ROOT" && make images COMPONENT=firecracker-runtime >/dev/null)
		for image in "$IMG_CONTROLLER" "$IMG_FASTLET" "$IMG_AGENT"; do
			kind load docker-image "$image" --name "$KIND_CLUSTER" >/dev/null
		done
	else
		log "verify-pause: PAUSE_SKIP_IMAGE_REBUILD=1 (assuming deployed images carry the chain)"
	fi
	kubectl apply -k "$REPO_ROOT/config/crd" >/dev/null
	[[ -n "$MINIO_ENDPOINT" ]] || resolve_minio_endpoint
	agent_write_credential_up

	snapshot_ensure_disk
	# Every successful pause publishes a fresh multi-GiB checkpoint set; the
	# store keeps them forever (consumed checkpoints are only unreferenced,
	# never deleted). Drop the previous runs' sets; the golden template set
	# is preserved.
	snapshot_prune_store

	kubectl apply -k "$REPO_ROOT/config/all-in-one" >/dev/null
	artifact_store_config
	kubectl -n "$NS" rollout restart deploy/fast-sandbox-controller >/dev/null
	kubectl -n "$NS" rollout restart daemonset/firecracker-runtime >/dev/null
	kubectl -n "$NS" delete pod -l app=sandbox-fastlet --wait=true >/dev/null 2>&1 || true
	wait_for "controller rollout ready" 120 \
		kubectl -n "$NS" rollout status deploy/fast-sandbox-controller --timeout=10s
	wait_for "agent rollout ready (write credential)" 180 \
		kubectl -n "$NS" rollout status daemonset/firecracker-runtime --timeout=10s
	wait_for "fastlet pod ready (recreated)" 180 fastlet_pod_ready

	# The source carries an egress binding, so the recorded network policy and
	# its re-application on resume are verifiable: run the sandbox on the
	# single-fastlet egress pool (same preparation as verify-snapshot).
	egress_image_ready
	snapshot_policy_render_pool
	kubectl -n "$NS" apply -f "$WORK/pool-firecracker-egress-snapshot.yaml" >/dev/null
	wait_for "exactly one egress fastlet pod" 180 egress_single_pod
	wait_for "egress container ready" 180 egress_container_ready
	wait_for "egress pool warm image cached" 300 egress_warm_ready
	wait_for "egress pool placement converged (idle fastlets >= 1)" 180 pool_idle_fastlets "$EGRESS_POOL"
	pass "pause-capable images rolled; egress pool ready (policy checks live)"
}

pause_source_up() {
	snapshot_cleanup_sandbox "$PAUSE_SANDBOX"
	# The source carries a deny policy: the checkpoint must record it and the
	# resume must re-apply it (the CR stays authoritative).
	snapshot_policy_run "$PAUSE_SANDBOX" "$SBX_IMAGE" "$EGRESS_DENY_POLICY"
	wait_for "pause source sandbox Ready" 600 sandbox_ready "$PAUSE_SANDBOX"
	wait_for "source egress binding Ready" 120 egress_binding_ready "$PAUSE_SANDBOX"
	wait_for "source execd control intact under deny" 120 egress_execd_control "$PAUSE_SANDBOX"
	wait_for "pause source /ping" 120 probe_execd "$PAUSE_SANDBOX"
	test_egress_denied "$PAUSE_SANDBOX"
	[[ "$(kubectl -n "$NS" get sandbox "$PAUSE_SANDBOX" -o jsonpath='{.spec.actionBindings[?(@.handler=="egress")].input}')" == "$EGRESS_DENY_POLICY" ]] \
		|| fail "source Sandbox does not carry the expected deny binding"
	pass "source deny policy in effect (egress blocked, control intact)"

	# Guest state that only a memory restore can preserve: the uptime must
	# stay monotonic and the marker file must survive the pause.
	PAUSE_SOURCE_UPTIME_BEFORE="$(snapshot_guest_uptime "$PAUSE_SANDBOX")" \
		|| fail "cannot read the guest uptime before the pause"
	PAUSE_MARKER_VALUE="pause-marker-$(date +%s)-$RANDOM"
	pause_guest_run "$PAUSE_SANDBOX" "echo $PAUSE_MARKER_VALUE > /tmp/e2e-pause-marker" >/dev/null \
		|| fail "cannot write the guest marker before the pause"
	[[ "$(pause_guest_marker "$PAUSE_SANDBOX")" == "$PAUSE_MARKER_VALUE" ]] \
		|| fail "guest marker was not written"
	PAUSE_OLD_FASTLET="$(kubectl_get "sandbox/$PAUSE_SANDBOX" '{.status.placement.fastletName}')"
	PAUSE_OLD_FASTLET_UID="$(kubectl_get "sandbox/$PAUSE_SANDBOX" '{.status.placement.fastletPodUID}')"
	[[ -n "$PAUSE_OLD_FASTLET" ]] || fail "source sandbox has no placement"
	log "source: uptime=${PAUSE_SOURCE_UPTIME_BEFORE}s marker=$PAUSE_MARKER_VALUE fastlet=$PAUSE_OLD_FASTLET ($PAUSE_OLD_FASTLET_UID)"

	# Fence: ResumeSandbox on a never-paused Sandbox is an idempotent
	# success and must not bump the spec generation.
	local gen out rc=0
	gen="$(kubectl_get "sandbox/$PAUSE_SANDBOX" '{.metadata.generation}')"
	out="$(fastctl resume "$PAUSE_SANDBOX" 2>&1)" || rc=$?
	[[ "$rc" -eq 0 ]] || fail "resume on a running sandbox must be idempotent success: $out"
	[[ "$(kubectl_get "sandbox/$PAUSE_SANDBOX" '{.metadata.generation}')" == "$gen" ]] \
		|| fail "idempotent resume bumped the spec generation"
	pass "source sandbox Ready (marker + uptime recorded; resume-on-running idempotent)"
}

pause_fastlet_timings() { # fastlet
	local fastlet="$1" line
	log "checkpoint driver timings (fastlet $fastlet):"
	while IFS= read -r line; do
		log "  $line"
		case "$line" in
			*sandbox\ dumped*)
				pause_record "checkpoint_dump_window_ms" "$(duration_to_ms "$(klog_field "$line" pauseWindow)")"
				pause_record "checkpoint_rootfs_clone_ms" "$(duration_to_ms "$(klog_field "$line" rootfsClone)")"
				pause_record "checkpoint_rootfs_copy_ms" "$(duration_to_ms "$(klog_field "$line" rootfsCopy)")"
				pause_record "checkpoint_pause_api_ms" "$(duration_to_ms "$(klog_field "$line" pauseAPI)")"
				pause_record "checkpoint_dump_api_ms" "$(duration_to_ms "$(klog_field "$line" dumpAPI)")"
				pause_record "checkpoint_resume_api_ms" "$(duration_to_ms "$(klog_field "$line" resumeAPI)")"
				;;
			*snapshot\ published*)
				pause_record "checkpoint_publish_ms" "$(duration_to_ms "$(klog_field "$line" publish)")"
				;;
		esac
	done < <(kubectl -n "$NS" logs "$fastlet" --since=30m --tail=2000 2>/dev/null \
		| grep -E "sandbox dumped|artifact published" | tail -4)
}

pause_run() {
	local t0 state last_state="" last_message="" checkpoint_id="" gen_after_pause out rc deadline_ns message attempt retries=0 beat=0
	: > "$PAUSE_PHASE_LOG"
	t0="$(now_ms)"
	out="$(fastctl pause "$PAUSE_SANDBOX" 2>&1)" || fail "PauseSandbox failed: $out"
	log "PauseSandbox: $out"
	gen_after_pause="$(kubectl_get "sandbox/$PAUSE_SANDBOX" '{.metadata.generation}')"

	# Reentrancy: pausing while the pause is in flight (or already released)
	# is an idempotent success and never bumps the spec generation.
	rc=0
	out="$(fastctl pause "$PAUSE_SANDBOX" 2>&1)" || rc=$?
	[[ "$rc" -eq 0 ]] || fail "replayed pause must be idempotent: $out"
	[[ "$(kubectl_get "sandbox/$PAUSE_SANDBOX" '{.metadata.generation}')" == "$gen_after_pause" ]] \
		|| fail "replayed pause bumped the spec generation"
	pass "pause requested twice: replay idempotent (generation stable)"

	deadline_ns=$(( t0 + PAUSE_TIMEOUT_S * 1000000000 ))
	while :; do
		state="$(kubectl_get "sandbox/$PAUSE_SANDBOX" '{.status.runtime.state}' 2>/dev/null || true)"
		message="$(kubectl_get "sandbox/$PAUSE_SANDBOX" '{.status.runtime.message}' 2>/dev/null || true)"
		if [[ -n "$state" && ( "$state" != "$last_state" || "$message" != "$last_message" ) ]]; then
			attempt="$(kubectl_get "sandbox/$PAUSE_SANDBOX" '{.status.runtime.pauseAttempt}' 2>/dev/null || true)"
			printf '%s\t+%ss\t%s\t%s\n' "$(date +%s%3N)" "$(ms2s $(( ($(now_ms) - t0) / 1000000 )))" "$state" "$message" >> "$PAUSE_PHASE_LOG"
			log "pause phase -> $state (+$(ms2s $(( ($(now_ms) - t0) / 1000000 )))s after PauseSandbox) attempt=${attempt:-0} message=${message:-<none>}"
			[[ "$state" == "Pausing" && "$last_state" != "Pausing" ]] && pause_record "pause_to_pausing_ms" "$(( ($(now_ms) - t0) / 1000000 ))"
			if [[ "$message" == *"publishing to the artifact store"* && "$last_message" != *"publishing to the artifact store"* ]]; then
				pause_record "pause_to_publishing_ms" "$(( ($(now_ms) - t0) / 1000000 ))"
				log "checkpoint staged; uploading the artifact set (+$(ms2s $(( ($(now_ms) - t0) / 1000000 )))s)"
			fi
			if [[ "$state" == "Ready" && "$last_state" == "Pausing" ]]; then
				retries=$((retries + 1))
				local reason
				reason="$(kubectl -n "$NS" logs deploy/fast-sandbox-controller --tail=300 2>/dev/null | grep "pause attempt failed" | tail -1 || true)"
				log "RETRY pause attempt failed ($retries/$PAUSE_MAX_ATTEMPTS): ${reason:-<no controller reason recorded>}"
				[[ -n "$message" ]] && log "RETRY task message: $message"
				if [[ "$retries" -ge "$PAUSE_MAX_ATTEMPTS" ]]; then
					fail "pause failed $retries times (reasons above); aborting the retry loop"
				fi
			fi
			last_state="$state"
			last_message="$message"
			beat=0
		fi
		# Heartbeat while a long dump/upload runs: the state only flips at the
		# end, so silence here would look like a hang.
		if [[ "$beat" -ge 15 ]]; then
			log "pause still converging (+$(ms2s $(( ($(now_ms) - t0) / 1000000 )))s): state=$state message=${message:-<none>}"
			beat=0
		fi
		beat=$((beat + 1))
		if [[ -z "$checkpoint_id" ]]; then
			checkpoint_id="$(kubectl_get "sandbox/$PAUSE_SANDBOX" '{.status.runtime.checkpoint.checkpointID}' 2>/dev/null || true)"
			if [[ -n "$checkpoint_id" ]]; then
				pause_record "pause_to_checkpoint_durable_ms" "$(( ($(now_ms) - t0) / 1000000 ))"
				log "checkpoint durable: id=$checkpoint_id (+$(ms2s $(( ($(now_ms) - t0) / 1000000 )))s)"
			fi
		fi
		[[ "$state" == "Paused" ]] && break
		case "$state" in
			Failed | Stopped) fail "pause terminated as $state" ;;
		esac
		[[ "$(now_ms)" -gt "$deadline_ns" ]] && fail "pause did not reach Paused within ${PAUSE_TIMEOUT_S}s (state=$state)"
		sleep 1
	done
	PAUSE_PAUSED_AT_MS="$(now_ms)"
	pause_record "pause_to_paused_ms" "$(( (PAUSE_PAUSED_AT_MS - t0) / 1000000 ))"

	# Durable pause assertions: CR survives, checkpoint is addressable in the
	# store, runtime + placement are released, Suspended is True.
	PAUSE_CHECKPOINT_ID="$checkpoint_id"
	PAUSE_CHECKPOINT_REF="$(kubectl_get "sandbox/$PAUSE_SANDBOX" '{.status.runtime.checkpoint.manifestRef}')"
	PAUSE_CHECKPOINT_DIGEST="$(kubectl_get "sandbox/$PAUSE_SANDBOX" '{.status.runtime.checkpoint.artifactDigest}')"
	local spec_state suspended placement size
	spec_state="$(kubectl_get "sandbox/$PAUSE_SANDBOX" '{.spec.state}')"
	suspended="$(kubectl_get "sandbox/$PAUSE_SANDBOX" '{.status.conditions[?(@.type=="Suspended")].status}')"
	placement="$(kubectl_get "sandbox/$PAUSE_SANDBOX" '{.status.placement.fastletName}')"
	size="$(kubectl_get "sandbox/$PAUSE_SANDBOX" '{.status.runtime.checkpoint.sizeBytes}')"
	[[ "$spec_state" == "Paused" ]] || fail "spec.state is $spec_state (want Paused)"
	[[ -n "$PAUSE_CHECKPOINT_ID" && -n "$PAUSE_CHECKPOINT_REF" && -n "$PAUSE_CHECKPOINT_DIGEST" ]] \
		|| fail "checkpoint facts incomplete (id=$PAUSE_CHECKPOINT_ID ref=$PAUSE_CHECKPOINT_REF digest=$PAUSE_CHECKPOINT_DIGEST)"
	[[ "$suspended" == "True" ]] || fail "Suspended condition is ${suspended:-<unset>} (want True)"
	[[ -z "$placement" ]] || fail "paused sandbox still holds a placement ($placement)"
	sandbox_exists "$PAUSE_SANDBOX" || fail "paused sandbox CR disappeared"
	mc stat "chain/${PAUSE_CHECKPOINT_REF#s3://}" >/dev/null 2>&1 \
		|| fail "checkpoint manifest missing from the store: $PAUSE_CHECKPOINT_REF"
	pause_record "checkpoint_size_bytes" "${size:-0}"
	log "checkpoint published: $PAUSE_CHECKPOINT_REF"
	highlight "  checkpoint: $PAUSE_CHECKPOINT_REF"
	highlight "  artifact store path: chain/$MINIO_BUCKET/$(dirname "${PAUSE_CHECKPOINT_REF#s3://$MINIO_BUCKET/}")/"
	mc ls "chain/$MINIO_BUCKET/$(dirname "${PAUSE_CHECKPOINT_REF#s3://$MINIO_BUCKET/}")/" 2>/dev/null | tee -a "$WORK/run.log" >&2 || true

	pause_fastlet_timings "$PAUSE_OLD_FASTLET"

	# P1: the checkpoint was committed to the node-local cache, so a resume on
	# this Fastlet restores locally. Best-effort by design (GC may evict it);
	# report either way.
	local cache_node
	cache_node="$(kubectl -n "$NS" get pod "$PAUSE_OLD_FASTLET" -o jsonpath='{.spec.nodeName}' 2>/dev/null || true)"
	if [[ -n "$cache_node" ]] && pause_node_cache_present "$PAUSE_CHECKPOINT_DIGEST" "$cache_node"; then
		pause_record "checkpoint_node_cache_present" 1
		pass "checkpoint committed to the node-local cache on $cache_node (local resume possible)"
	else
		pause_record "checkpoint_node_cache_present" 0
		log "note: node-local checkpoint cache not observed; a resume on this Fastlet will pull from the store"
	fi

	# Once Paused the runtime is released: execd /ping must fail (the
	# resume bring-up is timed against this below).
	local missed=0 attempt
	for attempt in 1 2 3; do
		probe_execd "$PAUSE_SANDBOX" && missed=$((missed + 1))
		sleep 1
	done
	[[ "$missed" -eq 0 ]] || fail "paused sandbox still answers /ping ($missed/3): runtime not released"

	# The release runs the declarative delete path on the Fastlet, which
	# removes the sandbox's Action bindings (egress REMOVE_BINDING) before the
	# runtime/slot teardown: no per-subject policy may outlive a paused
	# runtime on the node. Checked BEFORE the cross-host stage replaces the
	# pausing Pod.
	local egress_pod
	egress_pod="$(egress_pool_pods_live | head -1)"
	if [[ -n "$egress_pod" ]]; then
		egress_subject_absent "$PAUSE_SANDBOX" "$egress_pod" \
			|| fail "egress policy for $PAUSE_SANDBOX is still installed after the pause release"
		pass "egress policy removed with the released runtime (resume re-registers it from the CR)"
	fi
	pass "pause Succeeded in $(ms2s $(( (PAUSE_PAUSED_AT_MS - t0) / 1000000 )))s: checkpoint durable, runtime released, store-addressable"
}

pause_fencing() {
	local out rc gen
	# Fence: a resume with a stale checkpoint id is rejected before any write.
	rc=0
	out="$(fastctl resume "$PAUSE_SANDBOX" --checkpoint-id wrong-checkpoint 2>&1)" || rc=$?
	[[ "$rc" -ne 0 ]] || fail "resume with a stale checkpoint id was accepted"
	printf '%s' "$out" | grep -q "checkpoint changed" || fail "unexpected checkpoint-fence error: $out"
	[[ "$(kubectl_get "sandbox/$PAUSE_SANDBOX" '{.spec.state}')" == "Paused" ]] \
		|| fail "rejected resume persisted a spec change"
	pass "resume checkpoint fence rejected (Aborted, no write)"

	# Fence: a create replay against the paused Sandbox must be refused (the
	# CR is the resume ticket, not a create target). The flags must reproduce
	# the original create exactly (egress pool + deny binding): the FastPath
	# idempotency check compares the request spec hash first, and only a
	# matching intent reaches the paused-Sandbox rejection.
	rc=0
	out="$(fastctl run "$PAUSE_SANDBOX" --image "$SBX_IMAGE" --pool "$EGRESS_POOL" --action "egress=$EGRESS_DENY_POLICY" 2>&1)" || rc=$?
	[[ "$rc" -ne 0 ]] || fail "create replay against a paused sandbox was accepted"
	printf '%s' "$out" | grep -qi "paused" || fail "unexpected create-replay error: $out"
	pass "create replay rejected while paused"

	# Fence: a template snapshot needs a Ready runtime; a paused Sandbox is
	# not a snapshot source.
	rc=0
	out="$("$SNAPSHOTCTL_BIN" create "$FASTPATH_LOCAL" "$NS" "$PAUSE_SANDBOX" "e2e-pause-snap-fence" "e2e-pause-snap-fence-tpl" 2>&1)" || rc=$?
	[[ "$rc" -ne 0 ]] || fail "snapshot creation against a paused sandbox was accepted"
	printf '%s' "$out" | grep -qi "requires a Ready Sandbox" || fail "unexpected snapshot-fence error: $out"
	if kubectl -n "$NS" get sandboxsnapshot "e2e-pause-snap-fence" >/dev/null 2>&1; then
		fail "rejected snapshot must not persist a CR"
	fi
	pass "snapshot rejected while paused (requires a Ready runtime)"

	# Fence: pausing an already-paused Sandbox is idempotent.
	gen="$(kubectl_get "sandbox/$PAUSE_SANDBOX" '{.metadata.generation}')"
	rc=0
	out="$(fastctl pause "$PAUSE_SANDBOX" 2>&1)" || rc=$?
	[[ "$rc" -eq 0 ]] || fail "pause on a paused sandbox must be idempotent: $out"
	[[ "$(kubectl_get "sandbox/$PAUSE_SANDBOX" '{.metadata.generation}')" == "$gen" ]] \
		|| fail "pause on a paused sandbox bumped the spec generation"
	pass "pause on a paused Sandbox idempotent"
}

# pause_node_cache_dir prints the cache directory of a checkpoint reference on
# the node filesystem (shared with the kind node container).
pause_node_cache_dir() { # digest
	local digest_hex
	digest_hex="$(printf '%s' "checkpoint:sha256:$1" | sha256sum | awk '{print $1}')"
	printf '/var/lib/fast-sandbox/firecracker/images/%s' "$digest_hex"
}

# pause_node_cache_present reports whether the committed checkpoint cache
# manifest exists on the given kind node.
pause_node_cache_present() { # digest node
	local dir
	dir="$(pause_node_cache_dir "$1")"
	docker exec "$2" sh -c "test -f $dir/manifest.json" 2>/dev/null
}

# pause_drop_node_cache removes any node-local checkpoint cache of the digest
# from every kind node: it forces the cross-host/fallback resume cycle down the
# store-pull path regardless of where the replacement Pod lands.
pause_drop_node_cache() { # digest
	local dir node
	dir="$(pause_node_cache_dir "$1")"
	for node in $(kind get nodes --name "$KIND_CLUSTER" 2>/dev/null); do
		docker exec "$node" rm -rf "$dir" 2>/dev/null || true
	done
	log "verify-pause: dropped any node-local checkpoint cache for the fallback resume"
}

pause_old_fastlet_gone() {
	! kubectl -n "$NS" get pod "$PAUSE_OLD_FASTLET" >/dev/null 2>&1
}

# pause_pull_evidence asserts the resume pulled the checkpoint from the store
# on the replacement Fastlet (the old node's task record is gone, the old pod
# deleted: nothing local can supply it).
pause_pull_evidence() { # fastlet
	local fastlet="$1" driver agent node cache_manifest cache_dir digest_hex
	digest_hex="$(printf '%s' "checkpoint:sha256:$PAUSE_CHECKPOINT_DIGEST" | sha256sum | awk '{print $1}')"
	cache_dir="/var/lib/fast-sandbox/firecracker/images/$digest_hex"
	driver="$(kubectl -n "$NS" logs "$fastlet" --since=20m --tail=3000 2>/dev/null \
		| grep "artifact delivery completed" | grep -F "$PAUSE_CHECKPOINT_DIGEST" | tail -1 || true)"
	agent="$(kubectl -n "$NS" logs daemonset/firecracker-runtime -c firecracker-agent --since=20m --tail=4000 2>/dev/null \
		| grep "checkpoint pull completed" | grep -F "$PAUSE_CHECKPOINT_DIGEST" | tail -1 || true)"
	[[ -n "$agent" || -n "$driver" ]] \
		|| fail "no checkpoint pull evidence in the agent or Fastlet logs (was the store read?)"
	# Strongest evidence: the canonical checkpoint cache on the replacement
	# node holds the committed manifest (the old Pod's node cache cannot
	# serve it: the checkpoint was never staged under that reference while
	# paused, only the publisher's digest directory was written).
	node="$(kind_node)"
	if [[ -n "$node" ]]; then
		cache_manifest="$(docker exec "$node" sh -c "test -f $cache_dir/manifest.json && echo yes" 2>/dev/null || true)"
		[[ "$cache_manifest" == "yes" ]] \
			|| fail "checkpoint cache missing on the replacement node: $cache_dir/manifest.json"
	fi
	[[ -n "$driver" ]] && log "  driver delivery: ${driver:0:200}" \
		|| log "  driver completion line not captured; agent log + node cache are the store-pull evidence"
	[[ -n "$agent" ]] && log "  agent pull: ${agent:0:200}" || true
	pass "checkpoint was pulled from the artifact store on the replacement Fastlet"
}

pause_resume() {
	# Cross-host: replace the pausing Fastlet Pod while the Sandbox is
	# released. Only the store holds the checkpoint, so the resume must pull
	# it on the replacement Pod.
	snapshot_ensure_disk
	# Force the fallback path regardless of scheduling: without this the
	# replacement Pod may land on the pausing node and hit the local cache.
	pause_drop_node_cache "$PAUSE_CHECKPOINT_DIGEST"
	log "deleting the pausing Fastlet Pod $PAUSE_OLD_FASTLET to force a cross-host resume"
	kubectl -n "$NS" delete pod "$PAUSE_OLD_FASTLET" >/dev/null 2>&1 || fail "cannot delete the pausing Fastlet Pod"
	wait_for "pausing Fastlet Pod gone" 120 pause_old_fastlet_gone
	wait_for "replacement egress Fastlet Pod ready" 240 pool_idle_fastlets "$EGRESS_POOL"
	pause_record "pause_to_resume_gap_ms" "$(( ($(now_ms) - PAUSE_PAUSED_AT_MS) / 1000000 ))"

	local t0 out rc state last_state="" last_message="" deadline_ns beat=0
	: > "$PAUSE_RESUME_PHASE_LOG"
	t0="$(now_ms)"
	out="$(fastctl resume "$PAUSE_SANDBOX" --checkpoint-id "$PAUSE_CHECKPOINT_ID" 2>&1)" \
		|| fail "ResumeSandbox failed: $out"
	log "ResumeSandbox: $out"
	# Reentrancy: a resume replay while the restore is in flight is an
	# idempotent success.
	rc=0
	out="$(fastctl resume "$PAUSE_SANDBOX" --checkpoint-id "$PAUSE_CHECKPOINT_ID" 2>&1)" || rc=$?
	[[ "$rc" -eq 0 ]] || fail "replayed resume must be idempotent: $out"
	pass "resume requested twice: replay idempotent"

	deadline_ns=$(( t0 + PAUSE_TIMEOUT_S * 1000000000 ))
	while :; do
		state="$(kubectl_get "sandbox/$PAUSE_SANDBOX" '{.status.runtime.state}' 2>/dev/null || true)"
		out="$(kubectl_get "sandbox/$PAUSE_SANDBOX" '{.status.runtime.message}' 2>/dev/null || true)"
		if [[ -n "$state" && ( "$state" != "$last_state" || "$out" != "$last_message" ) ]]; then
			printf '%s\t+%ss\t%s\t%s\n' "$(date +%s%3N)" "$(ms2s $(( ($(now_ms) - t0) / 1000000 )))" "$state" "$out" >> "$PAUSE_RESUME_PHASE_LOG"
			log "resume phase -> $state (+$(ms2s $(( ($(now_ms) - t0) / 1000000 )))s after ResumeSandbox) message=${out:-<none>}"
			[[ "$state" == "Resuming" && "$last_state" != "Resuming" ]] && pause_record "resume_to_resuming_ms" "$(( ($(now_ms) - t0) / 1000000 ))"
			last_state="$state"
			last_message="$out"
			beat=0
		fi
		if [[ "$beat" -ge 15 ]]; then
			log "resume still converging (+$(ms2s $(( ($(now_ms) - t0) / 1000000 )))s): state=$state message=${out:-<none>}"
			beat=0
		fi
		beat=$((beat + 1))
		if sandbox_ready "$PAUSE_SANDBOX"; then
			break
		fi
		case "$state" in
			Failed | Stopped) fail "resume terminated as $state" ;;
		esac
		[[ "$(now_ms)" -gt "$deadline_ns" ]] && fail "resume did not reach Ready within ${PAUSE_TIMEOUT_S}s (state=$state)"
		sleep 1
	done
	pause_record "resume_to_ready_ms" "$(( ($(now_ms) - t0) / 1000000 ))"

	# Cross-host placement assertions + store-pull evidence.
	local new_fastlet new_pod_uid
	new_fastlet="$(kubectl_get "sandbox/$PAUSE_SANDBOX" '{.status.placement.fastletName}')"
	new_pod_uid="$(kubectl_get "sandbox/$PAUSE_SANDBOX" '{.status.placement.fastletPodUID}')"
	[[ -n "$new_fastlet" ]] || fail "resumed sandbox has no placement"
	[[ "$new_fastlet" != "$PAUSE_OLD_FASTLET" ]] || fail "resume landed on the deleted pausing Fastlet"
	[[ "$new_pod_uid" != "$PAUSE_OLD_FASTLET_UID" ]] || fail "resume kept the old Fastlet Pod UID"
	highlight "  resumed on $new_fastlet (was $PAUSE_OLD_FASTLET)"

	# Probe the control path BEFORE the (slow) evidence gathering: this is the
	# business-visible recovery point, and document/log reads must not inflate
	# it.
	wait_for "execd /ping after resume" 180 probe_execd "$PAUSE_SANDBOX"
	PAUSE_FIRST_PING_AT_MS="$(now_ms)"
	pause_record "resume_to_first_ping_ms" "$(( (PAUSE_FIRST_PING_AT_MS - t0) / 1000000 ))"
	pause_record "offline_window_ms" "$(( (PAUSE_FIRST_PING_AT_MS - PAUSE_PAUSED_AT_MS) / 1000000 ))"

	pause_pull_evidence "$new_fastlet"

	# Memory restore: monotonic uptime and the pre-pause marker file.

	local uptime_after marker_after
	uptime_after="$(snapshot_guest_uptime "$PAUSE_SANDBOX")" || fail "cannot read the guest uptime after the resume"
	awk -v before="$PAUSE_SOURCE_UPTIME_BEFORE" -v after="$uptime_after" 'BEGIN { exit !(after >= before) }' \
		|| fail "guest uptime went backwards ($PAUSE_SOURCE_UPTIME_BEFORE -> $uptime_after): the VM was restarted, not restored"
	highlight "  guest uptime: ${PAUSE_SOURCE_UPTIME_BEFORE}s -> ${uptime_after}s (memory restored, not rebooted)"
	marker_after="$(pause_guest_marker "$PAUSE_SANDBOX")" || fail "cannot read the guest marker after the resume"
	[[ "$marker_after" == "$PAUSE_MARKER_VALUE" ]] \
		|| fail "guest marker lost (want $PAUSE_MARKER_VALUE, got ${marker_after:-<empty>})"
	highlight "  guest marker survived: $marker_after"

	# One-shot consumption + desired-state convergence.
	local spec_state checkpoint_id suspended
	spec_state="$(kubectl_get "sandbox/$PAUSE_SANDBOX" '{.spec.state}')"
	checkpoint_id="$(kubectl_get "sandbox/$PAUSE_SANDBOX" '{.status.runtime.checkpoint.checkpointID}')"
	suspended="$(kubectl_get "sandbox/$PAUSE_SANDBOX" '{.status.conditions[?(@.type=="Suspended")].status}')"
	[[ "$spec_state" == "Running" ]] || fail "spec.state is $spec_state (want Running)"
	[[ -z "$checkpoint_id" ]] || fail "checkpoint was not consumed by the resume (id=$checkpoint_id)"
	[[ "$suspended" != "True" ]] || fail "Suspended condition still True after the resume"
	# Policy continuity: the CR keeps the deny binding, the resumed egress
	# handler must apply it, and egress must still be blocked.
	[[ "$(kubectl -n "$NS" get sandbox "$PAUSE_SANDBOX" -o jsonpath='{.spec.actionBindings[?(@.handler=="egress")].input}')" == "$EGRESS_DENY_POLICY" ]] \
		|| fail "resume lost the egress binding from the Sandbox spec"
	wait_for "resumed egress binding Ready" 240 egress_binding_ready "$PAUSE_SANDBOX"
	wait_for "resumed execd control intact under deny" 120 egress_execd_control "$PAUSE_SANDBOX"
	test_egress_denied "$PAUSE_SANDBOX"
	pass "resume re-applied the deny policy (egress still blocked)"

	show_restore_timings "$PAUSE_SANDBOX"
	local line
	line="$(kubectl -n "$NS" logs --request-timeout=10s --tail=300 "$new_fastlet" 2>/dev/null | grep -i 'firecracker sandbox created' | tail -1)"
	[[ -n "$line" ]] && pause_record "resume_restore_total_ms" "$(duration_to_ms "$(klog_field "$line" total)")"
	pass "cross-host resume restored memory on $new_fastlet (uptime + marker survived, checkpoint consumed, policy re-applied)"
}

# pause_local_resume: cycle 2 — pause and resume WITHOUT replacing the Fastlet
# or dropping the cache. The resume must restore from the node-local checkpoint
# cache (no store pull, no delivery attempt) and re-apply the recorded policy
# exactly like the fallback cycle.
pause_local_resume() {
	local t0 state last_state="" last_message="" message deadline_ns out rc checkpoint_id cache_node since pulls local_fastlet attempts
	: > "$PAUSE_LOCAL_PHASE_LOG"
	rc=0
	out="$(fastctl pause "$PAUSE_SANDBOX" 2>&1)" || fail "local cycle PauseSandbox failed: $out"
	t0="$(now_ms)"
	deadline_ns=$(( t0 + PAUSE_TIMEOUT_S * 1000000000 ))
	while :; do
		state="$(kubectl_get "sandbox/$PAUSE_SANDBOX" '{.status.runtime.state}' 2>/dev/null || true)"
		message="$(kubectl_get "sandbox/$PAUSE_SANDBOX" '{.status.runtime.message}' 2>/dev/null || true)"
		if [[ -n "$state" && ( "$state" != "$last_state" || "$message" != "$last_message" ) ]]; then
			printf '%s\t+%ss\t%s\t%s\n' "$(date +%s%3N)" "$(ms2s $(( ($(now_ms) - t0) / 1000000 )))" "$state" "$message" >> "$PAUSE_LOCAL_PHASE_LOG"
			log "local cycle phase -> $state (+$(ms2s $(( ($(now_ms) - t0) / 1000000 )))s) message=${message:-<none>}"
			last_state="$state"; last_message="$message"
		fi
		[[ "$state" == "Paused" ]] && break
		[[ "$(now_ms)" -gt "$deadline_ns" ]] && fail "local cycle pause did not reach Paused within ${PAUSE_TIMEOUT_S}s (state=$state)"
		sleep 1
	done
	pause_record "local_pause_to_paused_ms" "$(( ($(now_ms) - t0) / 1000000 ))"

	PAUSE_LOCAL_DIGEST="$(kubectl_get "sandbox/$PAUSE_SANDBOX" '{.status.runtime.checkpoint.artifactDigest}')"
	checkpoint_id="$(kubectl_get "sandbox/$PAUSE_SANDBOX" '{.status.runtime.checkpoint.checkpointID}')"
	[[ -n "$PAUSE_LOCAL_DIGEST" && -n "$checkpoint_id" ]] || fail "local cycle checkpoint facts are missing"
	cache_node="$(kubectl_get "sandbox/$PAUSE_SANDBOX" '{.status.runtime.checkpoint.fastletName}')"
	cache_node="$(kubectl -n "$NS" get pod "$cache_node" -o jsonpath='{.spec.nodeName}' 2>/dev/null || true)"
	pause_node_cache_present "$PAUSE_LOCAL_DIGEST" "$cache_node" \
		|| fail "local cycle: checkpoint cache missing on $cache_node (the driver commit did not happen)"
	pause_record "local_cache_present" 1

	# Only pulls/attempts AFTER this point count: older cycles may legitimately
	# have pulled the same or other sets.
	since="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
	t0="$(now_ms)"
	rc=0
	out="$(fastctl resume "$PAUSE_SANDBOX" --checkpoint-id "$checkpoint_id" 2>&1)" || fail "local cycle ResumeSandbox failed: $out"
	deadline_ns=$(( t0 + PAUSE_TIMEOUT_S * 1000000000 ))
	until sandbox_ready "$PAUSE_SANDBOX"; do
		[[ "$(now_ms)" -gt "$deadline_ns" ]] && fail "local cycle resume did not reach Ready within ${PAUSE_TIMEOUT_S}s"
		sleep 1
	done
	pause_record "local_resume_to_ready_ms" "$(( ($(now_ms) - t0) / 1000000 ))"
	wait_for "local cycle execd /ping" 180 probe_execd "$PAUSE_SANDBOX"

	pulls="$(kubectl -n "$NS" logs daemonset/firecracker-runtime -c firecracker-agent --since-time="$since" 2>/dev/null | grep -c "checkpoint pull completed.*$PAUSE_LOCAL_DIGEST" || true)"
	pulls="${pulls:-0}"
	pause_record "local_resume_store_pulls" "$pulls"
	[[ "$pulls" -eq 0 ]] || fail "local resume pulled the checkpoint from the store $pulls time(s) despite the node-local cache"
	local_fastlet="$(kubectl_get "sandbox/$PAUSE_SANDBOX" '{.status.placement.fastletName}')"
	if [[ -n "$local_fastlet" ]]; then
		attempts="$(kubectl -n "$NS" logs "$local_fastlet" --since-time="$since" 2>/dev/null | grep -c "artifact delivery attempt started.*$PAUSE_LOCAL_DIGEST" || true)"
		pause_record "local_resume_delivery_attempts" "${attempts:-0}"
		[[ "${attempts:-0}" -eq 0 ]] || fail "local resume started a store delivery attempt ($attempts) despite the cache"
	fi

	[[ "$(kubectl -n "$NS" get sandbox "$PAUSE_SANDBOX" -o jsonpath='{.spec.actionBindings[?(@.handler=="egress")].input}')" == "$EGRESS_DENY_POLICY" ]] \
		|| fail "local cycle lost the egress binding from the Sandbox spec"
	wait_for "local resume egress binding Ready" 240 egress_binding_ready "$PAUSE_SANDBOX"
	wait_for "local resume execd control intact" 120 egress_execd_control "$PAUSE_SANDBOX"
	test_egress_denied "$PAUSE_SANDBOX"
	pass "local resume restored from the node-local checkpoint cache (no store pull, policy re-applied)"
}

pause_evidence() {
	{
		echo "=== verify-pause evidence ($(date -u +%FT%TZ)) ==="
		echo "sandbox=$PAUSE_SANDBOX timeout_s=$PAUSE_TIMEOUT_S"
		echo "checkpoint_id=$PAUSE_CHECKPOINT_ID"
		echo "checkpoint_manifest=$PAUSE_CHECKPOINT_REF"
		echo "checkpoint_digest=$PAUSE_CHECKPOINT_DIGEST"
		echo "pause_fastlet=$PAUSE_OLD_FASTLET ($PAUSE_OLD_FASTLET_UID)"
		echo "resume_fastlet=$(kubectl_get "sandbox/$PAUSE_SANDBOX" '{.status.placement.fastletName}' 2>/dev/null || true)"
		local dir
		dir="$(dirname "${PAUSE_CHECKPOINT_REF#s3://$MINIO_BUCKET/}")"
		[[ "$PAUSE_CHECKPOINT_REF" == s3://* ]] && echo "checkpoint_store=chain/$MINIO_BUCKET/$dir/"
		echo "checkpoint_host_store=$MINIO_DATA/$MINIO_BUCKET/$dir/  (MinIO internal format; read via mc)"
	} > "$PAUSE_E2E_DIR/summary.txt"
	kubectl -n "$NS" get sandbox "$PAUSE_SANDBOX" -o yaml > "$PAUSE_E2E_DIR/sandbox.yaml" 2>&1 || true
	kubectl -n "$NS" describe sandbox "$PAUSE_SANDBOX" > "$PAUSE_E2E_DIR/sandbox.describe.txt" 2>&1 || true
	kubectl -n "$NS" logs deploy/fast-sandbox-controller --tail=400 > "$PAUSE_E2E_DIR/controller.log" 2>&1 || true
	kubectl -n "$NS" logs deploy/fast-sandbox-controller --tail=3000 2>/dev/null \
		| grep -iE "pause|resume|checkpoint" > "$PAUSE_E2E_DIR/controller-pause.log" || true
	[[ -n "$PAUSE_OLD_FASTLET" ]] && kubectl -n "$NS" logs "$PAUSE_OLD_FASTLET" --since=30m --tail=800 > "$PAUSE_E2E_DIR/fastlet-pause.log" 2>&1 || true
	local resume_fastlet
	resume_fastlet="$(kubectl_get "sandbox/$PAUSE_SANDBOX" '{.status.placement.fastletName}' 2>/dev/null || true)"
	[[ -n "$resume_fastlet" ]] && kubectl -n "$NS" logs "$resume_fastlet" --since=30m --tail=800 > "$PAUSE_E2E_DIR/fastlet-resume.log" 2>&1 || true
	kubectl -n "$NS" logs daemonset/firecracker-runtime -c firecracker-agent --tail=600 > "$PAUSE_E2E_DIR/agent.log" 2>&1 || true
	if [[ "$PAUSE_CHECKPOINT_REF" == s3://* ]]; then
		mc cat "chain/${PAUSE_CHECKPOINT_REF#s3://}" > "$PAUSE_E2E_DIR/checkpoint-manifest.json" 2>/dev/null || true
	fi
	local node
	node="$(kind_node)"
	if [[ -n "$node" && -n "$PAUSE_CHECKPOINT_DIGEST" ]]; then
		docker exec "$node" sh -c \
			"ls -la /var/lib/fast-sandbox/firecracker/images/\$(printf '%s' 'checkpoint:sha256:$PAUSE_CHECKPOINT_DIGEST' | sha256sum | awk '{print \$1}')/ 2>/dev/null || true" \
			> "$PAUSE_E2E_DIR/checkpoint-cache-dir.txt" 2>&1 || true
	fi
	log "verify-pause evidence: $PAUSE_E2E_DIR"
}

pause_timing_report() {
	highlight "== pause/resume key timings =="
	local key value
	while IFS=$'\t' read -r key value; do
		[[ -n "$key" ]] || continue
		case "$key" in
			*bytes) printf '  %-36s %14s\n' "$key" "$value" ;;
			*) printf '  %-36s %13sms\n' "$key" "$value" ;;
		esac
	done < "$PAUSE_TIMINGS"
	highlight "== pause phase transitions (wallclock ms / offset / phase) =="
	cat "$PAUSE_PHASE_LOG" 2>/dev/null || true
	highlight "== resume phase transitions (wallclock ms / offset / phase) =="
	cat "$PAUSE_RESUME_PHASE_LOG" 2>/dev/null || true
	highlight "== local-resume cycle phase transitions (wallclock ms / offset / phase) =="
	cat "$PAUSE_LOCAL_PHASE_LOG" 2>/dev/null || true
}

verify_pause() {
	PAUSE_E2E_DIR="$LOGS_DIR/pause-e2e-$(date +%s)"
	mkdir -p "$PAUSE_E2E_DIR"
	PAUSE_TIMINGS="$PAUSE_E2E_DIR/timings.tsv"
	PAUSE_PHASE_LOG="$PAUSE_E2E_DIR/pause-phases.log"
	PAUSE_RESUME_PHASE_LOG="$PAUSE_E2E_DIR/resume-phases.log"
	PAUSE_LOCAL_PHASE_LOG="$PAUSE_E2E_DIR/local-resume-phases.log"
	: > "$PAUSE_TIMINGS"

	trap 'pause_on_error' EXIT
	# Stage 1 rolls the controller/fastlet: run it BEFORE the forward/daemon
	# attach, or the rollout kills the forward mid-run.
	run_stage "pause 1: pause-capable images + egress pool" pause_env_up
	snapshot_helpers_up
	port_forward_up
	resolve_daemon_up
	run_stage "pause 2: source sandbox Ready (marker + uptime)" pause_source_up
	run_stage "pause 3: pause (checkpoint durable, runtime released)" pause_run
	run_stage "pause 4: reentrancy + fence matrix" pause_fencing
	run_stage "pause 5: cross-host fallback resume (cache dropped, Fastlet replaced)" pause_resume
	run_stage "pause 6: local resume from the node cache" pause_local_resume
	trap - EXIT
	resolve_daemon_down
	port_forward_down

	pause_evidence
	pause_timing_report
	stage_summary
	highlight "== verify-pause complete; evidence: $PAUSE_E2E_DIR =="
}

pause_on_error() {
	[[ -n "$PAUSE_E2E_DIR" ]] || return 0
	mkdir "$PAUSE_E2E_DIR/.on-error" 2>/dev/null || return 0
	pause_evidence || true
	failure_dump "verify-pause" || true
	port_forward_down || true
	resolve_daemon_down || true
	printf '\033[1;31m[pause-e2e] FAILED; evidence: %s\033[0m\n' "$PAUSE_E2E_DIR" >&2
}

# --- verify-pause-retention ----------------------------------------------------------------------
# Verifies issue #381 dual-clock paused retention end to end on Firecracker:
#   1. Default 90d materialization, declarative 24h pausedRetention,
#      and Unlimited mode.
#   2. Core normal path: create with short runtime TTL -> write guest marker ->
#      Pause (runtime TTL suspended) -> wait past original runtime TTL +
#      controller restart (old TTL does not fire) -> Resume with a fresh short
#      runtime TTL (same UID, marker intact) -> wait past the new TTL (new TTL
#      fires -> Stopped/Expired).
#   3. Re-pause resets retention window + Resume omitting --expires-at applies
#      --default-resume-timeout (30m).
#   4. Paused retention expiry transitions to Stopped/Expired and blocks Resume.
PAUSE_RETENTION_SANDBOXES=(
	e2e-ret-default
	e2e-ret-decl-24h
	e2e-ret-unlimited
	e2e-ret-cross
	e2e-ret-repause
	e2e-ret-expire
)

pause_retention_cleanup_sandbox() { # name
	local name="$1"
	kubectl -n "$NS" delete sandbox "$name" --ignore-not-found --wait=true --timeout=60s >/dev/null 2>&1 || true
}

pause_retention_cleanup_all() {
	local name
	for name in "${PAUSE_RETENTION_SANDBOXES[@]}"; do
		kubectl -n "$NS" delete sandbox "$name" --ignore-not-found --wait=false >/dev/null 2>&1 || true
	done
}

pause_retention_wait_state() { # name want-state [timeout-s]
	local name="$1" want="$2" timeout_s="${3:-180}"
	local deadline=$(( $(date +%s) + timeout_s ))
	local cur=""
	while [[ $(date +%s) -le $deadline ]]; do
		cur="$(kubectl_get "sandbox/$name" '{.status.runtime.state}' 2>/dev/null || true)"
		[[ "$cur" == "$want" ]] && return 0
		sleep 1
	done
	kubectl -n "$NS" get sandbox "$name" -o yaml >&2 || true
	fail "sandbox $name did not reach state=$want within ${timeout_s}s (last=${cur:-<empty>})"
}

pause_retention_execd_file() { # sandbox write|read [value]
	local sbx="$1" mode="$2" val="${3:-}"
	local out path cred uri host lport code tmpf resp rc=0 ping_ok=0
	out="$(gen_endpoint_for "$sbx" 44772 2>/dev/null)" || fail "ResolveEndpoint failed for $sbx"
	path="$(printf '%s' "$out" | cut -f1)"
	cred="$(printf '%s' "$out" | cut -f2)"
	[[ -n "$path" && -n "$cred" ]] || fail "ResolveEndpoint returned empty route for $sbx"
	uri="$(printf '%s' "$path" | sed 's|^[a-z]*://[^/]*||')"
	host="$(printf '%s' "$path" | sed 's|^[a-z]*://\([^/:]*\).*|\1|')"
	ensure_fastlet_forward "$host" || fail "no fastlet forward for host=$host ($sbx)"
	lport="$FASTLET_RESOLVED_PORT"
	for _ in $(seq 1 40); do
		code="$(curl -s --noproxy '*' -o /dev/null -w '%{http_code}' --max-time 2 \
			-H "X-Fast-Sandbox-Route-Credential: $cred" \
			"http://127.0.0.1:${lport}${uri}/ping" || true)"
		if [[ "$code" == "200" ]]; then
			ping_ok=1
			break
		fi
		sleep 0.5
	done
	[[ "$ping_ok" -eq 1 ]] || fail "execd /ping did not return 200 for $sbx (last=$code)"
	if [[ "$mode" == "write" ]]; then
		tmpf="$(mktemp)"
		printf '%s\n' "$val" > "$tmpf"
		resp="$(curl -fsS --noproxy '*' -m 10 \
			-H "X-Fast-Sandbox-Route-Credential: $cred" \
			-F 'metadata={"path":"/tmp/e2e-retention-marker"};filename=metadata' \
			-F "file=@${tmpf};filename=e2e-retention-marker" \
			"http://127.0.0.1:${lport}${uri}/files/upload")" || rc=$?
		rm -f "$tmpf"
	else
		resp="$(curl -fsS --noproxy '*' -m 10 \
			-H "X-Fast-Sandbox-Route-Credential: $cred" \
			"http://127.0.0.1:${lport}${uri}/files/download?path=/tmp/e2e-retention-marker")" || rc=$?
	fi
	[[ "$rc" -eq 0 ]] || fail "execd file $mode failed for $sbx (rc=$rc)"
	printf '%s\n' "$resp"
}

pause_retention_prune_store() {
	local golden_ref golden_name dir pruned=0
	golden_ref="$(kubectl_get "sandboxtemplate/$SBX_TEMPLATE" '{.status.manifestRef}' 2>/dev/null || true)"
	golden_name=""
	if [[ "$golden_ref" == s3://* ]]; then
		golden_name="$(basename "$(dirname "${golden_ref#s3://$MINIO_BUCKET/}")")"
	fi
	while IFS= read -r dir; do
		[[ -z "$dir" || "$dir" == "index" ]] && continue
		[[ -n "$golden_name" && "$dir" == "$golden_name" ]] && continue
		mc rm --recursive --force "chain/$MINIO_BUCKET/publish/$dir" >/dev/null 2>&1 || true
		pruned=$((pruned + 1))
	done < <(mc ls "chain/$MINIO_BUCKET/publish/" 2>/dev/null | awk '{print $NF}' | sed 's:/$::')
	if [[ "$pruned" -gt 0 ]]; then
		rm -rf "$MINIO_DATA/.minio.sys/tmp/.trash" "$MINIO_DATA/.minio.sys/tmp/"* 2>/dev/null || true
		log "verify-pause-retention: pruned $pruned old checkpoint set(s) from MinIO"
	fi
	return 0
}

pause_retention_env_up() {
	log "verify-pause-retention: ensuring fastctl + gen-endpoint"
	mkdir -p "$WORK/bin"
	(cd "$REPO_ROOT" && GOTOOLCHAIN=local go build -o "$WORK/bin/fastctl" ./cmd/fastctl)
	if [[ ! -x "$GEN_ENDPOINT" ]]; then
		write_gen_endpoint_source
		(cd "$REPO_ROOT" && GOTOOLCHAIN=local go build -o "$WORK/bin/gen-endpoint" .integration-env-gen/gen-endpoint.go)
	fi
	if [[ "$PAUSE_SKIP_IMAGE_REBUILD" != 1 ]]; then
		log "verify-pause-retention: rebuilding controller/fastlet/agent images"
		(cd "$REPO_ROOT" && make images COMPONENT=controller >/dev/null)
		(cd "$REPO_ROOT" && make images COMPONENT=fastlet >/dev/null)
		(cd "$REPO_ROOT" && make images COMPONENT=firecracker-runtime >/dev/null)
		for image in "$IMG_CONTROLLER" "$IMG_FASTLET" "$IMG_AGENT"; do
			kind load docker-image "$image" --name "$KIND_CLUSTER" >/dev/null
		done
	else
		log "verify-pause-retention: PAUSE_SKIP_IMAGE_REBUILD=1 (reusing deployed images)"
	fi
	kubectl apply -k "$REPO_ROOT/config/crd" >/dev/null
	[[ -n "$MINIO_ENDPOINT" ]] || resolve_minio_endpoint
	agent_write_credential_up
	artifact_store_config
	pause_retention_prune_store
	kubectl -n "$NS" rollout restart deploy/fast-sandbox-controller >/dev/null
	kubectl -n "$NS" rollout restart daemonset/firecracker-runtime >/dev/null
	wait_for "controller rollout ready" 120 \
		kubectl -n "$NS" rollout status deploy/fast-sandbox-controller --timeout=10s
	wait_for "agent rollout ready (write credential)" 180 \
		kubectl -n "$NS" rollout status daemonset/firecracker-runtime --timeout=10s
	wait_for "fastlet pod ready" 180 fastlet_pod_ready
	pass "pause-retention environment ready"
}

pause_retention_defaults_and_declarative() {
	pause_retention_cleanup_sandbox e2e-ret-default
	pause_retention_cleanup_sandbox e2e-ret-decl-24h
	pause_retention_cleanup_sandbox e2e-ret-unlimited

	# 1. Default 90d materialization when --paused-retention is omitted.
	fastctl run e2e-ret-default --image "$SBX_IMAGE" --pool "$SBX_POOL" --expires-at $(( $(date +%s) + 300 )) >/dev/null
	pause_retention_wait_state e2e-ret-default Ready 180
	[[ "$(kubectl_get sandbox/e2e-ret-default '{.spec.pausedRetention.mode}')" == "Duration" ]] \
		|| fail "default pausedRetention.mode != Duration"
	[[ "$(kubectl_get sandbox/e2e-ret-default '{.spec.pausedRetention.duration}')" == "2160h0m0s" ]] \
		|| fail "default pausedRetention.duration != 2160h0m0s"
	local info_json
	info_json="$(fastctl get e2e-ret-default -o json)"
	jq -e '.sandbox.paused_retention.mode == 1 and (.sandbox.paused_retention.duration_seconds | tonumber) == 7776000' <<<"$info_json" >/dev/null \
		|| fail "GetSandbox paused_retention mismatch: $info_json"
	pause_retention_cleanup_sandbox e2e-ret-default
	pass "default pausedRetention materialized to 90d (2160h0m0s / 7776000s)"

	# 2. Declarative 24h pausedRetention creation and duration serialization.
	kubectl apply -f - >/dev/null <<EOF
apiVersion: sandbox.fast.io/v1alpha2
kind: Sandbox
metadata:
  name: e2e-ret-decl-24h
  namespace: $NS
spec:
  image: "$SBX_IMAGE"
  poolRef: "$SBX_POOL"
  pausedRetention:
    mode: Duration
    duration: 24h
EOF
	pause_retention_wait_state e2e-ret-decl-24h Ready 180
	[[ "$(kubectl_get sandbox/e2e-ret-decl-24h '{.spec.pausedRetention.duration}')" == "24h0m0s" ]] \
		|| fail "declarative 24h sandbox did not serialize to 24h0m0s"
	pause_retention_cleanup_sandbox e2e-ret-decl-24h
	pass "declarative 24h pausedRetention accepted and serialized to 24h0m0s"

	# 3. Unlimited mode pause clears runtime deadline and sets no pausedExpireTime.
	fastctl run e2e-ret-unlimited --image "$SBX_IMAGE" --pool "$SBX_POOL" \
		--expires-at $(( $(date +%s) + 300 )) --paused-retention unlimited >/dev/null
	pause_retention_wait_state e2e-ret-unlimited Ready 180
	fastctl pause e2e-ret-unlimited >/dev/null
	pause_retention_wait_state e2e-ret-unlimited Paused 180
	[[ -z "$(kubectl_get sandbox/e2e-ret-unlimited '{.status.runtime.pausedExpireTime}')" ]] \
		|| fail "Unlimited paused sandbox should have empty pausedExpireTime"
	info_json="$(fastctl get e2e-ret-unlimited -o json)"
	jq -e '(.sandbox.expires_at_unix_seconds // 0 | tonumber) == 0 and (.sandbox.paused_expires_at_unix_seconds // 0 | tonumber) == 0 and .sandbox.paused_retention.mode == 2' <<<"$info_json" >/dev/null \
		|| fail "Unlimited paused SandboxInfo mismatch: $info_json"
	pause_retention_cleanup_sandbox e2e-ret-unlimited
	pass "Unlimited mode pauses with no pausedExpireTime and suspended runtime TTL"
}

pause_retention_cross_expiry_and_new_ttl() {
	pause_retention_cleanup_sandbox e2e-ret-cross

	local orig_expire marker uid_before ckpt_id pet1 paused_json out rc
	orig_expire=$(( $(date +%s) + 95 ))
	fastctl run e2e-ret-cross --image "$SBX_IMAGE" --pool "$SBX_POOL" \
		--expires-at "$orig_expire" --paused-retention 10m >/dev/null
	pause_retention_wait_state e2e-ret-cross Ready 180

	uid_before="$(kubectl_get sandbox/e2e-ret-cross '{.metadata.uid}')"
	marker="ret-marker-$(date +%s)-$RANDOM"
	pause_retention_execd_file e2e-ret-cross write "$marker" >/dev/null
	pause_retention_execd_file e2e-ret-cross read | grep -q "$marker" \
		|| fail "failed to verify initial guest marker"

	# Pause before original runtime TTL expires.
	fastctl pause e2e-ret-cross >/dev/null
	pause_retention_wait_state e2e-ret-cross Paused 180

	ckpt_id="$(kubectl_get sandbox/e2e-ret-cross '{.status.runtime.checkpoint.checkpointID}')"
	pet1="$(kubectl_get sandbox/e2e-ret-cross '{.status.runtime.pausedExpireTime}')"
	[[ -n "$ckpt_id" && -n "$pet1" ]] || fail "paused sandbox missing checkpoint or pausedExpireTime"
	[[ "$(kubectl_get sandbox/e2e-ret-cross '{.status.conditions[?(@.type=="Suspended")].status}')" == "True" ]] \
		|| fail "Suspended condition != True"
	[[ -z "$(kubectl_get sandbox/e2e-ret-cross '{.status.placement.fastletName}')" ]] \
		|| fail "paused sandbox still holds placement"

	paused_json="$(fastctl get e2e-ret-cross -o json)"
	jq -e '(.sandbox.expires_at_unix_seconds // 0 | tonumber) == 0 and (.sandbox.paused_expires_at_unix_seconds // 0 | tonumber) > 0' <<<"$paused_json" >/dev/null \
		|| fail "paused SandboxInfo deadlines invalid: $paused_json"

	# Fence: FastPath UpdateSandbox must reject expireTime mutations while Paused.
	rc=0; out="$(fastctl update e2e-ret-cross --expire-time $(( $(date +%s) + 600 )) 2>&1)" || rc=$?
	[[ "$rc" -ne 0 ]] || fail "UpdateSandbox(expire-time) succeeded while Paused"

	# Wait past original runtime TTL AND restart controller to prove old TTL does not fire.
	local wait_past=$(( orig_expire + 6 - $(date +%s) ))
	if [[ "$wait_past" -gt 0 ]]; then
		log "verify-pause-retention: waiting ${wait_past}s past original runtime TTL ($orig_expire)"
		sleep "$wait_past"
	fi
	resolve_daemon_down
	port_forward_down
	kubectl -n "$NS" rollout restart deploy/fast-sandbox-controller >/dev/null
	wait_for "controller rollout ready after restart" 120 \
		kubectl -n "$NS" rollout status deploy/fast-sandbox-controller --timeout=10s
	port_forward_up
	resolve_daemon_up
	sleep 5

	[[ "$(kubectl_get sandbox/e2e-ret-cross '{.status.runtime.state}')" == "Paused" ]] \
		|| fail "sandbox did not stay Paused past original runtime TTL"
	[[ "$(kubectl_get sandbox/e2e-ret-cross '{.status.runtime.checkpoint.checkpointID}')" == "$ckpt_id" ]] \
		|| fail "checkpoint lost after controller restart"
	pass "original runtime TTL suspended while Paused (survived past $orig_expire + controller restart)"

	# Resume with a fresh short runtime TTL (+35s) and verify idempotent replay + guest state.
	local new_expire resuming_json marker_after
	new_expire=$(( $(date +%s) + 35 ))
	fastctl resume e2e-ret-cross --checkpoint-id "$ckpt_id" --expires-at "$new_expire" --request-id "req-ret-resume-1" >/dev/null
	resuming_json="$(fastctl get e2e-ret-cross -o json)"
	jq -e --argjson exp "$new_expire" '(.sandbox.expires_at_unix_seconds | tonumber) == $exp and (.sandbox.paused_expires_at_unix_seconds // 0 | tonumber) == 0' <<<"$resuming_json" >/dev/null \
		|| fail "SandboxInfo right after Resume wrong: $resuming_json"
	fastctl resume e2e-ret-cross --checkpoint-id "$ckpt_id" --expires-at "$new_expire" --request-id "req-ret-resume-1" >/dev/null

	pause_retention_wait_state e2e-ret-cross Ready 180
	[[ "$(kubectl_get sandbox/e2e-ret-cross '{.metadata.uid}')" == "$uid_before" ]] \
		|| fail "sandbox UID changed across resume"
	[[ -z "$(kubectl_get sandbox/e2e-ret-cross '{.status.runtime.pausedExpireTime}')" ]] \
		|| fail "pausedExpireTime not cleared after resume"
	[[ -z "$(kubectl_get sandbox/e2e-ret-cross '{.status.runtime.checkpoint.checkpointID}')" ]] \
		|| fail "checkpoint not cleared after resume"
	marker_after="$(pause_retention_execd_file e2e-ret-cross read)"
	grep -q "$marker" <<<"$marker_after" || fail "guest marker lost after resume: got '$marker_after'"
	pass "resumed with new runtime TTL ($new_expire), same UID, idempotent replay OK, guest marker intact"

	# Wait past the NEW runtime TTL and verify it actually fires -> Stopped (Expired).
	log "verify-pause-retention: waiting for new runtime TTL ($new_expire) to expire"
	pause_retention_wait_state e2e-ret-cross Stopped 60
	[[ "$(kubectl_get sandbox/e2e-ret-cross '{.status.conditions[?(@.type=="Ready")].status}')" == "False" ]] \
		|| fail "Ready condition not False after new TTL expiry"
	[[ "$(kubectl_get sandbox/e2e-ret-cross '{.status.conditions[?(@.type=="Ready")].reason}')" == "Expired" ]] \
		|| fail "Ready condition reason != Expired after new TTL expiry"
	[[ -z "$(kubectl_get sandbox/e2e-ret-cross '{.status.placement.fastletName}')" ]] \
		|| fail "placement not released after new TTL expiry"
	pause_retention_cleanup_sandbox e2e-ret-cross
	pass "new runtime TTL fired cleanly -> Stopped (Ready=False, Reason=Expired) and runtime released"
}

pause_retention_repause_and_default_resume() {
	pause_retention_cleanup_sandbox e2e-ret-repause

	local marker pet1 pet2 t_before def_exp delta marker_after
	fastctl run e2e-ret-repause --image "$SBX_IMAGE" --pool "$SBX_POOL" \
		--expires-at $(( $(date +%s) + 300 )) --paused-retention 10m >/dev/null
	pause_retention_wait_state e2e-ret-repause Ready 180

	marker="ret-repause-$(date +%s)-$RANDOM"
	pause_retention_execd_file e2e-ret-repause write "$marker" >/dev/null

	fastctl pause e2e-ret-repause >/dev/null
	pause_retention_wait_state e2e-ret-repause Paused 180
	pet1="$(kubectl_get sandbox/e2e-ret-repause '{.status.runtime.pausedExpireTime}')"
	[[ -n "$pet1" ]] || fail "first pause missing pausedExpireTime"

	fastctl resume e2e-ret-repause --expires-at $(( $(date +%s) + 300 )) >/dev/null
	pause_retention_wait_state e2e-ret-repause Ready 180
	pause_retention_prune_store || true
	sleep 2

	fastctl pause e2e-ret-repause >/dev/null
	pause_retention_wait_state e2e-ret-repause Paused 180
	pet2="$(kubectl_get sandbox/e2e-ret-repause '{.status.runtime.pausedExpireTime}')"
	[[ -n "$pet2" && "$pet2" != "$pet1" ]] || fail "re-pause did not advance pausedExpireTime ($pet1 -> $pet2)"
	pass "re-pause issued a fresh pausedExpireTime ($pet1 -> $pet2)"

	# Resume omitting --expires-at -> cluster default --default-resume-timeout (30m).
	t_before=$(date +%s)
	fastctl resume e2e-ret-repause >/dev/null
	def_exp="$(fastctl get e2e-ret-repause -o json | jq -r '.sandbox.expires_at_unix_seconds | tonumber')"
	delta=$(( def_exp - t_before ))
	[[ "$delta" -ge 1770 && "$delta" -le 1830 ]] \
		|| fail "expected ~1800s default resume timeout, got delta=${delta}s"
	pause_retention_wait_state e2e-ret-repause Ready 180
	marker_after="$(pause_retention_execd_file e2e-ret-repause read)"
	grep -q "$marker" <<<"$marker_after" || fail "guest marker lost after default-timeout resume"
	pause_retention_cleanup_sandbox e2e-ret-repause
	pass "resume omitting --expires-at applied --default-resume-timeout (delta=${delta}s) and restored guest state"
}

pause_retention_expiry_blocks_resume() {
	pause_retention_cleanup_sandbox e2e-ret-expire

	fastctl run e2e-ret-expire --image "$SBX_IMAGE" --pool "$SBX_POOL" \
		--expires-at $(( $(date +%s) + 600 )) --paused-retention 70s >/dev/null
	pause_retention_wait_state e2e-ret-expire Ready 180

	fastctl pause e2e-ret-expire >/dev/null
	pause_retention_wait_state e2e-ret-expire Paused 180
	log "verify-pause-retention: pausedExpireTime=$(kubectl_get sandbox/e2e-ret-expire '{.status.runtime.pausedExpireTime}'); waiting for paused retention expiration"

	pause_retention_wait_state e2e-ret-expire Stopped 90
	sleep 3
	[[ "$(kubectl_get sandbox/e2e-ret-expire '{.status.conditions[?(@.type=="Ready")].status}')" == "False" ]] \
		|| fail "Ready condition != False after paused retention expiry"
	[[ "$(kubectl_get sandbox/e2e-ret-expire '{.status.conditions[?(@.type=="Ready")].reason}')" == "Expired" ]] \
		|| fail "Ready condition reason != Expired after paused retention expiry"
	[[ -z "$(kubectl_get sandbox/e2e-ret-expire '{.status.runtime.checkpoint.checkpointID}')" ]] \
		|| fail "checkpoint not cleared on paused retention expiry"
	[[ -z "$(kubectl_get sandbox/e2e-ret-expire '{.status.runtime.pausedExpireTime}')" ]] \
		|| fail "pausedExpireTime not cleared on paused retention expiry"

	local out rc=0
	out="$(fastctl resume e2e-ret-expire 2>&1)" || rc=$?
	[[ "$rc" -ne 0 ]] || fail "ResumeSandbox succeeded after paused retention expiry"
	grep -qi "expired\|stopped\|FailedPrecondition" <<<"$out" \
		|| fail "unexpected ResumeSandbox error after paused retention expiry: $out"
	pause_retention_cleanup_sandbox e2e-ret-expire
	pass "paused retention expiry -> Stopped (Ready=False, Reason=Expired), checkpoint cleared, Resume rejected"
}

pause_retention_on_error() {
	pause_retention_cleanup_all || true
	failure_dump "verify-pause-retention" || true
	resolve_daemon_down || true
	port_forward_down || true
}

verify_pause_retention() {
	trap 'pause_retention_on_error' EXIT
	run_stage "pause-retention 1: images + store credentials" pause_retention_env_up
	port_forward_up
	resolve_daemon_up
	run_stage "pause-retention 2: default 90d, declarative 24h, Unlimited mode" pause_retention_defaults_and_declarative
	pause_retention_prune_store || true
	run_stage "pause-retention 3: pause suspends TTL -> resume sets new TTL -> new TTL fires" pause_retention_cross_expiry_and_new_ttl
	pause_retention_prune_store || true
	run_stage "pause-retention 4: re-pause resets window + default 30m resume timeout" pause_retention_repause_and_default_resume
	pause_retention_prune_store || true
	run_stage "pause-retention 5: paused retention expiry -> Stopped + Resume blocked" pause_retention_expiry_blocks_resume
	trap - EXIT
	pause_retention_cleanup_all
	pause_retention_prune_store || true
	resolve_daemon_down
	port_forward_down
	stage_summary
	highlight "== verify-pause-retention complete: dual-clock pause/resume TTL lifecycle green =="
}

# --- verify-all ----------------------------------------------------------------------------------
# verify_all runs every verification flow in one session, ordered by
# escalating invasiveness: each step owns its port-forward/daemon attach and
# teardown, the snapshot step rebuilds images and rolls the control plane,
# and the egress step recreates its pool and removes it again at the end.
# Fail-fast: the usual failure dump runs on the first failing step.
verify_all() {
	[[ -n "$(kubectl_get "sandboxtemplate/$SBX_TEMPLATE" '{.status.manifestRef}' 2>/dev/null)" ]] \
		|| die "no built golden image (run 'integration-env.sh up' first)"
	run_stage "verify-all 1/9: base delivery" verify
	run_stage "verify-all 2/9: ResourceAware native Firecracker" verify_resource_aware
	run_stage "verify-all 3/9: ResourceAware cgroup OOM isolation" verify_resource_aware_cgroup_oom
	run_stage "verify-all 4/9: P2P evidence" verify_p2p
	run_stage "verify-all 5/9: execd HTTP API battery" verify_execd_api
	run_stage "verify-all 6/9: live snapshot + restore" verify_snapshot
	run_stage "verify-all 7/9: cross-host pause/resume" verify_pause
	run_stage "verify-all 8/9: egress policy matrix" verify_egress
	run_stage "verify-all 9/9: relayed-policy lifecycle" verify_policy
	stage_summary
	highlight "== verify-all complete: base + ResourceAware Firecracker/cgroup OOM + p2p + execd-api + snapshot + pause + egress + policy green =="
}

# --- status --------------------------------------------------------------------------------------
status() {
	log "status: components"
	kubectl -n "$NS" get pods -o wide 2>/dev/null || true
	echo
	log "status: node readiness (agent-applied labels + FirecrackerReady condition)"
	kubectl get nodes -o custom-columns='NAME:.metadata.name,KVM:.metadata.labels.sandbox\.fast\.io/kvm,FC:.metadata.labels.fast-sandbox\.io/firecracker-node,READY:.status.conditions[?(@.type=="FirecrackerReady")].status,MESSAGE:.status.conditions[?(@.type=="FirecrackerReady")].message' 2>/dev/null || true
	echo
	log "status: SandboxTemplate"
	kubectl -n "$NS" get sandboxtemplate -o custom-columns='NAME:.metadata.name,PHASE:.status.phase,MANIFEST:.status.manifestRef' 2>/dev/null || true
	echo
	log "status: SandboxPool"
	kubectl -n "$NS" get sandboxpool -o custom-columns='NAME:.metadata.name,RUNTIME:.spec.runtime,WARM_IMAGES:.status.warmImages' 2>/dev/null || true
	echo
	log "status: Sandboxes"
	kubectl -n "$NS" get sandbox -o wide 2>/dev/null || true
	echo
	log "status: P2P (dart block_source/cache/peer/origin per node)"
	p2p_metrics_summary || true
	echo
	log "status: MinIO"
	docker ps --filter "name=$MINIO_CONTAINER" --format '{{.Names}} {{.Status}}' 2>/dev/null || true
	if kind get clusters 2>/dev/null | grep -x "$KIND_CLUSTER" >/dev/null; then
		log "kind cluster: $KIND_CLUSTER (up)"
	else
		log "kind cluster: down"
	fi
}

# p2p_metrics_summary prints the P2P block-source counters (DART's own
# dart_block_source_total metric) and member count
# per agent node — the stage-2 acceptance evidence (origin amplification:
# N nodes pulling the same image should show origin fetches ~once, peers
# serving the rest).
p2p_metrics_summary() {
	local pods pod node metrics
	pods="$(kubectl -n "$NS" get pods -l component=firecracker-runtime -o jsonpath='{.items[*].metadata.name}' 2>/dev/null || true)"
	[[ -n "$pods" ]] || { echo "  (no agent pods)"; return 0; }
	for pod in $pods; do
		node="$(kubectl -n "$NS" get pod "$pod" -o jsonpath='{.spec.nodeName}' 2>/dev/null)"
		metrics="$(kubectl exec -n "$NS" "$pod" -c firecracker-agent -- sh -c 'curl -fsS --noproxy "*" http://127.0.0.1:8147/metrics' 2>/dev/null || true)"
		echo "  $node:"
		if [[ -z "$metrics" ]]; then
			echo "    (P2P metrics unreachable)"
			continue
		fi
		printf '%s\n' "$metrics" | grep -E '^dart_block_source_total\{source="(cache|peer|origin)"\}' \
			| sed 's/^/    /' || true
	done
}

# --- down ---------------------------------------------------------------------------------------
down() {
	log "down: teardown"
	# Sweep this script's own host-side processes too: a forward or resolver
	# daemon leaked by an interrupted run holds the local ports and poisons
	# the next up (a stale listener silently answers probes meant for the
	# new forward — observed as persistent HTTP 400). The EXIT trap only
	# covers graceful exits; down must not assume it ran.
	pkill -f "kubectl -n $NS port-forward" 2>/dev/null || true
	pkill -f "gen-endpoint --daemon" 2>/dev/null || true
	sleep 0.2
	if kind get clusters 2>/dev/null | grep -x "$KIND_CLUSTER" >/dev/null; then
		kind delete cluster --name "$KIND_CLUSTER" > "$LOGS_DIR/kind-delete.log" 2>&1 || true
	fi
	[[ -z "$(kind get clusters 2>/dev/null | grep -x "$KIND_CLUSTER" || true)" ]] \
		|| fail "kind cluster $KIND_CLUSTER still exists after delete"
	docker rm -f "$MINIO_CONTAINER" >/dev/null 2>&1 || true
	[[ -z "$(docker ps -a --filter "name=$MINIO_CONTAINER" --format '{{.Names}}' || true)" ]] \
		|| fail "MinIO container still present"
	rm -f "$WORK/agent-registry.json" "$WORK/registry.json"
	rm -rf "$GEN_DIR"
	# Root-owned MinIO object store (written by the container); leaving it
	# behind pollutes the repo and breaks docker build contexts.
	sudo_ rm -rf "$MINIO_DATA"
	sysctl_restore
	stateroot_xfs_down
	# Purge the runtime cache the environment owns. The pull layer treats a
	# committed cache as FINAL (idempotent, never refreshed), so a rebuilt
	# SandboxTemplate would otherwise keep being ignored on the next up when
	# the StateRoot survives teardown (e.g. XFS_STATEROOT=0 plain directory).
	# The XFS loop-image case is already covered by stateroot_xfs_down.
	if [[ -d "$XFS_MOUNT_POINT/firecracker" ]]; then
		log "down: purging node runtime cache under $XFS_MOUNT_POINT/firecracker"
		sudo_ rm -rf "$XFS_MOUNT_POINT/firecracker/images" \
			"$XFS_MOUNT_POINT/firecracker/agent" \
			"$XFS_MOUNT_POINT/firecracker/jails" \
			"$XFS_MOUNT_POINT/firecracker/cache" 2>/dev/null || true
	fi
	if docker network ls --format '{{.Name}}' | grep -qx 'kind'; then
		log "note: docker network 'kind' remains (kind-wide, reused on next up)"
	fi
	pass "host cleanup complete"
}

# --- main ------------------------------------------------------------------------------------------
# env_summary prints the reachable facts of the environment for hand-off.
env_summary() {
	highlight "== environment summary =="
	printf '  %-20s %s\n' "MinIO endpoint" "$MINIO_ENDPOINT"
	printf '  %-20s %s (execd=%s)\n' "image" "$SBX_IMAGE" "$EXECD"
	printf '  %-20s %s\n' "manifestRef" "$(kubectl_get "sandboxtemplate/$SBX_TEMPLATE" '{.status.manifestRef}' 2>/dev/null || true)"
	printf '  %-20s %s\n' "template phase" "$(kubectl_get "sandboxtemplate/$SBX_TEMPLATE" '{.status.phase}' 2>/dev/null || true)"
	printf '  %-20s %s\n' "fastlet pod" "$(kubectl -n "$NS" get pods -l app=sandbox-fastlet -o jsonpath='{.items[0].metadata.name}' 2>/dev/null || true)"
	printf '  %-20s %s\n' "warmImages" "$(kubectl -n "$NS" get sandboxpool "$SBX_POOL" -o jsonpath='{.status.warmImages[*].image}' 2>/dev/null || true)"
	printf '  %-20s %s\n' "StateRoot fs" "$(findmnt -no FSTYPE "$XFS_MOUNT_POINT" 2>/dev/null || echo 'ext4 (full copy per sandbox)')"
	printf '  %-20s %s\n' "logs" "$LOGS_DIR"
}

usage() {
	cat <<'EOF'
usage: integration-env.sh [--cleanup|--auto-clean] {up|down|status|verify|verify-resource-aware|verify-cgroup-oom|verify-all}

  up       build the whole environment (tasks 1-9) and report status
  down     teardown: kind cluster + MinIO container + credentials + sysctl
  status   component / template / pool / sandbox health
  verify   create 2 sandboxes, probe execd /ping, then a max-concurrency
           batch (CONCURRENCY=5 at pool capacity), delete all, assert cleanup
  verify-resource-aware
           create a temporary ResourceAware direct-Firecracker Pool, verify
           the derived runtime-owner envelope, launch a real VM, probe execd,
           and match its resolved request to the Fastlet heartbeat ledger
  verify-cgroup-oom
           exercise injected and real guest-driven VM pool OOM, check that the
           same Fastlet creates and deletes a replacement, then verify restart
           ledger recovery and removal of the Pod-owned cgroup tree
  verify-snapshot
           live sandbox snapshot E2E on the egress pool: a deny-policy
           source sandbox (allow control proves the plane serves) ->
           fastpath CreateSandboxSnapshot -> CR -> fastlet -> firecracker
           pause/dump/resume -> runtime-agent publish to MinIO (manifest
           location printed, policy asserted recorded verbatim) ->
           validate the artifact set -> restore from image=<templateName>
           (policy auto-applied from the manifest and verified effective;
           an explicit-allow restore verifies override) -> /ping; records
           key timings and collects component logs into
           logs/snapshot-e2e-<ts>/ (env: SNAPSHOT_*,
           SNAPSHOT_SKIP_IMAGE_REBUILD=1 skips the image refresh; requires
           opensandbox/egress:latest in local docker)
  verify-pause
           cross-host pause/resume E2E on the standard firecracker pool:
           sandbox with an in-guest marker + uptime -> PauseSandbox -> the
           checkpoint is published to MinIO and the runtime + placement are
           released (CR survives as the resume ticket) -> reentrancy/fence
           matrix (replayed pause/resume, stale checkpoint id, create and
           snapshot against a paused Sandbox) -> the pausing Fastlet Pod is
           deleted -> ResumeSandbox pulls the checkpoint from the store on
           the replacement Pod, restores guest memory (uptime + marker
           survive) and clears the one-shot checkpoint -> /ping; records
           pause/resume phase latencies, the driver dump/publish and restore
           breakdown, the total offline window, and collects component logs
           into logs/pause-e2e-<ts>/ (env: PAUSE_SANDBOX, PAUSE_TIMEOUT_S,
           PAUSE_MAX_ATTEMPTS, PAUSE_SKIP_IMAGE_REBUILD=1; the source
           carries a deny egress policy recorded in the checkpoint manifest
           and re-applied on resume, so it requires
           opensandbox/egress:latest in local docker like verify-snapshot)
  verify-pause-retention
           dual-clock paused retention E2E (issue #381): default 90d
           materialization, declarative 24h pausedRetention,
           Unlimited mode, Pause suspending runtime TTL across original
           expiry + controller restart, Resume committing a new short TTL
           and verifying the new TTL fires to Stopped/Expired, re-pause
           window reset + omitted --expires-at default 30m timeout, and
           paused retention expiration blocking Resume (no egress image
           required; env: PAUSE_SKIP_IMAGE_REBUILD=1)
  verify-p2p
           DART data-plane evidence (stage 2): presigned URL -> node-local
           DART -> origin (cold) -> block cache (warm, origin delta 0);
           cross-node peer hits need a 2-worker cluster (guide §8)
  verify-execd-api
           execd HTTP API usability battery in the Firecracker guest
           (OpenSandbox #1695): /ping, POST /command SSE (echo/pipe/sleep/
           false/missing command classes), malformed-JSON 400, plus
           no-proxy slot-netns controls; verdict: hang reproduced or not;
           auto-captures the guest console (execd logs from firecracker.log)
           before teardown
   verify-egress
            egress Actions-channel integration: pool apply, protocol
            cross-verification, SET_BINDING -> hooks -> REMOVE_BINDING
            lifecycle, restart replay, teardown (requires the egress image)
   verify-policy
            relayed-policy lifecycle (issue #129): create with a bootstrap
            deny binding -> handler-relay PUT /policy/{uid} (allow) through
            the full InvokeHandlerAction chain -> GET revision -> pause
            (POLICY_EXPORT: the checkpoint bundle carries the RELAYED
            policy and the manifest binding records it) -> resume
            (POLICY_IMPORT before data-plane-ready; the relayed policy —
            not the CRD bootstrap — is enforced) -> egress worker restart
            (the relayed policy survives the SET_BINDING replay) ->
            template snapshot (dual-track dump recording) -> clone-create
            auto-applies the dump-recorded binding; evidence into
            logs/policy-e2e-<ts>/ (env: POLICY_SANDBOX, POLICY_TIMEOUT_S,
            POLICY_SKIP_IMAGE_REBUILD=1; requires opensandbox/egress:latest
            in local docker)
   verify-all
            run every verify flow in one session, ordered base -> p2p ->
            execd-api -> snapshot -> pause -> egress -> policy; fail-fast
            with the usual log dumps and a final stage-timings table

  --cleanup     down after an interrupted run (same recovery as down)
  --auto-clean  on up failure, run down automatically before dumping logs
EOF
	exit 1
}

for arg in "$@"; do
	case "$arg" in
		--cleanup) ACTION="down" ;;
		--auto-clean) AUTO_CLEAN=1 ;;
		up|down|status|verify|verify-resource-aware|verify-cgroup-oom|verify-all|verify-snapshot|verify-pause|verify-pause-retention|verify-p2p|verify-execd-api|verify-egress|verify-policy) ACTION="$arg" ;;
		*) usage ;;
	esac
done
[[ -n "$ACTION" ]] || usage

mkdir -p "$WORK" "$LOGS_DIR"

# Before any go/make/docker invocation, and after $WORK exists so log() works.
inherit_go_env
# Keep root's Go/TMP caches on the heavy-data disk (default /data/cache/*).
redirect_go_env

# Route the builder's implicit Docker Hub images through REGISTRY_MIRROR.
apply_registry_mirror

case "$ACTION" in
	up)
		exec > >(tee -a "$WORK/run.log") 2>&1
		log "=== integration-env up ($(date -u +%FT%TZ)) ==="
		{
			echo "environment snapshot ($(date -u +%FT%TZ))"
			command -v kind >/dev/null && kind --version
			kubectl version --client 2>/dev/null | head -1
			go version
			docker --version
			echo "minio=$MINIO_IMAGE minioPort=$MINIO_PORT bucket=$MINIO_BUCKET"
			echo "fcVersion=$FC_VERSION sbxImage=$SBX_IMAGE execd=$EXECD warmImages=$WARM_IMAGES"
			echo "images: controller=$IMG_CONTROLLER agent=$IMG_AGENT builder=$IMG_BUILDER"
		} > "$LOGS_DIR/environment.txt" 2>&1 || true
		if [[ -n "$(kind get clusters 2>/dev/null | grep -x "$KIND_CLUSTER" || true)" ]] \
			|| docker ps -a --format '{{.Names}}' | grep -qx "$MINIO_CONTAINER"; then
			if [[ "$SKIP_LEFTOVER_CLEAN" == 1 ]]; then
				log "leftover resources detected; aborting (SKIP_LEFTOVER_CLEAN=1). Run 'integration-env.sh down' first"
				exit 1
			fi
			log "leftover resources detected; cleaning and rebuilding"
			down
		fi
		trap 'on_error up' ERR
		ensure_docker_data_root
		run_stage "task 1: preflight + tooling" preflight
		run_stage "task 1: sysctl (fs.inotify)" sysctl_set
		run_stage "task 1: build images (7)" build_images
		run_stage "task 1: XFS StateRoot (reflink)" stateroot_xfs_up
		run_stage "task 2: kind cluster (KVM passthrough)" kind_up
		run_stage "task 3: MinIO + bucket" minio_up
		run_stage "task 3: MinIO endpoint (kind network)" resolve_minio_endpoint
		run_stage "task 4: CRDs + controller" controller_up
		run_stage "task 3: credentials (publish/pull)" credentials_up
		run_stage "task 5: firecracker node assets + runtime DaemonSet" agent_up
		run_stage "task 7: SandboxTemplate build" template_up
		run_stage "task 8: SandboxPool + warmImages" pool_up
		trap - ERR
		stage_summary
		env_summary
		highlight "== up complete: run 'integration-env.sh verify' (or 'status') =="
		;;
	verify)
		trap 'on_error verify' ERR
		verify
		trap - ERR
		;;
	verify-resource-aware)
		trap 'on_error verify-resource-aware' ERR
		verify_resource_aware
		trap - ERR
		;;
	verify-cgroup-oom)
		trap 'on_error verify-cgroup-oom' ERR
		verify_resource_aware_cgroup_oom
		trap - ERR
		;;
	verify-snapshot)
		set -o errtrace
		trap 'snapshot_on_error' ERR
		verify_snapshot
		trap - ERR
		;;
	verify-pause)
		set -o errtrace
		trap 'pause_on_error' ERR
		verify_pause
		trap - ERR
		;;
	verify-pause-retention)
		set -o errtrace
		trap 'pause_retention_on_error' ERR
		verify_pause_retention
		trap - ERR
		;;
	verify-p2p)
		trap 'on_error verify-p2p' ERR
		verify_p2p
		trap - ERR
		;;
	verify-execd-api)
		trap 'on_error verify-execd-api' ERR
		verify_execd_api
		trap - ERR
		;;
	verify-egress)
		trap 'on_error verify_egress' ERR
		verify_egress
		trap - ERR
		;;
	verify-policy)
		set -o errtrace
		trap 'policy_on_error' ERR
		verify_policy
		trap - ERR
		;;
	verify-all)
		set -o errtrace
		trap 'on_error verify-all' ERR
		verify_all
		trap - ERR
		;;
	status)
		status
		;;
	down)
		down
		;;
esac
