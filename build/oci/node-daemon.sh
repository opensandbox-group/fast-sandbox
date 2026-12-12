#!/bin/sh
# Run one ublkd per node; Fastlet connects directly to the shared Unix socket.
set -eu
state_root=${FAST_SANDBOX_STATE_ROOT:-/var/lib/fast-sandbox/firecracker}
socket_dir=/run/fast-sandbox/overlaybd
tools=/opt/fast-sandbox/oci/current/bin
cache="$state_root/overlaybd/cache"
daemon_dir="$state_root/overlaybd/daemon"
recovery_state_dir="$daemon_dir/state"
legacy_daemon_dir="$cache/daemon"
download_enable=${OVERLAYBD_DOWNLOAD_ENABLE-false}
download_delay=${OVERLAYBD_DOWNLOAD_DELAY-300}
download_max_mbps=${OVERLAYBD_DOWNLOAD_MAX_MBPS-100}
cache_size=${OVERLAYBD_CACHE_SIZE_GB:-16}
case "$download_enable" in
  true|false) ;;
  *) echo 'OVERLAYBD_DOWNLOAD_ENABLE must be true or false' >&2; exit 1 ;;
esac
validate_uint() {
  case "$2" in
    0) return ;;
    ''|0*|*[!0-9]*) ;;
    *) if [ "$2" -le "$3" ] 2>/dev/null; then return; fi ;;
  esac
  echo "$1 must be an integer between 0 and $3 without leading zeros" >&2
  exit 1
}
validate_uint OVERLAYBD_DOWNLOAD_DELAY "$download_delay" 2147483647
validate_uint OVERLAYBD_DOWNLOAD_MAX_MBPS "$download_max_mbps" 2147483647
validate_uint OVERLAYBD_CACHE_SIZE_GB "$cache_size" 4294967295
mkdir -p "$socket_dir" "$cache" "$daemon_dir"
chmod 0700 "$socket_dir" "$daemon_dir"
exec 9>"$socket_dir/daemon.lock"
flock -n 9 || { echo 'another node ublkd owns the socket/cache' >&2; exit 1; }
rm -f "$socket_dir/ublkd.sock.qualification.json" "$socket_dir/ublkd.sock" "$socket_dir"/ublkd.*.sock
boot_id=$(od -An -tx1 -N6 /dev/urandom | tr -d ' \n')
if [ -z "$boot_id" ]; then
  echo 'failed to generate ublkd boot id' >&2
  exit 1
fi
boot_sock_name="ublkd.${boot_id}.sock"
boot_sock="$socket_dir/$boot_sock_name"
ln -s "$boot_sock_name" "$socket_dir/ublkd.sock"
jq -n --arg cache "$cache" --arg credentials "$socket_dir/cred.json" \
  --argjson cacheSize "$cache_size" --argjson downloadEnable "$download_enable" \
  --argjson downloadDelay "$download_delay" --argjson downloadMaxMBps "$download_max_mbps" '
{
  "logConfig": {"logLevel": 1, "logPath": "/dev/stdout"},
  "cacheConfig": {"cacheType": "file", "cacheDir": $cache, "cacheSizeGB": $cacheSize},
  "gzipCacheConfig": {"enable": false},
  "credentialConfig": {"mode": "file", "path": $credentials},
  "ioEngine": 0, "workpoolSize": 8,
  "download": {"enable": $downloadEnable, "delay": $downloadDelay, "maxMBps": $downloadMaxMBps},
  "p2pConfig": {"enable": false},
  "exporterConfig": {"enable": true, "uriPrefix": "/metrics", "port": 9863, "updateInterval": 1000000},
  "registryFsVersion": "v2", "serviceConfig": {"enable": false}
}' > "$socket_dir/service.json"
# LOW=0 disables the warm pool; otherwise SIZE_GB is required. All three values must be nonnegative integers.
pool_low=${OVERLAYBD_POOL_LOW:-0}
pool_high=${OVERLAYBD_POOL_HIGH:-$pool_low}
pool_size=${OVERLAYBD_POOL_SIZE_GB:-0}
if ! { [ "$pool_low" -ge 0 ] && [ "$pool_high" -ge 0 ] && [ "$pool_size" -ge 0 ]; } 2>/dev/null; then
  echo 'pool values must be non-negative integers' >&2
  exit 1
elif [ "$pool_low" != 0 ] && [ "$pool_size" = 0 ]; then
  echo 'OVERLAYBD_POOL_SIZE_GB must be set when pool-low > 0' >&2
  exit 1
fi
recovery_mode=${OVERLAYBD_RECOVERY_MODE:-auto}
case "$recovery_mode" in
  off|auto|manual) ;;
  *) echo 'OVERLAYBD_RECOVERY_MODE must be off, auto, or manual' >&2; exit 1 ;;
esac
recovery_timeout=${OVERLAYBD_RECOVERY_TIMEOUT:-60}
case "$recovery_timeout" in
  ''|0*|*[!0-9]*)
    echo 'OVERLAYBD_RECOVERY_TIMEOUT must be an integer between 1 and 600 without leading zeros' >&2
    exit 1
    ;;
esac
if ! { [ "$recovery_timeout" -ge 1 ] && [ "$recovery_timeout" -le 600 ]; } 2>/dev/null; then
  echo 'OVERLAYBD_RECOVERY_TIMEOUT must be an integer between 1 and 600 without leading zeros' >&2
  exit 1
fi
# With recovery enabled, overlaybd-ublkd completes startup recovery and pool
# prewarm before binding ublkd.sock; scale the attestation wait accordingly so
# RootfsOnly qualification does not time out during recovery.
socket_wait_attempts=100
if [ "$recovery_mode" != off ]; then
  socket_wait_attempts=$(( (recovery_timeout + 30) * 10 ))
fi
# Persist daemon recovery metadata outside $cache so wiping the block cache
# across restarts preserves ublksrv_flags ownership and active device state
# while sibling nodes sharing /dev/ublk-control (e.g. Kind) never collide.
# Migrate legacy $cache/daemon/{state,instance-id} once for live upgrades.
if [ ! -e "$recovery_state_dir" ] && [ -d "$legacy_daemon_dir/state" ]; then
  mv "$legacy_daemon_dir/state" "$recovery_state_dir"
fi
mkdir -p "$recovery_state_dir"
chmod 0700 "$recovery_state_dir"

instance_id_file="$daemon_dir/instance-id"
legacy_instance_id_file="$legacy_daemon_dir/instance-id"
if [ ! -s "$instance_id_file" ] && [ -s "$legacy_instance_id_file" ]; then
  legacy_tag=
  IFS= read -r legacy_tag < "$legacy_instance_id_file" || true
  if [ -n "$legacy_tag" ]; then
    tmp_id="${instance_id_file}.tmp.$$"
    printf '%s\n' "$legacy_tag" > "$tmp_id"
    chmod 0600 "$tmp_id"
    mv "$tmp_id" "$instance_id_file"
  fi
  rm -f "$legacy_instance_id_file"
fi

instance_tag=${OVERLAYBD_INSTANCE_TAG:-}
if [ -z "$instance_tag" ]; then
  if [ -s "$instance_id_file" ]; then
    IFS= read -r instance_tag < "$instance_id_file" || true
  fi
  if [ -z "$instance_tag" ]; then
    node_part=${NODE_NAME:-$(uname -n 2>/dev/null || echo node)}
    rand_part=$(cat /proc/sys/kernel/random/uuid 2>/dev/null || od -An -tx1 -N16 /dev/urandom | tr -d ' \n')
    instance_tag="${node_part}:${daemon_dir}:${rand_part}"
    tmp_id="${instance_id_file}.tmp.$$"
    printf '%s\n' "$instance_tag" > "$tmp_id"
    chmod 0600 "$tmp_id"
    mv "$tmp_id" "$instance_id_file"
  fi
fi
"$tools/overlaybd-ublkd" --socket-path "$boot_sock" \
     --service-config "$socket_dir/service.json" --cache-dir "$cache" \
     --state-dir "$recovery_state_dir" \
     --pool-low "$pool_low" \
     --pool-high "$pool_high" \
     --pool-size-gb "$pool_size" \
     --recovery "$recovery_mode" \
     --recovery-timeout "$recovery_timeout" \
     --instance-tag "$instance_tag" &
daemon_pid=$!
cleanup() {
  rm -f "$socket_dir/ublkd.sock.qualification.json" "$socket_dir/ublkd.sock"
  kill "$daemon_pid" 2>/dev/null || true
  wait "$daemon_pid" 2>/dev/null || true
  rm -f "$boot_sock"
}
trap cleanup EXIT
trap 'exit 143' TERM
trap 'exit 130' INT
# Always attempt attestation, but do not make Full storage availability depend
# on RootfsOnly qualification. Missing records fail closed in Fastlet.
attest_backend() {
  attempts=0
  until [ -S "$socket_dir/ublkd.sock" ]; do
    kill -0 "$daemon_pid" 2>/dev/null || return 1
    attempts=$((attempts + 1))
    [ "$attempts" -lt "$socket_wait_attempts" ] || return 1
    sleep 0.1
  done
  # bind() exposes the path before listen(); retry transient startup failures.
  attempts=0
  until "$tools/fsb-vm" --ublkd-socket "$socket_dir/ublkd.sock" qualify-backend; do
    rm -f "$socket_dir/ublkd.sock.qualification.json"
    attempts=$((attempts + 1))
    [ "$attempts" -lt 3 ] || return 1
    kill -0 "$daemon_pid" 2>/dev/null || return 1
    sleep 0.2
  done
}
if ! attest_backend; then
  # Also revoke any partial record written by a failed attestation command.
  rm -f "$socket_dir/ublkd.sock.qualification.json"
  echo 'WARNING: RootfsOnly qualification unavailable; continuing without an attestation record' >&2
fi
# Preserve supervision and the real daemon exit status even without a record.
wait "$daemon_pid"
