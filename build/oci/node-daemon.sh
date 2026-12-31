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
cache_size_gb=${OVERLAYBD_CACHE_SIZE_GB:-16}
case "$cache_size_gb" in
  ''|0*|*[!0-9]*)
    echo 'OVERLAYBD_CACHE_SIZE_GB must be a positive integer' >&2
    exit 1
    ;;
esac
if ! [ "$cache_size_gb" -le 4294967295 ] 2>/dev/null; then
  echo 'OVERLAYBD_CACHE_SIZE_GB must be a positive integer' >&2
  exit 1
fi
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
cache_refill_size=${OVERLAYBD_CACHE_REFILL_SIZE:-1048576}
# Photon's full_file_cache requires refillSize to be a 4 KiB-aligned power of two.
case "$cache_refill_size" in
  4096|8192|16384|32768|65536|131072|262144|524288|1048576|2097152|4194304|8388608|16777216|33554432|67108864) ;;
  *)
    echo 'OVERLAYBD_CACHE_REFILL_SIZE must be a power of two between 4096 and 67108864' >&2
    exit 1
    ;;
esac
log_path=${OVERLAYBD_LOG_PATH:-/dev/stdout}
case "$log_path" in
  /*) ;;
  *)
    echo 'OVERLAYBD_LOG_PATH must be an absolute file path' >&2
    exit 1
    ;;
esac
case "$log_path" in
  */|*/..|*/../*|*[![:alnum:]._/+-]*)
    echo 'OVERLAYBD_LOG_PATH must be a clean absolute file path without spaces, quotes, or .. segments' >&2
    exit 1
    ;;
esac
log_level=${OVERLAYBD_LOG_LEVEL:-1}
case "$log_level" in
  0|1|2|3|4|5) ;;
  *)
    echo 'OVERLAYBD_LOG_LEVEL must be an integer between 0 and 5' >&2
    exit 1
    ;;
esac
# OverlayBD multiplies logSizeMB by 1024*1024 into a uint32_t; cap at 2047 MiB
# to prevent 32-bit overflow.
log_size_mb=${OVERLAYBD_LOG_SIZE_MB:-10}
case "$log_size_mb" in
  ''|0*|*[!0-9]*)
    echo 'OVERLAYBD_LOG_SIZE_MB must be an integer between 1 and 2047' >&2
    exit 1
    ;;
esac
if [ "${#log_size_mb}" -gt 4 ] || [ "$log_size_mb" -lt 1 ] || [ "$log_size_mb" -gt 2047 ]; then
  echo 'OVERLAYBD_LOG_SIZE_MB must be an integer between 1 and 2047' >&2
  exit 1
fi
log_rotate_num=${OVERLAYBD_LOG_ROTATE_NUM:-3}
case "$log_rotate_num" in
  ''|0*|*[!0-9]*)
    echo 'OVERLAYBD_LOG_ROTATE_NUM must be an integer between 1 and 100' >&2
    exit 1
    ;;
esac
if [ "${#log_rotate_num}" -gt 3 ] || [ "$log_rotate_num" -lt 1 ] || [ "$log_rotate_num" -gt 100 ]; then
  echo 'OVERLAYBD_LOG_ROTATE_NUM must be an integer between 1 and 100' >&2
  exit 1
fi
if [ "$log_path" != "/dev/stdout" ] && [ "$log_path" != "/dev/stderr" ]; then
  mkdir -p "$(dirname -- "$log_path")"
fi
jq -n --arg cache "$cache" --arg credentials "$socket_dir/cred.json" \
  --arg logPath "$log_path" --argjson logLevel "$log_level" \
  --argjson logSizeMB "$log_size_mb" --argjson logRotateNum "$log_rotate_num" \
  --argjson refillSize "$cache_refill_size" \
  --argjson cacheSize "$cache_size_gb" --argjson downloadEnable "$download_enable" \
  --argjson downloadDelay "$download_delay" --argjson downloadMaxMBps "$download_max_mbps" '
{
  "logConfig": {"logLevel": $logLevel, "logPath": $logPath, "logSizeMB": $logSizeMB, "logRotateNum": $logRotateNum},
  "cacheConfig": {"cacheType": "file", "cacheDir": $cache, "cacheSizeGB": $cacheSize, "refillSize": $refillSize},
  "gzipCacheConfig": {"enable": false},
  "credentialConfig": {"mode": "file", "path": $credentials},
  "ioEngine": 0, "workpoolSize": 8,
  "download": {"enable": $downloadEnable, "delay": $downloadDelay, "maxMBps": $downloadMaxMBps},
  "p2pConfig": {"enable": false},
  "exporterConfig": {"enable": true, "uriPrefix": "/metrics", "port": 9863, "updateInterval": 1000000},
  "registryFsVersion": "v2", "serviceConfig": {"enable": false}
}' > "$socket_dir/service.json"
# LOW=0 and HIGH=0 disable the warm pool; otherwise SIZE_GB is required and HIGH >= LOW. All three values must be non-negative integers.
pool_low=${OVERLAYBD_POOL_LOW:-0}
pool_high=${OVERLAYBD_POOL_HIGH:-$pool_low}
pool_size=${OVERLAYBD_POOL_SIZE_GB:-0}
for pool_val in "$pool_low" "$pool_high" "$pool_size"; do
  case "$pool_val" in
    ''|*[!0-9]*)
      echo 'pool values must be non-negative integers' >&2
      exit 1
      ;;
  esac
done
if ! { [ "$pool_low" -ge 0 ] && [ "$pool_high" -ge 0 ] && [ "$pool_size" -ge 0 ]; } 2>/dev/null; then
  echo 'pool values must be non-negative integers' >&2
  exit 1
elif [ "$pool_high" -lt "$pool_low" ]; then
  echo 'OVERLAYBD_POOL_HIGH must be greater than or equal to OVERLAYBD_POOL_LOW' >&2
  exit 1
elif [ "$pool_high" -gt 0 ] && [ "$pool_size" -eq 0 ]; then
  echo 'OVERLAYBD_POOL_SIZE_GB must be greater than 0 when pool-high > 0' >&2
  exit 1
fi
recovery_mode=${OVERLAYBD_RECOVERY_MODE:-auto}
case "$recovery_mode" in
  off|auto) ;;
  *) echo 'OVERLAYBD_RECOVERY_MODE must be off or auto' >&2; exit 1 ;;
esac
# With recovery enabled, overlaybd-ublkd completes startup recovery (60s window)
# and pool prewarm before binding ublkd.sock; wait 90s (60s + 30s headroom) so
# RootfsOnly qualification does not time out during recovery.
socket_wait_attempts=100
if [ "$recovery_mode" = auto ]; then
  socket_wait_attempts=900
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
     --recovery-timeout 60 \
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
# Clear any preStop drain marker once ublkd is listening and attested.
rm -f "$socket_dir/draining"
# Preserve supervision and the real daemon exit status even without a record.
wait "$daemon_pid"
