#!/usr/bin/env bash
set -euo pipefail

die() { printf 'Dragonball KVM preflight: %s\n' "$*" >&2; exit 1; }

[[ $(uname -sm) == 'Linux x86_64' ]] || die 'Linux x86_64 is required'
[[ $EUID == 0 ]] || die 'run as root on a dedicated test node or a privileged test container'
[[ -c /dev/kvm && -r /dev/kvm && -w /dev/kvm ]] || die '/dev/kvm must be accessible'
[[ -c /dev/net/tun && -r /dev/net/tun && -w /dev/net/tun ]] || die '/dev/net/tun must be accessible'
[[ -c /dev/loop-control ]] || die '/dev/loop-control is required for offline Infra delivery'

for tool in go git sha256sum realpath tar install unshare mount umount mknod losetup ip iptables iptables-restore sysctl; do
    command -v "$tool" >/dev/null || die "missing command $tool"
done
repo=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)
cd "$repo"

: "${DB_LAUNCHER:?set DB_LAUNCHER to the Linux launcher}"
: "${DB_KERNEL:?set DB_KERNEL to the x86_64 ELF kernel}"
: "${DB_ROOTFS:?set DB_ROOTFS to the guest ext4 image}"
: "${DB_EXECD:?set DB_EXECD to the Linux x86_64 Execd executable}"
: "${DB_ASSETS_SHA256:?set DB_ASSETS_SHA256 to the pinned checksum manifest}"

declare -A values=([launcher]="$DB_LAUNCHER" [kernel]="$DB_KERNEL" [rootfs]="$DB_ROOTFS" [execd]="$DB_EXECD")
declare -A digests=()
while read -r hash role extra || [[ -n ${hash:-} ]]; do
    [[ $hash =~ ^[0-9a-f]{64}$ && $role =~ ^(launcher|kernel|rootfs|execd)$ && -z $extra ]] ||
        die 'checksum manifest requires one SHA-256 and asset role per line'
    [[ ! ${digests[$role]+present} ]] || die "duplicate checksum role $role"
    digests[$role]=$hash
done < "$DB_ASSETS_SHA256"
for role in launcher kernel rootfs execd; do
    [[ ${digests[$role]+present} ]] || die "checksum is missing for $role"
    values[$role]=$(realpath -e -- "${values[$role]}") || die "asset $role is missing"
    [[ -f ${values[$role]} && -r ${values[$role]} ]] || die "asset $role is not a readable regular file"
    sum=$(sha256sum < "${values[$role]}")
    [[ ${sum%% *} == "${digests[$role]}" ]] || die "SHA-256 mismatch for $role"
    printf '%s %s %s\n' "${digests[$role]}" "$role" "${values[$role]}"
done
[[ -x ${values[launcher]} && -x ${values[execd]} ]] || die 'launcher and Execd must be executable'
export DB_LAUNCHER="${values[launcher]}" DB_KERNEL="${values[kernel]}" DB_ROOTFS="${values[rootfs]}" DB_EXECD="${values[execd]}"
export DB_KVM_KERNEL_SHA256="${digests[kernel]}" DB_KVM_ROOTFS_SHA256="${digests[rootfs]}"

DB_KVM_CGROUP_ROOT=$(realpath -e -- "${DB_KVM_CGROUP_ROOT:-/sys/fs/cgroup}") || die 'cgroup root does not exist'
[[ $(stat -fc %T "$DB_KVM_CGROUP_ROOT") == cgroup2fs && -w $DB_KVM_CGROUP_ROOT ]] ||
    die "a writable cgroup v2 parent is required at $DB_KVM_CGROUP_ROOT"
for controller in cpu memory pids; do
    grep -qw "$controller" "$DB_KVM_CGROUP_ROOT/cgroup.subtree_control" ||
        die "delegate $controller in $DB_KVM_CGROUP_ROOT/cgroup.subtree_control before running"
done

DB_KVM_STATE=$(mktemp -d /tmp/fsb-db-XXXXXXXX)
DB_KVM_POD_UID="${DB_KVM_STATE##*/}"
export DB_KVM_STATE DB_KVM_POD_UID DB_KVM_CGROUP_ROOT
pod_group="$DB_KVM_CGROUP_ROOT/pod$DB_KVM_POD_UID"
if ! mkdir -- "$pod_group"; then
    die "cannot create the lab Pod cgroup $pod_group"
fi
cleanup() {
    local rc=$?
    trap - EXIT
    if [[ -w $pod_group/cgroup.kill ]]; then
        printf '1\n' > "$pod_group/cgroup.kill" || rc=1
    fi
    if ! find "$pod_group" -depth -type d -exec rmdir -- {} \;; then
        rc=1
    fi
    if [[ -d $pod_group ]]; then
        printf 'Lab cgroup cleanup incomplete: %s\n' "$pod_group" >&2
        rc=1
    fi
    printf 'Dragonball test logs and artifacts: %s\n' "$DB_KVM_STATE"
    exit "$rc"
}
trap cleanup EXIT

printf 'Fast Sandbox HEAD %s\n' "$(git rev-parse HEAD)"
uname -a
go version
"$DB_LAUNCHER" --version

install -m 0755 "$DB_EXECD" "$DB_KVM_STATE/execd"
tar -czf "$DB_KVM_STATE/execd.tar.gz" -C "$DB_KVM_STATE" execd
sum=$(sha256sum < "$DB_KVM_STATE/execd.tar.gz")
export DB_KVM_ARCHIVE_SHA256="${sum%% *}"
CGO_ENABLED=0 go build -o "$DB_KVM_STATE/sandbox-init" ./cmd/sandbox-init
go test -c -tags dragonball_kvm -o "$DB_KVM_STATE/lab.test" ./internal/runtime/dragonball

# Keep iptables, bridges and named network namespace mounts inside the lab.
unshare --mount --net --pid --fork --kill-child --mount-proc --propagation private bash -euc '
    mkdir -p /run/netns
    mount -t tmpfs tmpfs /run/netns
    ip link set lo up
    exec "$DB_KVM_STATE/lab.test" -test.v -test.count=1 -test.timeout=5m -test.run "^TestDragonballColdBootKVM$"
' 2>&1 | tee "$DB_KVM_STATE/test.log"
