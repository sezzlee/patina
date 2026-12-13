#!/usr/bin/env bash
set -euo pipefail

if [[ $# == 0 || $1 == --plan ]]; then
  cat <<'PLAN'
Check /dev/kvm, host capacity, and the proposed UID, groups, paths and sockets.
See README.md. Stage a fresh Patina deployment with:
  sudo bash install.sh --apply /path/to/patina-launcher /path/to/template.tar
Verify Rust daemon isolation before initializing its network policy or loading
the template. Record its socket and template digest in launcher.env. Qualify
policy and lifecycle on Linux before enabling the Rust launcher.
PLAN
  exit 0
fi

fail() { printf '%s\n' "$*" >&2; exit 1; }
[[ $# == 3 && $1 == --apply ]] || fail "Use --plan or --apply LAUNCHER TEMPLATE_TAR."
[[ $EUID == 0 && $(uname -s) == Linux && $(uname -m) == x86_64 ]] ||
  fail "Apply requires root on Linux amd64."
launcher_bin=$2
template_tar=$3
for source in "$launcher_bin" "$template_tar"; do
  [[ -f $source && ! -L $source && -s $source ]] || fail "Invalid artifact: $source"
done
[[ -x $launcher_bin ]] || fail "The launcher artifact must be executable."
# Use the packaged sbx shim admitted by the host's AppArmor profile.
[[ -x /usr/bin/sbx ]] || fail "The docker-sbx package must be installed."
[[ -x /usr/sbin/nft ]] || fail "nftables must be installed for the egress guard."
[[ $(/usr/bin/sbx --version 2>/dev/null) == *"v0.54.1"* ]] ||
  fail "The Rust pilot is qualified on sbx v0.54.1 only."
[[ -c /dev/kvm ]] && getent group kvm >/dev/null || fail "Missing /dev/kvm or kvm group."
[[ $(stat -c '%G' /dev/kvm) == kvm ]] || fail "/dev/kvm must be accessible to the kvm group."

user=patina-sbx
group=patina-launcher
uid=61201
gid=61200
home=/home/$user
opt=/opt/patina
etc=/etc/patina
run=/run/patina
units=/etc/systemd/system
here=$(cd -- "$(dirname -- "$0")" && pwd -P)

for parent in /home /opt /etc /run /etc/systemd "$units"; do
  [[ $(realpath -e -- "$parent") == "$parent" ]] ||
    fail "A deployment parent is noncanonical: $parent"
done
for destination in "$home" "$opt" "$etc" "$run"; do
  [[ ! -e $destination && ! -L $destination ]] ||
    fail "Possible shared or existing Rust state at $destination. Inspect and stop if shared."
done
for unit in patina-egress.service patina-sbx-daemon.service \
  patina-launcher.service; do
  [[ ! -e $units/$unit && ! -L $units/$unit && ! -e $units/$unit.d && ! -L $units/$unit.d ]] ||
    fail "Existing Rust unit or override: $unit"
  [[ $(systemctl show -P LoadState "$unit") == not-found ]] ||
    fail "An installed unit already uses the Rust name: $unit"
done
if getent passwd "$user" >/dev/null || getent passwd "$uid" >/dev/null ||
   getent group "$user" >/dev/null || getent group "$group" >/dev/null ||
   getent group "$gid" >/dev/null; then
  fail "The proposed Rust user, UID, group or GID is already in use."
fi

umask 077
groupadd --system "$user"
groupadd --gid "$gid" "$group"
useradd --system --uid "$uid" --gid "$user" --groups kvm --no-create-home \
  --home-dir "$home" --shell /usr/sbin/nologin "$user"
install -d -o "$user" -g "$user" -m 0700 \
  "$home" "$home"/{config,cache,data,state,runtime,sbx} \
  "$home/state/launcher-session-box-usage"
install -d -m 0755 "$opt" "$opt/bin"
install -m 0755 "$launcher_bin" "$opt/bin/patina-launcher"
install -o root -g "$user" -m 0640 "$template_tar" "$opt/template.tar"
install -d -o root -g "$group" -m 0750 "$etc"
install -o root -g "$group" -m 0640 "$here/launcher.env.example" "$etc/launcher.env"
openssl rand -hex 32 > "$etc/launcher.token"
chgrp "$group" "$etc/launcher.token"
chmod 0640 "$etc/launcher.token"
install -o root -g root -m 0644 "$here/egress.nft" "$etc/egress.nft"
nft -c -f "$etc/egress.nft"
install -m 0644 "$here/patina-egress.service" "$units/"
install -m 0644 "$here/patina-sbx-daemon.service" "$units/"
install -m 0644 "$here/patina-launcher.service" "$units/"
systemctl daemon-reload
systemctl enable --now patina-egress.service patina-sbx-daemon.service
printf '%s\n' "Rust deployment staged. Continue with Linux qualification in README.md."
