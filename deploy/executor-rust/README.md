# Rust executor

Run the Patina worker, launcher and Docker Sandboxes daemon on the same execution host. Each lease gets exclusive use of a Linux amd64 box. The launcher rounds CPU requests up to whole CPUs and reserves at least 512 MiB of memory per box before it calls the CLI. The limits in `launcher.env` apply to the sum of these reservations.

## Build and stage

Pin `FROM` in `Dockerfile.sbx` to a `docker.io/sbx/shell@sha256:…` index digest. To change the pin, use the top-level `Digest:` from `docker buildx imagetools inspect docker.io/sbx/shell:latest`. Update `FROM`, then rebuild and load the runner template. Deploy the new template digest in `LAUNCHER_ALLOWED_TEMPLATES`. The launcher writes a local sbx kit that names the loaded template, so creating a box does not contact Docker Hub.

On Linux amd64, use the pinned Rust toolchain with the `x86_64-unknown-linux-musl` target. Keep both static build flags so the runner does not depend on the shell image's libc. Run these commands from the repository root.

```sh
RUSTFLAGS="-C target-feature=+crt-static -C relocation-model=static" \
  cargo build --locked --release --target x86_64-unknown-linux-musl -p patina-runner
cargo build --locked --release -p patina-launcher
runner=target/x86_64-unknown-linux-musl/release/patina-runner
file "$runner"
context=$(mktemp -d)
install -m 0755 "$runner" "$context/patina-runner"
install -m 0644 deploy/executor-rust/requirements-analysis.lock "$context/"
template="patina-sbx-template:$(git rev-parse --short HEAD)"
docker buildx build --platform linux/amd64 --load \
  -f deploy/executor-rust/Dockerfile.sbx -t "$template" "$context"
docker save -o "$context/template.tar" "$template"
```

BuildKit installs CPython 3.12.11 and the hash-locked analysis wheels under root-owned `/opt`. A build step runs as `agent` without networking. It parses quoted UTF-8 CSV, groups rows with pandas, writes two XLSX sheets and checks the total with openpyxl. Before rollout, repeat the check through the real runner with package sources disabled. Measure cold and warm startup, memory and image size on the target host. Approve the new digest on both launcher and worker and retain the previous digest for rollback.

Check that `file` reports a statically linked x86-64 ELF. Install the host's `docker-sbx` 0.54.1 package (`/usr/bin/sbx` and its helpers in `/usr/libexec`). If the host uses AppArmor, verify that its profile permits the packaged nerdbox shim.

Before staging, check `/dev/kvm` and the `kvm` group, cgroup CPU and memory headroom, and free disk space. The installer requires unused paths, users, groups and sockets. Check for conflicts with UID 61201 and GID 61200. `--plan` prints the steps without applying them.

```sh
bash deploy/executor-rust/install.sh --plan
sudo bash deploy/executor-rust/install.sh --apply \
  target/release/patina-launcher "$context/template.tar"
```

The installer stages the launcher and template archive under `/opt/patina`, installs the systemd units, and enables and starts `patina-egress.service` and `patina-sbx-daemon.service`. It requires nftables and validates `/etc/patina/egress.nft`. The daemon starts after the egress guard. The daemon has its own user, home, `XDG_*` directories and `SANDBOXES_STORAGE_ROOT`.

Keep the template archive readable only by root and the `patina-sbx` group. Grant `patina-launcher` group access only to trusted local launcher clients such as the worker. They need it to read `/etc/patina/launcher.token` and connect to `/run/patina/launcher.sock`. For a containerized worker, mount `/run/patina` and the token file read-only at the same paths and give the worker the launcher group's GID. See [Launcher capacity and dispatch](../../apps/launcher/BOX_CAPACITY.md) for the worker settings.

## Qualify the dedicated daemon

Use this wrapper for every `sbx` command. Verify the systemd main PID, effective user and open socket. The reported socket must resolve under `/home/patina-sbx`. Check that the daemon keeps its policy and template state in that home's private directories.

```sh
rust_sbx() {
  sudo -u patina-sbx -- env -i PATH=/usr/bin:/bin \
    HOME=/home/patina-sbx \
    XDG_CONFIG_HOME=/home/patina-sbx/config \
    XDG_CACHE_HOME=/home/patina-sbx/cache \
    XDG_DATA_HOME=/home/patina-sbx/data \
    XDG_STATE_HOME=/home/patina-sbx/state \
    XDG_RUNTIME_DIR=/home/patina-sbx/runtime \
    SANDBOXES_STORAGE_ROOT=/home/patina-sbx/sbx SBX_NO_TELEMETRY=1 \
    /usr/bin/sbx "$@"
}
systemctl show -p MainPID -p User patina-sbx-daemon.service
rust_sbx daemon status --json
rust_sbx version --json
```

Check that the daemon is running on the expected socket and that both client and server report version 0.54.1. The launcher checks these values before serving. Its unit makes the daemon's home read-only except for the two sbx state directories where the CLI takes locks and the `state/launcher-session-box-usage` directory. It allows IPv4 and IPv6 for host-side DNS. Once the launcher is running, confirm that stopping the systemd daemon stops the launcher and leaves no additional daemon on the host.

Sign `patina-sbx` in to Docker with `rust_sbx login` and confirm the device code in a browser. Keep the sign-in state private to that user. sbx 0.54.1 requires sign-in for `policy ls`, `policy check` and `template load`. Initialize the daemon's policy store and load the runner template.

Boxes created from a local kit get a relay to the daemon user's SSH agent unless `ssh.agentForwardingEnabled` is off. Turn it off and restart the daemon. The launcher does not start while the setting is on.

```sh
rust_sbx settings set ssh.agentForwardingEnabled false
systemctl restart patina-sbx-daemon
rust_sbx policy init deny-all
rust_sbx policy ls --json
rust_sbx policy check network --json patina-canary.invalid:443
rust_sbx template load /opt/patina/template.tar
rust_sbx template ls --digests
```

The policy check must exit with status 1 and return JSON denying the canary by default. The global network allow list must be empty. Set these values in `/etc/patina/launcher.env` before starting the launcher:

- `LAUNCHER_SBX_SOCKET`: the daemon socket, `/home/patina-sbx/sbx/state/sandboxes/sandboxes/sandboxd/sandboxd.sock` with this `SANDBOXES_STORAGE_ROOT`. Check it against `rust_sbx daemon status --json`.
- `LAUNCHER_ALLOWED_TEMPLATES`: the `sha256:…` digest listed for the loaded runner template.

## Qualify a cold box

Check `rust_sbx create --help` for `--deny-network`. Keep the launcher stopped and set `LAUNCHER_SBX_WARM_SLOTS=0` in `launcher.env` for the cold checks. Choose an unused, disposable name. The example deployment reserves names of the form `patina-main-<UUIDv7>` for leases. Set `image` to the `repository:tag` that `rust_sbx template ls` lists for the approved digest. Confirm that the box uses the runner executable from the loaded template.

```sh
name=patina-main-diagnostic
kit=$(mktemp -d /tmp/patina-shell.XXXXXX)
printf 'schemaVersion: "2"\nkind: sandbox\nname: patina-shell\nsandbox:\n  image: "%s"\n  entrypoint: [bash]\n' "$image" > "$kit/spec.yaml"
chmod -R a+rX "$kit"
rust_sbx create "$kit" --name "$name" --pull never \
  --cpus 1 --memory 1024m --skills off --no-progress --no-input --deny-network '**'
rust_sbx policy ls "$name" --json
rust_sbx policy check network --sandbox "$name" --json patina-canary.invalid:443
rust_sbx ls --json
rust_sbx exec --user agent --workdir /home/run "$name" \
  /bin/sh -c 'id; pwd; test -x /usr/local/bin/patina-runner && test -w /home/run && test ! -w /run/patina'
```

Verify that the effective policy contains the sandbox-local wildcard deny and no network allows. The sandbox canary must exit with status 1 and report a valid denial. Check that the guest has no host workspace mounts or host or provider credentials.

As `agent`, try public HTTPS, a provider endpoint, a package endpoint, a raw public IP and a loopback canary you control. Use an existing guest network client with timeouts. Verify the corresponding denials in the daemon's policy log. A missing client or a DNS failure alone does not prove that the policy works. Add an extra network allow to the disposable box and confirm that the effective policy lists it even with the wildcard deny in force. Remove the diagnostic box by its exact name using your sandbox cleanup procedure.

Start `patina-launcher.service`. Use a local worker to check normal release, lease expiry, runner loss and launcher restart with an orphaned box. For the expiry check, attach the worker first. An unattached runner times out during its five-second handshake, so the launcher can report `backend_exited` and remove the box before the lease expires. In a separate check, add an extra allow before the worker attempts to attach. Verify that the launcher refuses attachment. After each cleanup, confirm that the box is absent from inventory.

Enable `patina-launcher.service` only after these checks pass.

## Qualify the optional warm pool

The [example configuration](launcher.env.example) sets `LAUNCHER_MAX_SLOTS=4`, `LAUNCHER_MAX_CPU_MILLIS=4000` (4 vCPUs), `LAUNCHER_MAX_MEMORY_MIB=4096` and `LAUNCHER_SBX_WARM_SLOTS=1`. Size these limits for the host. `WORKER_CONCURRENCY` separately caps the number of runs a worker admits. With `WORKER_ADMISSION_MODE=resource`, the worker can admit fewer runs based on cgroup v2 CPU and memory usage.

`LAUNCHER_SBX_WARM_SLOTS` defaults to `0`. Set it to a positive value no greater than `LAUNCHER_MAX_SLOTS` to prepare boxes as soon as a worker advertises its template, CPU and memory on a health probe. Workers sharing the launcher should use the same shape. A changed shape retires waiting boxes. Retained session boxes do not use the warm pool. Boxes being prepared and boxes in quarantine count against the same limits as active leases. In `GET /v1/health`, `warm_slots` counts ready boxes. The `free_*` fields include capacity that ready boxes can supply directly or release for a different request.

Rebuild the runner template and update the approved template digest before enabling the pool. A waiting runner keeps an `sbx exec` session open but receives no lease data. The normal five-second bootstrap window starts only after the launcher rechecks the policy and activates the runner. A promoted box serves one lease. The launcher confirms that a removed waiting box is absent before reusing its capacity.

Restart the launcher with the worker connected and no runs queued. Check that `warm_slots` rises before the first lease. Wait more than five seconds, then request a matching lease. Confirm it uses the waiting box and that the box disappears after release. Request a different size and check that the launcher retires the old size. On a disposable waiting box, verify that a policy change or runner exit causes removal and fallback to a cold box. Check the daemon's inventory after launcher shutdown.

## Qualify session boxes

`LAUNCHER_MAX_STOPPED_SESSION_BOXES` defaults to `32` per host. Set it to `0` to disable retention. Stopped boxes use disk. The launcher evicts the least recently used box when it needs room. It records last-use times under `$XDG_STATE_HOME/launcher-session-box-usage` to reconcile inventory at startup. The worker uses the last-use timestamp in PostgreSQL for idle eviction.

If `/etc/machine-id` is unavailable or unstable, set `LAUNCHER_SESSION_BOX_HOST` to a stable, unique identifier. Preserve it across launcher upgrades. When a session moves to another host, the worker restores the committed workspace from object storage into a fresh box.

The installer creates the last-use directory. If it is missing on an existing host, create it before installing the launcher unit.

```sh
sudo install -d -o patina-sbx -g patina-sbx -m 0700 \
  /home/patina-sbx/state/launcher-session-box-usage
```

Apply database migration `0062` before starting the worker. After migration, you can upgrade the launcher and API in either order. Before enabling `sessionBox` on a published box profile, verify `sbx stop`, restart with a fresh runner connection and policy enforcement on the execution host. If the launcher does not support session boxes, the worker uses a fresh box and restores the committed workspace.

## Qualify named network access

`LAUNCHER_ALLOW_NAMED_NETWORK` defaults to `false`. Keep it off for normal operation until these checks pass with a worker on the Linux host. For the checks, enable it on the launcher. Approve a public test hostname in the test application's `boxNetworkHosts` and request it with `network.allow` on a box profile. `network.packageSources: true` requires separate approval through the application's `boxNetworkPackageSources`.

The launcher requires public DNS results and verifies one sandbox-local allow on port 443 per requested host. The global network policy stays deny-all. The lease uses sandbox policy rules directly. It provides no route to a broker or provider credentials.

The host guard checks connections from `patina-sbx` when sbx dials the resolved address. It rejects host-local destinations, including the host's public IP, and blocks private, reserved, and multicast ranges listed in the rules. The local exceptions are the DNS stubs at `127.0.0.53` and `127.0.0.54` on port 53 and the daemon's llmman at `127.0.0.1:17434`. Local inference is unused.

From the guest, verify that the approved host is reachable on port 443. Check that the same host on other ports, an unrelated host, private IPs and loopback are unreachable. Confirm that a missing or extra rule prevents attachment. Disable `LAUNCHER_ALLOW_NAMED_NETWORK` if any check fails.

Run `sudo nft list table inet patina_egress` on the host and record the reject counters. In an active lease, first confirm HTTPS works for an approved hostname you control. Change its DNS to resolve to `127.0.0.1`. Once the host resolver returns that address, try a fresh HTTPS connection to the same name from the guest. The connection must fail and the host-local reject counter must increase when you list the table again.

To shut down the executor, stop admitting runs, revoke active leases and confirm their removal from inventory. Then stop the launcher and daemon units.

[Docker Sandboxes 0.54.1 release](https://github.com/docker/sbx-releases/releases/tag/v0.54.1)
