# Launcher capacity and dispatch

`GET /v1/health` reports the launcher incarnation, free slots, free CPU in millicpus, free memory in MiB, quarantined slots and the maximum lease lifetime in milliseconds. The launcher checks the slot, CPU and memory limits under one reservation lock. Pending, running and quarantined boxes hold their rounded reservations. Health is a snapshot, not a reservation. Another request can take the last slot before the worker creates a box.

The launcher requires `LAUNCHER_MAX_SLOTS`, `LAUNCHER_MAX_CPU_MILLIS` and `LAUNCHER_MAX_MEMORY_MIB`. The [example configuration](../../deploy/executor-rust/launcher.env.example) allows 4 slots, 4000 millicpus and 4096 MiB, with 1 warm slot. `LAUNCHER_SBX_WARM_SLOTS` defaults to `0` if unset. `WORKER_CONCURRENCY` caps the number of runs a worker admits. Runs that need a box also require launcher capacity.

On startup and subsequent health probes the worker sends its template digest, CPU and memory in the authenticated `X-Patina-Template-Digest`, `X-Patina-CPU-Millis` and `X-Patina-Memory-MiB` headers. When warm slots are enabled, the launcher validates the template and rounds the resources as it would for a lease. It fills the pool in the background, retiring waiting boxes when the shape changes. A run arriving before a matching box is ready can still start cold. A probe without these headers leaves the target unchanged. Older workers can still set it with a lease request.

The worker republishes capacity on lease creation, attachment and cleanup, and on each heartbeat. PostgreSQL signals a change to the API, which refreshes the live board after its 250 ms debounce. The panel then reloads the snapshot with the current filters.

The read-only `capacity` sample includes charged slots, CPU and memory, warm pool occupancy, quarantine and stopped sessions. A ready warm box is already charged. Do not add it to the configured limit. The Live page reports the newest sample per host and marks expired samples unknown.

## Configure the worker

Each worker can use one launcher on the same host. Give the worker access to the [launcher socket and token](../../deploy/executor-rust/README.md#build-and-stage). Set all five variables together, or leave all five unset to run without a launcher.

| Variable                          | Value                                                                |
| --------------------------------- | -------------------------------------------------------------------- |
| `WORKER_LAUNCHER_SOCKET`          | `/run/patina/launcher.sock`                                          |
| `WORKER_LAUNCHER_TOKEN_FILE`      | `/etc/patina/launcher.token`                                         |
| `WORKER_LAUNCHER_TEMPLATE_DIGEST` | An approved runner template digest from `LAUNCHER_ALLOWED_TEMPLATES` |
| `WORKER_LAUNCHER_CPU_MILLIS`      | A positive multiple of `1000` (whole vCPUs), for example `1000`      |
| `WORKER_LAUNCHER_MEMORY_MIB`      | At least `512` MiB, for example `1024`                               |

For the Python analysis template, qualify spreadsheet workloads at the configured per-box memory limit and deploy the rebuilt digest to both sides. See the [offline check](../../deploy/executor-rust/README.md#build-and-stage).

The example sets `LAUNCHER_MAX_LIFETIME_MS` to `86405000` for 24 hours of execution and 5000 ms of cleanup. The launcher allows up to 150 seconds separately for initial box creation and attachment. If `GET /v1/health` does not report `deadline_limited: true`, the worker reserves 150 seconds inside the lifetime cap instead of the 5000 ms margin.

Without a caller deadline, the worker leases a box for the remaining execution or wall time, whichever is shorter. The launcher must offer at least ten minutes of execution, or all the remaining time of a run that has already started, if that is less. If the run outlasts the launcher maximum, the worker leases the maximum and checkpoints the run before expiry so it can continue in another box. With a caller deadline, the remaining time must fit in one lease. If no registered launcher can cover it, the run fails with `unsupported_capability`.

The worker releases the box when the run ends. A missed heartbeat can end the lease early. Heartbeats cannot extend the hard deadline.

## How dispatch reserves a box

Set `settings.sandboxMode` to `always` to prepare before the initial claim. The default `on_demand` reserves only after the first authorized call parks. The execution deadline continues during the wait. Mode `off` omits sandbox tools. Preparation holds a separate permit and reacquires an execution slot before claiming the ready box. `capabilities.tools` alone does not require a box because it also covers the application gateway. A run that sets `tools.native` to `none` skips the box.

If the worker has no launcher, the health probe fails or free resources are insufficient, the queue excludes box runs before ranking. Otherwise, dispatch can reserve a queued run or a parked sandbox call for preparation without granting a run lease, advancing the fence or starting an attempt.

The worker creates, attaches and probes the box outside the database transaction. It then tries to claim that same run. The claim checks the preparation ID and previous fence, rechecks worker and provider capacity, and consumes the dispatch entry only on success. The worker passes the attached runner client to the box tools.

The launcher owns host capacity. A second database ledger of occupied slots could disagree with the launcher after a failed removal or restart. The worker uses the preparation ID as the lease ID so it can request cleanup even if it never receives the create response. It releases the lease on a lost claim, completion, lease failure or shutdown. If the worker disappears, the lease expires. Quarantined boxes still count against capacity until the launcher confirms their removal in the backend inventory.

## Session workspaces

For a session or a private workflow attempt on a worker with an object store, the worker imports one ustar archive into a fresh box with `PUT /v1/leases/{id}/workspace` before running tools. If the launcher restarts a retained [session box](../../deploy/executor-rust/README.md#qualify-session-boxes), the worker reuses its workspace instead. Before finishing the run, the worker exports the workspace with `GET` on the same path. Transfers use the authenticated local control socket and guest stdio. They do not count against the runner's operation or output budgets.

Rebuild the runner template before using these endpoints. The guest runs `find`, `sort` and `tar` as `agent` and sends the archive with its final file listing. Both the launcher and the worker cap the archive at 48 MiB. The worker checks the listing and archive trailer before staging changes. PostgreSQL checks that the run still holds the fence and has not been cancelled before publishing file metadata. If export fails, the previous session files remain in place and the worker cannot mark the run as successful.
