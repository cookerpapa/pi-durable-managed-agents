# Running managed tools

The existing Worker talks to a private `sandbox` process. That process owns a backend, prepares volumes, admits requests through PostgreSQL, and sends a fixed Node program to the guest. It never evaluates a model command using a host shell. A Worker without `PMA_SANDBOX_URL` does not register these tools. All Workers sharing a scheduler must agree on the tool catalog.

## Single-host BoxLite quick start

Use a trusted Linux x86_64 host with KVM, a user account with UID/GID 1000, Node.js 24, system CPython 3.10 or later with pidfd support and the standard library (including SQLite and SSL), Git, Bash, GNU coreutils, basic Unix utilities and a dedicated PostgreSQL database. Run as the service account. The Worker Docker image does not need access to KVM. Install the separate native runtime package **only on the sandbox host**.

```sh
npm ci
npm ci --prefix runtimes --ignore-scripts
export PMA_DATABASE_URL='postgresql:///managed'
base="$(mktemp -d "$HOME/.cache/pma-local.XXXXXXXX")"
mkdir -m 700 "$base/pool" "$base/runtime"
# Install Debian 13 python3-pip-whl or set PMA_PIP_WHEEL to its verified 25.1.1 wheel.
python3 -I scripts/build-guest.py "$base/image-v1"
umask 077
openssl rand -hex 32 > "$base/sandbox.secret"
export PMA_STORAGE_TYPE=directory PMA_STORAGE_ROOT="$base/pool"
export PMA_STORAGE_POOL_ID="$(cat /proc/sys/kernel/random/uuid)"
export PMA_SANDBOX_BACKEND=boxlite-node-1 PMA_SANDBOX_RUNTIME=boxlite
export PMA_BOXLITE_HOME="$base/runtime" PMA_BOXLITE_IMAGE="$base/image-v1"
export PMA_SANDBOX_SECRET_FILE="$base/sandbox.secret"
node src/main.ts init-storage
node src/main.ts sandbox
```

Keep the pool ID, paths and backend name stable across restarts. Run init-storage once on an empty dedicated pool. It refuses to overwrite an existing identity. The directory backend is for a single host. Do not put the runtime home or credentials inside a workspace.

The builder needs npm bundled with Node, Git with HTTPS support and standard templates, curl, Debian Mozilla roots, and the Debian 13 pip 25.1.1 wheel (python3-pip-whl 25.1.1+dfsg-1). It checks the wheel SHA256 before unpacking. The sandbox host requires system Python 3 with PyYAML (tested with Debian python3-yaml 6.0.2). Skill metadata parsing uses the non-constructing BaseLoader in a bounded helper.

The development image includes `/usr/bin/node`, `/bin/bash`, `/bin/sleep`, Git, basic Unix utilities and the build interpreter as `/usr/bin/python3`. Use the system interpreter. The script includes its standard library and native dependencies, excluding host site packages and user configuration. Supply additional packages in a custom image if needed.

Build each image at a new immutable path. Set `PMA_BOXLITE_IMAGE` for future allocations and restart the sandbox service after draining tool calls. Existing guests retain their image until the resource manager releases them. Default VM size is 2 CPUs and 1024 MiB. Set `PMA_BOXLITE_CPUS` and `PMA_BOXLITE_MEMORY_MIB` to change future allocations.

## Public IPv4 and private ingress

Use a dedicated sandbox host with no routed Guest IPv6. BoxLite receives a nonempty allowlist of IPv4 ranges. Cube receives explicit deny ranges, no public ingress and no template allows. The adapters exclude non-public, special-purpose, metadata, and local interface networks. Add platform endpoints, cloud-specific addresses, other nodes, private overlays with public numbering and public NAT addresses to `PMA_SANDBOX_DENY_CIDRS` on the sandbox service. Use a comma-separated list of IPv4 CIDRs, including /32 for a single IP. Keep provider-native isolation and infrastructure firewall rules in force. Check effective policies on every execution node. A public destination may receive source code. DNS is not a content filter.

On systemd-resolved hosts where the BoxLite shim cannot resolve public names, give **only the sandbox service** an NSS configuration with `hosts: files dns`. Preserve the remaining entries from the host. A service drop-in can use `BindReadOnlyPaths=/etc/pma-local/sandbox-nsswitch.conf:/etc/nsswitch.conf`. Do not overwrite the host file. Before enabling users, test HTTPS and a dedicated local canary, check protected ranges and verify the second mount is read-only. Drain all existing allocations before changing mounts, network rules or the Guest image. Verify provider deletion before forgetting ownership.

### Skill storage and authorization

The pool root holds `.pma-skills/<tenant UUID>/<member UUID>/data` outside all writable volumes. Grant only the exact member directory as a read-only host mount. Preserve this directory when exporting the pool. Files are shared independently of workspace or Session lifetime. Under CephFS every manager and Cubelet must see the same pool paths. Keep the service-owned parents inaccessible to Guests. Guest setup probes the workspace identity, the member directory and its read-only enforcement.

Worker discovery uses the existing internal sandbox credential and a live claim. Mutations use ordinary operation admission, bounded waits and stored replies. The browser uses a separate file credential and the signed-in member. A public GitHub installation requires outbound HTTPS to api.github.com and raw.githubusercontent.com from the sandbox service. A package must fit 128 regular files, 2 MiB per file, 8 MiB total and a 128 KiB SKILL.md. Symlinks, special files, truncated trees and directory overwrites are refused. The helper stages beside the mounted data directory, then publishes by Linux renameat2 with RENAME_NOREPLACE. Only complete folders become visible. After a hard kill, private staging remnants can be removed with the service drained. A lost reply may mean an installation succeeded. Inspect the catalog before retrying. Rollback requires draining the same roles and restoring matching configuration, image and code, keeping existing workspace and member data.

On the Worker, supply `PMA_SANDBOX_URL=http://127.0.0.1:8321` and the same `PMA_SANDBOX_SECRET_FILE` via a dedicated secret mount in addition to the regular Worker settings. Use an authenticated private network and TLS proxy between hosts. The service binds `PMA_SANDBOX_HOST` and `PMA_SANDBOX_PORT`, defaulting to loopback and 8321. Both private POST endpoints, `/prepare` and `/tools`, require a separate bearer secret of at least 32 characters. Never expose it to the browser, the model, a workspace, or Guest. The service validates command size, arguments, operation hash, deadline and the current Turn authorization. An entry point can forward preparation or a command once using the trusted JSON map `PMA_SANDBOX_PEERS`. All peers must use the same storage pool, DB and service secret. Run one BoxLite service per dedicated runtime home.

## Workspace command delivery

The Guest keeps the last 32 KiB of combined Bash stdout and stderr in memory. It continues draining both streams after reaching that limit. The result includes a truncation marker when bytes were dropped, followed by any exit or timeout information. The execution service puts the sandbox label and activation notice at the end of a Bash result so Pi's 2,000-line limit preserves them. Use explicit redirection to a workspace file if the full log is needed.

For text files, `read` applies the requested line offset and limit first, then keeps the first 32 KiB of that selection. Pi also retains the beginning when applying its line limit. Both byte boundaries preserve complete UTF-8 characters.

New Turns can bind the same ready sandbox concurrently. PostgreSQL locks the live workspace and then that allocation in share mode through registration. If the allocation disappears while the request waits, preparation can retry without a command. Creation and retirement retain exclusive access. The [Worker timing experiments](performance/kafka-worker-latency.md) include a burst of first uses on one workspace.

- `POST /prepare` accepts only `sessionId`, `epoch` and `leaseId`. It authorizes the frozen workspace and reserves or reuses its allocation. A `preparing` response allows the Worker to repeat this command-free step. This consumes no model or Guest command. Preparation may boot the VM.
- The owning backend returns a route with its backend ID, process boot UUID and allocation UUID along with 32 operation UUIDs. Numbers expire after 60 seconds. The service caps unspent numbers at 128 per lease and 262,144 per process. An exhausted issuer refuses new batches. The Worker shares the batch within a single lease. A fresh lease starts empty.
- Pi records a number, deadline, original generation and command hash in `pma.operation` before the first send. `POST /tools` requires `{route, request}` for `bash`, `read`, `write` and `edit`. The Worker checks its local grant before each preparation and after committing the memo, just before sending. The issuer consumes the number before waiting for PG. One prepared SELECT on the primary verifies the current lease, epoch, membership, workspace, original ready allocation, deadline, projected memo if present and conflicts with saved operations. Resource preparation and changes still use synchronous transactions.
- One backend ID must resolve to its specific running service. A fresh process starts empty and rejects old numbers. Use a fixed peer address and disable request retries, hedging and mirroring. Never forward a command to a replacement allocation. A later, separate Task can prepare again.
- A result available within 500 ms returns inline. Otherwise the Worker parks the Pi Task and the service stores only the completed reply. The insert can wake a sleeping Turn. A terminal Task excludes late replies. Turn settlement retires the stored reply. A lost inline result, a crash after the memo commit or an uncertain dispatch can yield **outcome unknown**. A replacement may retrieve a stored result and must never send that Task's command again. A Task can execute zero times. The platform cannot guarantee exactly-once effects in an external program.

Run the authorization query on the writable primary using a fresh READ COMMITTED snapshot for each command. A revocation committed before the snapshot blocks the command. A concurrent revocation can take effect after admission. The command may start later. The issuer rejects calls on a recovering server. An unavailable query gives no permission to dispatch or to replay a consumed number.

Stop blocks new workspace sends once the Worker observes it. Commands sent during notification delay or before Stop remain eligible until their execution authority or deadline expires. The workspace dispatch response no longer uses `closed` for a completed Task. Late replies still cannot reopen a Task. Skill and MCP calls use the original authenticated request envelope with synchronous admission and saved replies.

## Changing the working directory

In an idle Session, select a workspace and browse its directories or enter a path manually. The file browser only lists directories under the mounted workspace and skips symlinks when choosing a directory. The browser does not start compute. The next Turn uses the selected workspace and starting directory. A directory may change between selection and execution. If the Guest cannot enter it, the failed tool result identifies the affected workspace and directory. Choose an existing directory before sending another message. A missing target file, failed command or tool timeout is a separate error.

Deploy the sandbox service, Worker and accounts service together for this change. Drain active work and any parked Turns before replacing Workers. Pi may persist a short `pma.end-workspace-round` task to end a mixed tool round on a directory error. A Worker resuming that round must register the same task.

## Workspace files in the browser

For the single-host directory pool, enable the file API on both the sandbox and accounts roles. The sandbox service uses its existing listener. Keep the secret distinct from tool, model, authentication and live stream credentials. Give the accounts role only the file credential for this service. Keep the secret and locks outside every workspace.

```sh
# Run once as the sandbox service user
umask 077
mkdir -m 700 "$base/file-locks"
openssl rand -hex 48 > "$base/files.secret"
# Sandbox
export PMA_FILES_LOCK_DIR="$base/file-locks"
export PMA_FILES_SECRET_FILE="$base/files.secret"
# Accounts on the same host, using its own read-only mount of the same credential
export PMA_FILES_URL=http://127.0.0.1:8321
export PMA_FILES_SECRET_FILE=/run/secrets/files
```

Use a stable absolute lock directory owned by this backend, mode 0700. Keep the same lock files across restarts. The backend must have /usr/bin/flock, /usr/bin/python3, /proc, and Linux storage supporting anonymous temporary files, hard link publication and directory fsync. This path has been exercised with local ext4 and BoxLite. Check the storage semantics before enabling it on a different filesystem. Private HTTP is limited to loopback. For a separate host use HTTPS to the managing backend. File operations do not forward to tool peers.

The accounts role authenticates each operation and streams the request or response. Allow 256 MiB uploads and disable request buffering at the reverse proxy. The sandbox service checks workspace assignment and the login again before publishing a new name. Only the completed file is visible to the Guest. Browsing an empty workspace does not prepare the volume. First upload prepares storage without allocating a VM. An interrupted transfer leaves no partial file name. If publication succeeds but the reply is lost, list the directory and check the file before retrying.

Drain file requests before removing the configuration. Confirm no upload reservation remains on this backend. Removing the settings and restarting both services hides the file browser and leaves all workspace data in place.

## Shared CephFS

Provision a filesystem and a dedicated subvolume group. Mount its root at the same absolute path on all eligible nodes. Restrict infrastructure access to the mount. Supply an installed `ceph` CLI with narrowly scoped subvolume management credentials to the sandbox service. Set `PMA_STORAGE_TYPE=cephfs`, `PMA_STORAGE_ROOT`, `PMA_STORAGE_POOL_ID`, `PMA_CEPH_FS`, and `PMA_CEPH_GROUP`. Ensure the service UID can create the pool marker and access the data directories. Initialize once before starting the first service. Nodes must verify that the mount is available before accepting placement. Never fall back to a local directory if a network mount is lost.

Each workspace gets a distinct CephFS subvolume on demand. Management uses the pool marker, a private volume receipt and the data directory inode. Mount only the data directory in the VM. An initial probe checks that the intended directory really reached the guest. A storage migration must preserve or explicitly reconcile identities with writers drained. Deleting a non-default workspace closes admission first. The service waits for all physical writers to be confirmed closed before removing data. History edits never remove volumes.

## CubeSandbox 0.9.0

Use the same CephFS mount on the manager and every eligible Cubelet. Explicitly allow the storage prefix for Cube's host-mount facility. Restrict the CubeAPI endpoint to the trusted service. Provide a pinned template with a non-root guest user and Node 24 at /usr/bin/node. Enable private ingress and the native envd Process API. The adapter requests public egress with private exclusions, no automatic restart and no native idle expiry. Cube detail must expose the effective deny list and have no overriding allow entries or proxy rules. It requires the corresponding runtime detail and private traffic credential before use.

| Setting | Meaning |
|---|---|
| PMA_SANDBOX_RUNTIME | cube |
| PMA_SANDBOX_BACKEND | Stable ID for this cluster and management scope |
| PMA_CUBE_API | HTTPS CubeAPI origin |
| PMA_CUBE_KEY_FILE | Private API key file |
| PMA_CUBE_TEMPLATE | Pinned template identifier for new sandboxes |
| PMA_CUBE_USER | Non-root envd execution user |
| PMA_CUBE_ENVD_URL | Trusted URL template such as `https://49983-{id}.sandbox.example.org/` |
| PMA_CUBE_RECEIPTS | Persistent service-owned 0700 directory outside all workspaces for 0600 private ingress receipts |

The API key goes only to the management endpoint. The [Cube envd Process API](https://github.com/TencentCloud/CubeSandbox/blob/v0.9.0/cube-envd/doc/cube-envd-api.md) carries the fixed tool and its bounded result. Incomplete Connect framing or a dropped reply produces an unknown outcome. An ambiguous create without its private receipt stays blocked. Reconcile it with the cluster operator. A list or HTTP 404 alone cannot prove that the old sandbox stopped writing.

## Reading images

Run `npm ci` before the Guest build. The image includes the pinned Pi image processor and its WASM under `/opt/pma`. Rebuild and drain old VM allocations before switching. Cube templates must install the same files at that path. The regular text-only tools keep their output limits. No model or platform keys are installed in the Guest.

The Guest recognizes PNG, JPEG, WebP, GIF and BMP by content. Images are limited to 32 MiB of input, with a 64 megapixel guard for dimensions identified in the header. Invalid and unsupported files return tool errors. The model's maximum dimensions and Base64 bytes are capped at Pi's defaults of 2000 × 2000 pixels and 4.5 MiB. Prepared images can change format. The single `read` result uses up to 6 MiB of BoxLite stdout or an 8 MiB Cube transport envelope.

The Kafka producer and topic must accommodate a 6 MiB message. The Projector takes ordered batches of up to 128 records or 8 MiB of value bytes, whichever comes first. A single larger record is processed alone. The consumer checks queue pressure before the next poll at 4096 queued records or 64 MiB of queued and in-flight values. A poll may cross these thresholds. Buffers, parsed JSON and database traffic use additional memory. No per-image database queries are added to the Projector.

The model sees the tool result as soon as Pi accepts it. Browser history and events carry only a marker. The image endpoint reads the visible native Entry when the card is expanded. Clearing history or pruning past that result drops access for that Session while a Fork retaining the result can still display it.

## Lifecycle and failures

- A signed-in user's first sandbox call reserves one allocation and one Turn use. Repeated calls reuse that use. The Worker and sandbox never share provider credentials. Slow replies use the execution service's ToolReplies port. They can wake a sleeping Turn even if its original Worker has gone away.
- `bash` has an optional 1–600 second timeout, default 120. The request deadline includes another 60 seconds for setup and transport. `read` accepts a path and optional one-based offset and line limit. `write` takes path and content. `edit` replaces one exact oldText with newText. Inputs are bounded to 80,000 encoded command bytes, text reads and edits to 2 MiB and ordinary outputs to 32 KiB plus status. Shell timeout targets that process group. Stop ends the Agent's wait and does not guarantee physical cancellation. Never automatically repeat an uncertain command.
- The frozen cwd is the initial working directory. The VM filesystem outside /workspace is temporary. A short allocation label on each result makes changes visible. Missing directories and failed commands return tool errors. Use the workspace selection endpoint to change cwd while idle.
- When a Turn completes, a PG trigger sets its use's release time to 30 minutes later. An indexed sweep retires an instance only after its last use expires. The scheduler is unchanged. Notifications accelerate handoff. Polling covers time passing and missed notifications. Use a session-capable PG connection pool for this service, including LISTEN and advisory locks.
- Unavailable instances retain ownership. A stale check cannot clear a newer outage. The BoxLite adapter checks the exact native identity before stopping it. On Linux it verifies exit of the dedicated BoxLite PID namespace, including detached bubblewrap supervisors left alive by the SDK. It uses a pidfd, matching box sockets, supervisor identity and log inode. Run with visibility of its own child processes. A cleanup failure keeps the allocation blocked.
- Monitor reserved, starting, retiring, upload, non-null recheck_id and soft-deleted workspaces with a pool ID. On an unresolved outage isolate the old host and positively verify the physical instance, pending create requests, and all remaining writers before operator repair. Never repoint a backend ID to a different runtime home or drop an ownership row on timeout. The original backend checks the local writer lock before releasing a crashed upload reservation. Keep the lock directory available for recovery.
- For upgrades, drain all Workers and existing jobs before migrating. Apply the same revision to all roles. The migration replaces the tool admission function and installs workspace ownership. Before removing an execution backend, retire its allocations while the service and management credentials are still available.

## Acceptance

```sh
npm run typecheck
PMA_TEST_DATABASE_URL="$DISPOSABLE_DATABASE_URL" \
PMA_TEST_BOXLITE_IMAGE="$PMA_BOXLITE_IMAGE" \
PMA_TEST_KAFKA_BROKERS="$TEST_BROKERS" \
npm test -- --maxWorkers=2
```

Without test brokers the VM test uses direct PG. To test CephFS supply PMA_TEST_CEPH_ROOT, PMA_TEST_CEPH_POOL, PMA_TEST_CEPH_FS and PMA_TEST_CEPH_GROUP for a dedicated initialized test pool. PMA_TEST_CEPH_SECOND selects an independent mount of that same filesystem for the second VM. The Cube protocol test uses a local fixture. It does not certify a live Cube deployment.
