# Hop

Lightweight cluster orchestrator. Simple alternative to Nomad.

This is Hop v3, written in Rust.

On HopOS, Hop is the first resident: an app with one privilege no other app
has, the right to place, stop and replace apps. The kernel owns the mechanism;
Hop owns the policy: jobs, placement, health, updates, the cluster state and
the API. The same crates also run as an ordinary daemon on Linux and macOS.

How the code is written: the haas.software Rust handbook (`rustdoc/README.md`
next to this repository).

## Layout

```
types/      the job spec, task state, node identity: the vocabulary
config/     node and cluster configuration
auth/       the HMAC request authentication (X-Hop-Auth)
leader/     scheduling, placement, updates, failover: the cluster brain
agent/      the node: tasks, heartbeats, restarts, state persistence
api/        the HTTP API as pure handlers over request/response types
discovery/  finding nodes on the LAN
runner/     the task backends: HopOS slots, processes, docker; and the artifact downloader of every node
hopos-runner/  runner::SystemApi over applib's system client (the kernel frames)
hop-http/   the HTTP adapter: leanhttp over an applib TcpStream, api in and out
agentd-hopos/  Hop as the HopOS resident: agent + leader in a slot (lib + no_std bin)
hostnet/    the host side of the net (std): std sockets for leanhttp, block_on, HTTP(S) client, S3 transport
store/      the lease and the committed cluster state on the host: S3 or a file
agentd/     the daemon binary (Linux, macOS): agent, election, leader, both APIs, processes and docker
cli/        the `hop` command: apply, jobs, status, agents, logs, events, delete, flip, restart, image
hoplib/     the client for plugins: signed requests, typed replies, the /v1/events stream

apps/       the apps Hop ships, each a host daemon (`std`) and a HopOS resident (`hopos`)
  hopdns/         DNS service discovery, with federation across clusters
  hoplb/          the HTTP load balancer on hostname, with Prometheus metrics
  hopprom/        the Prometheus exporter for the cluster

tools/fakes3/  an in-memory fake S3 for tests: the lock of the cluster ring
```

The dashboard is its own repo, [hop-os/hop-gui](https://github.com/hop-os/hop-gui):
static files only, served by Cloudflare. Checked out next to this repo
(`../hop-gui`, or `HOP_GUI_DIR`), `api`'s tests check every route it calls.

The core crates never depend on `hoplib` or `apps/`: the apps stand on Hop,
not the other way round (`tools/gate.sh` checks it). lean and HopOS are
products of their own and come in on one tag each, set in the root
`Cargo.toml`.

`tools/gate.sh` is the gate for the whole workspace: the core, then every
app's own `tools/gate.sh` (its `std` and `hopos` builds apart).
`HOP_GATE_CORE=1` runs the core only.

## Artifacts

Every node downloads the same way (`runner::artifact`): a host writes the
bytes to the task directory, a HopOS node streams them into the slot. Only
the connection and the sink differ. A download may be slow, but not silent:
after 60 s without a byte it has failed, and the task waits on the backoff.

| URL | how |
| --- | --- |
| `http://`, `https://` | redirects followed; `headers` of the artifact, Basic auth from `auth.username`/`auth.password` |
| `s3://bucket/key` | signed with `auth.access_key`, `auth.secret_key`, `auth.region`; `auth.endpoint` for a non-AWS store (Bunny, MinIO) and `auth.path_style = "true"` |

```json
"artifacts": [{ "url": "s3://haas-software/artifacts/lumen/lumen.elf",
                "match": { "node.arch": "arm64" },
                "auth": { "access_key": "…", "secret_key": "…", "region": "de",
                          "endpoint": "https://de-s3.storage.bunnycdn.com", "path_style": "true" } }]
```

## Health checks and restarts

A job with a `health_check` is probed on the node that runs it, on a host and
on HopOS alike, in two phases:

1. **Boot.** Until the first good answer only `initial_timeout` counts (default
   30 s); failed probes do not. An app that restores for minutes at its start
   sets it to the longest start it may have.
2. **Running.** After the first good answer, `failure_threshold` failures in a
   row (default 3) mean the task has fallen over.

```json
"health_check": { "type": "http", "path": "/healthz", "port": "http",
                  "initial_timeout": "10m", "interval": "10s",
                  "timeout": "5s", "failure_threshold": 3 }
```

`http` is a GET, and 200 to 399 is good; `tcp` is a connection that opens;
`file` is a file whose mtime moves, on a host only: `apply` refuses it for a
`hop` job. A task has one probe out at a time, at most one per monitor round
(5 s), each within `timeout` (default 5 s). Without a `health_check` nothing is
probed.

Everything that falls over waits on one timer: a crash, a failed health check,
a failed download, and a placement the kernel refuses. The first restart after
a fall is immediate (a refused placement waits 1 s), then the wait is 1, 2, 4,
8, 16 and 30 s; after
`restart_window` (default 5 min) of running it starts again at the beginning.
`max_restarts` gives up after that many restarts. A refused placement goes back
to the leader, which tries the other nodes at once; it waits only on the node
that refused it, is never given up, and a new version of the job does not wait.

## On a host

```
cargo build --release -p agentd -p cli
target/release/agentd --cluster demo            # standalone: in-memory lock, state in ./data
target/release/hop apply job.json               # {"name": "sleeper", "command": "sleep 30"}
target/release/hop jobs
target/release/hop logs sleeper                 # the latest lines; -f follows live until the task stops
target/release/hop events                       # the cluster events as they happen (SSE /v1/events)
target/release/hop delete sleeper
```

Every command talks to the leader only (`--leader`, or `HOP_LEADER`): the
tasks come from `GET /v1/tasks`, and logs and an agent's capacity go through
the leader to that agent (`/v1/agents/{id}/logs/...`, `/capacity`). An agent
may sit on an address the CLI cannot reach (a HopOS slot LAN, a private
network behind the leader); the leader reaches them all. Only `flip` and
`restart` go to an agent itself (`--agent`).

`hop image` talks to no one: it is the HopOS imager. Every HopOS kernel
carries its node config (`hopos.cfg`) in a 16 KiB config window (a
`#HOPCFG1 window=16384 len=...` head line, the config, `#` padding: HopOS
`board/src/cfgwin.rs`); `hop image` finds it in an image, a flip bundle or
on a card and rewrites it in place, with the Sophgo FIP checksums of the
LicheeRV fixed up:

```
hop image hopos-rpi4-headless.img                                   # show the config
hop image hopos-rpi4-headless.img --config my-node.cfg              # put mine in
hop image hopos-rpi4-headless.img --config my-node.cfg --write /dev/rdisk4   # and write the card, verified
hop image hopos-rpi4-headless.img --keep --write /dev/rdisk4        # new image, the card keeps its config
hop image hopos-o6n-headless.flip --config my-node.cfg              # a bundle: prints the new sha256
```

On a HopOS node the two system tasks have logs too. The kernel has one
console, with the lines of every app in it as `slot N: ...`; Hop reads it
(`NEXT_LOG`) when its long wait for the object store says there is news,
and splits it: a line of slot N goes to the task in slot N, a line of Hop's
own slot to `hop`, and the rest to `kern`.
`GET /logs/kern/stdout` and `/logs/hop/stdout` on the agent, or
`/v1/agents/{id}/logs/kern/stdout` through the leader (the dashboard's Logs
button), 200 lines each.

Streams (`hop events`, `hop logs -f`) hold a connection thread on the node
while they run, so a node allows only a few at once (4 on a host, 3 on
HopOS) and says so with a 503. Calls to the lease and state backend (S3)
have one total deadline per call, not one per phase.

SIGTERM is not handled yet: std has no signal API. A killed daemon lets its
lease expire (TTL) instead of releasing it.

`sh tools/e2e-host.sh` runs apply, jobs, status, agents and delete and checks
the process comes and goes; `cargo test -p agentd --test streams` does the
same for events, `/v1/tasks` and a live log through the leader.
Cross-build for Linux: `CARGO_TARGET_AARCH64_UNKNOWN_LINUX_MUSL_LINKER=rust-lld
cargo build --release -p agentd -p cli --target aarch64-unknown-linux-musl`.

## Restarting Hop under its apps

On HopOS, Hop can restart itself, with the same image or a new one, without
its apps noticing:

```
hop --agent 192.168.1.20:8080 restart                                  # the same image
hop --agent 192.168.1.20:8080 restart https://.../agentd-hopos <sha256>  # a new Hop
```

That is `POST /restart` on the agent port, behind the same HMAC as `/flip`,
with an optional body `{"url": ..., "sha256": ...}`. With a URL the node
fetches the ELF into a raw slot (the way of a flip bundle). Then Hop hands
its state (its jobs and tasks, and on a standalone node the leader's jobs)
to the kernel and asks `HOP_RESTART`: 202 once the kernel took it, 502 with
the reason when it refused. The kernel rings Hop's stop bell, Hop puts its
state down once more and exits, and the kernel starts the new Hop in the
same slot. The new Hop reads the state back, adopts every cage the kernel
still reports as running (`HOP_ADOPTED n=N`), and only then stops what nobody
owns and registers with its leader, which counts the adopted tasks as placed.

The state lives in kernel memory and dies with the boot, so a cold boot can
never adopt a cage of a previous boot. Hop writes it where it is read: just
before it asks `HOP_RESTART`, once more when it leaves, and at the stop
bell. Within the 30 s of the
lease and the leader's agent timeout, a restart is invisible to the cluster:
the same node takes its own lease back at once. Hop needs HopOS v3.0.19 or
later; a kernel that does not answer `STATE_GET`, or a state Hop cannot
read, stops Hop at its start (`HOP_FATAL step=restore`) and the watchdog
resets the node.

## Een cluster van HopOS-nodes

A HopOS node is a standalone leader until its `hopos.cfg` names a lock. With a
lock, HopOS nodes and host agents (`agentd`) form one cluster: they share one
lease in an S3 bucket (the same lease bytes as the host writes,
`discovery::wire`), one node holds it and leads, and the others
register and heartbeat with that leader over the LAN. The committed cluster
state (`state/<cluster>`) lives next to the lease, so a new leader carries on
with the jobs of the old one.

The kernel hands these `hopos.cfg` keys to Hop as `HOPOS_*` env:

| `hopos.cfg` | Env | Meaning |
| --- | --- | --- |
| `hopos.cluster` | `HOPOS_CLUSTER` | the cluster name; the lease is `leases/<name>`, the state `state/<name>` |
| `hopos.apikey` | `HOPOS_APIKEY` | the API key; the same on every node of the cluster (requests and proxies are signed with it) |
| `hopos.lock.type` | `HOPOS_LOCK_TYPE` | `s3` for a cluster; empty or `mem` is standalone |
| `hopos.lock.key` | `HOPOS_LOCK_KEY` | the lease object, default `leases/<cluster>` |
| `hopos.s3.endpoint`, `.bucket`, `.region`, `.key`, `.secret`, `.pathstyle` | `HOPOS_S3_*` | the bucket; the lock only with `hopos.lock.type=s3` (the bucket is also the object store of the apps) |
| `hopos.lease_ttl` | `HOPOS_LEASE_TTL` | the lease in seconds, default 30, at least 15 (the election asks every 10 s) |
| `hopos.advertise` | `HOPOS_ADVERTISE` | `ip` or `ip:port` as the other nodes reach this one, when the uplink sits behind a NAT; the leader port is port + 1000 |
| `hopos.ntp` | `HOPOS_NTP` | the time server, `host` or `host:port`, default `pool.ntp.org` |

A lease is a time on the writer's wall clock, a certificate chain needs a
date, and HopOS pins its clock to a fixed date until SNTP succeeds. Hop
therefore syncs the clock as a step of its start, standalone and clustered,
before anything goes out (the object store, a download, the cluster), and a
node without a time server does not start (`HOP_FATAL step=clock`, exit 6;
the watchdog resets it). After a restart of Hop the clock already stands,
and the new Hop trusts it (`HOP_CLOCK_SYNCED from=state`). A failed hourly
sync later is loud (`HOP_SNTP_FAIL`) but not fatal: the clock keeps running.
Its first claim is the boot claim: a free lock makes it leader at once. Then:

- leading: it loads the committed state (`HOP_LEADER_LOADING`,
  `HOP_STATE_LOADED`), and only then opens its leader API (`HOP_LEADER`). The
  leader reaches the agents on other nodes through a dispatch task: `/run`,
  stop, delete and `/tasks` go over the LAN, and an agent that refuses a job
  (full, affinity, unreachable) gets it booked off and placed elsewhere
  (`HOP_RELAY_REFUSED`). `hop logs` (also `-f`), `hop agents <id>` and
  `/v1/tasks` go through the leader to whichever node holds the task;
- following: it registers with the leader named in the lease and heartbeats
  every 10 s (`HOP_LINK_FAIL` says once why a call failed), and its agent
  port passes `/v1/*` on to the leader, streams included (`hop events`,
  `hop logs -f`);
- failover: when the leader stops answering, the others take the lease after
  it expires, exactly as on hosts.

```
hopos.node=pi-kitchen
hopos.cluster=home
hopos.apikey=<shared secret>
hopos.lock.type=s3
hopos.s3.endpoint=https://s3.example.com
hopos.s3.bucket=hop-home
hopos.s3.key=<access key>
hopos.s3.secret=<secret key>
```

A host agent joins the same cluster with the same name, key and lock
(`"cluster": {"name": "home", "lock": {"type": "s3", "s3": {"endpoint": ...,
"bucket": ..., "access_key_id": ..., "secret_access_key": ...}}}` and
`"api_key"`). Keep `timeouts.leader_lease` at 15 s or
more there too: a lease shorter than the election tick means the cached
leader has expired by every tick, and a follower never registers.

`sh tools/qemu-test-cluster.sh` runs one HopOS node on QEMU next to a host
agent, with a fake S3 (`tools/fakes3`) as the lock and an SNTP server on the
host: registration across nodes, a job placed on the HopOS node through the
host leader, its logs, a failover to the HopOS node, the host agent rejoining it, and a job,
`hop jobs`, `hop logs` and `hop logs -f` through the HopOS leader to the
host. It needs a kernel that passes the keys above to Hop and reads them from
the QEMU bootargs (`HOPOS_DIR`, default `../../hop-os`).
