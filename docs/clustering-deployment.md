# Concurrency, Roles & Clustered Deployment

This document explains how a Joxette process uses concurrency internally, how
work is split across instances using **roles**, what actually coordinates
multiple instances, and how to deploy single-node and multi-node topologies —
on Kubernetes or plain hosts.

It deliberately does **not** repeat the catalog backend migration runbook — see
[`catalog-scaling.md`](catalog-scaling.md), which is a prerequisite for any
multi-instance deployment.

---

## TL;DR

- **One process = one virtual-thread runtime + one serialized DuckDB writer.**
  Inside a process there is no shared-state contention to worry about: all DuckLake
  writes funnel through a single bounded channel drained by one virtual thread.
- **The embedded DuckDB catalog is single-writer per file.** Two processes
  pointed at the same embedded catalog file **will corrupt it**. Horizontal
  scale-out therefore requires a shared catalog backend — **Quack (Stage 2)** or
  **PostgreSQL (Stage 3)** — from [`catalog-scaling.md`](catalog-scaling.md).
- **Roles label tiers; only `compaction` is enforced.** `joxette.roles`
  (`recorder`, `entity-router`, `compaction`, `replay`, default `all`) becomes
  the node's Pekko cluster roles. Today only `compaction` changes behaviour: the
  compaction singleton, its cron, the file-count monitor and the retention cron
  run only on nodes with it (§3). Scale recorders and replay nodes horizontally;
  keep compaction to a single active node.
- **Cross-process coordination runs through the shared catalog, not Pekko.**
  Each process currently forms its **own single-node Pekko cluster** (see
  [Pekko: current single-node model](#pekko-current-single-node-model)). What
  genuinely coordinates instances today is: the **Kafka consumer group**
  (partition balancing across recorders), the **`compaction_locks`** table
  (per-target mutual exclusion), and the **`joxette_instances`** heartbeat
  registry (observability).

---

## 1. Concurrency model (within one process)

Joxette runs on **Java 25 virtual threads** under Spring Boot 4. Every HTTP
request, Kafka poll loop, scheduled job, and Jox pipeline fiber is a virtual
thread, so blocking I/O (Kafka poll, DuckDB JDBC, S3 reads) is cheap and needs
no reactive/callback style.

### The single-writer write channel

DuckDB enforces single-writer semantics. Rather than locking at the JDBC layer,
**all writes funnel through one bounded [Jox](https://jox.softwaremill.com/)
channel** (`DuckLakeWriteChannel`) drained by **one dedicated virtual thread**
(`joxette-write-drain`):

```
Kafka VT 1 ──┐
Kafka VT 2 ──┼──▶ Channel<WriteBatch> (bounded) ──▶ drain VT ──▶ DuckDB / DuckLake
Kafka VT N ──┘                                                   (general + entity writers)
```

- **Reads bypass the channel.** Each replay request opens its own `Statement`
  on the shared connection; concurrent reads are safe in DuckDB.
- **Backpressure is implicit.** When writes are slow the channel fills, Jox
  `send` blocks the producing virtual thread, the Kafka poll loop stalls, and
  consumer lag rises. Lag is the observable pressure valve — there is no
  separate flow-control protocol.

Key tunables (`joxette.threading.*`):

| Property | Default | Effect |
|---|---|---|
| `write-channel-capacity` | `128` | Bounded write-channel slots; raise if write bursts cause avoidable lag |
| `compaction-thread-type` | `virtual` | Set `platform` only if a compaction library pins virtual threads |

Recording batches flush on size or time (`joxette.recording.batch-size`,
default `10000`; `batch-timeout-ms`, default `250` ms).

Fetch throughput tunables (`joxette.kafka.*`):

| Property | Default | Effect |
|---|---|---|
| `fetch-min-bytes` | `65536` | Bytes the broker must have ready before responding to a fetch; higher = fewer round-trips during catchup |
| `fetch-max-wait-ms` | `100` | Max time broker waits to satisfy `fetch-min-bytes`; caps latency on quiet topics |

### Pekko's role in concurrency

Pekko actors are used for **supervision and lifecycle**, not throughput. The
actor dispatcher is intentionally tiny (`fixed-pool-size = 4`) because actors
only route messages; all heavy work is offloaded to virtual threads via
`context.pipeToSelf(CompletableFuture.supplyAsync(…, pekkoVtExecutor), …)`.

Two coordinator actors run under the system guardian:

- **`RecordingCoordinatorActor`** — manages one `TopicLifecycleActor` child per
  topic. Each child runs `TopicRecorder` on a VT with Pekko exponential-backoff
  restart on failure.
- **`ReplayCoordinatorActor`** — manages one `ReplayActor` child per active
  replay-to-topic SSE request. Each child runs `FlowReplayEngine` (Jox supervised
  scope) on a VT. When the SSE client disconnects, `SseEmitter.onCompletion` tells
  the coordinator `CancelReplay(id)`, which interrupts the VT — the Jox scope
  propagates cancellation to the DuckDB read immediately. Completed/cancelled
  entries linger in the coordinator for 30 s (visible in the live flow map) then
  are evicted.

---

## 2. The single-writer catalog constraint (read this first)

This is the constraint that shapes every clustered deployment.

DuckLake stores table data as Parquet on object storage, but it needs a
**catalog database** for metadata, inlined rows, and snapshots. The catalog
backend is chosen automatically from the URI scheme of `joxette.catalog.path`:

| `joxette.catalog.path` | Backend | Processes that can share it |
|---|---|---|
| `./data/joxette.ducklake` (file / no scheme) | `EMBEDDED_DUCKDB` | **Exactly one** |
| `quack://host:port/…` | `QUACK` (DuckDB 1.5.3+, beta) | Many |
| `postgresql://host/db` | `POSTGRESQL` | Many (HA-capable) |

> **A second process pointed at the same embedded `.ducklake` file will corrupt
> it.** Stage 1 (embedded) is single-instance only. Any topology with more than
> one Joxette process **must** first move the catalog to Quack or PostgreSQL per
> [`catalog-scaling.md`](catalog-scaling.md). Object storage (the Parquet data
> path) is always shared and safe; it is only the catalog that is single-writer
> at Stage 1.

Readiness reflects catalog health: `DuckLakeManager.initialize()` fails the
Spring context if `ATTACH` fails, and `CatalogHealthIndicator` surfaces it at
`GET /actuator/health/readiness`.

---

## 3. Instance roles

`joxette.roles` (a list; env `JOXETTE_ROLES`, comma-separated) names this node's
roles. Unset, empty, or containing `all` means every role, so local runs, docker
compose and the embedded all-in-one pod behave as before. The effective set is
also passed to Pekko as `pekko.cluster.roles`, so `Member.getRoles()` (and
`GET /instances/topology`) shows it (Pekko adds its own `dc-default`).

**Only `compaction` is enforced.** `recorder`, `entity-router` and `replay` are
labels for now: every node still runs Kafka consumers (unless
`joxette.recording.enabled=false`) and the replay API (unless
`joxette.replay.enabled=false`).

| Role | Effect today | Component(s) |
|---|---|---|
| `compaction` | **Enforced.** The compaction singleton (and its cron), the file-count-triggered compaction monitor and the retention cron run only on nodes with this role | `CompactionSingletonActor` (`ClusterSingletonSettings.withRole("compaction")`), `CassetteFileCountMonitor` and `RetentionScheduler` (`@ConditionalOnCompactionRole`) |
| `recorder` | Label only | — |
| `entity-router` | Label only | — |
| `replay` | Label only (use `joxette.replay.enabled`) | — |
| `all` | Alias for all four roles (default) | — |

`joxette.compaction.enabled=false` still turns off the cron, the file-count
monitor and the retention cron on a node that has the role.

### Where compaction runs

- **`catalog` mode** (default; each process is its own one-member cluster): a
  node without the `compaction` role never hosts the compaction singleton, so no
  compaction cron, threshold check or retention cron runs there.
- **`pekko-management` mode** (shared cluster): the singleton is restricted to
  the `compaction` role, so it runs on the oldest Up member that has it, and
  moves to another such member if that one leaves.

### `POST /compaction/trigger` on a node without the role

- **`pekko-management` mode:** the trigger goes to the compaction singleton
  through its proxy, wherever it runs, exactly as before. If no reachable, Up
  member has the `compaction` role the endpoint answers **503**
  (`ERR_UPSTREAM_UNAVAILABLE`) instead of waiting out the proxy ask timeout.
- **`catalog` mode:** a node with the role runs the trigger locally. A node
  without it **forwards** the request when `joxette.compaction.trigger-endpoint`
  is set: `POST <endpoint>/v1/compaction/trigger` with the same JSON body, the
  caller's `X-API-Key` / `Authorization` (and `traceparent`) headers passed
  through, and `X-Joxette-Forwarded: 1`. The compaction node's status and body
  (202 run, 409/400/503 ProblemDetail) are relayed unchanged. Connect timeout is
  2 s and read timeout 15 s; a connection failure or timeout becomes **503**
  naming the URL. A request that already carries `X-Joxette-Forwarded` and lands
  on another node without the role gets **503** instead of a second hop. This
  only happens when the endpoint points at a Service that also selects other
  tiers.
  Without the endpoint the node answers **503**. The detail names the live
  instances that have the role (from `joxette_instances`) and says to send
  `POST /v1/compaction/trigger` to one of them.

  **Helm/operator:** with a shared catalog, the main Service load-balances
  across every tier. The chart and the operator therefore add a
  **compaction-tier Service, `<fullname>-compaction`** (selector
  `app.kubernetes.io/component: compaction`) and set
  `JOXETTE_COMPACTION_TRIGGER-ENDPOINT=http://<fullname>-compaction:8080` on every
  pod. A trigger sent through the main Service, including the UI's Trigger
  button, is forwarded to the compaction tier, i.e.
  `http://<fullname>-compaction:8080/v1/compaction/trigger`. The embedded
  all-in-one pod has every role and needs nothing.

`POST /compaction/trigger-retention` and `POST /compaction/trigger-reconciliation`
are not gated or forwarded: they run locally on whichever node receives them
(per-target `compaction_locks` still apply).

### Missing compaction node

`GET /health` reports this node's own `roles` (effective set),
`compactionEnabled` (this node runs the scheduled jobs: `joxette.compaction.enabled`
**and** the role) and the cluster-level `compactionNodeAvailable`:

- `catalog` mode: this node has the role, or some `alive` row in
  `joxette_instances` does. Each instance records its effective roles in the
  `node_roles` column on every upsert; rows from older versions (no roles) count
  as having every role, since those processes ran everything.
- `pekko-management` mode: some reachable, Up cluster member has the role.

It is informational and never makes the node unhealthy. When no node has the
role a WARN is logged at most once every 5 minutes, and an INFO when one is back.
In `pekko-management` mode the check runs on membership/reachability changes, so
a cluster that never changes after the first WARN is not re-warned. In `catalog`
mode it runs on every registry heartbeat (30 s) and only WARNs once the role has
been missing for 3 consecutive heartbeats and at least 2 minutes after startup,
which keeps the compaction tier's `Recreate` rollout quiet. The registry snapshot
is read on the health `duplicate()` connection. A failed read keeps the last good
snapshot rather than reporting "no compaction node".

`compaction_enabled` in `joxette_instances` (and the Cluster page badge) has the
same meaning as `compactionEnabled` above. `GET /compaction/status` and
`GET /compaction/retention-status` return `nextScheduledRun: null` on nodes where
that cron does not run (catalog mode without the role or with
`compaction.enabled=false`; retention likewise in both modes). In
`pekko-management` mode the compaction schedule is still reported, because the
cron runs on whichever member hosts the singleton.

The active set is logged at startup (`Starting Joxette with roles: […]`);
unknown role names are logged as a WARN and passed to Pekko as-is.

```yaml
# All-in-one (default)
joxette: { roles: [all] }

# Write node — no compaction (recorder/entity-router are labels)
joxette: { roles: [recorder, entity-router] }

# Single compaction/maintenance node
joxette: { roles: [compaction] }

# Read node — no compaction; also set joxette.recording.enabled=false
joxette: { roles: [replay] }
```

### Rolling upgrade to role-restricted compaction (`pekko-management`)

Pods from before this change run an unrestricted compaction singleton manager;
new pods run one restricted to the `compaction` role. While both versions are in
the cluster, two singleton instances can briefly run at once (the oldest member
overall, and the oldest `compaction` member). Per-target `compaction_locks` keep
two merges off the same table. If strict single-runner exclusivity matters for
that window, do a full restart (scale to zero, then up) instead of a rolling
update. Catalog mode is unaffected: each process was already its own singleton.

### Rolling upgrade to the flat `ix_stamp` index column

Nodes from before `ix_stamp` scrub general rows with `SET metadata = NULL` only.
A GDPR delete, entity truncate or entity-type delete served by such a node while
newer nodes already write `ix_stamp` (also after a rollback and a second
upgrade) leaves rows that newer nodes' index reads would misread. Finish the
upgrade before serving those operations, or keep
`joxette.index.read-enabled=false` until every node runs the new version. Each
node's startup repair (`IxStampRepair`, background, own connection) clears the
leftovers at its next restart; see
[`metadata-index.md`](metadata-index.md), "Rolling upgrade: scrubs by older nodes".

### Follow-ups

`ReconciliationScheduler` is gated only by `joxette.reconciliation.enabled`, not
by the role; it runs on every node. Gating it is a follow-up.

Only `compaction` is enforced. Gating Kafka consumers on `recorder`, entity
routing on `entity-router` and the replay API on `replay` is not implemented;
until then use `joxette.recording.enabled` and `joxette.replay.enabled` for
those tiers. (ADR-0001 removed the earlier static role system; the `compaction`
role is a narrow exception to it, because the singleton needs a placement rule
in a shared cluster.)

---

## 4. What actually coordinates multiple instances

Three independent mechanisms, none of which require a multi-node Pekko cluster:

### 4.1 Kafka consumer group (recorder fan-out)

All `recorder` nodes join the same consumer group
(`joxette.kafka.consumer-group`). Kafka assigns topic partitions across them, so
adding recorder pods spreads partitions automatically. Joxette uses the
**KIP-848 cooperative protocol** (`group-protocol: consumer`) so a rebalance only
pauses the *revoked* partitions; non-revoked partitions keep flowing. Recording
is at-least-once; replay deduplicates on read by `(topic, partition, offset)`, so
duplicate delivery during a rebalance is harmless.

### 4.2 `compaction_locks` table (per-target mutual exclusion)

`ducklake_merge_adjacent_files` is **not safe to run in parallel on the same
table**. `CompactionLockManager` guards each target (entity type or topic) with a
row in the `compaction_locks` table (plain DuckDB, not DuckLake):

- Acquire via `INSERT … ON CONFLICT DO NOTHING` then confirm ownership.
- Heartbeat every `HEARTBEAT_INTERVAL_MINUTES` (10) from a dedicated VT, refreshing
  `expires_at` **between** merges. It is opportunistic, not a guarantee: the
  heartbeat's `refresh()` call and the merge's SQL both run under
  `synchronized(duckDB)` on this instance's single embedded-mode JDBC connection
  (see the "DuckDB Connection Model" section of `CLAUDE.md`), so a heartbeat tick
  that fires while a merge is still executing simply blocks until that merge's
  synchronized block exits — it cannot land, and so cannot extend the TTL,
  *during* an in-progress merge. **The lock TTL (`joxette.compaction.lock-ttl-minutes`,
  default 240) — not the heartbeat — is therefore the real safety margin**
  against a merge outliving its lock and being stolen mid-merge by another
  instance: set it comfortably above the worst-case end-to-end duration of a
  single `ducklake_merge_adjacent_files` call for your data volumes, not just
  above the typical case.
- Targets already locked by another instance are **silently skipped** and counted
  as skipped in the run result.
- **Dead-instance cleanup**: `CompactionLockManager.cleanLocksForDeadInstances()`
  reclaims locks left behind by an instance that crashed or was rescheduled,
  rather than waiting out the full `lock-ttl-minutes`. It runs at startup and
  opportunistically at the top of every compaction run. A lock's owning
  `instance_id` is judged dead by reading that instance's
  `InstanceRecord.lastHeartbeat()` (from `joxette_instances`, §4.3) directly and
  comparing it against `joxette.compaction.dead-instance-threshold-minutes`
  (default **30**) — **not** by checking `InstanceRecord.status()`. `status()` is
  computed from `InstanceRegistry`'s own 90-second `ALIVE_THRESHOLD` (§4.3), which
  exists for a different purpose — `GET /instances` dashboard freshness — and is
  tuned for the ~30 s heartbeat cadence, not for a safety-critical
  lock-reclamation decision. Since `InstanceRegistry.sendHeartbeat()` and the
  merge SQL both execute under the same `synchronized(duckDB)` monitor on the
  single embedded-mode connection, a merge that legitimately runs past 90 seconds
  (routine, given the 240-minute `lock-ttl-minutes` default above) blocks the
  heartbeat thread and would make `status()` report `"stale"` for a healthy,
  actively-merging instance. Using `status()` here would let any other instance's
  cleanup sweep steal — and corrupt — that live merge's lock. The separate,
  more generous `dead-instance-threshold-minutes` avoids that: it is deliberately
  independent of `InstanceRegistry`'s own alive/stale thresholds, sized to be
  comfortably longer than any single merge should block a heartbeat, and
  comfortably shorter than `lock-ttl-minutes` so a genuinely dead instance's lock
  is usually reclaimed by this check well before the TTL would have expired it
  anyway.
- **The age check narrows the exposure window, it does not eliminate it.** The
  DELETE also requires the lock row's own `acquired_at` to be older than
  `dead-instance-threshold-minutes` — not just the owner being absent from the
  live registry — closing two premature-reclaim failure modes:
  `InstanceRegistry.reapStaleInstances()` deleting a `joxette_instances` row
  after only 2 minutes of heartbeat silence (run at *every* instance's
  startup, not just the affected one), and `listAll()` swallowing a transient
  `SQLException` and returning an empty live set. Both are closed **only for
  locks younger than `dead-instance-threshold-minutes`**: a merge that
  legitimately runs longer than that threshold — routine, given the 240-minute
  `lock-ttl-minutes` default — will have both `lastHeartbeat` and `acquired_at`
  age past it regardless of instance health, so a coincident premature reap or
  transient `listAll()` failure in that window can still steal (and corrupt) a
  live, actively-merging instance's lock. Deployments whose merges routinely
  run longer than the default 30-minute `dead-instance-threshold-minutes`
  should raise it toward `lock-ttl-minutes` to keep this window comfortably
  shorter than a typical merge, or accept the residual risk.

Because the lock lives in the shared catalog, it works across processes **when the
catalog is shared (Stage 2/3)**. This is what makes it safe even if more than one
`compaction`-role node is running (in `catalog` mode each such node runs its own
singleton and cron).

### 4.3 `joxette_instances` heartbeat registry (observability)

Every instance upserts a row (`instance_id = hostname:pid`, roles,
`catalog_backend`, `started_at`, `last_heartbeat`, `kafka_assignments`) and
refreshes `last_heartbeat` every **30 s**. Rows stale for >90 s are reported as
`stale`; rows older than 2 min are reaped at the next startup. These 90 s/2 min
thresholds are for dashboard freshness and startup reaping only — §4.2's
dead-instance lock cleanup deliberately uses a separate, more generous
`dead-instance-threshold-minutes` (default 30) against the same `last_heartbeat`
column, so a merge that blocks the heartbeat thread past 90 s is never mistaken
for a dead instance. Surfaced at:

| Endpoint | Source | Resolution |
|---|---|---|
| `GET /instances` | `joxette_instances` table | 30 s heartbeat |
| `GET /instances/topology` | live Pekko membership (this process only — see below) | ~10 s phi-accrual |
| `GET /instances/cluster-state` | unified self + registry + topology + active replays | — |
| `GET /instances/live-metrics` | SSE, cluster-state every 2 s | streaming |

### Pekko: current single-node model

> **Important.** Each Joxette process starts its ActorSystem with
> `seed-nodes = []` and then issues a **programmatic self-join**
> (`Cluster.manager().tell(Join.create(self))` in `PekkoConfig`). This means
> **every process forms its own one-member cluster** — separate pods do **not**
> currently discover each other or form a shared Pekko cluster.

Consequences for deployment:

- The **`ClusterSingleton` compaction actor is per-process**, not cluster-wide. It
  prevents overlapping compaction *within* a process; it does **not** elect a
  single compaction node across pods. It only runs in processes with the
  `compaction` role (§3).
- Cross-pod compaction safety comes from the **`compaction_locks` table**
  (§4.2), not from Pekko. The practical rule is therefore: **run exactly one
  `compaction`-role node**, and rely on the lock table as a backstop.
- The Split-Brain Resolver (`keep-majority`) and phi-accrual failure detector in
  `pekko.conf` are configured but are effectively no-ops in a one-member cluster.

Forming a real multi-node Pekko cluster (shared seed nodes / discovery) is a
future enhancement; see [Current limitations](#current-limitations). Until then,
plan topologies around the catalog and Kafka consumer group, treating Pekko as
intra-process supervision.

---

## 5. Deployment topologies

### 5.1 Single instance (default, Stage 1)

One process, `roles: [all]`, embedded catalog. Simplest and fully featured;
the only option while on the embedded catalog. Suitable for dev, small volumes,
and single-VM production.

```
            ┌──────────────────────────┐
 Kafka ───▶ │ Joxette (all roles)      │ ───▶ object storage (Parquet)
            │  embedded .ducklake file │
 REST  ───▶ │  + replay API            │
            └──────────────────────────┘
```

### 5.2 Role-split scale-out (Stage 2/3 catalog required)

Once the catalog is on Quack or PostgreSQL, split by role and scale the
stateless tiers:

```
                         shared catalog (Quack / PostgreSQL)
                                    ▲     ▲     ▲
                  ┌─────────────────┘     │     └─────────────────┐
        ┌─────────┴─────────┐   ┌─────────┴────────┐   ┌──────────┴─────────┐
Kafka ─▶│ recorder ×N       │   │ compaction ×1    │   │ replay ×M          │◀─ REST
        │ entity-router     │   │ (cron + locks)   │   │ (stateless reads)  │
        │ (consumer group)  │   └──────────────────┘   └────────────────────┘
        └───────────────────┘
                                    ▼  all tiers share ▼
                              object storage (Parquet data)
```

| Tier | Roles | Scaling | Notes |
|---|---|---|---|
| Recorders | `recorder`, `entity-router` | Horizontal — up to the partition count | Kafka consumer group balances partitions; KIP-848 rebalance |
| Replay API | `replay` | Horizontal — stateless | Reads only; put behind a load balancer |
| Compaction | `compaction` | **Exactly one** | The only tier that runs compaction/retention (role enforced); `compaction_locks` is the cross-pod backstop |

A pure write-only recorder node should also set `joxette.replay.enabled=false`.

---

## 6. Kubernetes deployment

There are no shipped manifests yet (see [Current limitations](#current-limitations));
the following are the patterns to apply. A **Kubernetes operator** that encodes
and enforces these patterns (including the catalog single-writer guardrail and
declarative topic/entity management) is designed in
[`operator-design.md`](operator-design.md).

### Workload kinds

- **Stage 1 / embedded catalog → single-replica `StatefulSet`** (or a
  `Deployment` with `replicas: 1` and `strategy: Recreate`). A `PersistentVolume`
  holds the `.ducklake` catalog file. **Never set `replicas > 1`** against an
  embedded catalog — it corrupts the file. Object storage holds the Parquet data.
- **Recorder tier (Stage 2/3) → `Deployment`**, `replicas` ≤ Kafka partition
  count. Stateless w.r.t. local disk (catalog is remote).
- **Replay tier → `Deployment`**, horizontally scalable, behind a `Service` /
  Ingress. Stateless.
- **Compaction tier → `Deployment` with `replicas: 1`** (the `compaction_locks`
  table tolerates a brief overlap during rollout, but steady-state should be one).

### Health probes

Map Spring Boot Actuator endpoints. The `liveness`/`readiness` probe groups are
auto-enabled when Spring Boot detects Kubernetes; elsewhere set
`management.endpoint.health.probes.enabled=true` (the base `/actuator/health`
endpoint is always available and already includes the `catalog` component).

```yaml
readinessProbe:
  httpGet: { path: /actuator/health/readiness, port: 8080 }
  # gates traffic on catalog ATTACH success
livenessProbe:
  httpGet: { path: /actuator/health/liveness, port: 8080 }
startupProbe:
  httpGet: { path: /actuator/health, port: 8080 }
  failureThreshold: 30        # allow time for catalog ATTACH + cluster self-join
```

### Graceful shutdown

Joxette drives an ordered 4-step shutdown on `SIGTERM` via `PekkoConfig.shutdown()`:

1. **Stop recorders** — `RecordingCoordinator.stopAll()` asks every
   `TopicLifecycleActor` to stop; waits for each recorder VT to exit and offsets
   to commit before proceeding.
2. **Cancel active replays** — `ReplayCoordinatorActor.CancelAll` interrupts every
   in-flight replay VT so the DuckDB connection is released before it closes.
3. **Drain write channel** — lets any in-flight DuckDB batches reach DuckLake
   before the catalog connection closes.
4. **Pekko coordinated shutdown** — cluster leave → exiting → actor-system
   terminate → Artery transport shutdown (≤20 s timeout).

Give pods enough grace to complete all four steps:

```yaml
terminationGracePeriodSeconds: 45
```

### Configuration via env vars

Spring relaxed binding maps env vars to properties:

| Property | Env var | Example |
|---|---|---|
| `joxette.roles` | `JOXETTE_ROLES` | `recorder,entity-router` |
| `joxette.catalog.path` | `JOXETTE_CATALOG_PATH` | `postgresql://pg/joxette` |
| `joxette.catalog.object-storage-path` | `JOXETTE_CATALOG_OBJECT-STORAGE-PATH` | `s3://bucket/joxette` |
| `joxette.kafka.bootstrap-servers` | `JOXETTE_KAFKA_BOOTSTRAP-SERVERS` | `kafka:9092` |
| `joxette.replay.enabled` | `JOXETTE_REPLAY_ENABLED` | `false` |
| `joxette.pekko.remote-port` | `JOXETTE_PEKKO_REMOTE-PORT` | `2551` |

S3/object-store credentials follow the DuckDB httpfs / SECRET model in
[`object-storage.md`](object-storage.md) (IRSA on EKS is supported).

### A note on Pekko remoting in containers

Because pods don't form a shared cluster today, **no headless Service or stable
remoting addressing is required** for correctness — `remote-port: 0`
(OS-assigned) is fine. If/when multi-node clustering lands, recorders/compaction
would need a headless `Service` and a fixed `joxette.pekko.remote-port` (e.g.
`2551`) so seed-node addresses are stable; set that now only if you are
pre-provisioning for it.

---

## 7. Deploying without Kubernetes

The same rules apply on VMs / bare metal / `docker compose`:

- **Single host:** run one `java -jar` (or `docker run`) with `roles: [all]` and
  an embedded catalog on local disk. This is what `docker-compose.yml` + `mvn
  spring-boot:run` give you for local dev.
- **Multiple hosts:** stand up PostgreSQL (or a Quack server) for the catalog,
  point every node's `joxette.catalog.path` at it, then start role-specialised
  processes (e.g. a `systemd` unit per role). One process per host keeps a clean
  `hostname:pid` identity in the registry.
- Put the `replay` nodes behind any TCP/HTTP load balancer; they are stateless.
- Keep a single `compaction` process.

---

## 8. Failure & recovery

| Event | Behaviour |
|---|---|
| Recorder pod dies | Kafka rebalances its partitions to surviving recorders (KIP-848, cooperative). Uncommitted offsets reprocess; read-side dedup absorbs duplicates. |
| Replay pod dies | Stateless — the load balancer drops it; in-flight SSE/NDJSON streams to that pod break and clients reconnect. |
| Compaction pod dies mid-run | Its `compaction_locks` rows are reclaimed by one of two independent mechanisms, whichever fires first: (1) **liveness-based** — `cleanLocksForDeadInstances()` (§4.2), run at every instance's startup and opportunistically at the top of every compaction run, reclaims a lock once its owner is both absent from the live `joxette_instances` registry *and* the lock row itself is older than `dead-instance-threshold-minutes` (default **30**) — usually well before the TTL expires it; or (2) **TTL-based** — `cleanExpiredLocks()` deletes any row whose `expires_at` has simply passed (default **240 min**), the backstop for a crash the liveness check somehow misses. Partial merges are safe either way (DuckLake is transactional). The next scheduled run resumes. |
| Catalog (Stage 2/3) unavailable | `CatalogHealthIndicator` reports `DOWN`; readiness fails and traffic is withheld until the catalog returns. |
| Whole catalog lost | Parquet data on object storage survives. Rebuild config via snapshot restore. Rebuild `known_entities` via `POST /cassettes/entities/rebuild-known-entities?recoverOrphanedFiles=true` — **the `recoverOrphanedFiles=true` flag is required for this scenario.** Without it the endpoint treats every entity table's zero row count as an intentional deletion (GDPR erase, truncate, retention) rather than catalog loss and rebuilds nothing, because "catalog lost, table recreated empty" and "this entity type genuinely never had data" are structurally indistinguishable from the zero-row count alone — the flag is how an operator asserts, after confirming catalog loss, which one this is. See [`catalog-scaling.md`](catalog-scaling.md). |

---

## 9. Configuration reference (clustering-relevant)

```yaml
joxette:
  roles: [all]                       # recorder | entity-router | compaction | replay | all
                                     # only 'compaction' is enforced (§3); also pekko.cluster.roles

  clustering:
    mode: catalog                    # catalog (self-join, default) | pekko-management (shared cluster)
    management-port: 7626            # pekko-management only: Cluster Bootstrap + health HTTP port
    service-name: joxette            # pekko-management only: discovery service name + label-selector arg
    pod-label-selector: "app.kubernetes.io/name=%s"   # pekko-management only
    required-contact-point-nr: 1     # pekko-management only: set to recorder/compaction tier replicas

  pekko:
    remote-port: 0                   # 0 = OS-assigned; set a fixed port only when pre-provisioning multi-node

  catalog:
    path: "./data/joxette.ducklake"  # file → EMBEDDED (1 process); quack:// or postgresql:// → shared
    object-storage-path: "s3://joxette-data/"

  kafka:
    bootstrap-servers: "localhost:9092"
    consumer-group: "joxette-recorder"       # shared across recorder nodes
    group-protocol: "consumer"               # KIP-848 cooperative rebalance
    fetch-min-bytes: 65536                   # batch fetches; 1 = Kafka default (respond immediately)
    fetch-max-wait-ms: 100                   # max broker wait for fetch-min-bytes

  threading:
    write-channel-capacity: 128
    compaction-thread-type: virtual

  recording:
    batch-size: 10000
    batch-timeout-ms: 250                    # reduced from 1000 ms for faster catchup

  compaction:
    schedule: "0 0 3 * * *"                  # daily 03:00 (Spring 6-field cron)
    lock-ttl-minutes: 240                    # must comfortably exceed worst-case merge
                                              # duration — the heartbeat cannot extend
                                              # it during an in-progress merge (see §4.2)
    dead-instance-threshold-minutes: 30      # cleanLocksForDeadInstances() dead-instance
                                              # check — independent of InstanceRegistry's
                                              # own 90s/2min alive/stale thresholds (§4.2)

  retention:
    schedule: "0 0 1 * * *"                  # daily 01:00 (before compaction)

  replay:
    enabled: true                            # false on pure write-only nodes
```

See also: [`catalog-scaling.md`](catalog-scaling.md) (catalog backends),
[`object-storage.md`](object-storage.md) (S3/GCS/Azure + IRSA),
[`error-handling.md`](error-handling.md) (RFC 7807 responses).

---

## Current limitations

These are known gaps as of this writing — documented so deployments don't assume
capabilities that aren't wired yet:

1. **Shared Pekko cluster is opt-in.** By default (`joxette.clustering.mode:
   catalog`) processes self-join one-member clusters (`seed-nodes = []`),
   `ClusterSingleton` is per-process, and cross-pod compaction safety relies on
   the `compaction_locks` table — so **run exactly one `compaction` node**
   (nodes without the role run no compaction).
   Setting `joxette.clustering.mode: pekko-management` engages Pekko Management
   Cluster Bootstrap + `kubernetes-api` discovery + a `coordination.k8s.io` Lease
   behind the SBR/singleton, forming a real shared cluster where the compaction
   singleton is genuinely cluster-wide and restricted to `compaction`-role members. This requires running in Kubernetes with
   the pod RBAC and headless Service described in
   [`operator-design.md`](operator-design.md) §8.2.
2. **No shipped Kubernetes/Helm manifests.** §6 describes the intended patterns
   and [`operator-design.md`](operator-design.md) designs an operator around them;
   neither manifests nor the operator are built yet.
3. **Embedded catalog is single-instance.** Multi-instance requires the Stage 2
   (Quack, beta) or Stage 3 (PostgreSQL) catalog backend first.
4. **Dead-instance lock reclamation has a residual theft window for unusually
   slow merges.** §4.2's `acquired_at`-age check closes the reaper-bypass and
   `listAll()` fail-open bugs only for locks younger than
   `dead-instance-threshold-minutes` (default 30). A merge that legitimately
   runs longer than that — expected, since `lock-ttl-minutes` defaults to 240
   minutes — can still have its lock stolen by a coincident premature reap or
   transient registry-read failure once both `lastHeartbeat` and `acquired_at`
   age past the threshold. Deployments with routinely slow merges should raise
   `dead-instance-threshold-minutes` toward `lock-ttl-minutes`.
