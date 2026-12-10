---
title: "Pooler Internals"
description: "How the Pooler works: who decides routing, how the in-pod manager applies it to ProxySQL, how accounts reach ProxySQL, and the safety properties behind each."
---

# Pooler internals

This page explains how a [Pooler](pooler.md) works inside. Read it if you
need to reason about a failover seen through the pooler, debug a routing or
account problem, or review the security of the setup. To deploy and configure
a Pooler, use the [Pooler page](pooler.md). The design record is
[design 046](https://github.com/cnmsql/cnmsql/blob/main/design/046-pooler.md).

## The parts

```mermaid
flowchart LR
    subgraph Operator
        PC["Pooler controller"]
    end
    subgraph Cluster["Cluster instances"]
        IM["instance manager<br/>:8080"]
        MY["mysqld"]
    end
    subgraph Pod["ProxySQL pod (one per instance)"]
        M["cnmsql manager<br/>pooler run (PID 1)"]
        P["proxysql<br/>6033 / 6034"]
        A["admin 127.0.0.1:6032"]
    end
    App["Application"] -->|"Service :3306 / :3307"| P
    PC -->|"status.servers"| Pooler[("Pooler object")]
    Pooler -->|"watch"| M
    M -->|"SQL"| A
    A --- P
    M -->|"GET /pooler/users<br/>CN cnmsql-pooler"| IM
    P -->|"TLS"| MY
    PC -->|"GET /applied :8081"| M
```

- **The Pooler controller**, in the operator, owns the Deployment, Service,
  identity and certificates of each Pooler. It computes the routing table and
  writes it to `status.servers`. It is the only writer of Pooler objects:
  the Cluster controller never touches them.
- **The manager** in each ProxySQL pod is the same binary as the operator and
  the instance manager. The `bootstrap-controller` init container copies it
  into the pod, as for instance Pods, and the container runs `manager pooler
  run` as PID 1. It starts `proxysql` as a child process, watches its own
  Pooler, and applies the routing table, parameters, pause state and accounts
  through ProxySQL's admin interface.
- **ProxySQL** serves clients on 6033 (Service port 3306) and 6034 (Service
  port 3307). The admin interface listens on `127.0.0.1:6032` only, and its
  password is generated per Pooler and never leaves the pod.

## Routing: the operator decides, ProxySQL applies

ProxySQL's own topology detection (`mysql_replication_hostgroups`, which picks
the writer from `read_only`) is never configured. If ProxySQL could pick the
writer, a partitioned old primary still reporting `read_only=0` would become a
second writer behind the proxy. ProxySQL also does not route to the
Cluster's `rw`/`ro` Services. kube-proxy picks a pod per TCP connection, so
ProxySQL's long-lived backend connections would stay on whatever pod they
first reached, including a demoted primary.

Instead, the Pooler controller lists every instance in the routing table by
its own instance Service. It derives the table from the Cluster's
`status.currentPrimary`, `status.targetPrimary`, fencing and Pod readiness:

| Hostgroup (ProxySQL id) | Serves | Lists |
|---|---|---|
| `writer` (10) | port 3306 | `status.currentPrimary` only. `ONLINE` while its Pod is Ready, it is not fenced, no switchover is in progress (`currentPrimary == targetPrimary`) and the Cluster is not a replica cluster. `OFFLINE_HARD` while fenced or being switched away from. `OFFLINE_SOFT` when only not Ready. |
| `splitReader` (20) | `SELECT` on port 3306 with `readWriteSplit` | Ready, unfenced replicas at weight 1000, and the primary at weight 1 while it is Ready, unfenced and not being switched away from. |
| `replica` (30) | port 3307 | Ready, unfenced replicas only, never the primary. |

Replicas that are not Ready are `OFFLINE_SOFT`, so ProxySQL drains them.
Fenced replicas are `OFFLINE_HARD`, which closes their backend connections.
Pods that are gone or being deleted are not listed. Group Replication and
MariaDB use the same table, with the GR primary as `currentPrimary`.
ProxySQL's Group Replication hostgroups are not used.

The query rules are owned by the operator:

- On port 3306, every account's `default_hostgroup` is the writer, with
  `transaction_persistent=1`. With `readWriteSplit.enabled`, two rules are
  added: `SELECT ... FOR UPDATE`, `FOR SHARE` and `LOCK IN SHARE MODE` go to
  the writer, then any other `SELECT` goes to `splitReader`.
- On port 3307, one rule sends everything to `replica`. It is installed even
  with `readOnlyPort: false`, which only removes the Service port. ProxySQL
  still listens on 6034, and a client that reaches the pod IP must never fall
  through to the writer.

### How fast routing follows a failover

The Pooler controller watches Clusters and instance Pods, and maps them to
Poolers through an index on `spec.cluster`. Each reconcile writes
`status.servers` and the `WriterAvailable` condition first, from the API
server alone, before it calls the primary or the pooler pods. A slow or
unreachable instance never holds back a routing change, and the controller
runs up to four reconciles at once so that one stuck Pooler does not delay
the others.

The manager watches its Pooler through a cache limited to that one object. Its
Role grants nothing else. On every change it writes `mysql_servers`,
`mysql_query_rules` and the `mysql-*` parameters, then loads them to runtime.
A failed apply is retried every 5 seconds. Routing therefore lags the
operator's decision by one watch event, not by a probe period.

While the writer hostgroup is empty, ProxySQL holds new queries for up to
`mysql-connect_timeout_server_max` (10 seconds, set by the manager in
`proxysql.cnf` and tunable through `spec.proxysql.parameters`). A switchover
that completes in that window looks like a stall to clients.

ProxySQL resolves server names through its own DNS cache. The routing table
names each instance by its headless Service, and a recreated pod returns under
the same name with a new address. `proxysql.cnf` therefore refreshes the cache
every second, with a 10-second TTL, instead of using ProxySQL's 60-second
refresh and 5-minute TTL. The test
`pkg/pooler/config_integration_test.go` replaces a backend under the same name
and checks that ProxySQL follows it.

### Safety does not depend on routing

A pooler pod whose watch has stalled can keep a demoted or partitioned
primary in its writer hostgroup for a while, just as an existing connection
through the `rw` Service stays on the old primary. Writes stay safe because of
the guards that already protect direct clients: demotion sets
`super_read_only` before the new primary is promoted, and a primary cut off
from the API server isolates itself. Pooler routing decides where new queries
go quickly. It is not a fence, so switchovers and failovers do not wait for
it.

ProxySQL's ping and connect checks stay on, through the privilege-less
`cnmsql_pooler_monitor` account. They can shun a server that stops answering
faster than Kubernetes readiness would. They never add a server the operator
did not list.

### Knowing what each pod runs

The manager and the operator compute the same routing hash: SHA-256 over the
servers, the split settings, `readOnlyPort`, the ProxySQL parameters and
`paused`. The input is canonicalized, so map order and defaulted fields do not
change the hash. After an apply, the manager serves the hash on
`GET /applied` on the health port (8081). The controller reads it from every
pod, at most eight at a time, and sets `RoutingApplied` when every pod
reports the hash of the current spec and status.

If ProxySQL loses its runtime state (the child process restarted), the
manager forgets the applied hash and the pod turns unready until the routing
and accounts are applied again.

## Accounts

ProxySQL authenticates clients itself, so every account must be listed in its
`mysql_users` table. The pooler copies them from `mysql.user` on the Cluster.
Nobody declares them to the Pooler.

```mermaid
sequenceDiagram
    participant M as Pooler manager
    participant IM as Instance manager (writer)
    participant P as ProxySQL admin
    M->>IM: GET /pooler/users (mTLS, CN cnmsql-pooler)
    IM-->>M: name, plugin, hex(authentication_string), ssl; skipped names
    M->>P: INSERT/UPDATE/DELETE mysql_users (UNHEX)
    M->>P: LOAD MYSQL USERS TO RUNTIME
```

- **The route.** `GET /pooler/users` on the instance manager returns, for each
  account that can be proxied, its name, plugin and hex-encoded
  `authentication_string`, and the names of the accounts it skipped with the
  reason. A client certificate with CN `cnmsql-pooler` may call this route
  and nothing else. The response is never logged.
- **The filter.** An account is returned only if it is not reserved (`mysql.*`
  and every `cnmsql_` account, which covers the operator's own accounts and
  the monitor account), its host is `'%'`, its plugin is
  `caching_sha2_password` or `mysql_native_password`, it is not locked, and
  its `ssl_type` is empty or `ANY`. `REQUIRE SSL` accounts are written with
  `use_ssl=1`, so ProxySQL refuses them without client TLS.
- **Where it reads.** The manager reads from the `ONLINE` writer in
  `status.servers`, or from the first `ONLINE` reader during a switchover,
  since accounts replicate. If no instance is `ONLINE` or the read fails, the
  accounts already in ProxySQL are kept: an empty answer would delete them
  all.
- **When.** At start, every 30 seconds, and when the Pooler's
  `mysql.cnmsql.co/sync-users` annotation changes. The DatabaseUser
  controller bumps that annotation on the Cluster's Poolers on every change,
  and the manager runs at most one triggered sync every 2 seconds. Until the
  first sync succeeds it retries every 5 seconds.
- **Only changed rows are written**, and nothing is saved to disk
  (`SAVE ... TO DISK` is never run). Reloading an unchanged hash keeps the
  clear-text password ProxySQL captured at login.

The operator fetches the skipped accounts with its own client certificate, at
most every 30 seconds per Pooler or when the annotation changes, and writes
them to `status.skippedUsers` with names and reasons only.

### Why the first login needs TLS

ProxySQL can check a `caching_sha2_password` hash, but it opens backend
connections with the clear-text password, which it learns only from a full
authentication. A full authentication needs TLS, because ProxySQL does not
serve the RSA public key for the non-TLS exchange. After one TLS login it
keeps the clear text in memory, and non-TLS logins work until the pod restarts
or the hash changes. This is also why a user's backend pool starts filling
only after that user's first login since the pod started.

### The monitor account

`cnmsql_pooler_monitor@'%'` has no grants. It only connects and pings. Its
password is in the `<cluster>-pooler-monitor` Secret, owned by the Cluster and
shared by all its Poolers. The operator creates the account on the primary
through the instance manager. It checks the account at most every 10 minutes
while the Secret is unchanged, and waits 30 seconds after a failed attempt.
The Secret's `enabled` key says whether the account exists. On a replica
cluster the primary is read-only and gets its accounts from its source, so
`enabled` stays `"false"` and ProxySQL's monitor stays off until promotion.
The manager re-reads the mounted Secret and turns the monitor on or off
through the admin interface.

## TLS

| Leg | Certificate | Verified against |
|---|---|---|
| Client → ProxySQL | `<pooler>-server`, or `spec.certificates.serverTLSSecret` | — (clients choose) |
| ProxySQL → mysqld | `<pooler>-client` (CN `cnmsql-pooler`), or `spec.certificates.clientTLSSecret` | the Cluster CA |
| Manager → instance manager | the same client certificate | the Cluster CA, for the instance's name |

The operator issues both certificates from the Cluster's CA Issuer unless you
supply them. A Cluster that brings its own CA has no Issuer, so it needs both
Secrets. A Cluster with `spec.certificates.clientCASecret` verifies client
certificates against a CA the Issuer does not sign with, so it needs
`clientTLSSecret`. The webhook enforces both cases. A Cluster's own server
certificate may not carry CN `cnmsql-pooler`. The operator blocks such a
Cluster, because that certificate would pass the instance manager's pooler
allowlist.

The cert-manager Secrets get the Pooler as an owner, so they go with it.
Renewed certificates are loaded with `PROXYSQL RELOAD TLS`, without a restart.

## The pod

- The container runs as uid 999, never root. The manager writes
  `proxysql.cnf` (mode 0600) and the ProxySQL data directory on emptyDir
  volumes. It drops a database left by a previous run of the container, so
  `proxysql.cnf` is always authoritative.
- The manager reads `admin-version` and refuses to become ready below
  ProxySQL 3.0. The `UnsupportedVersion` condition gives the reason. ProxySQL
  2.7 rejects MySQL 9's default `caching_sha2_password` hashes.
- `/healthz` reports that the ProxySQL child runs. `/readyz` reports that
  routing and accounts were applied at least once, the version is supported,
  and a socket listens on the main port. The manager reads that from
  `/proc/net/tcp` and does not connect, because ProxySQL logs a warning for
  every connection that closes before its handshake. ProxySQL runs with
  `--exit-on-error`, and the
  manager exits when the child exits, so a crash restarts the container
  instead of leaving it degraded.
- The REST API (port 6070) is on only for the Prometheus `/metrics`
  endpoint. `spec.monitoring.enablePodMonitor` creates a PodMonitor for it.
- `preStop` runs `PROXYSQL PAUSE` and waits for client connections to drain,
  within the 60-second grace period. The Deployment rolls with
  `maxUnavailable: 0` and `maxSurge: 1`, so an image change or an operator
  upgrade (which changes the init container image) replaces one pod at a
  time.

## What is trusted

- **Password hashes leave mysqld.** They live in the manager's memory and
  ProxySQL's memory, never in logs, Kubernetes objects or on disk. They can
  be cracked offline, so the `/pooler/users` route, the `cnmsql-pooler`
  certificate and the pooler pods are as sensitive as `mysql.user`. Whoever
  can create or edit a Pooler chooses the image those pods run (see [who may
  create or edit a Pooler](pooler.md#who-may-create-or-edit-a-pooler)).
- **Host restrictions do not apply through the pooler.** mysqld sees every
  proxied connection as coming from the pooler pod, which is why only `'%'`
  accounts are proxied.
- **Client certificates do not apply through the pooler.** Every backend
  connection presents the pooler's own certificate, which would satisfy
  `REQUIRE X509` for a client that only knows the password. Such accounts are
  skipped.
- **Operator accounts are never reachable.** Every `cnmsql_` account is
  filtered out by the instance manager before the response leaves it.

## Known gaps

- **`ReadYourWrites` is not implemented.** The API accepts the value and the
  webhook refuses it. The planned design uses ProxySQL's GTID-aware routing,
  with the instance manager serving the GTID feed. MariaDB will not support
  it.
- **No in-place upgrade for pooler pods.** An operator upgrade rolls them,
  and client connections on a pod that exits are lost.
- **Stale password window.** After `ALTER USER`, the old password passes the
  pooler until the next sync, up to 30 seconds for accounts that no
  DatabaseUser manages.
- **Parameters removed from `spec.proxysql.parameters`** keep their runtime
  value until the pods restart.

## Where to look in the code

| Concern | Code |
|---|---|
| API and defaults | `api/v1alpha1/pooler_types.go`, `pooler_funcs.go` |
| Webhook | `internal/webhook/v1alpha1/pooler_webhook.go` |
| Owned resources | `internal/controller/pooler_resources.go` |
| Routing table | `internal/controller/pooler_routing.go` |
| Status, `RoutingApplied`, skipped users | `internal/controller/pooler_status.go` |
| Monitor account | `internal/controller/pooler_monitor_account.go` |
| In-pod manager | `pkg/pooler/runner.go`, `health.go`, `hash.go` |
| ProxySQL admin writes and query rules | `pkg/pooler/admin/` |
| Account sync | `pkg/pooler/usersync.go` |
| `/pooler/users` route and allowlist | `pkg/management/mysql/webserver/` |
