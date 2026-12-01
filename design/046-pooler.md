# 046 — Pooler (ProxySQL)

Status: accepted (2026-11-29)

Decided with the maintainer: ProxySQL; the operator computes routing and an
in-pod manager applies it; users copied from `mysql.user` through the
instance manager, `'%'` host only; read/write split opt-in, with
read-your-own-writes in the API but implemented as a follow-up; operator
upgrades roll pooler pods; `readOnlyPort` toggle. Builder-check calls made
by the author (maintainer to confirm): three hostgroups with 3307
replica-only; certificate-bound accounts skipped and `REQUIRE SSL` synced
with `use_ssl=1`; `clientTLSSecret` for Clusters with their own CA or client CA; routing
written only by the Pooler controller, with no failover barrier; Poolers
allowed on replica clusters with an empty writer hostgroup; development on
upstream `proxysql/proxysql:3.0.13`.

Related: issue #41, 001 (API design: `Pooler` deferred to its own milestone,
references a Cluster rather than being embedded), 002 (instance manager), 005
(rw/ro/r Services), 006 (switchover/failover), 012 (user-defined exposition,
"ProxySQL pooler services"), 018 (manager binary injection), 044 (semi-sync
degradation).

## Problem

Applications reach a cnmsql Cluster through the `rw`/`ro`/`r` Services. That
gives no connection reuse: every application connection is a mysqld thread,
and a fleet of application pods with their own pools can exhaust
`max_connections` or thrash thread creation. A failover or switchover is also
visible to clients as a burst of connection errors, because the `rw` Service
has no endpoint between the old primary losing its label and the new one
gaining it.

Users who want pooling today deploy ProxySQL by hand. They then have to keep
its server list and its users in step with the operator: who is primary, which
replicas are ready, which accounts exist. Getting that wrong routes writes to
a demoted primary.

## Goals

- A namespaced `Pooler` CRD that deploys and manages ProxySQL in front of one
  Cluster in the same namespace.
- Connection reuse and multiplexing between clients and mysqld.
- Routing that follows the operator's own view of the topology. ProxySQL
  never decides who the primary is.
- Clients see a failover or switchover as a short stall, not as errors,
  whenever the switch fits inside ProxySQL's wait window.
- Any MySQL account that can log in from anywhere (`'%'` host) works through
  the pooler without being declared to it, much as PgBouncer's `auth_query`
  works for CNPG.
- Works for every topology and engine the operator supports: async,
  semi-sync, Group Replication; MySQL 8.0 / 8.4 / 9.7 and MariaDB.

## Non-goals (v1)

- Read-your-own-writes consistency for split reads. The API carries it
  (`consistency: ReadYourWrites`) and the webhook rejects it as not yet
  supported; see "Read-your-own-writes (follow-up)".
- User-authored ProxySQL query rules, query caching, mirroring, firewalling.
- A Pooler in front of a Cluster in another namespace, or in front of an
  external MySQL.
- Accounts restricted to a host other than `'%'` (see "User sync").
- Other proxies (MySQL Router, MaxScale).

## Anti-goals

- ProxySQL's monitor deciding the writer from `read_only`. If it can disagree
  with the operator, a partitioned old primary that still reports
  `read_only=0` becomes a second writer behind the proxy.
- Operator-owned accounts (root, replication, metrics, dump, control) ever
  being reachable through the pooler.
- Password hashes leaving the pod they are fetched into: not in logs, not in
  Kubernetes objects, not on disk.

## Approaches considered

### Which proxy

| | Licence | Users | Pooling | Routing for us |
|---|---|---|---|---|
| **ProxySQL** (chosen) | GPLv3 | Must be listed in `mysql_users` | Multiplexing | Per-server hostgroups, any engine |
| MySQL Router | GPL | Learns credentials from the client | Pool + connection sharing (8.0.32+) | Topology needs InnoDB Cluster metadata; otherwise static lists → the Services. No MariaDB |
| MaxScale | Closed since 25.01 (BSL before) | Fetched from backend | Yes | Licence rules it out |
| Vitess vtgate | Apache | Own user model | Yes | A sharding platform, far too heavy |

MySQL Router's user model is the closest to PgBouncer, but its routing would
go through the Services and it cannot front MariaDB. ProxySQL's only
structural gap (users must be listed) is closed by user sync below.

### How ProxySQL learns the topology

- **(a) ProxySQL monitor** (`mysql_replication_hostgroups` on `read_only`).
  Least code; rejected by the anti-goal above.
- **(b) Operator decides, ProxySQL applies.** Chosen.
- **(c) Backends are the `rw`/`ro` Services.** Simple, and what CNPG does with
  PgBouncer. Rejected: kube-proxy picks a pod per TCP connection, so ProxySQL's
  long-lived pooled connections stay pinned to whatever pod they first hit.
  A pod that turns not-ready keeps its pooled connections, a new replica gets
  no read traffic until the pool turns over, and after a failover pooled `rw`
  connections still point at the demoted primary until writes fail with
  ERROR 1290.

### Where the sync runs

- **The operator connects to every ProxySQL admin port.** Admin credentials
  cross the network; the operator grows a per-pod connection loop; scaling the
  Pooler is work for the operator.
- **An in-pod manager** (chosen). The cnmsql manager binary runs as PID 1 of
  each ProxySQL pod, supervises `proxysql`, and applies configuration through
  the admin interface on localhost. This is how CNPG runs PgBouncer
  (`manager pgbouncer run`). Admin credentials never leave the pod, and scaling
  costs the operator nothing.

### Where users come from

- **`DatabaseUser` Secrets.** Only operator-managed users work; accounts
  created in SQL do not; the Pooler needs RBAC on every user Secret.
- **`mysql.user` on the primary, through the instance manager** (chosen). One
  source covers `DatabaseUser`, managed roles and accounts created by hand.

## Decision

### 1. API

```go
// PoolerSpec defines a ProxySQL deployment in front of one Cluster.
type PoolerSpec struct {
	// Cluster is the Cluster in this namespace the pooler fronts. Immutable.
	Cluster LocalObjectReference `json:"cluster"`

	// ReadWriteSplit sends reads on the main port to replicas. Off by
	// default: every query on the main port goes to the primary.
	ReadWriteSplit *ReadWriteSplitConfiguration `json:"readWriteSplit,omitempty"`

	// ReadOnlyPort exposes the read-only listener (3307, replicas only).
	// Set false for a pooler that reaches only the primary.
	// +kubebuilder:default=true
	ReadOnlyPort *bool `json:"readOnlyPort,omitempty"`

	// Instances is the number of ProxySQL pods.
	// +kubebuilder:default=1
	// +kubebuilder:validation:Minimum=0
	Instances *int32 `json:"instances,omitempty"`

	// Image overrides the operator's default ProxySQL image.
	ImageName string `json:"imageName,omitempty"`

	// ProxySQL tunes ProxySQL global variables (mysql-* only; admin-* and
	// variables the operator owns are rejected by the webhook).
	ProxySQL *ProxySQLConfiguration `json:"proxysql,omitempty"`

	// Template customises the ProxySQL pods (resources, affinity, ...),
	// merged over the operator's pod spec.
	Template *PodTemplateSpec `json:"template,omitempty"`

	// ServiceTemplate customises the pooler Service.
	ServiceTemplate *ServiceTemplateSpec `json:"serviceTemplate,omitempty"`

	// Monitoring enables a PodMonitor for the ProxySQL metrics endpoint.
	Monitoring *PoolerMonitoringConfiguration `json:"monitoring,omitempty"`

	// Certificates optionally provides the TLS Secrets. Each one left empty
	// is issued by the operator from the Cluster's CA Issuer.
	Certificates *PoolerCertificates `json:"certificates,omitempty"`

	// Paused stops accepting new client connections (PROXYSQL PAUSE) without
	// dropping the pods.
	Paused bool `json:"paused,omitempty"`
}

type PoolerCertificates struct {
	// ServerTLSSecret is the client-facing certificate (tls.crt/tls.key).
	ServerTLSSecret string `json:"serverTLSSecret,omitempty"`
	// ClientTLSSecret is the certificate the pooler presents to the instance
	// manager and mysqld. It must chain to the Cluster's client CA and carry
	// CN cnmsql-pooler. Required when the Cluster brings its own CA and the
	// operator has no Issuer to sign one, and when the Cluster sets
	// spec.certificates.clientCASecret, which the operator's Issuer does not
	// sign with (webhook-enforced).
	ClientTLSSecret string `json:"clientTLSSecret,omitempty"`
}

type ReadWriteSplitConfiguration struct {
	// +kubebuilder:default=false
	Enabled bool `json:"enabled,omitempty"`
	// Consistency of split reads. Eventual: any ready replica, bounded by
	// the Cluster's maxReadyLag. ReadYourWrites: a replica that has applied
	// the session's last write (rejected by the webhook until implemented).
	// +kubebuilder:validation:Enum=Eventual;ReadYourWrites
	// +kubebuilder:default=Eventual
	Consistency string `json:"consistency,omitempty"`
}

type ProxySQLConfiguration struct {
	Parameters map[string]string `json:"parameters,omitempty"`
}

type PoolerStatus struct {
	// Servers is the routing table the operator computed for this pooler;
	// the in-pod manager applies it to mysql_servers.
	Servers []PoolerServer `json:"servers,omitempty"`
	// SkippedUsers lists MySQL accounts not proxied, with the reason
	// (host not '%', unsupported plugin, locked). Names only, never hashes.
	SkippedUsers []PoolerSkippedUser `json:"skippedUsers,omitempty"`
	Instances      int32              `json:"instances,omitempty"`
	ReadyInstances int32              `json:"readyInstances,omitempty"`
	Conditions     []metav1.Condition `json:"conditions,omitempty"`
}

type PoolerServer struct {
	// Hostgroup the server is listed in.
	// +kubebuilder:validation:Enum=writer;splitReader;replica
	Hostgroup string `json:"hostgroup"`
	Instance  string `json:"instance"`
	Host     string `json:"host"` // instance Service DNS name
	Port     int32  `json:"port"`
	// State maps to mysql_servers.status.
	// +kubebuilder:validation:Enum=ONLINE;OFFLINE_SOFT;OFFLINE_HARD
	State string `json:"state"`
}
```

Scaffolded with `kubebuilder create api --group mysql --version v1alpha1
--kind Pooler` and `kubebuilder create webhook ... --defaulting
--programmatic-validation`. Print columns: Cluster, Split, Instances, Ready,
Age. `status.instances`/`readyInstances` back a `scale` subresource.

### 2. Resources the operator creates

All owned by the Pooler, named after it:

| Resource | Name | Notes |
|---|---|---|
| Deployment | `<pooler>` | ProxySQL pods (section 3) |
| Service | `<pooler>` | Port 3306 (`rw`, main listener) and 3307 (`ro`, read-only listener, omitted when `readOnlyPort: false`) → ProxySQL. Admin port never exposed |
| ServiceAccount, Role, RoleBinding | `<pooler>` | get/watch on this Pooler only |
| Certificate (cert-manager) | `<pooler>-client` | CN `cnmsql-pooler`, client auth, the Cluster's CA Issuer. Calls the instance manager user route and authenticates ProxySQL→mysqld TLS. Skipped when `spec.certificates.clientTLSSecret` is set; the webhook requires both `clientTLSSecret` (CN `cnmsql-pooler`, chaining to the Cluster's client CA) and `serverTLSSecret` when the Cluster supplies its own CA (no operator Issuer exists, see `ensureCertificates`), and `clientTLSSecret` alone when the Cluster sets `spec.certificates.clientCASecret` (the instances verify client certificates against that CA, which the Issuer does not sign with) |
| Certificate (cert-manager) | `<pooler>-server` | Client-facing TLS, DNS names of the pooler Service. Skipped when `spec.certificates` provides a Secret |
| Secret | `<pooler>-admin` | Random ProxySQL admin password, only mounted into the pod |
| PodDisruptionBudget | `<pooler>` | `maxUnavailable: 1` when `instances > 1` |
| PodMonitor | `<pooler>` | When monitoring is enabled |

### 3. The ProxySQL pod

- Init container `bootstrap-controller` copies `/manager` from the operator
  image into the `scratch-data` emptyDir, exactly as for instance pods (018).
- The main container runs the ProxySQL image with
  `/controller/manager pooler run` as entrypoint. The manager:
  1. writes a minimal `proxysql.cnf` (admin on `127.0.0.1:6032` only,
     generated admin password, `mysql-default_authentication_plugin=
     caching_sha2_password`, frontend and backend TLS from the mounted
     Secrets), and starts `proxysql
     --foreground` as a child;
  2. reads the admin variable `admin-version` and refuses to go
     ready below the supported minimum (section 7), with a condition saying
     why;
  3. watches its Pooler and applies `status.servers` (section 4) and
     `spec.proxysql.parameters`, `spec.paused`;
  4. runs user sync (section 5);
  5. serves `/healthz`, `/readyz` (ready once servers and users have been
     applied at least once and ProxySQL answers on 6033) and metrics.
- `preStop` runs `PROXYSQL PAUSE`, then waits until active client
  connections drain or a timeout derived from `terminationGracePeriodSeconds`
  elapses.

### 4. Routing: the operator decides, ProxySQL applies

Three hostgroups. The **Pooler controller** fills `status.servers`; it
watches Clusters and instance Pods and maps them to Poolers through an index
on `spec.cluster`. The Cluster controller never writes Pooler objects.

| Hostgroup | Used by | ONLINE when | OFFLINE_SOFT / OFFLINE_HARD |
|---|---|---|---|
| writer (`10`) | 3306 default | instance is `status.currentPrimary`, Pod Ready, not fenced, no switchover in progress (`currentPrimary == targetPrimary`), Cluster is not a replica cluster | old primary → `OFFLINE_HARD` (kills its backend connections); during a switchover the hostgroup is empty |
| split-reader (`20`) | 3306 split reads | ready, unfenced replicas at weight 1000, plus the writer at weight 1 so split reads survive having no ready replica | not ready → `OFFLINE_SOFT` (drains); fenced or gone → `OFFLINE_HARD` |
| replica (`30`) | 3307 | ready, unfenced replicas only, never the writer (matches the `ro` Service) | as split-reader. With no ready replica, queries wait up to `mysql-connect_timeout_server_max`, then fail |

**Safety does not depend on routing.** A pooler pod whose watch has stalled
can keep a demoted or partitioned primary in its writer hostgroup for a
while, just as kube-proxy's conntrack keeps existing `rw` Service connections
on it. Writes stay safe because of the MySQL-side guards that already
protect direct clients: demotion sets `super_read_only` before a switchover
promotes, and a primary cut off from the API server isolates itself
(primary lease, liveness isolation). Pooler routing is about where new
queries go quickly, not about fencing. So switchover and failover do not
wait for `RoutingApplied`, and no Cluster controller code changes.

**Replica clusters (036).** Poolers are allowed. While the Cluster is a
replica cluster, the writer hostgroup stays empty and a `WriterAvailable=False`
condition (reason `ReplicaCluster`) says why. Port 3307 and split reads work
normally. Promoting the replica cluster fills the writer hostgroup with no
change to the Pooler.

Listeners and query rules (`mysql_query_rules`, operator-owned):

- **Port 3306 (main).** Users' `default_hostgroup` is the writer, with
  `transaction_persistent=1`. With `readWriteSplit.enabled`, two rules are
  added on this port: `^SELECT .* (FOR (UPDATE|SHARE)|LOCK IN SHARE MODE)`
  → writer, then
  `^SELECT` → split-reader. Statements inside an explicit transaction stay on
  the writer (`transaction_persistent`), and ProxySQL pins a session to one
  backend when it uses temporary tables, locks or user variables. Without
  split, everything on this port goes to the writer.
- **Port 3307 (read-only).** A `proxy_port=3307` rule sends everything to
  the replica hostgroup. It is installed even with `readOnlyPort: false`
  (which only drops the Service port): ProxySQL still listens there, and a
  client reaching the pod IP must never fall through to the writer. Apps that already choose their endpoint use it
  without depending on query rules. Writes there fail on the replica's
  `super_read_only`, as they would through the `ro` Service.

Group Replication uses the same rule with the GR primary as
`currentPrimary`; ProxySQL's GR hostgroups are not used. MariaDB is the same.

While the `rw` hostgroup is empty, ProxySQL holds new client queries for up
to `mysql-connect_timeout_server_max` (operator default 10 s, user-tunable)
instead of failing them. A switchover or failover that completes inside
that window looks to clients like a stall.

ProxySQL's monitor needs an account with a clear-text password. The operator
creates a reserved, privilege-less account `cnmsql_pooler_monitor` (enough
for connect and ping) with its password in a `<cluster>-pooler-monitor`
Secret mounted into the pooler pods. Like `cnmsql_dump`, it is not in the
instance manager's reserved-user list, but every `cnmsql_` account is excluded
from `/pooler/users` and rejected for tenants. The Secret has an `enabled`
key; on replica clusters it is `"false"` and ProxySQL's monitor stays off
until promotion.
`mysql_replication_hostgroups` is never configured, so the monitor cannot
move servers between hostgroups.

The operator updates the Pooler status in the same reconcile that changes
the primary, so routing lags the operator's decision by one watch event, not
by a probe period. The Pooler controller writes `status.servers` and
`WriterAvailable` first in each reconcile, before any call to the primary
or the pooler pods (monitor account, skipped users, applied routing), and
runs up to four reconciles at once. ProxySQL's own ping/connect checks stay on: they shun a
server that stops answering faster than Kubernetes readiness would, but
they never add a server the operator did not list.

### Read-your-own-writes (follow-up)

`Eventual` split reads can miss the session's own write when a replica
lags. The follow-up implements `consistency: ReadYourWrites` with ProxySQL's
GTID-aware routing:

- `session_track_gtids=OWN_GTID` on every instance, applied at runtime (043).
- The **instance manager** serves ProxySQL's GTID feed protocol (server UUID
  and applied GTID ranges, plain TCP) on a dedicated port, turned on through
  the control API when any Pooler of the Cluster asks for it. This replaces
  upstream's `proxysql_mysqlbinlog` sidecar: no extra image, and no instance
  pod restart because a listener needs no declared container port.
- The operator fills `mysql_servers.gtid_port` and adds `gtid_from_hostgroup=
  writer` to the read rule. A replica serves a read only once it has the
  session's last write, otherwise the primary does.
- A NetworkPolicy limits the feed port to the Cluster's Pooler pods. The feed
  carries only GTID sets.
- A `ReadYourWritesReady` condition stays false until every instance reports
  its feed; until then reads fall back to the primary, so a broken feed costs
  read capacity, never correctness.
- MariaDB is rejected: ProxySQL's GTID routing only understands MySQL GTIDs.
- The guarantee is per session. A write on one connection and a read on
  another can still be stale.

Until then the webhook rejects `ReadYourWrites` ("not yet supported"), so
the API does not change when it lands.

### 5. User sync

**Route.** The instance manager gets `GET /pooler/users`. It returns the
accounts in `mysql.user` that:

- are not reserved: `user.IsReservedUser`, `mysql.*` and every `cnmsql_`
  account (which also covers `cnmsql_pooler_monitor`);
- have host `'%'`;
- use a plugin ProxySQL can proxy (`caching_sha2_password`;
  `mysql_native_password` where the server still has it);
- are not locked;
- have `ssl_type` empty or `ANY` (`REQUIRE SSL`). Accounts with `REQUIRE
  X509`, `SUBJECT` or `ISSUER` are skipped: every ProxySQL→mysqld connection
  presents the pooler's own certificate, which would satisfy `X509` for a
  client that only knows the password, and fail `SUBJECT`/`ISSUER`.
  `REQUIRE SSL` accounts are synced with `mysql_users.use_ssl=1`, so ProxySQL
  refuses them without client TLS, including after the first login.

For each it returns name, plugin and `authentication_string`. It also returns
the names and reasons of the accounts it skipped. `webserver.AuthorizeClients`
gains a second allowlist: a certificate with CN `cnmsql-pooler` may call
`GET /pooler/users` and nothing else. The response is never logged.

**Sync loop.** The pooler manager calls the route on the writer listed in
`status.servers` (falling back to any ONLINE reader during a switchover;
accounts replicate) every 30 s and whenever the Pooler changes. It diffs the result
against `mysql_users` and inserts, updates or deletes rows with
`default_hostgroup=10` (writer) and `transaction_persistent=1`, then `LOAD MYSQL USERS
TO RUNTIME`. Nothing is saved to disk (`SAVE ... TO DISK` is never run). The
skipped list is written to `status.skippedUsers` by the operator, which
fetches it with its own certificate during reconcile.

**Why `'%'` only.** ProxySQL users have no host, and mysqld sees every proxied
connection as coming from the ProxySQL pod. A host restriction would be
bypassed, and `app@'%'` and `app@'localhost'` can hold different passwords
that ProxySQL cannot tell apart.

**Hash compatibility.** Verified by the spike (see "Spike results"):
ProxySQL 3.0.13 accepts the `authentication_string` copied verbatim from
`mysql.user`, including MySQL 9's default `$A$00A$` (10000-round) hashes. The
hash carries binary salt bytes, so the route returns it hex-encoded and the
manager inserts it with `UNHEX()`.

Consequences the design accepts:

- **First login after a restart or a password change must use TLS to the
  pooler.** ProxySQL only learns the clear text from a full authentication,
  keeps it in memory, and does not serve the RSA public key. After one TLS
  login, non-TLS fast authentication works until the next restart or hash
  change. The docs tell clients to use `ssl-mode=REQUIRED` (or `PREFERRED`).
- **No per-user backend pre-warming.** ProxySQL opens backend connections
  with the captured clear text, so a user's pool starts filling only once
  that user has logged in since the restart.
- **Stale window after `ALTER USER`.** Until the next sync, the old password
  still passes the pooler, and it reaches mysqld when a free pooled
  connection exists. The new password is refused until the sync. Keeping
  the sync interval short and triggering it on `DatabaseUser` changes keeps
  this window short. Pooled sessions that authenticated before the change
  keep working, as they do on mysqld directly.
- **Reloading an unchanged hash keeps the cached clear text**, so a periodic
  full re-apply does not force users back to TLS. The manager still only
  writes rows that changed.

**Delay.** A new `DatabaseUser` works through the pooler at the next sync.
The DatabaseUser controller bumps an annotation on Poolers of that Cluster
to trigger an early sync. Accounts created in SQL wait for the next tick.

### 6. TLS

- Client → ProxySQL: TLS on by default with the `<pooler>-server`
  certificate (or the user's Secret). `caching_sha2_password` full
  authentication needs TLS (or RSA key exchange) on the first login.
- ProxySQL → mysqld: TLS with the `<pooler>-client` certificate, verifying
  the Cluster CA. The Cluster's `requireTLS` setting is honoured.
- Pooler → instance manager: mTLS, CN `cnmsql-pooler`, route allowlist above.

### 7. Image and versioning

- Image `ghcr.io/cnmsql/cnmsql-proxysql:<proxysql-version>` built in the
  containers repo from upstream ProxySQL packages on the instance images'
  base, with the same signing, SBOM and scanning. It holds ProxySQL only;
  the manager is injected.
- Development and e2e start on upstream `proxysql/proxysql:3.0.13`. The
  manager makes no assumption about the image beyond a `proxysql` binary on
  `PATH`: it writes its config to the `scratch-data` volume and starts
  `proxysql --foreground -c <config> -D <datadir on emptyDir>`, and the pod
  runs as a non-root uid set by the operator. The containers-repo image is a
  separate PR that must land before the 0.11 release, at which point the
  default switches to it.
- The operator pins a default (`defaultPoolerImage`, next to
  `defaultInstanceImage`), overridable by the operator flag `--pooler-image`
  and by `spec.imageName`. Renovate bumps both.
- Minimum ProxySQL **3.0** (3.0.13 verified); the version is read from
  `admin-version`. 2.6.2 introduced `caching_sha2_password`, but 2.7.4 rejects MySQL 9's default `$A$00A$`
  hashes (spike). The only workaround is lowering
  `caching_sha2_password_digest_rounds` to 5000 on the server, which this
  design does not take. The pinned default is the newest 3.0.x that passes
  e2e against 8.0, 8.4, 9.7 and MariaDB.
- Changing the image rolls the Deployment (`maxUnavailable: 0`,
  `maxSurge: 1`) with the `preStop` drain.
- An operator upgrade changes the `bootstrap-controller` image in the
  Deployment template, so it rolls the pooler pods the same way, one at a
  time with the `preStop` drain. Client connections on a draining pod are
  lost once it exits; clients reconnect to the other pods. CNPG behaves the
  same. In-place manager upgrade for pooler pods (which would need a pooler
  control API, its own certificate and a per-pod upgrade loop) is a
  follow-up.

### 8. Monitoring

ProxySQL's built-in Prometheus endpoint (`admin-restapi_enabled`,
`/metrics` on the REST port) is exposed on a named `metrics` port, bound by
the manager rather than the admin interface. `spec.monitoring.enablePodMonitor`
creates a PodMonitor, as for Clusters.

### 9. Conditions

- `Ready`: all pods ready, `RoutingApplied` and `UsersSynced`.
- `RoutingApplied`: `status.servers` is what every pod runs (pods report the
  generation they applied through a label or annotation the operator reads).
- `UsersSynced`: last sync time and count; false with the error when the
  primary cannot be reached. Users already in ProxySQL keep working.
- `UnsupportedVersion`: the image's ProxySQL is below the minimum.

### Runtime behaviour

- ProxySQL runs with `--exit-on-error`: a ProxySQL crash restarts the
  container.
- Certificates renewed by cert-manager are picked up without a restart
  (`PROXYSQL RELOAD TLS`).
- `spec.paused: true` runs `PROXYSQL PAUSE`; pods stop accepting connections
  and may go unready while paused.
- A parameter removed from `spec.proxysql.parameters` keeps its runtime value
  until the pods restart.
- `spec.template` supports metadata (labels and annotations; cnmsql-reserved
  label keys are dropped), resources, affinity, nodeSelector and tolerations.

### 10. kubectl plugin

`kubectl cnmsql pooler status <pooler>` prints the routing table, pod
readiness and skipped users. `kubectl cnmsql report cluster` includes the
Cluster's Poolers.

## Spike results

Run on 2026-11-29 in Docker: `percona/percona-server:9.7` (9.7.2-3) behind
`proxysql/proxysql:3.0.13` and `:2.7.4`, mysql 9.7 client. Throwaway, not in
the repo.

- Transport: `SELECT HEX(authentication_string) FROM mysql.user` on MySQL,
  `INSERT INTO mysql_users(username,password,...) VALUES ('app', UNHEX(...),
  ...)` on ProxySQL. ProxySQL stores the bytes unchanged.
- Variables: `mysql-default_authentication_plugin='caching_sha2_password'`,
  `mysql-have_ssl='true'`.
- 3.0.13 with a `$A$00A$` hash: TLS logins work first time and afterwards;
  non-TLS logins fail cold (`ERROR 2061`, or 1045 with
  `--get-server-public-key` because ProxySQL does not serve the RSA key) and
  work once a TLS login has happened. A wrong password is rejected.
- 2.7.4: rejects `$A$00A$` hashes (1045) and accepts `$A$005$` ones.
- Restart: the first non-TLS login fails until one TLS login.
  `LOAD MYSQL USERS TO RUNTIME` with an unchanged hash keeps the cache.
- `ALTER USER` then re-copy: old password rejected, new one needs a TLS
  login first. Before the re-copy, the old password passes the frontend and
  either reuses a pooled connection (succeeds) or fails at the backend
  (1045, no "ProxySQL Error" prefix).
- Backend TLS was not required for authentication: ProxySQL fetched the
  server's RSA key itself. The design uses backend TLS anyway.
- `mysql_native_password` is not loaded on 9.7 (`ERROR 1524`).
- ProxySQL's monitor needs a clear-text password.

### Passthrough authentication (evaluated, not used)

ProxySQL ships `mysql-passthrough_auth_*` variables (PR #5810/#5945):
users without a `mysql_users` row authenticate by a probe login to the
backend, with the cleartext cached in memory. A second spike on 2026-11-29
found:

- 3.0.x (the stable tier, 3.0.13 newest) refuses to enable it: "pass-through
  authentication is not available on the ProxySQL Stable tier (3.0.x)". It
  needs 3.1.10+ ("Innovative") or 4.0.10+, neither of which has an official
  container image.
- From the docs and source (not run live): same TLS-on-first-login
  constraint; the cache is keyed by user name, defaults to never expiring,
  and on a hit compares the client's password with the cached one without
  asking the backend, so after `ALTER USER` the new password is refused until
  the cache entry is flushed or expires. The only filter is a full-match RE2
  allowlist on user names (no denylist), and per-user hostgroup or settings
  still need a `mysql_users` row.

Hash copy stays: it works on the stable tier, and the operator controls
exactly which accounts exist and when they change. Revisit passthrough if a
stable release carries it, with a username pattern, a nonzero
`cache_ttl_s` and an operator-issued `PROXYSQL FLUSH PASSTHROUGH_AUTH_CACHE
FOR USER` on password changes.

## Consequences

- A new CRD, controller, webhook, image and e2e suite. The largest piece of
  0.11 next to VolumeSnapshot backups.
- The instance manager gets its first route callable by a non-operator,
  non-peer identity. The allowlist keeps it to one read-only route.
- Password hashes now leave mysqld, into ProxySQL's memory. They are
  crackable offline, so the route, the certificate and the pod are as
  sensitive as the `mysql.user` table.
- Accounts restricted to a host, or requiring a client certificate
  (`X509`/`SUBJECT`/`ISSUER`), do not work through the pooler. This is
  visible in `status.skippedUsers`, not silent.
- Read/write split is opt-in because split reads can be stale: an app that
  writes then reads outside a transaction may not see its write until
  read-your-own-writes lands.

## Left to the builder

- Exact Pooler controller watch set and how it maps Pod/Cluster events to
  Poolers (index on `spec.cluster`).
- How pods report the applied routing generation.
- Default values for ProxySQL tuning (`mysql-max_connections`,
  `mysql-threads`, multiplexing settings), documented in the user docs.
- Docs page (`docs/src/pooler.md`), samples under `config/samples/`.
