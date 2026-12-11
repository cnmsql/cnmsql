---
title: "Pooler (ProxySQL)"
description: "The Pooler CR: ProxySQL in front of a Cluster, with operator-managed routing, optional read/write splitting, account sync from MySQL, TLS requirements and upgrade behaviour."
sidebar_position: 9
---

# Pooler (ProxySQL)

A `Pooler` is a namespaced custom resource that runs [ProxySQL](https://proxysql.com)
in front of one `Cluster` in the same namespace. Applications connect to the
Pooler's Service instead of the Cluster's `rw`/`ro`/`r` Services. ProxySQL
reuses and multiplexes backend connections, so many application connections
share a smaller number of mysqld threads.

ProxySQL never decides which server is the primary. The operator computes the
routing table from the Cluster's own state (`status.currentPrimary`, pod
readiness, fencing, switchovers) and writes it to `Pooler.status.servers`. A
small cnmsql manager process runs as PID 1 in every ProxySQL pod and applies
that table to ProxySQL. ProxySQL's own `read_only` monitor is not used to move
servers between hostgroups.

This page covers using a Pooler. For how routing, account sync and TLS work
inside, see [Pooler internals](pooler-internals.md). Every field is listed in
the [API reference](#api-reference) at the end of this page.

## Ports

The Pooler creates a Service named after it with two ports:

| Port | Name | Routes to |
|---|---|---|
| 3306 | `rw` | The primary. With `readWriteSplit.enabled`, plain `SELECT` statements go to replicas instead. |
| 3307 | `ro` | Ready replicas only, never the primary. Writes fail on the replica, as they do through the `ro` Service. |

Set `spec.readOnlyPort: false` to drop port 3307 from the Service for a pooler
that should only reach the primary. The pods still listen on it, and still send
everything that arrives there to replicas only. The ProxySQL admin port is
never exposed.

## A full example

```yaml
apiVersion: mysql.cnmsql.co/v1alpha1
kind: Pooler
metadata:
  name: app-pooler
spec:
  cluster:
    name: my-cluster
  instances: 2
  readWriteSplit:
    enabled: true
    consistency: Eventual
  readOnlyPort: true
  proxysql:
    parameters:
      mysql-max_connections: "4096"
      mysql-connect_timeout_server_max: "15000"
  template:
    metadata:
      labels:
        team: payments
    resources:
      requests:
        cpu: 250m
        memory: 256Mi
      limits:
        memory: 512Mi
  serviceTemplate:
    metadata:
      annotations:
        example.com/owner: payments
  monitoring:
    enablePodMonitor: true
```

Connect to it like any MySQL server, with TLS:

```bash
mysql -h app-pooler.<namespace>.svc -P 3306 -u app -p --ssl-mode=REQUIRED
```

## What the operator creates

All resources are owned by the Pooler and named after it.

| Resource | Name | Notes |
|---|---|---|
| Deployment | `<pooler>` | The ProxySQL pods. |
| Service | `<pooler>` | Ports 3306 and 3307. |
| ServiceAccount, Role, RoleBinding | `<pooler>` | Read access to this Pooler only. |
| Certificate | `<pooler>-client` | CN `cnmsql-pooler`. Used to call the instance manager and to authenticate to mysqld. Skipped when `spec.certificates.clientTLSSecret` is set (required when the Cluster sets `clientCASecret`). |
| Certificate | `<pooler>-server` | Client-facing TLS. Skipped when `spec.certificates.serverTLSSecret` is set. |
| Secret | `<pooler>-client`, `<pooler>-server` | Written by cert-manager for the Certificates above. The operator adds the Pooler as an owner, so deleting the Pooler removes them. Secrets you supply yourself are never touched. |
| Secret | `<pooler>-admin` | Random ProxySQL admin password, mounted only into the pods. |
| PodDisruptionBudget | `<pooler>` | `maxUnavailable: 1`, only when `instances > 1`. |
| PodMonitor | `<pooler>` | Only with `spec.monitoring.enablePodMonitor`. |

The Cluster also gets a Secret `<cluster>-pooler-monitor` holding the password
of `cnmsql_pooler_monitor`, a privilege-less account ProxySQL's monitor uses to
connect and ping backends. It has an `enabled` key; on a replica cluster it is
`"false"` and ProxySQL's monitor stays off until the cluster is promoted.

## Read/write splitting

Splitting is off by default: every query on port 3306 goes to the primary.

With `spec.readWriteSplit.enabled: true`, port 3306 gets two rules, evaluated in
order:

1. `SELECT ... FOR UPDATE`, `SELECT ... FOR SHARE` and
   `SELECT ... LOCK IN SHARE MODE` go to the primary.
2. Any other `SELECT` goes to a replica.

Everything else goes to the primary. Statements inside an explicit transaction
stay on the primary (`transaction_persistent`), and ProxySQL pins a session to
one backend when it uses temporary tables, locks or user variables. The primary
is also listed as a last-resort reader, at a much lower weight, so reads keep
working when no replica is ready.

**Reads can be stale.** Split reads are `Eventual`: any ready replica serves
them, bounded by the Cluster's `maxReadyLag`. A session can read from a replica
that has not yet applied its own earlier write. `consistency: ReadYourWrites`
is reserved in the API but not supported yet, and the webhook rejects it. Even
when it is implemented the guarantee will be per session; a write on one
connection followed by a read on another can still be stale. If an application
needs to read its own writes, keep splitting off or send those reads through
explicit transactions.

## Accounts the pooler proxies

You do not declare users to a Pooler. The manager in each pod fetches accounts
from `mysql.user` on the primary through the instance manager (a route that only
a certificate with CN `cnmsql-pooler` may call) and loads them into ProxySQL.
This covers accounts from `DatabaseUser`, `managed.roles`, `Database.spec.users`
and accounts created by hand in SQL.

An account is proxied only when it:

- has host `'%'`. ProxySQL users have no host, and mysqld sees every proxied
  connection as coming from the pooler pod, so a host restriction would not
  hold. `app@'%'` and `app@'localhost'` could also have different passwords
  that ProxySQL cannot tell apart.
- uses a supported plugin (`caching_sha2_password`, or `mysql_native_password`
  where the server still has it).
- is not locked.
- does not have `REQUIRE X509`, `REQUIRE SUBJECT` or `REQUIRE ISSUER`. Every
  pooler-to-mysqld connection presents the pooler's own certificate, so these
  requirements cannot be enforced meaningfully.

`REQUIRE SSL` accounts are proxied, and the pooler refuses them unless the
client uses TLS to the pooler.

Operator accounts are never proxied. Every account whose name starts with
`cnmsql_` is excluded from the sync and rejected for tenants, so root,
replication, metrics, dump and control accounts cannot be reached through the
pooler.

Accounts that were skipped, and why, are listed in `status.skippedUsers`
(names and reasons, never hashes). Reasons are `HostNotWildcard`,
`UnsupportedPlugin`, `Locked` and `CertificateRequired`.

```bash
kubectl get pooler app-pooler -o jsonpath='{.status.skippedUsers}'
```

## Clients must use TLS

Connect with `ssl-mode=REQUIRED` (or `PREFERRED`). **The first login after a
pooler pod restart, or after a password change, fails without TLS.**

ProxySQL only learns an account's clear-text password from a full
authentication, keeps it in memory, and does not serve the RSA public key that
`caching_sha2_password` would use over an unencrypted connection. After one TLS
login for that account, non-TLS connections work until the pod restarts or the
password hash changes. The pooler presents the `<pooler>-server` certificate
(or your own Secret) on the client side.

The pooler also uses TLS to the instances, verifying the Cluster CA, and the
Cluster's `requireTLS` setting is honoured.

Related behaviour:

- ProxySQL opens backend connections with the clear-text password it captured,
  so a user's backend pool starts filling only after that user has logged in
  once since the pod started.
- Reloading an unchanged hash keeps the captured password, so the periodic
  sync does not push users back to TLS.

## Password changes and new users

The manager syncs accounts every 30 seconds and whenever the Pooler changes.

- A new account created in SQL works through the pooler after the next sync.
- After `ALTER USER`, the old password may still be accepted by the pooler, and
  reaches mysqld whenever a free pooled connection exists, for up to 30
  seconds. The new password is refused until the sync runs. Sessions that
  authenticated before the change keep working, as they do on mysqld directly.
- A `DatabaseUser` change triggers an immediate sync, so there is no such
  window for accounts it manages.

## Switchover and failover

The writer hostgroup holds the current primary only while the primary pod is
ready, is not fenced, and no switchover is in progress. During a switchover the
writer hostgroup is empty. ProxySQL holds new queries for up to
`mysql-connect_timeout_server_max` (10 s by default) instead of failing them. A
switchover or failover that completes within that window looks like a stall to
clients. If it takes longer, queries fail. Raise the value with
`spec.proxysql.parameters` if your switchovers regularly run longer.

The old primary is set `OFFLINE_HARD` in ProxySQL, which kills its backend
connections. Routing lags the operator's decision by one watch event. Data
safety does not depend on it: demotion sets `super_read_only` before a new
primary is promoted, and a primary cut off from the API server isolates itself,
so a pooler pod with stale routing cannot write to a demoted primary.

Replicas that are not ready are drained (`OFFLINE_SOFT`); fenced or removed
instances are set `OFFLINE_HARD`. With no ready replica, queries on port 3307
wait up to the same timeout and then fail.

## Replica clusters

A Pooler can front a replica cluster. While the Cluster is a replica cluster the
writer hostgroup stays empty and the `WriterAvailable` condition is `False` with
reason `ReplicaCluster`. Port 3307 and split reads work normally. Promoting the
cluster fills the writer hostgroup and enables ProxySQL's monitor, with no
change to the Pooler.

## Status and conditions

| Condition | Meaning |
|---|---|
| `Ready` | All pods are ready, `RoutingApplied` is true and `UsersSynced` is true. |
| `RoutingApplied` | Every pod runs the routing table currently in `status.servers`. |
| `UsersSynced` | The last account sync succeeded. When the primary cannot be reached this is false with the error, and users already loaded keep working. |
| `WriterAvailable` | A writer is listed. False during a switchover or on a replica cluster. |
| `UnsupportedVersion` | The image's ProxySQL is older than 3.0. |

```bash
kubectl cnmsql pooler status app-pooler
```

prints the routing table, pod readiness and skipped accounts.
`kubectl cnmsql report cluster` includes the Cluster's Poolers.

## Tuning ProxySQL

`spec.proxysql.parameters` sets ProxySQL global variables. Only `mysql-*`
variables are accepted; `admin-*` variables and variables the operator owns
are rejected by the webhook. The operator owns `mysql-interfaces`,
`mysql-default_authentication_plugin`, `mysql-have_ssl`, `mysql-ssl_p2s_ca`,
`mysql-ssl_p2s_cert`, `mysql-ssl_p2s_key`, `mysql-monitor_enabled`,
`mysql-monitor_username` and `mysql-monitor_password`.

The manager also changes a few ProxySQL defaults in `proxysql.cnf`. You can
override them through `spec.proxysql.parameters`:

| Variable | cnmsql default | ProxySQL default | Why |
|---|---|---|---|
| `mysql-connect_timeout_server_max` | `10000` | `10000` | Holds queries through a switchover. |
| `mysql-monitor_local_dns_cache_ttl` | `10000` | `300000` | A restarted instance keeps its Service name but gets a new address. With the ProxySQL defaults, a pooler pod could keep dialling the old address for up to five minutes after a rolling restart. |
| `mysql-monitor_local_dns_cache_refresh_interval` | `1000` | `60000` | Same as above. |
| `mysql-hostgroup_manager_verbose` | `0` | `1` | ProxySQL otherwise logs every server table each time routing is loaded. |

A parameter you remove from the list keeps its current runtime value until the
pooler pods restart. To go back to a default immediately, set it to that value
explicitly.

`spec.template` customises the pods: `metadata` (labels and annotations; label
keys reserved by cnmsql are dropped), `resources`, `affinity`, `nodeSelector`
and `tolerations`. `spec.serviceTemplate` customises the Service.

## Pausing

`spec.paused: true` runs `PROXYSQL PAUSE`: the pods stop accepting client
connections but stay running. They may report not ready while paused. Set it
back to `false` to resume.

## TLS certificates

By default the operator issues both certificates from the Cluster's CA Issuer.

When the Cluster brings its own CA (the operator issues no certificates), it has
no Issuer to sign Pooler certificates, so you must provide both Secrets:

```yaml
spec:
  certificates:
    clientTLSSecret: app-pooler-client   # CN cnmsql-pooler, signed by the Cluster's client CA
    serverTLSSecret: app-pooler-server   # client-facing certificate
```

The webhook rejects a Pooler on such a Cluster if either is missing.

When the Cluster sets `spec.certificates.clientCASecret`, the instances verify
client certificates against that CA, but the operator's Issuer signs with the
server CA. You must then provide `clientTLSSecret` with CN `cnmsql-pooler`,
signed by that client CA. The webhook rejects the Pooler without it. The
operator can still issue the server certificate.

Both Secrets use `tls.crt` and `tls.key`.

## Certificate renewal and crashes

Certificates renewed by cert-manager are picked up without a restart; the
manager runs `PROXYSQL RELOAD TLS`. ProxySQL runs with `--exit-on-error`, so if
it crashes the container restarts instead of continuing in a degraded state.

## Operator upgrades and image changes

Pooler pods roll one at a time (`maxUnavailable: 0`, `maxSurge: 1`) when you
change the image or when an operator upgrade changes the injected manager
image. Before a pod exits, a `preStop` hook runs `PROXYSQL PAUSE` and waits for
client connections to drain, bounded by the termination grace period.
Connections still open when the pod exits are lost; clients reconnect to the
other pods. Run at least two instances if you cannot tolerate that.

## Image and ProxySQL version

The default image is set by the operator and can be overridden for the whole
installation with the operator flag `--pooler-image`, or per Pooler with
`spec.imageName`. The image only needs a `proxysql` binary; the cnmsql manager
is injected the same way as for instance pods.

The minimum supported ProxySQL version is **3.0**. The manager reads the
version from the admin variable `admin-version` and, if it is lower, the pod
does not become ready and the `UnsupportedVersion` condition says why.
ProxySQL 2.7 and earlier cannot read MySQL 9's default password hashes.

## Who may create or edit a Pooler

Treat create and update on `poolers` like edit rights on the Cluster itself,
or read access to `mysql.user`. Whoever can write a Pooler picks the image its
pods run (`spec.imageName`), and every pooler pod holds the client certificate
with CN `cnmsql-pooler`. That certificate can read the password hash of every
proxied account from the primary. Grant the `pooler-editor-role` only to the
people you would trust with those hashes.

## Limitations

- The Cluster must be in the same namespace; external MySQL servers are not
  supported.
- No user-authored query rules, query caching, mirroring or firewalling.
- `readWriteSplit.consistency: ReadYourWrites` is not supported yet.
- Accounts must have host `'%'`.
- Other proxies (MySQL Router, MaxScale) are not supported.

## API reference

`Pooler` is in the `mysql.cnmsql.co/v1alpha1` API group. It is namespaced,
with the short name `pooler`. `kubectl get poolers` shows the columns Cluster,
Split, Instances, Ready and Age. The `scale` subresource maps to
`spec.instances` and `status.instances`, so `kubectl scale pooler <name>
--replicas=N` works. The generated reference is in
[API reference](api-reference.md#pooler).

### `spec`

| Field | Type | Default | Description |
|---|---|---|---|
| `cluster.name` | string | required | The Cluster in the same namespace the pooler fronts. Immutable. The Cluster may be created after the Pooler: until it exists, `Ready` is `False` with reason `ClusterNotFound` and nothing is created. |
| `instances` | int32 | `1` | Number of ProxySQL pods. `0` keeps the Pooler with no pods. A PodDisruptionBudget is created above 1. |
| `readOnlyPort` | bool | `true` | Exposes port 3307 (replicas only) on the Service. `false` removes it from the Service only: the pods still listen, and still send everything there to replicas. |
| `readWriteSplit.enabled` | bool | `false` | Sends plain `SELECT` statements on port 3306 to replicas. See [Read/write splitting](#readwrite-splitting). |
| `readWriteSplit.consistency` | `Eventual` \| `ReadYourWrites` | `Eventual` | Consistency of split reads. `ReadYourWrites` is refused by the webhook until it is implemented. |
| `imageName` | string | operator default | ProxySQL image (3.0 or newer). The installation default is `ghcr.io/cnmsql/cnmsql-proxysql:3.0.13`, or the operator's `--pooler-image`. |
| `proxysql.parameters` | map[string]string | none | ProxySQL global variables. Only `mysql-*` keys. `admin-*` keys and the [variables the operator owns](#tuning-proxysql) are refused. |
| `template.metadata` | labels, annotations | none | Added to the pods. Label keys reserved by cnmsql are dropped. |
| `template.resources` | ResourceRequirements | none | Resources of the `proxysql` container. |
| `template.affinity` | Affinity | none | Pod affinity rules. |
| `template.nodeSelector` | map[string]string | none | Node selector of the pods. |
| `template.tolerations` | []Toleration | none | Tolerations of the pods. |
| `serviceTemplate` | ServiceTemplateSpec | none | Metadata and spec merged into the pooler Service, as for Cluster Services. |
| `monitoring.enablePodMonitor` | bool | `false` | Creates a PodMonitor for ProxySQL's `/metrics` on port 6070. |
| `certificates.serverTLSSecret` | string | issued | Client-facing certificate Secret (`tls.crt`, `tls.key`). Required when the Cluster brings its own CA. |
| `certificates.clientTLSSecret` | string | issued | Certificate the pooler presents to the instances: CN `cnmsql-pooler`, chaining to the Cluster's client CA. Required when the Cluster brings its own CA or sets `spec.certificates.clientCASecret`. |
| `paused` | bool | `false` | Runs `PROXYSQL PAUSE`: the pods stop accepting client connections but keep running. |

The webhook checks the certificate requirements against the Cluster when the
Cluster exists. A Pooler created before its Cluster is admitted, and the
controller reports the problem instead.

### `status`

| Field | Description |
|---|---|
| `servers[]` | The routing table the operator computed. Each entry has `hostgroup` (`writer`, `splitReader` or `replica`), `instance`, `host` (the instance Service DNS name), `port`, `state` (`ONLINE`, `OFFLINE_SOFT` or `OFFLINE_HARD`, as in ProxySQL's `mysql_servers.status`) and `weight`. See [routing](pooler-internals.md#routing-the-operator-decides-proxysql-applies). |
| `skippedUsers[]` | Accounts not proxied: `name`, `host` and `reason` (`HostNotWildcard`, `UnsupportedPlugin`, `Locked` or `CertificateRequired`). Never a password hash. |
| `instances` | Number of ProxySQL pods. |
| `readyInstances` | Number of ready ProxySQL pods. |
| `conditions[]` | `Ready`, `RoutingApplied`, `UsersSynced`, `WriterAvailable` and `UnsupportedVersion`. See [Status and conditions](#status-and-conditions). |

### Annotations

| Annotation | On | Meaning |
|---|---|---|
| `mysql.cnmsql.co/sync-users` | Pooler | Changing its value makes every pod sync accounts at once. The DatabaseUser controller bumps it on each change. You can set it yourself after creating accounts in SQL. |

