---
title: "Operator Upgrades"
description: "How cnmsql detects and rolls out operator version upgrades: rolling Pod replacement, in-place binary streaming, primary handling strategies, and executable hash tracking."
sidebar_position: 9
---

# Operator upgrades

The operator and instance manager are the same binary. The
bootstrap-controller init container copies `/manager` from the operator image
into each instance Pod, so every instance runs the same manager version as the
operator. When you upgrade the operator Deployment, the new image lands first in
the operator Pod. Instance Pods keep running their current manager until the
operator detects the mismatch and rolls the upgrade out to them.

The operator computes a SHA-256 hash of its own binary at startup and reports it
in `status.operatorExecutableHash`. Instance managers report their own hash in
the `/status` control endpoint on every health check. When the operator sees an
instance hash that differs from the target hash, it marks that instance as stale
and begins the upgrade rollout.

Two rollout modes are available: the **rolling upgrade** (default), which
deletes and recreates Pods one at a time, and the **in-place upgrade**, which
streams the new binary to each instance through its control API so the manager
re-execs without restarting mysqld.

```mermaid
flowchart TD
    Deploy["Operator Deployment updated"]
    Detect["Operator computes its hash<br/>at startup, reports in status"]
    Poll["Periodic /status polls<br/>from each instance"]
    Compare{"Instance hash<br/>== target hash?"}
    Done["Instance is current"]
    Stale["Instance is stale"]
    Mode{"InPlaceInstanceManagerUpdates?"}
    Rolling["Rolling: delete Pod,<br/>replicas first, primary last"]
    InPlace["In-place: stream binary<br/>to control API, re-exec"]
    Next["Next reconcile observes<br/>new hash, continues rollout"]

    Deploy --> Detect
    Poll --> Compare
    Compare -->|yes| Done
    Compare -->|no| Stale
    Stale --> Mode
    Mode -->|false| Rolling
    Mode -->|true| InPlace
    Rolling --> Next
    InPlace --> Next
    Next --> Poll
```

## Rolling upgrade (default)

When `spec.inPlaceInstanceManagerUpdates` is `false` or unset, the operator
rolls the upgrade by deleting and recreating each instance Pod one at a time.

The rollout is serialized. Only one replica is ever down at a time, and the
operator waits for each recreated instance to report Ready before moving on to
the next one. Replicas are upgraded first, in ascending ordinal order. The
primary is upgraded last.

Fenced instances are skipped during the rollout. They are not deleted and their
hash mismatch is ignored until they are unfenced.

**Primary handling.** When the primary becomes stale on a multi-instance cluster
with `spec.primaryUpdateMethod` set to `switchover` (the default), the operator
triggers a planned switchover to a healthy replica first, then deletes the old
primary Pod. If no healthy replica is available to switch to, the operator falls
back to deleting the primary Pod in place. With a single-instance cluster, the
primary is always deleted in place because there is no replica to switch to.

With `spec.primaryUpdateMethod` set to `restart`, the primary Pod is deleted
without any switchover regardless of instance count.

**Supervised strategy.** When `spec.primaryUpdateStrategy` is `supervised` and
the primary is stale, the operator stops the entire rollout and waits. The
cluster enters the `WaitingForUser` phase with a status message asking for
manual intervention. No replicas are upgraded while the operator waits, not even
ones that are already stale. This gives you control over when the primary is
switched over. To proceed, trigger a manual switchover to a replica (see
[Planned switchover](./operations.md#planned-switchover)). Once a new primary is
in place, the operator resumes the rollout automatically on the next reconcile.

With `spec.primaryUpdateStrategy` set to `unsupervised` (the default), the
rollout proceeds without waiting.

## In-place upgrade

When `spec.inPlaceInstanceManagerUpdates` is set to `true`, the operator streams
the new manager binary to each stale instance through its control API at
`POST /instance/manager/upgrade`. The instance manager validates the binary
against the SHA-256 hash sent in the `X-CNMSQL-Manager-Hash` header, writes it
to disk atomically, and re-execs itself in place.

mysqld stays running throughout the swap. The re-exec'd manager inherits the
existing mysqld process instead of starting a new one, so the server never stops
accepting queries. The Pod's restart count stays flat and `status.uptimeSeconds`
keeps climbing.

The in-place path treats the primary the same as any replica. No switchover is
triggered, no Pod is deleted, and the `primaryUpdateMethod` and
`primaryUpdateStrategy` fields are ignored for in-place upgrades.

The rollout remains serialized: one instance per reconcile, replicas first,
primary last. Fenced instances are skipped, and so are instances whose Pod is
about to be recreated anyway (its Pod template changed, or it is already
terminating): they get the new binary from the recreated Pod. An instance
manager that has started shutting down refuses the swap and cancels one still
pending, so a Pod deletion's `SIGTERM` is never lost to a re-exec.

**Under the hood.** The operator opens its own executable and streams it over
mTLS to the instance. The instance manager writes the binary to a temp file,
verifies the hash, makes it executable, and atomically renames it over
`/controller/manager`. A 250 ms delay gives the HTTP response time to flush
before `syscall.Exec` replaces the process image. The new image reads
`CNMYSQL_ADOPT_MYSQLD_PID` from the environment (set by the old image before
the exec) and adopts the running mysqld. It also re-attaches to mysqld's stdout
FIFO through a file descriptor inherited across the exec, so structured logging
continues without interruption.

If the exec fails, the old manager continues supervising mysqld. The operator
retries on the next reconcile.

## Manual in-place restart

The `kubectl cnmsql restart-inplace` command triggers a byte-identical re-exec
of an instance manager without a version upgrade. It calls the
`POST /instance/manager/restart-inplace` endpoint, which re-execs the current
binary from `/proc/self/exe` instead of streaming a new one:

```bash
kubectl cnmsql restart-inplace cluster-sample cluster-sample-2
```

This is useful for verifying that mysqld survives a manager swap. After the
command returns, confirm the Pod's restart count did not change and that
`status.uptimeSeconds` has not reset.

## Status fields

During an upgrade, the cluster `status.phase` reports `Upgrading` with a reason
like `Upgrading instance manager on cluster-sample-2 (2/3 remaining)`. When the
supervised strategy blocks the rollout, the phase is `WaitingForUser`.

Two new status fields track hash state:

- `status.operatorExecutableHash` is the SHA-256 of the running operator binary,
  reported at startup and used as the target hash for all instances.
- `status.executableHashByInstance` maps each instance name to the hash
  reported by its manager on the last `/status` poll.

Compare these two fields to see which instances are current and which are stale:

```bash
kubectl get cluster cluster-sample -o json | \
  jq '{operator: .status.operatorExecutableHash, instances: .status.executableHashByInstance}'
```

## Configuring in-place upgrades

Enable in-place upgrades on an existing cluster:

```bash
kubectl patch cluster cluster-sample --type merge \
  -p '{"spec":{"inPlaceInstanceManagerUpdates":true}}'
```

Or set it at creation time in the Cluster spec:

```yaml
spec:
  inPlaceInstanceManagerUpdates: true
```

When you then update the operator Deployment to a new image, the operator
streams the new binary to each instance with no Pod restarts and no switchover
of the primary.

The setting has no effect until the operator executable hash changes, meaning
the operator Deployment has been updated to a new image.

## Version-specific upgrade notes

Newest release first. Each section says what changes when you upgrade the
operator to that release, and what to do.

### Upgrading from 0.10.x to 0.11.0

0.11.0 adds features: volumeSnapshot backups, the Pooler, runtime parameter
changes and semi-sync degradation handling. It also changes how the binary log
archive is maintained. Nothing 0.10.x accepted is refused, except in the two
cases under [Before upgrading](#before-upgrading-to-0110). Data, backups and
archives carry over.

For most clusters this is an ordinary operator upgrade:
[rolling](#rolling-upgrade-default) by default, or with no restart when
`inPlaceInstanceManagerUpdates` is enabled. The exception is a cluster with
semi-sync `dataDurability: required`, which restarts every instance either way
(see [below](#semi-sync-required-clusters-restart-once)).

#### What changes

These need no action, but change what you see:

- **The primary is the only writer of the binary log archive index** (design
  047). In 0.10.x the operator's retention also rewrote `_index.json`. It
  now writes its requests to two files next to the index, and the primary's
  archiver applies them: `_retention.json` names the binary logs to drop, and
  `_disowned.json` records dead-branch transactions. Retention deletes a
  binary log only once the index no longer lists it. See [the cluster
  index](./pitr-internals.md#cluster-index-_indexjson) and [finding the
  expired binlogs](./backup-retention-deletion.md#finding-the-expired-binlogs).
- **Binary log expiry depends on the primary's archiver.** If the archiver
  does not run, because archiving is off or the archiver keeps failing, the
  cluster's binary logs are not expired. Its base backups still are. As in
  0.10.x, a cluster that is not `Ready` (hibernated, or without a primary)
  expires nothing. See [Known risks and
  limits](./pitr.md#known-risks-and-limits).
- **Changing `spec.mysql.parameters` no longer always restarts the
  instances.** The operator first tries to apply each changed parameter with
  `SET GLOBAL`. Parameters the server takes are applied without a restart. The
  others are applied with a rolling restart, as before. The outcome is
  reported in the `ParametersAppliedAtRuntime` and `ParametersRequireRestart`
  events. A parameter applied at runtime and then removed from the spec still
  needs a restart to take its old value back, and the operator does that
  restart. See [design 043](https://github.com/cnmsql/cnmsql/blob/main/design/043-runtime-parameter-changes.md).
- **Semi-sync clusters report a `SemiSyncDegraded` condition** when the primary
  has run without replica acknowledgements for
  `spec.mysql.semiSync.degradedAfterSeconds` (10 by default). Alerts on
  cluster conditions may start firing for clusters that were already falling
  back to asynchronous replication. `readOnlyAfterDegradedSeconds` (off by
  default) makes the primary read-only after that long, so writes stall
  instead of going unprotected.
- **Point-in-time recovery fixes** from the 0.11 PITR test:
  - binary log rotation no longer stops being forced after a large
    transaction, so the RPO holds at `targetRPOSeconds`;
  - replay handles statements up to 1 GiB;
  - a restore fails, instead of hanging, when the SQL client dies;
  - an interrupted MariaDB replay resumes from where it stopped;
  - a MariaDB `targetTime` stops at its second, never after it.
- **Retention keeps the binary logs a lagging backup needs.** A base backup
  taken on a lagging replica holds data from before it started. 0.10.x could
  expire binary logs between that point and the backup's start while the
  backup was retained. A binary log now expires only once every retained
  backup's anchor holds its transactions, so expiry can come later than
  before. See [finding the expired
  binlogs](./backup-retention-deletion.md#finding-the-expired-binlogs).
- **A failback undoes a dead branch.** If an instance whose transactions were
  recorded as a dead branch is promoted after all, MySQL drops them from
  `_disowned.json`. Backups that were refused with `ErrBackupOnDeadBranch` are
  usable again. MariaDB records are not changed.
- New objects and events:
  - the `Pooler` CRD (ProxySQL) and its `vpooler-v1alpha1.cnmsql.co` webhook;
  - Backups with `method: volumeSnapshot`, and `spec.backup.volumeSnapshot` on
    Clusters;
  - the manager flag `--pooler-image`;
  - the events `ParametersAppliedAtRuntime`, `ParametersRequireRestart` and
    `IgnoredParameter`.

  The operator's ClusterRole gains:
  - `apps/deployments`, for Poolers;
  - read access to `persistentvolumes`;
  - `volumesnapshots`, `volumesnapshotcontents` and `volumesnapshotclasses`.

  The snapshot CRDs are optional. Without them the operator starts, and
  volumeSnapshot Backups are polled instead of watched.

#### Semi-sync required clusters restart once

On a cluster with `spec.mysql.semiSync.enabled: true` and `dataDurability:
required`, the operator now writes `rpl_semi_sync_source_wait_no_replica = ON`
(`rpl_semi_sync_master_wait_no_slave` on older servers and MariaDB) into
`my.cnf`, so that a parameter or a manual `SET GLOBAL` cannot turn it off.
That is the server default, so behavior does not change, but the rendered
configuration does, so every instance of such a
cluster is restarted once after the upgrade, primary last, even with
`inPlaceInstanceManagerUpdates`. Plan it like a rolling restart.

The same clusters can no longer set that variable in `spec.mysql.parameters`.
An update to a Cluster that sets it is refused. A Cluster that already sets
it keeps running, the operator ignores the parameter, and it emits an
`IgnoredParameter` Warning event.

List the affected clusters:

```sh
kubectl get clusters.mysql.cnmsql.co -A -o json | jq -r '.items[]
  | select(.spec.mysql.semiSync.enabled == true and .spec.mysql.semiSync.dataDurability == "required")
  | "\(.metadata.namespace)/\(.metadata.name)"'
```

#### Binary log expiry pauses until the instances are upgraded

The operator is upgraded before the instance managers. A 0.10.x archiver does
not read `_retention.json`, so the index keeps listing the expired binary logs
and the 0.11 operator deletes none of them. Expiry resumes once the primary's
instance manager runs 0.11.0. Nothing is lost while it waits. With the rolling
upgrade the wait is the length of the rollout. With
`inPlaceInstanceManagerUpdates` the wait is a few minutes.

A dead branch the operator records during that window goes to
`_disowned.json`, which a 0.10.x archiver does not read either. It is applied
once the primary is upgraded.

#### Before upgrading {#before-upgrading-to-0110}

1. If you apply CRDs yourself rather than through `helm upgrade`, apply the
   0.11.0 CRDs first. They add the `Pooler` CRD and new fields on `Cluster`
   and `Backup`.

2. Check that every cluster is `Ready`:

   ```bash
   kubectl get clusters.mysql.cnmsql.co -A
   ```

3. List the semi-sync `required` clusters (see
   [above](#semi-sync-required-clusters-restart-once)). Plan one restart for
   each, and remove `rpl_semi_sync_*_wait_no_*` from their
   `spec.mysql.parameters` so later updates are accepted.

4. If a Cluster uses a server certificate you supply
   (`spec.certificates.serverTLSSecret`), check that its common name is not
   `cnmsql-pooler`. 0.11.0 reserves that name for Pooler client certificates
   and blocks a Cluster whose server certificate carries it:

   ```bash
   kubectl get secret <serverTLSSecret> -n <namespace> -o jsonpath='{.data.tls\.crt}' \
     | base64 -d | openssl x509 -noout -subject
   ```

5. If you run the namespaced install with a Role you maintain yourself, add
   the rules from `config/namespaced/role_namespaced.yaml`: Deployments for
   Poolers, and VolumeSnapshots.

6. If clusters archive binary logs, note the size of each archive. A bucket
   that keeps growing after the upgrade is the only sign that expiry has
   stalled (see [below](#after-upgrading-to-0110)).

7. With the default rolling upgrade, plan for one restart of every instance
   and a switchover.

#### Upgrading {#upgrading-to-0110}

```bash
helm upgrade cnmsql oci://ghcr.io/cnmsql/charts/cnmsql \
  -n <operator-namespace> --version 0.11.0
```

Or, with the plain manifests:

```bash
kubectl apply --server-side -f https://raw.githubusercontent.com/cnmsql/cnmsql/v0.11.0/dist/install.yaml
```

Watch the rollout until every instance runs the new manager and every
cluster is `Ready`:

```bash
kubectl get clusters.mysql.cnmsql.co -A -w
```

Avoid switchovers and planned failovers until the rollout is done. During the
rollout the operator and the instances run different versions (see
[above](#binary-log-expiry-pauses-until-the-instances-are-upgraded)).

#### After upgrading {#after-upgrading-to-0110}

1. On each archiving cluster, check that the primary's archiver applies the
   retention requests. After the next retention pass (at most an hour, or
   right after a base backup expires), the request should name nothing the
   index still lists. Read both files, with the archive store's
   destination path and the cluster name:

   ```bash
   aws s3 cp s3://<bucket>/<path>/<cluster>/binlogs/_retention.json - | jq '.binlogs'
   aws s3 cp s3://<bucket>/<path>/<cluster>/binlogs/_index.json - | jq '.generation'
   ```

   An empty or missing `_retention.json` is fine: nothing has expired yet.

2. Check the `ContinuousArchiving` condition and `status.continuousArchiving`
   of each archiving cluster. `lastArchivedTime` should advance at least every
   `targetRPOSeconds`.

3. Put an alert on the size of each archive bucket, or prefix. Stalled binary
   log expiry raises no condition or event in 0.11.0 (see [Known risks and
   limits](./pitr.md#known-risks-and-limits)).

4. Take a base backup of each cluster you may need to recover. A restore from
   a backup taken by 0.11.0 exercises only 0.11.0 code.

5. Upgrade the `kubectl cnmsql` plugin.

#### Downgrading to 0.10.x {#downgrading-to-010x}

A downgrade is another instance-manager upgrade: rolling, or in place. Data is
not affected. Keep in mind:

- **Downgrade the operator and the instances together, and do it quickly.**
  The operator goes back first. Until each primary's instance manager is
  rolled back, a 0.11.0 primary keeps writing its own copy of the index. Its
  next write overwrites what the 0.10.x operator wrote directly: binary logs
  the old retention dropped, and dead branches it recorded. Use
  `inPlaceInstanceManagerUpdates` to keep that window short, and avoid
  failovers and switchovers until the rollout is done. After the downgrade,
  check that no cluster reports `ArchiveForked`.
- `_retention.json` and `_disowned.json` are left in the archive and ignored
  by 0.10.x. Leave them. If you upgrade again later, the 0.11.0 operator
  writes `_retention.json` again on its first retention pass.
- 0.10.x does not know `spec.backup.volumeSnapshot`, Backups with `method:
  volumeSnapshot`, Poolers, or the new semi-sync fields. Delete Poolers and
  stop snapshot Backups before downgrading. Their VolumeSnapshots stay, but
  0.10.x cannot recover from them.
- A semi-sync `required` cluster restarts once more: its `my.cnf` loses
  `wait_no_replica = ON`.
- Changes to `spec.mysql.parameters` restart the instances again, as in
  0.10.x. A cluster that had a parameter change applied at runtime restarts
  once on the downgrade: 0.10.x computes the Pod template from the spec,
  and the running Pods were computed without that change.
- If you install with `kubectl apply --server-side`, delete the operator's
  `ValidatingWebhookConfiguration` before applying the 0.10.x manifests, and
  apply them right away. cert-manager's CA injector otherwise keeps the
  `vpooler-v1alpha1.cnmsql.co` entry alive, and it fails every Pooler request.
- Use the 0.10.x plugin after the downgrade.

### Upgrading from 0.9.x to 0.10.0

0.10.0 is mostly a security release. Several of its fixes refuse things that
0.9.x accepted, so an object that works today can stop being managed after the
upgrade: a Cluster goes `Blocked`, a Database or DatabaseUser is no longer
applied, and retention or recovery stops for an object store. Go through
[Before upgrading](#before-upgrading-to-0100) first; every check there is a
command.

Data, backups and archives carry over. Nothing in the instance Pods changes
apart from the instance manager, so this is an ordinary operator upgrade:
[rolling](#rolling-upgrade-default) by default, or with no restart when
`inPlaceInstanceManagerUpdates` is enabled.

#### What changes

These need no action, but change what you see:

- **On MySQL, only the primary archives binary logs.** In 0.9.x a demoted
  primary kept shipping its binary logs, which repeat what its successor
  archives. Replicas now upload nothing, and a promoted replica leaves out the
  files the archive already holds. MariaDB is unchanged. See [who archives
  after a failover](./pitr-internals.md#who-archives-after-a-failover).
- **On MySQL, an archive gap counts after two minutes, not seven.** No former
  primary will fill it, so the `ArchiveGap` condition and its
  `<cluster>-archive-gap-<hash>` base backup come sooner after a failover that
  leaves one. See [Archive gaps](./pitr.md#archive-gaps).
- **`require_secure_transport: "ON"` works.** On 0.9.x it made MySQL instances
  crash-loop with error 3159, because the instance manager reached the server
  over plaintext loopback TCP. It now uses TLS there.
- **The primary renews its Lease every 5 seconds**, not every 30. On 0.9.x the
  15-second Lease of a healthy primary sat expired half the time. Each cluster
  now makes twelve Lease updates a minute, not two.
- **A `Blocked` cluster is looked at again every 30 seconds**, so one blocked
  on a missing object recovers when the object appears. A request the API
  server failed (a timeout, a conflict, an admission refusal) no longer blocks
  a cluster at all: the reconcile is retried.
- **Point-in-time recovery downloads only the binary logs it replays**, and
  retention reads the archive's per-file manifests only when a base backup
  expired. Both are much faster on a long archive. A binary log uploaded long
  after it was written is now kept until the retention horizon passes its
  upload time.
- **Logical restores and imports run the dump with `--binary-mode`.** Client
  commands in a dump (`\!`, `source`) are no longer executed. Dumps made by
  `mysqldump` and `mariadb-dump` contain none.
- **SQL in error messages has its passwords redacted**, in instance logs and
  in `DatabaseUser` and `Cluster` status conditions.
- **`kubectl cnmsql report` redacts more**: the `last-applied-configuration`
  annotation of Secrets and ConfigMaps, and ConfigMap `binaryData`.
- **`spec.mysql.plugins` loads server plugins by name**, since `plugin_load`
  is now refused (see [below](#parameters-that-are-now-refused)).
- **The admission webhooks are scoped as intended.** In 0.9.x the instance
  Pod webhook, which fails closed, received every Pod update in the cluster,
  so an operator outage blocked Pod updates in every namespace. The
  `DatabaseUser` webhook never ran. With the namespaced install, the Pod
  webhook never ran either. Now the Pod webhook sees only instance Pods, and
  the namespaced install scopes every webhook to its own namespace. A
  `DatabaseUser` with `spec.revokes` on a MariaDB cluster is now refused when
  it is created or updated, not only left unapplied by the controller.
- **`spec.storageProtection` can hold the primary read-only when its data
  volume fills.** It is off by default, so nothing changes until you set
  `readOnlyOnPressure: true`. Turning it on restarts every instance, like any
  Pod template change. See [Protecting a full volume with read-only
  mode](./storage.md#protecting-a-full-volume-with-read-only-mode).
- There is a validating webhook for `Database`, a `status.account` field on
  `DatabaseUser`, and new events: `ObjectStoreCredentialsRequired`,
  `ObjectStoreCredentialsRefused`, `RetentionNotOwned`, `UserConflict` on a
  Database and `UserNotReclaimed`.

#### The operator no longer uses its own cloud identity for object stores

In 0.9.x, when an object store had no static credentials
(`credentials.inheritFromIAMRole: true`, or no credentials at all), the
operator signed its own object-store requests with its own identity: IRSA,
workload identity or the node's instance profile. It makes those requests
for retention, Backup cleanup, the empty-destination check, reading backup
manifests and recovery. Any Cluster author could point a Cluster at a bucket
the operator can reach and have it read or delete objects there
([GHSA-qxwf-59cm-cj4x](https://github.com/cnmsql/cnmsql/security/advisories/GHSA-qxwf-59cm-cj4x)).

After the upgrade the operator refuses those stores unless it runs with
`--object-store-ambient-credentials`. Workers and instance Pods are not
affected: archiving and backups keep using the cluster's ServiceAccount.

Check whether you are affected:

```sh
kubectl get mysql -A -o json | jq -r '.items[]
  | select(.spec.backup.objectStore != null)
  | select(.spec.backup.objectStore.credentials.accessKeyId == null)
  | "\(.metadata.namespace)/\(.metadata.name)"'
```

Also check `spec.objectStore` on Backups and the object stores under
`spec.externalClusters`. For each store listed, do one of the following before
upgrading:

- Add `credentials.accessKeyId` and `credentials.secretAccessKey`, read from a
  Secret in the Cluster's namespace.
- If every Cluster author is trusted with every bucket the operator's identity
  reaches (for example a single-tenant install), add the flag to the manager:

  ```yaml
  args:
    - --leader-elect
    - --object-store-ambient-credentials
  ```

  With the Helm chart, set the same list as `manager.args`. Set it in the
  same `helm upgrade` that moves to 0.10.0: the 0.9.x manager does not know
  the flag and will not start with it.

If you do neither, the operator-side steps for those stores stop as described
in [ambient credentials in the
operator](./object-store.md#ambient-credentials-in-the-operator). Retention
and Backup cleanup are skipped, a new cluster stays `Blocked`, and recovery
from `externalClusters` fails. Each one emits an
`ObjectStoreCredentialsRequired` Warning event.

#### Retention waits until it can prove a store is the cluster's

Retention now deletes only from a store that holds a backup manifest or an
archive index stamped with the Cluster's UID (see [the ownership
check](./backup-retention-deletion.md#ownership-check)). Nothing written by
0.9.x carries one, so after the upgrade:

- On an archiving cluster whose archive shares the backup store, retention
  resumes as soon as the primary archives its next binary log.
- With a separate archive store, retention resumes in the backup store after
  the next backup completes, and in the archive store after the next archived
  binary log.
- On a cluster without archiving, retention resumes after the next backup.

Until then each pass emits a `RetentionNotOwned` Warning event and deletes
nothing. Take a backup after the upgrade if you don't want to wait for the
schedule.

#### Object-store credentials Secrets must be labelled

The operator now uses a Secret as object-store credentials (`accessKeyId`,
`secretAccessKey`, `sessionToken`) only if it carries the label
`mysql.cnmsql.co/object-store-credentials: "true"`, and never one owned by a
cnmsql object
([GHSA-h4q2-3gj8-wfwf](https://github.com/cnmsql/cnmsql/security/advisories/GHSA-h4q2-3gj8-wfwf)).
See [credentials Secrets must be
labelled](./object-store.md#credentials-secrets-must-be-labelled) for why.

Label every credentials Secret **before** upgrading. After the upgrade, an
archiving Cluster whose archive store names an unlabelled Secret is `Blocked`:
the operator stops managing it, including failover, until the Secret is
labelled. New Backups that name one fail, and so does a recovery, an import or
a LogicalRestore that reads from one.

List the Secrets your Clusters and Backups name:

```sh
{
  kubectl get mysql -A -o json | jq -r '.items[]
    | .metadata.namespace as $ns
    | [.spec.backup.objectStore, .spec.backup.continuousArchiving.objectStore,
       (.spec.externalClusters // [])[].objectStore][]
    | select(. != null) | .credentials
    | [.accessKeyId, .secretAccessKey, .sessionToken][] | select(. != null)
    | "\($ns) \(.name)"'
  kubectl get backups.mysql.cnmsql.co -A -o json | jq -r '.items[]
    | .metadata.namespace as $ns
    | (.spec.objectStore // empty).credentials
    | [.accessKeyId, .secretAccessKey, .sessionToken][] | select(. != null)
    | "\($ns) \(.name)"'
} | sort -u
```

and label each one:

```sh
kubectl label secret -n <namespace> <name> mysql.cnmsql.co/object-store-credentials=true
```

If one of them is a Secret the operator created for the cluster (such as
`<cluster>-root`), the label does not help: move the credentials to a Secret of
their own.

#### Parameters that are now refused

`spec.mysql.parameters` is checked more strictly
([GHSA-39hw-4x86-wwhc](https://github.com/cnmsql/cnmsql/security/advisories/GHSA-39hw-4x86-wwhc)):

- More keys are denied: the ones that run SQL or load code as the server
  (`init_file`, `init_replica`, `plugin_load`, `early_plugin_load`), that move
  files the server reads or writes (the InnoDB and log path options,
  `log_basename`, `lc_messages_dir`, `ft_stopword_file`, the keyring and
  password key-pair paths, `ssl_capath`, `ssl_crl`), and `skip_grant_tables`,
  `skip_networking`, `bind_address`, `user`, `chroot` and `debug`. The command
  in [Before upgrading](#before-upgrading-to-0100) has the full list.
- A key is checked under every name mysqld resolves it to. `loose-plugin_dir`
  is `plugin_dir`, and so is any key behind `skip-`, `enable-`, `disable-`,
  `maximum-` or `autoset-`. An abbreviation of a denied key is denied too
  (`secure_file_pri`), because MariaDB expands it.
- A key must be a plain option name (letters, digits, `_`, `-`, `.`), and a
  value may not contain a line break or a NUL byte.

A cluster that sets one goes `Blocked` after the upgrade, with a `phaseReason`
that names the key. Its instances keep serving, but the operator does not
manage it, not even to fail over. The webhook now runs the same check, so it
also rejects every update to that Cluster until the key is removed. Remove the
keys before upgrading. See [Configuration
surface](./cluster-lifecycle.md#configuration-surface).

A cluster that loaded a plugin with `plugin_load` moves to the new
`spec.mysql.plugins` field, which takes plugin names from a fixed list
(`connection_control` and `mysql_no_login` on MySQL, nine more on MariaDB; see
[Plugins](./cluster-lifecycle.md#plugins)). The field does not exist in 0.9.x,
so the move takes two edits, and the plugin is off in between:

1. Before upgrading, remove `plugin_load`. In the same edit, write the
   plugin's own variables with the `loose-` prefix
   (`loose-connection_control_failed_connections_threshold`): without the
   plugin they are unknown, and an unknown variable stops the server from
   starting. The instances restart without the plugin.
2. After upgrading, list the plugin in `spec.mysql.plugins`. The instances
   restart once more. The `loose-` prefix can stay.

A plugin outside the list, such as `audit_log` or `validate_password`, can
only be loaded if the operator runs with `--extra-plugins` (see [allowing more
plugins](./cluster-lifecycle.md#allowing-more-plugins)). Read what that flag
gives every Cluster author before setting it.

#### Database grants are confined to the managed schema

A `Database` is the object the [multi-tenancy guide](./multi-tenancy.md) hands
to tenants, and in 0.9.x its inline users could be granted anything, `ALL` on
`*.*` included
([GHSA-jpxg-rv6j-7mf4](https://github.com/cnmsql/cnmsql/security/advisories/GHSA-jpxg-rv6j-7mf4)).
From 0.10.0:

- A grant's `on` may name only the managed schema (`tenant_a.*`) or a table in
  it (`tenant_a.orders`).
- Privileges are limited to the schema-level ones: `SELECT`, `INSERT`,
  `UPDATE`, `DELETE`, `CREATE`, `DROP`, `ALTER`, `INDEX`, `REFERENCES`,
  `CREATE TEMPORARY TABLES`, `LOCK TABLES`, `EXECUTE`, `CREATE VIEW`,
  `SHOW VIEW`, `CREATE ROUTINE`, `ALTER ROUTINE`, `EVENT`, `TRIGGER` and `ALL`.
- The schema cannot be `mysql`, `information_schema`, `performance_schema`,
  `sys` or `heartbeat`, and its name cannot contain `%`, a backslash or a
  backtick.
- `spec.name` is immutable.
- An inline user cannot be named `root`, `mysql.*` or `cnmsql_*`.

A Database that breaks one of these is no longer applied after the upgrade: its
`Ready` condition turns `False` with reason `Invalid`, and password rotations
and spec changes stop until it is fixed. The upgrade revokes nothing, so the
accounts keep the grants they have. Move an account that needs more than its
schema to a [`DatabaseUser`](./database-users.md), which the platform team
owns.

Removing a grant from a Database does not revoke it in MySQL, in this release
or before. After you narrow a Database, revoke the wider grant by hand (see
[After upgrading](#after-upgrading-to-0100)).

#### Databases and DatabaseUsers only touch the accounts they own

In 0.9.x a Database inline user that named an existing account took it over:
the password was reset and the grants added, or the account dropped with
`ensure: absent`. A DatabaseUser that had been applied once owned whatever
account its `spec.name` and `spec.host` later pointed at
([GHSA-rfv8-v7q9-cp69](https://github.com/cnmsql/cnmsql/security/advisories/GHSA-rfv8-v7q9-cp69)).
Ownership is now recorded per account:

- **Database.** The keys of `status.passwordStatus` are the accounts the
  Database owns. An inline user that names any other existing account stops
  the Database with reason `UserConflict`, and the account is left alone.
  Inline users never adopt.
- **DatabaseUser.** `status.account` holds the `name@host` last applied. Only
  that account is altered or dropped. Changing `spec.name` or `spec.host` to an
  account that exists is a conflict unless the DatabaseUser is annotated to
  adopt it.

What 0.9.x recorded carries over: a Database owns the accounts of its last
successful apply, and a DatabaseUser whose `Ready` condition is `True` for its
current generation gets `status.account` filled in on the first reconcile.
Objects that were not `Ready` when you upgraded are the exception:

- A Database whose last apply failed part-way may have created accounts it
  never recorded. They are conflicts after the upgrade.
- A DatabaseUser that was applied once but is not `Ready`, or whose spec
  changed since, has to adopt its account again.

So get every Database and DatabaseUser `Ready` before upgrading. See [a
Database never takes over an existing
account](./multi-tenancy.md#a-database-never-takes-over-an-existing-account)
and [Conflicts and adoption](./database-users.md#conflicts-and-adoption).

#### Grant entries are parsed

Every grant the operator writes now goes through one validator, whether it
comes from a Database, a DatabaseUser, a managed role or
`spec.monitoring.privileges`:

- Each entry of `privileges` is one privilege name. `"SELECT, INSERT"` in a
  single entry and column lists such as `"SELECT (id)"` are refused.
- `on` is `*.*`, `db.*` or `db.table`, each name bare or backtick-quoted.
  Anything else, such as `* . *` or `PROCEDURE db.proc`, is refused.

On a DatabaseUser this also closes two ways around the privilege denylist
([GHSA-9ghw-mcj4-9pp8](https://github.com/cnmsql/cnmsql/security/advisories/GHSA-9ghw-mcj4-9pp8)).
A Database or DatabaseUser with such an entry reports `Invalid` and is not
applied, and neither is a managed role or a metrics grant with one.
Split lists into one entry per privilege before upgrading.

#### Before upgrading {#before-upgrading-to-0100}

1. If you apply CRDs yourself rather than through `helm upgrade`, apply the
   0.10.0 CRDs first.

2. Check that every cluster is `Ready`, and list the Databases and
   DatabaseUsers that are not `Ready` for their current generation:

   ```bash
   kubectl get clusters -A
   kubectl get databases.mysql.cnmsql.co,databaseusers.mysql.cnmsql.co -A -o json | jq -r '.items[]
     | .metadata.generation as $gen
     | select([.status.conditions[]? | select(.type == "Ready" and .status == "True"
               and .observedGeneration == $gen)] | length == 0)
     | "\(.kind) \(.metadata.namespace)/\(.metadata.name)"'
   ```

   Fix each one listed, or expect it to report `UserConflict` after the upgrade
   (see [above](#databases-and-databaseusers-only-touch-the-accounts-they-own)).

3. Give every object store static credentials, or decide to run the operator
   with `--object-store-ambient-credentials` (see
   [above](#the-operator-no-longer-uses-its-own-cloud-identity-for-object-stores)).

4. Label every object-store credentials Secret (see
   [above](#object-store-credentials-secrets-must-be-labelled)).

5. Remove the parameters that are now refused (see
   [above](#parameters-that-are-now-refused)). This lists the clusters that
   set one:

   ```bash
   kubectl get clusters -A -o json | jq -r '
     ["init_file","init_replica","init_slave","plugin_load","early_plugin_load",
      "innodb_data_home_dir","innodb_data_file_path","innodb_log_group_home_dir",
      "innodb_undo_directory","innodb_directories","innodb_temp_tablespaces_dir",
      "innodb_temp_data_file_path","innodb_tmpdir","innodb_doublewrite_dir",
      "innodb_redo_log_archive_dirs","innodb_buffer_pool_filename","log_bin_index",
      "relay_log_index","relay_log_info_file","master_info_file","log_tc",
      "log_basename","aria_log_dir_path","slave_load_tmpdir","replica_load_tmpdir",
      "lc_messages_dir","character_sets_dir","ft_stopword_file","debug",
      "keyring_file_data","keyring_encrypted_file_data","mysqlx_socket","chroot",
      "user","sha256_password_private_key_path","sha256_password_public_key_path",
      "caching_sha2_password_private_key_path","caching_sha2_password_public_key_path",
      "ssl_capath","ssl_crl","ssl_crlpath","admin_ssl_capath","admin_ssl_crl",
      "admin_ssl_crlpath","skip_grant_tables","skip_networking","bind_address"] as $refused
     | .items[]
     | [ (.spec.mysql.parameters // {}) | to_entries[]
         | (.key | ascii_downcase | gsub("-"; "_")) as $k
         | ($k | sub("^loose_"; "") | sub("^(skip|enable|disable|maximum|autoset)_"; "")) as $bare
         | select(($k | IN($refused[])) or ($bare | IN($refused[]))
                  or (.key | test("^[A-Za-z0-9_.-]+$") | not) or (.value | test("[\r\n]")))
         | .key ] as $bad
     | select($bad | length > 0)
     | "\(.metadata.namespace)/\(.metadata.name): \($bad | join(", "))"'
   ```

   It does not catch a key that 0.9.x already denied written with a modifier
   or abbreviated (`loose-datadir`, `secure_file_pri`). If you used either
   form to get around the denylist, remove those too.

   For a cluster listed because of `plugin_load`, follow the two steps
   [above](#parameters-that-are-now-refused) to keep its plugin.

6. Narrow the Databases that grant outside their schema (see
   [above](#database-grants-are-confined-to-the-managed-schema)). This lists
   them, with each grant, reserved user name or reserved schema at fault:

   ```bash
   kubectl get databases.mysql.cnmsql.co -A -o json | jq -r '
     ["ALL","ALL PRIVILEGES","SELECT","INSERT","UPDATE","DELETE","CREATE","DROP","ALTER",
      "INDEX","REFERENCES","CREATE TEMPORARY TABLES","LOCK TABLES","EXECUTE","CREATE VIEW",
      "SHOW VIEW","CREATE ROUTINE","ALTER ROUTINE","EVENT","TRIGGER"] as $allowed
     | .items[]
     | (.spec.name // .metadata.name) as $schema
     | [ (if $schema | ascii_downcase
             | IN("mysql","information_schema","performance_schema","sys","heartbeat")
          then "reserved schema" else empty end),
         ((.spec.users // [])[]
          | select(.name == "root" or (.name | startswith("mysql."))
                   or (.name | startswith("cnmsql_")))
          | "reserved user \(.name)"),
         ((.spec.users // [])[] | .name as $user | (.grants // [])[]
          | select(((.on // "" | gsub("`"; "")) as $on
                    | ($on == "" or ($on | startswith($schema + "."))) | not)
                   or any(.privileges[];
                          ([splits(" +")] | join(" ") | ascii_upcase | IN($allowed[])) | not))
          | "\($user): \(.privileges | join(", ")) on \(.on // "(managed schema)")") ] as $bad
     | select($bad | length > 0)
     | "\(.metadata.namespace)/\(.metadata.name): \($bad | join("; "))"'
   ```

7. Split the grant entries the validator refuses (see
   [above](#grant-entries-are-parsed)). This lists them across Clusters,
   Databases and DatabaseUsers:

   ```bash
   kubectl get clusters.mysql.cnmsql.co,databases.mysql.cnmsql.co,databaseusers.mysql.cnmsql.co \
     -A -o json | jq -r '
     "^(\\*\\.\\*|(`[^`]+`|[A-Za-z0-9_$]+)\\.(\\*|`[^`]+`|[A-Za-z0-9_$]+))$" as $target
     | .items[] | "\(.kind) \(.metadata.namespace)/\(.metadata.name)" as $obj
     | .spec | .. | objects
     | select((.privileges | type) == "array" and (.privileges | all(type == "string")))
     | select(any(.privileges[]; test("[,()]"))
              or ((.on // "") != "" and (.on | test($target) | not)))
     | "\($obj): \(.privileges | join(" | ")) on \(.on // "(default)")"'
   ```

8. With the default rolling upgrade, plan for one restart of every instance
   and a switchover.

#### Upgrading {#upgrading-to-0100}

```bash
helm upgrade cnmsql oci://ghcr.io/cnmsql/charts/cnmsql \
  -n <operator-namespace> --version 0.10.0
```

Watch `kubectl get clusters -A` until every cluster is `Ready` again.

#### After upgrading {#after-upgrading-to-0100}

1. If a cluster is `Blocked`, read the reason. It names the parameter, or the
   Secret behind `ObjectStoreCredentialsRefused`:

   ```bash
   kubectl get cluster <name> -n <namespace> -o jsonpath='{.status.phaseReason}{"\n"}'
   ```

   Removing the parameter or labelling the Secret unblocks it. A label change
   is picked up within 30 seconds.

2. List the Databases and DatabaseUsers that are not `Ready`, with the reason:

   ```bash
   kubectl get databases.mysql.cnmsql.co,databaseusers.mysql.cnmsql.co -A -o json | jq -r '.items[]
     | (.status.conditions // [] | map(select(.type == "Ready")) | first) as $ready
     | select($ready.status != "True")
     | "\(.kind) \(.metadata.namespace)/\(.metadata.name): \($ready.reason // "-") \($ready.message // "")"'
   ```

   - `Invalid`: fix the spec as the message says.
   - `UserConflict` on a DatabaseUser: if the account is the one it was meant
     to manage, adopt it with `kubectl cnmsql -n <namespace> databaseuser
     adopt <name>`.
   - `UserConflict` on a Database: the account exists and the Database has no
     record of creating it. If it belongs to something else, declare a
     different user. If this Database did create it, on 0.9.x, in an apply
     that then failed, record it as owned. This needs write access to
     `databases/status`, which tenants should not have:

     ```bash
     kubectl patch databases.mysql.cnmsql.co <name> -n <namespace> \
       --subresource=status --type=merge \
       -p '{"status":{"passwordStatus":{"<user>@<host>":""}}}'
     ```

     The next reconcile sets the account's password from its Secret again.

3. Revoke the grants you removed from Databases in step 6 of [Before
   upgrading](#before-upgrading-to-0100). On the primary:

   ```bash
   echo "SHOW GRANTS FOR '<user>'@'<host>';" | \
     kubectl cnmsql -n <namespace> shell <cluster> -- -N
   echo "REVOKE ALL PRIVILEGES ON *.* FROM '<user>'@'<host>';" | \
     kubectl cnmsql -n <namespace> shell <cluster>
   ```

4. Check the events of each cluster for `ObjectStoreCredentialsRequired` and
   `RetentionNotOwned`. The second one is expected until the next backup or
   archived binary log (see
   [above](#retention-waits-until-it-can-prove-a-store-is-the-clusters)); take
   a backup if you don't want to wait.

5. Upgrade the `kubectl cnmsql` plugin.

#### Downgrading to 0.9.x {#downgrading-to-09x}

A downgrade is another instance-manager upgrade: rolling, or in place. Data is
not affected. Keep in mind:

- The fixes above are undone, and 0.9.x applies again what 0.10.0 refused: a
  Database that was `Invalid` gets its grants, and an inline user in
  `UserConflict` takes the account over. Fix those objects before downgrading
  rather than after.
- Remove `--object-store-ambient-credentials` from the manager's arguments.
  `helm rollback` does that by restoring the previous values; `helm upgrade
  --version 0.9.0` with your 0.10.0 values does not, and the 0.9.x manager
  does not start with a flag it does not know.
- On MySQL, take a base backup after the downgrade. 0.9.x can refuse a
  point-in-time recovery that crosses a failback archived by 0.10.0 with
  `ErrForkedTimeline`, because it does not read the `seenGTIDSet` that 0.10.0
  records in place of the binary logs it leaves out.
- 0.9.x has no storage protection. A cluster that 0.10.0 holds read-only
  because a volume is full takes writes again after the downgrade, and nothing
  stops that volume from filling: as the primary's own volume, or as a replica
  copying the primary's writes. Before downgrading, check that no cluster
  reports the condition, and grow the volume or free space on any that does:

  ```sh
  kubectl get clusters.mysql.cnmsql.co -A -o json | jq -r '.items[]
    | select(any(.status.conditions[]?; .type == "StorageReadOnly" and .status == "True"))
    | "\(.metadata.namespace)/\(.metadata.name)"'
  ```

  `spec.storageProtection` is ignored by 0.9.x. Leave it. On a cluster where
  `readOnlyOnPressure` is on, the downgrade recreates every instance Pod, even
  with `inPlaceInstanceManagerUpdates`: the Pods lose the protection argument.
- If you install with `kubectl apply --server-side`, delete the operator's
  `ValidatingWebhookConfiguration` before applying the 0.9.x manifests, and
  apply them right away. 0.9.x has no `vdatabase-v1alpha1.cnmsql.co` webhook,
  but cert-manager's CA injector keeps the entry alive, so the apply is
  refused. The stale entry keeps sending `Database` requests to a path the
  0.9.x manager does not serve, and they all fail. Client-side `kubectl apply`
  and Helm remove the entry themselves.
- The label on credentials Secrets and the Cluster UID in manifests and the
  archive index are ignored by 0.9.x. Leave them.
- Use the 0.9.x plugin after the downgrade.

### Upgrading from 0.8.x to 0.9.0

Upgrading to 0.9.0 restarts every instance once. Most clusters need nothing
else, but go through [Before upgrading](#before-upgrading-to-090) first: a few
settings that 0.8.x accepted or ignored now block a cluster or change what it
does. Clusters on MySQL 9.x need a change before you upgrade; see [Clusters on
MySQL 9.x](#clusters-on-mysql-9x).

Data and backups carry over. Point-in-time recovery from a backup taken before
the upgrade to a point after it works on MySQL and MariaDB, and an archive
written by 0.8.x is checked for forks and gaps like a new one.

#### What changes

The operator now reads the server version from the image itself, not from the
image tag. The first time a cluster uses an image, the operator runs it in a
short-lived probe Pod named `<cluster>-image-<hash>` and records the version it
reports (see [How the operator learns the server
version](./instance-images.md#how-the-operator-learns-the-server-version)).
After the upgrade:

- Each cluster runs one probe Pod. It pulls the image the cluster already
  uses, exits within seconds, and is deleted once the image is accepted. It
  requests 10m CPU and 32Mi of memory (limits: 200m and 128Mi) and uses the
  cluster's pull secrets, node selector, affinity and tolerations. If a
  `ResourceQuota` or an admission policy restricts Pods in the namespace, make
  sure it allows this one.
- Until its probe finishes, a cluster shows `Provisioning` (`Probing image
  …`) with no ready instances. The instances keep serving, but the operator
  does not manage the cluster in the meantime: no failover, switchover or
  rolling update. This takes a few seconds, or as long as the image pull on a
  slow registry (up to five minutes).
- The probed version must belong to the series the cluster names: the series
  of its catalog entry, or the version at the start of its image tag (`:8.4`,
  `:8.4.11-…`). If it doesn't, the cluster is `Blocked` and the operator stops
  managing it until you fix the spec. 0.8.x never checked this.
- Every instance restarts once, because the Pods no longer carry the
  `MYSQL_VERSION` variable and mount only `ca.crt` from the CA Secret (see
  [below](#certificates-and-the-control-api)). Replicas restart first. Then the
  operator switches over, so writes fail for about a second (a few seconds on a
  busy control plane), and restarts the old primary. A single-instance cluster
  is down while it restarts. This happens even with
  `inPlaceInstanceManagerUpdates` enabled.
- During the roll the cluster reports `Degraded` (`2/3 instances ready`) while
  an instance restarts and `Switchover` while the primary moves. It does not
  report `Upgrading`, which is for instance-manager and major-version
  upgrades. Alerts on the `Degraded` phase or on `Ready=False` fire during the
  roll; silence them for the upgrade window.
- my.cnf is rendered for the exact server version. 0.8.x assumed 8.4.0 for
  every 8.4 image, so settings that depend on a later patch release may now
  appear.
- `kubectl get mysql` has a `VERSION` column.
- With `spec.backup.continuousArchiving.purgeAfterArchive: true`, the primary
  no longer purges a binlog that another instance has not applied yet, so a
  replica that was down can catch up instead of being re-cloned. The data
  volume holds more binlog while a replica is down or behind, up to
  `binlogExpireSeconds` of writes. A new `BinlogPurgeHeld` condition reports an
  instance that holds the purge for 15 minutes or more. See
  [the purge gate](./pitr.md).
- The `kubectl cnmsql` plugin opens root sessions through the instance manager
  instead of a shell, so it works on distroless images. On an instance that
  still runs the old instance manager, the new plugin's `shell` prints the
  usage of `manager instance` and exits with status 0 instead of opening a
  session, so a script that pipes SQL into it does not notice. Upgrade the
  plugin after the operator. The 0.8.x plugin keeps working with the new
  operator, except on distroless images.
- The Cluster has new conditions: `ImageReady` (the probe result),
  `MetricsAccountReady`, `ArchiveForked` and `ArchiveGap` (on archiving
  clusters) and `BinlogPurgeHeld`.

#### Monitoring settings now take effect

- **The metrics account's grants are reconciled.** `cnmsql_metrics` now holds
  exactly its built-in grants plus the ones listed in
  `spec.monitoring.privileges`. A grant you added by hand on 0.8.x is revoked
  on the first reconcile after the upgrade, and any metric that depended on it
  stops. List the grants you need in `spec.monitoring.privileges` before
  upgrading; it accepts `SELECT` and `SHOW VIEW` on `db.*` or `db.table`. See
  [Account and privileges](./monitoring.md#account-and-privileges).
- **Custom queries run.** 0.8.x accepted `spec.monitoring.customQueriesConfigMap`,
  `customQueriesSecret`, `disableDefaultQueries` and `metricsQueriesTTL` but
  did nothing with them. From 0.9.0 the referenced queries run on every
  instance, and `disableDefaultQueries: true` removes the built-in
  mysqld_exporter families from `/metrics`. A cluster that set these fields
  long ago starts behaving differently after the upgrade. See [Custom
  queries](./monitoring.md#custom-queries).

#### Parameters the operator now manages

These keys can no longer be set in `spec.mysql.parameters`:

- `log_output`, `slow_query_log_file` and `log_slow_query_file`, because the
  slow query log becomes usable (see [Slow query log and the run
  volume](#slow-query-log-and-the-run-volume)). `slow_query_log` and
  `long_query_time` are still yours to set.
- On MariaDB, `extra_port` and `extra_max_connections` (see
  [below](#mariadb-extra_port)).

A cluster that sets one goes `Blocked` after the upgrade, with a `phaseReason`
like `spec.mysql.parameters: the following parameters are managed by the
operator and cannot be set: log_output`. Its instances keep serving, but the
operator does not manage it. Remove the keys before upgrading. If you already
upgraded, removing them unblocks the cluster: it is probed, then restarts once.

#### Certificates and the control API

The instance control API now authorizes each caller by the common name of its
client certificate: only `cnmsql-operator` may call every route, and an
instance certificate may only stream a backup from another instance. The CA's
private key no longer reaches instance Pods, bootstrap Jobs or worker Jobs. See
[Control API authorization](./security-model.md#control-api-authorization).

Clusters whose certificates cnmsql generates need nothing. With user-provided
certificates in `spec.certificates`:

- `replicationTLSSecret` is the operator's client certificate, so its common
  name must be `cnmsql-operator`.
- `serverTLSSecret` must not use the common name `cnmsql-operator`.

A cluster that breaks either rule goes `Blocked` after the upgrade. Reissue the
certificate before upgrading (see [Before upgrading](#before-upgrading-to-090)).

#### MariaDB extra_port

The instance manager now reaches MariaDB over `extra_port` 33062, a second
listener with its own connection budget, so application connections cannot
lock it out. The restart above picks it up. `extra_port` listens on the same
address as port 3306, so it is reachable on the Pod IP, and any account can
connect to it. If a NetworkPolicy or firewall restricts who reaches port 3306,
restrict 33062 the same way.

The engine now calls `mariadb-backup` and runs `mariadbd`, not the deprecated
`mariabackup` and `mysqld` names. The published MariaDB images ship both. A
custom image must too.

#### Point-in-time recovery fails closed

A recovery that would cross a stretch missing from the archive now fails with
`ErrArchiveGap` (MySQL) or `ErrForkedTimeline` (MariaDB), and a `targetTime`
past what the archive holds fails with `ErrTargetBeyondArchive`. 0.8.x replayed
what it found and recovered less than asked. The first primary pass after the
upgrade checks the existing archive. If it finds a gap that stands for seven
minutes, the cluster reports `ArchiveGap` and the operator takes a base backup
on the primary (`<cluster>-archive-gap-<hash>`) so that recovery to later
points works. See [Archive gaps](./pitr.md#archive-gaps) and [Forked
archives](./pitr.md#forked-archives).

#### Clusters on MySQL 9.x

0.8.x ran MySQL 9.x under the catalog series `9.0` and the `:9.x` image tags,
which ended at 9.6. 0.9.0 replaces them with 9.7 LTS. Under 0.9.0, a 9.6
cluster cannot upgrade to 9.7 in place, and a cluster that uses a catalog entry
named `9.0` is blocked, because 9.6 is not series 9.0. Before you upgrade the
operator, pick one of the options below for each 9.x cluster.

##### Option 1: move to 9.7 first (recommended)

0.8.x can roll a 9.6 cluster onto 9.7 in place, and MySQL supports that
upgrade. Do this while the operator is still on 0.8.x:

1. Add a `9.7` entry to the cluster's image catalog:

   ```yaml
   spec:
     images:
       - series: "9.0"
         image: ghcr.io/cnmsql/cnmsql-instance:9.x
       - series: "9.7"
         image: ghcr.io/cnmsql/cnmsql-instance:9.7
   ```

   Use a tag that contains the version, not a digest, because 0.8.x reads the
   version from the tag. Use the default images, not the distroless ones,
   because the 0.8.x plugin needs a shell. Don't point the `9.0` entry at the
   9.7 image instead: 0.9.0 would block the cluster, because the image runs
   9.7, not 9.0.

2. Change the cluster's series to `9.7`:

   ```yaml
   spec:
     imageCatalogRef:
       apiGroup: mysql.cnmsql.co
       kind: ImageCatalog
       name: <catalog>
       series: "9.7"   # was "9.0"
   ```

3. Wait until every instance runs 9.7. The operator takes a backup first
   (unless `spec.upgrade.backupBeforeUpgrade` is `false`), then restarts the
   replicas on 9.7, switches over, and restarts the old primary. The cluster
   reports `Ready` for a moment between the backup and the first restart, so
   don't go by the phase alone. This must list the 9.7 image for every
   instance:

   ```bash
   kubectl get pods -n <namespace> -l mysql.cnmsql.co/instance \
     -o 'custom-columns=NAME:.metadata.name,IMAGE:.spec.containers[0].image'
   ```

   Each instance upgrades its data when it first starts on 9.7, and its log
   shows `Server upgrade from '90600' to '907xx' completed`. Until the roll is
   over, don't scale up, rebuild a replica or take a physical backup:
   XtraBackup 9.7 cannot copy a 9.6 server.

4. Take a new backup. Backups taken before the roll can only be restored onto
   9.6.

You can then upgrade the operator.

##### Option 2: stay on 9.6

Replace the cluster's `imageCatalogRef` with an `imageName` set to the image of
its `9.0` entry:

```yaml
spec:
  imageName: ghcr.io/cnmsql/cnmsql-instance:9.x
```

The image stays the same, so nothing restarts. After the operator upgrade, the
cluster keeps running 9.6 and the operator manages it as before. To move it to
9.7 later, load a logical backup into a new 9.7 cluster; see [Moving to another
server series](./logical-backups.md#moving-to-another-server-series).

##### If you already upgraded the operator

A cluster still on the `9.0` catalog entry is `Blocked`, with a message like
`Image ghcr.io/cnmsql/cnmsql-instance:9.x runs 9.6.0, which is not series 9.0
named by the ImageCatalog "9.0" entry`. Its instances keep serving, but the
operator doesn't manage it, not even to fail over. Switch it to `imageName` as
in option 2. The operator probes the image again, which keeps the cluster in
`Provisioning` for a minute or so, then accepts it and restarts the instances
once. From there, only a logical backup takes it to 9.7.

#### Before upgrading {#before-upgrading-to-090}

1. If you apply CRDs yourself rather than through `helm upgrade`, apply the
   0.9.0 CRDs first.

2. Check that every cluster is `Ready`:

   ```bash
   kubectl get clusters -A
   ```

3. Handle each 9.x cluster (see [above](#clusters-on-mysql-9x)).

4. Check that each cluster runs the series it names. List the clusters, then
   check the version on each primary:

   ```bash
   kubectl get clusters -A -o custom-columns=NAMESPACE:.metadata.namespace,NAME:.metadata.name,SERIES:.spec.imageCatalogRef.series,IMAGE:.spec.imageName,PRIMARY:.status.currentPrimary
   kubectl exec -n <namespace> <primary> -c mysql -- mysqld --version
   ```

   A cluster on catalog series `8.4`, or on an image tagged `:8.4`, must run
   8.4.x. If it doesn't, fix the catalog entry or the tag. Clusters whose image
   tag has no version (`:latest`, a digest) are not checked.

5. Remove the parameters the operator now manages (see
   [above](#parameters-the-operator-now-manages)). This lists the clusters
   that set one:

   ```bash
   kubectl get clusters -A -o json | jq -r '.items[]
     | (.spec.mysql.parameters // {} | keys
        | map(select(IN("log_output", "slow_query_log_file", "log_slow_query_file",
                        "extra_port", "extra_max_connections")))) as $k
     | select($k | length > 0)
     | "\(.metadata.namespace)/\(.metadata.name): \($k | join(", "))"'
   ```

6. Move hand-made grants on the metrics account into
   `spec.monitoring.privileges`. Anything beyond `PROCESS`,
   `REPLICATION CLIENT`, `REPLICATION SLAVE` on `*.*` and `SELECT` on
   `performance_schema.*` is revoked after the upgrade:

   ```bash
   echo "SHOW GRANTS FOR 'cnmsql_metrics'@'localhost';" | \
     kubectl cnmsql -n <namespace> shell <cluster> -- -N
   ```

7. Check the clusters that set custom monitoring queries, since they start
   running (see [above](#monitoring-settings-now-take-effect)):

   ```bash
   kubectl get clusters -A -o json | jq -r '.items[]
     | select(.spec.monitoring // {} | .customQueriesConfigMap or .customQueriesSecret
              or .disableDefaultQueries or .metricsQueriesTTL)
     | "\(.metadata.namespace)/\(.metadata.name)"'
   ```

8. Check the common name of user-provided certificates (see
   [above](#certificates-and-the-control-api)). List the clusters that have
   them, then read each certificate's subject:

   ```bash
   kubectl get clusters -A -o json | jq -r '.items[]
     | select(.spec.certificates.replicationTLSSecret or .spec.certificates.serverTLSSecret)
     | "\(.metadata.namespace)/\(.metadata.name) replication=\(.spec.certificates.replicationTLSSecret // "-") server=\(.spec.certificates.serverTLSSecret // "-")"'
   kubectl get secret -n <namespace> <secret> -o jsonpath='{.data.tls\.crt}' | \
     base64 -d | openssl x509 -noout -subject
   ```

   The replication certificate's subject must be `CN=cnmsql-operator`; the
   server certificate's must not.

9. Plan for the restarts and silence alerts on `Degraded` for the window.

#### Upgrading {#upgrading-to-090}

```bash
helm upgrade cnmsql oci://ghcr.io/cnmsql/charts/cnmsql \
  -n <operator-namespace> --version 0.9.0
```

Watch `kubectl get clusters -A`. Each cluster shows `Provisioning` while its
image is probed, `Degraded` while each instance restarts and `Switchover`
while the primary moves, then `Ready` with a `VERSION`. A three-instance
cluster takes a few minutes. Logical backups keep working during the roll.

#### After upgrading {#after-upgrading-to-090}

1. If a cluster is `Blocked`, read the reason. A parameter or certificate
   problem is in `phaseReason`, an image problem in the `ImageReady`
   condition:

   ```bash
   kubectl get cluster <name> -n <namespace> -o jsonpath='{.status.phaseReason}{"\n"}'
   kubectl get cluster <name> -n <namespace> \
     -o jsonpath='{.status.conditions[?(@.type=="ImageReady")].message}'
   ```

2. Check that `MetricsAccountReady` is `True` on every cluster and that your
   dashboards still get the metrics they rely on.

3. List the `DatabaseUser`s whose `Ready` reason is `UserConflict`. On 0.8.x,
   a create that timed out after MySQL had already created the account left
   the `DatabaseUser` in that state for good. 0.9.0 avoids this for new
   creates (see [Conflicts and adoption](./database-users.md#conflicts-and-adoption)),
   but it cannot tell which existing conflicts came from such a create. If
   the account is the one that `DatabaseUser` was meant to create, adopt it:

   ```bash
   kubectl get databaseuser -A \
     -o jsonpath='{range .items[?(@.status.conditions[0].reason=="UserConflict")]}{.metadata.namespace}/{.metadata.name}{"\n"}{end}'
   kubectl cnmsql -n <namespace> databaseuser adopt <name>
   ```

4. Upgrade the `kubectl cnmsql` plugin.

5. You can now use the
   [published catalogs](./instance-images.md#published-catalogs), digest
   references and the distroless images.

#### Downgrading to 0.8.x {#downgrading-to-08x}

A downgrade restarts every instance again. Data is not affected. Before you run
`helm rollback`:

1. Move any cluster whose tag has no version (a digest, `:latest`) back to a
   tag like `:8.4`: 0.8.x reads the version from the image tag.
2. Undo the 0.9.0 settings whose absence changes what the cluster does. 0.8.x
   ignores them:
   - `spec.enableFailover: false`: 0.8.x fails over automatically again.
   - `spec.backup.continuousArchiving.objectStore`: 0.8.x archives to
     `spec.backup.objectStore` instead, which splits the archive across two
     stores.
   - Custom monitoring queries stop running, and `spec.monitoring.privileges`
     is no longer applied. The grants stay as the 0.9.0 operator left them.

Use the 0.8.x plugin after the downgrade: the 0.9.0 plugin cannot open root
sessions on the 0.8.x instance manager, and the 0.8.x plugin cannot open them
on distroless images.

#### Slow query log and the run volume

The slow query log becomes usable (see [Slow query
log](./monitoring.md#slow-query-log)), which changes two things:

- The `run` volume of every instance Pod, mounted at `/var/run/mysqld`, is now
  memory-backed and capped at 32 MiB. This change to the Pod template is part
  of the restart above. Up to 32 MiB of it counts against the instance
  container's memory limit; check that clusters with a tight
  `resources.limits.memory` have room for it.
- `log_output`, `slow_query_log_file` and `log_slow_query_file` are now
  managed by the operator (see [Parameters the operator now
  manages](#parameters-the-operator-now-manages)).

### Upgrading from 0.7.x to 0.8.0

The upgrade keeps your data: checksums, archived binlogs and point-in-time
recovery from backups taken before the upgrade are unaffected. What it costs is
one restart of every instance, and a few settings behave differently afterwards.
Read the notes below, then follow the steps from
[Before upgrading](#before-upgrading-to-080) in order.

#### Instances roll once: passwords move from env vars to the API

Instance managers now read their MySQL account passwords from the cluster's
credential Secrets through the Kubernetes API, instead of from `MYSQL_*_PASSWORD`
environment variables. The instance Pods no longer carry those variables, so the
Pod template changes once: after upgrading the operator, every instance restarts
once through the normal rolling update (replicas first, then a switchover, then
the primary), even with `inPlaceInstanceManagerUpdates` enabled.

The same roll removes the `bootstrap` and `import` init containers from the Pod
template: an instance's data volume is now bootstrapped by a one-shot Job
(`<instance>-initdb`, `<instance>-restore`, `<instance>-join`,
`<instance>-import`) that runs before the Pod exists (see
[Cluster lifecycle](./cluster-lifecycle.md#instance-bootstrap)). Both changes
land in the same single restart per instance.

Each instance's ServiceAccount can `get` and `watch` only its own cluster's
credential Secrets, by name, and cannot `list` Secrets.

A changed credential Secret is now picked up within minutes, without a restart.
That includes a Secret regenerated wholesale by a GitOps or External Secrets
tool: replacing the Secret is a change, and the instance managers follow it.
Changing the Secret does not change the MySQL account, and no rotation path
runs `ALTER USER` for you (only the dump account is re-applied from its
Secret): run `ALTER USER` to the new password first, then update the Secret. A
Secret that no longer matches its MySQL account now fails every instance at
once instead of waiting for the next restart, and the instances report a
credential mismatch rather than looking unreachable; see [Upgrade procedure:
0.7.x to 0.8.0](#upgrading-from-07x-to-080) for the check to run before
upgrading.

A credential Secret that is deleted on a cluster with bootstrapped instances is
no longer regenerated, because a fresh random password would match no account.
The running instances keep the password they last read and the operator keeps
reconciling (failover included), but the Cluster reports `Degraded` with a
`CredentialSecretMissing` warning event until the Secret is restored with its
previous password: until then no instance can bootstrap, and an instance that
restarts cannot start. Clusters that have not bootstrapped any instance yet
still get their Secrets generated.

**Upgrade when no instance is initialising.** An instance whose old Pod is
still running its `bootstrap` init container when the operator upgrades keeps a
volume without the bootstrap annotation, which counts as bootstrapped. If the
roll recreates that Pod before the init container has finished, the new Pod
starts mysqld on an unfinished data directory. On an established cluster
auto-reinit re-clones a replica that ends up there; a primary must be
re-initialised by hand.

**Recovered clusters no longer need their source Backup.** A recovery source is
resolved only until the bootstrap primary's volume is bootstrapped. Clusters
that were blocked on every reconcile because their source Backup was deleted
recover by themselves after the upgrade, and the Backup, its object store and
its Secrets can go.

**`spec.backup.jobTemplate` now reaches the bootstrap Jobs.** Its
`priorityClassName` (over the instance's) and `tolerations` (added to the
instance's) also apply to bootstrap Jobs; `resources` keep sizing the restore
only; the template's `nodeSelector` and `affinity` are not applied, because
bootstrap Jobs follow the instance's scheduling so the data volume binds where
the instance Pod can run.

**Alerts on `Init:CrashLoopBackOff` must move.** A failing bootstrap no longer
shows as `Init:CrashLoopBackOff` on the instance Pod. Alert on the
`BootstrapFailed` condition or the `BootstrapJobFailed` event instead (see
[Troubleshooting](./troubleshooting.md#a-bootstrap-job-failed)).

**Never downgrade below 0.8.0 while a bootstrap Job is active.** The old
operator ignores the bootstrap Jobs and the volume annotation: it would create
the instance Pod while the Job still mounts the volume, and on an RWO volume
both can land on the same node, so two processes would write one data
directory. Before downgrading, this must show no active Job:

```bash
kubectl get jobs -A -l mysql.cnmsql.co/bootstrap-instance
```

Logical backups whose source instance has not rolled yet fail during the
rollout, because the backup worker no longer sends the dump account's password.
Avoid taking logical backups until every instance has restarted. Scheduled ones
simply run again at their next slot.

The replication account is now X.509-only: the unused replication password code
path is gone. Clusters managed by the operator already replicate over mTLS, so
this needs no action.

#### Before upgrading {#before-upgrading-to-080}

1. **Use a chart that ships the 0.8.0 CRDs.** 0.8.0 adds the `LogicalRestore`
   CRD and new fields on `Backup` and `ScheduledBackup`. `helm upgrade` applies
   them, because the chart ships its CRDs as templates. If you manage CRDs
   separately (GitOps, `kubectl apply`), apply the 0.8.0 CRDs before you move the
   operator image.

2. **Check that every cluster is `Ready` and no instance is initialising.** An
   instance still in its `bootstrap` init container must finish first (see
   [above](#instances-roll-once-passwords-move-from-env-vars-to-the-api)):

   ```bash
   kubectl get clusters -A
   kubectl get pods -A -l mysql.cnmsql.co/cluster | grep -E 'Init:|PodInitializing'
   ```

   The second command must print nothing.

3. **Check that the credential Secrets match their MySQL accounts.** 0.7.x read
   the passwords once, when a Pod started, so a Secret that was changed without
   `ALTER USER` (or regenerated by a GitOps or External Secrets controller) had
   no effect until the next restart. From 0.8.0 the instance managers use the
   Secret's current value: a mismatched `control` Secret makes every instance
   unready within minutes, and the `-rw`, `-ro` and `-r` Services go empty. Run
   this for each cluster:

   ```bash
   NS=<namespace> CLUSTER=<cluster>
   POD=$(kubectl -n $NS get cluster $CLUSTER -o jsonpath='{.status.currentPrimary}')
   for s in root control backup; do
     u=$(kubectl -n $NS get secret $CLUSTER-$s -o jsonpath='{.data.username}' | base64 -d)
     p=$(kubectl -n $NS get secret $CLUSTER-$s -o jsonpath='{.data.password}' | base64 -d)
     if kubectl -n $NS exec $POD -c mysql -- mysql -u"$u" -p"$p" -Ne 'select 1' >/dev/null 2>&1; then
       echo "$CLUSTER-$s: ok"
     else
       echo "$CLUSTER-$s: MISMATCH"
     fi
   done
   ```

   Fix any `MISMATCH` before upgrading, with `ALTER USER` to the Secret's value
   or by restoring the Secret to the account's password. If a controller
   regenerates these Secrets, stop it from doing so: the operator does not run
   `ALTER USER` for `root`, `control` or `backup`. From this release a deleted
   credential Secret is no longer regenerated either — on a cluster with
   bootstrapped instances the Cluster reports `Degraded` with a
   `CredentialSecretMissing` event until the Secret is restored with its
   previous password.

4. **Plan for the restarts.** Multi-instance clusters restart their replicas,
   switch over, then restart the old primary; writes fail for about a second
   during the switchover, which the Cluster reports as the `Switchover` phase.
   Single-instance clusters are down for as long as their instance takes to
   restart. You don't need to turn off `inPlaceInstanceManagerUpdates`: the
   operator never streams an in-place update to a Pod it is about to recreate,
   and every Pod is recreated by this roll.

#### Upgrading {#upgrading-to-080}

```bash
helm upgrade cnmsql oci://ghcr.io/cnmsql/charts/cnmsql \
  -n <operator-namespace> --version 0.8.0
```

Follow the roll with `kubectl get clusters -A`: each cluster goes through
`Upgrading` and returns to `Ready`. While it runs:

- Don't take logical backups; they fail on instances that have not restarted
  yet.
- Don't scale clusters or create new ones until the roll is over.

#### After upgrading {#after-upgrading-to-080}

1. Check that the roll finished everywhere: every cluster `Ready`, and no
   instance Pod carries a password variable any more:

   ```bash
   kubectl get pods -A -l mysql.cnmsql.co/cluster \
     -o jsonpath='{range .items[*]}{.metadata.name}{" "}{.spec.containers[0].env[*].name}{"\n"}{end}' \
     | grep PASSWORD
   ```

   This must print nothing.

2. Move alerts from `Init:CrashLoopBackOff` to the `BootstrapFailed` condition
   (see above).

3. Each cluster now has a `<cluster>-dump` Secret and a `cnmsql_dump` account,
   which [logical backups](./logical-backups.md) use.

#### Downgrading to 0.7.x {#downgrading-to-07x}

A downgrade restarts every instance once more, back to password environment
variables. Data is not affected. Before you run `helm rollback`:

1. Check that no bootstrap Job is active (see above).
2. Suspend or delete every `ScheduledBackup` with `method: logical`. 0.7.x
   rejects that method, so its scheduler fails on every slot and retries in a
   loop:

   ```bash
   kubectl patch scheduledbackup <name> --type merge -p '{"spec":{"suspend":true}}'
   ```

3. Expect logical Backups and `LogicalRestore` objects to stay as they are.
   0.7.x does not process them, and the chart keeps the `LogicalRestore` CRD on
   rollback, so they are still there when you upgrade again.

After upgrading to 0.8.0 again, delete any `Backup` whose `Progressing`
condition has reason `UnsupportedMethod`: the 0.7.x operator created it during
the upgrade, and it never runs.

### Changes in earlier releases

#### Binlogs are retained locally after archiving

Since 0.7.3, clusters with `spec.backup.continuousArchiving.enabled: true`
change their disk profile on upgrade. Previously the archiver purged each binary log from the data
volume as soon as it reached the object store, so local binlogs stayed near
zero. They are now kept until `binlogExpireSeconds` (default 604800, seven days)
so a lagged or returning replica can catch up from the primary instead of being
re-cloned from a backup.

**Action required.** The data volume must now hold the dataset plus roughly
`write throughput × binlogExpireSeconds` of binlogs. Before upgrading, check the
headroom on your archiving clusters:

```bash
kubectl exec <instance> -c mysql -- df -h /var/lib/mysql
kubectl exec <instance> -c mysql -- \
  sh -c 'du -sh /var/lib/mysql/binlog.* 2>/dev/null | tail -1'
```

Distroless instance images have no shell or `df`. Run the same commands from a
debug container that shares the instance's processes, through
`/proc/1/root/var/lib/mysql`:

```bash
kubectl debug -it <instance> --image=busybox --target=mysql -- sh
```

Then pick one:

- **Grow the volume.** Raise `spec.storage.size`; see
  [Storage](./storage.md). This is the option that preserves the new
  catch-up behaviour.
- **Shorten the window.** Lower
  `spec.backup.continuousArchiving.binlogExpireSeconds` to fit the disk you
  have. A shorter window still beats purge-on-archive for replica catch-up.
- **Keep the old behaviour.** Set
  `spec.backup.continuousArchiving.purgeAfterArchive: true` to purge binlogs
  once they are archived. Since 0.9.0 it also waits until every other instance
  has applied a binlog before purging it.

```yaml
spec:
  backup:
    continuousArchiving:
      enabled: true
      purgeAfterArchive: true # pre-upgrade behaviour
```

PITR is unaffected either way: recovery replays from the object store, not from
local binlogs. See [Local binlog
retention](./pitr.md#local-binlog-retention) for the sizing model and the
trade-off in full.

#### Single-instance clusters restart once

Since 0.7.6, instance Pods carry the switchover-on-drain `preStop` hook
whatever the instance count. Previously a single-instance cluster's Pod had no hook, so its
Pod template changed whenever the cluster was scaled to or from one instance.
That rolled the primary without a handoff and, on a scale-up, failed it over
instead of switching over. The hook now returns immediately when no replica is
streaming from the primary, so a single-instance teardown is not delayed.

**Expect one restart.** Each single-instance cluster with switchover-on-drain
enabled (the default) gets a new Pod template, so its only instance is restarted
once during the operator upgrade. Multi-instance clusters already carry the hook
and are not rolled for this change. Plan the operator upgrade for a window in
which a brief outage of your single-instance clusters is acceptable.

## Troubleshooting

**The rollout is stuck in `WaitingForUser`.** The primary is stale and
`spec.primaryUpdateStrategy` is `supervised`. Trigger a planned switchover to a
healthy replica (see [Planned
switchover](./operations.md#planned-switchover)), or set the strategy to
`unsupervised` if you prefer automatic handling.

**An in-place upgrade fails with a hash mismatch.** The binary streamed from the
operator did not match the expected hash declared in the `X-CNMSQL-Manager-Hash`
header. The stale binary on the instance is not replaced. This is a 400 error.
Check that the operator and instance images are compatible: the operator binary
must be the same architecture and build as the one in the bootstrap-controller
init container. If you are running a multi-architecture cluster, the operator
schedules its Deployment on a node whose architecture matches the instance
images.

**A replicated instance is stuck unready after a rolling upgrade.** The
recreated Pod may be unable to join replication. Check its logs with
`kubectl cnmsql logs` and verify the bootstrap-controller init container
completed. If the instance diverged during the upgrade, re-initialise it (see
[Re-initialise an
instance](./operations.md#re-initialise-an-instance-from-scratch)).

**The rollout skips a stale instance.** The instance may be fenced. Unfence it
first (see [Fence an instance](./operations.md#fence-an-instance)).

## Verification coverage

The upgrade controller has unit coverage for candidate ordering (replicas before
primary, fenced instances excluded), the single-instance and multi-instance
rollout paths, supervised and unsupervised primary strategies, switchover
fallback when no healthy replica exists, in-place binary streaming and hash
validation, FIFO log re-adoption across re-exec, and the restart-inplace command.

E2E tests validate end-to-end in-place upgrades (operator image update, hash
propagation, serialized rollout, mysqld uptime continuity) and in-place operator
upgrades (operator Deployment update, streaming, re-exec, status verification).
