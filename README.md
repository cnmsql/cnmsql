<p align="center">
  <img src="https://raw.githubusercontent.com/cnmsql/cnmsql/main/docs/static/img/cnmsql.png" alt="CNMSQL - CloudNative for MySQL" width="200" />
</p>

<p align="center">
  <a href="https://github.com/cnmsql/cnmsql/actions/workflows/test.yml"><img src="https://github.com/cnmsql/cnmsql/actions/workflows/test.yml/badge.svg" alt="Unit Tests" /></a>
  <a href="https://github.com/cnmsql/cnmsql/actions/workflows/test.yml"><img src="https://img.shields.io/endpoint?url=https%3A%2F%2Fraw.githubusercontent.com%2Fcnmsql%2Fcnmsql%2Fbadges%2F.github%2Fbadges%2Fcoverage.json" alt="Code Coverage" /></a>
  <a href="https://github.com/cnmsql/cnmsql/actions/workflows/lint.yml"><img src="https://github.com/cnmsql/cnmsql/actions/workflows/lint.yml/badge.svg" alt="Lint" /></a>
  <a href="https://github.com/cnmsql/cnmsql/actions/workflows/e2e.yml?query=event%3Aschedule"><img src="https://github.com/cnmsql/cnmsql/actions/workflows/e2e.yml/badge.svg?branch=main&event=schedule" alt="Nightly E2E Tests" /></a>
  <a href="https://github.com/cnmsql/cnmsql/actions/workflows/fuzz-hunt.yml?query=event%3Aschedule"><img src="https://github.com/cnmsql/cnmsql/actions/workflows/fuzz-hunt.yml/badge.svg?branch=main&event=schedule" alt="Nightly Fuzz Hunt" /></a>
  <a href="https://github.com/cnmsql/cnmsql/blob/main/LICENSE"><img src="https://img.shields.io/badge/license-Apache%202.0-blue.svg" alt="License" /></a>
  <a href="https://github.com/cnmsql/cnmsql/actions/workflows/codeql.yml"><img src="https://github.com/cnmsql/cnmsql/actions/workflows/codeql.yml/badge.svg?branch=main" alt="CodeQL" /></a>
  <a href="https://scorecard.dev/viewer/?uri=github.com/cnmsql/cnmsql"><img src="https://api.scorecard.dev/projects/github.com/cnmsql/cnmsql/badge" alt="OpenSSF Scorecard" /></a>
  <a href="https://cnmsql.co"><img src="https://img.shields.io/badge/docs-cnmsql.co-blue" alt="Documentation" /></a>
</p>

# CNMSQL - CloudNative for MySQL

A Kubernetes operator for [Percona Server for MySQL](https://www.percona.com/software/mysql-database/percona-server) and [MariaDB](https://mariadb.org). Declare a `Cluster` and the operator runs it: replication with automatic failover, role-routed Services, physical backups to S3-compatible storage, and point-in-time recovery. Its design borrows from [CloudNativePG](https://cloudnative-pg.io/), adapted for MySQL: the operator manages Pods and PVCs directly, without StatefulSets or an external orchestrator.

> CNMSQL - CloudNative for MySQL is an independent project. It is not affiliated with, endorsed by, or associated with Oracle, MySQL, MariaDB, the [CNCF](https://www.cncf.io/), or the [CloudNativePG](https://cloudnative-pg.io/) project and its maintainers.

Full documentation at **[cnmsql.co](https://cnmsql.co)**.

## Quickstart

You need a Kubernetes cluster ([Kind](https://kind.sigs.k8s.io/) works), `kubectl`, `helm`, and [cert-manager](https://cert-manager.io/docs/installation/):

```bash
kubectl apply -f https://github.com/cert-manager/cert-manager/releases/latest/download/cert-manager.yaml
kubectl wait --for=condition=Available deployment/cert-manager-webhook -n cert-manager --timeout=5m
```

Install the operator and the `kubectl cnmsql` plugin:

```bash
helm install cnmsql oci://ghcr.io/cnmsql/charts/cnmsql --namespace cnmsql --create-namespace

curl -sSfL https://github.com/cnmsql/cnmsql/raw/main/hack/install-cnmsql-plugin.sh | sh -s -- -b ~/.local/bin
```

Prefer plain manifests? Each release ships one: `kubectl apply --server-side -f https://raw.githubusercontent.com/cnmsql/cnmsql/v0.11.0/dist/install.yaml`.

Create a three-instance cluster:

```bash
kubectl apply -f - <<'YAML'
apiVersion: mysql.cnmsql.co/v1alpha1
kind: Cluster
metadata:
  name: cluster-sample
spec:
  instances: 3
  imageName: ghcr.io/cnmsql/cnmsql-instance:8.4
  storage:
    size: 10Gi
  bootstrap:
    initdb:
      database: app
      owner: app
YAML

kubectl wait --for=condition=Ready cluster/cluster-sample --timeout=15m
kubectl cnmsql status cluster-sample
```

Connect through `cluster-sample-rw` (primary), `cluster-sample-ro` (replicas), or `cluster-sample-r` (any ready instance). The application password is in a generated Secret:

```bash
kubectl run mysql-client --rm -it --image=mysql:8.4 --restart=Never -- \
  mysql -h cluster-sample-rw -u app -p"$(kubectl get secret cluster-sample-app-app -o jsonpath='{.data.password}' | base64 -d)" app
```

Want MariaDB instead? Add `flavor: mariadb` and use `ghcr.io/cnmsql/cnmsql-mariadb-instance:11.4`. The [full quickstart](https://cnmsql.co/quickstart) goes on to scaling and backups.

## Features

| | |
|---|---|
| **Engines** | Percona Server for MySQL 8.0, 8.4 and 9.7, or MariaDB 10.11, 11.4 and 12.3, chosen per cluster with `spec.flavor` |
| **Replication** | GTID async or semi-sync replication with planned switchover, automatic failover and former-primary rejoin, or MySQL Group Replication |
| **Routing** | `-rw`, `-ro` and `-r` Services that follow the primary through failover, plus an optional ProxySQL `Pooler` with read/write splitting |
| **Backups** | XtraBackup to S3-compatible storage, CSI volume snapshots, or logical SQL dumps for partial restores; cron schedules and retention |
| **Recovery** | Continuous binlog archiving and point-in-time recovery to a timestamp |
| **Day 2** | Rolling minor and major version upgrades, online parameter changes, volume expansion, HPA/VPA support, fencing |
| **Accounts** | Declarative `Database` and `DatabaseUser` resources for schemas, owners, grants and password rotation |
| **Security** | mTLS between the operator and instances, MySQL TLS, per-instance identity, rootless slim images |
| **Observability** | Prometheus metrics with PodMonitor support and the `kubectl cnmsql` plugin for status, promotion, restarts and backups |

All resources live under `mysql.cnmsql.co/v1alpha1`. The [API reference](https://cnmsql.co/api-reference) lists every field.

## How It Compares

cnmsql covers MySQL and MariaDB behind one API, runs async failover itself without an orchestrator sidecar, and backs up through XtraBackup, CSI volume snapshots or logical dumps, with point-in-time recovery from the first two. It has no Galera support and no sharding, and its API is still `v1alpha1`, although breaking changes only ship with an easy migration path. [Comparison with other operators](https://cnmsql.co/comparison) sets it side by side with the Percona Operator for MySQL, Oracle's MySQL Operator, mariadb-operator and MOCO, and says when one of those is the better fit.

## Documentation

- [Cluster lifecycle](https://cnmsql.co/cluster-lifecycle)
- [MariaDB flavor](https://cnmsql.co/mariadb)
- [Replication and failover](https://cnmsql.co/replication-failover)
- [Group Replication](https://cnmsql.co/group-replication)
- [Pooler (ProxySQL)](https://cnmsql.co/pooler)
- [Physical backup and recovery](https://cnmsql.co/backup-recovery)
- [Point-in-time recovery](https://cnmsql.co/pitr)
- [Volume snapshot backups](https://cnmsql.co/volume-snapshots)
- [Logical backups](https://cnmsql.co/logical-backups)
- [Scheduled backups](https://cnmsql.co/scheduled-backups)
- [Object store configuration](https://cnmsql.co/object-store)
- [Multi-tenancy](https://cnmsql.co/multi-tenancy)
- [Security model](https://cnmsql.co/security-model)
- [Operations runbooks](https://cnmsql.co/operations)
- [Troubleshooting](https://cnmsql.co/troubleshooting)

## Community

Questions, ideas, and setups you want to share go in [GitHub Discussions](https://github.com/cnmsql/cnmsql/discussions). Use [issues](https://github.com/cnmsql/cnmsql/issues) for bugs and feature requests. If you run CNMSQL, add yourself to [ADOPTERS.md](ADOPTERS.md).

## Development

Built with [Kubebuilder](https://book.kubebuilder.io). To run a locally built operator in Kind, build and load the image, then deploy it with `make deploy IMG=<image>`. Common targets:

```bash
make manifests generate   # Regenerate CRDs, RBAC, and DeepCopy after editing types
make lint-fix             # Auto-fix code style
make test                 # Run unit tests (Ginkgo + Gomega on envtest)
make run                  # Run the controller locally against the current kubeconfig
```

Run `make help` for the full list. [CONTRIBUTING.md](CONTRIBUTING.md) covers the contribution workflow.

## License

Apache License 2.0. See [LICENSE](LICENSE).
