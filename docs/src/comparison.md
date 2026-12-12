---
title: "Comparison with Other Operators"
description: "How cnmsql compares with the Percona Operator for MySQL, Oracle's MySQL Operator for Kubernetes, mariadb-operator and MOCO, and when to pick something else."
sidebar_position: 3
---

# Comparison with other operators

Several operators run MySQL or MariaDB on Kubernetes. This page sets out where
cnmsql differs from the ones you are most likely to be weighing it against, and
where another project is the better fit.

The other columns are a summary of each project's own README and documentation as
of December 2026. Projects move quickly: check the linked docs before you decide,
and if something here is out of date, open a pull request to fix it.

## At a glance

| | cnmsql | [Percona Operator for MySQL](https://docs.percona.com/percona-operator-for-mysql/ps/) | [MySQL Operator for Kubernetes](https://dev.mysql.com/doc/mysql-operator/en/) (Oracle) | [mariadb-operator](https://github.com/mariadb-operator/mariadb-operator) | [MOCO](https://github.com/cybozu-go/moco) |
|---|---|---|---|---|---|
| **Engines** | Percona Server 8.0, 8.4, 9.7; MariaDB 10.11, 11.4, 12.3 | Percona Server for MySQL | MySQL | MariaDB | MySQL 8.4 LTS |
| **Replication** | GTID async or semi-sync, or Group Replication | Group Replication; async with Orchestrator (tech preview) | InnoDB Cluster (Group Replication) | Async replication or Galera | GTID semi-sync |
| **Who runs failover** | The operator (async), the group (GR) | The group (GR), Orchestrator (async) | The group | The operator or MaxScale | The operator |
| **Proxy** | Role-routed Services, optional ProxySQL `Pooler` | HAProxy or MySQL Router | MySQL Router | Optional MaxScale | Role-routed Services |
| **Backups** | XtraBackup or mariadb-backup to S3, CSI volume snapshots, logical dumps | XtraBackup | MySQL Shell dump; MySQL Enterprise Backup with the Enterprise edition | mariadb-backup, volume snapshots, mariadb-dump | Scheduled full dumps plus binlogs |
| **Point-in-time recovery** | Yes, from continuous binlog archiving | Yes, from a binlog server | Not documented | Listed; see their docs for its status | Yes |
| **License** | Apache 2.0 | Apache 2.0 | [See their LICENSE](https://github.com/mysql/mysql-operator/blob/trunk/LICENSE) | MIT | Apache 2.0 |

## What cnmsql does differently

**Pods and PVCs, without StatefulSets.** The operator creates and owns every Pod
and PersistentVolumeClaim itself. That lets it pick which instance to restart or
remove, grow a volume and recycle only the Pod that needs it, and switch over to
a replica before touching the primary. The [cluster lifecycle](./cluster-lifecycle.md)
page explains how.

**One API for MySQL and MariaDB.** `spec.flavor` selects the engine. Clusters,
backups, schedules, databases and image catalogs use the same resources whichever
engine you pick. See the [MariaDB flavor](./mariadb.md) page for what differs.

**No orchestrator sidecar for async replication.** With GTID replication the
operator itself elects the new primary, fences the old one with a lease, and
rejoins it as a replica. Nothing else has to agree with it. With Group
Replication, the group elects the primary and the operator follows it. See
[replication and failover](./replication-failover.md).

**Backups that fit the job.** Physical XtraBackup streams for disaster recovery,
CSI volume snapshots for large volumes, and logical dumps for partial restores
or moving across versions. XtraBackup archives and volume snapshots can both serve
as the base for point-in-time recovery.

## When to pick something else

- **You need Galera** or multi-primary writes on MariaDB: use mariadb-operator.
- **You need sharding** across many MySQL servers: look at
  [Vitess](https://vitess.io), which solves a different problem.
- **You want vendor support** for the operator: Percona, Oracle and MariaDB
  offer commercial support for their own operators.
- **You need a formally stable API today.** cnmsql is at `v1alpha1` and has a
  single maintainer. The project avoids breaking changes: when one can't be
  avoided, it ships with an easy migration path. Still, read the release notes
  and the [operator upgrade guide](./operator-upgrades.md) before upgrading.

If you run cnmsql in production, add yourself to
[ADOPTERS.md](https://github.com/cnmsql/cnmsql/blob/main/ADOPTERS.md). It helps
other people decide.
