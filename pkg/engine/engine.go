/*
Copyright 2026 The CNMSQL - CloudNative for MySQL Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

// Package engine is the single source of truth for every decision that differs
// between the database engines this operator can drive ("flavors"): today
// MySQL (Percona Server for MySQL) and MariaDB.
//
// Historically the divergence axis was the server *version*
// (pkg/management/mysql/version): call sites branched on
// ver.UsesReplicaTerminology(), ver.SemiSync(), etc. That is insufficient for a
// second engine whose GTID model, replication dialect and backup tool differ
// regardless of version. Engine widens the axis to a (flavor, version) pair and
// funnels each flavor-dependent decision through one interface.
//
// This is the foundation described in design/026-mariadb-support.md. It starts
// with the highest-risk facet — the GTID model — plus the cheap capability
// booleans; the interface grows (config rendering, lifecycle commands, backup
// tool) as later milestones land.
package engine

import (
	"fmt"

	"github.com/cnmsql/cnmsql/pkg/management/mysql/config"
	"github.com/cnmsql/cnmsql/pkg/management/mysql/version"
)

// Flavor selects the database engine a Cluster runs. It mirrors
// api/v1alpha1.Flavor but is duplicated here so the engine package does not
// depend on the API types (the in-Pod instance manager selects an Engine from an
// env var, without the CR).
type Flavor string

const (
	FlavorMySQL   Flavor = "mysql"
	FlavorMariaDB Flavor = "mariadb"

	defaultMySQLImage       = "ghcr.io/cnmsql/cnmsql-instance:8.0"
	defaultMariaDBImage     = "ghcr.io/cnmsql/cnmsql-mariadb-instance:11.4"
	defaultMySQLdBinary     = "mysqld"
	mariadbServerdBinary    = "mariadbd"
	mariadbInitBinary       = "mariadb-install-db"
	mariadbUpgradeBinaryStr = "mariadb-upgrade"
)

// Engine is the contract every flavor implements. Implementations are
// stateless value types selected once per reconcile (from spec.flavor) or per
// instance-manager boot (from the CNMSQL_FLAVOR env var).
type Engine interface {
	// Flavor identifies the engine.
	Flavor() Flavor

	// GTID interprets the engine's GTID position/set strings. This is the
	// engine-divergent heart of switchover, failover and errant-transaction
	// (diverged-instance) detection.
	GTID() GTIDModel

	// HasSuperReadOnly reports whether the server supports super_read_only.
	// MySQL does; MariaDB does not (only read_only exists), which changes how
	// the operator enforces read-only on replicas and fenced instances.
	HasSuperReadOnly() bool

	// SupportsGroupReplication gates spec.replication.mode=groupReplication.
	// MySQL supports it; MariaDB does not (its quorum story is Galera, which
	// this operator does not yet manage).
	SupportsGroupReplication() bool

	// --- versioning ---

	// ParseServerVersion normalizes a raw @@version string into a comparable
	// Version. MariaDB reports "11.4.3-MariaDB-..." which must be parsed into
	// a valid version.Version.
	ParseServerVersion(raw string) (version.Version, error)

	// Series maps a runtime version to its catalog/upgrade series.
	Series(version.Version) version.Version

	// Releases returns the flavor's registry of supported GA series, oldest
	// first, each tagged LTS or not.
	Releases() version.Releases

	// CheckUpgrade validates a version transition against the flavor's
	// registry: forward only, between known series, never skipping an LTS.
	CheckUpgrade(from, to version.Version) error

	// DefaultImage returns the default fully-qualified container image for
	// the latest supported series of this flavor.
	DefaultImage() string

	// --- replication SQL dialect ---

	// Repl returns the replication SQL dialect for this flavor.
	Repl() ReplDialect

	// --- semi-sync ---

	// SemiSync returns the semi-sync naming appropriate for the server version.
	SemiSync(version.Version) version.SemiSyncNaming

	// SemiSyncIsPlugin reports whether semi-sync is loaded as a plugin (MySQL)
	// or is built-in (MariaDB).
	SemiSyncIsPlugin() bool

	// --- capability ---

	// HasAdminInterface reports whether the server supports the administrative
	// network interface (admin_address/admin_port). MySQL 8.0.14+; MariaDB
	// does not.
	HasAdminInterface(version.Version) bool

	// HasExtraPort reports whether the server supports extra_port, a second
	// TCP listener with its own connection budget (extra_max_connections) and
	// its own reserved privileged slot. MariaDB only; MySQL uses the admin
	// interface instead.
	HasExtraPort() bool

	// HasLogReplicaUpdates reports whether the server uses the
	// log_replica_updates variable name instead of log_slave_updates.
	// MySQL 8.0+; MariaDB always uses log_slave_updates.
	HasLogReplicaUpdates(version.Version) bool

	// GTIDStartupArgs returns the command-line options needed to enable GTID
	// replication when starting a temporary server. MySQL requires explicit
	// --gtid-mode=ON and --enforce-gtid-consistency=ON; MariaDB always has
	// GTID enabled and rejects those options.
	GTIDStartupArgs() []string

	// UsesResetBinaryLogsAndGtids reports whether the server uses the modern
	// "RESET BINARY LOGS AND GTIDS" syntax (MySQL 8.4.0+) vs "RESET MASTER".
	UsesResetBinaryLogsAndGtids(version.Version) bool

	// UsesReplicaTerminology reports whether the server uses SOURCE/REPLICA
	// terminology (MySQL 8.0.23+) vs MASTER/SLAVE. MariaDB never adopted it.
	UsesReplicaTerminology(version.Version) bool

	// SupportsDynamicPrivileges reports whether the engine family has MySQL-8.0
	// dynamic privileges (BACKUP_ADMIN, *_ADMIN, CLONE_ADMIN, and the
	// performance_schema tables that back them). MariaDB has no equivalent and
	// rejects those GRANTs as a syntax error, so it is always false; callers
	// still gate MySQL on the 8.0 version boundary separately.
	SupportsDynamicPrivileges() bool

	// TLSReloadStatement returns the SQL that makes a running server reload its
	// TLS key material from disk without a restart. MySQL uses
	// "ALTER INSTANCE RELOAD TLS"; MariaDB has no such statement and reloads
	// with "FLUSH LOCAL SSL" (10.4+), the LOCAL form keeping the reload out of the
	// binary log so it never enters the replication timeline.
	TLSReloadStatement() string

	// --- config ---

	// IsGroupReplicationManagedKey reports whether a normalized config key
	// falls in the operator-owned Group Replication namespace.
	IsGroupReplicationManagedKey(normalized string) bool

	// BinlogExpire returns the version-appropriate binlog expiry variable name
	// and value for the given expiry seconds.
	BinlogExpire(ver version.Version, seconds int) (name, value string)

	// GTIDConfigSettings returns the ordered my.cnf key/value pairs that enable
	// the engine's GTID mode. MySQL needs gtid_mode/enforce_gtid_consistency;
	// MariaDB has no such variables (GTID is inherent with the binlog) and only
	// pins gtid_strict_mode. Emitting the MySQL variables to mariadbd aborts
	// startup with "unknown variable", so this must be flavor-selected.
	GTIDConfigSettings() [][2]string

	// DefaultAuthenticationPlugin returns the default server authentication
	// plugin: caching_sha2_password for MySQL 8.0+, mysql_native_password for
	// MariaDB.
	DefaultAuthenticationPlugin() string

	// --- backup tool ---

	// Backup returns the BackupTool facet: binary names and argument builders
	// for physical backup, restore and point-in-time replay.
	Backup() BackupTool

	// Logical returns the LogicalTool facet: the dump client, its arguments,
	// and the privileges of the account logical backups run as.
	Logical() LogicalTool

	// --- lifecycle commands ---

	// InitBinary returns the name of the binary used to initialize a fresh
	// data directory ("mysqld" for MySQL, "mariadb-install-db" for MariaDB).
	InitBinary() string

	// InitDataDirArgs returns the arguments passed to InitBinary to
	// initialize a fresh data directory (system tables).
	InitDataDirArgs(datadir string) []string

	// UpgradeArgs returns the arguments passed to the upgrade binary to
	// migrate system tables across a major/minor version boundary.
	// Socket is the path to the server's unix socket for the upgrade
	// binary to connect to the running server. User is the privileged
	// MySQL user for the upgrade connection.
	UpgradeArgs(socket, user string) []string

	// UpgradeBinary returns the name of the binary used to upgrade system
	// tables across version boundaries. Returns empty when the server
	// self-upgrades (MySQL: mysqld --upgrade=AUTO). MariaDB requires the
	// separate mariadb-upgrade binary.
	UpgradeBinary() string

	// ServerdCommand returns the name of the server daemon binary
	// ("mysqld" for MySQL, "mariadbd" for MariaDB).
	ServerdCommand() string
}

// ForFlavor returns the Engine for a flavor. An empty flavor resolves to MySQL
// so pre-flavor Clusters (whose spec.flavor defaults to "mysql") and callers
// that have not yet been threaded through the API keep the original behaviour.
func ForFlavor(f Flavor) (Engine, error) {
	switch f {
	case FlavorMySQL, "":
		return mysqlEngine{}, nil
	case FlavorMariaDB:
		return mariadbEngine{}, nil
	default:
		return nil, fmt.Errorf("unknown engine flavor %q", f)
	}
}

// MustForFlavor is ForFlavor for call sites that have already validated the
// flavor (e.g. behind an admission webhook enum). It panics on an unknown
// flavor.
func MustForFlavor(f Flavor) Engine {
	e, err := ForFlavor(f)
	if err != nil {
		panic(err)
	}
	return e
}

// SeriesFlavor reports which engine a release series belongs to, judged by the
// leading version component of the series in each engine's registry: MySQL owns
// 8 and 9, MariaDB owns 10 to 13. Matching on the leading component rather than
// the exact series keeps a series the registry lacks (MySQL 9.6, MariaDB 12.4)
// with its engine, so it is reported as unsupported rather than as a flavor
// mismatch. A series whose leading component appears in no registry (e.g. a
// MySQL calendar release such as 26.7 before any calendar series is supported)
// is unclaimed and returns false, so callers must not read it as belonging to
// the other engine.
func SeriesFlavor(series version.Version) (Flavor, bool) {
	for _, e := range []Engine{mysqlEngine{}, mariadbEngine{}} {
		for _, s := range e.Releases().Series() {
			if s.Major == series.Major {
				return e.Flavor(), true
			}
		}
	}
	return "", false
}

// --- MySQL engine ---

type mysqlEngine struct{}

func (mysqlEngine) Flavor() Flavor                 { return FlavorMySQL }
func (mysqlEngine) GTID() GTIDModel                { return mysqlGTID{} }
func (mysqlEngine) HasSuperReadOnly() bool         { return true }
func (mysqlEngine) SupportsGroupReplication() bool { return true }

// versioning

func (mysqlEngine) ParseServerVersion(raw string) (version.Version, error) {
	return version.Parse(raw)
}

func (mysqlEngine) Series(v version.Version) version.Version {
	return v.Series()
}

func (mysqlEngine) Releases() version.Releases {
	return append(version.Releases(nil), version.MySQLReleases...)
}

func (mysqlEngine) CheckUpgrade(from, to version.Version) error {
	return version.CheckUpgrade(from, to)
}

func (mysqlEngine) DefaultImage() string {
	return defaultMySQLImage
}

// replication dialect

func (mysqlEngine) Repl() ReplDialect {
	return mysqlReplDialect{}
}

// semi-sync

func (mysqlEngine) SemiSync(v version.Version) version.SemiSyncNaming {
	return v.SemiSync()
}

func (mysqlEngine) SemiSyncIsPlugin() bool { return true }

// capability

func (mysqlEngine) HasAdminInterface(v version.Version) bool {
	return v.HasAdminInterface()
}

func (mysqlEngine) HasExtraPort() bool { return false }

func (mysqlEngine) HasLogReplicaUpdates(v version.Version) bool {
	return v.HasLogReplicaUpdates()
}

func (mysqlEngine) GTIDStartupArgs() []string {
	return []string{"--gtid-mode=ON", "--enforce-gtid-consistency=ON"}
}

func (mysqlEngine) UsesResetBinaryLogsAndGtids(v version.Version) bool {
	return v.UsesResetBinaryLogsAndGtids()
}

func (mysqlEngine) UsesReplicaTerminology(v version.Version) bool {
	return v.UsesReplicaTerminology()
}

func (mysqlEngine) SupportsDynamicPrivileges() bool { return true }

func (mysqlEngine) TLSReloadStatement() string { return "ALTER INSTANCE RELOAD TLS" }

// config

func (mysqlEngine) IsGroupReplicationManagedKey(normalized string) bool {
	return config.IsGroupReplicationManagedKey(normalized)
}

func (mysqlEngine) BinlogExpire(ver version.Version, seconds int) (string, string) {
	return config.BinlogExpire(ver, seconds)
}

func (mysqlEngine) GTIDConfigSettings() [][2]string {
	return [][2]string{
		{"gtid_mode", "ON"},
		{"enforce_gtid_consistency", "ON"},
	}
}

func (mysqlEngine) DefaultAuthenticationPlugin() string {
	return "caching_sha2_password"
}

func (mysqlEngine) Backup() BackupTool {
	return mysqlBackupTool{}
}

func (mysqlEngine) Logical() LogicalTool {
	return mysqlLogicalTool{}
}

func (mysqlEngine) InitBinary() string {
	return defaultMySQLdBinary
}

func (mysqlEngine) InitDataDirArgs(datadir string) []string {
	return []string{"--initialize-insecure", "--datadir=" + datadir}
}

func (mysqlEngine) UpgradeArgs(_, _ string) []string {
	return nil
}

func (mysqlEngine) UpgradeBinary() string {
	return ""
}

func (mysqlEngine) ServerdCommand() string {
	return defaultMySQLdBinary
}

// --- MariaDB engine ---

type mariadbEngine struct{}

func (mariadbEngine) Flavor() Flavor                 { return FlavorMariaDB }
func (mariadbEngine) GTID() GTIDModel                { return mariadbGTID{} }
func (mariadbEngine) HasSuperReadOnly() bool         { return false }
func (mariadbEngine) SupportsGroupReplication() bool { return false }

// versioning — MariaDB has its own release registry and normalizes @@version
// strings that carry a "-MariaDB-" suffix.

// mariadbReleases lists the MariaDB series this operator supports, oldest
// first. The LTS series are 10.11, 11.4, 11.8 and 12.3; the series between them
// are rolling releases, each fixed upstream only until the next one ships. The
// shared rule (never skip an LTS) is stricter than MariaDB's own "upgrade from
// any earlier version", which only documents hops between neighbouring LTS
// series. 11.0 to 11.3 predate the rolling model and have no images, and a
// series still in RC (such as 13.2) is left out until it is GA.
var mariadbReleases = version.Releases{
	{Series: version.Version{Major: 10, Minor: 11}, LTS: true},
	{Series: version.Version{Major: 11, Minor: 4}, LTS: true},
	{Series: version.Version{Major: 11, Minor: 5}},
	{Series: version.Version{Major: 11, Minor: 6}},
	{Series: version.Version{Major: 11, Minor: 7}},
	{Series: version.Version{Major: 11, Minor: 8}, LTS: true},
	{Series: version.Version{Major: 12, Minor: 0}},
	{Series: version.Version{Major: 12, Minor: 1}},
	{Series: version.Version{Major: 12, Minor: 2}},
	{Series: version.Version{Major: 12, Minor: 3}, LTS: true},
	{Series: version.Version{Major: 13, Minor: 0}},
	{Series: version.Version{Major: 13, Minor: 1}},
}

func (mariadbEngine) ParseServerVersion(raw string) (version.Version, error) {
	return version.Parse(raw)
}

func (mariadbEngine) Series(v version.Version) version.Version {
	return version.Version{Major: v.Major, Minor: v.Minor}
}

func (mariadbEngine) Releases() version.Releases {
	return append(version.Releases(nil), mariadbReleases...)
}

func (mariadbEngine) CheckUpgrade(from, to version.Version) error {
	return mariadbReleases.CheckUpgrade(from, to, "MariaDB")
}

func (mariadbEngine) DefaultImage() string {
	return defaultMariaDBImage
}

// replication dialect

func (mariadbEngine) Repl() ReplDialect {
	return mariadbReplDialect{}
}

// semi-sync — MariaDB keeps the master/slave naming and semi-sync is built-in
// (no INSTALL PLUGIN).

func (mariadbEngine) SemiSync(version.Version) version.SemiSyncNaming {
	return mariadbSemiSyncNaming()
}

// mariadbSemiSyncNaming is the single source of truth for MariaDB's semi-sync
// system-variable names, shared by the engine's config facet (SemiSync) and its
// replication dialect (SemiSyncNaming). Every supported series (10.11 through
// 12.3) still spells them rpl_semi_sync_master_* / rpl_semi_sync_slave_*; the
// MySQL source/replica names are unknown to mariadbd, which only warns about
// them under the loose- prefix and leaves semi-sync off. There is no
// acknowledgement count variable: the source always waits for exactly one
// replica, so WaitForCountVar is empty. The wait point defaults to AFTER_COMMIT
// on MariaDB, and is pinned to AFTER_SYNC to match MySQL.
// Semi-sync is built into the MariaDB server: there is no INSTALL PLUGIN and no
// shared library, so Plugin*/Lib* are intentionally left empty — reading them
// without gating on SemiSyncIsPlugin() (which is false) is a bug.
func mariadbSemiSyncNaming() version.SemiSyncNaming {
	return version.SemiSyncNaming{
		EnabledVarSource:  "rpl_semi_sync_master_enabled",
		EnabledVarReplica: "rpl_semi_sync_slave_enabled",
		TimeoutVar:        "rpl_semi_sync_master_timeout",
		WaitNoReplicaVar:  "rpl_semi_sync_master_wait_no_slave",
		StatusVarSource:   "Rpl_semi_sync_master_status",
		ClientsVarSource:  "Rpl_semi_sync_master_clients",
		WaitPointVar:      "rpl_semi_sync_master_wait_point",
	}
}

func (mariadbEngine) SemiSyncIsPlugin() bool { return false }

// capability

func (mariadbEngine) HasAdminInterface(version.Version) bool {
	return false
}

func (mariadbEngine) HasExtraPort() bool { return true }

func (mariadbEngine) HasLogReplicaUpdates(version.Version) bool {
	return false
}

func (mariadbEngine) GTIDStartupArgs() []string {
	return nil
}

func (mariadbEngine) UsesResetBinaryLogsAndGtids(version.Version) bool {
	return false
}

func (mariadbEngine) UsesReplicaTerminology(version.Version) bool {
	return false
}

func (mariadbEngine) SupportsDynamicPrivileges() bool { return false }

// TLSReloadStatement: MariaDB has no ALTER INSTANCE RELOAD TLS; FLUSH SSL
// (10.4+) re-reads the server's TLS key material from disk without a restart.
// The LOCAL modifier keeps it out of the binary log: a plain FLUSH SSL is
// binlogged, so on a read-only replica it would write a transaction in domain 0
// under that replica's own server_id and diverge it from the primary's GTID
// stream (gtid_strict_mode then rejects the primary's next GTID as out-of-order).
// TLS reload is a node-local operation and must never enter the replication
// timeline. MySQL's ALTER INSTANCE RELOAD TLS is not binlogged, so this only
// affects MariaDB.
func (mariadbEngine) TLSReloadStatement() string { return "FLUSH LOCAL SSL" }

// config

func (mariadbEngine) IsGroupReplicationManagedKey(normalized string) bool {
	_ = normalized
	return false
}

func (mariadbEngine) BinlogExpire(ver version.Version, seconds int) (string, string) {
	return config.BinlogExpire(ver, seconds)
}

func (mariadbEngine) GTIDConfigSettings() [][2]string {
	// MariaDB has no gtid_mode/enforce_gtid_consistency: GTID is inherent once
	// the binary log is enabled. gtid_strict_mode is the safety analog of
	// enforce_gtid_consistency, refusing out-of-order GTIDs.
	return [][2]string{
		{"gtid_strict_mode", "ON"},
	}
}

func (mariadbEngine) DefaultAuthenticationPlugin() string {
	return "mysql_native_password"
}

func (mariadbEngine) Backup() BackupTool {
	return mariadbBackupTool{}
}

func (mariadbEngine) Logical() LogicalTool {
	return mariadbLogicalTool{}
}

func (mariadbEngine) InitBinary() string {
	return mariadbInitBinary
}

func (mariadbEngine) InitDataDirArgs(datadir string) []string {
	return []string{
		"--datadir=" + datadir,
		"--auth-root-authentication-method=normal",
		"--skip-test-db",
	}
}

func (mariadbEngine) UpgradeArgs(socket, user string) []string {
	return []string{"--force", "--socket=" + socket, "-u" + user}
}

func (mariadbEngine) UpgradeBinary() string {
	return mariadbUpgradeBinaryStr
}

func (mariadbEngine) ServerdCommand() string {
	return mariadbServerdBinary
}
