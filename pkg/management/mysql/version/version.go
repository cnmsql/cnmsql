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

// Package version parses and compares MySQL server versions. It is shared by
// the config renderer and the replication manager, both of which make
// keyword/feature decisions based on the running server version.
package version

import (
	"fmt"
	"strconv"
	"strings"
)

// Version is a parsed MySQL major.minor.patch version.
type Version struct {
	Major int
	Minor int
	Patch int
}

// Parse extracts the version from a MySQL version string such as "8.0.36",
// "5.7.44-48" or "8.4". A leading "v" is tolerated and any vendor suffix after
// a dash is dropped.
func Parse(v string) (Version, error) {
	v = strings.TrimSpace(v)
	v = strings.TrimPrefix(v, "v")
	if v == "" {
		return Version{}, fmt.Errorf("empty MySQL version")
	}

	if idx := strings.IndexByte(v, '-'); idx != -1 {
		v = v[:idx]
	}

	parts := strings.Split(v, ".")
	out := Version{}
	var err error

	out.Major, err = strconv.Atoi(parts[0])
	if err != nil {
		return Version{}, fmt.Errorf("invalid MySQL version %q: %w", v, err)
	}
	if len(parts) > 1 {
		if out.Minor, err = strconv.Atoi(parts[1]); err != nil {
			return Version{}, fmt.Errorf("invalid MySQL version %q: %w", v, err)
		}
	}
	if len(parts) > 2 {
		if out.Patch, err = strconv.Atoi(parts[2]); err != nil {
			return Version{}, fmt.Errorf("invalid MySQL version %q: %w", v, err)
		}
	}

	return out, nil
}

// Series returns the major.minor release series of the version, with the patch
// component zeroed. MySQL upgrades are reasoned about per series (8.0, 8.4,
// 9.7), not per patch.
func (v Version) Series() Version {
	return Version{Major: v.Major, Minor: v.Minor}
}

// Release is one GA server series an engine supports, and whether it is a
// long-term support series. MySQL calls the others Innovation releases and
// MariaDB calls them rolling releases; both reach end of life when the next
// series ships.
type Release struct {
	Series Version
	LTS    bool
}

// Releases is an engine's registry of supported GA series, oldest first. It is
// an explicit list and never inferred from the version number: under MySQL
// calendar versioning the number does not say whether a series is LTS, and
// MariaDB only names its LTS once the year's last release is out.
type Releases []Release

// index returns the position of v's series in the registry, or -1.
func (r Releases) index(v Version) int {
	s := v.Series()
	for i, rel := range r {
		if rel.Series == s {
			return i
		}
	}
	return -1
}

// Known reports whether v's series is in the registry.
func (r Releases) Known(v Version) bool {
	return r.index(v) != -1
}

// Series returns the registered series, oldest first.
func (r Releases) Series() []Version {
	out := make([]Version, len(r))
	for i, rel := range r {
		out[i] = rel.Series
	}
	return out
}

// Validate reports whether the registry is usable by CheckUpgrade: not empty,
// and its series strictly ascending, so each is listed once and a later entry
// is always a newer series.
func (r Releases) Validate() error {
	if len(r) == 0 {
		return fmt.Errorf("release registry is empty")
	}
	for i := 1; i < len(r); i++ {
		prev, cur := r[i-1].Series, r[i].Series
		if prev.AtLeast(cur.Major, cur.Minor, 0) {
			return fmt.Errorf("release registry is not ascending: %d.%d is listed after %d.%d",
				cur.Major, cur.Minor, prev.Major, prev.Minor)
		}
	}
	return nil
}

// CheckUpgrade validates an in-place move from one server version to another.
// The rule follows MySQL's upgrade paths and is applied to MariaDB as well: an
// upgrade from series A to a newer series B is allowed if and only if no LTS
// series lies strictly between them. Both A and B may be LTS or not. A patch
// bump within a series is a no-op. A downgrade, or a series missing from the
// registry on either side, is rejected; a skipped LTS is rejected with an error
// naming the LTS to upgrade to first. label names the engine in the errors.
func (r Releases) CheckUpgrade(from, to Version, label string) error {
	if from.Series() == to.Series() {
		return nil
	}
	fromIdx := r.index(from)
	toIdx := r.index(to)
	if fromIdx == -1 {
		return fmt.Errorf("unsupported source %s series %d.%d", label, from.Major, from.Minor)
	}
	if toIdx == -1 {
		return fmt.Errorf("unsupported target %s series %d.%d", label, to.Major, to.Minor)
	}
	if toIdx < fromIdx {
		return fmt.Errorf("downgrade from %s %d.%d to %d.%d is not supported",
			label, from.Major, from.Minor, to.Major, to.Minor)
	}
	for _, rel := range r[fromIdx+1 : toIdx] {
		if rel.LTS {
			return fmt.Errorf("cannot upgrade from %s %d.%d directly to %d.%d: upgrade to %d.%d first",
				label, from.Major, from.Minor, to.Major, to.Minor, rel.Series.Major, rel.Series.Minor)
		}
	}
	return nil
}

// MySQLReleases is the registry of MySQL series this operator supports. 8.0 is
// a bugfix series, which upstream treats like an LTS: it cannot be skipped.
// Only LTS series are listed, by policy (#321): backups, restores and replica
// provisioning depend on XtraBackup, so a series needs GA Percona Server and
// XtraBackup builds, and Innovation series reach end of life too quickly to be
// worth qualifying. CheckUpgrade still implements upstream's full rule, so the
// registry is the only thing to change if that policy ever does.
var MySQLReleases = Releases{
	{Series: Version{Major: 8, Minor: 0}, LTS: true},
	{Series: Version{Major: 8, Minor: 4}, LTS: true},
	{Series: Version{Major: 9, Minor: 7}, LTS: true},
}

// CheckUpgrade validates a MySQL server-version transition against
// MySQLReleases. Both the admission webhook and the instance manager call it
// (through the engine) so the rule is enforced identically in both places.
func CheckUpgrade(from, to Version) error {
	return MySQLReleases.CheckUpgrade(from, to, "MySQL")
}

// AtLeast reports whether the version is greater than or equal to
// major.minor.patch.
func (v Version) AtLeast(major, minor, patch int) bool {
	switch {
	case v.Major != major:
		return v.Major > major
	case v.Minor != minor:
		return v.Minor > minor
	default:
		return v.Patch >= patch
	}
}

// UsesReplicaTerminology reports whether the server uses the modern
// SOURCE/REPLICA replication syntax (CHANGE REPLICATION SOURCE TO, START
// REPLICA, SHOW REPLICA STATUS), introduced in MySQL 8.0.23. Older servers use
// the MASTER/SLAVE syntax.
func (v Version) UsesReplicaTerminology() bool {
	return v.AtLeast(8, 0, 23)
}

// HasSuperReadOnly reports whether super_read_only is available (MySQL 5.7.8+).
func (v Version) HasSuperReadOnly() bool {
	return v.AtLeast(5, 7, 8)
}

// HasGetSourcePublicKey reports whether CHANGE MASTER/REPLICATION SOURCE accepts
// the GET_{MASTER,SOURCE}_PUBLIC_KEY clause, which fetches the
// caching_sha2_password public key over a non-TLS link. Added in MySQL 5.7.23 /
// 8.0.4; older servers reject it as a syntax error.
func (v Version) HasGetSourcePublicKey() bool {
	return v.AtLeast(5, 7, 23)
}

// HasLogReplicaUpdates reports whether the log_replica_updates spelling is used
// instead of log_slave_updates (MySQL 8.0+).
func (v Version) HasLogReplicaUpdates() bool {
	return v.AtLeast(8, 0, 0)
}

// HasAdminInterface reports whether the server supports the administrative
// network interface (admin_address/admin_port), introduced in MySQL 8.0.14.
// Connections on that interface are not governed by max_connections, so the
// instance manager can always reach mysqld even when client connections are
// exhausted. On older servers the manager must rely on the reserved
// SUPER/CONNECTION_ADMIN connection slot instead.
func (v Version) HasAdminInterface() bool {
	return v.AtLeast(8, 0, 14)
}

// UsesResetBinaryLogsAndGtids reports whether the server uses
// "RESET BINARY LOGS AND GTIDS" (MySQL 8.4.0+) instead of the now-deprecated
// "RESET MASTER".
func (v Version) UsesResetBinaryLogsAndGtids() bool {
	return v.AtLeast(8, 4, 0)
}

// SupportsGroupReplication reports whether the server may run MySQL Group
// Replication under this operator. Group Replication exists from 8.0.0, but the
// operator requires a floor of 8.0.22 for stable single-primary auto-rejoin and
// the consistency levels it relies on. 5.6/5.7 GR is unsupported.
func (v Version) SupportsGroupReplication() bool {
	return v.AtLeast(8, 0, 22)
}

// HasGroupReplicationClone reports whether distributed recovery may use the
// Clone plugin to provision a joining member (MySQL 8.0.17+). Below this a join
// can only recover by replaying binlogs from a donor, which fails when the
// donor's logs have been purged past the joiner's position.
func (v Version) HasGroupReplicationClone() bool {
	return v.AtLeast(8, 0, 17)
}

// GroupReplicationDefaultsToMySQLStack reports whether the server's default
// group_replication_communication_stack is MYSQL rather than XCOM. MySQL 26.7,
// the first calendar-versioned release, flipped the default; every earlier
// release defaults to XCOM. All members of a group must share one stack, so a
// member on such a server must pin XCOM to keep joining a group of older members.
func (v Version) GroupReplicationDefaultsToMySQLStack() bool {
	return v.AtLeast(26, 7, 0)
}

// GroupReplicationRequiresNoBinlogChecksum reports whether Group Replication
// requires binlog_checksum=NONE. Versions before 8.0.21 reject a non-NONE
// checksum when starting the group; 8.0.21+ tolerate the default CRC32, so the
// operator only forces NONE on the older servers.
func (v Version) GroupReplicationRequiresNoBinlogChecksum() bool {
	return !v.AtLeast(8, 0, 21)
}

// usesSourceSemiSyncNaming reports whether the server uses the source/replica
// semi-sync plugin and variable naming (MySQL 8.0.26+) instead of master/slave.
func (v Version) usesSourceSemiSyncNaming() bool {
	return v.AtLeast(8, 0, 26)
}

// SemiSyncNaming holds the version-appropriate identifiers for semi-synchronous
// replication: the system variable names, the plugin names and the shared
// library file names.
type SemiSyncNaming struct {
	// EnabledVarSource / EnabledVarReplica are the *_enabled system variables.
	EnabledVarSource  string
	EnabledVarReplica string
	// WaitForCountVar bounds how many acknowledgements the source waits for.
	// Empty when the engine always waits for exactly one (MariaDB).
	WaitForCountVar string
	// TimeoutVar bounds the acknowledgement wait, in milliseconds.
	TimeoutVar string
	// WaitNoReplicaVar decides whether the source keeps waiting for the
	// timeout when fewer replicas than the wait count are connected (ON, the
	// server default) or falls back to asynchronous replication at once (OFF).
	WaitNoReplicaVar string
	// StatusVarSource is the live status variable that is ON while the source
	// runs semi-synchronously and OFF once it fell back to asynchronous
	// replication, unlike the configuration flag EnabledVarSource.
	StatusVarSource string
	// ClientsVarSource is the status variable counting connected semi-sync
	// replicas.
	ClientsVarSource string
	// WaitPointVar, when set, is pinned to AFTER_SYNC so the source waits for
	// the acknowledgement before committing to its storage engine: no other
	// session sees a transaction that a failover could lose. Empty where that
	// is already the default (MySQL).
	WaitPointVar string
	// PluginSource / PluginReplica are the INSTALL PLUGIN names.
	PluginSource  string
	PluginReplica string
	// LibSource / LibReplica are the plugin shared-library file names.
	LibSource  string
	LibReplica string
}

// SemiSync returns the semi-sync naming appropriate for the server version.
func (v Version) SemiSync() SemiSyncNaming {
	if v.usesSourceSemiSyncNaming() {
		return SemiSyncNaming{
			EnabledVarSource:  "rpl_semi_sync_source_enabled",
			EnabledVarReplica: "rpl_semi_sync_replica_enabled",
			WaitForCountVar:   "rpl_semi_sync_source_wait_for_replica_count",
			TimeoutVar:        "rpl_semi_sync_source_timeout",
			WaitNoReplicaVar:  "rpl_semi_sync_source_wait_no_replica",
			StatusVarSource:   "Rpl_semi_sync_source_status",
			ClientsVarSource:  "Rpl_semi_sync_source_clients",
			PluginSource:      "rpl_semi_sync_source",
			PluginReplica:     "rpl_semi_sync_replica",
			LibSource:         "semisync_source.so",
			LibReplica:        "semisync_replica.so",
		}
	}
	return SemiSyncNaming{
		EnabledVarSource:  "rpl_semi_sync_master_enabled",
		EnabledVarReplica: "rpl_semi_sync_slave_enabled",
		WaitForCountVar:   "rpl_semi_sync_master_wait_for_slave_count",
		TimeoutVar:        "rpl_semi_sync_master_timeout",
		WaitNoReplicaVar:  "rpl_semi_sync_master_wait_no_slave",
		StatusVarSource:   "Rpl_semi_sync_master_status",
		ClientsVarSource:  "Rpl_semi_sync_master_clients",
		PluginSource:      "rpl_semi_sync_master",
		PluginReplica:     "rpl_semi_sync_slave",
		LibSource:         "semisync_master.so",
		LibReplica:        "semisync_slave.so",
	}
}
