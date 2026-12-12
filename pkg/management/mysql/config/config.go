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

// Package config renders the mysqld configuration (my.cnf) for a cnmsql
// instance. The operator owns a set of replication- and TLS-critical keys; user
// supplied parameters may not override them. Rendering is version-aware to cope
// with keyword differences between MySQL 5.7 and 8.0+.
package config

import (
	"errors"
	"fmt"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"

	"github.com/cnmsql/cnmsql/pkg/management/mysql/pool"
	"github.com/cnmsql/cnmsql/pkg/management/mysql/version"
)

// DefaultAdminPort is the default MySQL administrative interface port.
const DefaultAdminPort = 33062

// DefaultAdminAddress is the default bind address for the administrative
// interface. Loopback keeps it reachable only from inside the pod (the instance
// manager), never from the network.
const DefaultAdminAddress = "127.0.0.1"

// DefaultGroupReplicationPort is the port the Group Replication communication
// (XCom) layer listens on, used for group_replication_local_address and the
// group seeds. Operator-owned; not user-tunable in v1.
const DefaultGroupReplicationPort = 33061

// TopologyMode selects the replication topology an instance is rendered for. It
// mirrors spec.replication.mode; an empty value renders async (the default).
type TopologyMode string

const (
	// TopologyAsync renders asynchronous / semi-synchronous GTID replication.
	TopologyAsync TopologyMode = "async"
	// TopologyGroupReplication renders single-primary MySQL Group Replication.
	TopologyGroupReplication TopologyMode = "groupReplication"
)

// Role is the replication role an instance is rendered for.
type Role string

const (
	// RolePrimary is a read-write source instance.
	RolePrimary Role = "primary"
	// RoleReplica is a read-only replica instance.
	RoleReplica Role = "replica"
)

// TLSPaths holds the on-disk locations of the TLS material used by mysqld.
type TLSPaths struct {
	CA   string
	Cert string
	Key  string
}

func (t TLSPaths) isset() bool {
	return t.CA != "" && t.Cert != "" && t.Key != ""
}

// SemiSync configures semi-synchronous replication rendering.
type SemiSync struct {
	// Enabled installs and turns on the semi-sync plugins via the rendered
	// configuration. The plugins themselves are loaded at runtime by the
	// replication package; here we only render the related variables.
	Enabled bool
	// WaitForReplicaCount mirrors rpl_semi_sync_source_wait_for_replica_count.
	WaitForReplicaCount int
	// TimeoutMillis mirrors rpl_semi_sync_source_timeout.
	TimeoutMillis int
	// WaitNoReplica pins rpl_semi_sync_source_wait_no_replica (or the legacy
	// rpl_semi_sync_master_wait_no_slave) ON, so a primary with no connected
	// replica still waits for the timeout instead of falling back to
	// asynchronous replication at once. Set for "required" data durability
	// (design 044).
	WaitNoReplica bool
}

// ServerConfig is the fully-resolved input to rendering a my.cnf.
type ServerConfig struct {
	// ServerID is the unique mysqld server id. Required and >0.
	ServerID int
	// Version is the MySQL server version, e.g. "8.0.36" or "5.7.44".
	Version string
	// Role determines read-only/super-read-only handling.
	Role Role
	// DataDir, Socket and Port locate the server.
	DataDir string
	Socket  string
	Port    int
	// SlowLogFile is where mysqld writes its slow query log, on the run volume.
	// The instance manager tails and rotates it (design 037). When set,
	// log_output is pinned to FILE so the log cannot move to the mysql.slow_log
	// table on the data volume.
	SlowLogFile string
	// ReportHost is the address replicas report to the source.
	ReportHost string
	// BinlogFormat is the binary log format (ROW/STATEMENT/MIXED).
	BinlogFormat string
	// AdminAddress and AdminPort configure the administrative network interface
	// (MySQL 8.0.14+), a separate listener not governed by max_connections that
	// guarantees the instance manager can always reach mysqld. They are ignored
	// on older servers. When AdminAddress is empty it defaults to loopback.
	// On MariaDB AdminPort is the extra_port instead (see HasExtraPort).
	AdminAddress string
	AdminPort    int
	// TLS holds the TLS material paths; mTLS is enforced when set.
	TLS TLSPaths
	// SemiSync configures semi-synchronous replication.
	SemiSync SemiSync
	// Archiving configures continuous binary-log archiving durability/RPO
	// settings. Rendered only when enabled.
	Archiving Archiving
	// TopologyMode selects async (default) vs Group Replication rendering. When
	// TopologyGroupReplication the GroupReplication block below is rendered.
	TopologyMode TopologyMode
	// GroupReplication holds the Group Replication settings. Rendered only when
	// TopologyMode is TopologyGroupReplication.
	GroupReplication GroupReplication
	// UserParameters are operator-validated user my.cnf settings.
	UserParameters map[string]string
	// PluginLibraries are the shared objects of the plugins spec.mysql.plugins
	// asks for, as PluginLibraries resolved them. Each is rendered as a
	// plugin_load_add line.
	PluginLibraries []string
	// HasAdminInterface reports whether to render admin_address/admin_port.
	// Set from the engine to avoid flavor-dependent version.Version methods.
	HasAdminInterface bool
	// HasExtraPort reports whether to render MariaDB's extra_port (on
	// AdminPort) and extra_max_connections. Honoured only with engine
	// capabilities (SemiSyncNaming set): MySQL has no such variable.
	HasExtraPort bool
	// HasSuperReadOnly reports whether super_read_only is available.
	HasSuperReadOnly bool
	// HasLogReplicaUpdates reports whether log_replica_updates (MySQL 8.0+)
	// is preferred over log_slave_updates.
	HasLogReplicaUpdates bool
	// SemiSyncNaming overrides the version-derived semi-sync variable names
	// when the engine provides a divergent set (MariaDB uses master/slave
	// regardless of version; MySQL 8.0.26+ uses source/replica).
	SemiSyncNaming *version.SemiSyncNaming
	// GTIDSettings are the engine's GTID-enabling my.cnf pairs, used in place of
	// the MySQL-only gtid_mode/enforce_gtid_consistency when engine-aware
	// (SemiSyncNaming set). MariaDB rejects the MySQL variables outright.
	GTIDSettings [][2]string
}

// GroupReplication is the fully-resolved input to rendering the
// group_replication_* settings. Addresses, seeds and the group name are
// operator-computed; the tunables mirror spec.replication.groupReplication.
type GroupReplication struct {
	// GroupName is the pinned group_replication_group_name (a UUID), stable for
	// the life of the group and identical on every member.
	GroupName string
	// LocalAddress is this member's XCom address, "<pod-fqdn>:<port>".
	LocalAddress string
	// GroupSeeds is the comma-separated list of member XCom addresses used to
	// reach an existing group when (re)joining.
	GroupSeeds string
	// IPAllowlist scopes group_replication_ip_allowlist to the cluster's network
	// (e.g. the Pod CIDR or service domain). Empty leaves the server default.
	IPAllowlist string
	// Consistency, ExitStateAction and AutoRejoinTries mirror the spec tunables.
	Consistency     string
	ExitStateAction string
	AutoRejoinTries int
	// RecoverySSL, when set, renders the distributed-recovery SSL channel paths,
	// reusing the cluster's TLS material.
	RecoverySSL TLSPaths
}

// Archiving configures the binary-log settings continuous archiving relies on.
// log_bin, gtid_mode, enforce_gtid_consistency and log_replica_updates are
// always rendered (they are replication requirements); these settings add the
// durability and RPO knobs archiving needs on top.
type Archiving struct {
	// Enabled renders the archiving-specific binary-log settings.
	Enabled bool
	// MaxBinlogSizeMB caps the active binary log before mysqld rotates it,
	// bounding the size-based RPO. 0 leaves the server default.
	MaxBinlogSizeMB int
	// BinlogExpireSeconds is the conservative backstop after which mysqld may
	// expire a binary log, applied under the active purge gate. 0 leaves the
	// server default.
	BinlogExpireSeconds int
}

// managedKeys are the [mysqld] keys the operator fully controls. Users may not
// set them through UserParameters.
var managedKeys = map[string]struct{}{
	"server-id":                {},
	"server_id":                {},
	"gtid_mode":                {},
	"gtid-mode":                {},
	"enforce_gtid_consistency": {},
	"enforce-gtid-consistency": {},
	"log_bin":                  {},
	"log-bin":                  {},
	"log_replica_updates":      {},
	"log_slave_updates":        {},
	"relay_log":                {},
	"relay-log":                {},
	"read_only":                {},
	"super_read_only":          {},
	"datadir":                  {},
	"socket":                   {},
	"report_host":              {},
	"admin_address":            {},
	"admin-address":            {},
	"admin_port":               {},
	"admin-port":               {},
	"extra_port":               {},
	"extra_max_connections":    {},
	"ssl_ca":                   {},
	"ssl-ca":                   {},
	"ssl_cert":                 {},
	"ssl-cert":                 {},
	"ssl_key":                  {},
	"ssl-key":                  {},
	"binlog_format":            {},
	"binlog-format":            {},
	// Continuous-archiving durability/RPO knobs. Owned by the operator so a user
	// override cannot undermine the archive's durability guarantees.
	"sync_binlog":                {},
	"max_binlog_size":            {},
	"binlog_expire_logs_seconds": {},
	keyExpireLogsDays:            {},
	// The slow log lives on the capped run volume and is tailed by the instance
	// manager (design 037); log_slow_query_file is MariaDB's name for it.
	"slow_query_log_file": {},
	"log_slow_query_file": {},
	"log_output":          {},
}

// deniedKeys are [mysqld] keys that the operator does not itself set but which
// would break the managed topology, leak the administrative interface, subvert
// TLS, or relocate on-disk paths the operator relies on. They are rejected on
// top of managedKeys so a user override cannot destabilise an instance.
var deniedKeys = map[string]struct{}{
	// A second replication domain makes the binlog archive multi-domain, where
	// point-in-time recovery cannot leave a dead branch out (design 039).
	"gtid_domain_id": {},
	"gtid-domain-id": {},
	// MariaDB 13.0+ archived redo log format, which mariadb-backup cannot read
	// ("cannot read redo log header"): backups, replica provisioning and PITR
	// all stop. The format sticks once enabled, even after the option is
	// removed, and in my.cnf on an existing datadir InnoDB refuses to start.
	// Recheck when mariadb-backup supports it (#186).
	"innodb_log_archive":       {},
	"innodb_log_archive_start": {},
	"basedir":                  {},
	"pid_file":                 {},
	"port":                     {},
	"tmpdir":                   {},
	"plugin_dir":               {},
	"secure_file_priv":         {},
	"log_error":                {},
	"log_bin_basename":         {},
	"relay_log_basename":       {},
	"general_log_file":         {},
	"server_uuid":              {},
	"skip_slave_start":         {},
	"skip_replica_start":       {},
	"report_port":              {},
	"auto_generate_certs":      {},
	"admin_ssl_ca":             {},
	"admin_ssl_cert":           {},
	"admin_ssl_key":            {},
	"admin_tls_ciphersuites":   {},
	"tls_ciphersuites":         {},
	// SQL the server runs with full privileges, and plugin loading.
	"init_file":         {},
	"init_replica":      {},
	"init_slave":        {},
	"plugin_load":       {},
	"early_plugin_load": {},
	// Paths the server reads from or writes to as the mysqld UID: pointing them
	// elsewhere in the Pod reads or overwrites files the instance relies on.
	"innodb_data_home_dir":         {},
	"innodb_data_file_path":        {},
	"innodb_log_group_home_dir":    {},
	"innodb_undo_directory":        {},
	"innodb_directories":           {},
	"innodb_temp_tablespaces_dir":  {},
	"innodb_temp_data_file_path":   {},
	"innodb_tmpdir":                {},
	"innodb_doublewrite_dir":       {},
	"innodb_redo_log_archive_dirs": {},
	"innodb_buffer_pool_filename":  {},
	"log_bin_index":                {},
	"relay_log_index":              {},
	"relay_log_info_file":          {},
	"master_info_file":             {},
	"log_tc":                       {},
	"log_basename":                 {},
	"aria_log_dir_path":            {},
	"slave_load_tmpdir":            {},
	"replica_load_tmpdir":          {},
	"lc_messages_dir":              {},
	"character_sets_dir":           {},
	"ft_stopword_file":             {},
	"debug":                        {},
	"keyring_file_data":            {},
	"keyring_encrypted_file_data":  {},
	"mysqlx_socket":                {},
	"chroot":                       {},
	"user":                         {},
	// Key and CA material: a substituted RSA key pair exposes passwords that
	// clients send RSA-encrypted.
	"sha256_password_private_key_path":       {},
	"sha256_password_public_key_path":        {},
	"caching_sha2_password_private_key_path": {},
	"caching_sha2_password_public_key_path":  {},
	"ssl_capath":                             {},
	"ssl_crl":                                {},
	"ssl_crlpath":                            {},
	"admin_ssl_capath":                       {},
	"admin_ssl_crl":                          {},
	"admin_ssl_crlpath":                      {},
	"skip_grant_tables":                      {},
	"skip_networking":                        {},
	"bind_address":                           {},
}

// optionModifiers are the prefixes mysqld's option parser accepts in front of
// an option name. loose_ comes first, then at most one value modifier
// (autoset_ is MariaDB's). `loose-plugin_dir = /x` sets plugin_dir, so the
// deny check looks through them.
var optionModifiers = []string{"skip_", "enable_", "disable_", "maximum_", "autoset_"}

// exactOptionPrefixes are real server options that are also proper prefixes of
// a denied or managed key. MariaDB expands a unique option prefix to the full
// name (secure_file_pri sets secure_file_priv), so such prefixes are denied,
// but an exact option name wins over the expansion and these stay allowed.
// Collected from mysqld --verbose --help on MySQL 8.4/9.7 and MariaDB 10.11.
var exactOptionPrefixes = map[string]struct{}{
	"general_log":        {},
	"innodb":             {},
	"innodb_doublewrite": {},
	"lc_messages":        {},
	"log_slow_query":     {},
	"mysqlx":             {},
	"slow_query_log":     {},
	"ssl":                {},
}

// validParameterKey is the shape of a my.cnf option name. Anything else
// (a section header, a !include directive, an embedded "=") would let the key
// rewrite the file around it.
var validParameterKey = regexp.MustCompile(`^[A-Za-z0-9_.-]+$`)

// deprecatedKeys maps [mysqld] keys that are accepted but discouraged to a
// human-readable replacement. They produce a warning rather than a rejection.
var deprecatedKeys = map[string]string{
	"master_info_repository":    "removed on 8.0.23+; replication metadata is stored in tables",
	"relay_log_info_repository": "removed on 8.0.23+; replication metadata is stored in tables",
	"slave_parallel_workers":    "renamed to replica_parallel_workers on 8.0+",
	"slave_parallel_type":       "renamed to replica_parallel_type on 8.0+",
}

// removedKey records a [mysqld] system variable that a MySQL series stops
// accepting. Carrying such a variable across a major upgrade aborts mysqld
// startup ("unknown variable"), so the renderer drops it for servers at or above
// the removal series and the operator surfaces a warning.
type removedKey struct {
	major, minor int    // series at which the variable is removed
	hint         string // human-readable guidance
}

// removedKeys maps a normalized variable name to the series that removed it.
// Conservative, high-confidence entries only; extend as further removals are
// qualified.
var removedKeys = map[string]removedKey{
	"default_authentication_plugin": {8, 4, "removed in 8.4; use authentication_policy"},
	"master_info_repository":        {8, 4, "removed in 8.4; replication metadata is stored in tables"},
	"relay_log_info_repository":     {8, 4, "removed in 8.4; replication metadata is stored in tables"},
	keyExpireLogsDays:               {8, 4, "removed in 8.4; use binlog_expire_logs_seconds"},
	"log_bin_use_v1_row_events":     {8, 4, "removed in 8.4"},
	"slave_rows_search_algorithms":  {8, 4, "removed in 8.4"},
}

// removedAt reports whether the (normalized) key is removed at or before ver and,
// if so, the guidance for the user.
func removedAt(normalized string, ver version.Version) (string, bool) {
	r, ok := removedKeys[normalized]
	if !ok {
		return "", false
	}
	if ver.AtLeast(r.major, r.minor, 0) {
		return r.hint, true
	}
	return "", false
}

// RemovedUserParameters returns human-readable warnings for any user parameters
// that the target server version no longer accepts and that the renderer will
// therefore drop, sorted by key. The operator surfaces these so a silently
// dropped setting is visible across a major upgrade.
func RemovedUserParameters(versionStr string, params map[string]string) []string {
	ver, err := version.Parse(versionStr)
	if err != nil {
		return nil
	}
	var warnings []string
	for key := range params {
		if hint, ok := removedAt(normalizeKey(key), ver); ok {
			warnings = append(warnings, fmt.Sprintf("%s: %s", key, hint))
		}
	}
	sort.Strings(warnings)
	return warnings
}

// normalizeKey lowercases and converts dashes to underscores so that the
// dash/underscore variants of a key compare equal.
func normalizeKey(key string) string {
	return strings.ReplaceAll(strings.ToLower(strings.TrimSpace(key)), "-", "_")
}

// groupReplicationKeyPrefix matches the entire group_replication_* namespace
// plus plugin_load_add, which the operator owns under Group Replication. Treated
// as managed so a user parameter can never destabilise the group.
const groupReplicationKeyPrefix = "group_replication_"

// Server variable names referenced from more than one code path.
const (
	keyPluginLoadAdd  = "plugin_load_add"
	keyExpireLogsDays = "expire_logs_days"
)

// isGroupReplicationManagedKey reports whether the (normalized) key falls in the
// operator-owned Group Replication namespace.
func isGroupReplicationManagedKey(normalized string) bool {
	return strings.HasPrefix(normalized, groupReplicationKeyPrefix) || normalized == keyPluginLoadAdd
}

// IsGroupReplicationManagedKey is the exported wrapper for the engine package.
func IsGroupReplicationManagedKey(normalized string) bool {
	return isGroupReplicationManagedKey(normalized)
}

// StripGroupReplication removes every operator-owned Group Replication line
// (the group_replication_* namespace and plugin_load_add) from a rendered
// my.cnf, leaving comments, the section header and all other settings intact.
//
// It exists for `mysqld --initialize`: that mode deliberately ignores
// plugin_load_add (see MySQL warning MY-013501), so group_replication.so is
// never loaded and every group_replication_* setting becomes an "unknown
// variable" that aborts initialization after the data directory has been
// partially written. The GR block is meaningless during --initialize anyway, so
// the initializer feeds mysqld a stripped copy of the runtime config.
func StripGroupReplication(content string) string {
	lines := strings.Split(content, "\n")
	kept := make([]string, 0, len(lines))
	for _, line := range lines {
		trimmed := strings.TrimSpace(line)
		if trimmed != "" && !strings.HasPrefix(trimmed, "#") && !strings.HasPrefix(trimmed, "[") {
			key := trimmed
			if before, _, ok := strings.Cut(trimmed, "="); ok {
				key = before
			}
			if isGroupReplicationManagedKey(normalizeKey(key)) {
				continue
			}
		}
		kept = append(kept, line)
	}
	return strings.Join(kept, "\n")
}

// StripForInitialize returns a rendered my.cnf fit for initializing a data
// directory. On top of StripGroupReplication it drops the variables of the
// plugins the file loads: no plugin is loaded during initialization, so
// connection_control_failed_connections_threshold and the like would be
// unknown variables there, as the group_replication_* ones are.
func StripForInitialize(content string) string {
	libraries := map[string]struct{}{}
	for line := range strings.SplitSeq(content, "\n") {
		if key, value, ok := strings.Cut(strings.TrimSpace(line), "="); ok && normalizeKey(key) == keyPluginLoadAdd {
			libraries[strings.TrimSpace(value)] = struct{}{}
		}
	}
	prefixes := pluginVariablePrefixes(libraries)

	lines := strings.Split(StripGroupReplication(content), "\n")
	kept := make([]string, 0, len(lines))
	for _, line := range lines {
		trimmed := strings.TrimSpace(line)
		if trimmed != "" && !strings.HasPrefix(trimmed, "#") && !strings.HasPrefix(trimmed, "[") {
			key, _, _ := strings.Cut(trimmed, "=")
			name := strings.TrimPrefix(normalizeKey(key), "loose_")
			if slices.ContainsFunc(prefixes, func(prefix string) bool { return strings.HasPrefix(name, prefix) }) {
				continue
			}
		}
		kept = append(kept, line)
	}
	return strings.Join(kept, "\n")
}

// IsManagedKey reports whether the given my.cnf key is owned by the operator.
func IsManagedKey(key string) bool {
	k := normalizeKey(key)
	if isGroupReplicationManagedKey(k) {
		return true
	}
	_, ok := managedKeys[k]
	return ok
}

// IsDeniedKey reports whether the given my.cnf key is forbidden to users,
// whether because the operator manages it or because overriding it would
// destabilise the instance. The key is checked under every name mysqld may
// resolve it to: with its option modifiers removed, and as an abbreviation of a
// denied name.
func IsDeniedKey(key string) bool {
	k := normalizeKey(key)
	names := []string{k}
	rest, loose := strings.CutPrefix(k, "loose_")
	if loose {
		names = append(names, rest)
	}
	for _, m := range optionModifiers {
		if name, ok := strings.CutPrefix(rest, m); ok {
			names = append(names, name)
			break
		}
	}
	return slices.ContainsFunc(names, isDeniedName)
}

// isDeniedName reports whether a normalized option name, with no modifiers, is
// denied or abbreviates a denied name.
func isDeniedName(name string) bool {
	if isGroupReplicationManagedKey(name) {
		return true
	}
	if _, ok := managedKeys[name]; ok {
		return true
	}
	if _, ok := deniedKeys[name]; ok {
		return true
	}
	if _, ok := exactOptionPrefixes[name]; ok {
		return false
	}
	if strings.HasPrefix(groupReplicationKeyPrefix, name) || strings.HasPrefix(keyPluginLoadAdd, name) {
		return true
	}
	for _, set := range []map[string]struct{}{managedKeys, deniedKeys} {
		for full := range set {
			if strings.HasPrefix(full, name) {
				return true
			}
		}
	}
	return false
}

// semiSyncWaitNoReplicaNames are both spellings of the wait-no-replica
// variable: MySQL 8.0.26+ and the legacy/MariaDB name.
var semiSyncWaitNoReplicaNames = []string{
	"rpl_semi_sync_source_wait_no_replica",
	"rpl_semi_sync_master_wait_no_slave",
}

// semiSyncWaitNoReplicaUniquePrefixes are the shortest prefixes that name only
// the wait-no-replica variable: anything shorter also matches
// rpl_semi_sync_*_wait_point or *_wait_for_*_count, which the server would
// refuse as ambiguous rather than expand.
var semiSyncWaitNoReplicaUniquePrefixes = []string{
	"rpl_semi_sync_source_wait_n",
	"rpl_semi_sync_master_wait_n",
}

// IsSemiSyncWaitNoReplicaKey reports whether a my.cnf key sets the semi-sync
// wait-no-replica variable under any name mysqld resolves to it: either
// spelling, behind loose_ or a value modifier (skip_ turns it OFF), or as a
// unique abbreviation.
func IsSemiSyncWaitNoReplicaKey(key string) bool {
	k := normalizeKey(key)
	names := []string{k}
	rest, loose := strings.CutPrefix(k, "loose_")
	if loose {
		names = append(names, rest)
	}
	for _, m := range optionModifiers {
		if name, ok := strings.CutPrefix(rest, m); ok {
			names = append(names, name)
			break
		}
	}
	for _, name := range names {
		for i, full := range semiSyncWaitNoReplicaNames {
			if strings.HasPrefix(full, name) && strings.HasPrefix(name, semiSyncWaitNoReplicaUniquePrefixes[i]) {
				return true
			}
		}
	}
	return false
}

// ValidateUserParameters returns an error listing any user parameters that are
// malformed, collide with operator-managed keys, or are otherwise denied. Keys
// must be plain option names and values must fit on one my.cnf line: the
// renderer writes both verbatim.
func ValidateUserParameters(params map[string]string) error {
	var malformed, conflicts []string
	for key, value := range params {
		switch {
		case !validParameterKey.MatchString(key):
			malformed = append(malformed, fmt.Sprintf("%q (invalid name)", key))
		case strings.ContainsAny(value, "\n\r\x00"):
			malformed = append(malformed, fmt.Sprintf("%s (value contains a line break or NUL)", key))
		case IsDeniedKey(key):
			conflicts = append(conflicts, key)
		}
	}
	var msgs []string
	if len(malformed) > 0 {
		sort.Strings(malformed)
		msgs = append(msgs, "the following parameters are malformed: "+strings.Join(malformed, ", "))
	}
	if len(conflicts) > 0 {
		sort.Strings(conflicts)
		msgs = append(msgs, "the following parameters are managed by the operator and cannot be set: "+
			strings.Join(conflicts, ", "))
	}
	if len(msgs) == 0 {
		return nil
	}
	return errors.New(strings.Join(msgs, "; "))
}

// DeprecatedUserParameters returns human-readable warnings for any user
// parameters that are accepted but discouraged, sorted by key.
func DeprecatedUserParameters(params map[string]string) []string {
	var warnings []string
	for key := range params {
		if hint, ok := deprecatedKeys[normalizeKey(key)]; ok {
			warnings = append(warnings, fmt.Sprintf("%s: %s", key, hint))
		}
	}
	sort.Strings(warnings)
	return warnings
}

// Render produces the my.cnf content for the given server configuration. It
// returns an error if the configuration is invalid or user parameters collide
// with managed keys.
func (c *ServerConfig) Render() (string, error) {
	if c.ServerID <= 0 {
		return "", fmt.Errorf("serverID must be greater than 0, got %d", c.ServerID)
	}
	if c.Role != RolePrimary && c.Role != RoleReplica {
		return "", fmt.Errorf("invalid role %q", c.Role)
	}
	if err := ValidateUserParameters(c.UserParameters); err != nil {
		return "", err
	}
	ver, err := version.Parse(c.Version)
	if err != nil {
		return "", err
	}

	managed := c.managedSettings(ver)

	var b strings.Builder
	b.WriteString("# Generated by cnmsql instance manager. Do not edit.\n")
	b.WriteString("[mysqld]\n")

	writeSection(&b, "# --- operator-managed ---", managed)

	// Drop user parameters the target server no longer accepts: rendering a
	// removed variable aborts mysqld startup, which would strand a major upgrade
	// mid-roll. The operator surfaces the drops via RemovedUserParameters.
	userParams := filterRemovedParams(c.UserParameters, ver)
	if c.SemiSync.Enabled && c.SemiSync.WaitNoReplica {
		// The operator pins the variable ON in "required" mode; a user value
		// rendered after it would win. Admission refuses such a parameter, so
		// this only catches one set before the mode was (design 044).
		for key := range userParams {
			if IsSemiSyncWaitNoReplicaKey(key) {
				delete(userParams, key)
			}
		}
	}
	if len(userParams) > 0 {
		writeSection(&b, "# --- user-provided ---", mapToOrderedPairs(userParams))
	}

	return b.String(), nil
}

// filterRemovedParams returns a copy of params without the keys the server
// version no longer accepts.
func filterRemovedParams(params map[string]string, ver version.Version) map[string]string {
	out := make(map[string]string, len(params))
	for key, value := range params {
		if _, removed := removedAt(normalizeKey(key), ver); removed {
			continue
		}
		out[key] = value
	}
	return out
}

// managedSettings returns the ordered operator-managed key/value pairs for the
// given version. When SemiSyncNaming is set (engine-aware callers), the config
// struct's capability fields are used; otherwise the version-derived defaults
// are used for backward compatibility.
func (c *ServerConfig) managedSettings(ver version.Version) []pair {
	engineCapabilities := c.SemiSyncNaming != nil

	hasAdminInterface := ver.HasAdminInterface()
	hasExtraPort := false
	hasLogReplicaUpdates := ver.HasLogReplicaUpdates()
	hasSuperReadOnly := ver.HasSuperReadOnly()
	semiSyncNaming := ver.SemiSync()
	if engineCapabilities {
		hasAdminInterface = c.HasAdminInterface
		hasExtraPort = c.HasExtraPort
		hasLogReplicaUpdates = c.HasLogReplicaUpdates
		hasSuperReadOnly = c.HasSuperReadOnly
		semiSyncNaming = *c.SemiSyncNaming
	}
	binlogFormat := c.BinlogFormat
	if binlogFormat == "" {
		binlogFormat = "ROW"
	}

	pairs := []pair{
		{"server-id", strconv.Itoa(c.ServerID)},
		{"datadir", c.DataDir},
		{"socket", c.Socket},
	}
	if c.SlowLogFile != "" {
		pairs = append(pairs,
			pair{"slow_query_log_file", c.SlowLogFile},
			pair{"log_output", "FILE"},
		)
	}
	// GTID mode is engine-divergent: MySQL uses gtid_mode/enforce_gtid_consistency,
	// which MariaDB's server rejects as unknown variables. Engine-aware callers
	// supply the flavor's pairs; version-only callers keep the MySQL defaults.
	if engineCapabilities {
		for _, kv := range c.GTIDSettings {
			pairs = append(pairs, pair{kv[0], kv[1]})
		}
	} else {
		pairs = append(pairs,
			pair{"gtid_mode", "ON"},
			pair{"enforce_gtid_consistency", "ON"},
		)
	}
	pairs = append(pairs,
		pair{"log_bin", "binlog"},
		pair{"relay_log", "relay-bin"},
		pair{"binlog_format", binlogFormat},
	)

	if c.Port != 0 {
		pairs = append(pairs, pair{"port", strconv.Itoa(c.Port)})
	}
	if c.ReportHost != "" {
		pairs = append(pairs, pair{"report_host", c.ReportHost})
	}

	// Administrative interface (8.0.14+): a dedicated listener exempt from
	// max_connections, so the instance manager can always reach mysqld.
	if hasAdminInterface {
		addr := c.AdminAddress
		if addr == "" {
			addr = DefaultAdminAddress
		}
		port := c.AdminPort
		if port == 0 {
			port = DefaultAdminPort
		}
		pairs = append(pairs,
			pair{"admin_address", addr},
			pair{"admin_port", strconv.Itoa(port)},
		)
	}

	// MariaDB extra_port: a second listener with its own connection budget and
	// reserved privileged slot, sized for the instance manager's control pool.
	// It binds bind_address like the main port; there is no address variable.
	if hasExtraPort {
		port := c.AdminPort
		if port == 0 {
			port = DefaultAdminPort
		}
		pairs = append(pairs,
			pair{"extra_port", strconv.Itoa(port)},
			pair{"extra_max_connections", strconv.Itoa(pool.ControlPoolSize)},
		)
	}

	// log_replica_updates was renamed from log_slave_updates in 8.0.
	if hasLogReplicaUpdates {
		pairs = append(pairs, pair{"log_replica_updates", "ON"})
	} else {
		pairs = append(pairs, pair{"log_slave_updates", "ON"})
	}

	// Read-only handling: super_read_only exists since 5.7.8. Only replicas are
	// rendered read-only here. The run container additionally boots read-only via
	// a mysqld flag (see instance.Run) so a (re)starting instance cannot accept
	// writes before its role is reconciled; that flag is not applied to the
	// initdb/join temporary servers, which must be writable to bootstrap.
	if c.Role == RoleReplica {
		pairs = append(pairs, pair{"read_only", "ON"})
		if hasSuperReadOnly {
			pairs = append(pairs, pair{"super_read_only", "ON"})
		}
	}

	if c.TLS.isset() {
		// TLS material is configured so clients and replicas can connect over
		// TLS, but transport is not forced: whether to require encrypted
		// connections (require_secure_transport) is left to the user via
		// spec.mysql.parameters.
		pairs = append(pairs,
			pair{"ssl_ca", c.TLS.CA},
			pair{"ssl_cert", c.TLS.Cert},
			pair{"ssl_key", c.TLS.Key},
		)
	}

	if c.SemiSync.Enabled {
		naming := semiSyncNaming
		pairs = append(pairs,
			pair{"loose-" + naming.EnabledVarSource, "1"},
			pair{"loose-" + naming.EnabledVarReplica, "1"},
		)
		if c.SemiSync.WaitForReplicaCount > 0 && naming.WaitForCountVar != "" {
			pairs = append(pairs, pair{
				"loose-" + naming.WaitForCountVar,
				strconv.Itoa(c.SemiSync.WaitForReplicaCount),
			})
		}
		if c.SemiSync.TimeoutMillis > 0 {
			pairs = append(pairs, pair{
				"loose-" + naming.TimeoutVar,
				strconv.Itoa(c.SemiSync.TimeoutMillis),
			})
		}
		if naming.WaitPointVar != "" {
			pairs = append(pairs, pair{"loose-" + naming.WaitPointVar, "AFTER_SYNC"})
		}
		if c.SemiSync.WaitNoReplica && naming.WaitNoReplicaVar != "" {
			pairs = append(pairs, pair{"loose-" + naming.WaitNoReplicaVar, "ON"})
		}
	}

	if c.Archiving.Enabled {
		// sync_binlog=1 makes every committed transaction durable in the binary
		// log before the archiver can ship it; without it a crash could lose
		// acknowledged transactions that were never written to disk.
		pairs = append(pairs, pair{"sync_binlog", "1"})
		if c.Archiving.MaxBinlogSizeMB > 0 {
			pairs = append(pairs, pair{
				"max_binlog_size",
				strconv.Itoa(c.Archiving.MaxBinlogSizeMB * 1024 * 1024),
			})
		}
		if c.Archiving.BinlogExpireSeconds > 0 {
			key, value := binlogExpire(ver, c.Archiving.BinlogExpireSeconds)
			pairs = append(pairs, pair{key, value})
		}
	}

	if c.TopologyMode == TopologyGroupReplication {
		pairs = append(pairs, c.groupReplicationSettings(ver)...)
	}

	for _, library := range c.PluginLibraries {
		pairs = append(pairs, pair{keyPluginLoadAdd, library})
	}

	return pairs
}

// groupReplicationSettings renders the operator-owned group_replication_*
// namespace. The operator controls start and bootstrap: start_on_boot=OFF so a
// restarting member never rejoins unsupervised, and bootstrap_group is never
// rendered ON (a config-file ON would re-bootstrap on every boot, splitting the
// group). Bootstrap is a runtime SET GLOBAL, never a file default.
func (c *ServerConfig) groupReplicationSettings(ver version.Version) []pair {
	gr := c.GroupReplication
	pairs := []pair{
		{keyPluginLoadAdd, "group_replication.so"},
		{"group_replication_group_name", gr.GroupName},
		{"group_replication_local_address", gr.LocalAddress},
		{"group_replication_group_seeds", gr.GroupSeeds},
		{"group_replication_start_on_boot", "OFF"},
		{"group_replication_bootstrap_group", "OFF"},
		{"group_replication_single_primary_mode", "ON"},
		{"group_replication_enforce_update_everywhere_checks", "OFF"},
	}

	// The group always runs on the XCom stack: local_address and the seeds name
	// DefaultGroupReplicationPort, and members are admitted by
	// group_replication_ip_allowlist, neither of which the MySQL stack uses. The
	// stack is only rendered where the server's default is no longer XCOM, so
	// older servers keep a byte-identical config and are not rolled for it.
	if ver.GroupReplicationDefaultsToMySQLStack() {
		pairs = append(pairs, pair{"group_replication_communication_stack", "XCOM"})
	}

	if gr.Consistency != "" {
		pairs = append(pairs, pair{"group_replication_consistency", gr.Consistency})
	}
	if gr.ExitStateAction != "" {
		pairs = append(pairs, pair{"group_replication_exit_state_action", gr.ExitStateAction})
	}
	pairs = append(pairs, pair{"group_replication_autorejoin_tries", strconv.Itoa(gr.AutoRejoinTries)})

	// Distributed recovery and XCom run over TLS, reusing the cluster TLS
	// material so a joining member authenticates the donor.
	pairs = append(pairs,
		pair{"group_replication_ssl_mode", "REQUIRED"},
		pair{"group_replication_recovery_use_ssl", "ON"},
	)

	// Clone-plugin distributed recovery: when the server supports it (8.0.17+),
	// load the clone plugin so a joining member can recover a full snapshot from a
	// donor whenever binlog catch-up is impossible (the donor purged GTIDs the
	// joiner needs) or past group_replication_clone_threshold. The default
	// threshold keeps GR binlog-first with clone as the automatic fallback, which
	// is the safe GR-native behaviour, so the operator only loads the plugin and
	// does not override the threshold. The clone shared library is mysql_clone.so.
	if ver.HasGroupReplicationClone() {
		pairs = append(pairs, pair{keyPluginLoadAdd, "mysql_clone.so"})
	}
	if gr.RecoverySSL.isset() {
		pairs = append(pairs,
			pair{"group_replication_recovery_ssl_ca", gr.RecoverySSL.CA},
			pair{"group_replication_recovery_ssl_cert", gr.RecoverySSL.Cert},
			pair{"group_replication_recovery_ssl_key", gr.RecoverySSL.Key},
		)
	}
	if gr.IPAllowlist != "" {
		pairs = append(pairs, pair{"group_replication_ip_allowlist", gr.IPAllowlist})
	}

	// Before 8.0.21 Group Replication rejects a non-NONE binlog checksum; newer
	// servers tolerate the default CRC32, so only force NONE where required.
	if ver.GroupReplicationRequiresNoBinlogChecksum() {
		pairs = append(pairs, pair{"binlog_checksum", "NONE"})
	}

	return pairs
}

// binlogExpire returns the version-appropriate binlog expiry variable and
// value. binlog_expire_logs_seconds was added in 8.0; older servers use the
// coarser expire_logs_days, so the seconds value is rounded up to whole days.
func binlogExpire(ver version.Version, seconds int) (string, string) {
	if ver.AtLeast(8, 0, 0) {
		return "binlog_expire_logs_seconds", strconv.Itoa(seconds)
	}
	days := max((seconds+86399)/86400, 1)
	return keyExpireLogsDays, strconv.Itoa(days)
}

// BinlogExpire is the exported wrapper for the engine package.
func BinlogExpire(ver version.Version, seconds int) (string, string) {
	return binlogExpire(ver, seconds)
}

type pair struct {
	key   string
	value string
}

func mapToOrderedPairs(m map[string]string) []pair {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	pairs := make([]pair, 0, len(keys))
	for _, k := range keys {
		pairs = append(pairs, pair{k, m[k]})
	}
	return pairs
}

func writeSection(b *strings.Builder, header string, pairs []pair) {
	b.WriteString(header)
	b.WriteString("\n")
	for _, p := range pairs {
		if p.value == "" {
			b.WriteString(p.key)
			b.WriteString("\n")
			continue
		}
		b.WriteString(p.key)
		b.WriteString(" = ")
		b.WriteString(p.value)
		b.WriteString("\n")
	}
}
