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

// Package instance implements the InstanceController the control API serves: it
// builds the instance status and drives lifecycle actions by combining the
// connection pool and the replication manager.
package instance

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cnmsql/cnmsql/pkg/engine"

	mysqlconfig "github.com/cnmsql/cnmsql/pkg/management/mysql/config"
	"github.com/cnmsql/cnmsql/pkg/management/mysql/executablehash"
	"github.com/cnmsql/cnmsql/pkg/management/mysql/groupreplication"
	"github.com/cnmsql/cnmsql/pkg/management/mysql/pool"
	"github.com/cnmsql/cnmsql/pkg/management/mysql/replication"
	"github.com/cnmsql/cnmsql/pkg/management/mysql/user"
	"github.com/cnmsql/cnmsql/pkg/management/mysql/version"
	"github.com/cnmsql/cnmsql/pkg/management/mysql/webserver"
	"github.com/go-logr/logr"
	mysqldriver "github.com/go-sql-driver/mysql"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
)

// Supervisor abstracts the mysqld process lifecycle so the controller can
// trigger a restart or shutdown without depending on the supervisor
// implementation.
type Supervisor interface {
	Restart(ctx context.Context) error
	Shutdown(ctx context.Context) error
	// Pid returns the supervised process PID (0 when nothing is running), so the
	// in-place upgrade path can hand it to the re-exec'd manager image to adopt.
	Pid() int
}

// Controller is the concrete webserver.InstanceController backed by a local
// mysqld connection.
type Controller struct {
	name string
	conn pool.Connection
	repl *replication.Manager
	// mariadb selects the MariaDB-only status fields (gtid_slave_pos,
	// server_id) the operator's primary timeline is built from.
	mariadb bool
	gr      *groupreplication.Manager
	users   *user.Manager
	// metricsUser is the local account custom monitoring queries run as. Empty
	// disables POST /monitoring/account.
	metricsUser string
	version     version.Version
	versionStr  string
	expected    webserver.Role
	supervisor  Supervisor
	// groupReplication enables the Group Replication code paths (status GR block,
	// start/bootstrap). It stays false for async clusters so the async status path
	// is untouched and never queries the GR tables.
	groupReplication bool
	backup           *BackupConfig
	// dump enables POST /cluster/dump; dumpRunning allows one dump at a time, so
	// a retried backup Job cannot stack dumps on the instance.
	dump        *DumpConfig
	dumpRunning atomic.Bool
	// load enables POST /cluster/load; loadRunning allows one load at a time.
	load        *LoadConfig
	loadRunning atomic.Bool
	// archiving, when set, supplies the continuous archiver's current state so it
	// surfaces in the instance status.
	archiving func() *webserver.ArchivingStatus
	// replicationLag, when set, supplies the heartbeat loop's latest lag reading
	// for inclusion in the instance status. nil leaves status.ReplicationLag unset
	// (heartbeats disabled, or in tests).
	replicationLag func() *webserver.ReplicationLagStatus
	// readyLag is the replica readiness lag bound (spec.replication.maxReadyLag):
	// a replica whose heartbeat lag exceeds it fails readiness, so the kubelet
	// holds it out of the read Services until it has caught up. Zero (the
	// default) disables the gate.
	readyLag time.Duration
	// storage, when set, supplies the data volume's space usage for inclusion in
	// the instance status. nil leaves status.Storage unset (e.g. in tests, or when
	// no data directory is known).
	storage func() *webserver.StorageStatus
	// isolation, when set, fails the liveness probe once the instance has lost
	// contact with the Kubernetes API server for too long. nil disables the check.
	isolation *IsolationDetector
	// fence, when set, lets the instance be fenced: mysqld is stopped while the
	// manager stays alive. nil disables fencing (no supervisor, e.g. in tests).
	fence *FenceGate
	// reExec performs the byte-identical in-place manager re-exec (restart-inplace).
	// It defaults to ReExecForUpgrade and is overridable in tests so the real
	// syscall.Exec (which would replace the test process) is not triggered.
	reExec func(mysqldPID int) error
	// writeManager streams and validates a new instance-manager binary, replacing
	// the on-disk binary. It defaults to WriteInstanceManager and is overridable in
	// tests so no real binary is written.
	writeManager func(r io.Reader, expectedHash string) error
	// reExecOnDisk re-execs the freshly written on-disk binary (the streamed
	// upgrade). It defaults to ReExecOnDiskForUpgrade and is overridable in tests.
	reExecOnDisk func(mysqldPID int) error
	// shuttingDown reports the run loop has begun tearing the manager down
	// (SIGTERM/SIGINT, mysqld exit, a server failure). While set, in-place
	// manager swaps are refused and any pending re-exec is cancelled: a re-exec
	// firing into a shutdown replaces the process image, the SIGTERM is lost,
	// and the Pod hangs in Terminating until the kubelet SIGKILLs mysqld
	// uncleanly (issue #137).
	shuttingDown atomic.Bool
	// storageProtectionEngaged reports that the storage-protection watchdog is
	// currently holding the server read-only because the data volume reached
	// the threshold (design/042). Written only by the watchdog goroutine and
	// read by HTTP handler goroutines building the status.
	storageProtectionEngaged atomic.Bool
	// semiSyncReadOnlyEngaged reports that the semi-sync monitor holds the
	// primary read-only because it has run asynchronously too long, and
	// semiSyncSample is the monitor's latest live-flag sample (design 044).
	// Written only by the monitor goroutine.
	semiSyncReadOnlyEngaged atomic.Bool
	semiSyncSample          atomic.Pointer[semiSyncSample]
	// pendingReExec guards the timer scheduled by scheduleReExec. It is touched
	// by HTTP handler goroutines (scheduling), the run-loop goroutine
	// (BeginShutdown) and the timer goroutine (clearing after a failed exec),
	// so all access holds pendingReExecMu.
	pendingReExecMu sync.Mutex
	pendingReExec   *time.Timer
	// snapshot enables the /cluster/snapshot routes (design 045). hold is the
	// active volume-snapshot hold and expiredHolds the Backups whose hold timed
	// out before end; both are guarded by snapshotMu. openSnapshotConn opens
	// the hold's dedicated connection and is overridable in tests.
	snapshot         *SnapshotConfig
	snapshotMu       sync.Mutex
	hold             *snapshotHold
	expiredHolds     map[string]struct{}
	openSnapshotConn func(ctx context.Context) (*sql.Conn, func(), error)
	// coldMu guards the cold-snapshot record on the data directory and
	// coldAttempts, the failed reads of its anchor since this manager started.
	// It is never held while taking snapshotMu.
	coldMu       sync.Mutex
	coldAttempts int
	// coldResuming is set while ResumeAfterColdSnapshot runs.
	coldResuming atomic.Bool
}

// NewController builds a Controller for the named instance. versionStr is the
// MySQL server version (e.g. "8.0.36"); supervisor may be nil if restart is not
// available in the current context. eng selects the engine's replication
// dialect so role transitions and semi-sync speak the flavor's SQL (MariaDB
// uses CHANGE MASTER TO ... MASTER_USE_GTID and master/slave semi-sync naming).
func NewController(
	name string,
	conn pool.Connection,
	versionStr string,
	expected webserver.Role,
	supervisor Supervisor,
	eng engine.Engine,
) (*Controller, error) {
	v, err := version.Parse(versionStr)
	if err != nil {
		return nil, err
	}
	if expected == "" {
		expected = webserver.RoleUnknown
	}
	return &Controller{
		name:         name,
		conn:         conn,
		repl:         replication.NewManagerWithDialect(conn, v, eng.Repl()),
		mariadb:      eng.Flavor() == engine.FlavorMariaDB,
		gr:           groupreplication.NewManager(conn, v),
		users:        user.NewManagerWithDialect(conn, userDialectFor(eng)),
		version:      v,
		versionStr:   versionStr,
		expected:     expected,
		supervisor:   supervisor,
		reExec:       ReExecForUpgrade,
		writeManager: WriteInstanceManager,
		reExecOnDisk: ReExecOnDiskForUpgrade,
	}, nil
}

// userDialectFor selects the user-management SQL dialect for the engine's
// flavor. MariaDB drops REVOKE IF EXISTS (and cannot express partial_revokes
// carve-outs); every other flavor uses the MySQL dialect.
func userDialectFor(eng engine.Engine) user.Dialect {
	if eng.Flavor() == engine.FlavorMariaDB {
		return user.MariaDBDialect
	}
	return user.MySQLDialect
}

// SetArchivingProvider registers a callback that supplies the continuous
// archiver's current state for inclusion in the instance status.
func (c *Controller) SetArchivingProvider(provider func() *webserver.ArchivingStatus) {
	c.archiving = provider
}

// SetReplicationLagProvider registers a callback that supplies the heartbeat
// loop's latest lag reading for inclusion in the instance status.
func (c *Controller) SetReplicationLagProvider(provider func() *webserver.ReplicationLagStatus) {
	c.replicationLag = provider
}

// SetReadyLagGate enables the replica readiness lag gate: a replica whose
// heartbeat lag exceeds max fails readiness, so the kubelet keeps it out of the
// routing Services until it has caught up. A value of zero or below disables
// the gate, which is the default.
func (c *Controller) SetReadyLagGate(max time.Duration) {
	c.readyLag = max
}

// SetStorageProvider registers a callback that supplies the data volume's space
// usage for inclusion in the instance status. The run loop wires it to a statfs
// of the data directory; tests may leave it unset.
func (c *Controller) SetStorageProvider(provider func() *webserver.StorageStatus) {
	c.storage = provider
}

// StorageProtectionEngaged reports whether the storage-protection watchdog is
// currently holding the server read-only because the data volume reached the
// threshold (design/042).
func (c *Controller) StorageProtectionEngaged() bool {
	return c.storageProtectionEngaged.Load()
}

// setStorageProtectionEngaged publishes the watchdog's engagement to the
// instance status. Called only by the watchdog goroutine.
func (c *Controller) setStorageProtectionEngaged(engaged bool) {
	c.storageProtectionEngaged.Store(engaged)
}

// SemiSyncReadOnlyEngaged reports whether the semi-sync monitor's read-only
// fence currently holds the primary read-only (design 044).
func (c *Controller) SemiSyncReadOnlyEngaged() bool {
	return c.semiSyncReadOnlyEngaged.Load()
}

func (c *Controller) setSemiSyncReadOnlyEngaged(engaged bool) {
	c.semiSyncReadOnlyEngaged.Store(engaged)
}

func (c *Controller) setSemiSyncSample(sample *semiSyncSample) {
	c.semiSyncSample.Store(sample)
}

// SetIsolationDetector wires the API-server isolation detector into the liveness
// probe. When set, Healthz fails if the instance can no longer reach the API
// server, so the kubelet restarts a partitioned container as a last resort.
func (c *Controller) SetIsolationDetector(detector *IsolationDetector) {
	c.isolation = detector
}

// SetFenceGate wires the fence gate shared with the run loop's mysqld
// supervisor, enabling Fence/Unfence.
func (c *Controller) SetFenceGate(gate *FenceGate) {
	c.fence = gate
}

// Fence stops mysqld while keeping the manager (PID 1) alive, so an operator can
// inspect or maintain the instance's data with the database down. It is
// idempotent: calling it while already fenced re-asserts the stopped state. The
// run loop's supervisor sees the intentional stop and does not treat it as a
// crash; Unfence restarts mysqld.
func (c *Controller) Fence(ctx context.Context) error {
	if c.fence == nil || c.supervisor == nil {
		return errors.New("fencing is not available in this context")
	}
	c.fence.Fence()
	// Shutdown is idempotent: a no-op once mysqld is already stopped.
	return c.supervisor.Shutdown(ctx)
}

// Unfence clears the fence so the supervisor restarts mysqld. It is idempotent
// and a no-op when the instance is not fenced.
func (c *Controller) Unfence(_ context.Context) error {
	if c.fence == nil {
		return nil
	}
	c.fence.Unfence()
	return nil
}

// Healthz reports liveness. liveness deliberately does
// not depend on mysqld being up: the manager answering this probe is itself the
// liveness signal, and the database may legitimately be stopped (for example
// while the instance is fenced). The only failure mode that warrants a kubelet
// restart is a primary that has lost contact with the Kubernetes API server,
// because a partitioned primary is a split-brain risk. A replica (or a
// non-cluster-managed instance) always passes; there is no point restarting an
// isolated replica.
func (c *Controller) Healthz(_ context.Context) error {
	if c.expected != webserver.RolePrimary {
		return nil
	}
	return c.isolation.Check()
}

// Startupz reports startup completion: mysqld is up and answering. Unlike
// readiness it does not gate on replication health, so a freshly cloned replica
// is considered "started" as soon as its server accepts connections, before it
// has caught up. This mirrors CloudNativePG's pg_isready-based startup probe.
func (c *Controller) Startupz(ctx context.Context) error {
	return c.conn.PingContext(ctx)
}

// Readyz reports readiness: the server answers a ping and, if it is a replica,
// both replication threads are running and — when the lag gate is configured —
// the heartbeat lag is within spec.replication.maxReadyLag.
func (c *Controller) Readyz(ctx context.Context) error {
	if err := c.conn.PingContext(ctx); err != nil {
		return err
	}
	// Under Group Replication readiness is bound to the member's group state: a
	// member serves consistent traffic only when ONLINE. This is the GR-health ⇄
	// readiness bridge — the kubelet turns each ONLINE/not-ONLINE transition into a
	// Pod Ready condition change the operator already watches via Owns(&Pod{}), so
	// member join/recover/expel becomes event-driven without operator polling.
	if c.groupReplication {
		return c.groupReplicationReady(ctx)
	}
	state, err := c.repl.ReplicaState(ctx)
	if err != nil {
		return err
	}
	if c.expected == webserver.RoleReplica && !state.Configured {
		return errors.New("replication source is not configured")
	}
	if state.Configured && (!state.IORunning || !state.SQLRunning) {
		return fmt.Errorf("replication not healthy (io=%t sql=%t): %s",
			state.IORunning, state.SQLRunning, state.LastError)
	}
	return c.readyLagExceeded()
}

// readyLagExceeded fails readiness while this replica's heartbeat lag exceeds
// the configured bound (spec.replication.maxReadyLag). It is a no-op unless the
// gate is set and this instance is an expected replica: a primary is never
// lag-gated, and under Group Replication readiness is already bound to the
// member's ONLINE state.
//
// The reading is the heartbeat loop's latest one, so a replica that cannot
// produce one — nothing has stamped the table it reads yet, or the last read
// failed — is treated as over the bound rather than assumed caught up: the gate
// exists to keep a lagging replica out of the read Services, and an
// unmeasurable replica cannot prove it is not lagging. The failure names the
// current lag so the kubelet's readiness failure message shows how far behind
// the replica is.
func (c *Controller) readyLagExceeded() error {
	if c.readyLag <= 0 || c.expected != webserver.RoleReplica {
		return nil
	}
	lag, err := c.heartbeatLag()
	if err != nil {
		return fmt.Errorf("%w: the gate is set to %s but no heartbeat lag reading is available: %w",
			errReadyLagGate, c.readyLag, err)
	}
	if lag > c.readyLag {
		return fmt.Errorf("%w: replication lag %s exceeds maxReadyLag %s", errReadyLagGate, lag, c.readyLag)
	}
	return nil
}

// errReadyLagGate marks a readiness failure caused only by the replica
// readiness lag gate, so the status can report it as ReasonReplicationLag.
var errReadyLagGate = errors.New("replica readiness lag gate")

// heartbeatLag returns the heartbeat loop's latest lag reading. An error means
// the reading is unavailable, not that the instance is lagging: the caller
// decides what an unmeasurable replica reports.
func (c *Controller) heartbeatLag() (time.Duration, error) {
	if c.replicationLag == nil {
		return 0, errors.New("the replication-lag heartbeat is not running")
	}
	reading := c.replicationLag()
	switch {
	case reading == nil:
		return 0, errors.New("the replication-lag heartbeat returned no reading")
	case reading.LagMillis == nil && reading.LastError != "":
		return 0, fmt.Errorf("last heartbeat read failed: %s", reading.LastError)
	case reading.LagMillis == nil:
		return 0, errors.New("no heartbeat stamp has been applied yet")
	}
	return time.Duration(*reading.LagMillis) * time.Millisecond, nil
}

// groupReplicationReady reports readiness for a Group Replication member: the
// local member must appear in performance_schema.replication_group_members in the
// ONLINE state. A member that has not yet joined (no row for its server_uuid), is
// still RECOVERING, or is OFFLINE/ERROR/UNREACHABLE is not ready, so the kubelet
// keeps it out of the routing Services until the group accepts it.
func (c *Controller) groupReplicationReady(ctx context.Context) error {
	view, err := c.gr.ReadGroupView(ctx)
	if err != nil {
		return err
	}
	if !view.Configured {
		return errors.New("instance has not joined the group yet")
	}
	uuid, err := c.serverUUID(ctx)
	if err != nil {
		return err
	}
	for _, m := range view.Members {
		if m.MemberID != uuid {
			continue
		}
		if m.State == groupreplication.MemberStateOnline {
			return nil
		}
		return fmt.Errorf("group member is not ONLINE (state=%s)", m.State)
	}
	return errors.New("instance has not joined the group yet")
}

// Status assembles the full instance status from the server. When mysqld
// rejects the control connection's credentials (error 1045) no query can run,
// so the report degrades to the minimum the manager itself knows and carries
// the CredentialMismatch reason, letting the operator tell a credential
// problem apart from an unreachable endpoint.
func (c *Controller) Status(ctx context.Context) (*webserver.Status, error) {
	status, err := c.collectStatus(ctx)
	if err == nil {
		return status, nil
	}
	if pool.IsAccessDenied(err) {
		// Mysqld is up but the control account's password no longer matches it
		// (the credential Secret changed without a matching ALTER USER, or the
		// account changed without the Secret). The readiness probe already
		// shows the raw denial; log it here too, where the manager's own log
		// lives, so the cause is not invisible (issue #140).
		logf.FromContext(ctx).WithName("instance-controller").Error(err,
			"mysqld rejected the control connection credentials", "instance", c.name)
		return c.credentialMismatchStatus(), nil
	}
	return nil, err
}

// collectStatus reads the full status from the server; see Status.
func (c *Controller) collectStatus(ctx context.Context) (*webserver.Status, error) {
	roState, err := c.repl.ReadOnly(ctx)
	if err != nil {
		return nil, err
	}
	replicaState, err := c.repl.ReplicaState(ctx)
	if err != nil {
		return nil, err
	}

	readyErr := c.Readyz(ctx)
	ready := readyErr == nil

	// Prefer the live server version (@@GLOBAL.version) so the operator observes
	// the actual running series during a major upgrade, not the configured image
	// version. Fall back to the configured version when the query fails.
	reportedVersion := c.versionStr
	liveVersion, liveErr := c.repl.ServerVersion(ctx)
	if liveErr == nil && liveVersion != "" {
		reportedVersion = liveVersion
	}

	status := &webserver.Status{
		InstanceName:     c.name,
		Version:          reportedVersion,
		Role:             c.role(replicaState),
		ReadOnly:         roState.ReadOnly,
		SuperReadOnly:    roState.SuperReadOnly,
		IsReady:          ready,
		NotReadyReason:   notReadyReason(readyErr),
		UpgradeComplete:  ready && liveErr == nil && liveVersion != "",
		InPlaceUpgrading: IsInPlaceUpgrading(),
	}

	if hash, err := executablehash.Get(); err == nil {
		status.ExecutableHash = hash
	}

	// Best-effort, non-critical fields.
	if gtid, err := c.repl.GTIDExecuted(ctx); err == nil {
		status.GTIDExecuted = gtid
	}
	if purged, err := c.repl.GTIDPurged(ctx); err == nil {
		status.GTIDPurged = purged
	}
	if c.mariadb {
		if pos, err := c.repl.GTIDSlavePos(ctx); err == nil {
			status.GTIDSlavePos = pos
		}
		if id, err := c.repl.ServerUUID(ctx); err == nil {
			if n, err := strconv.ParseUint(id, 10, 32); err == nil {
				status.ServerID = uint32(n)
			}
		}
	}
	if semi, err := c.repl.SemiSyncStatus(ctx); err == nil {
		status.SemiSync = webserver.SemiSyncStatus{
			SourceEnabled:  semi.SourceEnabled,
			ReplicaEnabled: semi.ReplicaEnabled,
		}
	}
	if sample := c.semiSyncSample.Load(); sample != nil {
		active, clients := sample.Active, sample.Clients
		status.SemiSync.SourceActive = &active
		status.SemiSync.SourceClients = &clients
		if !sample.InactiveSince.IsZero() {
			inactive := int64(time.Since(sample.InactiveSince) / time.Second)
			status.SemiSync.InactiveSeconds = &inactive
		}
	}
	status.SemiSyncReadOnlyEngaged = c.SemiSyncReadOnlyEngaged()
	status.SnapshotHold = c.snapshotHoldStatus()
	if uptime, err := c.repl.Uptime(ctx); err == nil {
		status.UptimeSeconds = uptime
	}
	if c.archiving != nil {
		status.Archiving = c.archiving()
	}
	if c.storage != nil {
		status.Storage = c.storage()
	}
	status.ReadOnlyProtectionEngaged = c.StorageProtectionEngaged()
	if c.replicationLag != nil {
		status.ReplicationLag = c.replicationLag()
	}

	if replicaState.Configured {
		status.Replication = &webserver.ReplicationStatus{
			SourceHost:          replicaState.SourceHost,
			IORunning:           replicaState.IORunning,
			SQLRunning:          replicaState.SQLRunning,
			SecondsBehindSource: replicaState.SecondsBehindSource,
			LastError:           replicaState.LastError,
			LastIOErrno:         replicaState.LastIOErrno,
			RetrievedGTIDSet:    replicaState.RetrievedGTIDSet,
		}
	}

	// Under Group Replication, report this member's view of the group. It is the
	// signal the operator aggregates in observe() to set currentPrimary and the
	// status.groupReplication block. Left nil for async clusters and best-effort
	// (a transient read failure must not blank the rest of the status).
	if c.groupReplication {
		if gr := c.groupReplicationStatus(ctx); gr != nil {
			status.GroupReplication = gr
		}
	}

	return status, nil
}

// notReadyReason classifies a readiness failure for the status: the lag gate
// alone is ReasonReplicationLag; anything else stays unclassified.
func notReadyReason(readyErr error) string {
	if errors.Is(readyErr, errReadyLagGate) {
		return webserver.ReasonReplicationLag
	}
	return ""
}

// credentialMismatchStatus is the minimal status reported while mysqld rejects
// the control connection's credentials: nothing can be read from the server,
// so it says what the manager itself knows — its expected role, the configured
// version, its binary — and classifies the failure.
func (c *Controller) credentialMismatchStatus() *webserver.Status {
	status := &webserver.Status{
		InstanceName:     c.name,
		Version:          c.versionStr,
		Role:             c.expected,
		IsReady:          false,
		NotReadyReason:   webserver.ReasonCredentialMismatch,
		InPlaceUpgrading: IsInPlaceUpgrading(),
	}
	if hash, err := executablehash.Get(); err == nil {
		status.ExecutableHash = hash
	}
	return status
}

// EnableGroupReplication turns on the Group Replication status and control paths.
// The run loop calls it for GR-mode clusters; async clusters leave it off.
func (c *Controller) EnableGroupReplication() {
	c.groupReplication = true
}

// groupReplicationStatus reads this member's view of the group from
// performance_schema.replication_group_members and shapes it into the webserver
// status. It returns nil when the member is not yet configured in a group (no
// rows), so a GR member that has not joined reports a nil block exactly like an
// async instance.
func (c *Controller) groupReplicationStatus(ctx context.Context) *webserver.GroupReplicationMemberStatus {
	view, err := c.gr.ReadGroupView(ctx)
	if err != nil || !view.Configured {
		return nil
	}

	gr := &webserver.GroupReplicationMemberStatus{
		Members: make([]webserver.GroupReplicationMember, 0, len(view.Members)),
	}
	if serverUUID, err := c.serverUUID(ctx); err == nil {
		gr.MemberID = serverUUID
	}
	for _, m := range view.Members {
		gr.Members = append(gr.Members, webserver.GroupReplicationMember{
			MemberID: m.MemberID,
			Host:     m.Host,
			Port:     m.Port,
			State:    m.State,
			Role:     m.Role,
		})
		if m.MemberID == gr.MemberID {
			gr.State = m.State
			gr.Role = m.Role
		}
		if m.Role == groupreplication.MemberRolePrimary {
			gr.PrimaryMemberID = m.MemberID
		}
	}
	if name, err := c.groupName(ctx); err == nil {
		gr.GroupName = name
	}
	// Best-effort: the group communication protocol is the same on every ONLINE
	// member, so reading it here lets the operator detect a post-upgrade protocol
	// that still lags the members.
	if protocol, err := c.gr.CommunicationProtocol(ctx); err == nil {
		gr.CommunicationProtocol = protocol
	}
	return gr
}

// serverUUID reads this member's @@server_uuid, the key the group uses to
// identify it in replication_group_members.
func (c *Controller) serverUUID(ctx context.Context) (string, error) {
	var uuid string
	if err := c.conn.QueryRowContext(ctx, "SELECT @@global.server_uuid").Scan(&uuid); err != nil {
		return "", err
	}
	return uuid, nil
}

// groupName reads the active group_replication_group_name as this member sees it.
func (c *Controller) groupName(ctx context.Context) (string, error) {
	var name string
	if err := c.conn.QueryRowContext(ctx, "SELECT @@global.group_replication_group_name").Scan(&name); err != nil {
		return "", err
	}
	return name, nil
}

// GroupView reads the local member's view of the group. It backs the in-Pod GR
// role strategy's steady-state check.
func (c *Controller) GroupView(ctx context.Context) (groupreplication.GroupView, error) {
	return c.gr.ReadGroupView(ctx)
}

// PrepareGroupJoin readies a member to join the group via distributed recovery,
// before StartGroupReplication. It:
//
//   - Clears the GTIDs initdb authored locally (a fresh member only) so the group
//     does not see them as errant transactions, and forces a full clone so the
//     member is provisioned wholesale from a donor rather than by replaying the
//     donor's binlogs onto a server that already holds the cluster's accounts.
//   - Sets the distributed-recovery account on the group_replication_recovery
//     channel. The channel's TLS comes from the rendered
//     group_replication_recovery_ssl_* settings, so an X509 account needs no
//     password (empty password).
//
// A member that already holds group data (it cloned a donor and restarted, or is
// rejoining) is left to recover incrementally: its GTIDs are not self-authored,
// so neither the reset nor the forced clone runs.
func (c *Controller) PrepareGroupJoin(ctx context.Context, recoveryUser, password string) error {
	fresh, err := c.isFreshMember(ctx)
	if err != nil {
		return err
	}
	if fresh {
		if err := c.repl.ResetBinaryLogs(ctx); err != nil {
			return fmt.Errorf("clearing local GTIDs before group join: %w", err)
		}
		if err := c.gr.ForceClone(ctx); err != nil {
			return fmt.Errorf("forcing clone for group join: %w", err)
		}
	}
	return c.gr.ConfigureRecoveryChannel(ctx, recoveryUser, password)
}

// isFreshMember reports whether this member has never been part of the group and
// must therefore be provisioned wholesale (clear local initdb GTIDs + force a
// clone) rather than recovered incrementally.
//
// A member is fresh only when it holds GTIDs it authored itself (its own
// server_uuid, written by initdb) AND no group transactions. Group view-change
// events are logged under the group-name UUID, so any member that was ever part
// of the group — a rejoining replica or a restarted former primary — carries
// group-name GTIDs and must not be reset/cloned. This is essential for a former
// primary: it authored the group's data under its own server_uuid, so a
// self-authored check alone would misclassify it as fresh and wipe it into a
// clone loop. Members with group history are left to GR's distributed recovery,
// which decides incremental catch-up vs. clone vs. reject on its own.
func (c *Controller) isFreshMember(ctx context.Context) (bool, error) {
	uuid, err := c.serverUUID(ctx)
	if err != nil {
		return false, err
	}
	gtids, err := c.repl.GTIDExecuted(ctx)
	if err != nil {
		return false, err
	}
	if !strings.Contains(gtids, uuid) {
		// No self-authored GTIDs: empty (a brand-new server before any write) or
		// only a donor's GTIDs (already cloned). Either way, leave it to distributed
		// recovery rather than resetting and forcing another clone.
		return false, nil
	}
	groupName, err := c.groupName(ctx)
	if err != nil {
		return false, err
	}
	// Self-authored GTIDs but no group view-change history ⇒ a fresh, never-joined
	// member (initdb GTIDs only). With group history it is a returning member.
	return groupName == "" || !strings.Contains(gtids, groupName), nil
}

// StartGroupReplication joins an existing group via distributed recovery. It
// never bootstraps; the bootstrap member uses BootstrapGroup instead.
func (c *Controller) StartGroupReplication(ctx context.Context) error {
	return c.gr.Start(ctx)
}

// StopGroupReplication stops the member's Group Replication, making it leave
// the group while keeping mysqld alive (the GR fencing primitive). The member
// becomes super_read_only/OFFLINE but stays reachable for inspection. Unfence
// via StartGroupReplication rejoins via distributed recovery.
func (c *Controller) StopGroupReplication(ctx context.Context) error {
	return c.gr.Stop(ctx)
}

// BootstrapGroup runs the exactly-once group-creation sequence. The caller must
// gate it on being the designated bootstrap member with the group not yet
// bootstrapped (status.groupReplication.bootstrapped == false).
func (c *Controller) BootstrapGroup(ctx context.Context) error {
	return c.gr.Bootstrap(ctx)
}

// ForceGroupMembers executes group_replication_force_members with the given
// XCom addresses on this member, re-forming the group after a quorum loss.
func (c *Controller) ForceGroupMembers(ctx context.Context, addresses []string) error {
	return c.gr.ForceMembers(ctx, addresses)
}

// SetAsPrimary performs a planned primary change to the member with the given
// server_uuid via group_replication_set_as_primary on this member.
func (c *Controller) SetAsPrimary(ctx context.Context, memberUUID string) error {
	logf.FromContext(ctx).WithName("instance-controller").Info("Setting new primary",
		"instance", c.name, "targetUUID", memberUUID)
	return c.gr.SetAsPrimary(ctx, memberUUID)
}

// SetCommunicationProtocol raises the Group Replication communication protocol
// to target after every member has completed a major-version upgrade.
func (c *Controller) SetCommunicationProtocol(ctx context.Context, target string) error {
	if !c.groupReplication {
		return errors.New("group replication is not enabled")
	}
	targetVersion, err := version.Parse(target)
	if err != nil {
		return fmt.Errorf("invalid communication protocol version: %w", err)
	}
	logf.FromContext(ctx).WithName("instance-controller").Info("Setting group communication protocol",
		"instance", c.name, "targetVersion", target)
	return c.gr.SetCommunicationProtocol(ctx, targetVersion)
}

// Promote transitions a replica to primary.
func (c *Controller) Promote(ctx context.Context) error {
	log := logf.FromContext(ctx).WithName("instance-controller").WithValues("instance", c.name)
	log.Info("Promoting instance")
	if err := c.repl.Promote(ctx); err != nil {
		return err
	}
	c.expected = webserver.RolePrimary
	log.Info("Promoted instance")
	return nil
}

// SetSemiSyncWaitForReplicaCount adjusts, at runtime, how many replica
// acknowledgements the semi-sync source waits for. Used by the operator to
// self-heal semi-sync availability under "preferred" data durability.
func (c *Controller) SetSemiSyncWaitForReplicaCount(ctx context.Context, count int) error {
	return c.repl.SetSemiSyncWaitForReplicaCount(ctx, count)
}

// Demote makes a primary read-only.
func (c *Controller) Demote(ctx context.Context) error {
	logf.FromContext(ctx).WithName("instance-controller").Info("Demoting instance", "instance", c.name)
	return c.repl.Demote(ctx)
}

// EnsureReplicaStarted resumes replication when this instance is a configured
// replica whose threads did not auto-start with mysqld.
func (c *Controller) EnsureReplicaStarted(ctx context.Context) error {
	if c.captureColdAnchor(ctx) {
		return nil
	}
	logf.FromContext(ctx).WithName("instance-controller").Info("Ensuring replication is started", "instance", c.name)
	return c.repl.EnsureReplicaStarted(ctx)
}

// EnsureReplicaConfigured restores missing replication source metadata and
// resumes stopped replication threads for an expected replica.
//
// While a cold volume snapshot's anchor is still to be read, it reads it
// first and leaves replication held when that fails (see captureColdAnchor).
func (c *Controller) EnsureReplicaConfigured(ctx context.Context, opts replication.SourceOptions) error {
	if c.captureColdAnchor(ctx) {
		return nil
	}
	logf.FromContext(ctx).WithName("instance-controller").Info("Ensuring replication source is configured",
		"instance", c.name,
		"sourceHost", opts.Host,
		"sourcePort", opts.Port)
	if err := c.repl.EnsureReplicaConfigured(ctx, opts); err != nil {
		return err
	}
	c.expected = webserver.RoleReplica
	logf.FromContext(ctx).WithName("instance-controller").Info("Configured replication source",
		"instance", c.name,
		"sourceHost", opts.Host)
	return nil
}

// RepairReplication resets and reconfigures replication from scratch, clearing
// corrupt relay logs and metadata. It is the remediation for a replica whose
// relay logs or replication metadata are corrupt after a crash.
func (c *Controller) RepairReplication(ctx context.Context, opts replication.SourceOptions) error {
	logf.FromContext(ctx).WithName("instance-controller").Info("Repairing replication metadata",
		"instance", c.name,
		"sourceHost", opts.Host)
	if c.captureColdAnchor(ctx) {
		return nil
	}
	if err := c.repl.RepairReplication(ctx, opts); err != nil {
		return err
	}
	c.expected = webserver.RoleReplica
	return nil
}

// Restart restarts mysqld via the supervisor.
func (c *Controller) Restart(ctx context.Context) error {
	if c.supervisor == nil {
		return errors.New("restart is not available: no supervisor configured")
	}
	logf.FromContext(ctx).WithName("instance-controller").Info("Restarting mysqld", "instance", c.name)
	return c.supervisor.Restart(ctx)
}

// reExecDelay gives the HTTP response time to flush to the caller before the
// re-exec replaces the process image.
const reExecDelay = 250 * time.Millisecond

var (
	// errShuttingDown refuses an in-place manager swap once the manager has
	// begun shutting down: the swap's re-exec would swallow the shutdown.
	errShuttingDown = errors.New("instance manager is shutting down")
	// errUpgradeAlreadyPending refuses a second in-place manager swap while an
	// earlier one is still scheduled: two re-execs race each other.
	errUpgradeAlreadyPending = errors.New("an in-place manager upgrade is already pending")
)

// RestartInPlace re-execs the instance manager in place, handing the running
// mysqld PID to the new image so it adopts the server instead of restarting it
// (the zero-restart operator-upgrade path). The re-exec is scheduled shortly after
// this returns so the caller receives the HTTP acknowledgement before
// syscall.Exec replaces the process; the caller then confirms the swap by polling
// status. A failed re-exec leaves the current manager supervising mysqld unharmed.
// The request is refused once shutdown has started or while another in-place
// swap is still scheduled.
func (c *Controller) RestartInPlace(ctx context.Context) error {
	log := logf.FromContext(ctx).WithName("instance-controller")
	if err := c.reExecGate("in-place restart"); err != nil {
		return err
	}
	pid, err := c.adoptablePID("in-place restart")
	if err != nil {
		return err
	}
	c.scheduleReExec(log, pid, c.reExec)
	return nil
}

// UpgradeInstanceManager streams the new instance-manager binary, validates it
// against expectedHash, and writes it over the on-disk binary, then re-execs in
// place adopting the running mysqld. The write/validate is synchronous so a bad
// upload is rejected (the caller gets an error) before anything is swapped; the
// re-exec of the freshly written binary is scheduled after this returns so the
// HTTP acknowledgement flushes first. The request is refused once shutdown has
// started or while another in-place swap is still scheduled, so a retried or
// event-triggered duplicate POST never races the shutdown it would otherwise
// swallow (issue #137).
func (c *Controller) UpgradeInstanceManager(ctx context.Context, r io.Reader, expectedHash string) error {
	log := logf.FromContext(ctx).WithName("instance-controller")
	if err := c.reExecGate("in-place upgrade"); err != nil {
		return err
	}
	pid, err := c.adoptablePID("in-place upgrade")
	if err != nil {
		return err
	}
	if err := c.writeManager(r, expectedHash); err != nil {
		log.Error(err, "Rejected in-place instance-manager upgrade", "instance", c.name)
		return err
	}
	log.Info("Wrote new instance-manager binary", "instance", c.name)
	c.scheduleReExec(log, pid, c.reExecOnDisk)
	return nil
}

// reExecGate refuses an in-place manager swap once shutdown has started or while
// another swap is still scheduled.
func (c *Controller) reExecGate(action string) error {
	if c.shuttingDown.Load() {
		return fmt.Errorf("refusing %s: %w", action, errShuttingDown)
	}
	c.pendingReExecMu.Lock()
	defer c.pendingReExecMu.Unlock()
	if c.pendingReExec != nil {
		return fmt.Errorf("refusing %s: %w", action, errUpgradeAlreadyPending)
	}
	return nil
}

// BeginShutdown records that the manager is shutting down and cancels any
// pending in-place re-exec, so the shutdown (SIGTERM from a Pod deletion, mysqld
// exit) is never swallowed by a re-exec replacing the process image. It reports
// whether a pending re-exec was actually cancelled.
//
// The flag is set under pendingReExecMu, which the timer callback also holds
// while it decides to exec: a shutdown that starts after the timer fired but
// before the callback committed still cancels it. Only a signal landing inside
// the execve syscall itself can be lost.
func (c *Controller) BeginShutdown() bool {
	c.pendingReExecMu.Lock()
	c.shuttingDown.Store(true)
	timer := c.pendingReExec
	c.pendingReExec = nil
	c.pendingReExecMu.Unlock()
	if timer == nil {
		return false
	}
	if !timer.Stop() {
		// Already fired: the callback sees shuttingDown and returns without
		// exec'ing, unless it had already committed to the exec.
		return false
	}
	ClearInPlaceUpgrading()
	return true
}

// adoptablePID returns the running mysqld PID that the re-exec'd manager must
// adopt, or an error explaining why an in-place swap is unavailable.
func (c *Controller) adoptablePID(action string) (int, error) {
	if c.supervisor == nil {
		return 0, fmt.Errorf("%s is not available: no supervisor configured", action)
	}
	pid := c.supervisor.Pid()
	if pid <= 0 {
		return 0, fmt.Errorf("%s is not available: mysqld is not running", action)
	}
	return pid, nil
}

// scheduleReExec marks the upgrade in flight (so no concurrent shutdown path
// tears mysqld down mid-swap) and schedules reExec shortly after, giving the
// HTTP response time to flush before syscall.Exec replaces the process. A failed
// re-exec leaves the current manager supervising mysqld unharmed. Scheduling is
// refused once shutdown has started, and the stored timer is what BeginShutdown
// cancels.
func (c *Controller) scheduleReExec(log logr.Logger, pid int, reExec func(int) error) {
	c.pendingReExecMu.Lock()
	if c.shuttingDown.Load() {
		c.pendingReExecMu.Unlock()
		log.Info("Not scheduling in-place manager re-exec; shutdown has started",
			"instance", c.name, "mysqldPid", pid)
		return
	}
	SetInPlaceUpgrading()
	log.Info("Scheduling in-place manager re-exec", "instance", c.name, "mysqldPid", pid)
	c.pendingReExec = time.AfterFunc(reExecDelay, func() {
		c.pendingReExecMu.Lock()
		c.pendingReExec = nil
		if c.shuttingDown.Load() {
			// Shutdown began between the timer firing and this callback: the
			// exec would swallow it.
			c.pendingReExecMu.Unlock()
			ClearInPlaceUpgrading()
			log.Info("Cancelled in-place manager re-exec; shutdown has started", "instance", c.name)
			return
		}
		c.pendingReExecMu.Unlock()
		if err := reExec(pid); err != nil {
			// Only reached if execve fails; mysqld keeps running under this manager.
			log.Error(err, "In-place manager re-exec failed; continuing with the current manager")
		}
	})
	c.pendingReExecMu.Unlock()
}

// validVariableName matches a MySQL system-variable identifier. Variable names
// cannot be passed as a bound parameter to SET GLOBAL, so they are validated
// against this allowlist before being interpolated into the statement.
var validVariableName = regexp.MustCompile(`^[a-z0-9_]+$`)

// Reload re-applies dynamic configuration parameters to the running mysqld via
// SET GLOBAL, without restarting. Parameters that are operator-managed, are not
// valid identifiers, or are not settable at runtime (non-dynamic variables) are
// reported in the response's Skipped map rather than failing the whole request.
func (c *Controller) Reload(ctx context.Context, req webserver.ReloadRequest) (*webserver.ReloadResponse, error) {
	log := logf.FromContext(ctx).WithName("instance-controller")
	resp := &webserver.ReloadResponse{Skipped: map[string]string{}}

	// Apply in a deterministic order so logs and responses are stable.
	names := make([]string, 0, len(req.Parameters))
	for name := range req.Parameters {
		names = append(names, name)
	}
	sort.Strings(names)

	for _, name := range names {
		value := req.Parameters[name]
		variable := strings.ReplaceAll(strings.ToLower(strings.TrimSpace(name)), "-", "_")
		if mysqlconfig.IsDeniedKey(variable) {
			resp.Skipped[name] = "operator-managed parameter, cannot be set at runtime"
			continue
		}
		if !validVariableName.MatchString(variable) {
			resp.Skipped[name] = "not a valid system-variable name"
			continue
		}
		if _, err := c.conn.ExecContext(ctx, "SET GLOBAL "+variable+" = ?", value); err != nil {
			// A prepared-statement string parameter is refused for numeric and
			// keyword-typed variables (Error 1232). Retry with a typed literal
			// built from a strict pattern of the value: only numeric and bare
			// keyword values are retried, everything else stays a parameter, so
			// no arbitrary spec value is ever interpolated into the statement.
			if isArgumentTypeError(err) {
				if literal, ok := typedGlobalLiteral(value); ok {
					if _, retryErr := c.conn.ExecContext(ctx, "SET GLOBAL "+variable+" = "+literal); retryErr == nil {
						resp.Applied = append(resp.Applied, name)
						continue
					}
				}
			}
			// A non-dynamic variable (or a bad value) is reported per-parameter so
			// the operator can surface it; it does not fail the reload.
			resp.Skipped[name] = err.Error()
			continue
		}
		resp.Applied = append(resp.Applied, name)
	}

	log.Info("Reloaded dynamic parameters", "instance", c.name,
		"applied", len(resp.Applied), "skipped", len(resp.Skipped))
	return resp, nil
}

// Shutdown stops mysqld via the supervisor. It sets innodb_fast_shutdown=2 for
// the fastest possible shutdown (just flush logs, crash recovery on next start)
// with a short timeout. Used as the fallback when a live demotion of a former
// primary fails.
func (c *Controller) Shutdown(ctx context.Context) error {
	if c.supervisor == nil {
		return errors.New("shutdown is not available: no supervisor configured")
	}
	logf.FromContext(ctx).WithName("instance-controller").Info("Shutting down mysqld", "instance", c.name)
	fastCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	_ = setInnodbFastShutdown(fastCtx, c.conn, 2)
	return c.supervisor.Shutdown(ctx)
}

// setInnodbFastShutdown sets the innodb_fast_shutdown variable before mysqld
// termination. 0 = slow (full purge/merge), 1 = skip purge/merge (default),
// 2 = just flush logs (fastest, crash recovery on next start).
func setInnodbFastShutdown(ctx context.Context, conn interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
}, value int) error {
	_, err := conn.ExecContext(ctx, "SET GLOBAL innodb_fast_shutdown = ?", value)
	return err
}

// CreateUser creates a MySQL user and applies its grants.
func (c *Controller) CreateUser(ctx context.Context, req user.CreateUserRequest) error {
	logf.FromContext(ctx).WithName("instance-controller").Info("Creating user",
		"instance", c.name, "user", req.Name, "host", req.Host)
	return c.users.CreateUser(ctx, req)
}

// AlterUser mutates an existing MySQL user.
func (c *Controller) AlterUser(ctx context.Context, req user.AlterUserRequest) error {
	logf.FromContext(ctx).WithName("instance-controller").Info("Altering user",
		"instance", c.name, "user", req.Name, "host", req.Host)
	return c.users.AlterUser(ctx, req)
}

// DropUser removes a MySQL user.
func (c *Controller) DropUser(ctx context.Context, req user.DropUserRequest) error {
	logf.FromContext(ctx).WithName("instance-controller").Info("Dropping user",
		"instance", c.name, "user", req.Name, "host", req.Host)
	return c.users.DropUser(ctx, req)
}

// ListPoolerUsers reports the accounts a pooler can proxy and those it skips.
func (c *Controller) ListPoolerUsers(ctx context.Context) (*user.PoolerUsersResponse, error) {
	return c.users.ListPoolerUsers(ctx)
}

// ListUsers reports the managed MySQL users and their attributes.
func (c *Controller) ListUsers(ctx context.Context) (*user.ListUsersResponse, error) {
	return c.users.ListUsers(ctx)
}

// SetMetricsUser names the local account custom monitoring queries run as,
// which POST /monitoring/account manages.
func (c *Controller) SetMetricsUser(name string) {
	c.metricsUser = name
}

// EnsureMetricsAccount makes the metrics account exist and hold its base
// grants plus exactly the requested extra grants.
func (c *Controller) EnsureMetricsAccount(
	ctx context.Context,
	req user.MetricsAccountRequest,
) (*user.MetricsAccountResponse, error) {
	resp, err := c.users.EnsureMetricsAccount(ctx, c.metricsUser, req)
	if err != nil {
		return nil, err
	}
	if resp.Created || len(resp.Granted) > 0 || len(resp.Revoked) > 0 {
		logf.FromContext(ctx).WithName("instance-controller").Info("Reconciled the metrics account",
			"instance", c.name, "user", c.metricsUser, "created", resp.Created,
			"granted", resp.Granted, "revoked", resp.Revoked)
	}
	return resp, nil
}

// CreateDatabase creates a MySQL schema. The operator sends it on every
// Database reconcile, so an existing schema is a quiet no-op: CREATE DATABASE
// IF NOT EXISTS would not change it anyway.
func (c *Controller) CreateDatabase(ctx context.Context, req user.CreateDatabaseRequest) error {
	exists, err := c.users.DatabaseExists(ctx, req.Name)
	if err != nil {
		return err
	}
	if exists {
		return nil
	}
	logf.FromContext(ctx).WithName("instance-controller").Info("Creating database",
		"instance", c.name, "database", req.Name)
	return c.users.CreateDatabase(ctx, req)
}

// DropDatabase drops a MySQL schema. The operator sends it on every reconcile
// of a Database with ensure: absent, so a missing schema is a quiet no-op.
func (c *Controller) DropDatabase(ctx context.Context, req user.DropDatabaseRequest) error {
	if user.IsReservedDatabase(req.Name) {
		return c.users.DropDatabase(ctx, req) // refuses with a clear error
	}
	exists, err := c.users.DatabaseExists(ctx, req.Name)
	if err != nil {
		return err
	}
	if !exists {
		return nil
	}
	logf.FromContext(ctx).WithName("instance-controller").Info("Dropping database",
		"instance", c.name, "database", req.Name)
	return c.users.DropDatabase(ctx, req)
}

// ListDatabases reports the user-managed MySQL schemas.
func (c *Controller) ListDatabases(ctx context.Context) (*user.ListDatabasesResponse, error) {
	return c.users.ListDatabases(ctx)
}

// role derives the reported role from the replica state.
func (c *Controller) role(state *replication.ReplicaState) webserver.Role {
	if state != nil && state.Configured {
		return webserver.RoleReplica
	}
	if c.expected == webserver.RoleReplica {
		return webserver.RoleUnknown
	}
	return webserver.RolePrimary
}

// Ensure Controller satisfies the control API contract.
var _ webserver.InstanceController = (*Controller)(nil)
var _ webserver.PoolerUserLister = (*Controller)(nil)

// argumentTypeErrorNumber is MySQL's ER_INCORRECT_GLOBAL_LOCAL_VAR (Error
// 1232), raised when a prepared-statement parameter cannot be coerced to the
// variable's type.
const argumentTypeErrorNumber = 1232

// isArgumentTypeError reports whether err is MySQL's "Incorrect argument type
// to variable" refusal.
func isArgumentTypeError(err error) bool {
	var mysqlErr *mysqldriver.MySQLError
	if !errors.As(err, &mysqlErr) {
		return false
	}
	return mysqlErr.Number == argumentTypeErrorNumber
}

// numericGlobalLiteral matches integer and decimal values a SET GLOBAL can be
// retried with as a bare literal.
var numericGlobalLiteral = regexp.MustCompile(`^-?[0-9]+(\.[0-9]+)?$`)

// identifierGlobalLiteral matches a bare identifier: the shape of every
// keyword and enum value (ON, OFF, O_DSYNC, fsync, ...). Such a value cannot
// break out of the literal position — no quotes, whitespace or operators — so
// interpolating it is safe; the server rejects anything that is not a valid
// value for the variable.
var identifierGlobalLiteral = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

// typedGlobalLiteral renders a value that can safely be retried as a bare
// literal in "SET GLOBAL <variable> = <literal>": integers, decimals and
// identifier-shaped keyword/enum values. Anything else reports false — a
// string-typed variable accepts a bound parameter and never needs this path.
func typedGlobalLiteral(value string) (string, bool) {
	value = strings.TrimSpace(value)
	if numericGlobalLiteral.MatchString(value) || identifierGlobalLiteral.MatchString(value) {
		return value, true
	}
	return "", false
}
