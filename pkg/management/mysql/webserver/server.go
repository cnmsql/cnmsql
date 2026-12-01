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

// Package webserver exposes the instance control API the operator calls over
// mutually-authenticated TLS, plus a small unauthenticated health handler for
// Kubernetes probes.
package webserver

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"

	"github.com/cnmsql/cnmsql/pkg/management/mysql/replication"
	"github.com/cnmsql/cnmsql/pkg/management/mysql/user"
)

// InstanceController is the behaviour the HTTP layer drives. It is implemented
// by the real instance manager (backed by the pool and the replication
// package) and faked in tests, keeping the HTTP handlers free of MySQL
// specifics.
type InstanceController interface {
	// Healthz reports liveness: the manager is up and the instance is not a
	// partitioned primary. It does not depend on mysqld being up.
	Healthz(ctx context.Context) error
	// Startupz reports startup completion: mysqld is up and answering.
	Startupz(ctx context.Context) error
	// Readyz reports readiness: the instance can serve its role.
	Readyz(ctx context.Context) error
	// Status returns the full instance status.
	Status(ctx context.Context) (*Status, error)
	// Promote transitions a replica to primary.
	Promote(ctx context.Context) error
	// Demote transitions a primary to replica (read-only).
	Demote(ctx context.Context) error
	// EnsureReplicaConfigured points the instance at a source and starts
	// replication.
	EnsureReplicaConfigured(ctx context.Context, opts replication.SourceOptions) error
	// SetSemiSyncWaitForReplicaCount adjusts the semi-sync source's required
	// acknowledgement count at runtime (semi-sync self-healing).
	SetSemiSyncWaitForReplicaCount(ctx context.Context, count int) error
	// Restart restarts the managed mysqld process.
	Restart(ctx context.Context) error
	// RestartInPlace re-execs the instance manager in place, adopting the running
	// mysqld so the manager binary is swapped without restarting the server (the
	// zero-restart operator-upgrade path).
	RestartInPlace(ctx context.Context) error
	// UpgradeInstanceManager streams a new instance-manager binary from r, verifies
	// it against expectedHash, writes it over the on-disk binary, then re-execs in
	// place adopting the running mysqld. It is the streamed variant of
	// RestartInPlace used by the operator to roll out a new manager version with no
	// mysqld restart.
	UpgradeInstanceManager(ctx context.Context, r io.Reader, expectedHash string) error
	// Reload re-applies dynamic configuration parameters to the running mysqld
	// via SET GLOBAL, without restarting the process.
	Reload(ctx context.Context, req ReloadRequest) (*ReloadResponse, error)
	// CreateUser creates a MySQL user and applies its grants.
	CreateUser(ctx context.Context, req user.CreateUserRequest) error
	// AlterUser mutates an existing MySQL user.
	AlterUser(ctx context.Context, req user.AlterUserRequest) error
	// DropUser removes a MySQL user.
	DropUser(ctx context.Context, req user.DropUserRequest) error
	// ListUsers reports the managed MySQL users and their attributes.
	ListUsers(ctx context.Context) (*user.ListUsersResponse, error)
	// CreateDatabase creates a MySQL schema.
	CreateDatabase(ctx context.Context, req user.CreateDatabaseRequest) error
	// DropDatabase drops a MySQL schema.
	DropDatabase(ctx context.Context, req user.DropDatabaseRequest) error
	// ListDatabases reports the user-managed MySQL schemas.
	ListDatabases(ctx context.Context) (*user.ListDatabasesResponse, error)
	// EnsureMetricsAccount makes the local metrics account exist and hold its
	// base grants plus exactly the requested extra grants.
	EnsureMetricsAccount(ctx context.Context, req user.MetricsAccountRequest) (*user.MetricsAccountResponse, error)
	// SetAsPrimary performs a planned Group Replication primary change to the
	// member with the given server_uuid via group_replication_set_as_primary.
	SetAsPrimary(ctx context.Context, memberUUID string) error
	// SetCommunicationProtocol raises the Group Replication communication
	// protocol after every member has completed a major-version upgrade.
	SetCommunicationProtocol(ctx context.Context, target string) error
}

// BackupResult carries values a backup stream can only report once the archive
// has been fully produced. It travels to the caller as response trailers (see
// backupHandler), since the response status/headers are already committed by the
// time the archive body starts.
type BackupResult struct {
	// AnchorGTID is the GTID position of the base backup's consistent point,
	// resolved on the source. Empty when not applicable (MySQL) or a genuinely
	// empty anchor (backup at genesis).
	AnchorGTID string
	// AnchorServerUUID is the archive-partition identity of the incarnation the
	// backup was streamed from. It lets a GTID-less recovery pick the anchor binlog
	// when several incarnations number their binlogs from 000001. Empty for MySQL.
	AnchorServerUUID string
}

// BackupStreamer streams a consistent physical backup (xbstream archive) to the
// writer, used by a joining replica to clone this instance. It is optional: the
// GET /cluster/backup route is only served when the controller implements it.
type BackupStreamer interface {
	BackupStream(ctx context.Context, w io.Writer) (BackupResult, error)
}

// PoolerUserLister lists the accounts a pooler can proxy. It is optional: the
// GET /pooler/users route is only served when the controller implements it.
// The response carries password hashes and must never be logged.
type PoolerUserLister interface {
	ListPoolerUsers(ctx context.Context) (*user.PoolerUsersResponse, error)
}

// Response trailer names carrying a backup's post-stream result. Trailers (not
// headers) because these are known only after the archive body is sent. They are
// exported so the backup worker reads them off the stream response.
const (
	BackupAnchorGTIDTrailer   = "X-Cnmsql-Anchor-Gtid"
	BackupAnchorServerTrailer = "X-Cnmsql-Anchor-Server"
	BackupAnchorErrorTrailer  = "X-Cnmsql-Anchor-Error"
)

// Handler builds the http.Handler serving the instance control API. Exposing
// the handler (rather than only a server) lets it be tested with httptest and
// wrapped by the caller for TLS.
func Handler(controller InstanceController) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", healthHandler(controller.Healthz))
	mux.HandleFunc("GET /livez", healthHandler(controller.Healthz))
	mux.HandleFunc("GET /startupz", healthHandler(controller.Startupz))
	mux.HandleFunc("GET /readyz", healthHandler(controller.Readyz))
	mux.HandleFunc("GET /status", statusHandler(controller))
	mux.HandleFunc("POST /promote", actionHandler(controller.Promote))
	mux.HandleFunc("POST /demote", actionHandler(controller.Demote))
	mux.HandleFunc("POST /replica/source", configureReplicaHandler(controller))
	mux.HandleFunc("POST /semisync/wait", semiSyncWaitHandler(controller))
	mux.HandleFunc("POST /restart", actionHandler(controller.Restart))
	mux.HandleFunc("POST /instance/manager/restart-inplace", actionHandler(controller.RestartInPlace))
	mux.HandleFunc("POST /instance/manager/upgrade", upgradeManagerHandler(controller))
	mux.HandleFunc("POST /reload", reloadHandler(controller))
	mux.HandleFunc("POST /user/create", bodyActionHandler(controller.CreateUser))
	mux.HandleFunc("POST /user/alter", bodyActionHandler(controller.AlterUser))
	mux.HandleFunc("POST /user/drop", bodyActionHandler(controller.DropUser))
	mux.HandleFunc("GET /user/list", resultHandler(controller.ListUsers))
	mux.HandleFunc("POST /database/create", bodyActionHandler(controller.CreateDatabase))
	mux.HandleFunc("POST /database/drop", bodyActionHandler(controller.DropDatabase))
	mux.HandleFunc("GET /database/list", resultHandler(controller.ListDatabases))
	mux.HandleFunc("POST /monitoring/account", bodyResultHandler(controller.EnsureMetricsAccount))
	mux.HandleFunc("POST /group/set-as-primary", groupSetAsPrimaryHandler(controller))
	mux.HandleFunc("POST /group/set-communication-protocol", groupSetCommunicationProtocolHandler(controller))
	if streamer, ok := controller.(BackupStreamer); ok {
		mux.HandleFunc("GET /cluster/backup", backupHandler(streamer))
	}
	if lister, ok := controller.(PoolerUserLister); ok {
		mux.HandleFunc("GET /pooler/users", resultHandler(lister.ListPoolerUsers))
	}
	if streamer, ok := controller.(DumpStreamer); ok {
		mux.HandleFunc("POST /cluster/dump", dumpHandler(streamer))
	}
	if streamer, ok := controller.(LoadStreamer); ok {
		mux.HandleFunc("POST /cluster/load", loadHandler(streamer))
	}
	if quiescer, ok := controller.(SnapshotQuiescer); ok {
		mux.HandleFunc("GET /cluster/snapshot", snapshotStateHandler(quiescer))
		mux.HandleFunc("POST /cluster/snapshot/begin", snapshotBeginHandler(quiescer))
		mux.HandleFunc("POST /cluster/snapshot/end", snapshotEndHandler(quiescer))
	}
	return mux
}

// HealthHandler builds the unauthenticated health API used by Kubernetes
// probes. It deliberately exposes only liveness/readiness endpoints; lifecycle
// actions and status remain on the mTLS control API.
func HealthHandler(controller InstanceController) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /livez", healthHandler(controller.Healthz))
	mux.HandleFunc("GET /startupz", healthHandler(controller.Startupz))
	mux.HandleFunc("GET /readyz", healthHandler(controller.Readyz))
	return mux
}

// ManagerHashHeader carries the SHA-256 the streamed instance-manager binary
// must hash to, so the receiving manager can reject a corrupted or mismatched
// upload before replacing its own binary.
const ManagerHashHeader = "X-CNMSQL-Manager-Hash"

// ErrInvalidInstanceManagerBinary is returned when a streamed instance-manager
// binary does not hash to the expected value. It maps to a 400 so the operator
// can tell a bad upload apart from a server-side failure.
var ErrInvalidInstanceManagerBinary = errors.New("invalid instance manager binary")

// upgradeManagerHandler streams the request body (a new instance-manager binary)
// to the controller, which validates it against the X-CNMSQL-Manager-Hash header
// then re-execs in place. A hash mismatch is a 400; anything else is a 500.
func upgradeManagerHandler(controller InstanceController) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		expectedHash := r.Header.Get(ManagerHashHeader)
		if err := controller.UpgradeInstanceManager(r.Context(), r.Body, expectedHash); err != nil {
			if errors.Is(err, ErrInvalidInstanceManagerBinary) {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			writeError(w, err)
			return
		}
		w.WriteHeader(http.StatusOK)
	}
}

// ConfigureReplicaRequest is the JSON body accepted by POST /replica/source.
type ConfigureReplicaRequest struct {
	Source replication.SourceOptions `json:"source"`
}

// SemiSyncWaitRequest is the JSON body accepted by POST /semisync/wait. Count is
// the number of replica acknowledgements the semi-sync source should wait for.
type SemiSyncWaitRequest struct {
	Count int `json:"count"`
}

// GroupSetAsPrimaryRequest is the JSON body accepted by POST /group/set-as-primary.
type GroupSetAsPrimaryRequest struct {
	MemberUUID string `json:"memberUUID"`
}

// GroupSetCommunicationProtocolRequest is the JSON body accepted by POST
// /group/set-communication-protocol.
type GroupSetCommunicationProtocolRequest struct {
	Version string `json:"version"`
}

// ReloadRequest is the JSON body accepted by POST /reload. Parameters are the
// user-supplied my.cnf [mysqld] settings the operator wants applied at runtime.
type ReloadRequest struct {
	Parameters map[string]string `json:"parameters"`
}

// ReloadResponse reports the outcome of a reload. Applied lists the parameters
// successfully set via SET GLOBAL; Skipped maps each parameter that could not be
// applied at runtime (e.g. a non-dynamic variable) to the reason.
type ReloadResponse struct {
	Applied []string          `json:"applied,omitempty"`
	Skipped map[string]string `json:"skipped,omitempty"`
}

func reloadHandler(controller InstanceController) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var req ReloadRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		resp, err := controller.Reload(r.Context(), req)
		if err != nil {
			writeError(w, err)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		if err := json.NewEncoder(w).Encode(resp); err != nil {
			writeError(w, err)
		}
	}
}

func semiSyncWaitHandler(controller InstanceController) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var req SemiSyncWaitRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if err := controller.SetSemiSyncWaitForReplicaCount(r.Context(), req.Count); err != nil {
			writeError(w, err)
			return
		}
		w.WriteHeader(http.StatusOK)
	}
}

func groupSetAsPrimaryHandler(controller InstanceController) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var req GroupSetAsPrimaryRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if req.MemberUUID == "" {
			http.Error(w, "memberUUID is required", http.StatusBadRequest)
			return
		}
		if err := controller.SetAsPrimary(r.Context(), req.MemberUUID); err != nil {
			writeError(w, err)
			return
		}
		w.WriteHeader(http.StatusOK)
	}
}

func groupSetCommunicationProtocolHandler(controller InstanceController) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var req GroupSetCommunicationProtocolRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if req.Version == "" {
			http.Error(w, "version is required", http.StatusBadRequest)
			return
		}
		if err := controller.SetCommunicationProtocol(r.Context(), req.Version); err != nil {
			writeError(w, err)
			return
		}
		w.WriteHeader(http.StatusOK)
	}
}

func configureReplicaHandler(controller InstanceController) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var req ConfigureReplicaRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if err := controller.EnsureReplicaConfigured(r.Context(), req.Source); err != nil {
			writeError(w, err)
			return
		}
		w.WriteHeader(http.StatusOK)
	}
}

// backupHandler streams an xbstream physical backup. Because the body is sent
// incrementally, an error mid-stream cannot change the already-sent 200 status;
// the truncated archive will simply fail to extract on the replica. Post-stream
// results (the resolved anchor GTID, or the error that prevented resolving it) are
// returned as response trailers, which is why the Trailer header is declared before
// the body starts.
func backupHandler(streamer BackupStreamer) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/x-xbstream")
		w.Header().Set("Trailer",
			BackupAnchorGTIDTrailer+", "+BackupAnchorServerTrailer+", "+BackupAnchorErrorTrailer)
		result, err := streamer.BackupStream(r.Context(), w)
		if err != nil {
			// The body may already be (partly) sent, so the status can't change; the
			// worker learns of the failure from the error trailer and fails the backup.
			// If nothing was written yet, writeError still surfaces a 500.
			w.Header().Set(BackupAnchorErrorTrailer, err.Error())
			writeError(w, err)
			return
		}
		if result.AnchorGTID != "" {
			w.Header().Set(BackupAnchorGTIDTrailer, result.AnchorGTID)
		}
		if result.AnchorServerUUID != "" {
			w.Header().Set(BackupAnchorServerTrailer, result.AnchorServerUUID)
		}
	}
}

// healthHandler maps a probe func to 200 OK / 503 Service Unavailable.
func healthHandler(probe func(context.Context) error) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if err := probe(r.Context()); err != nil {
			http.Error(w, err.Error(), http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	}
}

// statusHandler serves the instance status as JSON.
func statusHandler(controller InstanceController) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		status, err := controller.Status(r.Context())
		if err != nil {
			writeError(w, err)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		if err := json.NewEncoder(w).Encode(status); err != nil {
			writeError(w, err)
		}
	}
}

// actionHandler maps a lifecycle command to 200 OK / 500 on error.
func actionHandler(action func(context.Context) error) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if err := action(r.Context()); err != nil {
			writeError(w, err)
			return
		}
		w.WriteHeader(http.StatusOK)
	}
}

// writeError reports a server-side failure as a 500 with a JSON body. Every
// handler failure here is an internal error; client errors are handled by the
// router (404/405).
func writeError(w http.ResponseWriter, err error) {
	if err == nil {
		err = errors.New("unknown error")
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusInternalServerError)
	_ = json.NewEncoder(w).Encode(map[string]string{"error": err.Error()})
}
