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

package controller

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	mysqlv1alpha1 "github.com/cnmsql/cnmsql/api/v1alpha1"
	"github.com/cnmsql/cnmsql/pkg/management/mysql/user"
	"github.com/cnmsql/cnmsql/pkg/management/mysql/webserver"
)

// HTTPControlClient drives the mTLS control API exposed by the instance manager.
type HTTPControlClient struct {
	Client     client.Client
	HTTPClient *http.Client

	// dialContext, when set, replaces the transport's dialer. Tests use it to
	// reach a local server under the instance's Service name.
	dialContext func(ctx context.Context, network, addr string) (net.Conn, error)

	// transports holds one Transport per instance endpoint, so calls share a
	// connection pool. A Transport built per call is never closed, and the
	// instance server sets no idle timeout, so each call left a connection
	// open for good: thousands of them OOMKilled the operator.
	transportsMu sync.Mutex
	transports   map[string]cachedTransport

	// poolerTransport is the plain-HTTP Transport shared by PoolerApplied
	// calls; guarded by transportsMu.
	poolerTransport *http.Transport
}

// cachedTransport is a Transport and the Secret versions it was built from.
type cachedTransport struct {
	versions  string
	transport *http.Transport
}

// controlIdleConnTimeout closes a pooled connection to an instance that has
// been idle this long. The instance server never does.
const controlIdleConnTimeout = 90 * time.Second

// HTTPStatusClient reads instance status through the mTLS control API exposed
// by the instance manager.
type HTTPStatusClient = HTTPControlClient

// Status fetches /status from the per-instance Service.
func (c *HTTPControlClient) Status(ctx context.Context, cluster *mysqlv1alpha1.Cluster, instanceName string) (*webserver.Status, error) {
	resp, err := c.do(ctx, cluster, instanceName, http.MethodGet, "/status", nil)
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = resp.Body.Close()
	}()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("instance status returned %s", resp.Status)
	}
	var status webserver.Status
	if err := json.NewDecoder(resp.Body).Decode(&status); err != nil {
		return nil, err
	}
	return &status, nil
}

// CreateUser creates a MySQL user on the named instance.
func (c *HTTPControlClient) CreateUser(ctx context.Context, cluster *mysqlv1alpha1.Cluster, instanceName string, req user.CreateUserRequest) error {
	return c.action(ctx, cluster, instanceName, "/user/create", req)
}

// AlterUser mutates a MySQL user on the named instance.
func (c *HTTPControlClient) AlterUser(ctx context.Context, cluster *mysqlv1alpha1.Cluster, instanceName string, req user.AlterUserRequest) error {
	return c.action(ctx, cluster, instanceName, "/user/alter", req)
}

// DropUser removes a MySQL user on the named instance.
func (c *HTTPControlClient) DropUser(ctx context.Context, cluster *mysqlv1alpha1.Cluster, instanceName string, req user.DropUserRequest) error {
	return c.action(ctx, cluster, instanceName, "/user/drop", req)
}

// ListUsers reads the managed MySQL users from the named instance.
func (c *HTTPControlClient) ListUsers(ctx context.Context, cluster *mysqlv1alpha1.Cluster, instanceName string) (*user.ListUsersResponse, error) {
	var result user.ListUsersResponse
	if err := c.fetch(ctx, cluster, instanceName, "/user/list", &result); err != nil {
		return nil, err
	}
	return &result, nil
}

// ListPoolerUsers reads GET /pooler/users from the named instance with the
// operator's identity. The response carries password hashes: callers keep only
// the skipped list and must never log, store or cache the users.
func (c *HTTPControlClient) ListPoolerUsers(ctx context.Context, cluster *mysqlv1alpha1.Cluster, instanceName string) (*user.PoolerUsersResponse, error) {
	var result user.PoolerUsersResponse
	if err := c.fetch(ctx, cluster, instanceName, "/pooler/users", &result); err != nil {
		return nil, err
	}
	return &result, nil
}

// poolerAppliedTimeout bounds a pooler pod's /applied call: a slow pod only
// delays RoutingApplied, so it is reported pending rather than waited on.
const poolerAppliedTimeout = 2 * time.Second

// poolerAppliedMaxBytes caps the /applied body; it is a hex SHA-256.
const poolerAppliedMaxBytes = 256

// PoolerApplied returns the routing hash a pooler pod last applied, from the
// unauthenticated GET http://<podIP>:8081/applied of its health server. The
// endpoint carries only that hash.
func (c *HTTPControlClient) PoolerApplied(ctx context.Context, podIP string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, poolerAppliedTimeout)
	defer cancel()
	url := "http://" + net.JoinHostPort(podIP, strconv.Itoa(poolerHealthPort)) + "/applied"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return "", err
	}
	httpClient := &http.Client{Transport: c.plainTransport(), Timeout: poolerAppliedTimeout}
	resp, err := httpClient.Do(req)
	if err != nil {
		return "", err
	}
	defer func() {
		_ = resp.Body.Close()
	}()
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("pooler /applied returned %s", resp.Status)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, poolerAppliedMaxBytes))
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(string(body)), nil
}

// plainTransport returns the shared Transport for pooler health calls, so
// repeated calls reuse connections instead of leaking one per call.
func (c *HTTPControlClient) plainTransport() *http.Transport {
	c.transportsMu.Lock()
	defer c.transportsMu.Unlock()
	if c.poolerTransport == nil {
		c.poolerTransport = &http.Transport{
			DialContext:     c.dialContext,
			IdleConnTimeout: controlIdleConnTimeout,
		}
	}
	return c.poolerTransport
}

// CreateDatabase creates a MySQL schema on the named instance.
func (c *HTTPControlClient) CreateDatabase(ctx context.Context, cluster *mysqlv1alpha1.Cluster, instanceName string, req user.CreateDatabaseRequest) error {
	return c.action(ctx, cluster, instanceName, "/database/create", req)
}

// DropDatabase drops a MySQL schema on the named instance.
func (c *HTTPControlClient) DropDatabase(ctx context.Context, cluster *mysqlv1alpha1.Cluster, instanceName string, req user.DropDatabaseRequest) error {
	return c.action(ctx, cluster, instanceName, "/database/drop", req)
}

// Reload re-applies dynamic configuration parameters to the named instance via
// its control API and returns the per-parameter outcome.
func (c *HTTPControlClient) Reload(ctx context.Context, cluster *mysqlv1alpha1.Cluster, instanceName string, req webserver.ReloadRequest) (*webserver.ReloadResponse, error) {
	resp, err := c.do(ctx, cluster, instanceName, http.MethodPost, "/reload", req)
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = resp.Body.Close()
	}()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("instance /reload returned %s", resp.Status)
	}
	var result webserver.ReloadResponse
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return nil, err
	}
	return &result, nil
}

// EnsureMetricsAccount reconciles the metrics account's grants on the named
// instance and reports what changed.
func (c *HTTPControlClient) EnsureMetricsAccount(ctx context.Context, cluster *mysqlv1alpha1.Cluster, instanceName string, req user.MetricsAccountRequest) (*user.MetricsAccountResponse, error) {
	resp, err := c.do(ctx, cluster, instanceName, http.MethodPost, "/monitoring/account", req)
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = resp.Body.Close()
	}()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		return nil, fmt.Errorf("instance /monitoring/account returned %s: %s", resp.Status, strings.TrimSpace(string(body)))
	}
	var result user.MetricsAccountResponse
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return nil, err
	}
	return &result, nil
}

// SetSemiSyncWaitForReplicaCount adjusts the semi-sync acknowledgement count on
// the named instance (used to self-heal semi-sync under "preferred" durability).
func (c *HTTPControlClient) SetSemiSyncWaitForReplicaCount(ctx context.Context, cluster *mysqlv1alpha1.Cluster, instanceName string, count int) error {
	return c.action(ctx, cluster, instanceName, "/semisync/wait", webserver.SemiSyncWaitRequest{Count: count})
}

// SetAsPrimary performs a planned Group Replication primary change on the named
// instance, designating the member with the given server_uuid.
func (c *HTTPControlClient) SetAsPrimary(ctx context.Context, cluster *mysqlv1alpha1.Cluster, instanceName, memberUUID string) error {
	return c.action(ctx, cluster, instanceName, "/group/set-as-primary", webserver.GroupSetAsPrimaryRequest{MemberUUID: memberUUID})
}

// SetGroupCommunicationProtocol raises the Group Replication communication
// protocol through the named instance's control API.
func (c *HTTPControlClient) SetGroupCommunicationProtocol(ctx context.Context, cluster *mysqlv1alpha1.Cluster, instanceName, targetVersion string) error {
	return c.action(ctx, cluster, instanceName, "/group/set-communication-protocol", webserver.GroupSetCommunicationProtocolRequest{Version: targetVersion})
}

// ListDatabases reads the user-managed MySQL schemas from the named instance.
func (c *HTTPControlClient) ListDatabases(ctx context.Context, cluster *mysqlv1alpha1.Cluster, instanceName string) (*user.ListDatabasesResponse, error) {
	var result user.ListDatabasesResponse
	if err := c.fetch(ctx, cluster, instanceName, "/database/list", &result); err != nil {
		return nil, err
	}
	return &result, nil
}

// managerUpgradeTimeout bounds an in-place manager upgrade request: streaming
// the (tens-of-MB) operator binary and getting the pre-re-exec acknowledgement
// back takes longer than a status poll, so it overrides the 5s default.
const managerUpgradeTimeout = 60 * time.Second

// UpgradeInstanceManager streams binary to the named instance's
// /instance/manager/upgrade endpoint, tagged with expectedHash, so the manager
// validates and re-execs it in place. A non-200 response (including the 400 the
// manager returns for a hash mismatch) is treated as an error.
func (c *HTTPControlClient) UpgradeInstanceManager(ctx context.Context, cluster *mysqlv1alpha1.Cluster, instanceName string, binary io.Reader, expectedHash string) error {
	resp, err := c.doRaw(ctx, cluster, instanceName, http.MethodPost, "/instance/manager/upgrade", binary, map[string]string{
		webserver.ManagerHashHeader: expectedHash,
	}, managerUpgradeTimeout)
	if err != nil {
		return err
	}
	defer func() {
		_ = resp.Body.Close()
	}()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("instance /instance/manager/upgrade returned %s: %s", resp.Status, bytes.TrimSpace(body))
	}
	return nil
}

// snapshotRequestTimeout bounds a snapshot begin: stopping the applier and
// taking FLUSH TABLES WITH READ LOCK wait on running transactions, up to the
// instance's own lock wait bound.
const snapshotRequestTimeout = 45 * time.Second

// BeginSnapshot asks the named instance to hold itself consistent for a volume
// snapshot and returns the anchor read under the hold.
func (c *HTTPControlClient) BeginSnapshot(
	ctx context.Context, cluster *mysqlv1alpha1.Cluster, instanceName string, req webserver.SnapshotBeginRequest,
) (*webserver.SnapshotAnchor, error) {
	resp, err := c.snapshotCall(ctx, cluster, instanceName, "/cluster/snapshot/begin", req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	var anchor webserver.SnapshotAnchor
	if err := json.NewDecoder(resp.Body).Decode(&anchor); err != nil {
		return nil, err
	}
	return &anchor, nil
}

// EndSnapshot releases the named instance's hold for a Backup.
func (c *HTTPControlClient) EndSnapshot(
	ctx context.Context, cluster *mysqlv1alpha1.Cluster, instanceName string, req webserver.SnapshotEndRequest,
) error {
	resp, err := c.snapshotCall(ctx, cluster, instanceName, "/cluster/snapshot/end", req)
	if err != nil {
		return err
	}
	return resp.Body.Close()
}

// SnapshotState reads the named instance's hold and fence state.
func (c *HTTPControlClient) SnapshotState(
	ctx context.Context, cluster *mysqlv1alpha1.Cluster, instanceName string,
) (*webserver.SnapshotState, error) {
	var state webserver.SnapshotState
	if err := c.fetch(ctx, cluster, instanceName, "/cluster/snapshot", &state); err != nil {
		return nil, err
	}
	return &state, nil
}

// snapshotCall POSTs to a snapshot route and maps its refusals back to the
// webserver errors, so the reconciler can tell an expired hold from a failure.
func (c *HTTPControlClient) snapshotCall(
	ctx context.Context, cluster *mysqlv1alpha1.Cluster, instanceName, path string, body any,
) (*http.Response, error) {
	payload, err := json.Marshal(body)
	if err != nil {
		return nil, err
	}
	resp, err := c.doRaw(ctx, cluster, instanceName, http.MethodPost, path, bytes.NewReader(payload),
		map[string]string{"Content-Type": "application/json"}, snapshotRequestTimeout)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode == http.StatusOK {
		return resp, nil
	}
	defer func() { _ = resp.Body.Close() }()
	var detail struct {
		Error string `json:"error"`
	}
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	if json.Unmarshal(raw, &detail) != nil || detail.Error == "" {
		detail.Error = strings.TrimSpace(string(raw))
	}
	var sentinel error
	switch resp.StatusCode {
	case http.StatusConflict:
		sentinel = webserver.ErrSnapshotHoldConflict
	case http.StatusNotFound:
		sentinel = webserver.ErrSnapshotNotHeld
	case http.StatusGone:
		sentinel = webserver.ErrSnapshotHoldExpired
	case http.StatusBadRequest:
		sentinel = webserver.ErrInvalidSnapshotRequest
	default:
		return nil, fmt.Errorf("instance %s returned %s: %s", path, resp.Status, detail.Error)
	}
	return nil, fmt.Errorf("instance %s: %w: %s", path, sentinel, detail.Error)
}

// action POSTs a JSON body to an instance control endpoint and treats any
// non-200 status as an error.
func (c *HTTPControlClient) action(ctx context.Context, cluster *mysqlv1alpha1.Cluster, instanceName, path string, body any) error {
	resp, err := c.do(ctx, cluster, instanceName, http.MethodPost, path, body)
	if err != nil {
		return err
	}
	defer func() {
		_ = resp.Body.Close()
	}()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("instance %s returned %s", path, resp.Status)
	}
	return nil
}

// fetch GETs a JSON result from an instance control endpoint.
func (c *HTTPControlClient) fetch(ctx context.Context, cluster *mysqlv1alpha1.Cluster, instanceName, path string, result any) error {
	resp, err := c.do(ctx, cluster, instanceName, http.MethodGet, path, nil)
	if err != nil {
		return err
	}
	defer func() {
		_ = resp.Body.Close()
	}()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("instance %s returned %s", path, resp.Status)
	}
	return json.NewDecoder(resp.Body).Decode(result)
}

func (c *HTTPControlClient) do(ctx context.Context, cluster *mysqlv1alpha1.Cluster, instanceName, method, path string, body any) (*http.Response, error) {
	var requestBody io.Reader
	headers := map[string]string{}
	if body != nil {
		payload, err := json.Marshal(body)
		if err != nil {
			return nil, err
		}
		requestBody = bytes.NewReader(payload)
		headers["Content-Type"] = "application/json"
	}
	return c.doRaw(ctx, cluster, instanceName, method, path, requestBody, headers, 0)
}

// doRaw issues a request with an arbitrary body reader and headers over the
// instance's mTLS control API. It backs both the JSON helpers (do) and the
// binary-streaming upgrade path. A nil body sends an empty request; a zero
// timeout falls back to the 5s status-poll default.
func (c *HTTPControlClient) doRaw(ctx context.Context, cluster *mysqlv1alpha1.Cluster, instanceName, method, path string, body io.Reader, headers map[string]string, timeout time.Duration) (*http.Response, error) {
	conn := statusTLS{
		ServiceName:     instanceName,
		CASecretName:    cluster.Name + "-ca",
		ClientTLSSecret: cluster.Name + "-client-tls",
	}
	if certs := cluster.Spec.Certificates; certs != nil {
		if certs.ServerCASecret != "" {
			conn.CASecretName = certs.ServerCASecret
		}
		if certs.ReplicationTLSSecret != "" {
			conn.ClientTLSSecret = certs.ReplicationTLSSecret
		}
	}

	transport, err := c.transport(ctx, cluster.Namespace, conn)
	if err != nil {
		return nil, err
	}
	httpClient := c.HTTPClient
	if httpClient == nil {
		httpClient = &http.Client{Timeout: 5 * time.Second}
	}
	clientCopy := *httpClient
	clientCopy.Transport = transport
	if timeout > 0 {
		clientCopy.Timeout = timeout
	}

	url := fmt.Sprintf("https://%s.%s.svc:8080%s", conn.ServiceName, cluster.Namespace, path)
	req, err := http.NewRequestWithContext(ctx, method, url, body)
	if err != nil {
		return nil, err
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	return clientCopy.Do(req)
}

// statusTLS holds the names needed to build the mTLS connection to an instance
// manager's control API.
type statusTLS struct {
	ServiceName     string
	CASecretName    string
	ClientTLSSecret string
}

// transport returns the Transport for an instance endpoint, reusing the cached
// one while the CA and client Secrets are unchanged. A rotated Secret builds a
// new Transport, and the old one's idle connections are closed, so the next
// call presents the new certificate.
func (c *HTTPControlClient) transport(ctx context.Context, namespace string, conn statusTLS) (*http.Transport, error) {
	caSecret := &corev1.Secret{}
	if err := c.Client.Get(ctx, types.NamespacedName{Namespace: namespace, Name: conn.CASecretName}, caSecret); err != nil {
		return nil, err
	}
	clientSecret := &corev1.Secret{}
	if err := c.Client.Get(ctx, types.NamespacedName{Namespace: namespace, Name: conn.ClientTLSSecret}, clientSecret); err != nil {
		return nil, err
	}

	key := namespace + "/" + conn.ServiceName
	versions := conn.CASecretName + "@" + caSecret.ResourceVersion + "," +
		conn.ClientTLSSecret + "@" + clientSecret.ResourceVersion
	c.transportsMu.Lock()
	defer c.transportsMu.Unlock()
	if cached, ok := c.transports[key]; ok {
		if cached.versions == versions {
			return cached.transport, nil
		}
		cached.transport.CloseIdleConnections()
	}
	transport, err := c.newTransport(namespace, conn, caSecret, clientSecret)
	if err != nil {
		return nil, err
	}
	if c.transports == nil {
		c.transports = map[string]cachedTransport{}
	}
	c.transports[key] = cachedTransport{versions: versions, transport: transport}
	return transport, nil
}

// newTransport builds the mTLS Transport for an instance endpoint.
func (c *HTTPControlClient) newTransport(namespace string, conn statusTLS, caSecret, clientSecret *corev1.Secret) (*http.Transport, error) {

	cert, err := tls.X509KeyPair(clientSecret.Data[corev1.TLSCertKey], clientSecret.Data[corev1.TLSPrivateKeyKey])
	if err != nil {
		return nil, err
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(caSecret.Data["ca.crt"]) {
		return nil, fmt.Errorf("secret %s does not contain a valid ca.crt", conn.CASecretName)
	}

	return &http.Transport{
		DialContext:     c.dialContext,
		IdleConnTimeout: controlIdleConnTimeout,
		TLSClientConfig: &tls.Config{
			MinVersion:   tls.VersionTLS12,
			ServerName:   conn.ServiceName + "." + namespace + ".svc",
			Certificates: []tls.Certificate{cert},
			RootCAs:      roots,
		},
	}, nil
}
