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

package pooler

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"path/filepath"
	"strconv"
	"time"

	logf "sigs.k8s.io/controller-runtime/pkg/log"

	"github.com/cnmsql/cnmsql/api/v1alpha1"
	"github.com/cnmsql/cnmsql/pkg/management/mysql/user"
	"github.com/cnmsql/cnmsql/pkg/management/mysql/webserver"
	"github.com/cnmsql/cnmsql/pkg/pooler/admin"
)

// userFetchTimeout bounds one GET /pooler/users.
const userFetchTimeout = 15 * time.Second

// UserSource lists the accounts a pooler proxies from one instance manager.
// The response carries password hashes: it is never logged or stored.
type UserSource interface {
	ListPoolerUsers(ctx context.Context, host string) (*user.PoolerUsersResponse, error)
}

type httpUserSource struct {
	tls TLSPaths
}

// newHTTPUserSource reads https://<host>:8080/pooler/users with the pooler's
// client certificate (CN cnmsql-pooler), verifying the instance manager's
// certificate against the Cluster CA for the name host.
func newHTTPUserSource(tls TLSPaths) UserSource {
	return &httpUserSource{tls: tls}
}

func (s *httpUserSource) ListPoolerUsers(ctx context.Context, host string) (*user.PoolerUsersResponse, error) {
	// The TLS config is built per call so a rotated certificate is picked up.
	tlsConfig, err := webserver.ClientTLSConfig(webserver.ClientTLSOptions{
		CertFile:   s.tls.ClientCert,
		KeyFile:    s.tls.ClientKey,
		CAFile:     s.tls.CA,
		ServerName: host,
	})
	if err != nil {
		return nil, err
	}
	transport := &http.Transport{TLSClientConfig: tlsConfig}
	defer transport.CloseIdleConnections()
	httpClient := &http.Client{Transport: transport, Timeout: userFetchTimeout}

	url := "https://" + net.JoinHostPort(host, strconv.Itoa(instancePort)) + "/pooler/users"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	resp, err := httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("instance manager %s returned %s for /pooler/users", host, resp.Status)
	}
	var out user.PoolerUsersResponse
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil, fmt.Errorf("decoding /pooler/users from %s: %w", host, err)
	}
	return &out, nil
}

// userSourceHost picks the instance users are read from: the ONLINE writer,
// else the first ONLINE split-reader or replica (accounts replicate, so a
// replica serves during a switchover).
func userSourceHost(servers []v1alpha1.PoolerServer) (string, bool) {
	for _, s := range servers {
		if s.Hostgroup == v1alpha1.PoolerHostgroupWriter && s.State == v1alpha1.PoolerServerOnline {
			return s.Host, true
		}
	}
	for _, s := range servers {
		if s.Hostgroup != v1alpha1.PoolerHostgroupWriter && s.State == v1alpha1.PoolerServerOnline {
			return s.Host, true
		}
	}
	return "", false
}

// syncUsersOnce reads the accounts from one ONLINE instance and applies them
// to mysql_users. With no ONLINE instance, or when the read fails, the users
// already in ProxySQL are kept: an empty list would delete every one.
func syncUsersOnce(ctx context.Context, src UserSource, servers []v1alpha1.PoolerServer, a *admin.Applier) error {
	host, ok := userSourceHost(servers)
	if !ok {
		return errors.New("no ONLINE instance to read users from")
	}
	resp, err := src.ListPoolerUsers(ctx, host)
	if err != nil {
		return fmt.Errorf("reading users from %s: %w", host, err)
	}
	if resp == nil {
		return fmt.Errorf("reading users from %s: empty response", host)
	}
	changed, err := a.ApplyUsers(ctx, resp.Users)
	if err != nil {
		return fmt.Errorf("applying users: %w", err)
	}
	if changed > 0 {
		logf.FromContext(ctx).Info("Applied pooler users", "source", host, "users", len(resp.Users), "changed", changed)
	}
	return nil
}

// monitorConfig is the content of the mounted monitor Secret.
type monitorConfig struct {
	Enabled            bool
	Username, Password string
}

func readMonitorConfig(dir string) (monitorConfig, error) {
	var c monitorConfig
	enabled, err := readSecretFile(filepath.Join(dir, "enabled"))
	if err != nil {
		return c, err
	}
	if c.Username, err = readSecretFile(filepath.Join(dir, "username")); err != nil {
		return c, err
	}
	if c.Password, err = readSecretFile(filepath.Join(dir, "password")); err != nil {
		return c, err
	}
	c.Enabled = enabled == "true"
	return c, nil
}

type monitorSetter interface {
	SetMonitor(ctx context.Context, enabled bool, username, password string) error
}

// monitorSync re-reads the mounted monitor Secret and configures ProxySQL's
// monitor only when its content changed since the last successful call.
type monitorSync struct {
	dir     string
	applied *monitorConfig
}

func (m *monitorSync) sync(ctx context.Context, a monitorSetter) error {
	c, err := readMonitorConfig(m.dir)
	if err != nil {
		return err
	}
	if m.applied != nil && *m.applied == c {
		return nil
	}
	if err := a.SetMonitor(ctx, c.Enabled, c.Username, c.Password); err != nil {
		return err
	}
	m.applied = &c
	logf.FromContext(ctx).Info("Configured the ProxySQL monitor", "enabled", c.Enabled, "username", c.Username)
	return nil
}

// syncScheduler runs sync at start, every period, and on requests. Requests
// coalesce: at most one sync per debounce runs for them. Until a sync has
// succeeded once, a failure is retried after retry; afterwards failures wait
// for the next period or request.
type syncScheduler struct {
	period, debounce, retry time.Duration
	requests                <-chan struct{}
	sync                    func() bool
}

func (s syncScheduler) run(ctx context.Context) {
	ticker := time.NewTicker(s.period)
	defer ticker.Stop()
	var pending <-chan time.Time
	var last time.Time
	succeeded := false
	run := func() {
		last = time.Now()
		if s.sync() {
			succeeded = true
		} else if !succeeded {
			pending = time.After(s.retry)
		}
	}
	run()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			pending = nil
			run()
		case <-s.requests:
			if pending == nil {
				pending = time.After(max(0, s.debounce-time.Since(last)))
			}
		case <-pending:
			pending = nil
			run()
		}
	}
}
