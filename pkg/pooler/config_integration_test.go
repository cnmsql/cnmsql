//go:build integration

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
	"database/sql"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/testcontainers/testcontainers-go"
	tcnetwork "github.com/testcontainers/testcontainers-go/network"
	"github.com/testcontainers/testcontainers-go/wait"
)

const (
	// renovate: datasource=docker depName=ghcr.io/cnmsql/cnmsql-proxysql
	proxysqlImage = "ghcr.io/cnmsql/cnmsql-proxysql:3.0.13"
	backendImage  = "percona/percona-server:8.0"
	backendAlias  = "cluster-1.ns.svc"
	backendPass   = "rootpass"
)

// TestProxySQLFollowsBackendIPChange replaces the backend behind a DNS name
// with a container on a new address, as a rolling restart does to the headless
// per-instance Service a Pooler routes to, and checks that ProxySQL running
// the rendered proxysql.cnf reaches the new address within seconds. With
// ProxySQL's default DNS cache it kept dialling the old address for up to
// five minutes.
func TestProxySQLFollowsBackendIPChange(t *testing.T) {
	ctx := context.Background()

	net, err := tcnetwork.New(ctx)
	if err != nil {
		t.Fatalf("creating network: %v", err)
	}
	t.Cleanup(func() { _ = net.Remove(ctx) })

	backend := startBackend(ctx, t, net.Name)
	oldIP := containerIP(ctx, t, backend, net.Name)

	// The manager turns the monitor on through SetMonitor once the monitor
	// account exists, and loads mysql_servers and mysql_users through the
	// admin interface; the test puts them in the file instead. Backend TLS is
	// off because the test has no Cluster CA.
	cfg := renderConfig("adminpw", "root", backendPass, tlsPathsIn("/nonexistent"))
	cfg = strings.Replace(cfg, "monitor_enabled=false", "monitor_enabled=true", 1)
	cfg += fmt.Sprintf("\nmysql_servers=(\n\t{ address=%s, port=3306, hostgroup=10 }\n)\n", cnfString(backendAlias))
	cfg += fmt.Sprintf("\nmysql_users=(\n\t{ username=\"root\", password=%s, default_hostgroup=10 }\n)\n", cnfString(backendPass))

	proxy, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: testcontainers.ContainerRequest{
			Image:        proxysqlImage,
			Entrypoint:   []string{"proxysql"},
			Cmd:          []string{"--foreground", "-c", "/etc/proxysql.cnf", "-D", "/tmp"},
			ExposedPorts: []string{fmt.Sprintf("%d/tcp", mainPort)},
			Networks:     []string{net.Name},
			Files: []testcontainers.ContainerFile{{
				Reader:            strings.NewReader(cfg),
				ContainerFilePath: "/etc/proxysql.cnf",
				FileMode:          0o644,
			}},
			WaitingFor: wait.ForListeningPort(fmt.Sprintf("%d/tcp", mainPort)).WithStartupTimeout(time.Minute),
		},
		Started: true,
	})
	if err != nil {
		t.Fatalf("starting proxysql: %v", err)
	}
	t.Cleanup(func() { _ = proxy.Terminate(ctx) })

	client := openThroughProxy(ctx, t, proxy)
	if err := waitForQuery(ctx, client, 2*time.Minute); err != nil {
		t.Fatalf("proxysql never served the first backend: %v", err)
	}

	// Let ProxySQL cache the first address, then replace the backend. A
	// placeholder container takes the freed address so the new backend gets
	// a different one, as a restarted pod does.
	time.Sleep(5 * time.Second)
	if err := backend.Terminate(ctx); err != nil {
		t.Fatalf("stopping the first backend: %v", err)
	}
	placeholder, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: testcontainers.ContainerRequest{
			Image:      proxysqlImage,
			Entrypoint: []string{"sleep", "infinity"},
			Networks:   []string{net.Name},
		},
		Started: true,
	})
	if err != nil {
		t.Fatalf("starting placeholder: %v", err)
	}
	t.Cleanup(func() { _ = placeholder.Terminate(ctx) })

	backend = startBackend(ctx, t, net.Name)
	if newIP := containerIP(ctx, t, backend, net.Name); newIP == oldIP {
		t.Fatalf("the new backend reused %s; the test needs a new address", oldIP)
	}

	start := time.Now()
	if err := waitForQuery(ctx, client, 30*time.Second); err != nil {
		t.Fatalf("proxysql did not reach the new backend address within 30s: %v", err)
	}
	t.Logf("proxysql reached the new backend %s after it was ready", time.Since(start).Round(time.Second))
}

// startBackend starts a Percona server reachable on the network as
// backendAlias and returns once it accepts connections.
func startBackend(ctx context.Context, t *testing.T, netName string) testcontainers.Container {
	t.Helper()
	c, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: testcontainers.ContainerRequest{
			Image:        backendImage,
			ExposedPorts: []string{"3306/tcp"},
			Env: map[string]string{
				"MYSQL_ROOT_PASSWORD": backendPass,
				"MYSQL_ROOT_HOST":     "%",
			},
			Networks:       []string{netName},
			NetworkAliases: map[string][]string{netName: {backendAlias}},
			WaitingFor: wait.ForLog("ready for connections").
				WithOccurrence(2).
				WithStartupTimeout(3 * time.Minute),
		},
		Started: true,
	})
	if err != nil {
		t.Fatalf("starting backend: %v", err)
	}
	t.Cleanup(func() { _ = c.Terminate(ctx) })
	return c
}

func containerIP(ctx context.Context, t *testing.T, c testcontainers.Container, netName string) string {
	t.Helper()
	info, err := c.Inspect(ctx)
	if err != nil {
		t.Fatalf("inspecting container: %v", err)
	}
	ep, ok := info.NetworkSettings.Networks[netName]
	if !ok || !ep.IPAddress.IsValid() {
		t.Fatalf("container has no address on %s", netName)
	}
	return ep.IPAddress.String()
}

// openThroughProxy opens a pool to ProxySQL's main port that keeps no idle
// connections, so every query is a fresh client session.
func openThroughProxy(ctx context.Context, t *testing.T, proxy testcontainers.Container) *sql.DB {
	t.Helper()
	host, err := proxy.Host(ctx)
	if err != nil {
		t.Fatalf("proxysql host: %v", err)
	}
	port, err := proxy.MappedPort(ctx, fmt.Sprintf("%d/tcp", mainPort))
	if err != nil {
		t.Fatalf("proxysql port: %v", err)
	}
	cfg := mysql.NewConfig()
	cfg.User = "root"
	cfg.Passwd = backendPass
	cfg.Net = "tcp"
	cfg.Addr = fmt.Sprintf("%s:%d", host, port.Num())
	// ProxySQL generates a self-signed frontend certificate in its datadir.
	cfg.TLSConfig = "skip-verify"
	cfg.Timeout = 5 * time.Second
	cfg.ReadTimeout = 15 * time.Second
	db, err := sql.Open("mysql", cfg.FormatDSN())
	if err != nil {
		t.Fatalf("opening pool: %v", err)
	}
	db.SetMaxIdleConns(0)
	t.Cleanup(func() { _ = db.Close() })
	return db
}

// waitForQuery runs SELECT 1 through ProxySQL until it succeeds or timeout
// passes, and returns the last error.
func waitForQuery(ctx context.Context, db *sql.DB, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for {
		qctx, cancel := context.WithTimeout(ctx, 15*time.Second)
		var one int
		err := db.QueryRowContext(qctx, "SELECT 1").Scan(&one)
		cancel()
		if err == nil {
			return nil
		}
		if time.Now().After(deadline) {
			return err
		}
		time.Sleep(time.Second)
	}
}
