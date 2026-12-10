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
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/go-sql-driver/mysql"
)

// SyncUsersAnnotation is bumped on a Pooler when a DatabaseUser of its Cluster
// changes; the in-pod manager watches its Pooler and syncs users early.
const SyncUsersAnnotation = "mysql.cnmsql.co/sync-users"

// Paths and ports of a pooler pod. They mirror the Deployment the operator
// builds (internal/controller/pooler_resources.go).
const (
	// DefaultSecretsDir holds one mounted Secret per subdirectory.
	DefaultSecretsDir = "/etc/cnmsql/pooler"
	// DefaultConfigDir is where proxysql.cnf is written (scratch emptyDir).
	DefaultConfigDir = "/controller/proxysql"
	// DefaultDataDir is ProxySQL's datadir (emptyDir).
	DefaultDataDir = "/var/lib/proxysql"

	adminAddr     = "127.0.0.1:6032"
	adminUser     = "admin"
	mainPort      = 6033
	readOnlyPort  = 6034
	metricsPort   = 6070
	healthAddr    = ":8081"
	instancePort  = 8080
	configName    = "proxysql.cnf"
	monitorSubdir = "monitor"

	// dnsCacheTTLMillis and dnsCacheRefreshMillis bound how long ProxySQL
	// dials a stale address after an instance pod is recreated.
	dnsCacheTTLMillis     = 10000
	dnsCacheRefreshMillis = 1000
)

// TLSPaths are the mounted certificate files a pooler pod uses.
type TLSPaths struct {
	// ClientCert and ClientKey (CN cnmsql-pooler) authenticate ProxySQL to
	// mysqld and the manager to the instance manager.
	ClientCert, ClientKey string
	// ServerCert and ServerKey are the client-facing certificate.
	ServerCert, ServerKey string
	// CA verifies the Cluster's servers.
	CA string
}

// tlsPathsIn returns the certificate files under the mounted Secrets root.
func tlsPathsIn(secretsDir string) TLSPaths {
	return TLSPaths{
		ClientCert: filepath.Join(secretsDir, "client-tls", "tls.crt"),
		ClientKey:  filepath.Join(secretsDir, "client-tls", "tls.key"),
		ServerCert: filepath.Join(secretsDir, "server-tls", "tls.crt"),
		ServerKey:  filepath.Join(secretsDir, "server-tls", "tls.key"),
		CA:         filepath.Join(secretsDir, "ca", "ca.crt"),
	}
}

// cnfString quotes a libconfig string.
func cnfString(s string) string {
	return `"` + strings.NewReplacer(`\`, `\\`, `"`, `\"`).Replace(s) + `"`
}

// renderConfig returns proxysql.cnf. The admin interface listens on loopback
// only; the REST API is on for the Prometheus endpoint and has no routes. The
// monitor starts disabled: the manager turns it on through SetMonitor once the
// monitor Secret says the account exists. The output holds the admin and
// monitor passwords and must be written 0600.
func renderConfig(adminPassword, monitorUser, monitorPassword string, tls TLSPaths) string {
	var b strings.Builder
	b.WriteString("admin_variables=\n{\n")
	fmt.Fprintf(&b, "\tadmin_credentials=%s\n", cnfString(adminUser+":"+adminPassword))
	fmt.Fprintf(&b, "\tmysql_ifaces=%s\n", cnfString(adminAddr))
	b.WriteString("\trestapi_enabled=true\n")
	fmt.Fprintf(&b, "\trestapi_port=%d\n", metricsPort)
	b.WriteString("}\n\n")

	b.WriteString("mysql_variables=\n{\n")
	fmt.Fprintf(&b, "\tinterfaces=%s\n", cnfString(fmt.Sprintf("0.0.0.0:%d;0.0.0.0:%d", mainPort, readOnlyPort)))
	fmt.Fprintf(&b, "\tdefault_authentication_plugin=%s\n", cnfString("caching_sha2_password"))
	b.WriteString("\thave_ssl=true\n")
	fmt.Fprintf(&b, "\tssl_p2s_ca=%s\n", cnfString(tls.CA))
	fmt.Fprintf(&b, "\tssl_p2s_cert=%s\n", cnfString(tls.ClientCert))
	fmt.Fprintf(&b, "\tssl_p2s_key=%s\n", cnfString(tls.ClientKey))
	b.WriteString("\tmonitor_enabled=false\n")
	fmt.Fprintf(&b, "\tmonitor_username=%s\n", cnfString(monitorUser))
	fmt.Fprintf(&b, "\tmonitor_password=%s\n", cnfString(monitorPassword))
	b.WriteString("\tconnect_timeout_server_max=10000\n")
	// Servers are per-instance headless Services, so a restarted pod comes
	// back under the same name with a new address. ProxySQL's DNS cache
	// defaults (5 minute TTL, 1 minute refresh) kept it dialling the old
	// address for minutes after a rolling restart.
	fmt.Fprintf(&b, "\tmonitor_local_dns_cache_ttl=%d\n", dnsCacheTTLMillis)
	fmt.Fprintf(&b, "\tmonitor_local_dns_cache_refresh_interval=%d\n", dnsCacheRefreshMillis)
	// The default dumps every server table to the log on each routing load.
	b.WriteString("\thostgroup_manager_verbose=0\n")
	b.WriteString("}\n")
	return b.String()
}

// writeConfig writes proxysql.cnf into dir with mode 0600 and returns its path.
func writeConfig(dir, content string) (string, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return "", fmt.Errorf("creating config directory: %w", err)
	}
	path := filepath.Join(dir, configName)
	if err := writePrivate(path, []byte(content)); err != nil {
		return "", fmt.Errorf("writing %s: %w", configName, err)
	}
	return path, nil
}

// writePrivate writes a file with mode 0600, also when it already exists.
func writePrivate(path string, data []byte) error {
	if err := os.WriteFile(path, data, 0o600); err != nil {
		return err
	}
	return os.Chmod(path, 0o600)
}

// syncFrontendTLS copies the client-facing certificate and the CA into the
// datadir under the names ProxySQL loads its frontend TLS from, and reports
// whether any copy changed. Called at start and on every sync, it picks up a
// rotated certificate; the caller then runs PROXYSQL RELOAD TLS.
func syncFrontendTLS(tls TLSPaths, dataDir string) (changed bool, err error) {
	for _, f := range []struct{ src, dst string }{
		{tls.ServerCert, "proxysql-cert.pem"},
		{tls.ServerKey, "proxysql-key.pem"},
		{tls.CA, "proxysql-ca.pem"},
	} {
		data, err := os.ReadFile(f.src)
		if err != nil {
			return changed, fmt.Errorf("reading %s: %w", f.src, err)
		}
		dst := filepath.Join(dataDir, f.dst)
		if cur, err := os.ReadFile(dst); err == nil && bytes.Equal(cur, data) {
			continue
		}
		if err := writePrivate(dst, data); err != nil {
			return changed, fmt.Errorf("writing %s: %w", f.dst, err)
		}
		changed = true
	}
	return changed, nil
}

// readSecretFile reads one key of a mounted Secret.
func readSecretFile(path string) (string, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return "", fmt.Errorf("reading %s: %w", path, err)
	}
	return strings.TrimSpace(string(data)), nil
}

// adminDSN is the DSN of the local admin interface. ProxySQL's admin interface
// has no server-side prepared statements, so parameters are interpolated by
// the driver. The DSN holds the password: never log it.
func adminDSN(password string) string {
	cfg := mysql.NewConfig()
	cfg.User = adminUser
	cfg.Passwd = password
	cfg.Net = "tcp"
	cfg.Addr = adminAddr
	cfg.InterpolateParams = true
	cfg.Timeout = 5 * time.Second
	cfg.ReadTimeout = 30 * time.Second
	cfg.WriteTimeout = 30 * time.Second
	return cfg.FormatDSN()
}
