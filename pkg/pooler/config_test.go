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
	"os"
	"path/filepath"
	"strings"
	"testing"
)

var testTLS = TLSPaths{
	ClientCert: "/etc/cnmsql/pooler/client-tls/tls.crt",
	ClientKey:  "/etc/cnmsql/pooler/client-tls/tls.key",
	ServerCert: "/etc/cnmsql/pooler/server-tls/tls.crt",
	ServerKey:  "/etc/cnmsql/pooler/server-tls/tls.key",
	CA:         "/etc/cnmsql/pooler/ca/ca.crt",
}

func TestRenderConfigNeverExposesAdmin(t *testing.T) {
	cfg := renderConfig("adminpw", "cnmsql_pooler_monitor", "monpw", testTLS)
	for _, want := range []string{
		`mysql_ifaces="127.0.0.1:6032"`,
		`admin_credentials="admin:adminpw"`,
		`restapi_enabled=true`,
		`restapi_port=6070`,
		`interfaces="0.0.0.0:6033;0.0.0.0:6034"`,
		`default_authentication_plugin="caching_sha2_password"`,
		`have_ssl=true`,
		`ssl_p2s_ca="/etc/cnmsql/pooler/ca/ca.crt"`,
		`ssl_p2s_cert="/etc/cnmsql/pooler/client-tls/tls.crt"`,
		`ssl_p2s_key="/etc/cnmsql/pooler/client-tls/tls.key"`,
		`monitor_username="cnmsql_pooler_monitor"`,
		`monitor_password="monpw"`,
		`connect_timeout_server_max=10000`,
		`monitor_local_dns_cache_ttl=10000`,
		`monitor_local_dns_cache_refresh_interval=1000`,
		`hostgroup_manager_verbose=0`,
	} {
		if !strings.Contains(cfg, want) {
			t.Errorf("config lacks %s:\n%s", want, cfg)
		}
	}
	for _, banned := range []string{"replication_hostgroups", "0.0.0.0:6032", "restapi_routes"} {
		if strings.Contains(cfg, banned) {
			t.Errorf("config must not contain %s:\n%s", banned, cfg)
		}
	}
}

func TestRenderConfigEscapesStrings(t *testing.T) {
	cfg := renderConfig(`a"b\c`, "u", `p"w`, testTLS)
	if !strings.Contains(cfg, `admin_credentials="admin:a\"b\\c"`) || !strings.Contains(cfg, `monitor_password="p\"w"`) {
		t.Fatalf("strings not escaped:\n%s", cfg)
	}
}

func TestWriteConfigIsPrivate(t *testing.T) {
	dir := t.TempDir()
	path, err := writeConfig(filepath.Join(dir, "proxysql"), "secret")
	if err != nil {
		t.Fatal(err)
	}
	st, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if st.Mode().Perm() != 0o600 {
		t.Fatalf("mode %v, want 0600", st.Mode().Perm())
	}
}

func TestSyncFrontendTLS(t *testing.T) {
	src, data := t.TempDir(), t.TempDir()
	files := map[string]string{"crt": "CERT", "key": "KEY", "ca": "CA"}
	for name, content := range files {
		if err := os.WriteFile(filepath.Join(src, name), []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	paths := TLSPaths{
		ServerCert: filepath.Join(src, "crt"), ServerKey: filepath.Join(src, "key"), CA: filepath.Join(src, "ca"),
	}
	if changed, err := syncFrontendTLS(paths, data); err != nil || !changed {
		t.Fatalf("first copy: changed=%v err=%v", changed, err)
	}
	expected := map[string]string{"proxysql-cert.pem": "CERT", "proxysql-key.pem": "KEY", "proxysql-ca.pem": "CA"}
	for name, want := range expected {
		got, err := os.ReadFile(filepath.Join(data, name))
		if err != nil || string(got) != want {
			t.Errorf("%s = %q, %v", name, got, err)
		}
	}
	if st, _ := os.Stat(filepath.Join(data, "proxysql-key.pem")); st.Mode().Perm() != 0o600 {
		t.Errorf("key mode %v", st.Mode().Perm())
	}
	if changed, err := syncFrontendTLS(paths, data); err != nil || changed {
		t.Fatalf("unchanged files reported changed=%v err=%v", changed, err)
	}
	if err := os.WriteFile(filepath.Join(src, "crt"), []byte("CERT2"), 0o600); err != nil {
		t.Fatal(err)
	}
	if changed, err := syncFrontendTLS(paths, data); err != nil || !changed {
		t.Fatalf("rotated certificate not detected: changed=%v err=%v", changed, err)
	}
	if got, _ := os.ReadFile(filepath.Join(data, "proxysql-cert.pem")); string(got) != "CERT2" {
		t.Fatalf("rotated certificate not copied: %q", got)
	}
}

func TestAdminDSNInterpolatesParams(t *testing.T) {
	dsn := adminDSN("pw")
	if !strings.Contains(dsn, "interpolateParams=true") {
		t.Fatalf("admin DSN must interpolate params: the admin interface has no server-side prepared statements")
	}
	if !strings.Contains(dsn, "@tcp(127.0.0.1:6032)/") {
		t.Fatalf("admin DSN does not target the local admin interface")
	}
}
