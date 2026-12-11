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
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
)

const uptimeSQL = "SELECT Variable_Value FROM stats_mysql_global WHERE Variable_Name = 'ProxySQL_Uptime'"

func TestUptimeWatchDetectsRestart(t *testing.T) {
	var u uptimeWatch
	for i, c := range []struct {
		uptime int64
		want   bool
	}{{100, false}, {130, false}, {130, false}, {5, true}, {35, false}} {
		if got := u.restarted(c.uptime); got != c.want {
			t.Fatalf("step %d uptime %d: restarted=%v, want %v", i, c.uptime, got, c.want)
		}
	}
}

func TestCheckRestartForgetsAppliedState(t *testing.T) {
	ctx := context.Background()
	r := newRunner(RunOptions{SecretsDir: t.TempDir()})
	a, m := newMockApplier(t)
	r.applier = a
	r.health.markServersApplied("hash")
	r.health.markUsersApplied()
	r.monitor.applied = &monitorConfig{Enabled: true, Username: "mon", Password: "pw"}
	r.paused = true

	m.ExpectQuery(uptimeSQL).WillReturnRows(sqlmock.NewRows([]string{"Variable_Value"}).AddRow("100"))
	r.checkRestart(ctx)
	if r.health.applied() != "hash" || r.monitor.applied == nil || !r.paused || len(r.reapply) != 0 {
		t.Fatal("state reset without a restart")
	}

	m.ExpectQuery(uptimeSQL).WillReturnRows(sqlmock.NewRows([]string{"Variable_Value"}).AddRow("3"))
	r.checkRestart(ctx)
	if r.health.applied() != "" || r.health.usersSynced() {
		t.Fatal("health still reports the state applied before the restart")
	}
	if r.monitor.applied != nil {
		t.Fatal("monitor state not forgotten")
	}
	if r.paused {
		t.Fatal("paused state not forgotten")
	}
	if len(r.reapply) != 1 {
		t.Fatal("watch loop not asked to apply the Pooler again")
	}
	if err := m.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
}

func TestReloadTLSOnRotation(t *testing.T) {
	ctx := context.Background()
	secrets, data := t.TempDir(), t.TempDir()
	r := newRunner(RunOptions{SecretsDir: secrets, DataDir: data})
	for _, f := range []struct{ path, content string }{
		{r.tls.ServerCert, "CERT"}, {r.tls.ServerKey, "KEY"}, {r.tls.CA, "CA"},
	} {
		if err := os.MkdirAll(filepath.Dir(f.path), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(f.path, []byte(f.content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := syncFrontendTLS(r.tls, data); err != nil {
		t.Fatal(err)
	}
	a, m := newMockApplier(t)
	r.applier = a

	// Unchanged files: no reload.
	r.reloadTLS(ctx)

	// Rotated CA, reload fails: retried on the next tick even though the
	// copies already match.
	if err := os.WriteFile(r.tls.CA, []byte("CA2"), 0o600); err != nil {
		t.Fatal(err)
	}
	m.ExpectExec("PROXYSQL RELOAD TLS").WillReturnError(errors.New("RELOAD TLS failed"))
	r.reloadTLS(ctx)
	m.ExpectExec("PROXYSQL RELOAD TLS").WillReturnResult(sqlmock.NewResult(0, 0))
	r.reloadTLS(ctx)
	r.reloadTLS(ctx)

	if got, _ := os.ReadFile(filepath.Join(data, "proxysql-ca.pem")); string(got) != "CA2" {
		t.Fatalf("rotated CA not copied: %q", got)
	}
	if err := m.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
}

func TestRepeatedErrorLogsChangesOnly(t *testing.T) {
	var e repeatedError
	noPrimary := errors.New("no ONLINE instance to read users from")
	if e.recovered() {
		t.Fatal("recovered before any failure")
	}
	if !e.failed(noPrimary) {
		t.Fatal("first failure not logged")
	}
	for range 3 {
		if e.failed(errors.New("no ONLINE instance to read users from")) {
			t.Fatal("repeated failure logged again")
		}
	}
	if !e.failed(errors.New("connection refused")) {
		t.Fatal("a different failure was not logged")
	}
	if !e.recovered() {
		t.Fatal("recovery not reported")
	}
	if e.recovered() {
		t.Fatal("recovery reported twice")
	}
	if !e.failed(noPrimary) {
		t.Fatal("failure after a recovery not logged")
	}
}
