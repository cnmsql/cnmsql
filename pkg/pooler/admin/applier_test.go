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

package admin

import (
	"context"
	"errors"
	"regexp"
	"strings"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"

	"github.com/cnmsql/cnmsql/api/v1alpha1"
	"github.com/cnmsql/cnmsql/pkg/management/mysql/user"
)

func newApplier(t *testing.T) (*Applier, sqlmock.Sqlmock) {
	t.Helper()
	db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return &Applier{DB: db}, mock
}

func done(t *testing.T, m sqlmock.Sqlmock) {
	t.Helper()
	if err := m.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
}

func TestApplyServersWritesAllHostgroups(t *testing.T) {
	a, m := newApplier(t)
	m.ExpectExec("BEGIN").WillReturnResult(sqlmock.NewResult(0, 0))
	m.ExpectExec("DELETE FROM mysql_servers").WillReturnResult(sqlmock.NewResult(0, 0))
	ins := "INSERT INTO mysql_servers (hostgroup_id, hostname, port, status, weight, use_ssl) VALUES (?, ?, ?, ?, ?, 1)"
	m.ExpectExec(ins).WithArgs(10, "c-1", 3306, "ONLINE", 1).WillReturnResult(sqlmock.NewResult(1, 1))
	m.ExpectExec(ins).WithArgs(20, "c-2", 3306, "ONLINE", 5).WillReturnResult(sqlmock.NewResult(1, 1))
	m.ExpectExec(ins).WithArgs(30, "c-3", 3307, "OFFLINE_SOFT", 2).WillReturnResult(sqlmock.NewResult(1, 1))
	m.ExpectExec("COMMIT").WillReturnResult(sqlmock.NewResult(0, 0))
	m.ExpectExec("LOAD MYSQL SERVERS TO RUNTIME").WillReturnResult(sqlmock.NewResult(0, 0))
	err := a.ApplyServers(context.Background(), []v1alpha1.PoolerServer{
		{Hostgroup: v1alpha1.PoolerHostgroupWriter, Host: "c-1", Port: 3306, State: "ONLINE", Weight: 1},
		{Hostgroup: v1alpha1.PoolerHostgroupSplitReader, Host: "c-2", Port: 3306, State: "ONLINE", Weight: 5},
		{Hostgroup: v1alpha1.PoolerHostgroupReplica, Host: "c-3", Port: 3307, State: "OFFLINE_SOFT", Weight: 2},
	})
	if err != nil {
		t.Fatal(err)
	}
	done(t, m)
}

func TestApplyServersRejectsUnknownHostgroup(t *testing.T) {
	a, m := newApplier(t)
	err := a.ApplyServers(context.Background(), []v1alpha1.PoolerServer{{Hostgroup: "x"}})
	if err == nil || !strings.Contains(err.Error(), "unknown hostgroup") {
		t.Fatalf("err=%v", err)
	}
	done(t, m)
}

func TestApplyRulesSplit(t *testing.T) {
	a, m := newApplier(t)
	m.ExpectExec("BEGIN").WillReturnResult(sqlmock.NewResult(0, 0))
	m.ExpectExec(delRules).WillReturnResult(sqlmock.NewResult(0, 0))
	m.ExpectExec(insRule).WithArgs(100, 6033, "^SELECT .* (FOR (UPDATE|SHARE)|LOCK IN SHARE MODE)", 10).
		WillReturnResult(sqlmock.NewResult(1, 1))
	m.ExpectExec(insRule).WithArgs(101, 6033, "^SELECT", 20).WillReturnResult(sqlmock.NewResult(1, 1))
	m.ExpectExec(insRO).WillReturnResult(sqlmock.NewResult(1, 1))
	m.ExpectExec("COMMIT").WillReturnResult(sqlmock.NewResult(0, 0))
	m.ExpectExec("LOAD MYSQL QUERY RULES TO RUNTIME").WillReturnResult(sqlmock.NewResult(0, 0))
	if err := a.ApplyRules(context.Background(), true); err != nil {
		t.Fatal(err)
	}
	done(t, m)
}

// The locking-read rule must catch every locking SELECT form, and rule 101
// only sees what it lets through.
func TestLockingReadDigest(t *testing.T) {
	re := regexp.MustCompile(lockingReadDigest)
	for q, want := range map[string]bool{
		"SELECT * FROM t WHERE id = ? FOR UPDATE":         true,
		"SELECT * FROM t WHERE id = ? FOR SHARE":          true,
		"SELECT * FROM t WHERE id = ? LOCK IN SHARE MODE": true,
		"SELECT * FROM t WHERE id = ?":                    false,
	} {
		if got := re.MatchString(q); got != want {
			t.Errorf("%q matched = %v, want %v", q, got, want)
		}
	}
}

const (
	delRules = "DELETE FROM mysql_query_rules WHERE rule_id BETWEEN 100 AND 199"
	insRule  = "INSERT INTO mysql_query_rules " +
		"(rule_id, active, proxy_port, match_digest, destination_hostgroup, apply) VALUES (?, 1, ?, ?, ?, 1)"
	insRO = "INSERT INTO mysql_query_rules " +
		"(rule_id, active, proxy_port, destination_hostgroup, apply) VALUES (110, 1, 6034, 30, 1)"
	insUser = "INSERT INTO mysql_users (username, password, default_hostgroup, " +
		"transaction_persistent, use_ssl, active) VALUES (?, UNHEX(?), 10, 1, ?, 1)"
	updUser = "UPDATE mysql_users SET password = UNHEX(?), use_ssl = ?, default_hostgroup = 10, " +
		"transaction_persistent = 1 WHERE username = ?"
)

const selUsers = "SELECT username, HEX(password), use_ssl FROM mysql_users"

func TestApplyUsersUnchangedHashIsNoop(t *testing.T) {
	a, m := newApplier(t)
	m.ExpectQuery(selUsers).WillReturnRows(sqlmock.NewRows([]string{"username", "HEX(password)", "use_ssl"}).
		AddRow("app", "abcdef", 1))
	// no further expectations: any write or LOAD fails the test
	same := []user.PoolerUser{{Name: "app", AuthenticationStringHex: "ABCDEF", RequireSSL: true}}
	n, err := a.ApplyUsers(context.Background(), same)
	if err != nil || n != 0 {
		t.Fatalf("n=%d err=%v", n, err)
	}
	done(t, m)
}

func TestApplyUsersDiff(t *testing.T) {
	a, m := newApplier(t)
	m.ExpectQuery(selUsers).WillReturnRows(sqlmock.NewRows([]string{"username", "HEX(password)", "use_ssl"}).
		AddRow("keep", "AA", 0).AddRow("chg", "BB", 0).AddRow("gone", "CC", 0))
	m.ExpectExec("BEGIN").WillReturnResult(sqlmock.NewResult(0, 0))
	m.ExpectExec(updUser).
		WithArgs("EE", 0, "chg").WillReturnResult(sqlmock.NewResult(0, 1))
	m.ExpectExec(insUser).
		WithArgs("new", "DD", 1).WillReturnResult(sqlmock.NewResult(1, 1))
	m.ExpectExec("DELETE FROM mysql_users WHERE username = ?").WithArgs("gone").WillReturnResult(sqlmock.NewResult(0, 1))
	m.ExpectExec("COMMIT").WillReturnResult(sqlmock.NewResult(0, 0))
	m.ExpectExec("LOAD MYSQL USERS TO RUNTIME").WillReturnResult(sqlmock.NewResult(0, 0))
	n, err := a.ApplyUsers(context.Background(), []user.PoolerUser{
		{Name: "keep", AuthenticationStringHex: "AA"},
		{Name: "chg", AuthenticationStringHex: "EE"},
		{Name: "new", AuthenticationStringHex: "DD", RequireSSL: true},
	})
	if err != nil || n != 3 {
		t.Fatalf("n=%d err=%v", n, err)
	}
	done(t, m)
}

// A driver error may echo the statement's arguments, the password hash among
// them; the error returned (and logged by the caller) must not carry it.
func TestApplyUsersRedactsWriteErrors(t *testing.T) {
	const hash = "24412430303524DEADBEEF"
	driverErr := errors.New("Error 1045: near 'UNHEX('" + hash + "')' syntax error")
	a, m := newApplier(t)
	m.ExpectQuery(selUsers).WillReturnRows(sqlmock.NewRows([]string{"username", "HEX(password)", "use_ssl"}))
	m.ExpectExec("BEGIN").WillReturnResult(sqlmock.NewResult(0, 0))
	m.ExpectExec(insUser).WithArgs("app", hash, 0).WillReturnError(driverErr)
	m.ExpectExec("ROLLBACK").WillReturnResult(sqlmock.NewResult(0, 0))
	_, err := a.ApplyUsers(context.Background(), []user.PoolerUser{{Name: "app", AuthenticationStringHex: hash}})
	if err == nil {
		t.Fatal("expected error")
	}
	if strings.Contains(err.Error(), hash) || strings.Contains(err.Error(), "UNHEX") {
		t.Fatalf("error leaks the statement or hash: %v", err)
	}
	if !strings.Contains(err.Error(), `"app"`) {
		t.Fatalf("error does not name the user: %v", err)
	}
	if !errors.Is(err, driverErr) {
		t.Fatalf("error does not wrap the driver error: %v", err)
	}
	done(t, m)
}

func TestApplyVariablesRejectsOwned(t *testing.T) {
	a, m := newApplier(t)
	err := a.ApplyVariables(context.Background(), map[string]string{"mysql-have_ssl": "false"})
	if err == nil {
		t.Fatal("expected error")
	}
	done(t, m)
}

const setVar = "UPDATE global_variables SET variable_value = ? WHERE variable_name = ?"

func TestApplyVariables(t *testing.T) {
	a, m := newApplier(t)
	m.ExpectExec(setVar).WithArgs("500", "mysql-max_connections").WillReturnResult(sqlmock.NewResult(0, 1))
	m.ExpectExec("LOAD MYSQL VARIABLES TO RUNTIME").WillReturnResult(sqlmock.NewResult(0, 0))
	if err := a.ApplyVariables(context.Background(), map[string]string{"mysql-max_connections": "500"}); err != nil {
		t.Fatal(err)
	}
	done(t, m)
}

func TestApplyVariablesUnknownVariable(t *testing.T) {
	a, m := newApplier(t)
	m.ExpectExec(setVar).WithArgs("1", "mysql-nope").WillReturnResult(sqlmock.NewResult(0, 0))
	err := a.ApplyVariables(context.Background(), map[string]string{"mysql-nope": "1"})
	if err == nil || !strings.Contains(err.Error(), "mysql-nope") {
		t.Fatalf("err=%v", err)
	}
	done(t, m)
}

func TestSetMonitor(t *testing.T) {
	a, m := newApplier(t)
	m.ExpectExec(setVar).WithArgs("true", "mysql-monitor_enabled").WillReturnResult(sqlmock.NewResult(0, 1))
	m.ExpectExec(setVar).WithArgs("mon", "mysql-monitor_username").WillReturnResult(sqlmock.NewResult(0, 1))
	m.ExpectExec(setVar).WithArgs("pw", "mysql-monitor_password").WillReturnResult(sqlmock.NewResult(0, 1))
	m.ExpectExec("LOAD MYSQL VARIABLES TO RUNTIME").WillReturnResult(sqlmock.NewResult(0, 0))
	if err := a.SetMonitor(context.Background(), true, "mon", "pw"); err != nil {
		t.Fatal(err)
	}
	done(t, m)
}

func TestSetMonitorErrorOmitsPasswordKeepsChain(t *testing.T) {
	a, m := newApplier(t)
	m.ExpectExec(setVar).WithArgs("false", "mysql-monitor_enabled").WillReturnResult(sqlmock.NewResult(0, 1))
	m.ExpectExec(setVar).WithArgs("mon", "mysql-monitor_username").WillReturnResult(sqlmock.NewResult(0, 1))
	m.ExpectExec(setVar).WithArgs("secretpw", "mysql-monitor_password").
		WillReturnError(errors.New("bad value secretpw: " + context.DeadlineExceeded.Error()))
	err := a.SetMonitor(context.Background(), false, "mon", "secretpw")
	if err == nil || strings.Contains(err.Error(), "secretpw") {
		t.Fatalf("err=%v", err)
	}
	done(t, m)
}

func TestRedactKeepsChain(t *testing.T) {
	err := redact(context.DeadlineExceeded, "x")
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("chain lost")
	}
	if redact(context.DeadlineExceeded, "") != context.DeadlineExceeded {
		t.Fatal("empty secret must pass through")
	}
}

func TestSetPaused(t *testing.T) {
	a, m := newApplier(t)
	m.ExpectExec("PROXYSQL PAUSE").WillReturnResult(sqlmock.NewResult(0, 0))
	m.ExpectExec("PROXYSQL RESUME").WillReturnResult(sqlmock.NewResult(0, 0))
	if err := a.SetPaused(context.Background(), true); err != nil {
		t.Fatal(err)
	}
	if err := a.SetPaused(context.Background(), false); err != nil {
		t.Fatal(err)
	}
	done(t, m)
}

func TestVersionParse(t *testing.T) {
	a, m := newApplier(t)
	m.ExpectQuery(versionQuery).WillReturnRows(sqlmock.NewRows([]string{"v"}).AddRow("3.0.13-613-ge49994f"))
	ma, mi, p, err := a.Version(context.Background())
	if err != nil || ma != 3 || mi != 0 || p != 13 {
		t.Fatalf("%d.%d.%d %v", ma, mi, p, err)
	}
}

func TestApplyUsersFailedLoadIsRetried(t *testing.T) {
	a, m := newApplier(t)
	in := []user.PoolerUser{{Name: "new", AuthenticationStringHex: "DD"}}
	m.ExpectQuery(selUsers).WillReturnRows(sqlmock.NewRows([]string{"username", "HEX(password)", "use_ssl"}))
	m.ExpectExec("BEGIN").WillReturnResult(sqlmock.NewResult(0, 0))
	m.ExpectExec(insUser).WithArgs("new", "DD", 0).WillReturnResult(sqlmock.NewResult(1, 1))
	m.ExpectExec("COMMIT").WillReturnResult(sqlmock.NewResult(0, 0))
	m.ExpectExec("LOAD MYSQL USERS TO RUNTIME").WillReturnError(errors.New("boom"))
	if _, err := a.ApplyUsers(context.Background(), in); err == nil {
		t.Fatal("expected error")
	}
	m.ExpectQuery(selUsers).WillReturnRows(sqlmock.NewRows([]string{"username", "HEX(password)", "use_ssl"}).
		AddRow("new", "DD", 0))
	m.ExpectExec("LOAD MYSQL USERS TO RUNTIME").WillReturnResult(sqlmock.NewResult(0, 0))
	if _, err := a.ApplyUsers(context.Background(), in); err != nil {
		t.Fatal(err)
	}
	// dirty flag cleared: a third identical call does not LOAD
	m.ExpectQuery(selUsers).WillReturnRows(sqlmock.NewRows([]string{"username", "HEX(password)", "use_ssl"}).
		AddRow("new", "DD", 0))
	if _, err := a.ApplyUsers(context.Background(), in); err != nil {
		t.Fatal(err)
	}
	done(t, m)
}

func TestApplyUsersSSLOnlyChange(t *testing.T) {
	a, m := newApplier(t)
	m.ExpectQuery(selUsers).WillReturnRows(sqlmock.NewRows([]string{"username", "HEX(password)", "use_ssl"}).
		AddRow("app", "AA", 0))
	m.ExpectExec("BEGIN").WillReturnResult(sqlmock.NewResult(0, 0))
	m.ExpectExec(updUser).WithArgs("AA", 1, "app").WillReturnResult(sqlmock.NewResult(0, 1))
	m.ExpectExec("COMMIT").WillReturnResult(sqlmock.NewResult(0, 0))
	m.ExpectExec("LOAD MYSQL USERS TO RUNTIME").WillReturnResult(sqlmock.NewResult(0, 0))
	in := []user.PoolerUser{{Name: "app", AuthenticationStringHex: "AA", RequireSSL: true}}
	n, err := a.ApplyUsers(context.Background(), in)
	if err != nil || n != 1 {
		t.Fatalf("n=%d err=%v", n, err)
	}
	done(t, m)
}

// Rule 110 is installed whether or not the read-only Service port is
// exposed: ProxySQL always listens on 6034, and a pod-IP client there must
// never fall through to the writer default hostgroup.
func TestApplyRulesReadOnlyPortAlwaysRoutesToReplicas(t *testing.T) {
	a, m := newApplier(t)
	m.ExpectExec("BEGIN").WillReturnResult(sqlmock.NewResult(0, 0))
	m.ExpectExec(delRules).WillReturnResult(sqlmock.NewResult(0, 0))
	m.ExpectExec(insRO).WillReturnResult(sqlmock.NewResult(1, 1))
	m.ExpectExec("COMMIT").WillReturnResult(sqlmock.NewResult(0, 0))
	m.ExpectExec("LOAD MYSQL QUERY RULES TO RUNTIME").WillReturnResult(sqlmock.NewResult(0, 0))
	if err := a.ApplyRules(context.Background(), false); err != nil {
		t.Fatal(err)
	}
	done(t, m)
}

func TestUptime(t *testing.T) {
	a, m := newApplier(t)
	m.ExpectQuery(uptimeQuery).WillReturnRows(sqlmock.NewRows([]string{"Variable_Value"}).AddRow("42"))
	n, err := a.Uptime(context.Background())
	if err != nil || n != 42 {
		t.Fatalf("%d %v", n, err)
	}
	done(t, m)
}

func TestReloadTLS(t *testing.T) {
	a, m := newApplier(t)
	m.ExpectExec("PROXYSQL RELOAD TLS").WillReturnResult(sqlmock.NewResult(0, 0))
	if err := a.ReloadTLS(context.Background()); err != nil {
		t.Fatal(err)
	}
	done(t, m)
}
