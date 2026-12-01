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

// Package admin writes the operator's routing table, query rules, users and
// variables into ProxySQL through its admin interface (127.0.0.1:6032).
//
// The admin interface speaks the MySQL protocol but is not MySQL: statements
// are kept simple, one per Exec. The connection should use
// interpolateParams=true, as the admin interface does not do server-side
// prepared statements. Nothing is ever SAVEd to disk; the in-pod manager
// re-applies the state on every start.
package admin

import (
	"context"
	"database/sql"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"

	"github.com/cnmsql/cnmsql/api/v1alpha1"
	"github.com/cnmsql/cnmsql/pkg/management/mysql/user"
)

const (
	hostgroupWriter      = 10
	hostgroupSplitReader = 20
	hostgroupReplica     = 30
)

// Applier applies state to a ProxySQL admin interface. All public methods are
// safe for concurrent use: a mutex is held for the whole of each call, as
// overlapping transactions on the admin interface fail.
type Applier struct {
	DB *sql.DB

	mu sync.Mutex
	// usersDirty is set once mysql_users memory may differ from runtime and
	// cleared only after LOAD MYSQL USERS TO RUNTIME succeeds, so a failed
	// LOAD is retried on the next call even when there is no diff.
	usersDirty bool
}

type tx struct {
	conn *sql.Conn
	done bool
}

// A single connection is needed so BEGIN/COMMIT apply to the same session.
func (a *Applier) begin(ctx context.Context) (*tx, error) {
	conn, err := a.DB.Conn(ctx)
	if err != nil {
		return nil, fmt.Errorf("getting admin connection: %w", err)
	}
	t := &tx{conn: conn}
	if err := t.exec(ctx, "BEGIN"); err != nil {
		_ = conn.Close()
		return nil, err
	}
	return t, nil
}

func (t *tx) exec(ctx context.Context, q string, args ...any) error {
	if _, err := t.conn.ExecContext(ctx, q, args...); err != nil {
		return fmt.Errorf("executing %q: %w", q, err)
	}
	return nil
}

func (t *tx) commit(ctx context.Context) error {
	if err := t.exec(ctx, "COMMIT"); err != nil {
		return err
	}
	t.done = true
	return nil
}

// rollback is deferred; it is a no-op after a successful commit.
func (t *tx) rollback() {
	if !t.done {
		_, _ = t.conn.ExecContext(context.Background(), "ROLLBACK")
	}
	_ = t.conn.Close()
}

func (a *Applier) exec(ctx context.Context, q string) error {
	if _, err := a.DB.ExecContext(ctx, q); err != nil {
		return fmt.Errorf("executing %q: %w", q, err)
	}
	return nil
}

func (a *Applier) load(ctx context.Context, what string) error {
	return a.exec(ctx, "LOAD MYSQL "+what+" TO RUNTIME")
}

// versionQuery reads the ProxySQL version from the read-only admin-version
// variable of the admin interface. SELECT @@version is not relied on: what it
// returns there is not documented as ProxySQL's own version.
const versionQuery = "SELECT variable_value FROM global_variables WHERE variable_name = 'admin-version'"

// Version returns the ProxySQL version, e.g. 3.0.13-613-ge49994f -> 3, 0, 13.
func (a *Applier) Version(ctx context.Context) (major, minor, patch int, err error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	var v string
	if err = a.DB.QueryRowContext(ctx, versionQuery).Scan(&v); err != nil {
		return 0, 0, 0, fmt.Errorf("reading ProxySQL version: %w", err)
	}
	core, _, _ := strings.Cut(strings.TrimPrefix(v, "v"), "-")
	parts := strings.Split(core, ".")
	if len(parts) != 3 {
		return 0, 0, 0, fmt.Errorf("unexpected ProxySQL version %q", v)
	}
	nums := make([]int, 3)
	for i, p := range parts {
		if nums[i], err = strconv.Atoi(p); err != nil {
			return 0, 0, 0, fmt.Errorf("unexpected ProxySQL version %q", v)
		}
	}
	return nums[0], nums[1], nums[2], nil
}

// ApplyServers replaces mysql_servers with the given routing table.
func (a *Applier) ApplyServers(ctx context.Context, servers []v1alpha1.PoolerServer) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	ids := map[string]int{
		v1alpha1.PoolerHostgroupWriter:      hostgroupWriter,
		v1alpha1.PoolerHostgroupSplitReader: hostgroupSplitReader,
		v1alpha1.PoolerHostgroupReplica:     hostgroupReplica,
	}
	for _, s := range servers {
		if _, ok := ids[s.Hostgroup]; !ok {
			return fmt.Errorf("unknown hostgroup %q for instance %q", s.Hostgroup, s.Instance)
		}
	}
	t, err := a.begin(ctx)
	if err != nil {
		return err
	}
	defer t.rollback()
	if err := t.exec(ctx, "DELETE FROM mysql_servers"); err != nil {
		return err
	}
	for _, s := range servers {
		if err := t.exec(ctx,
			"INSERT INTO mysql_servers (hostgroup_id, hostname, port, status, weight, use_ssl) VALUES (?, ?, ?, ?, ?, 1)",
			ids[s.Hostgroup], s.Host, s.Port, s.State, s.Weight); err != nil {
			return err
		}
	}
	if err := t.commit(ctx); err != nil {
		return err
	}
	return a.load(ctx, "SERVERS")
}

// ApplyUsers reconciles mysql_users with the given accounts and returns the
// number of rows inserted, updated or deleted. A row whose hash and use_ssl
// already match is left alone: rewriting it would drop ProxySQL's cached
// clear-text password and force clients back to a TLS first login.
func (a *Applier) ApplyUsers(ctx context.Context, users []user.PoolerUser) (changed int, err error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	rows, err := a.DB.QueryContext(ctx, "SELECT username, HEX(password), use_ssl FROM mysql_users")
	if err != nil {
		return 0, fmt.Errorf("reading mysql_users: %w", err)
	}
	type row struct {
		hex string
		ssl bool
	}
	existing := map[string]row{}
	for rows.Next() {
		var name, hex string
		var ssl int
		if err := rows.Scan(&name, &hex, &ssl); err != nil {
			_ = rows.Close()
			return 0, fmt.Errorf("scanning mysql_users: %w", err)
		}
		existing[name] = row{strings.ToUpper(hex), ssl != 0}
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return 0, fmt.Errorf("reading mysql_users: %w", err)
	}
	_ = rows.Close()

	b2i := func(b bool) int {
		if b {
			return 1
		}
		return 0
	}
	wanted := map[string]bool{}
	type op struct {
		what string
		user string
		q    string
		args []any
	}
	var ops []op
	for _, u := range users {
		wanted[u.Name] = true
		h := strings.ToUpper(u.AuthenticationStringHex)
		cur, ok := existing[u.Name]
		switch {
		case !ok:
			ops = append(ops, op{"add", u.Name, "INSERT INTO mysql_users (username, password, default_hostgroup, " +
				"transaction_persistent, use_ssl, active) VALUES (?, UNHEX(?), 10, 1, ?, 1)",
				[]any{u.Name, h, b2i(u.RequireSSL)}})
		case cur.hex != h || cur.ssl != u.RequireSSL:
			ops = append(ops, op{"update", u.Name,
				"UPDATE mysql_users SET password = UNHEX(?), use_ssl = ?, default_hostgroup = 10, " +
					"transaction_persistent = 1 WHERE username = ?",
				[]any{h, b2i(u.RequireSSL), u.Name}})
		}
	}
	var gone []string
	for name := range existing {
		if !wanted[name] {
			gone = append(gone, name)
		}
	}
	sort.Strings(gone)
	for _, name := range gone {
		ops = append(ops, op{"remove", name, "DELETE FROM mysql_users WHERE username = ?", []any{name}})
	}
	if len(ops) == 0 {
		if a.usersDirty {
			if err := a.load(ctx, "USERS"); err != nil {
				return 0, err
			}
			a.usersDirty = false
		}
		return 0, nil
	}

	t, err := a.begin(ctx)
	if err != nil {
		return 0, err
	}
	defer t.rollback()
	for _, o := range ops {
		// The driver error may echo the arguments, the password hash among
		// them, and the caller logs it: report the user only.
		if _, err := t.conn.ExecContext(ctx, o.q, o.args...); err != nil {
			return 0, &userWriteError{what: o.what, user: o.user, err: err}
		}
	}
	a.usersDirty = true
	if err := t.commit(ctx); err != nil {
		return 0, err
	}
	if err := a.load(ctx, "USERS"); err != nil {
		return 0, err
	}
	a.usersDirty = false
	return len(ops), nil
}

// ApplyVariables sets user-supplied ProxySQL variables. Operator-owned
// variables are refused as defence in depth; the webhook rejects them first.
func (a *Applier) ApplyVariables(ctx context.Context, params map[string]string) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	keys := make([]string, 0, len(params))
	for k := range params {
		if v1alpha1.IsPoolerOwnedParameter(k) {
			return fmt.Errorf("variable %q is managed by the operator", k)
		}
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		if err := a.setVariable(ctx, k, params[k], ""); err != nil {
			return err
		}
	}
	return a.load(ctx, "VARIABLES")
}

// SetMonitor configures ProxySQL's monitor module. It is internal to the
// operator and so is not subject to the owned-variable refusal. The password
// is never logged or placed in an error message.
func (a *Applier) SetMonitor(ctx context.Context, enabled bool, username, password string) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	steps := []struct{ name, val string }{
		{"mysql-monitor_enabled", strconv.FormatBool(enabled)},
		{"mysql-monitor_username", username},
		{"mysql-monitor_password", password},
	}
	for _, s := range steps {
		secret := ""
		if s.name == "mysql-monitor_password" {
			secret = password
		}
		if err := a.setVariable(ctx, s.name, s.val, secret); err != nil {
			return err
		}
	}
	return a.load(ctx, "VARIABLES")
}

// setVariable writes one variable; an unknown name affects no row and is an
// error. secret, when set, is scrubbed from any returned error.
func (a *Applier) setVariable(ctx context.Context, name, value, secret string) error {
	res, err := a.DB.ExecContext(ctx,
		"UPDATE global_variables SET variable_value = ? WHERE variable_name = ?", value, name)
	if err != nil {
		return fmt.Errorf("setting %s: %w", name, redact(err, secret))
	}
	if n, err := res.RowsAffected(); err == nil && n == 0 {
		return fmt.Errorf("unknown ProxySQL variable %q", name)
	}
	return nil
}

// redactedError hides a secret in the message while keeping the error chain.
type redactedError struct {
	err    error
	secret string
}

func (e *redactedError) Error() string { return strings.ReplaceAll(e.err.Error(), e.secret, "***") }
func (e *redactedError) Unwrap() error { return e.err }

func redact(err error, secret string) error {
	if secret == "" {
		return err
	}
	return &redactedError{err: err, secret: secret}
}

// SetPaused pauses or resumes ProxySQL's traffic processing.
func (a *Applier) SetPaused(ctx context.Context, paused bool) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if paused {
		return a.exec(ctx, "PROXYSQL PAUSE")
	}
	return a.exec(ctx, "PROXYSQL RESUME")
}

// uptimeQuery reads ProxySQL's uptime in seconds; it restarts from zero when
// the ProxySQL process restarts.
const uptimeQuery = "SELECT Variable_Value FROM stats_mysql_global WHERE Variable_Name = 'ProxySQL_Uptime'"

// Uptime returns ProxySQL's uptime in seconds.
func (a *Applier) Uptime(ctx context.Context) (int64, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	var v string
	if err := a.DB.QueryRowContext(ctx, uptimeQuery).Scan(&v); err != nil {
		return 0, fmt.Errorf("reading ProxySQL uptime: %w", err)
	}
	n, err := strconv.ParseInt(strings.TrimSpace(v), 10, 64)
	if err != nil {
		return 0, fmt.Errorf("unexpected ProxySQL uptime %q", v)
	}
	return n, nil
}

// ReloadTLS makes ProxySQL reload its frontend certificate files from the
// datadir.
func (a *Applier) ReloadTLS(ctx context.Context) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.exec(ctx, "PROXYSQL RELOAD TLS")
}

// userWriteError reports a failed write to mysql_users by user name only. Its
// message never includes the driver error, which may carry the password hash;
// Unwrap still exposes it to errors.Is and errors.As.
type userWriteError struct {
	what string
	user string
	err  error
}

func (e *userWriteError) Error() string {
	return fmt.Sprintf("could not %s pooler user %q in mysql_users", e.what, e.user)
}

func (e *userWriteError) Unwrap() error { return e.err }
