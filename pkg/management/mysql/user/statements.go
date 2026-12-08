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

// Package user builds and executes the SQL that manages MySQL users and
// databases declaratively. The statement builders here are pure so they can be
// unit-tested without a running server. cnmsql targets Percona Server 8.0/8.4/
// 9.7 only, so the modern syntax (CREATE USER IF NOT EXISTS, ALTER USER ...
// IDENTIFIED BY, REQUIRE X509) is always used; no MySQL 5.x branches exist.
package user

import (
	"fmt"
	"strings"

	"github.com/cnmsql/cnmsql/pkg/engine"
)

// RequireTLS values accepted on managed roles and reported in UserInfo.
const (
	requireNone = "none"
	requireSSL  = "ssl"
	requireX509 = "x509"
)

// Dialect captures the flavor-specific differences in user-management SQL.
//
// MariaDB does not support REVOKE IF EXISTS (that clause is MySQL 8.0.16+), and
// it has no partial_revokes: a schema-scoped revoke that narrows a broader
// (global) grant cannot be expressed. See revokeStatements and Manager.AlterUser
// for how each is handled.
type Dialect struct {
	// RevokeIfExists is true when the server accepts "REVOKE IF EXISTS" (MySQL
	// 8.0.16+). MariaDB sets it false: the builder emits a plain REVOKE, and the
	// Manager tolerates "non-existing grant" errors to stay idempotent.
	RevokeIfExists bool

	// AccountLockedExpr is the SQL boolean expression that is true for a
	// locked account in PoolerUsersQuery. mysql.user is aliased as u and, when
	// AccountLockedJoin is set, mysql.global_priv as gp.
	AccountLockedExpr string
	// AccountLockedJoin is an optional JOIN clause that makes the columns used
	// by AccountLockedExpr available.
	AccountLockedJoin string
}

// MySQLDialect is the default dialect: full MySQL 8.0+ user-management syntax.
var MySQLDialect = Dialect{
	RevokeIfExists:    true,
	AccountLockedExpr: "u.account_locked = 'Y'",
}

// MariaDBDialect drops MySQL-only syntax REVOKE cannot use on MariaDB.
//
// MariaDB (10.4+) keeps the lock flag in the JSON column of mysql.global_priv;
// the mysql.user view has no account_locked column.
var MariaDBDialect = Dialect{
	RevokeIfExists:    false,
	AccountLockedExpr: "JSON_VALUE(gp.Priv, '$.account_locked') = 'true'",
	AccountLockedJoin: "JOIN mysql.global_priv gp ON gp.User = u.User AND gp.Host = u.Host",
}

// reservedUsers are the operator- and server-owned accounts that must never be
// created, altered or dropped through the declarative/control API. They mirror
// the account names the operator provisions during bootstrap (see
// internal/controller constants and instance/bootstrap.go); touching them would
// break the control plane, replication, backups or monitoring.
//
// cnmsql_dump is deliberately absent: the operator provisions it through this
// same API (see internal/controller/cluster_dump_account.go). Tenant-supplied
// names are kept off the whole cnmsql_ prefix at the CR layer instead, by
// v1alpha1.IsReservedRoleName and the InlineUser.Name CEL rule.
var reservedUsers = map[string]struct{}{
	"cnmsql_control": {},
	"cnmsql_repl":    {},
	"cnmsql_backup":  {},
	"cnmsql_metrics": {},
	"root":           {},
}

// IsReservedUser reports whether name is an operator/server-managed account that
// the user-management API must refuse to mutate. The internal mysql.* accounts
// (mysql.sys, mysql.session, mysql.infoschema) are covered by the prefix check.
func IsReservedUser(name string) bool {
	if strings.HasPrefix(name, "mysql.") {
		return true
	}
	_, ok := reservedUsers[name]
	return ok
}

// reservedDatabases are the MySQL system schemas that must never be dropped.
var reservedDatabases = map[string]struct{}{
	"mysql":              {},
	"information_schema": {},
	"performance_schema": {},
	"sys":                {},
}

// IsReservedDatabase reports whether name is a MySQL system schema that the
// database-management API must refuse to drop.
func IsReservedDatabase(name string) bool {
	_, ok := reservedDatabases[strings.ToLower(name)]
	return ok
}

// CreateUserRequest describes the desired state of a MySQL user to create.
type CreateUserRequest struct {
	Name                  string      `json:"name"`
	Host                  string      `json:"host"`
	Password              string      `json:"password"`
	Superuser             bool        `json:"superuser"`
	MaxUserConnections    int32       `json:"maxUserConnections"`
	MaxQueriesPerHour     int32       `json:"maxQueriesPerHour"`
	MaxUpdatesPerHour     int32       `json:"maxUpdatesPerHour"`
	MaxConnectionsPerHour int32       `json:"maxConnectionsPerHour"`
	RequireTLS            string      `json:"requireTLS"`
	Privileges            []Privilege `json:"privileges,omitempty"`
	// Revokes are applied after Privileges, in order. They carve specific targets
	// (typically system schemas such as mysql.*) out of a broader grant so a
	// cross-database admin cannot modify the grant tables. Schema-level revokes
	// that exceed the account's database grants require partial_revokes=ON.
	Revokes []Privilege `json:"revokes,omitempty"`
}

// AlterUserRequest describes a mutation of an existing user. Nil fields are left
// untouched; non-nil fields are applied.
type AlterUserRequest struct {
	Name                  string       `json:"name"`
	Host                  string       `json:"host"`
	Password              *string      `json:"password,omitempty"`
	Superuser             *bool        `json:"superuser,omitempty"`
	MaxUserConnections    *int32       `json:"maxUserConnections,omitempty"`
	MaxQueriesPerHour     *int32       `json:"maxQueriesPerHour,omitempty"`
	MaxUpdatesPerHour     *int32       `json:"maxUpdatesPerHour,omitempty"`
	MaxConnectionsPerHour *int32       `json:"maxConnectionsPerHour,omitempty"`
	RequireTLS            *string      `json:"requireTLS,omitempty"`
	Privileges            *[]Privilege `json:"privileges,omitempty"`
	// Revokes, when non-nil, are applied after Privileges (in order). A nil value
	// leaves existing revocations untouched.
	Revokes *[]Privilege `json:"revokes,omitempty"`
}

// DropUserRequest identifies a user to remove.
type DropUserRequest struct {
	Name string `json:"name"`
	Host string `json:"host"`
}

// Privilege is a grant of one or more privileges on a target.
type Privilege struct {
	// Privileges is the grant list (SELECT, INSERT, ALL, ...).
	Privileges []string `json:"privileges"`
	// On is the target (e.g. "*.*", "mydb.*"). Defaults to "*.*".
	On string `json:"on,omitempty"`
}

// UserInfo is the observed state of a user, used by the operator to diff
// against the desired managed-role spec.
type UserInfo struct {
	Name                  string   `json:"name"`
	Host                  string   `json:"host"`
	MaxUserConnections    int32    `json:"maxUserConnections"`
	MaxQueriesPerHour     int32    `json:"maxQueriesPerHour"`
	MaxUpdatesPerHour     int32    `json:"maxUpdatesPerHour"`
	MaxConnectionsPerHour int32    `json:"maxConnectionsPerHour"`
	RequireTLS            string   `json:"requireTLS"`
	Grants                []string `json:"grants"`
}

// ListUsersResponse is the JSON body returned by GET /user/list.
type ListUsersResponse struct {
	Users []UserInfo `json:"users"`
}

// CreateDatabaseRequest describes a schema to create.
type CreateDatabaseRequest struct {
	Name         string `json:"name"`
	CharacterSet string `json:"characterSet,omitempty"`
	Collation    string `json:"collation,omitempty"`
}

// DropDatabaseRequest identifies a schema to drop.
type DropDatabaseRequest struct {
	Name string `json:"name"`
}

// ListDatabasesResponse is the JSON body returned by GET /database/list.
type ListDatabasesResponse struct {
	Databases []string `json:"databases"`
}

// account renders the 'name'@'host' clause, defaulting the host to '%'.
func account(name, host string) string {
	if host == "" {
		host = "%"
	}
	return quote(name) + "@" + quote(host)
}

// requireClause maps a RequireTLS value to its REQUIRE clause. An empty or
// unknown value yields REQUIRE NONE.
func requireClause(requireTLS string) (string, error) {
	switch strings.ToLower(requireTLS) {
	case "", requireNone:
		return "REQUIRE NONE", nil
	case requireSSL:
		return "REQUIRE SSL", nil
	case requireX509:
		return "REQUIRE X509", nil
	default:
		return "", fmt.Errorf("invalid requireTLS value %q", requireTLS)
	}
}

// resourceOptions renders the WITH MAX_* clause from the four resource limits. A
// zero value means "no limit" and is rendered as 0, matching MySQL semantics.
func resourceOptions(maxUserConns, maxQueries, maxUpdates, maxConnsPerHour int32) string {
	return fmt.Sprintf(
		"WITH MAX_QUERIES_PER_HOUR %d MAX_UPDATES_PER_HOUR %d MAX_CONNECTIONS_PER_HOUR %d MAX_USER_CONNECTIONS %d",
		maxQueries, maxUpdates, maxConnsPerHour, maxUserConns,
	)
}

// grantStatements builds GRANT statements for a privilege list against an
// account. A superuser grant supersedes any explicit privileges.
func grantStatements(name, host string, superuser bool, privileges []Privilege) ([]string, error) {
	acct := account(name, host)
	if superuser {
		return []string{fmt.Sprintf("GRANT ALL PRIVILEGES ON *.* TO %s WITH GRANT OPTION", acct)}, nil
	}
	var stmts []string
	for _, p := range privileges {
		if len(p.Privileges) == 0 {
			return nil, fmt.Errorf("privilege entry has no privileges")
		}
		privs, on, err := privilegeClause(p)
		if err != nil {
			return nil, err
		}
		stmts = append(stmts, fmt.Sprintf("GRANT %s ON %s TO %s", privs, on, acct))
	}
	return stmts, nil
}

// privilegeClause renders a privilege entry's list and target for GRANT or
// REVOKE. Each name must be a single privilege and the target a plain *.*,
// db.* or db.table, rendered quoted, so neither can add a clause to the
// statement whatever the caller validated. An empty target means *.*.
func privilegeClause(p Privilege) (string, string, error) {
	names := make([]string, 0, len(p.Privileges))
	for _, name := range p.Privileges {
		n, err := engine.NormalizePrivilegeName(name)
		if err != nil {
			return "", "", err
		}
		names = append(names, n)
	}
	on := p.On
	if on == "" {
		on = engine.GlobalGrantTarget
	}
	target, err := engine.ParseGrantTarget(on)
	if err != nil {
		return "", "", err
	}
	return strings.Join(names, ", "), target.SQL(), nil
}

// revokeStatements builds REVOKE statements for a privilege list against an
// account. They carve specific targets (typically system schemas such as
// mysql.*) out of a broader grant.
//
// On MySQL the builder emits REVOKE IF EXISTS (8.0.16+): schema-level revokes
// that exceed the account's database grants require partial_revokes=ON, and IF
// EXISTS keeps re-application idempotent. MariaDB has neither IF EXISTS on
// REVOKE nor partial_revokes, so the builder emits a plain REVOKE and the
// Manager tolerates "non-existing grant" errors for idempotency; a revoke that
// narrows a global grant is not enforceable there.
func revokeStatements(name, host string, revokes []Privilege, d Dialect) ([]string, error) {
	if len(revokes) == 0 {
		return nil, nil
	}
	verb := "REVOKE "
	if d.RevokeIfExists {
		verb = "REVOKE IF EXISTS "
	}
	acct := account(name, host)
	stmts := make([]string, 0, len(revokes))
	for _, p := range revokes {
		if len(p.Privileges) == 0 {
			return nil, fmt.Errorf("revoke entry has no privileges")
		}
		privs, on, err := privilegeClause(p)
		if err != nil {
			return nil, err
		}
		stmts = append(stmts, fmt.Sprintf("%s%s ON %s FROM %s", verb, privs, on, acct))
	}
	return stmts, nil
}

// CreateUserStatements builds the CREATE USER statement followed by any GRANT
// then REVOKE statements, using MySQL syntax. It is retained for callers that do
// not thread a dialect (and for byte-identical MySQL tests); MariaDB callers use
// CreateUserStatementsWithDialect.
func CreateUserStatements(req CreateUserRequest) ([]string, error) {
	return CreateUserStatementsWithDialect(req, MySQLDialect)
}

// CreateUserStatementsWithDialect builds the CREATE USER statement followed by
// any GRANT statements, then any REVOKE statements (applied after the grants so
// a system-schema carve-out survives a broad grant), in the dialect's syntax.
func CreateUserStatementsWithDialect(req CreateUserRequest, d Dialect) ([]string, error) {
	require, err := requireClause(req.RequireTLS)
	if err != nil {
		return nil, err
	}
	create := fmt.Sprintf("CREATE USER IF NOT EXISTS %s IDENTIFIED BY %s %s %s",
		account(req.Name, req.Host), quote(req.Password), require,
		resourceOptions(req.MaxUserConnections, req.MaxQueriesPerHour, req.MaxUpdatesPerHour, req.MaxConnectionsPerHour))

	grants, err := grantStatements(req.Name, req.Host, req.Superuser, req.Privileges)
	if err != nil {
		return nil, err
	}
	revokes, err := revokeStatements(req.Name, req.Host, req.Revokes, d)
	if err != nil {
		return nil, err
	}
	stmts := make([]string, 0, 1+len(grants)+len(revokes))
	stmts = append(stmts, create)
	stmts = append(stmts, grants...)
	return append(stmts, revokes...), nil
}

// AlterUserStatements builds the ALTER USER statements (and GRANT statements for
// privilege changes) for the non-nil fields of the request, using MySQL syntax.
// MariaDB callers use AlterUserStatementsWithDialect.
func AlterUserStatements(req AlterUserRequest) ([]string, error) {
	return AlterUserStatementsWithDialect(req, MySQLDialect)
}

// AlterUserStatementsWithDialect builds the ALTER USER statements (and GRANT
// statements for privilege changes) for the non-nil fields of the request, in
// the dialect's syntax.
func AlterUserStatementsWithDialect(req AlterUserRequest, d Dialect) ([]string, error) {
	acct := account(req.Name, req.Host)
	var stmts []string

	// Build a single ALTER USER for the attributes that fit on it.
	var clauses []string
	if req.Password != nil {
		clauses = append(clauses, "IDENTIFIED BY "+quote(*req.Password))
	}
	if req.RequireTLS != nil {
		require, err := requireClause(*req.RequireTLS)
		if err != nil {
			return nil, err
		}
		clauses = append(clauses, require)
	}
	if req.MaxUserConnections != nil || req.MaxQueriesPerHour != nil ||
		req.MaxUpdatesPerHour != nil || req.MaxConnectionsPerHour != nil {
		var res []string
		if req.MaxQueriesPerHour != nil {
			res = append(res, fmt.Sprintf("MAX_QUERIES_PER_HOUR %d", *req.MaxQueriesPerHour))
		}
		if req.MaxUpdatesPerHour != nil {
			res = append(res, fmt.Sprintf("MAX_UPDATES_PER_HOUR %d", *req.MaxUpdatesPerHour))
		}
		if req.MaxConnectionsPerHour != nil {
			res = append(res, fmt.Sprintf("MAX_CONNECTIONS_PER_HOUR %d", *req.MaxConnectionsPerHour))
		}
		if req.MaxUserConnections != nil {
			res = append(res, fmt.Sprintf("MAX_USER_CONNECTIONS %d", *req.MaxUserConnections))
		}
		clauses = append(clauses, "WITH "+strings.Join(res, " "))
	}
	if len(clauses) > 0 {
		stmts = append(stmts, fmt.Sprintf("ALTER USER %s %s", acct, strings.Join(clauses, " ")))
	}

	if req.Privileges != nil {
		superuser := req.Superuser != nil && *req.Superuser
		grants, err := grantStatements(req.Name, req.Host, superuser, *req.Privileges)
		if err != nil {
			return nil, err
		}
		stmts = append(stmts, grants...)
	} else if req.Superuser != nil && *req.Superuser {
		stmts = append(stmts, fmt.Sprintf("GRANT ALL PRIVILEGES ON *.* TO %s WITH GRANT OPTION", acct))
	}

	// Revokes are applied after grants so a system-schema carve-out is not
	// re-widened by a grant re-applied in the same request.
	if req.Revokes != nil {
		revokes, err := revokeStatements(req.Name, req.Host, *req.Revokes, d)
		if err != nil {
			return nil, err
		}
		stmts = append(stmts, revokes...)
	}

	return stmts, nil
}

// DropUserStatement builds DROP USER IF EXISTS for the account.
func DropUserStatement(name, host string) string {
	return "DROP USER IF EXISTS " + account(name, host)
}

// CreateDatabaseStatement builds CREATE DATABASE IF NOT EXISTS with optional
// charset/collation.
func CreateDatabaseStatement(req CreateDatabaseRequest) string {
	stmt := "CREATE DATABASE IF NOT EXISTS " + quoteIdent(req.Name)
	if req.CharacterSet != "" {
		stmt += " CHARACTER SET " + quoteIdent(req.CharacterSet)
	}
	if req.Collation != "" {
		stmt += " COLLATE " + quoteIdent(req.Collation)
	}
	return stmt
}

// DropDatabaseStatement builds DROP DATABASE IF EXISTS.
func DropDatabaseStatement(name string) string {
	return "DROP DATABASE IF EXISTS " + quoteIdent(name)
}

// DatabaseExistsQuery returns a single row when the schema named by its one
// placeholder exists.
func DatabaseExistsQuery() string {
	return "SELECT 1 FROM information_schema.schemata WHERE schema_name = ?"
}

// ListDatabasesQuery returns user schemas, excluding the MySQL system schemas.
func ListDatabasesQuery() string {
	return "SELECT schema_name FROM information_schema.schemata " +
		"WHERE schema_name NOT IN ('mysql', 'information_schema', 'performance_schema', 'sys') " +
		"ORDER BY schema_name"
}

// ListUsersQuery returns the user accounts and their resource limits and TLS
// requirement from mysql.user, excluding reserved system accounts.
func ListUsersQuery() string {
	return "SELECT User, Host, max_user_connections, max_questions, max_updates, " +
		"max_connections, ssl_type FROM mysql.user " +
		"WHERE User NOT LIKE 'mysql.%' AND User <> 'root' " +
		"AND User NOT IN ('cnmsql_control', 'cnmsql_repl', " +
		"'cnmsql_backup', 'cnmsql_metrics') " +
		"ORDER BY User, Host"
}

// PoolerUsersQuery returns every account with its plugin, hex-encoded
// authentication string, TLS requirement and lock state. Reserved accounts are
// filtered by the caller. Without a dialect lock expression the MySQL one is
// used.
func PoolerUsersQuery(d Dialect) string {
	locked := d.AccountLockedExpr
	if locked == "" {
		locked = MySQLDialect.AccountLockedExpr
	}
	return "SELECT u.User, u.Host, u.plugin, HEX(u.authentication_string), u.ssl_type, " +
		"COALESCE(" + locked + ", 0) FROM mysql.user u " + d.AccountLockedJoin +
		" ORDER BY u.User, u.Host"
}

// ShowGrantsQuery returns SHOW GRANTS for the account.
func ShowGrantsQuery(name, host string) string {
	return "SHOW GRANTS FOR " + account(name, host)
}

// quote single-quotes a string literal, escaping backslashes and doubling
// single quotes. A doubled quote never ends the literal, so the result stays a
// single literal even when sql_mode has NO_BACKSLASH_ESCAPES.
func quote(s string) string {
	s = strings.ReplaceAll(s, `\`, `\\`)
	s = strings.ReplaceAll(s, `'`, `''`)
	return "'" + s + "'"
}

// quoteIdent backtick-quotes a SQL identifier, escaping embedded backticks.
func quoteIdent(s string) string {
	return "`" + strings.ReplaceAll(s, "`", "``") + "`"
}
