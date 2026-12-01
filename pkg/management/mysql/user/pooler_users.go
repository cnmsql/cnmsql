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

package user

import (
	"context"
	"database/sql"
	"fmt"
	"strings"

	apiv1alpha1 "github.com/cnmsql/cnmsql/api/v1alpha1"
)

// PoolerUser is an account a pooler can proxy. The authentication string is
// returned hex-encoded because it carries binary salt bytes.
type PoolerUser struct {
	Name   string `json:"name"`
	Plugin string `json:"plugin"`
	// AuthenticationStringHex is the upper-case HEX(authentication_string).
	AuthenticationStringHex string `json:"authenticationStringHex"`
	// RequireSSL is true for accounts with REQUIRE SSL (ssl_type ANY).
	RequireSSL bool `json:"requireSSL"`
}

// PoolerSkippedUser is an account that a pooler cannot proxy, with the reason.
type PoolerSkippedUser struct {
	Name   string `json:"name"`
	Host   string `json:"host"`
	Reason string `json:"reason"`
}

// PoolerUsersResponse is the JSON body returned by GET /pooler/users. It
// carries password hashes and must never be logged.
type PoolerUsersResponse struct {
	Users   []PoolerUser        `json:"users"`
	Skipped []PoolerSkippedUser `json:"skipped"`
}

// ListPoolerUsers lists the accounts a pooler can proxy and those it must skip.
// Operator-owned and system accounts appear in neither list. A skipped account
// gets the first matching reason: plugin, host, certificate, locked.
func (m *Manager) ListPoolerUsers(ctx context.Context) (*PoolerUsersResponse, error) {
	rows, err := m.conn.QueryContext(ctx, PoolerUsersQuery(m.dialect))
	if err != nil {
		return nil, fmt.Errorf("listing pooler users: %w", err)
	}
	defer func() {
		_ = rows.Close()
	}()

	resp := &PoolerUsersResponse{Users: []PoolerUser{}, Skipped: []PoolerSkippedUser{}}
	for rows.Next() {
		var (
			name, host, sslType string
			plugin, hash        sql.NullString
			locked              bool
		)
		if err := rows.Scan(&name, &host, &plugin, &hash, &sslType, &locked); err != nil {
			return nil, fmt.Errorf("scanning pooler user row: %w", err)
		}
		// Operator accounts (cnmsql_*, including cnmsql_dump and the pooler
		// monitor) and system accounts are never proxied nor reported.
		if IsReservedUser(name) || apiv1alpha1.IsReservedRoleName(name) {
			continue
		}
		skip := func(reason string) {
			resp.Skipped = append(resp.Skipped, PoolerSkippedUser{Name: name, Host: host, Reason: reason})
		}
		switch {
		case !isProxiablePlugin(plugin.String):
			skip(apiv1alpha1.PoolerSkipUnsupportedPlugin)
		case host != "%":
			skip(apiv1alpha1.PoolerSkipHostNotWildcard)
		case sslType != "" && !strings.EqualFold(sslType, "ANY"):
			skip(apiv1alpha1.PoolerSkipCertificateRequired)
		case locked:
			skip(apiv1alpha1.PoolerSkipLocked)
		default:
			resp.Users = append(resp.Users, PoolerUser{
				Name:                    name,
				Plugin:                  plugin.String,
				AuthenticationStringHex: strings.ToUpper(hash.String),
				RequireSSL:              strings.EqualFold(sslType, "ANY"),
			})
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("listing pooler users: %w", err)
	}
	return resp, nil
}

func isProxiablePlugin(plugin string) bool {
	return plugin == "caching_sha2_password" || plugin == "mysql_native_password"
}
