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
	"reflect"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
)

var poolerCols = []string{"User", "Host", "plugin", "hex", "ssl_type", "locked"}

func TestListPoolerUsersFiltersAndClassifies(t *testing.T) {
	m, mock := newManager(t)
	const csha, native = "caching_sha2_password", "mysql_native_password"
	rows := sqlmock.NewRows(poolerCols).
		AddRow("app", "%", csha, "AABB", "", false).
		AddRow("app2", "10.%", csha, "CC", "", false).
		AddRow("sock", "%", "auth_socket", nil, "", false).
		AddRow("locked", "%", csha, "DD", "", true).
		AddRow("x509", "%", csha, "EE", "X509", false).
		AddRow("subj", "%", csha, "FF", "SPECIFIED", false).
		AddRow("tlsuser", "%", csha, "01", "ANY", false).
		AddRow("root", "%", csha, "02", "", false).
		AddRow("cnmsql_dump", "%", csha, "03", "", false).
		AddRow("cnmsql_pooler_monitor", "%", csha, "04", "", false).
		AddRow("mysql.sys", "localhost", csha, "05", "", false).
		AddRow("legacy", "%", native, "06", "", false)
	mock.ExpectQuery("FROM mysql.user").WillReturnRows(rows)

	resp, err := m.ListPoolerUsers(context.Background())
	if err != nil {
		t.Fatalf("ListPoolerUsers: %v", err)
	}
	wantUsers := []PoolerUser{
		{Name: "app", Plugin: csha, AuthenticationStringHex: "AABB"},
		{Name: "tlsuser", Plugin: csha, AuthenticationStringHex: "01", RequireSSL: true},
		{Name: "legacy", Plugin: native, AuthenticationStringHex: "06"},
	}
	if !reflect.DeepEqual(resp.Users, wantUsers) {
		t.Errorf("users = %+v, want %+v", resp.Users, wantUsers)
	}
	wantSkipped := []PoolerSkippedUser{
		{Name: "app2", Host: "10.%", Reason: "HostNotWildcard"},
		{Name: "sock", Host: "%", Reason: "UnsupportedPlugin"},
		{Name: "locked", Host: "%", Reason: "Locked"},
		{Name: "x509", Host: "%", Reason: "CertificateRequired"},
		{Name: "subj", Host: "%", Reason: "CertificateRequired"},
	}
	if !reflect.DeepEqual(resp.Skipped, wantSkipped) {
		t.Errorf("skipped = %+v, want %+v", resp.Skipped, wantSkipped)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Error(err)
	}
}

func TestListPoolerUsersSkipOrder(t *testing.T) {
	m, mock := newManager(t)
	// Plugin wins over host, host over certificate, certificate over locked.
	rows := sqlmock.NewRows(poolerCols).
		AddRow("a", "h", "auth_socket", nil, "X509", true).
		AddRow("b", "h", "caching_sha2_password", "AA", "X509", true).
		AddRow("c", "%", "caching_sha2_password", "AA", "X509", true)
	mock.ExpectQuery("FROM mysql.user").WillReturnRows(rows)
	resp, err := m.ListPoolerUsers(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	got := make([]string, 0, len(resp.Skipped))
	for _, s := range resp.Skipped {
		got = append(got, s.Reason)
	}
	want := []string{"UnsupportedPlugin", "HostNotWildcard", "CertificateRequired"}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("reasons = %v, want %v", got, want)
	}
	if resp.Users == nil || resp.Skipped == nil {
		t.Error("slices must be non-nil so JSON renders [] not null")
	}
}

func TestListPoolerUsersMariaDBQueryUsesGlobalPriv(t *testing.T) {
	m, mock := newManager(t)
	m.dialect = MariaDBDialect
	mock.ExpectQuery("mysql.global_priv").WillReturnRows(sqlmock.NewRows(poolerCols).
		AddRow("app", "%", "mysql_native_password", "AA", "", false).
		AddRow("ed", "%", "ed25519", "BB", "", false).
		AddRow("us", "%", "unix_socket", nil, "", false))
	resp, err := m.ListPoolerUsers(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(resp.Users) != 1 || len(resp.Skipped) != 2 {
		t.Errorf("users=%+v skipped=%+v", resp.Users, resp.Skipped)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Error(err)
	}
}
