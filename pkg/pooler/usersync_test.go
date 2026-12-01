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
	"time"

	"github.com/DATA-DOG/go-sqlmock"

	"github.com/cnmsql/cnmsql/api/v1alpha1"
	"github.com/cnmsql/cnmsql/pkg/management/mysql/user"
	"github.com/cnmsql/cnmsql/pkg/pooler/admin"
)

type fakeSource struct {
	hosts []string
	resp  *user.PoolerUsersResponse
	err   error
}

func (f *fakeSource) ListPoolerUsers(_ context.Context, host string) (*user.PoolerUsersResponse, error) {
	f.hosts = append(f.hosts, host)
	return f.resp, f.err
}

func newMockApplier(t *testing.T) (*admin.Applier, sqlmock.Sqlmock) {
	t.Helper()
	db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return &admin.Applier{DB: db}, mock
}

func srv(group, instance, state string) v1alpha1.PoolerServer {
	return v1alpha1.PoolerServer{
		Hostgroup: group, Instance: instance, Host: instance + ".ns.svc", Port: 3306, State: state,
	}
}

func expectUsersRead(m sqlmock.Sqlmock) {
	m.ExpectQuery("SELECT username, HEX(password), use_ssl FROM mysql_users").
		WillReturnRows(sqlmock.NewRows([]string{"username", "HEX(password)", "use_ssl"}))
}

func TestSyncUsersPicksWriterThenReader(t *testing.T) {
	ctx := context.Background()
	empty := &user.PoolerUsersResponse{Users: []user.PoolerUser{}}

	t.Run("writer online", func(t *testing.T) {
		a, m := newMockApplier(t)
		expectUsersRead(m)
		src := &fakeSource{resp: empty}
		servers := []v1alpha1.PoolerServer{
			srv(v1alpha1.PoolerHostgroupSplitReader, "c-2", v1alpha1.PoolerServerOnline),
			srv(v1alpha1.PoolerHostgroupWriter, "c-1", v1alpha1.PoolerServerOnline),
		}
		if err := syncUsersOnce(ctx, src, servers, a); err != nil {
			t.Fatal(err)
		}
		if len(src.hosts) != 1 || src.hosts[0] != "c-1.ns.svc" {
			t.Fatalf("hosts %v, want the writer", src.hosts)
		}
		if err := m.ExpectationsWereMet(); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("no writer falls back to the first online reader", func(t *testing.T) {
		a, m := newMockApplier(t)
		expectUsersRead(m)
		src := &fakeSource{resp: empty}
		servers := []v1alpha1.PoolerServer{
			srv(v1alpha1.PoolerHostgroupWriter, "c-1", v1alpha1.PoolerServerOfflineHard),
			srv(v1alpha1.PoolerHostgroupReplica, "c-3", v1alpha1.PoolerServerOfflineSoft),
			srv(v1alpha1.PoolerHostgroupReplica, "c-2", v1alpha1.PoolerServerOnline),
		}
		if err := syncUsersOnce(ctx, src, servers, a); err != nil {
			t.Fatal(err)
		}
		if len(src.hosts) != 1 || src.hosts[0] != "c-2.ns.svc" {
			t.Fatalf("hosts %v, want the online reader", src.hosts)
		}
	})

	t.Run("nothing online keeps the users", func(t *testing.T) {
		a, m := newMockApplier(t)
		src := &fakeSource{resp: empty}
		servers := []v1alpha1.PoolerServer{srv(v1alpha1.PoolerHostgroupWriter, "c-1", v1alpha1.PoolerServerOfflineHard)}
		if err := syncUsersOnce(ctx, src, servers, a); err == nil {
			t.Fatal("expected an error with no online server")
		}
		if len(src.hosts) != 0 {
			t.Fatalf("source called: %v", src.hosts)
		}
		if err := m.ExpectationsWereMet(); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("fetch failure keeps the users", func(t *testing.T) {
		a, m := newMockApplier(t)
		src := &fakeSource{err: errors.New("unreachable")}
		servers := []v1alpha1.PoolerServer{srv(v1alpha1.PoolerHostgroupWriter, "c-1", v1alpha1.PoolerServerOnline)}
		if err := syncUsersOnce(ctx, src, servers, a); err == nil {
			t.Fatal("expected the fetch error")
		}
		if err := m.ExpectationsWereMet(); err != nil {
			t.Fatal(err)
		}
	})
}

type fakeMonitor struct {
	calls int
	last  monitorConfig
	err   error
}

func (f *fakeMonitor) SetMonitor(_ context.Context, enabled bool, username, password string) error {
	f.calls++
	if f.err != nil {
		return f.err
	}
	f.last = monitorConfig{Enabled: enabled, Username: username, Password: password}
	return nil
}

func writeMonitor(t *testing.T, dir, enabled, username, password string) {
	t.Helper()
	for k, v := range map[string]string{"enabled": enabled, "username": username, "password": password} {
		if err := os.WriteFile(filepath.Join(dir, k), []byte(v), 0o600); err != nil {
			t.Fatal(err)
		}
	}
}

func TestMonitorSyncAppliesOnlyChanges(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	writeMonitor(t, dir, "false", "mon", "pw1")
	f := &fakeMonitor{}
	m := &monitorSync{dir: dir}

	if err := m.sync(ctx, f); err != nil || f.calls != 1 || f.last.Enabled {
		t.Fatalf("first sync: calls=%d last=%+v err=%v", f.calls, f.last.Enabled, err)
	}
	if err := m.sync(ctx, f); err != nil || f.calls != 1 {
		t.Fatalf("unchanged sync called SetMonitor: calls=%d err=%v", f.calls, err)
	}
	writeMonitor(t, dir, "true", "mon", "pw1")
	if err := m.sync(ctx, f); err != nil || f.calls != 2 || !f.last.Enabled {
		t.Fatalf("enabled change not applied: calls=%d err=%v", f.calls, err)
	}
	writeMonitor(t, dir, "true", "mon", "pw2")
	f.err = errors.New("admin down")
	if err := m.sync(ctx, f); err == nil {
		t.Fatal("expected the SetMonitor error")
	}
	f.err = nil
	if err := m.sync(ctx, f); err != nil || f.calls != 4 || f.last.Password != "pw2" {
		t.Fatalf("failed call not retried: calls=%d err=%v", f.calls, err)
	}
}

// recordingSync returns results in order (then true) and reports each call.
func recordingSync(results ...bool) (func() bool, <-chan struct{}) {
	calls := make(chan struct{}, 100)
	i := 0
	return func() bool {
		calls <- struct{}{}
		ok := true
		if i < len(results) {
			ok = results[i]
		}
		i++
		return ok
	}, calls
}

func waitCalls(t *testing.T, calls <-chan struct{}, n int) {
	t.Helper()
	deadline := time.After(2 * time.Second)
	for i := range n {
		select {
		case <-calls:
		case <-deadline:
			t.Fatalf("got %d syncs, want %d", i, n)
		}
	}
}

func noMoreCalls(t *testing.T, calls <-chan struct{}, wait time.Duration) {
	t.Helper()
	select {
	case <-calls:
		t.Fatal("unexpected sync")
	case <-time.After(wait):
	}
}

func TestSyncSchedulerRetriesUntilFirstSuccess(t *testing.T) {
	ctx := t.Context()
	sync, calls := recordingSync(false, false, true, false)
	requests := make(chan struct{}, 1)
	go syncScheduler{period: time.Hour, debounce: 50 * time.Millisecond, retry: 10 * time.Millisecond,
		requests: requests, sync: sync}.run(ctx)

	// Start plus two retries, the third succeeds.
	waitCalls(t, calls, 3)
	// A request runs the fourth, which fails: no retry after a success.
	requests <- struct{}{}
	waitCalls(t, calls, 1)
	noMoreCalls(t, calls, 100*time.Millisecond)
}

func TestSyncSchedulerCoalescesRequests(t *testing.T) {
	ctx := t.Context()
	sync, calls := recordingSync()
	requests := make(chan struct{}, 1)
	go syncScheduler{period: time.Hour, debounce: 200 * time.Millisecond, retry: time.Hour,
		requests: requests, sync: sync}.run(ctx)
	waitCalls(t, calls, 1)

	// A burst inside the debounce window gives one sync.
	start := time.Now()
	for range 5 {
		requests <- struct{}{}
		time.Sleep(10 * time.Millisecond)
	}
	waitCalls(t, calls, 1)
	if elapsed := time.Since(start); elapsed < 150*time.Millisecond {
		t.Fatalf("burst synced after %s, before the debounce", elapsed)
	}
	noMoreCalls(t, calls, 300*time.Millisecond)
}

func TestSyncSchedulerRunsEveryPeriod(t *testing.T) {
	ctx := t.Context()
	sync, calls := recordingSync()
	go syncScheduler{period: 30 * time.Millisecond, debounce: time.Hour, retry: time.Hour,
		requests: make(chan struct{}), sync: sync}.run(ctx)
	waitCalls(t, calls, 3)
}
