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

package binlog

import (
	"context"
	"database/sql"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/go-logr/logr"
)

func TestLoopTickArchivesWhenPrimary(t *testing.T) {
	t.Parallel()
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()

	// Writable (super_read_only OFF) → primary.
	mock.ExpectQuery("super_read_only").WillReturnRows(
		sqlmock.NewRows([]string{"v"}).AddRow("0"))
	mock.ExpectQuery("SHOW BINARY LOGS").WillReturnRows(
		sqlmock.NewRows([]string{"Log_name", "File_size"}).
			AddRow("binlog.000001", "500").
			AddRow("binlog.000002", "120"))

	dir := t.TempDir()
	writeBinlog(t, dir, "binlog.000001", "data")
	writeBinlog(t, dir, "binlog.000002", "active")
	store := newMemStore()
	arch := newTestArchiver(t, store, dir, staticScan(map[string]string{"binlog.000001": testUUID + ":1-3"}))

	loop := NewLoop(LoopOptions{Reader: NewReader(db), Archiver: arch, Logger: logr.Discard()})
	var lastFlush time.Time
	var lastSize int64
	loop.tick(context.Background(), &lastFlush, &lastSize)

	state := loop.State()
	if !state.Active {
		t.Fatal("loop should be active on primary")
	}
	if state.LastArchivedBinlog != "binlog.000001" {
		t.Fatalf("frontier = %q", state.LastArchivedBinlog)
	}
	if state.LastError != "" {
		t.Fatalf("unexpected error: %q", state.LastError)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
}

func TestLoopTickSkipsWhenReplica(t *testing.T) {
	t.Parallel()
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()

	// super_read_only ON → replica, archiving must not run (no SHOW BINARY LOGS).
	mock.ExpectQuery("super_read_only").WillReturnRows(
		sqlmock.NewRows([]string{"v"}).AddRow("1"))

	dir := t.TempDir()
	store := newMemStore()
	arch := newTestArchiver(t, store, dir, staticScan(nil))
	loop := NewLoop(LoopOptions{Reader: NewReader(db), Archiver: arch, Logger: logr.Discard()})
	loop.mu.Lock()
	loop.state.Active = true
	loop.mu.Unlock()

	var lastFlush time.Time
	var lastSize int64
	loop.tick(context.Background(), &lastFlush, &lastSize)

	if loop.State().Active {
		t.Fatal("loop should be inactive on a replica")
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
}

// fakeProbe is a ReplicationProbe with a canned answer.
type fakeProbe struct {
	streaming bool
	err       error
}

func (p fakeProbe) Streaming(context.Context) (bool, error) { return p.streaming, p.err }

// The three files a demoted former primary holds: one it shipped while it was
// writable, the closed tail its crash stranded, and the log mysqld opened on
// restart (which no non-writable server may ever archive).
const (
	shippedLog  = "binlog.000001"
	strandedLog = "binlog.000002"
	activeLog3  = "binlog.000003"
)

// drainFixture builds that former primary: it archived shippedLog while it was
// writable, so it owns a segment, then died holding strandedLog.
func drainFixture(t *testing.T) (*sql.DB, sqlmock.Sqlmock, *Archiver, *memStore) {
	t.Helper()
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })

	dir := t.TempDir()
	writeBinlog(t, dir, shippedLog, "shipped")
	writeBinlog(t, dir, strandedLog, "stranded")
	writeBinlog(t, dir, activeLog3, "active")
	store := newMemStore()
	arch := newTestArchiver(t, store, dir, staticScan(map[string]string{
		shippedLog:  testUUID + ":1-3",
		strandedLog: testUUID + ":4-9",
	}))

	// Seed the segment: archive shippedLog as the primary once, so the instance
	// owns an archive identity when it is later demoted.
	seed := MarkActive([]BinaryLog{{Name: shippedLog}, {Name: strandedLog}})
	if _, err := arch.ArchivePending(context.Background(), seed); err != nil {
		t.Fatal(err)
	}
	return db, mock, arch, store
}

// archivedNames lists the binlog basenames present in the store.
func archivedNames(store *memStore) []string {
	var out []string
	for key := range store.objects {
		if base := filepath.Base(key); strings.HasPrefix(base, "binlog.") &&
			!strings.HasSuffix(base, ".json") {
			out = append(out, base)
		}
	}
	sort.Strings(out)
	return out
}

// expectDemotedWithLogs primes a read-only server that reports all three files.
func expectDemotedWithLogs(mock sqlmock.Sqlmock) {
	mock.ExpectQuery("super_read_only").WillReturnRows(
		sqlmock.NewRows([]string{"v"}).AddRow("1"))
	mock.ExpectQuery("SHOW BINARY LOGS").WillReturnRows(
		sqlmock.NewRows([]string{"Log_name", "File_size"}).
			AddRow(shippedLog, "500").
			AddRow(strandedLog, "300").
			AddRow(activeLog3, "120"))
}

// On MySQL only the writable primary archives (design 041): a demoted primary
// that replicates, owns a segment and holds a canonical stranded tail does not
// even list its binary logs.
func TestLoopDoesNotDrainOnMySQL(t *testing.T) {
	t.Parallel()
	db, mock, arch, store := drainFixture(t)
	mock.ExpectQuery("super_read_only").WillReturnRows(
		sqlmock.NewRows([]string{"v"}).AddRow("1"))
	writes := len(store.objects)

	loop := NewLoop(LoopOptions{
		Reader: NewReader(db), Archiver: arch, Logger: logr.Discard(),
		Replication: fakeProbe{streaming: true},
		Cluster:     &fakeView{primary: "demo-2", position: testUUID + ":1-9", known: true},
		Instance:    "demo-1",
	})
	var lastFlush time.Time
	var lastSize int64
	loop.tick(context.Background(), &lastFlush, &lastSize)

	if state := loop.State(); state.Active || state.LastError != "" || state.PendingFiles != 0 {
		t.Fatalf("state = %+v, want an idle replica", state)
	}
	if got, want := archivedNames(store), []string{shippedLog}; !slices.Equal(got, want) || len(store.objects) != writes {
		t.Fatalf("archived %v (%d objects, was %d), want nothing new", got, len(store.objects), writes)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
}

// A demoted MariaDB primary whose source accepted its GTID position is proven
// to be an ancestor of the surviving timeline, so the tail it stranded is
// shipped. Without this the transactions in that tail exist only on its PVC,
// and a recovery spanning them fails against a hole no segment can bridge.
func TestLoopDrainsStrandedTailWhenReplicating(t *testing.T) {
	t.Parallel()
	db, mock, arch, store := mariadbDrainFixture(t)
	expectDemotedWithLogs(mock)

	// The current primary's recorded position holds the stranded tail, which is
	// what proves it canonical (gate 4).
	loop := NewLoop(LoopOptions{
		Reader: NewReader(db), Archiver: arch, Logger: logr.Discard(),
		Replication: fakeProbe{streaming: true},
		Cluster:     canonicalTail(),
		Instance:    "demo-1", MariaDB: true,
	})
	var lastFlush time.Time
	var lastSize int64
	loop.tick(context.Background(), &lastFlush, &lastSize)

	state := loop.State()
	if state.Active {
		t.Fatal("a draining instance is not an active archiver")
	}
	if state.LastArchivedBinlog != strandedLog {
		t.Fatalf("frontier = %q, want the stranded %s shipped", state.LastArchivedBinlog, strandedLog)
	}
	if state.LastError != "" {
		t.Fatalf("unexpected error: %q", state.LastError)
	}
	// The active log stays untouched: a non-writable server must not archive the
	// file mysqld is still writing.
	if got, want := archivedNames(store), []string{shippedLog, strandedLog}; !slices.Equal(got, want) {
		t.Fatalf("archived %v, want %v", got, want)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
}

// The safety property: a former primary that cannot replicate may be diverged.
// Its final transactions may sit on a dead branch whose sequence numbers the
// promoted server has since reused for different transactions. Archiving them
// would let the merge-by-sequence planner replay the dead branch. So a
// non-streaming instance ships nothing, and recovery keeps failing closed.
func TestLoopDrainRefusesWhenNotReplicating(t *testing.T) {
	t.Parallel()
	db, mock, arch, store := mariadbDrainFixture(t)
	// Only the writability probe runs: no SHOW BINARY LOGS, no upload.
	mock.ExpectQuery("super_read_only").WillReturnRows(
		sqlmock.NewRows([]string{"v"}).AddRow("1"))

	loop := NewLoop(LoopOptions{
		Reader: NewReader(db), Archiver: arch, Logger: logr.Discard(),
		Replication: fakeProbe{streaming: false},
		Cluster:     canonicalTail(), Instance: "demo-1", MariaDB: true,
	})
	var lastFlush time.Time
	var lastSize int64
	loop.tick(context.Background(), &lastFlush, &lastSize)

	// The possibly-errant tail stays on disk: unproven history never enters the
	// archive.
	if got, want := archivedNames(store), []string{shippedLog}; !slices.Equal(got, want) {
		t.Fatalf("archived %v, want only the pre-demotion %v", got, want)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
}

// A replica that was never promoted owns no segment. Its binlogs are a re-logged
// copy of the primary's history, not stranded originals, so it stays silent. That
// is what keeps the drain from turning every replica into an archiver.
func TestLoopDrainSkipsReplicaWithoutSegment(t *testing.T) {
	t.Parallel()
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	mock.ExpectQuery("super_read_only").WillReturnRows(
		sqlmock.NewRows([]string{"v"}).AddRow("1"))

	dir := t.TempDir()
	writeBinlog(t, dir, shippedLog, "relogged")
	arch := newTestArchiver(t, newMemStore(), dir, staticScan(nil))

	loop := NewLoop(LoopOptions{
		Reader: NewReader(db), Archiver: arch, Logger: logr.Discard(),
		Replication: fakeProbe{streaming: true},
		Cluster:     canonicalTail(), Instance: "demo-1", MariaDB: true,
	})
	var lastFlush time.Time
	var lastSize int64
	loop.tick(context.Background(), &lastFlush, &lastSize)

	if got := loop.State().LastArchivedBinlog; got != "" {
		t.Fatalf("a never-promoted replica archived %q", got)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
}

func TestFileBeforeAndPendingAfter(t *testing.T) {
	t.Parallel()
	logs := MarkActive([]BinaryLog{
		{Name: "binlog.000001"}, {Name: "binlog.000002"},
		{Name: "binlog.000003"}, {Name: "binlog.000004"},
	})
	if got := fileBefore(logs, "binlog.000003"); got != "binlog.000002" {
		t.Fatalf("fileBefore = %q", got)
	}
	if got := fileBefore(logs, "binlog.000001"); got != "" {
		t.Fatalf("fileBefore earliest = %q", got)
	}
	// Archivable = 1,2,3 (4 is active). Frontier at 2 ⇒ one pending (3).
	if got := pendingAfter(logs, "binlog.000002"); got != 1 {
		t.Fatalf("pendingAfter = %d, want 1", got)
	}
	if got := pendingAfter(logs, "binlog.000003"); got != 0 {
		t.Fatalf("pendingAfter frontier-at-last = %d, want 0", got)
	}
}

// A forced rotation can open a file that a large transaction fills before the
// loop lists it again. The size recorded then belongs to that file: once the
// server rotates to a new one, the next interval must still force a rotation,
// however small the new file is next to it.
func TestLoopKeepsForcingRotationAfterALargeActiveLog(t *testing.T) {
	t.Parallel()
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	dir := t.TempDir()
	for _, name := range []string{"binlog.000001", "binlog.000002", "binlog.000003", "binlog.000004"} {
		writeBinlog(t, dir, name, name)
	}
	arch := newTestArchiver(t, newMemStore(), dir, staticScan(map[string]string{
		"binlog.000001": testUUID + ":1-3",
		"binlog.000002": testUUID + ":4-6",
		"binlog.000003": testUUID + ":7-9",
	}))
	loop := NewLoop(LoopOptions{
		Reader: NewReader(db), Archiver: arch, Logger: logr.Discard(), FlushInterval: time.Nanosecond,
	})
	logsRows := func(pairs ...string) *sqlmock.Rows {
		rows := sqlmock.NewRows([]string{"Log_name", "File_size"})
		for i := 0; i < len(pairs); i += 2 {
			rows.AddRow(pairs[i], pairs[i+1])
		}
		return rows
	}
	writable := func() {
		mock.ExpectQuery("super_read_only").WillReturnRows(sqlmock.NewRows([]string{"v"}).AddRow("0"))
	}

	var lastFlush time.Time
	var lastSize int64
	// First pass: baseline.
	writable()
	mock.ExpectQuery("SHOW BINARY LOGS").WillReturnRows(logsRows("binlog.000001", "100"))
	loop.tick(context.Background(), &lastFlush, &lastSize)

	// Second pass: the forced rotation opens binlog.000002, and a 38 MB
	// transaction lands in it before the re-list.
	writable()
	mock.ExpectQuery("SHOW BINARY LOGS").WillReturnRows(logsRows("binlog.000001", "100"))
	mock.ExpectExec("FLUSH").WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectQuery("SHOW BINARY LOGS").WillReturnRows(
		logsRows("binlog.000001", "100", "binlog.000002", "38266540"))
	loop.tick(context.Background(), &lastFlush, &lastSize)

	// Third pass: the server rotated on max_binlog_size. The new active file is
	// far smaller than the recorded size, and holds data that must be rotated out.
	writable()
	mock.ExpectQuery("SHOW BINARY LOGS").WillReturnRows(
		logsRows("binlog.000001", "100", "binlog.000002", "38266540", "binlog.000003", "5000"))
	mock.ExpectExec("FLUSH").WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectQuery("SHOW BINARY LOGS").WillReturnRows(
		logsRows("binlog.000001", "100", "binlog.000002", "38266540", "binlog.000003", "5200", "binlog.000004", "157"))
	loop.tick(context.Background(), &lastFlush, &lastSize)

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("no rotation was forced on the new active log: %v", err)
	}
	if got := loop.State().LastArchivedBinlog; got != "binlog.000003" {
		t.Fatalf("frontier = %q, want binlog.000003", got)
	}
}
