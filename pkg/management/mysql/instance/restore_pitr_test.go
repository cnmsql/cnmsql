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

package instance

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	mysqlv1alpha1 "github.com/cnmsql/cnmsql/api/v1alpha1"
	"github.com/cnmsql/cnmsql/pkg/engine"
	"github.com/cnmsql/cnmsql/pkg/management/mysql/binlog"
	"github.com/cnmsql/cnmsql/pkg/management/mysql/objectstore"
)

// writeReplayFakes drops shell scripts into binDir impersonating both flavors'
// client binaries. The SQL client records everything it reads from stdin into
// applied, one line per process into pids; the binlog client echoes one line
// derived from its --start-position argument so chunks are distinguishable.
func writeReplayFakes(t *testing.T) (binDir, applied, pids string) {
	t.Helper()
	binDir = t.TempDir()
	applied = filepath.Join(t.TempDir(), "applied.sql")
	pids = filepath.Join(t.TempDir(), "pids")
	for _, name := range []string{"mysql", "mariadb"} {
		sqlBody := "cat > " + applied + "\n" +
			"echo $$ >> " + pids + "\n"
		p := filepath.Join(binDir, name)
		if err := os.WriteFile(p, []byte("#!/bin/sh\n"+sqlBody), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	for _, name := range []string{"mysqlbinlog", "mariadb-binlog"} {
		decodeBody := "pos=\n" +
			"for a in \"$@\"; do\n" +
			"  case \"$a\" in --start-position=*) pos=\"${a#--start-position=}\";; esac\n" +
			"done\n" +
			"echo \"CHUNK $pos\"\n"
		p := filepath.Join(binDir, name)
		if err := os.WriteFile(p, []byte("#!/bin/sh\n"+decodeBody), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	return binDir, applied, pids
}

// readLines reads a fake-binaries output file and returns its non-empty lines.
func readLines(t *testing.T, path string) []string {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var lines []string
	for l := range strings.SplitSeq(strings.TrimSpace(string(data)), "\n") {
		if l != "" {
			lines = append(lines, l)
		}
	}
	return lines
}

func TestReplayPrologueShape(t *testing.T) {
	// The prologue is the replay's load-bearing statement sequence: FLUSH
	// PRIVILEGES must sit between SQL_LOG_BIN=0 and =1, so account-management
	// statements work while the FLUSH itself stays off the recovered timeline.
	want := "SET @@SESSION.SQL_LOG_BIN=0;\nFLUSH PRIVILEGES;\nSET @@SESSION.SQL_LOG_BIN=1;\n"
	if !strings.Contains(replayPrologue, want) {
		t.Fatalf("replay prologue lost its grant-loading, binlog-safe shape:\n%s", replayPrologue)
	}
}

func TestReplaySessionPrologueFirstAndSingleProcess(t *testing.T) {
	binDir, applied, pids := writeReplayFakes(t)

	o := &RestoreOptions{
		MysqlPath:       filepath.Join(binDir, "mysql"),
		MysqlbinlogPath: filepath.Join(binDir, "mysqlbinlog"),
		Socket:          "/cnmsql-test-nonexistent.sock",
		RootPassword:    "",
	}
	bt := engine.MustForFlavor(engine.FlavorMySQL).Backup()
	ctx := context.Background()

	sess, err := o.startReplaySession(ctx, bt)
	if err != nil {
		t.Fatalf("startReplaySession: %v", err)
	}
	// Two chunks, MariaDB-positional style: every chunk must land on the same
	// SQL client process, and the grant-loading prologue must precede them all.
	for _, pos := range []string{"100", "200"} {
		if err := sess.streamChunk(ctx, []string{"--start-position=" + pos}); err != nil {
			t.Fatalf("streamChunk(%s): %v", pos, err)
		}
	}
	if err := sess.finish(); err != nil {
		t.Fatalf("finish: %v", err)
	}

	got := readLines(t, applied)
	want := []string{
		"SET @@SESSION.SQL_LOG_BIN=0;",
		"FLUSH PRIVILEGES;",
		"SET @@SESSION.SQL_LOG_BIN=1;",
		"CHUNK 100",
		"CHUNK 200",
	}
	if len(got) != len(want) {
		t.Fatalf("replay stream got %d statements, want %d:\n%v", len(got), len(want), got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("replay stream line %d = %q, want %q (full: %v)", i, got[i], want[i], got)
		}
	}

	pidLines := readLines(t, pids)
	if len(pidLines) != 1 {
		t.Fatalf("expected one SQL client process for the whole replay, got %d: %v", len(pidLines), pidLines)
	}
}

func TestReplaySessionFlavorClientFallbacks(t *testing.T) {
	// With no explicit paths the session falls back to the engine's client
	// binaries: mysqlbinlog/mysql for MySQL, mariadb-binlog/mariadb for
	// MariaDB. Both flavors must resolve and stream identically.
	for _, tc := range []struct {
		flavor    engine.Flavor
		sqlBin    string
		decodeBin string
	}{
		{flavor: engine.FlavorMySQL, sqlBin: "mysql", decodeBin: "mysqlbinlog"},
		{flavor: engine.FlavorMariaDB, sqlBin: "mariadb", decodeBin: "mariadb-binlog"},
	} {
		t.Run(string(tc.flavor), func(t *testing.T) {
			binDir, applied, _ := writeReplayFakes(t)
			t.Setenv("PATH", binDir+string(os.PathListSeparator)+os.Getenv("PATH"))

			o := &RestoreOptions{Socket: "/cnmsql-test-nonexistent.sock"}
			bt := engine.MustForFlavor(tc.flavor).Backup()
			ctx := context.Background()

			sess, err := o.startReplaySession(ctx, bt)
			if err != nil {
				t.Fatalf("startReplaySession: %v", err)
			}
			if err := sess.streamChunk(ctx, []string{"--start-position=42"}); err != nil {
				t.Fatalf("streamChunk: %v", err)
			}
			if err := sess.finish(); err != nil {
				t.Fatalf("finish: %v", err)
			}

			got := readLines(t, applied)
			want := []string{
				"SET @@SESSION.SQL_LOG_BIN=0;",
				"FLUSH PRIVILEGES;",
				"SET @@SESSION.SQL_LOG_BIN=1;",
				"CHUNK 42",
			}
			if len(got) != len(want) {
				t.Fatalf("%s: replay stream got %d statements, want %d:\n%v", tc.flavor, len(got), len(want), got)
			}
			for i := range want {
				if got[i] != want[i] {
					t.Fatalf("%s: replay stream line %d = %q, want %q", tc.flavor, i, got[i], want[i])
				}
			}
		})
	}
}

func TestReplaySessionDecodeFailure(t *testing.T) {
	binDir, _, _ := writeReplayFakes(t)
	decodeBin := filepath.Join(binDir, "mysqlbinlog")
	if err := os.WriteFile(decodeBin, []byte("#!/bin/sh\nexit 3\n"), 0o755); err != nil {
		t.Fatal(err)
	}

	o := &RestoreOptions{
		MysqlPath:       filepath.Join(binDir, "mysql"),
		MysqlbinlogPath: decodeBin,
		Socket:          "/cnmsql-test-nonexistent.sock",
	}
	bt := engine.MustForFlavor(engine.FlavorMySQL).Backup()
	ctx := context.Background()

	sess, err := o.startReplaySession(ctx, bt)
	if err != nil {
		t.Fatalf("startReplaySession: %v", err)
	}
	streamErr := sess.streamChunk(ctx, nil)
	if streamErr == nil {
		t.Fatal("expected decode failure, got nil")
	}
	if !strings.Contains(streamErr.Error(), "exit status 3") {
		t.Fatalf("decode error lost the binlog client exit status: %v", streamErr)
	}
	// The SQL client still receives a clean EOF and exits successfully; its
	// status must not mask the decode failure (applyReplay keeps the streaming
	// error when both fail).
	if err := sess.finish(); err != nil {
		t.Fatalf("finish after decode failure: %v", err)
	}
}

func TestReplaySessionApplyFailure(t *testing.T) {
	binDir, _, _ := writeReplayFakes(t)
	sqlBin := filepath.Join(binDir, "mysql")
	if err := os.WriteFile(sqlBin, []byte("#!/bin/sh\ncat > /dev/null\nexit 9\n"), 0o755); err != nil {
		t.Fatal(err)
	}

	o := &RestoreOptions{
		MysqlPath:       sqlBin,
		MysqlbinlogPath: filepath.Join(binDir, "mysqlbinlog"),
		Socket:          "/cnmsql-test-nonexistent.sock",
	}
	bt := engine.MustForFlavor(engine.FlavorMySQL).Backup()
	ctx := context.Background()

	sess, err := o.startReplaySession(ctx, bt)
	if err != nil {
		t.Fatalf("startReplaySession: %v", err)
	}
	if err := sess.streamChunk(ctx, []string{"--start-position=7"}); err != nil {
		t.Fatalf("streamChunk: %v", err)
	}
	err = sess.finish()
	if err == nil {
		t.Fatal("expected SQL client failure, got nil")
	}
	if !strings.Contains(err.Error(), "apply: exit status 9") {
		t.Fatalf("finish error lost the apply exit status: %v", err)
	}
}

func TestRestoreBinlogClientDefaultsToBaseStore(t *testing.T) {
	base := &objectstore.Client{}
	o := &RestoreOptions{Store: base}
	if o.binlogClient() != base {
		t.Fatal("without a binlog store, binlogs are read through the base-backup client")
	}
	archive := &objectstore.Client{}
	o.BinlogStore = archive
	if o.binlogClient() != archive {
		t.Fatal("a separate binlog store must be used for the archive")
	}
}

// The spans that order a replay come from each planned file's manifest, read
// under the segment the file belongs to.
func TestLoadReplaySpansReadsEveryPlannedManifest(t *testing.T) {
	store := mysqlv1alpha1.S3ObjectStore{Bucket: "backups", Path: "cnmsql"}
	plan := binlog.ReplayPlan{Segments: []binlog.ReplaySegment{
		{ServerUUID: "aaaa", Files: []string{"binlog.000001", "binlog.000002"}},
		{ServerUUID: "bbbb", Files: []string{"binlog.000001"}},
	}}
	var mu sync.Mutex
	read := map[string]bool{}
	spans, err := loadReplaySpans(context.Background(), store, "demo", plan, nil,
		func(_ context.Context, key string, v any) error {
			mu.Lock()
			read[key] = true
			mu.Unlock()
			meta := v.(*objectstore.BinlogMetadata)
			meta.FirstGTID = key
			meta.GTIDSet = "set-of-" + key
			return nil
		})
	if err != nil {
		t.Fatal(err)
	}
	if len(spans) != 3 || len(read) != 3 {
		t.Fatalf("spans = %d, manifests read = %d, want 3 and 3", len(spans), len(read))
	}
	keys, err := objectstore.BuildBinlogKeys(store, "demo", "bbbb", "binlog.000001")
	if err != nil {
		t.Fatal(err)
	}
	got := spans[binlog.ReplayFile{ServerUUID: "bbbb", Name: "binlog.000001"}]
	if got.FirstGTID != keys.ManifestKey || got.GTIDSet != "set-of-"+keys.ManifestKey {
		t.Errorf("span of bbbb/binlog.000001 = %+v, want the manifest at %s", got, keys.ManifestKey)
	}
}

func TestLoadReplaySpansReportsAnUnreadableManifest(t *testing.T) {
	plan := binlog.ReplayPlan{Segments: []binlog.ReplaySegment{{ServerUUID: "aaaa", Files: []string{"binlog.000001"}}}}
	_, err := loadReplaySpans(context.Background(), mysqlv1alpha1.S3ObjectStore{Bucket: "backups"}, "demo", plan, nil,
		func(context.Context, string, any) error { return errors.New("gone") })
	if err == nil || !strings.Contains(err.Error(), "binlog.000001") {
		t.Fatalf("err = %v, want one naming the file", err)
	}
}

// A MySQL replay downloads only the files the base backup does not already
// hold, for a single segment too, finding them from the manifests.
func TestSelectMySQLReplayFilesPrunesWhatTheBackupHolds(t *testing.T) {
	store := mysqlv1alpha1.S3ObjectStore{Bucket: "backups", Path: "cnmsql"}
	const uuid = "aaaaaaaa-0000-0000-0000-000000000001"
	plan := binlog.ReplayPlan{
		AnchorGTID: uuid + ":1-20", ExcludeGTIDs: uuid + ":1-20",
		Segments: []binlog.ReplaySegment{{
			ServerUUID: uuid, Files: []string{"binlog.000001", "binlog.000002", "binlog.000003"},
		}},
	}
	sets := map[string]string{
		"binlog.000001": uuid + ":1-10", "binlog.000002": uuid + ":11-20", "binlog.000003": uuid + ":21-30",
	}
	var mu sync.Mutex
	read := 0
	got, err := selectMySQLReplayFiles(context.Background(), store, "demo", plan,
		func(_ context.Context, key string, v any) error {
			mu.Lock()
			read++
			mu.Unlock()
			name := strings.TrimSuffix(key[strings.LastIndex(key, "/")+1:], objectstore.BinlogManifestSuffix)
			v.(*objectstore.BinlogMetadata).GTIDSet = sets[name]
			return nil
		})
	if err != nil {
		t.Fatal(err)
	}
	files := got.Files()
	if read == 0 || read > 3 || len(files) != 1 || files[0].Name != "binlog.000003" {
		t.Fatalf("read %d manifests, files = %v; want at most 3 and only binlog.000003", read, files)
	}
}

// The binlog tools emit a whole row-based statement as one BINLOG statement,
// so both ends of the replay accept the largest packet the protocol allows.
func TestReplayRaisesMaxAllowedPacketOnBothEnds(t *testing.T) {
	const want = "--max-allowed-packet=1073741824"
	for _, flavor := range []engine.Flavor{engine.FlavorMySQL, engine.FlavorMariaDB} {
		o := &RestoreOptions{ConfigFile: "/etc/my.cnf", DataDir: "/data", Socket: "/run/s.sock"}
		if args := o.replayServerArgs(flavor); !slices.Contains(args, want) {
			t.Errorf("%s: temporary server args %v lack %s", flavor, args, want)
		}
	}
	o := &RestoreOptions{Socket: "/run/s.sock"}
	if args := o.replayClientArgs(); !slices.Contains(args, want) {
		t.Errorf("SQL client args %v lack %s", args, want)
	}
}

// A SQL client that dies mid-stream must fail the replay: the binlog client
// may not stay blocked writing into a stream nobody reads.
func TestReplaySessionFailsWhenTheSQLClientDies(t *testing.T) {
	binDir, _, _ := writeReplayFakes(t)
	sqlBin := filepath.Join(binDir, "mariadb")
	// Reads the prologue, then fails as on a duplicate key.
	if err := os.WriteFile(sqlBin, []byte("#!/bin/sh\nhead -n 3 > /dev/null\nexit 1\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	decodeBin := filepath.Join(binDir, "mariadb-binlog")
	// Far more than any pipe buffers.
	if err := os.WriteFile(decodeBin, []byte("#!/bin/sh\nexec head -c 67108864 /dev/zero\n"), 0o755); err != nil {
		t.Fatal(err)
	}

	o := &RestoreOptions{MysqlPath: sqlBin, MysqlbinlogPath: decodeBin, Socket: "/cnmsql-test-nonexistent.sock"}
	bt := engine.MustForFlavor(engine.FlavorMariaDB).Backup()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sess, err := o.startReplaySession(ctx, bt)
	if err != nil {
		t.Fatalf("startReplaySession: %v", err)
	}
	type result struct{ stream, finish error }
	done := make(chan result, 1)
	go func() {
		streamErr := sess.streamChunk(ctx, nil)
		done <- result{stream: streamErr, finish: sess.finish()}
	}()
	select {
	case r := <-done:
		if r.stream == nil {
			t.Error("streamChunk reported no error although the SQL client died mid-stream")
		}
		if r.finish == nil || !strings.Contains(r.finish.Error(), "apply: exit status 1") {
			t.Errorf("finish = %v, want the SQL client's exit status", r.finish)
		}
	case <-time.After(20 * time.Second):
		cancel()
		t.Fatal("replay hung after the SQL client died")
	}
}

// A retried MariaDB replay resumes past what the interrupted attempt applied.
func TestMariadbResumeSeq(t *testing.T) {
	for _, tc := range []struct {
		name      string
		anchor    uint64
		binlogPos string
		want      uint64
		wantErr   bool
	}{
		{name: "nothing replayed yet", anchor: 100, binlogPos: "", want: 100},
		{name: "server behind the anchor", anchor: 100, binlogPos: "0-1-90", want: 100},
		{name: "interrupted attempt applied past the anchor", anchor: 100, binlogPos: "0-1-635", want: 635},
		{name: "another domain does not count", anchor: 100, binlogPos: "1-1-900", want: 100},
		{name: "replayed domain among several", anchor: 100, binlogPos: "0-2-400,1-1-900", want: 400},
		{name: "unparsable position", anchor: 100, binlogPos: "nonsense", wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := mariadbResumeSeq(tc.anchor, tc.binlogPos, 0)
			if (err != nil) != tc.wantErr {
				t.Fatalf("err = %v, wantErr %v", err, tc.wantErr)
			}
			if !tc.wantErr && got != tc.want {
				t.Fatalf("resume seq = %d, want %d", got, tc.want)
			}
		})
	}
}
