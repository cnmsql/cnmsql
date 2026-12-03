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
	"database/sql"
	"errors"
	"fmt"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/go-logr/logr"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	mysqlv1alpha1 "github.com/cnmsql/cnmsql/api/v1alpha1"
	"github.com/cnmsql/cnmsql/pkg/engine"
	"github.com/cnmsql/cnmsql/pkg/management/mysql/binlog"
	"github.com/cnmsql/cnmsql/pkg/management/mysql/objectstore"
)

// pitrSentinelFile marks, on the durable data directory, that point-in-time
// replay has completed. It makes the replay reentrant: a retry skips it instead
// of re-applying already-executed GTIDs (which mysqld rejects).
const pitrSentinelFile = ".cnmsql-pitr-done"

// pitrStartedFile marks that a MariaDB replay with no way to resume began
// streaming into the data directory (see markUnresumableReplay).
const pitrStartedFile = ".cnmsql-pitr-started"

// ErrReplayInterrupted is returned when an earlier attempt was interrupted
// partway through a replay that cannot be resumed.
var ErrReplayInterrupted = errors.New(
	"pitr: an earlier attempt was interrupted partway through the replay, and this replay cannot resume: " +
		"the data directory holds part of it, and replaying again would apply those transactions twice; " +
		"delete the cluster and recover again")

// maybeReplay runs the point-in-time replay unless a previous attempt already
// completed it (sentinel present on the data directory).
func (o *RestoreOptions) maybeReplay(ctx context.Context, bt engine.BackupTool, eng engine.Engine) error {
	log := logf.FromContext(ctx).WithName("instance-pitr")
	sentinel := filepath.Join(o.DataDir, pitrSentinelFile)
	if _, err := os.Stat(sentinel); err == nil {
		log.Info("Point-in-time replay already completed; skipping", "sentinel", sentinel)
		return nil
	}
	if err := o.replayBinlogs(ctx, bt, eng); err != nil {
		return err
	}
	if err := os.WriteFile(sentinel, []byte(time.Now().UTC().Format(time.RFC3339)+"\n"), 0o640); err != nil {
		return fmt.Errorf("pitr: writing completion sentinel: %w", err)
	}
	return nil
}

// binlogClient returns the client that reads the binary-log archive: the
// separate archive store when there is one, otherwise the base-backup store.
func (o *RestoreOptions) binlogClient() *objectstore.Client {
	if o.BinlogStore != nil {
		return o.BinlogStore
	}
	return o.Store
}

// replayBinlogs performs point-in-time recovery: it reads the base backup's
// anchor GTID, loads the cluster archive index, plans the segments/files to
// replay up to the recovery target, downloads them, and applies them onto the
// restored data directory via a temporary socket-only mysqld.
//
// It is the M7.2 complement to Restore's base-backup steps. gtid_executed
// advances as each archived transaction is applied (mysqlbinlog emits
// SET GTID_NEXT per transaction), so the recovered server ends at exactly the
// target point with a coherent GTID history.
func (o *RestoreOptions) replayBinlogs(ctx context.Context, bt engine.BackupTool, eng engine.Engine) error {
	log := logf.FromContext(ctx).WithName("instance-pitr").WithValues(
		"sourceCluster", o.SourceCluster, "bucket", o.ObjectStore.Bucket)

	if o.ObjectStore.Bucket == "" {
		return fmt.Errorf("pitr: object store bucket is required for binlog replay")
	}

	anchor, err := o.readAnchorGTID(bt)
	if err != nil {
		return err
	}
	if o.Anchor != nil {
		// A snapshot restore carries its anchor in its manifest, not in a
		// binlog-info file.
		anchor = *o.Anchor
	}
	// The backup metadata carries two anchor facts the in-archive binlog-info file
	// cannot: the fully-specified anchor GTID (a MariaDB 10.11 backup's binlog-info
	// has only file+position; the GTID was resolved at backup time via
	// BINLOG_GTID_POS) and the archive identity of the incarnation the backup was
	// taken from. Load it once so both are available.
	var anchorServer string
	if o.MetadataKey != "" {
		var metadata objectstore.BackupMetadata
		if err := o.Store.GetJSON(ctx, o.Bucket, o.MetadataKey, &metadata); err != nil {
			return fmt.Errorf("pitr: reading backup metadata %q: %w", o.MetadataKey, err)
		}
		anchorServer = metadata.AnchorServerUUID
		// Prefer the metadata GTID when the in-archive anchor has none, so the ordinary
		// GTID-based planner path applies instead of the positional fallback.
		if anchor.GTIDSet == "" && metadata.AnchorGTID != "" {
			anchor.GTIDSet = metadata.AnchorGTID
			log.Info("Using backup-time resolved anchor GTID from metadata", "anchorGTID", anchor.GTIDSet)
		}
	}
	log.Info("Read base backup anchor GTID", "anchorGTID", anchor.GTIDSet, "anchorServer", anchorServer)

	// Load the cluster-level archive index: the ordered timeline of UUID
	// segments, with the dead-branch record its archiver may not have merged
	// yet (design 047).
	indexKey := objectstore.ArchiveIndexKey(o.ObjectStore, o.SourceCluster)
	read, exists, err := objectstore.ReadArchiveIndex(ctx, o.binlogClient(), o.ObjectStore, o.SourceCluster)
	if err != nil {
		return fmt.Errorf("pitr: %w", err)
	}
	if !exists {
		return fmt.Errorf("pitr: archive index %q not found", indexKey)
	}
	index := *read

	var plan binlog.ReplayPlan
	if eng.Flavor() == engine.FlavorMariaDB {
		// The archive carries the primary timeline: judging the segments against
		// it cuts forks the live check never recorded.
		if err := binlog.ApplyArchiveTimeline(&index); err != nil {
			return fmt.Errorf("pitr: judging the archive against its timeline: %w", err)
		}
		plan, err = binlog.PlanReplayWithModel(&index, anchor.GTIDSet, o.Target, eng.GTID())
		if err != nil {
			return fmt.Errorf("pitr: planning MariaDB replay: %w", err)
		}
		plan.AnchorFile = anchor.File
		plan.StartPosition = anchor.Position
		plan.AnchorServerUUID = anchorServer
		// mariadb-binlog cannot filter by GTID, so a targetGTID recovery is bounded
		// positionally, and so is a time or latest recovery of a single-domain
		// archive, which is what lets it leave out a recorded fork. The executor
		// derives byte offsets by scanning the downloaded binlogs. When the index
		// carries per-segment ranges the download is pruned to the segments that
		// cover (anchor, target], failing closed on a gap. MariaDBAnchorSeq may be 0
		// here (10.11 backup with no GTID); selection from 0 over-includes rather
		// than under-includes, and the replay planner trims with the derived anchor.
		positional, err := binlog.PrepareMariadbPositional(&index, anchor.GTIDSet, o.Target)
		if err != nil {
			return fmt.Errorf("pitr: planning MariaDB replay from base backup %s: %w", o.MetadataKey, err)
		}
		if positional.Enabled {
			plan.MariaDBPositional = true
			plan.MariaDBDomain = positional.Domain
			plan.MariaDBAnchorSeq = positional.AnchorSeq
			plan.MariaDBTargetSeq = positional.TargetSeq
			plan.MariaDBTarget = positional.Target
			if positional.Selected {
				plan.Segments = positional.Segments
			}
		}
	} else {
		plan, err = binlog.PlanReplay(&index, anchor.GTIDSet, o.Target)
		if err != nil {
			return fmt.Errorf("pitr: planning replay from base backup %s: %w", o.MetadataKey, err)
		}
		planned := len(plan.Files())
		plan, err = selectMySQLReplayFiles(ctx, o.ObjectStore, o.SourceCluster, plan,
			func(ctx context.Context, key string, v any) error {
				return o.binlogClient().GetJSON(ctx, o.ObjectStore.Bucket, key, v)
			})
		if err != nil {
			return err
		}
		log.Info("Selected archived binlogs to download", "planned", planned, "selected", len(plan.Files()))
	}
	logReplayForks(log, plan)
	if len(plan.Files()) == 0 {
		log.Info("No archived binlogs to replay; data is already at the recovery target")
		return nil
	}

	// Download every planned file in timeline order.
	replayDir := filepath.Join(o.BackupDir, "binlog-replay")
	if err := os.MkdirAll(replayDir, 0o750); err != nil {
		return fmt.Errorf("pitr: creating replay scratch dir: %w", err)
	}
	files, err := o.downloadReplayFiles(ctx, replayDir, plan)
	if err != nil {
		return err
	}
	log.Info("Downloaded archived binlogs", "files", len(files),
		"stopDatetime", plan.StopDatetime, "includeGTIDs", plan.IncludeGTIDs)

	return o.applyReplay(ctx, bt, eng, plan, files)
}

// logReplayForks records which fork records the plan applied, the warnings it
// raised, and whether the archive was ever fork-checked. None of these stop
// recovery.
func logReplayForks(log logr.Logger, plan binlog.ReplayPlan) {
	for _, fork := range plan.Forks {
		log.Info("Excluding transactions the surviving timeline disowned",
			"segment", fork.ServerUUID, "instance", fork.InstanceName, "gtids", fork.GTIDs,
			"detectedAt", fork.DetectedAt)
	}
	for _, warning := range plan.Warnings {
		log.Info("Point-in-time recovery warning", "warning", warning)
	}
	if !plan.ForkChecked {
		log.Info("Archive not fork-checked: no primary has written the index since fork checks shipped")
	}
}

// readAnchorGTID parses the base backup's binlog-info file and returns the
// full binlog info (file, position, GTID set) the restore landed at. It prefers
// the copy in the data directory (durable on the PVC, so it survives an
// init-container restart that lost the scratch backup dir) and falls back to the
// scratch dir. Each candidate filename is tried in both directories, since
// MariaBackup's binlog-info file name is version-dependent (mariadb_backup_binlog_info
// on 11.1+, xtrabackup_binlog_info before).
func (o *RestoreOptions) readAnchorGTID(bt engine.BackupTool) (engine.BinlogInfo, error) {
	for _, dir := range []string{o.DataDir, o.BackupDir} {
		for _, name := range bt.BinlogInfoFileNames() {
			content, err := os.ReadFile(filepath.Join(dir, name))
			if err != nil {
				if os.IsNotExist(err) {
					continue
				}
				return engine.BinlogInfo{}, fmt.Errorf("pitr: reading %s: %w", name, err)
			}
			return bt.ParseBinlogInfo(string(content))
		}
	}
	// No binlog-info file under any name: an empty-position backup (fresh primary).
	return engine.BinlogInfo{}, nil
}

// The archive index is read from the bucket, so whoever can write the archive
// controls the segment identities and file names it lists. Both become local file
// names under the replay directory, so they are held to the shapes the archiver
// produces: a server_uuid, an archive-id UUID or a numeric MariaDB server_id, and
// a binlog file name such as binlog.000004. The identity may not contain "_",
// which ends it in the local name (see findAnchorIndex).
var (
	replaySegmentIDRe  = regexp.MustCompile(`^[0-9A-Za-z-]+$`)
	replayBinlogNameRe = regexp.MustCompile(`^[0-9A-Za-z_-]+\.[0-9]+$`)
)

// replayFileName returns the local file name of one archived binlog, rejecting
// a segment identity or binlog name the archiver could not have produced.
func replayFileName(serverUUID, name string) (string, error) {
	if !replaySegmentIDRe.MatchString(serverUUID) {
		return "", fmt.Errorf("pitr: archive index lists an invalid segment identity %q", serverUUID)
	}
	if !replayBinlogNameRe.MatchString(name) {
		return "", fmt.Errorf("pitr: archive index lists an invalid binlog name %q in segment %s", name, serverUUID)
	}
	return serverUUID + "_" + name, nil
}

// downloadReplayFiles pulls every planned segment file into replayDir, returning
// the local paths in timeline order. Keys are partitioned by server UUID, so two
// segments' like-named files (both produce a binlog.000004) never collide on disk.
// Every file is created through an os.Root on replayDir, so a name that got past
// replayFileName still cannot land outside it.
func (o *RestoreOptions) downloadReplayFiles(
	ctx context.Context, replayDir string, plan binlog.ReplayPlan,
) ([]string, error) {
	root, err := os.OpenRoot(replayDir)
	if err != nil {
		return nil, fmt.Errorf("pitr: opening replay scratch dir: %w", err)
	}
	defer func() { _ = root.Close() }()

	var files []string
	for _, file := range plan.Files() {
		localName, err := replayFileName(file.ServerUUID, file.Name)
		if err != nil {
			return nil, err
		}
		keys, err := objectstore.BuildBinlogKeys(o.ObjectStore, o.SourceCluster, file.ServerUUID, file.Name)
		if err != nil {
			return nil, fmt.Errorf("pitr: building key for %s/%s: %w", file.ServerUUID, file.Name, err)
		}
		if err := o.downloadTo(ctx, keys.BinlogKey, root, localName); err != nil {
			return nil, err
		}
		files = append(files, filepath.Join(replayDir, localName))
	}
	return files, nil
}

// selectMySQLReplayFiles leaves out the files the replay would download and
// discard, found by binary search over each segment's manifests
// (binlog.NarrowReplayFiles) and, when several segments are planned, reads the
// manifests of the files left and orders them along the timeline: one segment
// can hold a file that fills a hole in another, so they are replayed along the
// timeline, not one after the other.
func selectMySQLReplayFiles(
	ctx context.Context, store mysqlv1alpha1.S3ObjectStore, cluster string, plan binlog.ReplayPlan,
	read func(ctx context.Context, key string, v any) error,
) (binlog.ReplayPlan, error) {
	readSpan := func(ctx context.Context, file binlog.ReplayFile) (binlog.ReplayFileSpan, error) {
		keys, err := objectstore.BuildBinlogKeys(store, cluster, file.ServerUUID, file.Name)
		if err != nil {
			return binlog.ReplayFileSpan{}, err
		}
		var meta objectstore.BinlogMetadata
		if err := read(ctx, keys.ManifestKey, &meta); err != nil {
			return binlog.ReplayFileSpan{}, err
		}
		return spanOf(meta), nil
	}
	plan, spans, err := binlog.NarrowReplayFiles(ctx, plan, readSpan)
	if err != nil {
		return binlog.ReplayPlan{}, fmt.Errorf("pitr: %w", err)
	}
	if len(plan.Segments) > 1 {
		rest, err := loadReplaySpans(ctx, store, cluster, plan, spans, read)
		if err != nil {
			return binlog.ReplayPlan{}, err
		}
		plan.Order = binlog.OrderReplayFiles(plan, rest)
	}
	return plan, nil
}

// spanOf is what a manifest says about a file's place on the timeline.
func spanOf(meta objectstore.BinlogMetadata) binlog.ReplayFileSpan {
	return binlog.ReplayFileSpan{FirstGTID: meta.FirstGTID, GTIDSet: meta.GTIDSet, FirstEventTime: meta.FirstEventTime}
}

// replaySpanReaders bounds how many manifests loadReplaySpans reads at once.
const replaySpanReaders = 8

// loadReplaySpans reads the manifest of every planned file not already in
// known: its first transaction and GTID set place it on the timeline
// (binlog.OrderReplayFiles). It returns known and the spans read together.
func loadReplaySpans(
	ctx context.Context, store mysqlv1alpha1.S3ObjectStore, cluster string, plan binlog.ReplayPlan,
	known map[binlog.ReplayFile]binlog.ReplayFileSpan,
	read func(ctx context.Context, key string, v any) error,
) (map[binlog.ReplayFile]binlog.ReplayFileSpan, error) {
	files := plan.Files()
	spans := make([]binlog.ReplayFileSpan, len(files))
	errs := make([]error, len(files))
	var wg sync.WaitGroup
	slots := make(chan struct{}, replaySpanReaders)
	for i, file := range files {
		if s, ok := known[file]; ok {
			spans[i] = s
			continue
		}
		keys, err := objectstore.BuildBinlogKeys(store, cluster, file.ServerUUID, file.Name)
		if err != nil {
			return nil, fmt.Errorf("pitr: building key for %s/%s: %w", file.ServerUUID, file.Name, err)
		}
		wg.Add(1)
		slots <- struct{}{}
		go func() {
			defer wg.Done()
			defer func() { <-slots }()
			var meta objectstore.BinlogMetadata
			if err := read(ctx, keys.ManifestKey, &meta); err != nil {
				errs[i] = fmt.Errorf("pitr: reading manifest of %s/%s: %w", file.ServerUUID, file.Name, err)
				return
			}
			spans[i] = spanOf(meta)
		}()
	}
	wg.Wait()
	out := make(map[binlog.ReplayFile]binlog.ReplayFileSpan, len(files))
	for i, file := range files {
		if errs[i] != nil {
			return nil, errs[i]
		}
		out[file] = spans[i]
	}
	return out, nil
}

// downloadTo streams one object to a file created under root.
func (o *RestoreOptions) downloadTo(ctx context.Context, key string, root *os.Root, name string) error {
	f, err := root.Create(name)
	if err != nil {
		return fmt.Errorf("pitr: creating %s: %w", name, err)
	}
	defer func() { _ = f.Close() }()
	if _, err := o.binlogClient().Download(ctx, o.ObjectStore.Bucket, key, f); err != nil {
		return fmt.Errorf("pitr: downloading %s: %w", key, err)
	}
	return nil
}

// ErrAmbiguousAnchor is returned when a GTID-less base backup's anchor file name
// matches downloaded binlogs from more than one server. Every server numbers its
// binlogs from 000001, so a bare name like "binlog.000004" can name two different
// files across a failover; without a GTID (or identity) to disambiguate, replaying
// from the wrong one would re-apply or skip transactions, so recovery fails closed.
var ErrAmbiguousAnchor = errors.New(
	"pitr: base backup anchor file name matches binlogs from more than one server; cannot disambiguate a GTID-less anchor")

// findAnchorIndex returns the index of the downloaded binlog that is the base
// backup's anchor file, or -1 if none is present. downloadReplayFiles names every
// file "<serverUUID>_<binlogName>", so the anchor's bare name matches on the
// "_<name>" suffix.
//
// When anchorServer is set (the backup metadata recorded the incarnation the backup
// was taken from) the match is pinned to that server's file directly, which resolves
// the cross-incarnation collision a re-clone/failover produces. When it is empty
// (legacy backups) and the name matches files under more than one distinct
// "<serverUUID>_" prefix, it returns ErrAmbiguousAnchor rather than guessing.
func findAnchorIndex(files []string, anchorFile, anchorServer string) (int, error) {
	first := -1
	firstServer := ""
	for i, f := range files {
		base := filepath.Base(f)
		if !strings.HasSuffix(base, "_"+anchorFile) {
			continue
		}
		server := strings.TrimSuffix(base, "_"+anchorFile)
		if anchorServer != "" {
			// A recorded anchor server names exactly the incarnation to replay from;
			// ignore like-named files from any other incarnation.
			if server == anchorServer {
				return i, nil
			}
			continue
		}
		if first < 0 {
			first, firstServer = i, server
			continue
		}
		if server != firstServer {
			return -1, ErrAmbiguousAnchor
		}
	}
	// With a recorded anchor server that matched nothing, the anchor incarnation's
	// binlog was purged/rotated before archiving; report absent so the caller applies
	// its rotated-anchor fallback rather than failing closed.
	return first, nil
}

// applyReplay starts a temporary socket-only mysqld over the restored data
// directory and pipes the binlog client output into the SQL client, bounded by
// the recovery target. The temp server runs with --skip-grant-tables (same
// pattern as reconcileRestoredServer) so the client connects as root without a
// password; GTID tracking is independent of the grant system.
//
// The whole replay streams through one SQL client session started before the
// grant tables are loaded (replaySession): that session both opens the
// connection and loads the grant tables, so replayed account-management
// statements execute on it no matter what the stream does to the accounts.
func (o *RestoreOptions) applyReplay(
	ctx context.Context, bt engine.BackupTool, eng engine.Engine, plan binlog.ReplayPlan, files []string,
) (err error) {
	log := logf.FromContext(ctx).WithName("instance-pitr")

	args := o.replayServerArgs(eng.Flavor())

	stdout, stderr := newProcessLogWriters(log.WithName("temporary-mysqld"))
	sup := NewProcessSupervisor(o.MysqldPath, args,
		WithShutdownTimeout(o.ReadyTimeout),
		WithOutput(stdout, stderr))
	log.Info("Starting temporary mysqld to replay archived binlogs", "socket", o.Socket)
	if err := sup.Start(ctx); err != nil {
		return fmt.Errorf("pitr: starting temporary server: %w", err)
	}
	defer func() { _ = sup.Shutdown(ctx) }()

	// Wait until the socket accepts connections before streaming the replay.
	db, err := waitForSocket(ctx, o.Socket, "root", "", o.ReadyTimeout)
	if err != nil {
		return fmt.Errorf("pitr: %w", err)
	}
	defer func() { _ = db.Close() }()
	// Hold one connection for the check after replay. It is established while
	// the server still skips grant checks, which it keeps after the replay
	// loads the grant tables; a connection opened then would have to
	// authenticate against the restored accounts.
	verifyConn, err := db.Conn(ctx)
	if err != nil {
		return fmt.Errorf("pitr: holding a connection to the temporary server: %w", err)
	}
	defer func() { _ = verifyConn.Close() }()

	sess, err := o.startReplaySession(ctx, bt)
	if err != nil {
		return err
	}
	// Always reap the session's SQL client. A mid-stream decode failure
	// truncates the stream, and the client then exits cleanly on EOF.
	// When both fail, both are reported: a client that died mid-stream (a
	// statement the server refused) takes the binlog client down with it.
	finished := false
	defer func() {
		if finished {
			return
		}
		if finErr := sess.finish(); finErr != nil {
			err = errors.Join(finErr, err)
		}
	}()

	isMariaDB := eng.Flavor() == engine.FlavorMariaDB

	// A MariaDB targetGTID recovery is bounded by byte offsets (mariadb-binlog has
	// no --include-gtids), computed by scanning the downloaded binlogs.
	if isMariaDB && plan.MariaDBPositional {
		return o.replayMariadbPositional(ctx, plan, files, sess, verifyConn)
	}
	if isMariaDB {
		// The concatenation path starts from a byte offset in the anchor file and
		// has no sequence to resume from.
		if err := o.markUnresumableReplay(); err != nil {
			return err
		}
	}

	replayFiles := files
	startPos := plan.StartPosition

	// For MariaDB positional replay: find the anchor file in the downloaded files
	// and skip everything before it.
	if isMariaDB && plan.AnchorFile != "" {
		ai, anchorErr := findAnchorIndex(files, plan.AnchorFile, plan.AnchorServerUUID)
		if anchorErr != nil {
			return anchorErr
		}
		if ai >= 0 {
			replayFiles = files[ai:]
		} else {
			// The anchor binlog was rotated/purged before archiving, so its byte
			// offset means nothing in any downloaded file. Applying it to a
			// different file lands mid-event and corrupts the stream, so start from
			// the beginning instead.
			startPos = 0
		}
	}

	replayArgs, argsErr := binlog.ReplayArgs(binlog.ReplayOptions{
		Files:         replayFiles,
		StopDatetime:  plan.StopDatetime,
		IncludeGTIDs:  plan.IncludeGTIDs,
		ExcludeGTIDs:  plan.ExcludeGTIDs,
		StartPosition: startPos,
		MariaDB:       isMariaDB,
	})
	if argsErr != nil {
		return fmt.Errorf("pitr: building replay args: %w", argsErr)
	}

	log.Info("Replaying archived binlogs into restored data", "files", len(files))
	if err := sess.streamChunk(ctx, replayArgs); err != nil {
		return err
	}
	if isMariaDB {
		return nil
	}
	finished = true
	if err := sess.finish(); err != nil {
		return err
	}
	return verifyReplayedGTIDs(ctx, verifyConn, plan)
}

// maxAllowedPacketArg lifts the packet limit to the protocol's maximum for the
// replay. mysqlbinlog and mariadb-binlog emit all the row events of one
// statement as a single base64 BINLOG statement, about 4/3 the size of its row
// image, while the source wrote them in binlog_row_event_max_size pieces: a
// bulk statement the source committed without trouble does not fit the default
// packet (64 MiB on MySQL, 16 MiB on MariaDB), and every recovery point past
// it would be out of reach.
var maxAllowedPacketArg = fmt.Sprintf("--max-allowed-packet=%d", engine.MaxLoadPacketBytes)

// replayServerArgs returns the arguments of the temporary server the replay
// applies to.
func (o *RestoreOptions) replayServerArgs(flavor engine.Flavor) []string {
	args := append(temporaryServerArgs(o.ConfigFile, o.DataDir, o.Socket),
		"--skip-grant-tables",
		maxAllowedPacketArg,
	)
	if flavor == engine.FlavorMariaDB {
		// A retry resumes from the server's binlog position (mariadbResumeSeq),
		// which has to hold every transaction the data does, crash or not.
		args = append(args, "--sync-binlog=1")
	}
	return args
}

// replayClientArgs returns the arguments of the SQL client the replay streams
// through.
func (o *RestoreOptions) replayClientArgs() []string {
	return []string{"--socket=" + o.Socket, "--user=root", "--binary-mode", maxAllowedPacketArg}
}

// mariadbResumeSeq returns the sequence a MariaDB positional replay starts
// after: the anchor's, or the one the server's binlog position has reached in
// the replayed domain when that is further.
//
// The replay keeps each transaction's GTID, and the temporary server logs what
// it applies, so its @@gtid_binlog_pos is how far an interrupted attempt got.
// mariadb-binlog cannot skip executed transactions the way MySQL's GTID_NEXT
// does: replaying again from the anchor would apply them twice, failing on a
// duplicate key at best and silently doubling an update at worst.
func mariadbResumeSeq(anchorSeq uint64, binlogPos string, domain uint32) (uint64, error) {
	pos, err := engine.ParseMariaDBPosition(strings.TrimSpace(binlogPos))
	if err != nil {
		return 0, fmt.Errorf("pitr: parsing the temporary server's gtid_binlog_pos %q: %w", binlogPos, err)
	}
	for _, g := range pos {
		if g.Domain == domain && g.Seq > anchorSeq {
			return g.Seq, nil
		}
	}
	return anchorSeq, nil
}

// markUnresumableReplay records that a replay with no way to resume is about
// to stream into the data directory, and refuses to start one over a data
// directory an earlier attempt already streamed into.
func (o *RestoreOptions) markUnresumableReplay() error {
	marker := filepath.Join(o.DataDir, pitrStartedFile)
	if _, err := os.Stat(marker); err == nil {
		return ErrReplayInterrupted
	}
	if err := os.WriteFile(marker, []byte(time.Now().UTC().Format(time.RFC3339)+"\n"), 0o640); err != nil {
		return fmt.Errorf("pitr: marking the replay started: %w", err)
	}
	return nil
}

// verifyReplayedGTIDs reads the GTID set the MySQL replay ended with and checks
// that it crossed no transaction the archive failed to deliver (see
// binlog.VerifyReplayedGTIDs).
func verifyReplayedGTIDs(ctx context.Context, conn *sql.Conn, plan binlog.ReplayPlan) error {
	var executed string
	if err := conn.QueryRowContext(ctx, "SELECT @@GLOBAL.gtid_executed").Scan(&executed); err != nil {
		return fmt.Errorf("pitr: reading the recovered gtid_executed: %w", err)
	}
	if err := binlog.VerifyReplayedGTIDs(plan, plan.AnchorGTID, executed); err != nil {
		return fmt.Errorf("pitr: %w", err)
	}
	logf.FromContext(ctx).WithName("instance-pitr").Info("Verified the recovered GTID set", "gtidExecuted", executed)
	return nil
}

// replayMariadbPositional executes a MariaDB targetGTID recovery as byte-offset-
// bounded chunks. It scans each downloaded binlog for its transaction boundaries,
// plans the ordered chunks that cover (anchorSeq, targetSeq], and streams each
// chunk into the session's already-connected SQL client. Because a stop offset
// requires a single file, the last chunk is the target file bounded by
// --stop-position; the server's GTID state advances across chunks so the result
// ends exactly at target.
func (o *RestoreOptions) replayMariadbPositional(
	ctx context.Context, plan binlog.ReplayPlan, files []string, sess *replaySession, conn *sql.Conn,
) error {
	log := logf.FromContext(ctx).WithName("instance-pitr")

	boundaries := make([][]binlog.TxnBoundary, len(files))
	for i, f := range files {
		b, err := binlog.MariadbTxnBoundaries(ctx, o.MysqlbinlogPath, f)
		if err != nil {
			return fmt.Errorf("pitr: scanning binlog boundaries in %s: %w", f, err)
		}
		boundaries[i] = b
	}

	// When the base backup's binlog-info file carried no GTID (10.11 mariabackup
	// writes only file+position), MariaDBAnchorSeq is 0 and the planner would rewind
	// replay to genesis, re-applying transactions already in the backup (duplicate
	// keys, etc.). Recover the anchor sequence from the recorded binlog position by
	// scanning the anchor file's transaction boundaries.
	anchorSeq := plan.MariaDBAnchorSeq
	if anchorSeq == 0 && plan.AnchorFile != "" {
		ai, err := findAnchorIndex(files, plan.AnchorFile, plan.AnchorServerUUID)
		if err != nil {
			return err
		}
		if ai >= 0 {
			anchorSeq = binlog.AnchorSeqFromBoundaries(boundaries[ai], plan.MariaDBDomain, plan.StartPosition)
			// The base backup also contains every transaction in the source server's
			// earlier binlogs. Those carry lower sequences than the anchor file, so
			// normally they don't change the result — except when the backup was taken
			// just after a log rotation, leaving no transaction before StartPosition in
			// the anchor file itself. Without folding them in, anchorSeq would stay 0
			// and replay would rewind to genesis. Same-server files are matched by the
			// "<serverUUID>_" prefix the downloader assigns; a different server's
			// like-named binlog carries an unrelated sequence range and must not count.
			srvPrefix := strings.TrimSuffix(filepath.Base(files[ai]), plan.AnchorFile)
			for i := range ai {
				if !strings.HasPrefix(filepath.Base(files[i]), srvPrefix) {
					continue
				}
				if s := binlog.AnchorSeqFromBoundaries(boundaries[i], plan.MariaDBDomain, math.MaxInt64); s > anchorSeq {
					anchorSeq = s
				}
			}
			log.Info("Derived MariaDB anchor sequence from backup binlog position",
				"anchorFile", plan.AnchorFile, "position", plan.StartPosition, "anchorSeq", anchorSeq)
		}
	}

	// A retry after an interrupted replay continues where that attempt stopped.
	var binlogPos string
	if err := conn.QueryRowContext(ctx, "SELECT @@GLOBAL.gtid_binlog_pos").Scan(&binlogPos); err != nil {
		return fmt.Errorf("pitr: reading the temporary server's gtid_binlog_pos: %w", err)
	}
	resumeSeq, err := mariadbResumeSeq(anchorSeq, binlogPos, plan.MariaDBDomain)
	if err != nil {
		return err
	}
	if resumeSeq != anchorSeq {
		log.Info("Resuming MariaDB replay past what an earlier attempt applied",
			"anchorSeq", anchorSeq, "resumeSeq", resumeSeq, "gtidBinlogPos", binlogPos)
		anchorSeq = resumeSeq
	}

	positional := make([]binlog.PositionalFile, len(files))
	segments := fileSegments(plan)
	for i := range files {
		positional[i] = binlog.PositionalFile{Path: files[i], Boundaries: boundaries[i]}
		if i < len(segments) {
			positional[i].Segment = segments[i]
		}
	}
	chunks, err := binlog.PlanMariadbReplay(plan, positional, anchorSeq)
	if err != nil {
		return fmt.Errorf("pitr: planning MariaDB positional replay: %w", err)
	}
	if len(chunks) == 0 {
		log.Info("No MariaDB transactions to replay past the anchor; data is already at the recovery target")
		return nil
	}

	for i, chunk := range chunks {
		// A time target is already a sequence bound (binlog.PlanMariadbReplay):
		// a per-chunk --stop-datetime could replay past what an earlier chunk
		// stopped short of.
		replayArgs, err := binlog.ReplayArgs(binlog.ReplayOptions{
			Files:         chunk.Files,
			StartPosition: chunk.StartPosition,
			StopPosition:  chunk.StopPosition,
			MariaDB:       true,
		})
		if err != nil {
			return fmt.Errorf("pitr: building replay args for chunk %d: %w", i, err)
		}
		log.Info("Replaying MariaDB binlog chunk", "chunk", i, "files", len(chunk.Files),
			"startPosition", chunk.StartPosition, "stopPosition", chunk.StopPosition)
		if err := sess.streamChunk(ctx, replayArgs); err != nil {
			return err
		}
	}
	return nil
}

// fileSegments returns, parallel to the files downloadReplayFiles produces,
// the archive segment each one came from.
func fileSegments(plan binlog.ReplayPlan) []string {
	files := plan.Files()
	out := make([]string, 0, len(files))
	for _, file := range files {
		out = append(out, file.ServerUUID)
	}
	return out
}

// replayPrologue primes the replay's SQL stream. The temporary server runs with
// --skip-grant-tables, which leaves the grant tables unloaded, so every
// account-management statement in the replayed binlogs (CREATE USER, GRANT,
// ALTER USER, DROP USER, SET PASSWORD — e.g. a user granted during the
// backup-to-target window) fails with ER_OPTION_PREVENTS_STATEMENT
// (ERROR 1290) until the grant tables are loaded. FLUSH PRIVILEGES loads them,
// on the already-established connection, and re-enables those statements.
//
// The FLUSH runs with the session's binary logging disabled: on MySQL it would
// otherwise be written to the temporary server's binary log as a GTID
// transaction of the restored identity, polluting the replication timeline the
// recovery just reconstructed (reconcileRestoredServer guards the same way with
// --skip-log-bin).
const replayPrologue = "SET @@SESSION.SQL_LOG_BIN=0;\n" +
	"FLUSH PRIVILEGES;\n" +
	"SET @@SESSION.SQL_LOG_BIN=1;\n"

// replaySession is the single SQL client session a whole replay streams
// through. One connection for the entire replay (not one per chunk) is a
// correctness requirement: the connection is established while the temporary
// server still runs --skip-grant-tables, and the stream opens with the
// replayPrologue, which loads the restored grant tables on that same session.
// The session keeps the skip-grants authority it received at connect time, so
// the replayed account-management statements execute; any connection opened
// after the FLUSH would instead authenticate normally against the restored
// data's own accounts, whose passwords the recovery flow does not control.
// The MariaDB positional path streams several chunks, so all chunks share
// this one process.
//
// The stream is an OS pipe both children hold directly, with no copy through
// this process: when the SQL client dies, the binlog client's next write
// fails and it exits, instead of blocking forever on a stream nobody reads.
type replaySession struct {
	o      *RestoreOptions
	bt     engine.BackupTool
	sqlBin string
	apply  *exec.Cmd
	// pw is the write end of the SQL client's stdin.
	pw *os.File
}

// startReplaySession starts the replay's SQL client with the grant-loading
// prologue already queued on its stdin.
func (o *RestoreOptions) startReplaySession(ctx context.Context, bt engine.BackupTool) (*replaySession, error) {
	log := logf.FromContext(ctx).WithName("instance-pitr")

	sqlBin := o.MysqlPath
	if sqlBin == "" {
		sqlBin = bt.SQLClientBinary()
	}
	pr, pw, err := os.Pipe()
	if err != nil {
		return nil, fmt.Errorf("pitr: creating the replay stream: %w", err)
	}
	apply := exec.CommandContext(ctx, sqlBin, o.replayClientArgs()...)
	apply.Stdin = pr
	// MYSQL_PWD keeps the (empty here) password off the argv; the connection is
	// established under --skip-grant-tables, before grant checking exists.
	apply.Env = append(os.Environ(), "MYSQL_PWD="+o.RootPassword)
	applyOut, applyErr := newProcessLogWriters(log.WithName(sqlBin))
	apply.Stdout = applyOut
	apply.Stderr = applyErr

	err = apply.Start()
	// The client holds its own copy of the read end; keeping ours open would
	// keep the stream writable after the client is gone.
	_ = pr.Close()
	if err != nil {
		_ = pw.Close()
		return nil, fmt.Errorf("pitr: starting %s: %w", sqlBin, err)
	}
	if _, err := pw.Write([]byte(replayPrologue)); err != nil {
		// A write fails only once the read side is gone, i.e. the client exited;
		// reap it before reporting.
		_ = pw.Close()
		_ = apply.Wait()
		return nil, fmt.Errorf("pitr: priming %s stream: %w", sqlBin, err)
	}
	return &replaySession{o: o, bt: bt, sqlBin: sqlBin, apply: apply, pw: pw}, nil
}

// streamChunk runs the binlog client for one bounded set of files into the
// session's persistent SQL client, decoding the archived binlogs and applying
// them to the temporary server. It is invoked once per replay chunk (MariaDB
// positional recovery streams several in sequence against the same session);
// the binlog client's stderr is captured as structured logs, while the binlog
// stream itself is a data path and is never logged.
func (s *replaySession) streamChunk(ctx context.Context, replayArgs []string) error {
	log := logf.FromContext(ctx).WithName("instance-pitr")

	decodeBin := s.o.MysqlbinlogPath
	if decodeBin == "" {
		decodeBin = s.bt.BinlogClientBinary()
	}
	decode := exec.CommandContext(ctx, decodeBin, replayArgs...)
	decode.Stdout = s.pw
	_, decodeErrW := newProcessLogWriters(log.WithName(decodeBin))
	decode.Stderr = decodeErrW

	if err := decode.Start(); err != nil {
		return fmt.Errorf("pitr: starting %s: %w", decodeBin, err)
	}
	if decErr := decode.Wait(); decErr != nil {
		return fmt.Errorf("pitr: %s: %w", decodeBin, decErr)
	}
	return nil
}

// finish closes the replay stream and reaps the SQL client. It must be called
// exactly once per session (applyReplay defers it).
func (s *replaySession) finish() error {
	_ = s.pw.Close() // EOF: the client drains any remaining stream and exits
	appErr := s.apply.Wait()
	if appErr != nil {
		return fmt.Errorf("pitr: %s apply: %w", s.sqlBin, appErr)
	}
	return nil
}
