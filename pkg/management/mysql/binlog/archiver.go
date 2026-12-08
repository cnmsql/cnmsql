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
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	mysqlv1alpha1 "github.com/cnmsql/cnmsql/api/v1alpha1"
	"github.com/cnmsql/cnmsql/pkg/management/mysql/objectstore"
)

// ErrCollision is returned when a binlog about to be uploaded would clobber an
// existing, byte-different object at the same key. It means a server_uuid
// uniqueness invariant broke (a cloned auto.cnf or a RESET MASTER reusing a
// name) and must surface loudly rather than silently overwrite the archive.
var ErrCollision = errors.New("binlog: archive key already holds a different object")

// ErrNotCurrentPrimary is returned by a primary archive pass while the
// instance's Cluster view does not name it status.currentPrimary yet: until
// then it does not know the generation that fences its index writes.
var ErrNotCurrentPrimary = errors.New("binlog: the cluster does not name this instance its current primary yet")

// ErrSuperseded is returned by a primary index write when the stored index
// carries a newer primary generation: another primary owns the index now, and
// this one was demoted and is finishing a pass.
var ErrSuperseded = errors.New("binlog: a newer primary writes the archive index")

// AuthoritySource reports the status.currentPrimaryGeneration of this instance
// while its Cluster view names it status.currentPrimary; ok is false otherwise.
type AuthoritySource func() (generation int64, ok bool)

// Store is the subset of objectstore.Client the archiver needs. It is an
// interface so the archiver is unit-testable with an in-memory fake.
type Store interface {
	Upload(ctx context.Context, bucket, key string, r io.Reader, size int64, contentType string) error
	PutJSON(ctx context.Context, bucket, key string, v any) error
	GetJSON(ctx context.Context, bucket, key string, v any) error
	GetJSONIfExists(ctx context.Context, bucket, key string, v any) (bool, error)
	Exists(ctx context.Context, bucket, key string) (bool, error)
	ListObjects(ctx context.Context, bucket, prefix string, recursive bool) ([]objectstore.ObjectInfo, error)
}

// Scanner extracts a file's GTID/timestamp summary. The real implementation
// runs mysqlbinlog; tests inject a fake.
type Scanner func(ctx context.Context, path string) (ScanResult, error)

// Archiver ships rotated binary-log files from the local datadir to the object
// store, keeping a gapless, GTID-addressable archive. It is the in-Pod engine
// the run loop drives while the instance is the current primary.
type Archiver struct {
	store       Store
	objectStore mysqlv1alpha1.S3ObjectStore
	clusterName string
	// clusterUID returns the owning Cluster's UID, or "" while unknown.
	clusterUID   func() string
	instanceName string
	serverUUID   string
	binlogDir    string
	scan         Scanner
	now          func() time.Time
	newSet       func() gtidOps
	// forks snapshots the authority the fork check compares segments against;
	// nil disables the check.
	forks ForkSource
	// authority fences the primary's index writes (see AuthoritySource); nil
	// treats the archiver as an unfenced primary of generation zero.
	authority AuthoritySource
	// verified memoizes files this process has already proven byte-identical to
	// their archived copy, so a steady-state pass costs one stat per file instead
	// of re-decoding and re-hashing the whole retained set on every tick.
	verified map[string]archivedStamp
	// deferredScans memoizes the scan of files a drain filter deferred. A
	// disowned tail is deferred forever, and decoding it with mysqlbinlog on
	// every tick would cost a full read of the file every poll interval.
	deferredScans map[string]scannedStamp
	// index is the archive index as this primary last wrote it. The writable
	// primary is the index's only writer (design 047): it loads the index once
	// per writable stretch (see loadIndex) and from then on its copy is the
	// truth, so a stale read on a store without read-after-write consistency
	// can never erase an entry. nil until loaded, and again once the instance
	// stops being writable or a newer primary took the index over. indexStored
	// is false while no index exists in the store.
	index       *objectstore.ArchiveIndex
	indexStored bool
	// request and disowned are the retention request and the dead-branch
	// record as last read, applied on every index write; refreshedAt is when
	// they were read and the other segments last caught up (see refresh).
	request     objectstore.RetentionRequest
	disowned    objectstore.ArchiveDisowned
	refreshedAt time.Time
	// retired holds this segment's files retention expired, with their GTID
	// sets: they left the index for good, and the archiver neither lists nor
	// ships them again while they stay on disk (see notePosted).
	retired map[string]string
	// skipCovered makes the primary leave out the binlogs whose transactions
	// the archive already holds (see archiveCovers). covered memoizes the scan
	// of the files left out, which are judged again on every pass: the
	// coverage can shrink.
	skipCovered bool
	covered     map[string]scannedStamp
}

// scannedStamp is a scan result together with the identity of the file it was
// taken from.
type scannedStamp struct {
	info os.FileInfo
	scan ScanResult
}

// archivedStamp records the identity a file had when it was proven archived,
// together with the manifest that describes it. A rotated binlog is immutable,
// so an unchanged identity means the proof still holds; anything else re-runs
// the full verification, including the collision check.
type archivedStamp struct {
	info os.FileInfo
	meta objectstore.BinlogMetadata
}

// matches reports whether a file is still the one a scan was taken from.
func (s scannedStamp) matches(fi os.FileInfo) bool {
	return archivedStamp{info: s.info}.matches(fi)
}

// matches reports whether a file is still the one this stamp was taken from.
// os.SameFile compares device and inode, so a RESET MASTER that recreates a
// binlog under a reused name fails the check even if the replacement happens to
// have the same length and timestamp, and the collision check runs.
func (s archivedStamp) matches(fi os.FileInfo) bool {
	return os.SameFile(s.info, fi) &&
		s.info.Size() == fi.Size() &&
		s.info.ModTime().Equal(fi.ModTime())
}

// ArchiverOptions configures an Archiver.
type ArchiverOptions struct {
	Store       Store
	ObjectStore mysqlv1alpha1.S3ObjectStore
	ClusterName string
	// ClusterUID returns the owning Cluster's metadata.uid, stamped on every
	// index write so retention can tell this cluster's archive from another
	// one at the same location. It may return "" (not observed yet), which
	// leaves the stamp alone; nil never stamps.
	ClusterUID   func() string
	InstanceName string
	// ServerUUID partitions this instance's segment of the archive.
	ServerUUID string
	// BinlogDir is the directory holding the local binary-log files.
	BinlogDir string
	// Scan extracts GTID/timestamps from a file; defaults to nil and must be set.
	Scan Scanner
	// Now is the clock; defaults to time.Now.
	Now func() time.Time
	// NewSet returns a fresh GTIDOps accumulator for this archiver's engine.
	// Defaults to a MySQL (replication.GTIDSet-backed) set.
	NewSet func() GTIDOps
	// Forks snapshots what the surviving timeline holds for the fork check run
	// on every index write and by CheckForks. Nil disables fork checks.
	Forks ForkSource
	// Authority fences the primary's index writes with its primary generation.
	Authority AuthoritySource
	// SkipCovered makes the primary (ArchivePending) leave out the binlogs
	// whose transactions the archive already holds: what a promoted replica
	// re-logged from a primary that archived it. It judges MySQL GTID sets,
	// so it stays off on MariaDB.
	SkipCovered bool
}

// NewArchiver builds an Archiver from validated options.
func NewArchiver(opts ArchiverOptions) (*Archiver, error) {
	if opts.Store == nil {
		return nil, fmt.Errorf("binlog: archiver store is required")
	}
	if opts.ClusterName == "" || opts.ServerUUID == "" {
		return nil, fmt.Errorf("binlog: cluster name and server uuid are required")
	}
	if opts.BinlogDir == "" {
		return nil, fmt.Errorf("binlog: binlog dir is required")
	}
	if opts.Scan == nil {
		return nil, fmt.Errorf("binlog: scanner is required")
	}
	now := opts.Now
	if now == nil {
		now = time.Now
	}
	newSet := opts.NewSet
	if newSet == nil {
		newSet = newMysqlGTIDSet
	}
	return &Archiver{
		store:         opts.Store,
		objectStore:   opts.ObjectStore,
		clusterName:   opts.ClusterName,
		clusterUID:    opts.ClusterUID,
		instanceName:  opts.InstanceName,
		serverUUID:    opts.ServerUUID,
		binlogDir:     opts.BinlogDir,
		scan:          opts.Scan,
		now:           now,
		newSet:        newSet,
		forks:         opts.Forks,
		authority:     opts.Authority,
		verified:      make(map[string]archivedStamp),
		retired:       make(map[string]string),
		deferredScans: make(map[string]scannedStamp),

		skipCovered: opts.SkipCovered,
		covered:     make(map[string]scannedStamp),
	}, nil
}

// ArchiveResult summarizes one ArchivePending pass.
type ArchiveResult struct {
	// Archived lists the binlog basenames newly shipped this pass.
	Archived []string
	// LastArchivedBinlog and LastArchivedGTID reflect the advanced frontier.
	LastArchivedBinlog string
	LastArchivedGTID   string
	// CoveredGTIDSet is this segment's cumulative covered GTID set.
	CoveredGTIDSet string
	// LastArchivedTime is when the most recent file finished archiving.
	LastArchivedTime time.Time
	// Files lists every rotated file the pass proved archived, in sequence
	// order, with the GTIDs it holds. The purge gate reads it to decide how far
	// the replicas let it go.
	Files []ArchivedFile
	// ForkCheck reports the fork check run with the pass's last index write;
	// nil when the pass wrote no index.
	ForkCheck *ForkReport
	// Deferred names the file a drain filter refused, which stopped the pass;
	// empty when nothing was deferred.
	Deferred string
}

// FileFilter decides whether a file about to be uploaded may enter the archive,
// given its scan. Refusing defers the file and stops the pass there, so a later
// file never moves the frontier past it.
type FileFilter func(name string, scan ScanResult) (bool, error)

// ForkReport is the outcome of one fork check over the archive index.
type ForkReport struct {
	// Checked is true when the check compared every foreign segment against an
	// authority; CheckedAt is when, and Generation the primary generation it
	// ran under (see AuthoritySource).
	Checked    bool
	CheckedAt  time.Time
	Generation int64
	// Superseded is true when a primary with a newer generation already wrote
	// the index, so this one did not judge it.
	Superseded bool
	// Retracted names the segments whose fork record shrank because the
	// surviving timeline holds some of its transactions again.
	Retracted []string
	// Disowned is the index's MySQL disowned set (see ArchiveIndex.Disowned).
	Disowned string
	// Gaps are the stretches of the timeline the archive is missing (see
	// ArchiveGaps); Covered is the index's MySQL covered set.
	Gaps    []string
	Covered string
	// ArchivedThrough is the stamp this check wrote, zero when it wrote none.
	ArchivedThrough time.Time
	// Timeline is the MariaDB primary timeline the index carries.
	Timeline []objectstore.ArchiveEpoch
	// Read is true when the report comes from a read of the index, so Forks and
	// OldestSegmentPosition describe it; false when nothing was read.
	Read bool
	// Forks are the fork records the index carries after the check (or as read,
	// when no check ran), not only those this check added.
	Forks []SegmentFork
	// OldestSegmentPosition is the lowest MariaDB position any segment reached
	// (see OldestSegmentPosition); empty on MySQL.
	OldestSegmentPosition string
	// Err is why the check could not run, if it failed.
	Err error
}

// ArchivedFile is one binlog whose transactions are known to be in the object
// store: archived by this instance, or left out because the archive already
// held them.
type ArchivedFile struct {
	Name    string
	GTIDSet string
}

// ArchivePending ships every rotated, not-yet-archived binlog in the provided
// list (which must already be MarkActive'd) in sequence order, advancing the
// per-segment status as it goes. The active log is never touched. It returns
// the resulting frontier or the first error; on error the frontier is not
// advanced past the file that failed.
func (a *Archiver) ArchivePending(ctx context.Context, logs []BinaryLog) (ArchiveResult, error) {
	generation, ok := a.Authority()
	if !ok {
		return ArchiveResult{}, ErrNotCurrentPrimary
	}
	return a.archivePending(ctx, logs, nil, &forkPass{source: a.forks, primary: true, generation: generation})
}

// Authority reports the generation this archiver writes the index under as the
// primary, and whether its Cluster view names it the current primary.
func (a *Archiver) Authority() (int64, bool) {
	if a.authority == nil {
		return 0, true
	}
	return a.authority()
}

// DrainPending is ArchivePending for a former primary draining the tail it
// stranded: every file to upload must pass allow first, and it never writes
// the index. The primary is the index's only writer and folds the drained files
// in from this segment's status (see catchUp). A demoted instance is not the
// authority on what the surviving timeline holds either; judging the live
// primary's segment against its own executed set would record transactions it
// simply has not replicated yet.
func (a *Archiver) DrainPending(ctx context.Context, logs []BinaryLog, allow FileFilter) (ArchiveResult, error) {
	return a.archivePending(ctx, logs, allow, &forkPass{})
}

// ChecksForks reports whether this archiver runs fork checks at all.
func (a *Archiver) ChecksForks() bool { return a.forks != nil }

func (a *Archiver) archivePending(
	ctx context.Context, logs []BinaryLog, allow FileFilter, pass *forkPass,
) (result ArchiveResult, err error) {
	bucket := a.objectStore.Bucket

	if pass.primary {
		if err := a.loadIndex(ctx); err != nil {
			return ArchiveResult{}, err
		}
	}
	status, err := a.loadStatus(ctx, bucket)
	if err != nil {
		return ArchiveResult{}, err
	}
	covered := a.newSet()
	if err := covered.Parse(status.CoveredGTIDSet); err != nil {
		return ArchiveResult{}, fmt.Errorf("binlog: parsing covered gtid set: %w", err)
	}

	result = ArchiveResult{
		LastArchivedBinlog: status.LastArchivedBinlog,
		LastArchivedGTID:   status.LastArchivedGTID,
		CoveredGTIDSet:     status.CoveredGTIDSet,
	}

	defer func() { result.ForkCheck = pass.report }()
	archivable := Archivable(logs)
	a.forgetCovered(archivable)
	a.forgetRetired(archivable)
	for _, l := range archivable {
		select {
		case <-ctx.Done():
			return result, ctx.Err()
		default:
		}

		if gtids, ok := a.retired[l.Name]; ok {
			// Expired and out of the index: nothing to ship or list. The purge
			// gate may still recycle it, once replicas applied it.
			if gtids != "" {
				result.Files = append(result.Files, ArchivedFile{Name: l.Name, GTIDSet: gtids})
			}
			continue
		}

		meta, archived, deferred, err := a.archiveFile(ctx, bucket, l, allow)
		if errors.Is(err, errCovered) {
			// Nothing to ship or record, and the frontier moves past it: the
			// purge gate and the pending count treat it as archived.
			result.Files = append(result.Files, ArchivedFile{Name: l.Name, GTIDSet: meta.GTIDSet})
			result.LastArchivedBinlog = l.Name
			continue
		}
		if err != nil {
			return result, err
		}
		if deferred {
			result.Deferred = l.Name
			return result, nil
		}
		if archived {
			result.Archived = append(result.Archived, l.Name)
		}
		result.Files = append(result.Files, ArchivedFile{Name: l.Name, GTIDSet: meta.GTIDSet})

		// Whether freshly archived or already present, fold its coverage into the
		// segment frontier so a resumed pass converges.
		fileSet := a.newSet()
		if err := fileSet.Parse(meta.GTIDSet); err != nil {
			return result, fmt.Errorf("binlog: parsing file gtid set for %q: %w", l.Name, err)
		}
		priorCovered := covered.String()
		covered.Union(fileSet)
		// A file already present whose coverage the persisted status already
		// records leaves nothing to commit. Recomputing the same status and index
		// objects on every tick would be two object-store writes per retained file
		// forever, so only write when this pass actually moved something. A crash
		// between the manifest and the status write lands here with coverage still
		// missing, which makes the union change and the writes happen. One between
		// the status and the index write leaves the coverage recorded but the file
		// out of the primary's index, which the check against it catches.
		advanced := archived || covered.String() != priorCovered ||
			(status.FirstGTID == "" && meta.FirstGTID != "") ||
			(pass.primary && !a.index.Lists(a.serverUUID, l.Name) && !a.request.Names(a.serverUUID, l.Name))

		result.LastArchivedBinlog = l.Name
		if meta.LastGTID != "" {
			result.LastArchivedGTID = meta.LastGTID
		}
		result.CoveredGTIDSet = covered.String()
		result.LastArchivedTime = meta.ArchivedAt

		// Record the segment's first GTID once: it anchors the segment's per-domain
		// range start for recovery's gap-stitching.
		if status.FirstGTID == "" && meta.FirstGTID != "" {
			status.FirstGTID = meta.FirstGTID
		}
		// The status names the segment's newest file, which the primary's
		// catch-up walks to (see catchUp): an older file shipped again (one
		// retention found dangling) must not move it back.
		if !olderBinlog(l.Name, status.LastArchivedBinlog) {
			status.LastArchivedBinlog = l.Name
			if meta.LastGTID != "" {
				status.LastArchivedGTID = meta.LastGTID
			}
		}
		status.CoveredGTIDSet = result.CoveredGTIDSet
		if !advanced {
			continue
		}
		status.UpdatedAt = a.now()
		statusKey := objectstore.ArchiveStatusKey(a.objectStore, a.clusterName, a.serverUUID)
		if err := a.store.PutJSON(ctx, bucket, statusKey, status); err != nil {
			return result, fmt.Errorf("binlog: writing archive status: %w", err)
		}
		if !pass.primary {
			continue
		}
		if err := a.updateIndex(ctx, status, meta, pass); err != nil {
			return result, err
		}
	}

	return result, nil
}

// archiveFile archives a single rotated file. It returns the file's manifest,
// whether it was freshly uploaded (false ⇒ already archived), whether allow
// deferred it (nothing uploaded), and any error.
// Commit order is bytes → manifest, so a present manifest means a complete
// archive; a present body without manifest is a partial upload that is retried.
func (a *Archiver) archiveFile(
	ctx context.Context, bucket string, l BinaryLog, allow FileFilter,
) (objectstore.BinlogMetadata, bool, bool, error) {
	meta, archived, err := a.archiveFileAllowed(ctx, bucket, l, allow)
	if errors.Is(err, errDeferred) {
		return objectstore.BinlogMetadata{}, false, true, nil
	}
	return meta, archived, false, err
}

// errDeferred is archiveFileAllowed's internal signal that allow refused the
// file.
var errDeferred = errors.New("binlog: file deferred")

// errCovered is archiveFileAllowed's internal signal that the primary left the
// file out because the archive holds its transactions. The manifest returned
// with it carries only the file's GTID set. Unlike a deferred file it does not
// stop the pass.
var errCovered = errors.New("binlog: archive already holds the file's transactions")

func (a *Archiver) archiveFileAllowed(
	ctx context.Context, bucket string, l BinaryLog, allow FileFilter,
) (objectstore.BinlogMetadata, bool, error) {
	keys, err := objectstore.BuildBinlogKeys(a.objectStore, a.clusterName, a.serverUUID, l.Name)
	if err != nil {
		return objectstore.BinlogMetadata{}, false, err
	}
	path := filepath.Join(a.binlogDir, l.Name)

	// A rotated log we already proved archived in this process cannot have
	// changed, so re-reading it would buy nothing. Confirm its identity with a
	// stat and reuse the manifest we recorded. Retention is unbounded when the
	// purge gate is off, so this is what keeps a pass O(new files) rather than
	// O(everything still on disk).
	st, err := os.Stat(path)
	if err != nil {
		return objectstore.BinlogMetadata{}, false, fmt.Errorf("binlog: stat %q: %w", l.Name, err)
	}
	if stamp, ok := a.verified[l.Name]; ok && stamp.matches(st) {
		return stamp.meta, false, nil
	}
	skipping := allow == nil && a.skipCovered
	if skipping {
		if meta, err := a.stillCovered(ctx, l.Name, st); err != nil {
			return meta, false, err
		}
	}

	// Check the archive before reading the file. A manifest means this file
	// landed on a prior pass, and then only its hash is needed — to prove the
	// bytes still match what was shipped. Decoding it with mysqlbinlog is only
	// worthwhile for a file we are about to upload, which is the one case that
	// needs a fresh GTID range and timestamps for the manifest.
	existsManifest, err := a.store.Exists(ctx, bucket, keys.ManifestKey)
	if err != nil {
		return objectstore.BinlogMetadata{}, false, err
	}
	if existsManifest {
		var prior objectstore.BinlogMetadata
		if err := a.store.GetJSON(ctx, bucket, keys.ManifestKey, &prior); err != nil {
			return objectstore.BinlogMetadata{}, false,
				fmt.Errorf("binlog: reading existing manifest %q: %w", keys.ManifestKey, err)
		}
		sum, _, err := hashFile(path)
		if err != nil {
			return objectstore.BinlogMetadata{}, false, err
		}
		if prior.SHA256 != "" && prior.SHA256 != sum {
			return objectstore.BinlogMetadata{}, false, fmt.Errorf("%w: %s (uuid %s): stored sha %s != local %s",
				ErrCollision, l.Name, a.serverUUID, prior.SHA256, sum)
		}
		// Byte-identical: already archived, nothing to do.
		a.verified[l.Name] = archivedStamp{info: st, meta: prior}
		return prior, false, nil
	}

	var scanRes ScanResult
	if cached, ok := a.deferredScans[l.Name]; ok && cached.matches(st) {
		scanRes = cached.scan
	} else {
		if scanRes, err = a.scan(ctx, path); err != nil {
			return objectstore.BinlogMetadata{}, false, fmt.Errorf("binlog: scanning %q: %w", l.Name, err)
		}
	}
	if allow != nil {
		ok, err := allow(l.Name, scanRes)
		if err != nil {
			return objectstore.BinlogMetadata{}, false, fmt.Errorf("binlog: evaluating %q for the archive: %w", l.Name, err)
		}
		if !ok {
			a.deferredScans[l.Name] = scannedStamp{info: st, scan: scanRes}
			return objectstore.BinlogMetadata{}, false, errDeferred
		}
	}
	delete(a.deferredScans, l.Name)
	if skipping {
		if meta, err := a.leaveOutIfCovered(ctx, l.Name, scannedStamp{info: st, scan: scanRes}); err != nil {
			return meta, false, err
		}
	}
	sum, size, err := hashFile(path)
	if err != nil {
		return objectstore.BinlogMetadata{}, false, err
	}

	seq, _ := ParseSequence(l.Name)
	meta := objectstore.BinlogMetadata{
		ClusterName:    a.clusterName,
		ServerUUID:     a.serverUUID,
		InstanceName:   a.instanceName,
		BinlogName:     l.Name,
		Sequence:       seq,
		FirstGTID:      scanRes.FirstGTID,
		LastGTID:       scanRes.LastGTID,
		GTIDSet:        scanRes.GTIDSet,
		PreviousGTIDs:  scanRes.PreviousGTIDs,
		FirstEventTime: scanRes.FirstEventTime,
		LastEventTime:  scanRes.LastEventTime,
		SizeBytes:      size,
		SHA256:         sum,
		ArchivedAt:     a.now(),
	}

	// Upload the raw bytes, then the manifest. A crash between the two leaves a
	// body with no manifest, which the next pass retries (idempotent overwrite).
	f, err := os.Open(path)
	if err != nil {
		return objectstore.BinlogMetadata{}, false, fmt.Errorf("binlog: opening %q: %w", path, err)
	}
	defer func() { _ = f.Close() }()
	if err := a.store.Upload(ctx, bucket, keys.BinlogKey, f, size, "application/octet-stream"); err != nil {
		return objectstore.BinlogMetadata{}, false, fmt.Errorf("binlog: uploading %q: %w", l.Name, err)
	}
	if err := a.store.PutJSON(ctx, bucket, keys.ManifestKey, meta); err != nil {
		return objectstore.BinlogMetadata{}, false, fmt.Errorf("binlog: writing manifest for %q: %w", l.Name, err)
	}
	a.verified[l.Name] = archivedStamp{info: st, meta: meta}
	return meta, true, nil
}

// HasSegment reports whether this instance has already archived under its
// current identity, i.e. it owns a segment in the archive.
//
// It is what distinguishes a former primary holding its own un-shipped tail from
// a replica that merely re-logs someone else's history: only an instance that
// archived while it was primary has a segment keyed by its server identity. The
// drain path (see Loop.tick) uses it to stay silent on every never-promoted
// replica, so no replica's redundant copy of the timeline is ever uploaded.
func (a *Archiver) HasSegment(ctx context.Context) (bool, error) {
	status, err := a.loadStatus(ctx, a.objectStore.Bucket)
	if err != nil {
		return false, err
	}
	return status.LastArchivedBinlog != "", nil
}

// loadStatus reads this segment's archive status, returning a fresh zero status
// when none exists yet.
func (a *Archiver) loadStatus(ctx context.Context, bucket string) (objectstore.ArchiveStatus, error) {
	key := objectstore.ArchiveStatusKey(a.objectStore, a.clusterName, a.serverUUID)
	exists, err := a.store.Exists(ctx, bucket, key)
	if err != nil {
		return objectstore.ArchiveStatus{}, err
	}
	status := objectstore.ArchiveStatus{
		ClusterName:  a.clusterName,
		ServerUUID:   a.serverUUID,
		InstanceName: a.instanceName,
	}
	if !exists {
		return status, nil
	}
	if err := a.store.GetJSON(ctx, bucket, key, &status); err != nil {
		return objectstore.ArchiveStatus{}, fmt.Errorf("binlog: reading archive status: %w", err)
	}
	return status, nil
}

// updateIndex folds one just-archived file into the cluster-level archive index,
// the discovery/ordering record recovery walks across all server UUIDs. The
// file's name and its GTID coverage advance together in this single write, so the
// segment's file list and its covered set can never disagree: a GTID counts as
// covered only once the file that carries it is in seg.Binlogs.
//
// It must not copy the per-segment status's cumulative covered set into the
// segment. Status is committed in a separate object one step earlier, so a crash
// between the two (followed by the file leaving the local listing, e.g. mysqld
// expiring it) would leave the segment claiming coverage for a file its list no
// longer names, and recovery would silently skip a GTID range it believes it has.
// Folding only fileGTIDSet — the coverage of the file being added — keeps the two
// in lockstep. Union is idempotent, so retries and resumes are safe.
func (a *Archiver) updateIndex(
	ctx context.Context, status objectstore.ArchiveStatus, file objectstore.BinlogMetadata, pass *forkPass,
) error {
	err := a.writeIndex(ctx, pass.generation, func(index *objectstore.ArchiveIndex) (bool, error) {
		// A file the request names stays out until retention withdraws it:
		// listed again, the next write would drop it, and retention deletes a
		// file only in the moments the index does not list it.
		if !a.request.Names(a.serverUUID, file.BinlogName) {
			if err := a.foldFile(index, status, file); err != nil {
				return false, err
			}
		}
		if pass.generation > index.Generation {
			index.Generation = pass.generation
		}
		// This write carries the index anyway, so check the seams on it: a
		// fork that landed late is caught on the primary's next write.
		_, report := a.checkForks(ctx, index, pass)
		if report.Checked {
			index.ForkCheck = &objectstore.ArchiveForkCheck{CheckedAt: report.CheckedAt, CheckedBy: a.forkIdentity()}
		}
		pass.report = &report
		return true, nil
	})
	if errors.Is(err, ErrSuperseded) {
		pass.report = &ForkReport{Superseded: true}
	}
	if err != nil {
		return fmt.Errorf("binlog: updating archive index: %w", err)
	}
	return nil
}

// loadIndex loads the archive index into memory once per writable stretch and
// catches it up with every segment's status (see catchUp): the copy read may be
// a stale one, older than the last writes of this or a former primary.
func (a *Archiver) loadIndex(ctx context.Context) error {
	if a.index != nil {
		return nil
	}
	var index objectstore.ArchiveIndex
	key := objectstore.ArchiveIndexKey(a.objectStore, a.clusterName)
	exists, err := a.store.GetJSONIfExists(ctx, a.objectStore.Bucket, key, &index)
	if err != nil {
		return fmt.Errorf("binlog: reading archive index: %w", err)
	}
	if _, err := a.catchUp(ctx, &index, true); err != nil {
		return err
	}
	// What the operator posted is read with the index, so the first pass of a
	// writable stretch already leaves out the files retention asked to drop.
	request, record, err := a.readPosted(ctx)
	if err != nil {
		return err
	}
	a.index, a.indexStored = &index, exists
	a.notePosted(request, record)
	return nil
}

// ForgetIndex drops the in-memory index. An instance that stops being writable
// is no longer the index's writer, and one promoted again loads it afresh.
func (a *Archiver) ForgetIndex() {
	a.index, a.indexStored = nil, false
	a.request, a.disowned, a.refreshedAt = objectstore.RetentionRequest{}, objectstore.ArchiveDisowned{}, time.Time{}
}

// indexRefresh bounds how often the primary reads what the operator posted
// for the index and catches up the other segments. An idle primary retries a
// fork check it cannot run on every tick, and these reads must not follow it;
// retention posts once an hour.
const indexRefresh = 5 * time.Minute

// writeIndex applies mutate to a copy of the in-memory index, together with
// what the operator asked for and the other segments archived (see refresh),
// and writes it. The copy
// becomes the in-memory index once the write succeeded, so a failed write is
// retried with the same change on the next pass. mutate reports whether there
// is anything to write.
//
// Before writing it reads the stored index for its generation alone: a newer
// one means a newer primary owns the index, and this one stops writing it
// (ErrSuperseded). A stale read only shows an older generation, so the fence
// never fires wrongly. A copy loaded with a newer generation is refused the
// same way, and reloaded on the next pass.
func (a *Archiver) writeIndex(
	ctx context.Context, generation int64, mutate func(*objectstore.ArchiveIndex) (bool, error),
) error {
	if err := a.loadIndex(ctx); err != nil {
		return err
	}
	// A copy a newer generation stamped is not this primary's to write back,
	// whatever the stored index says by now: writing it would republish that
	// generation, and fence this primary out of its own index.
	if a.index.Generation > generation {
		a.ForgetIndex()
		return ErrSuperseded
	}
	next, err := a.index.Clone()
	if err != nil {
		return err
	}
	refreshed, err := a.refresh(ctx, next)
	if err != nil {
		return err
	}
	requested, err := a.applyRequests(next)
	if err != nil {
		return err
	}
	write, err := mutate(next)
	if err != nil {
		return err
	}
	if !write && !requested && !refreshed {
		return nil
	}
	bucket := a.objectStore.Bucket
	key := objectstore.ArchiveIndexKey(a.objectStore, a.clusterName)
	var stored struct {
		Generation int64 `json:"generation"`
	}
	if _, err := a.store.GetJSONIfExists(ctx, bucket, key, &stored); err != nil {
		return fmt.Errorf("binlog: reading archive index generation: %w", err)
	}
	if stored.Generation > generation {
		a.ForgetIndex()
		return ErrSuperseded
	}
	next.ClusterName = a.clusterName
	if a.clusterUID != nil {
		if uid := a.clusterUID(); uid != "" {
			next.ClusterUID = uid
		}
	}
	next.UpdatedAt = a.now()
	if err := a.store.PutJSON(ctx, bucket, key, next); err != nil {
		return fmt.Errorf("binlog: writing archive index: %w", err)
	}
	a.index, a.indexStored = next, true
	return nil
}

// refresh reads, at most once per indexRefresh, what the operator posted for
// the index through the objects it alone writes (design 047): the files
// retention wants dropped, and the transactions dead-branch base backups hold.
// It also catches up the other segments, whose drained files (MariaDB) only
// reach the index this way. It reports whether the catch-up folded anything.
// The operator rebuilds its objects or only grows them, so a stale copy read
// here only delays a change.
func (a *Archiver) refresh(ctx context.Context, index *objectstore.ArchiveIndex) (bool, error) {
	if !a.refreshedAt.IsZero() && a.now().Sub(a.refreshedAt) < indexRefresh {
		return false, nil
	}
	request, record, err := a.readPosted(ctx)
	if err != nil {
		return false, err
	}
	caught, err := a.catchUp(ctx, index, false)
	if err != nil {
		return false, err
	}
	a.notePosted(request, record)
	return caught, nil
}

// readPosted reads the retention request and the dead-branch record the
// operator posted for the index.
func (a *Archiver) readPosted(ctx context.Context) (objectstore.RetentionRequest, objectstore.ArchiveDisowned, error) {
	bucket := a.objectStore.Bucket
	var request objectstore.RetentionRequest
	if _, err := a.store.GetJSONIfExists(ctx, bucket,
		objectstore.RetentionRequestKey(a.objectStore, a.clusterName), &request); err != nil {
		return request, objectstore.ArchiveDisowned{}, fmt.Errorf("binlog: reading retention request: %w", err)
	}
	var record objectstore.ArchiveDisowned
	if _, err := a.store.GetJSONIfExists(ctx, bucket,
		objectstore.DisownedRecordKey(a.objectStore, a.clusterName), &record); err != nil {
		return request, record, fmt.Errorf("binlog: reading dead-branch record: %w", err)
	}
	return request, record, nil
}

// notePosted adopts what the operator posted (see readPosted), and acts on
// what the request says about this segment's own files:
//
//   - an expired file is retired: it never comes back to the index, and is not
//     shipped again once retention deleted it, while mysqld keeps it on disk;
//   - a dangling one (its manifest is gone) is proven again against the store
//     on the next pass, which ships it again if it is still on disk. Retention
//     withdraws it once its manifest is back, and the next pass lists it.
func (a *Archiver) notePosted(request objectstore.RetentionRequest, record objectstore.ArchiveDisowned) {
	a.request, a.disowned, a.refreshedAt = request, record, a.now()
	for _, name := range request.Binlogs[a.serverUUID] {
		stamp, proven := a.verified[name]
		delete(a.verified, name)
		if request.IsDangling(a.serverUUID, name) {
			// A request written before retention told the two apart may have
			// retired it: a dangling file is shipped again, not retired.
			delete(a.retired, name)
			continue
		}
		if _, ok := a.retired[name]; ok {
			continue
		}
		// The GTID set lets the purge gate recycle the file; one never proven
		// in this process is left to mysqld's own expiry.
		gtids := ""
		if proven {
			gtids = stamp.meta.GTIDSet
		}
		a.retired[name] = gtids
	}
}

// forgetRetired drops the retired files that are no longer on disk.
func (a *Archiver) forgetRetired(listed []BinaryLog) {
	if len(a.retired) == 0 {
		return
	}
	present := make(map[string]struct{}, len(listed))
	for _, l := range listed {
		present[l.Name] = struct{}{}
	}
	for name := range a.retired {
		if _, ok := present[name]; !ok {
			delete(a.retired, name)
		}
	}
}

// olderBinlog reports whether binlog name comes before than in sequence.
func olderBinlog(name, than string) bool {
	n, err := ParseSequence(name)
	if err != nil {
		return false
	}
	t, err := ParseSequence(than)
	return err == nil && n < t
}

// applyRequests applies the retention request and the dead-branch record last
// read (see refresh) and reports whether the index changed. Both are
// idempotent, so applying them on every write costs nothing once done.
func (a *Archiver) applyRequests(index *objectstore.ArchiveIndex) (bool, error) {
	dropped := a.request.Apply(index)
	grew := false
	if a.disowned.GTIDSet != "" || len(a.disowned.Ranges) > 0 {
		if index.Disowned == nil {
			index.Disowned = &objectstore.ArchiveDisowned{}
		}
		var err error
		if grew, err = objectstore.MergeDisowned(index.Disowned, &a.disowned); err != nil {
			return false, fmt.Errorf("binlog: merging dead-branch record: %w", err)
		}
	}
	if dropped {
		if err := a.recomputeCovered(index); err != nil {
			return false, err
		}
	}
	return dropped || grew, nil
}

// catchUp folds into the index the files segments archived that it does not
// list yet, and reports whether it folded any. Each segment's status, written
// before its index write, names its last archived file, and every archived file
// has a manifest; a file between the last one the index lists and the status's
// is folded in when its manifest is there. A file the status covers without a
// manifest was left out (see archiveCovers) and stays out.
//
// It covers every segment with a directory in the archive, found by one
// delimiter listing, not only those the index lists: a stale copy can predate
// a segment entirely (a former primary's first writes just before a failover),
// and nothing else would ever name it. A segment the index lacks is rebuilt
// walking back from its status's last file while manifests exist; one whose
// files retention all deleted has none, and stays out. With own, this
// instance's segment is caught up too. Files retention asked to drop come back
// this way only until the next write applies the request again.
func (a *Archiver) catchUp(ctx context.Context, index *objectstore.ArchiveIndex, own bool) (bool, error) {
	uuids := make([]string, 0, len(index.Segments)+1)
	for _, seg := range index.Segments {
		if own || seg.ServerUUID != a.serverUUID {
			uuids = append(uuids, seg.ServerUUID)
		}
	}
	if _, ok := index.Segment(a.serverUUID); own && !ok {
		uuids = append(uuids, a.serverUUID)
	}
	stored, err := objectstore.ListSegments(ctx, a.store, a.objectStore, a.clusterName)
	if err != nil {
		return false, fmt.Errorf("binlog: listing archive segments: %w", err)
	}
	for _, uuid := range stored {
		if _, ok := index.Segment(uuid); !ok && uuid != a.serverUUID {
			uuids = append(uuids, uuid)
		}
	}
	folded := false
	for _, uuid := range uuids {
		n, err := a.catchUpSegment(ctx, index, uuid)
		if err != nil {
			return false, err
		}
		folded = folded || n > 0
	}
	if !folded {
		return false, nil
	}
	return true, a.recomputeCovered(index)
}

// catchUpSegment folds one segment's unlisted files (see catchUp) and returns
// how many.
func (a *Archiver) catchUpSegment(ctx context.Context, index *objectstore.ArchiveIndex, uuid string) (int, error) {
	bucket := a.objectStore.Bucket
	var status objectstore.ArchiveStatus
	found, err := a.store.GetJSONIfExists(ctx, bucket,
		objectstore.ArchiveStatusKey(a.objectStore, a.clusterName, uuid), &status)
	if err != nil {
		return 0, fmt.Errorf("binlog: reading archive status of segment %s: %w", uuid, err)
	}
	if !found || status.LastArchivedBinlog == "" {
		return 0, nil
	}
	if status.ClusterName != "" && status.ClusterName != a.clusterName {
		// Not this cluster's; the destination guard keeps a prefix to one
		// cluster, so this only skips an object someone else put there.
		return 0, nil
	}
	last, err := ParseSequence(status.LastArchivedBinlog)
	if err != nil {
		return 0, nil
	}
	manifest := func(seq int64) (objectstore.BinlogMetadata, bool, error) {
		name := sequenceName(status.LastArchivedBinlog, seq)
		keys, err := objectstore.BuildBinlogKeys(a.objectStore, a.clusterName, uuid, name)
		if err != nil {
			return objectstore.BinlogMetadata{}, false, err
		}
		var meta objectstore.BinlogMetadata
		found, err := a.store.GetJSONIfExists(ctx, bucket, keys.ManifestKey, &meta)
		if err != nil {
			return objectstore.BinlogMetadata{}, false, fmt.Errorf("binlog: reading manifest %q: %w", keys.ManifestKey, err)
		}
		meta.BinlogName = name
		return meta, found, nil
	}

	var missing []objectstore.BinlogMetadata
	seg, listed := index.Segment(uuid)
	if listed && len(seg.Binlogs) > 0 {
		newest, err := ParseSequence(seg.Binlogs[len(seg.Binlogs)-1])
		if err != nil {
			return 0, nil
		}
		for seq := newest + 1; seq <= last; seq++ {
			meta, ok, err := manifest(seq)
			if err != nil {
				return 0, err
			}
			if ok {
				missing = append(missing, meta)
			}
		}
	} else {
		for seq := last; seq > 0; seq-- {
			meta, ok, err := manifest(seq)
			if err != nil {
				return 0, err
			}
			if !ok {
				break
			}
			missing = append(missing, meta)
		}
		slices.Reverse(missing)
	}
	if len(missing) == 0 {
		return 0, nil
	}
	if !listed {
		index.Segments = append(index.Segments, objectstore.ArchiveSegment{
			ServerUUID:   uuid,
			InstanceName: status.InstanceName,
			StartedAt:    a.now(),
		})
		seg = &index.Segments[len(index.Segments)-1]
	}
	if seg.StartGTIDSet == "" {
		seg.StartGTIDSet = status.FirstGTID
	}
	for _, meta := range missing {
		if err := a.addToSegment(seg, meta); err != nil {
			return 0, err
		}
	}
	seg.EndedAt = a.now()
	return len(missing), nil
}

// sequenceName returns the binlog basename that has the base name and digit
// width of template and the given sequence ("binlog.000004", 7 gives
// "binlog.000007").
func sequenceName(template string, seq int64) string {
	dot := strings.LastIndexByte(template, '.')
	return fmt.Sprintf("%s.%0*d", template[:dot], len(template)-dot-1, seq)
}

// foldFile adds one archived file and its coverage to the index.
func (a *Archiver) foldFile(
	index *objectstore.ArchiveIndex, status objectstore.ArchiveStatus, file objectstore.BinlogMetadata,
) error {
	seg, ok := index.Segment(a.serverUUID)
	if !ok {
		index.Segments = append(index.Segments, objectstore.ArchiveSegment{
			ServerUUID:   a.serverUUID,
			InstanceName: a.instanceName,
			StartedAt:    a.now(),
		})
		seg = &index.Segments[len(index.Segments)-1]
	}
	if seg.StartGTIDSet == "" {
		seg.StartGTIDSet = status.FirstGTID
	}
	seg.EndedAt = a.now()

	if err := a.addToSegment(seg, file); err != nil {
		return err
	}
	return a.recomputeCovered(index)
}

// addToSegment adds one file's name and folds its coverage in the same write,
// so recovery's PlanReplay never sees a covered GTID it has no file to replay.
// Deduplicated so retries and idempotent resumes are safe. The list stays in
// sequence order, the order recovery replays it in: a file restored after a
// later one was added goes back to its place.
func (a *Archiver) addToSegment(seg *objectstore.ArchiveSegment, file objectstore.BinlogMetadata) error {
	fileName, fileGTIDSet := file.BinlogName, file.GTIDSet
	if fileName != "" && !slices.Contains(seg.Binlogs, fileName) {
		at := len(seg.Binlogs)
		if n, err := ParseSequence(fileName); err == nil {
			for at > 0 {
				prev, err := ParseSequence(seg.Binlogs[at-1])
				if err != nil || prev < n {
					break
				}
				at--
			}
		}
		seg.Binlogs = slices.Insert(seg.Binlogs, at, fileName)
	}
	segSet := a.newSet()
	if err := segSet.Parse(seg.GTIDSet); err != nil {
		return fmt.Errorf("binlog: parsing segment gtid set: %w", err)
	}
	fileSet := a.newSet()
	if err := fileSet.Parse(fileGTIDSet); err != nil {
		return fmt.Errorf("binlog: parsing file gtid set for %q: %w", fileName, err)
	}
	segSet.Union(fileSet)
	seg.GTIDSet = segSet.String()
	a.foldSeen(seg, file)
	return nil
}

// foldSeen records in the segment what the server had executed by the end of
// a file (MySQL). Manifests written before the field existed carry no
// Previous-GTIDs set and leave it alone. The record only helps restore tell a
// failback from a dead branch, so a set that does not parse is left out
// rather than failing the archive pass.
func (a *Archiver) foldSeen(seg *objectstore.ArchiveSegment, file objectstore.BinlogMetadata) {
	if !a.skipCovered || file.PreviousGTIDs == "" {
		return
	}
	seen := a.newSet()
	for _, raw := range []string{seg.SeenGTIDSet, file.PreviousGTIDs, file.GTIDSet} {
		set := a.newSet()
		if err := set.Parse(raw); err != nil {
			return
		}
		seen.Union(set)
	}
	seg.SeenGTIDSet = seen.String()
}

// recomputeCovered recomputes the cumulative covered set across every segment.
func (a *Archiver) recomputeCovered(index *objectstore.ArchiveIndex) error {
	cumulative := a.newSet()
	for i := range index.Segments {
		parsed := a.newSet()
		if err := parsed.Parse(index.Segments[i].GTIDSet); err != nil {
			return fmt.Errorf("binlog: parsing segment gtid set: %w", err)
		}
		cumulative.Union(parsed)
	}
	index.CoveredGTIDSet = cumulative.String()
	index.UpdatedAt = a.now()
	return nil
}

// forkPass carries what one archive pass writes the index as: the primary of
// a generation (whose writes stamp it and may run the fork check), or a
// draining former primary (neither).
type forkPass struct {
	source     ForkSource
	primary    bool
	generation int64
	report     *ForkReport
}

// load reads the fork-check authority. It runs for every index write, after
// the segments it judges were folded in, so the authority is never older than
// them.
func (p *forkPass) load(ctx context.Context) (ForkJudge, error) {
	if p.source == nil {
		return nil, nil
	}
	return p.source(ctx)
}

func (a *Archiver) forkIdentity() string {
	return forkCheckIdentity(a.instanceName, a.serverUUID)
}

// checkForks folds into every foreign segment's fork record the transactions
// the surviving timeline does not hold, and reports whether any record grew.
// Its own segment is skipped: it holds only this instance's binlog, which its
// authority contains. The index is only modified when every segment could be
// judged.
func (a *Archiver) checkForks(
	ctx context.Context, index *objectstore.ArchiveIndex, pass *forkPass,
) (bool, ForkReport) {
	report := ForkReport{}
	finish := func() ForkReport {
		report.Read = true
		report.Forks = SegmentForks(index)
		report.OldestSegmentPosition = OldestSegmentPosition(index.Segments)
		if index.Disowned != nil {
			report.Disowned = index.Disowned.GTIDSet
		}
		report.Gaps = ArchiveGaps(index)
		report.Timeline = index.MariaDBTimeline
		if !mariadbArchive(index) {
			report.Covered = index.CoveredGTIDSet
		}
		return report
	}
	if pass.source == nil {
		return false, finish()
	}
	if index.Generation > pass.generation {
		// A newer primary already wrote the index: this one was demoted and is
		// finishing a pass. Its authority no longer speaks for the timeline.
		report.Superseded = true
		return false, finish()
	}
	judge, err := pass.load(ctx)
	if err != nil {
		report.Err = fmt.Errorf("binlog: reading fork check authority: %w", err)
		return false, finish()
	}
	if judge == nil {
		return false, finish()
	}

	now := a.now()
	retractor, _ := judge.(forkRetractor)
	merged := make([]*objectstore.ArchiveFork, len(index.Segments))
	changed := false
	for i := range index.Segments {
		seg := &index.Segments[i]
		merged[i] = seg.Fork
		// Its own segment holds only this instance's binlog, which its
		// authority contains: nothing there is newly disowned. A record on it
		// can still be retracted below.
		if seg.ServerUUID != a.serverUUID {
			delta, err := judge.Judge(*seg)
			if err != nil {
				report.Err = err
				return false, finish()
			}
			fork, grew, err := mergeFork(seg.Fork, delta, judge.Authority(), now, a.forkIdentity())
			if err != nil {
				report.Err = err
				return false, finish()
			}
			merged[i] = fork
			changed = changed || grew
		}
		if retractor == nil || merged[i] == nil {
			continue
		}
		kept, retracted, err := retractFork(merged[i], retractor, judge.Authority())
		if err != nil {
			report.Err = err
			return false, finish()
		}
		if retracted {
			merged[i] = kept
			changed = true
			report.Retracted = append(report.Retracted, seg.ServerUUID)
		}
	}
	disowned, disownedChanged, err := foldDisowned(index.Disowned, index.Segments, merged, retractor)
	if err != nil {
		report.Err = err
		return false, finish()
	}
	if carrier, ok := judge.(archiveTimeline); ok {
		timeline := mergeArchiveTimeline(index.MariaDBTimeline, carrier.ArchiveTimeline(), index.Segments)
		if !slices.Equal(timeline, index.MariaDBTimeline) {
			index.MariaDBTimeline = timeline
			changed = true
		}
	}
	for i := range index.Segments {
		index.Segments[i].Fork = merged[i]
	}
	index.Disowned = disowned
	report.Checked = true
	report.CheckedAt = now
	report.Generation = pass.generation
	return changed || disownedChanged, finish()
}

// CheckForks runs the fork check over the archive index outside an archive
// pass. The loop calls it on the first writable pass of a process, so a
// promotion, failback or restart checks the archive without waiting for the
// next rotation, and again every flush interval. It writes the index only when
// a record grew, the index has never been checked, the other segments' status
// named files it lacked, or the operator asked for a change (see refresh).
// With no index yet there is nothing to check.
func (a *Archiver) CheckForks(ctx context.Context) (ForkReport, error) {
	return a.CheckArchive(ctx, time.Time{})
}

// CheckArchive is CheckForks that also stamps the index's ArchivedThrough
// with through when it moves it forward. A zero through stamps nothing.
func (a *Archiver) CheckArchive(ctx context.Context, through time.Time) (ForkReport, error) {
	if a.forks == nil {
		return ForkReport{}, nil
	}
	generation, ok := a.Authority()
	if !ok {
		return ForkReport{}, ErrNotCurrentPrimary
	}
	if err := a.loadIndex(ctx); err != nil {
		return ForkReport{Err: err}, err
	}
	if !a.indexStored {
		return ForkReport{}, nil
	}
	pass := &forkPass{source: a.forks, primary: true, generation: generation}
	var report ForkReport
	err := a.writeIndex(ctx, generation, func(index *objectstore.ArchiveIndex) (bool, error) {
		var changed bool
		changed, report = a.checkForks(ctx, index, pass)
		if report.Err != nil {
			return false, report.Err
		}
		if report.Superseded {
			return false, nil
		}
		stamp := !through.IsZero() && through.After(index.ArchivedThrough)
		checkDue := report.Checked && (changed || index.ForkCheck == nil || index.Generation < generation)
		if !checkDue && !stamp {
			return false, nil
		}
		if stamp {
			index.ArchivedThrough = through
			report.ArchivedThrough = through
		}
		if !report.Checked {
			index.Generation = max(index.Generation, generation)
			return true, nil
		}
		index.Generation = generation
		index.ForkCheck = &objectstore.ArchiveForkCheck{CheckedAt: report.CheckedAt, CheckedBy: a.forkIdentity()}
		return true, nil
	})
	if errors.Is(err, ErrSuperseded) {
		return ForkReport{Superseded: true}, nil
	}
	if err != nil {
		if report.Err == nil {
			report.Err = err
		}
		return report, err
	}
	return report, nil
}

func hashFile(path string) (string, int64, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", 0, fmt.Errorf("binlog: opening %q: %w", path, err)
	}
	defer func() { _ = f.Close() }()
	r := objectstore.NewSHA256Reader(f)
	if _, err := io.Copy(io.Discard, r); err != nil {
		return "", 0, fmt.Errorf("binlog: hashing %q: %w", path, err)
	}
	return r.SumHex(), r.Count(), nil
}
