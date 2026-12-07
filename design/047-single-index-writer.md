# 047 — One writer for the binlog archive index

Status: in-progress (2026-12-01)

Related: 009 (binlog archiving / PITR), 038 (archive seams, fork detection),
039 (PITR archive safety), 041 (primary-only binlog archiving).

## Problem

The archive index (`<cluster>/binlogs/_index.json`) is one mutable object that
up to four writers update by reading it, changing it and writing it back:

| Writer | Where | What it changes |
|---|---|---|
| Primary archiver | `binlog.Archiver.updateIndex`, `CheckArchive` | adds files, fork records, `ArchivedThrough`, `Generation` |
| MariaDB drain (former primary) | `binlog.Loop.drain` → `DrainPending` | adds its stranded files to its own segment |
| Operator retention | `objectstore.ApplyBinlogExpiry`, `DropDanglingIndexEntries` | removes expired and dangling files |
| Operator dead-branch backups | `ClusterReconciler.recordDisowned` | grows `Disowned` |

`objectstore.UpdateArchiveIndex` made that safe with conditional PUTs
(`If-Match` / `If-None-Match`). Two store properties break it:

1. **No conditional writes.** OpenStack Swift (Infomaniak Public Cloud, OVH,
   ...) answers `501 Conditional object PUTs are not supported`, and
   `PutJSONIf` falls back to unconditional writes. Nothing detects a lost race.
2. **Stale reads after an overwrite.** Swift is eventually consistent on
   overwrites: for minutes after a PUT, a GET can return the previous version.

On such a store, any writer that reads a stale copy writes it back and erases
what the others wrote. `restoreDropped` (archiver) and
`DropDanglingIndexEntries` (retention) were added to repair the two directions
of this, and they undo each other. Seen on a production-like cluster
(Infomaniak, 2026-12-01):

- Retention drops 129–152 dangling entries every hour while only about 12
  binlogs age out per hour: the archiver's next write, from a stale copy, puts
  them back.
- The archiver logs `reading archive index: ... At least one of the
  preconditions you specified did not hold` for a few minutes after every
  retention pass: minio-go reads an object with a HEAD then a GET carrying
  `If-Match: <HEAD etag>`, and the two land on replicas holding different
  versions.

The opposite direction is the dangerous one: retention (or a dead-branch
record) writing a stale copy over the archiver's newest entries leaves a gap
recovery cannot cross until something re-adds them.

## Decision

**The primary's archiver is the only writer of `_index.json`.** Every other
component posts what it wants changed in an object it alone writes, and the
archiver applies it. Correctness no longer depends on conditional writes or
on read-after-write consistency.

### 1. The archiver keeps the index in memory

The writable primary loads the index once (startup, promotion) and from then
on treats its in-memory copy as the truth. A write is: clone the in-memory
copy, apply the change, PUT the clone, and adopt it once the PUT succeeded. A
failed PUT leaves the in-memory copy as it was, so the next pass retries the
same change. Nothing a write carries comes from a re-read, so a stale read can
no longer erase anything.

The in-memory copy is dropped when the instance stops being writable, so a
re-promotion loads (and catches up, below) again.

**Fence.** Before each write the archiver reads the stored index for one thing
only: its `Generation`. A stored generation above this primary's means a newer
primary owns the index: the write is skipped, the in-memory copy dropped and
the pass reported as superseded (the existing `ForkReport.Superseded`). A stale
read can only show an older generation, never a newer one, so the fence never
fires wrongly; it can miss, which is the same window the previous design had.

The in-memory copy is fenced the same way: a copy that carries a generation
above this primary's (loaded while a newer primary owned the index) is never
written back, even when the stored index reads older by then. Writing it would
republish a generation this primary does not own and fence it out of its own
index for good. The copy is dropped and the next pass reloads.

### 2. Catching up on load

The copy loaded at promotion may itself be stale. Each segment's
`_archive_status.json` (written by that segment's archiver before its index
write) names its last archived file, and every archived file has a manifest.
On load, and again every check interval for the other segments, the archiver:

- lists the segment directories under `binlogs/` (one delimiter listing: it
  names the `<server-uuid>/` prefixes, not the files under them);
- reads the status of every segment the index lists, of every listed segment
  it lacks, and of its own;
- for a segment whose status names a later file than the index lists, folds in
  every file between the two whose manifest exists;
- for a segment missing from the index (its own, or a former primary's whose
  first writes the loaded copy predates), walks back from the status's last
  file while manifests exist, and folds those in. A segment whose files
  retention all deleted keeps its status but has no manifest, and stays out; a
  status naming another cluster is skipped.

Without the listing, a copy loaded just before a former primary's first index
write would never name that segment, and nothing would bring it back. Swift
listings can lag too, so the listing repeats with every refresh and a late
listing delays the fold by one refresh instead of losing the segment.
Verified on Infomaniak Swift: a delimiter listing returns the segment
directories on both ListObjectsV2 and the V1 API.

This replaces `seedIndexed`/`restoreDropped` (stale own segment), and the
MariaDB drain's own index write (stranded files reach the index through the
primary's catch-up of that segment).

### 3. Retention posts a request

The operator stops writing the index. Each pass it writes
`<cluster>/binlogs/_retention.json`:

```json
{"requestedAt": "...", "binlogs": {"<server uuid>": ["binlog.000123", ...]},
 "dangling": {"<server uuid>": ["binlog.000130"]}}
```

`dangling` names the files of `binlogs` requested because their manifest is
gone rather than because they expired.

It lists, rebuilt every pass, the files the index should drop:

- expired files (behind the horizon, as today) that the index still lists;
- the files the previous request named that the index still lists: binlogs
  only expire in the pass whose base backup expired, so the next pass would
  not find them expired again;
- dangling entries: files the index lists whose manifest is gone (the existing
  `DropDanglingIndexEntries` check, now producing a request).

The archiver reads the request at most every five minutes (it also catches up
the other segments then), drops those entries on its next write (a segment
left empty goes, fork record included, as `rewriteIndex` did) and writes.

The operator deletes an expired file, or one the previous request named, only
once the index it reads no longer lists it. A file the previous request named
is carried over, kept requested or deleted, only while its manifest still says
it expired (its last event before the oldest retained base backup's start). A
dangling one is never carried: the next pass finds it dangling again or not at
all. Without that check, a file requested once as dangling and shipped again
since would stay requested forever, and be deleted while recovery needs it. A stale read of the index lists
more, so it only delays a delete; it never deletes a file the index still
references. The cost is that an expired binlog is deleted one retention pass
(an hour) after it expired. The request is only written when it changed. A
stale read of it by the archiver only delays the drop.

The archiver acts on what the request says about its own segment. An expired
file it still has on disk is retired: never listed or shipped again, so it
cannot come back between two writes (where retention, which deletes a file
the index does not list, would delete it under a listed entry). A dangling
one is proven again against the store and shipped again if its manifest is
gone; it stays out of the index while the request names it, and is listed
again once retention, finding its manifest back, withdraws it. The retired set
lives in the archiver process: one restarted while mysqld still holds an
expired file the store no longer has ships it again, and retention expires it
again later.

With no archiver running (no writable primary), nothing applies the request,
so no binlog is deleted. Base and logical backups still expire. This is the
safe side: storage grows, the archive never loses an entry it references.
Retention already does not run while `status.currentPrimary` is empty.

### 4. Dead-branch backups post a record

`recordDisowned` writes `<cluster>/binlogs/_disowned.json`, an
`ArchiveDisowned`: the union of the copy it read and of every completed
Backup currently judged dead (not only the newly dead ones), less, on MySQL,
what the writable primary's `gtid_executed` holds. The archiver retracts a
transaction from `index.Disowned` once the surviving timeline holds it (an
instance that held it was promoted after all); a record that kept it would put
it back into every reader's view and refuse backups the timeline holds whole.
The record is written when a Backup is newly judged dead, and when one judged
dead before is on the surviving timeline again. Because it is
rebuilt from the Backups each time, a stale read only loses a branch whose
Backup was deleted before the archiver merged it, and that branch then has no
backup left to refuse.

The archiver merges it into `index.Disowned` (union only) on each write and
check. Readers that may run with no archiver (restore, recovery selection,
the backup guard) merge it themselves: `objectstore.ReadArchiveIndex`.

### 5. Reads are one request

`GetJSONVersion` (HEAD, then GET with `If-Match`) is removed with the rest of
`index_cas.go`. `Client.GetJSONIfExists` reads with a single GET and treats
`NoSuchKey` as absent, so a reader never trips a precondition on a store that
serves two versions at once.

## Compatibility

- **Upgrade, mixed versions.** The operator upgrades before the instances. A
  new operator with an old archiver: the old archiver ignores
  `_retention.json`, so the index keeps listing expired files and the new
  operator deletes none of them until the instance manager is upgraded. Dead
  branches land in `_disowned.json`, which new readers merge; the old archiver
  does not, which only delays its election filter until the upgrade.
- **Downgrade.** The old operator writes the index directly again; the extra
  objects are ignored.
- **Restore of an archive written before this change**: no `_disowned.json` or
  `_retention.json`, which readers treat as empty.

## Testing

- Archiver: a stale stored copy never removes files from the in-memory index;
  a failed PUT is retried with the same change; the generation fence skips the
  write and drops memory; catch-up folds files from status and manifests, for
  its own segment, a drained foreign one, and a foreign segment the loaded copy
  lacks entirely (found by the listing, on load and on a later refresh); a
  fully expired segment and another cluster's status stay out.
- Retention: request content (expired and dangling), deletion only of
  unlisted files, request rebuilt every pass.
- Dead branches: `_disowned.json` union, readers merging it.
- Swift-like fake store (`objectstoretest`): serves the previous version of an
  overwritten object for N reads; end-to-end archive + retention cycle keeps
  the index exact.
