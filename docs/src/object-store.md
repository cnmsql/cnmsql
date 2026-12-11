---
title: "Object Store Configuration"
description: "S3-compatible configuration for backups, continuous archiving, PITR, and recovery."
sidebar_position: 13
---

# Object store configuration

cnmsql uses an S3-compatible object store for physical backups and continuous
binlog archiving. The same `S3ObjectStore` API is used by one-shot Backups,
ScheduledBackup-generated Backups, recovery, and PITR.

## Minimal self-hosted configuration

```yaml
spec:
  backup:
    objectStore:
      bucket: cnmsql-backups
      path: production
      endpoint: http://seaweedfs.objectstore.svc:8333
      region: us-east-1
      forcePathStyle: true
      credentials:
        accessKeyId:
          name: objectstore-creds
          key: accessKey
        secretAccessKey:
          name: objectstore-creds
          key: secretKey
```

`forcePathStyle: true` is the compatibility-friendly default and is required by
many self-hosted S3-compatible providers such as SeaweedFS, MinIO and Ceph RGW.

### Credentials Secrets must be labelled

The Secret that `accessKeyId`, `secretAccessKey` and `sessionToken` name must
carry the label `mysql.cnmsql.co/object-store-credentials: "true"`:

```yaml
apiVersion: v1
kind: Secret
metadata:
  name: objectstore-creds
  labels:
    mysql.cnmsql.co/object-store-credentials: "true"
stringData:
  accessKey: <access key id>
  secretKey: <secret access key>
```

or, for an existing Secret:

```sh
kubectl label secret objectstore-creds mysql.cnmsql.co/object-store-credentials=true
```

The access key ID and the session token are sent to the endpoint in clear
request headers, and whoever writes a Cluster or a Backup picks the endpoint.
Without the label, someone allowed to edit a Backup but not to read Secrets
could name any Secret in the namespace, such as `<cluster>-root`, and read it
from the requests their own server receives. The label is the Secret owner's
consent. A Secret owned by a cnmsql object (the cluster's account passwords and
certificates) is refused even with the label.

A Backup that names an unlabelled Secret fails with
`ObjectStoreCredentialsRefused`. A Cluster whose archive store or recovery
source names one is `Blocked` with the same reason until the Secret is labelled
or the spec changes. The `tls.caBundleSecret` needs no label: it only verifies
the endpoint and is never sent to it.

## AWS-style configuration

```yaml
spec:
  backup:
    objectStore:
      bucket: cnmsql-prod-backups
      path: clusters
      region: eu-west-1
      forcePathStyle: false
      credentials:
        inheritFromIAMRole: true
```

When `endpoint` is empty, cnmsql targets AWS S3. With no static credentials
configured, workers fall back to the ambient AWS credential chain, in order: the
`AWS_*` environment variables, the shared credentials file, and then the instance
metadata endpoint. That last step covers both an EC2 instance profile and an IRSA
web-identity token projected into the pod.

### Ambient credentials in the operator

The workers are not the only ones that talk to the store. The operator itself
lists, reads and deletes objects for retention, Backup cleanup, the
empty-destination check, completed-backup manifests, point-in-time recovery
checks, recovery from `externalClusters` and logical restores.

By default the operator never uses its own cloud identity for this. A store
with no static credentials is refused on the operator side, with an
`ObjectStoreCredentialsRequired` Warning event:

| Operator step | Without static credentials |
|---|---|
| Retention GC | Skipped; nothing is deleted |
| Backup deletion cleanup | Skipped; the artifacts stay, the finalizer is released |
| Empty-destination check on a fresh cluster | The cluster is Blocked |
| Reading a completed backup's manifest | The Backup completes without the manifest's details (anchor GTID, logical dump contents) |
| Early point-in-time recovery target check | Skipped; the recovery init container runs the full check |
| Recovery from `externalClusters`, logical import and LogicalRestore | Fail with the error |

The operator's identity reaches every bucket it was granted, and any Cluster
author chooses the bucket and path. Lending it to them lets one tenant read and
delete another tenant's backups. Give each store static credentials, or, when
every Cluster author is trusted with every bucket the operator can reach, start
the operator with `--object-store-ambient-credentials`:

```yaml
# config/manager/manager.yaml
args:
  - --leader-elect
  - --object-store-ambient-credentials
```

The `kubectl cnmsql` plugin is not affected: it runs as you, so it may use your
own ambient credentials.

## Per-backup override

A `Backup` can override the Cluster object store:

```yaml
apiVersion: mysql.cnmsql.co/v1alpha1
kind: Backup
metadata:
  name: backup-to-dr-bucket
spec:
  cluster:
    name: cluster-sample
  objectStore:
    bucket: cnmsql-dr-backups
    path: manual
    endpoint: https://s3.example.com
    credentials:
      accessKeyId:
        name: dr-s3-creds
        key: accessKey
      secretAccessKey:
        name: dr-s3-creds
        key: secretKey
```

If omitted, the Backup uses `Cluster.spec.backup.objectStore`. The override
moves only the base backup: the binlog archive stays where the Cluster writes it,
and the Backup records that store in `status.binlogObjectStore` for
point-in-time recovery.

## Separate binlog archive store

`spec.backup.continuousArchiving.objectStore` sends the continuous binlog
archive to a store of its own, with the same fields as any other object store.
Base backups and logical dumps stay in `spec.backup.objectStore`. See
[keeping the archive in its own store](pitr#keeping-the-archive-in-its-own-store).
On an `externalClusters` entry, `binlogObjectStore` plays the same role for
recovery.

An `objectStore` also attaches to an `externalClusters` entry, which enables
[raw object-store recovery](backup-recovery#restore-from-raw-object-store-no-backup-cr):
a new Cluster bootstraps from the bucket directly, without a `Backup` CR.

## Fields

| Field | Purpose |
|-------|---------|
| `bucket` | Destination bucket. Required. |
| `path` | Key prefix inside the bucket. Optional. |
| `endpoint` | S3-compatible endpoint. Empty means AWS S3. |
| `region` | Signing and regional endpoint region. When empty, cnmsql signs with `auto` against Cloudflare R2 and `us-east-1` elsewhere. |
| `forcePathStyle` | Path-style addressing for self-hosted S3 stores (SeaweedFS, MinIO, Ceph RGW). |
| `signatureVersion` | `s3v4` by default, `s3v2` for legacy providers. |
| `serverSideEncryption` | SSE header on every upload: `AES256`, `aws:kms`, or `aws:kms:<key-id>`. Leave unset outside AWS. |
| `storageClass` | Storage class of every upload, e.g. `STANDARD_IA`. Leave unset on providers with a single class. |
| `credentials` | Static Secret references or IAM inheritance. |
| `tls` | Endpoint TLS verification settings. |

## TLS settings

Use a custom CA bundle for private endpoints:

```yaml
tls:
  caBundleSecret:
    name: objectstore-ca
    key: ca.crt
```

For local testing only:

```yaml
tls:
  insecureSkipVerify: true
```

Do not use insecure TLS settings in production.

## Object layout

Physical backups:

```text
<path>/<cluster>/<backup-name>/<backup-id>/backup.xbstream
<path>/<cluster>/<backup-name>/<backup-id>/metadata.json
```

Continuous binlog archive, in the archive store (`continuousArchiving.objectStore`
when set, `spec.backup.objectStore` otherwise):

```text
<path>/<cluster>/binlogs/<server-uuid>/<binlog-file>
<path>/<cluster>/binlogs/<server-uuid>/<binlog-file>.json
<path>/<cluster>/binlogs/<server-uuid>/_archive_status.json
<path>/<cluster>/binlogs/_index.json
<path>/<cluster>/binlogs/_retention.json
<path>/<cluster>/binlogs/_disowned.json
```

The `path` value should be unique per environment. cnmsql checks for existing
cluster archive prefixes in some recovery/archive paths to avoid adopting an
unrelated destination.

## Credential placement

One-shot backup Jobs receive object-store credentials only for the duration of
the Job.

The bootstrap Jobs that restore a physical backup or import a logical dump
(`<instance>-restore`, `<instance>-import`) receive read access for the length
of the bootstrap. The credentials stay in those Jobs, never in instance Pods:
once the primary's volume is bootstrapped the source is not resolved again.

Continuous archiving writes from the primary instance manager, so instance Pods
carry the `cnmsql_S3_*` environment — including the access keys — of the archive
store when archiving is enabled. With a separate archive store, the instance
Pods hold only that store's credentials, not the base-backup store's. A restore
Job that needs both gets the archive store as `cnmsql_BINLOG_S3_*`. The [security model](./security-model.md#object-store-credentials)
covers what that exposure means and how it differs from the MySQL account
passwords, which never enter the Pod environment.

## Integrity

cnmsql records SHA256 checksums in metadata. S3 ETag is not treated as the
integrity source of truth because multipart uploads and provider behavior make
ETag semantics inconsistent.

Recovery verifies checksums before trusting downloaded backup data.

## S3 compatibility

cnmsql restricts itself to the part of the S3 API that compatible stores
implement consistently. The whole of it is `PutObject` (including multipart
uploads of unknown length, which is how a streamed base backup is written),
`GetObject`, `HeadObject`, `ListObjectsV2` (with a fallback to the original
listing API, see below), `DeleteObject` on a single key, and the multi-object
`DeleteObjects` (with a fallback to single-key deletes, see below).

The operations providers most often omit or restrict are not used at all:

- No prefix delete. No provider offers one, so "delete this backup directory" is
  always a list followed by deletes of the objects listed.
- No bucket lifecycle, versioning, tagging or ACL calls. cnmsql drives retention
  itself, so a bucket with no lifecycle policy configured behaves exactly as
  documented here.
- No ETag-based integrity. ETag semantics differ across providers for multipart
  objects, so cnmsql verifies against SHA256 checksums it records in its own
  metadata.
- No conditional writes, and no reliance on reading back the latest version of
  an overwritten object. OpenStack Swift rejects `If-Match` on `PutObject` and
  can serve the previous version of an object for minutes after it was
  overwritten. Every object cnmsql overwrites has a single writer: the archive
  index is written only by the writable primary, from its own copy (see
  [PITR internals](pitr-internals.md)).

Where a missing object is a legitimate outcome, it is reported as a miss rather
than an error. That covers a retention pass re-running after an interruption and
a probe for an archive that does not exist yet. Providers differ in how they
spell a 404, so cnmsql keys off the HTTP status rather than the error code
string.

### Listing API fallback

Modern stores speak `ListObjectsV2`, but a few endpoints implement only the
original listing API and reject V2 with a 400. The Google Cloud Storage XML
interop API is the one you are most likely to meet. cnmsql detects the rejection
and falls back to V1 listing for the rest of the process's life. You do not need
to configure anything.

### Bulk delete fallback

Deleting a Cluster's archive, deleting a Backup, and expiring a base backup
remove a whole directory of objects. cnmsql lists the directory and deletes the
objects 1000 per request through the multi-object `DeleteObjects` API
(`POST ?delete`), so wiping a large archive takes a few requests rather than one
per object.

That API is the operation S3-compatible stores most often omit. When an endpoint
rejects the request as a whole (a 400, 404, 405 or 501), or answers it with
something other than a delete result, cnmsql deletes the objects one request
each, 16 at a time. A store without the API pays one rejected request per
cleanup. A 403 is reported rather than retried, because single-key deletes need
the same permission. A key the store reports as already missing counts as
deleted. You do not need to configure anything.

Expiring archived binlogs still deletes one object per request, because each
file has to go before its manifest (see
[Backup retention and deletion](backup-retention-deletion.md)).

### Provider matrix

| Provider | Status | Notes |
|---|---|---|
| SeaweedFS | Verified | `forcePathStyle: true`. Requires an `s3.config` identity with `Admin`/`Read`/`Write`/`List`. Exercised by the e2e suite on every CI run. |
| MinIO | Verified | `forcePathStyle: true`. Region defaults to `us-east-1`. No longer exercised in CI: MinIO withdrew the `minio/minio` and `minio/mc` images from Docker Hub. |
| AWS S3 | Expected to work | Leave `endpoint` empty, set the real `region`, prefer `credentials.inheritFromIAMRole` with IRSA. The only provider where `serverSideEncryption` and `storageClass` are broadly meaningful. |
| Ceph RGW | Expected to work | `forcePathStyle: true`. |
| Cloudflare R2 | Expected to work | Leave `region` empty (cnmsql signs with `auto`, which is the only region R2 accepts). Do not set `serverSideEncryption`: R2 encrypts at rest unconditionally and rejects the header. |
| Backblaze B2 | Expected to work | Use the S3-compatible endpoint for your bucket's region. Do not set `storageClass`. |
| OpenStack Swift (`s3api`) | Expected to work | `forcePathStyle: true`. Conditional writes are not supported and overwrites are eventually consistent; cnmsql needs neither. |
| GCS (XML interop) | Expected to work | Uses the V1 listing fallback described above. Has no multi-object delete, so objects are deleted one request each. Requires HMAC interoperability keys, not a service-account JSON. |

"Verified" means the conformance suite below passes against it. The rest match
each provider's documented API surface but nobody has run the suite against them.
If you do, the output says exactly which operations failed, and we would like to
hear about it.

### Qualifying a provider

Before trusting a store with your backups, run the object-store conformance suite
against it. It performs the same operations cnmsql's backup, archiving, recovery
and retention paths perform. Everything it writes goes under a unique prefix that
it removes on the way out, so it is safe to point at a real (empty) bucket:

```bash
export cnmsql_S3_ENDPOINT=https://s3.example.com
export cnmsql_S3_BUCKET=cnmsql-conformance
export cnmsql_S3_ACCESS_KEY_ID=... cnmsql_S3_SECRET_ACCESS_KEY=...
export cnmsql_S3_FORCE_PATH_STYLE=true   # omit for AWS S3

make test-s3-conformance
```

Each operation is a separate subtest, so a provider that fails one tells you
precisely which cnmsql feature it cannot support:

```text
--- PASS: TestConformance/Upload_of_unknown_length_(multipart)
--- PASS: TestConformance/Remove_is_idempotent
--- FAIL: TestConformance/RemovePrefix_empties_the_prefix
```

A failure in `RemovePrefix` or `Remove_is_idempotent` means retention will not
be able to expire backups on that provider. A failure in the multipart upload
means base backups cannot be written at all.

Two settings exist for stores that predate the current API: set
`signatureVersion: s3v2` only when the provider cannot do v4 signing, and point
`tls.caBundleSecret` at a PEM when the endpoint is fronted by a private CA.
