# Deleting Zarr Archives

This adds `DELETE /api/zarr/{zarr_id}/`, which removes an unused zarr archive and its files.

## Background

Removing a zarr asset from a draft version leaves its `ZarrArchive` row and S3 files in place. The only way to remove them is `DELETE /api/zarr/{zarr_id}/files/`, which takes explicit paths and issues two S3 requests per file inside a web request. Used from `dandi-cli`, it was measured at about 1,000 files per minute. A zarr may have more than 100,000 files.

The leftover row also keeps its name, so replacing a zarr at the same path reuses it, and the client must first delete all of its old files.

## Requirements

- Only an owner of the dandiset may delete a zarr, and only if no version (draft or published) uses it.
- The request returns quickly, regardless of the size of the zarr.
- Deletion completes even if workers are restarted, tasks are lost, or S3 returns errors.
- A new zarr with the same name can be created as soon as the request is accepted.

## API

`DELETE /api/zarr/{zarr_id}/` returns `202 Accepted` with the zarr, whose `status` is now `Deleting`. Repeating the request has no further effect. `GET /api/zarr/{zarr_id}/` returns the zarr until deletion has finished, and `404` afterwards. `GET /api/zarr/` omits zarrs which are being deleted.

| Condition | Response |
| --- | --- |
| The user doesn't own the dandiset | 403 |
| The zarr is published, or is being ingested | 400 |
| An asset in any version uses the zarr | 409 |
| The dandiset is being published | 423 |

## State

Deletion is recorded in the database before any file is removed, and the row is deleted last:

1. The request locks the row, checks the conditions above, sets `status` to `DELETING`, and writes a `delete_zarr` audit record with the name, checksum, file count and size.
2. A Celery task lists the zarr's prefix and deletes what it finds.
3. When nothing is left, the task deletes the row. This also deletes any `Asset` rows that use the zarr but were removed from every version.

Progress doesn't need to be stored. Deleted files no longer appear in the S3 listing, so a task which starts over continues with the files that remain.

`DELETING` is final. In that state, uploading, deleting files, finalizing, ingesting, and adding the zarr to an asset are all refused. The unique constraint on names ignores these zarrs, which frees the name.

## Deletion task

`delete_zarr_archive` deletes files with `DeleteObjects`, which accepts 1,000 keys, the same number as a page of `ListObjectsV2`. Four pages are deleted at a time. S3 supports about 3,500 deletes per second for a prefix, so more parallelism would mostly cause throttling. The actual rate should be measured on the staging bucket.

The task stops after 10 minutes and queues itself again, so that a large zarr doesn't block ingestion, which shares the queue.

`deletion_lease_expires` prevents two tasks from working on the same zarr, which would create redundant delete markers. A task takes a 5 minute lease, and renews it after each group of pages.

## Disruptions

A periodic task, `resume_zarr_deletions`, queues every `DELETING` zarr which has no active lease.

| Disruption | Result |
| --- | --- |
| The task is never queued, or is lost | It is queued by the periodic task |
| The worker is killed | The lease expires, and the periodic task queues it again |
| S3 fails to delete some files | The row is kept, and the files are retried when the lease expires |
| A presigned upload URL is used during deletion | The row is kept until all upload URLs have expired and a later listing is empty |
| An asset uses the zarr despite the checks | No files are deleted, and an error is logged |
| The dandiset is deleted meanwhile | Refused until its zarrs have been deleted |

## Old versions of files

The bucket is versioned, so deleting or overwriting a file keeps the old version, which can be restored. The bucket policy denies `s3:DeleteObjectVersion` to everyone, including the API server, so only a lifecycle rule can remove old versions. The current rule is limited to `blobs/`, so **deleting a zarr doesn't reclaim storage yet**.

An old version of a zarr file may be removed only if no published version uses it. Unlike for an `AssetBlob`, which is never overwritten, being old isn't enough:

- **Now**, changing a published zarr creates a new zarr with its own prefix, so published files are always the current version.
- **With [versioned zarrs](https://github.com/dandi/dandi-archive/pull/2702)**, published versions of a zarr share a prefix, and refer to files by their S3 version ID. A published file may then be an old version.

The [30 day rule for blobs](./s3-trailing-delete.md) must therefore not be extended to `zarr/`, as it would delete published data once zarrs are versioned. Instead, the server tags the old versions which may be removed, and the rule applies only to those. S3 can select objects which have a tag, but not those which lack one, so tagging the published versions instead wouldn't work.

Versions are tagged soon after they are replaced:

| Event | Old versions to tag |
| --- | --- |
| A zarr is ingested | Those which no published version uses |
| A zarr is deleted by this endpoint | All, as it was never published |

Files are uploaded directly to S3, so ingestion is the first time the server sees that they were replaced. Every change is followed by ingestion, and a zarr must be ingested before it's published, so nothing is left to tag when publishing. A version must not be tagged before it's replaced, such as when an upload URL is requested. If the URL was never used, the tagged version would stay current, could be published, and would be removed once it's replaced.

For now, no old version is published, so ingestion can tag all of them. Versioned zarrs must add the check for published versions before the first one is published.

Zarrs that were changed before this is deployed need to be tagged once, by a management command. On the sandbox, changing a zarr twice between two publishes left 197 old versions (3 GB), which publishing kept.

Tagging is a separate change, which needs the following:

- **Lifecycle rules** in `dandi-infrastructure`. Delete markers need their own rule, as S3 doesn't allow removing them with a rule that filters by tag. That rule only removes markers which have no old versions left.

  ```terraform
  rule {
    id = "ExpireRemovableZarrFileVersions"
    filter {
      and {
        prefix = "zarr/"
        tags   = { removable = "true" }
      }
    }
    noncurrent_version_expiration {
      noncurrent_days = 30
    }
    status = "Enabled"
  }

  rule {
    id = "ExpireZarrDeleteMarkers"
    filter {
      prefix = "zarr/"
    }
    expiration {
      expired_object_delete_marker = true
    }
    status = "Enabled"
  }
  ```

- **Keeping existing tags.** Setting tags replaces all of them, and the `embargoed` tag is what keeps embargoed files private.
- **A background task** like the one above, as S3 has no batch request for tagging. It takes one request per version. The server may already do this, as the bucket policy only denies it the deletion of versions.
- **Verification** on the staging bucket that a tagged old version is removed, and an untagged one is kept.

The 30 days start when a version is replaced. As it's tagged soon after, it can be restored for about that long. This isn't so for the versions tagged by the command: those replaced more than 30 days ago are removed soon after.

## Known limitation

S3 checks the expiration of an upload URL when a request begins. An upload that begins just before its URL expires, and ends after the last listing, leaves a file without a zarr. Ingestion has the same limitation.

## Out of scope

- Finding and deleting unused zarrs automatically, which [garbage collection](./garbage-collection-1.md) deliberately leaves to manual review.
- Files of zarrs whose dandiset was deleted, as these no longer have a row.
