from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from functools import partial
from itertools import batched
import time
from typing import TYPE_CHECKING

from celery import shared_task
from celery.utils.log import get_task_logger
from django.conf import settings
from django.db import OperationalError, transaction
from django.db.models import Q
from django.utils import timezone
import psycopg.errors
from zarr_checksum import compute_zarr_checksum
from zarr_checksum.generators import S3ClientOptions, yield_files_s3

from dandiapi.api.asset_paths import add_zarr_paths, delete_zarr_paths
from dandiapi.api.models.asset import Asset
from dandiapi.api.models.version import Version
from dandiapi.zarr.models import (
    ZarrArchive,
    ZarrArchiveDandisetPublishingError,
    ZarrArchiveDeletingError,
    ZarrArchiveStatus,
    ZarrUploadURL,
)

if TYPE_CHECKING:
    from collections.abc import Iterator

    from mypy_boto3_s3.client import S3Client
    from zarr_checksum.generators import ZarrArchiveFile

logger = get_task_logger(__name__)

# How long a deletion task may run before it yields to other tasks in the queue
ZARR_DELETION_TIME_SLICE = timedelta(minutes=10)
# This must be longer than it takes to delete one group of pages, including any retries by boto3
ZARR_DELETION_LEASE = timedelta(minutes=5)
# How many pages of up to 1,000 files to delete at once. S3 allows about 3,500 deletes per second.
ZARR_DELETION_PAGES = 4


class ZarrDeletionError(Exception):
    pass


@shared_task(
    bind=True,
    queue='ingest_zarr_archive',
    time_limit=3600,
    max_retries=3,
    retry_backoff=True,
)
def ingest_zarr_archive(self, zarr_id: str, *, force: bool = False):
    try:
        _ingest_zarr_archive(zarr_id, force=force)
    except OperationalError as e:
        if isinstance(e.__cause__, psycopg.errors.DeadlockDetected):
            raise self.retry(exc=e) from e
        raise


def _ingest_zarr_archive(zarr_id: str, *, force: bool = False):
    # Ensure zarr is in pending state before proceeding
    with transaction.atomic():
        zarr: ZarrArchive = ZarrArchive.objects.select_for_update().get(zarr_id=zarr_id)

        # Published zarrs are immutable, and must never be re-ingested (even if forced)
        if zarr.published:
            logger.info('Zarr %s is published, and cannot be ingested. Exiting...', zarr_id)
            return

        if zarr.status != ZarrArchiveStatus.UPLOADED:
            if not force:
                logger.info('Zarrs must be in an UPLOADED state to begin ingestion. Exiting...')
                return

            # Forced ingestion could reset a COMPLETE zarr that's part of a draft version which is
            # being published, so it must wait until publishing has finished. This isn't a concern
            # for an UPLOADED zarr, as a draft version containing one can't begin publishing.
            # Skipping it would instead leave it stranded, as nothing would retry its ingestion
            # until its upload URLs expire.
            try:
                zarr.ensure_modifiable()
            except (ZarrArchiveDandisetPublishingError, ZarrArchiveDeletingError) as e:
                logger.info('Cannot ingest zarr %s: %s Exiting...', zarr_id, e.message)
                return

        # Set as ingesting
        previous_status = zarr.status
        zarr.status = ZarrArchiveStatus.INGESTING
        zarr.checksum = None
        zarr.save(update_fields=['status', 'checksum'])

    # Retrieve all upload URLs which could still be used to write to this zarr. No new URLs can be
    # issued while the zarr is INGESTING, so this set can only shrink from here on.
    outstanding_urls = list(
        ZarrUploadURL.objects.filter(zarr_archive=zarr, expires_at__gt=timezone.now()).values_list(
            'path', 'md5', 'expires_at'
        )
    )
    outstanding_paths = {path for path, _, _ in outstanding_urls}

    # The MD5 (ETag) of every listed file with an outstanding upload URL
    listed_md5s: dict[str, str] = {}

    def record_outstanding_md5s(files: Iterator[ZarrArchiveFile]) -> Iterator[ZarrArchiveFile]:
        for file in files:
            path = str(file.path)
            if path in outstanding_paths:
                listed_md5s[path] = file.digest
            yield file

    # Instantiate updater and add files as they come in.
    # Compute the checksum before starting the transaction to avoid long lived locks.
    logger.info('Computing checksum for zarr %s...', zarr.zarr_id)
    checksum = compute_zarr_checksum(
        record_outstanding_md5s(
            yield_files_s3(
                bucket=zarr.storage.bucket_name,
                prefix=zarr.s3_path(''),
                client_options=S3ClientOptions(
                    region_name=zarr.storage.region_name,
                    use_ssl=zarr.storage.use_ssl,
                    verify=zarr.storage.verify,
                    endpoint_url=zarr.storage.endpoint_url,
                    aws_access_key_id=zarr.storage.access_key,
                    aws_secret_access_key=zarr.storage.secret_key,
                    aws_session_token=zarr.storage.security_token,
                    config=zarr.storage.client_config,
                ),
            )
        )
    )

    # Each upload URL can only write the content it was signed with. So a URL is harmless if the
    # listed file at its path already has that content, as using it again won't change anything.
    # Otherwise, it could still change the zarr after ingestion, making the checksum incorrect.
    now = timezone.now()
    unsafe_url_expirations = [
        expires_at
        for path, md5, expires_at in outstanding_urls
        if listed_md5s.get(path) != md5 and expires_at > now
    ]
    if unsafe_url_expirations:
        # Defer ingestion until these URLs have expired, at which point the zarr will be picked
        # up by `ingest_deferred_zarr_archives`. A zarr which was force ingested while PENDING is
        # returned to that state, so that the upload may continue.
        deferred_until = max(unsafe_url_expirations)
        logger.info(
            'Zarr %s has %d unused or superseded upload URLs. Deferring ingestion until %s.',
            zarr_id,
            len(unsafe_url_expirations),
            deferred_until.isoformat(),
        )
        deferred_fields: dict = (
            {'status': ZarrArchiveStatus.PENDING}
            if previous_status == ZarrArchiveStatus.PENDING
            else {'status': ZarrArchiveStatus.UPLOADED, 'ingestion_deferred_until': deferred_until}
        )
        ZarrArchive.objects.filter(zarr_id=zarr_id, status=ZarrArchiveStatus.INGESTING).update(
            **deferred_fields
        )
        return

    # Zarr is in correct state, lock until ingestion finishes
    with transaction.atomic():
        zarr = (
            ZarrArchive.objects.select_related('dandiset')
            .select_for_update(of=['self'])
            .get(zarr_id=zarr_id, status=ZarrArchiveStatus.INGESTING)
        )

        # Remove all asset paths associated with this zarr before ingest
        delete_zarr_paths(zarr)

        # Set zarr fields
        zarr.checksum = checksum.digest
        zarr.file_count = checksum.count
        zarr.size = checksum.size
        zarr.status = ZarrArchiveStatus.COMPLETE
        zarr.ingestion_deferred_until = None
        zarr.save()

        # Add asset paths after ingest is finished
        add_zarr_paths(zarr)

        # Set version status back to PENDING, and update modified. Filter the version to exclude
        # publishing versions, and go through the assets relation. This way, if this zarr isn't
        # associated with any assets, or if the version is actively being published, no update
        # happens.
        Version.objects.exclude(status=Version.Status.PUBLISHING).filter(
            version='draft', assets__zarr=zarr
        ).update(status=Version.Status.PENDING, modified=timezone.now())

        # Set the asset status back to pending, and update modified
        zarr_assets = Asset.objects.filter(zarr=zarr, published=False)
        if zarr_assets.exists():
            zarr_assets.update(status=Asset.Status.PENDING, modified=timezone.now())


def ingest_dandiset_zarrs(dandiset_id: int, **kwargs):
    for zarr in ZarrArchive.objects.filter(dandiset__id=dandiset_id):
        ingest_zarr_archive.delay(str(zarr.zarr_id), **kwargs)


@shared_task(soft_time_limit=60)
def ingest_deferred_zarr_archives():
    """
    Dispatch ingestion for UPLOADED zarr archives which no longer have any unexpired upload URLs.

    This picks up zarrs whose ingestion was deferred due to unused or superseded upload URLs, as
    well as any zarr whose ingestion task was otherwise lost. Dispatching ingestion for a zarr
    that's already being ingested is harmless, as the task exits if the zarr isn't UPLOADED.
    """
    zarr_ids = (
        ZarrArchive.objects.filter(status=ZarrArchiveStatus.UPLOADED)
        .exclude(upload_urls__expires_at__gt=timezone.now())
        .values_list('zarr_id', flat=True)
    )
    for zarr_id in zarr_ids.iterator():
        logger.info('Dispatching deferred ingestion of zarr %s', zarr_id)
        ingest_zarr_archive.delay(str(zarr_id))


@shared_task(soft_time_limit=300)
def delete_expired_zarr_upload_urls():
    """Delete records of zarr upload URLs that have expired, as they can no longer be used."""
    deleted, _ = ZarrUploadURL.objects.filter(expires_at__lte=timezone.now()).delete()
    logger.info('Deleted %d expired zarr upload URLs', deleted)


@shared_task(
    queue='ingest_zarr_archive',
    time_limit=(ZARR_DELETION_TIME_SLICE + ZARR_DELETION_LEASE).total_seconds(),
)
def delete_zarr_archive(zarr_id: str) -> None:
    """
    Delete the files of a DELETING zarr archive, followed by the zarr archive itself.

    This may be interrupted at any point. Deleted files are no longer listed by S3, so running it
    again continues with the remaining files. See doc/design/zarr-delete.md.
    """
    now = timezone.now()
    deleting = ZarrArchive.objects.filter(zarr_id=zarr_id, status=ZarrArchiveStatus.DELETING)
    unclaimed = Q(deletion_lease_expires=None) | Q(deletion_lease_expires__lte=now)
    if not deleting.filter(unclaimed).update(deletion_lease_expires=now + ZARR_DELETION_LEASE):
        logger.info('Zarr %s has no deletion to continue. Exiting...', zarr_id)
        return

    zarr = deleting.get()
    if zarr.assets.filter(versions__isnull=False).exists():
        raise ZarrDeletionError(f'Zarr {zarr_id} is still in use, and will not be deleted')

    # This must be checked before listing the files, so that none can be added after the listing
    may_receive_uploads = zarr.upload_urls.filter(expires_at__gt=now).exists()

    if not _delete_zarr_files(zarr):
        logger.info('Zarr %s has more files to delete. Requeueing...', zarr_id)
        deleting.update(deletion_lease_expires=None)
        delete_zarr_archive.delay(zarr_id)
    elif may_receive_uploads:
        logger.info('Zarr %s still has upload URLs. Waiting for them to expire...', zarr_id)
        deleting.update(deletion_lease_expires=None)
    else:
        zarr.delete()
        logger.info('Deleted zarr %s', zarr_id)


def _delete_zarr_files(zarr: ZarrArchive) -> bool:
    """Delete the files of a zarr archive, returning whether all of them were deleted in time."""
    client = zarr.storage.s3_client
    bucket = zarr.storage.bucket_name
    stop_at = time.monotonic() + ZARR_DELETION_TIME_SLICE.total_seconds()

    pages = client.get_paginator('list_objects_v2').paginate(Bucket=bucket, Prefix=zarr.s3_path(''))
    pages_of_keys = ([file['Key'] for file in page.get('Contents', [])] for page in pages)
    delete_page = partial(_delete_s3_objects, client, bucket)

    with ThreadPoolExecutor(max_workers=ZARR_DELETION_PAGES) as executor:
        for group in batched(pages_of_keys, ZARR_DELETION_PAGES, strict=False):
            if time.monotonic() > stop_at:
                return False
            list(executor.map(delete_page, group))
            ZarrArchive.objects.filter(id=zarr.id).update(
                deletion_lease_expires=timezone.now() + ZARR_DELETION_LEASE
            )
    return True


def _delete_s3_objects(client: S3Client, bucket: str, keys: list[str]) -> None:
    """Delete up to 1,000 objects."""
    if not keys:
        return
    response = client.delete_objects(
        Bucket=bucket, Delete={'Objects': [{'Key': key} for key in keys], 'Quiet': True}
    )
    # Failures of individual objects don't raise an exception
    if errors := response.get('Errors'):
        raise ZarrDeletionError(f'Failed to delete {len(errors)} files, including {errors[0]}')


@shared_task(soft_time_limit=60)
def resume_zarr_deletions() -> None:
    """Dispatch the deletion of DELETING zarr archives which no task is working on."""
    now = timezone.now()
    zarr_ids = (
        ZarrArchive.objects.filter(status=ZarrArchiveStatus.DELETING)
        .exclude(deletion_lease_expires__gt=now)
        .exclude(upload_urls__expires_at__gt=now)
        .values_list('zarr_id', flat=True)
    )
    for zarr_id in zarr_ids.iterator():
        logger.info('Resuming deletion of zarr %s', zarr_id)
        # Without an expiration, these would accumulate if the queue is busy
        delete_zarr_archive.apply_async(
            args=[str(zarr_id)],
            expires=settings.DANDI_ZARR_DELETION_RESUME_INTERVAL.total_seconds(),
        )
