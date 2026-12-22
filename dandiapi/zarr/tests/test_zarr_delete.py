from __future__ import annotations

from datetime import timedelta

from django.utils import timezone
import pytest

from dandiapi.api.models import AuditRecord, Version
from dandiapi.api.models.asset import Asset
from dandiapi.api.services.asset import add_asset_to_version, remove_asset_from_version
from dandiapi.api.services.dandiset import delete_dandiset
from dandiapi.api.services.exceptions import NotAllowedError
from dandiapi.api.tests.factories import UserFactory
from dandiapi.zarr import tasks
from dandiapi.zarr.models import (
    ZarrArchive,
    ZarrArchiveDeletingError,
    ZarrArchiveStatus,
    ZarrUploadURL,
)
from dandiapi.zarr.tasks import (
    ZarrDeletionError,
    delete_zarr_archive,
    ingest_zarr_archive,
    resume_zarr_deletions,
)
from dandiapi.zarr.tests.factories import ZarrArchiveFactory, ZarrFileFactory

pytestmark = pytest.mark.django_db


@pytest.fixture
def owner():
    return UserFactory.create()


@pytest.fixture
def zarr_archive(owner):
    return ZarrArchiveFactory.create(dandiset__owners=[owner])


@pytest.fixture
def deleting_zarr(zarr_archive):
    ZarrFileFactory.create_batch(3, zarr_archive=zarr_archive)
    zarr_archive.status = ZarrArchiveStatus.DELETING
    zarr_archive.save()
    return zarr_archive


def s3_files(zarr: ZarrArchive) -> list[str]:
    listing = zarr.storage.s3_client.list_objects_v2(
        Bucket=zarr.storage.bucket_name, Prefix=zarr.s3_path('')
    )
    return [file['Key'] for file in listing.get('Contents', [])]


def add_zarr_asset(zarr: ZarrArchive, user) -> Asset:
    return add_asset_to_version(
        user=user,
        version=zarr.dandiset.versions.get(version='draft'),
        zarr_archive=zarr,
        metadata={'path': 'foo/bar.zarr', 'schemaVersion': '0.6.3'},
    )


def test_delete_zarr(api_client, owner, zarr_archive, django_capture_on_commit_callbacks):
    other_zarr = ZarrArchiveFactory.create(dandiset=zarr_archive.dandiset)
    ZarrFileFactory.create_batch(3, zarr_archive=zarr_archive)
    ZarrFileFactory.create(zarr_archive=other_zarr)
    ingest_zarr_archive(str(zarr_archive.zarr_id), force=True)
    zarr_archive.refresh_from_db()

    # An asset which is no longer in any version doesn't prevent deletion
    asset = add_zarr_asset(zarr_archive, owner)
    remove_asset_from_version(user=owner, asset=asset, version=asset.versions.get())

    api_client.force_authenticate(user=owner)
    url = f'/api/zarr/{zarr_archive.zarr_id}/'
    with django_capture_on_commit_callbacks() as callbacks:
        resp = api_client.delete(url)
        assert resp.status_code == 202
        assert resp.json()['status'] == ZarrArchiveStatus.DELETING
        assert api_client.get(url).json()['status'] == ZarrArchiveStatus.DELETING

        # Repeating the request is harmless
        assert api_client.delete(url).status_code == 202

    record = AuditRecord.objects.get(record_type='delete_zarr')
    assert record.username == owner.username
    assert record.details == {
        'zarr_id': str(zarr_archive.zarr_id),
        'name': zarr_archive.name,
        'checksum': zarr_archive.checksum,
        'file_count': 3,
        'size': zarr_archive.size,
    }

    assert len(callbacks) == 1
    callbacks[0]()
    assert api_client.get(url).status_code == 404
    assert s3_files(zarr_archive) == []
    assert not Asset.objects.filter(id=asset.id).exists()
    assert len(s3_files(other_zarr)) == 1


def test_delete_zarr_not_owner(api_client, zarr_archive):
    url = f'/api/zarr/{zarr_archive.zarr_id}/'
    assert api_client.delete(url).status_code == 401

    api_client.force_authenticate(user=UserFactory.create())
    assert api_client.delete(url).status_code == 403


def test_delete_zarr_in_use(api_client, owner, zarr_archive):
    add_zarr_asset(zarr_archive, owner)

    api_client.force_authenticate(user=owner)
    assert api_client.delete(f'/api/zarr/{zarr_archive.zarr_id}/').status_code == 409


@pytest.mark.parametrize(
    ('zarr_fields', 'version_status', 'expected'),
    [
        ({'status': ZarrArchiveStatus.INGESTING}, Version.Status.VALID, 400),
        (
            {'status': ZarrArchiveStatus.COMPLETE, 'checksum': 'foo', 'published': True},
            Version.Status.VALID,
            400,
        ),
        ({}, Version.Status.PUBLISHING, 423),
    ],
    ids=['ingesting', 'published', 'publishing'],
)
def test_delete_zarr_refused(
    api_client, owner, zarr_archive, zarr_fields, version_status, expected
):
    ZarrArchive.objects.filter(id=zarr_archive.id).update(**zarr_fields)
    zarr_archive.dandiset.versions.update(status=version_status)

    api_client.force_authenticate(user=owner)
    assert api_client.delete(f'/api/zarr/{zarr_archive.zarr_id}/').status_code == expected
    zarr_archive.refresh_from_db()
    assert zarr_archive.status != ZarrArchiveStatus.DELETING


def test_deleting_zarr_not_modifiable(api_client, owner, deleting_zarr):
    api_client.force_authenticate(user=owner)
    url = f'/api/zarr/{deleting_zarr.zarr_id}'
    upload = [{'path': 'foo', 'base64md5': 'DMF1ucDxtqgxw5niaXcmYQ=='}]
    assert api_client.post(f'{url}/files/', upload).status_code == 409
    assert api_client.delete(f'{url}/files/', [{'path': 'foo'}]).status_code == 409
    assert api_client.post(f'{url}/finalize/').status_code == 409

    ingest_zarr_archive(str(deleting_zarr.zarr_id), force=True)
    with pytest.raises(ZarrArchiveDeletingError):
        add_zarr_asset(deleting_zarr, owner)
    with pytest.raises(NotAllowedError) as exc_info:
        delete_dandiset(user=owner, dandiset=deleting_zarr.dandiset)
    assert 'being deleted' in exc_info.value.message

    deleting_zarr.refresh_from_db()
    assert deleting_zarr.status == ZarrArchiveStatus.DELETING


def test_deleting_zarr_can_be_replaced(api_client, owner, deleting_zarr):
    api_client.force_authenticate(user=owner)
    data = {'name': deleting_zarr.name, 'dandiset': deleting_zarr.dandiset.identifier}
    resp = api_client.post('/api/zarr/', data)
    assert resp.status_code == 200

    # Clients look for an existing zarr by name, and must not find the one being deleted
    results = api_client.get('/api/zarr/', data).json()['results']
    assert [zarr['zarr_id'] for zarr in results] == [resp.json()['zarr_id']]


def test_delete_replacement_keeps_published_zarr(
    api_client, owner, zarr_archive, django_capture_on_commit_callbacks
):
    ZarrFileFactory.create_batch(3, zarr_archive=zarr_archive)
    ingest_zarr_archive(str(zarr_archive.zarr_id), force=True)
    ZarrArchive.objects.filter(id=zarr_archive.id).update(published=True)
    published_files = s3_files(zarr_archive)

    # A changed zarr is uploaded as a new zarr with the same name
    replacement = ZarrArchiveFactory.create(dandiset=zarr_archive.dandiset, name=zarr_archive.name)
    ZarrFileFactory.create(zarr_archive=replacement)

    api_client.force_authenticate(user=owner)
    with django_capture_on_commit_callbacks(execute=True):
        assert api_client.delete(f'/api/zarr/{replacement.zarr_id}/').status_code == 202

    assert s3_files(replacement) == []
    assert s3_files(zarr_archive) == published_files
    zarr_archive.refresh_from_db()
    assert zarr_archive.published
    assert zarr_archive.status == ZarrArchiveStatus.COMPLETE


def test_deletion_resumes_after_failure(mocker, deleting_zarr):
    # Fail after some of the files have been deleted
    def delete_one(client, bucket, keys):
        client.delete_object(Bucket=bucket, Key=keys[0])
        raise ZarrDeletionError

    mocker.patch.object(tasks, '_delete_s3_objects', delete_one)
    with pytest.raises(ZarrDeletionError):
        delete_zarr_archive(str(deleting_zarr.zarr_id))
    assert len(s3_files(deleting_zarr)) == 2
    mocker.stopall()

    # The failed task may still be running for all we know, so wait for its lease to expire
    resume_zarr_deletions()
    delete_zarr_archive(str(deleting_zarr.zarr_id))
    assert len(s3_files(deleting_zarr)) == 2

    ZarrArchive.objects.update(deletion_lease_expires=timezone.now())
    resume_zarr_deletions()
    assert s3_files(deleting_zarr) == []
    assert not ZarrArchive.objects.filter(id=deleting_zarr.id).exists()


def test_deletion_yields_after_time_slice(mocker, deleting_zarr):
    mocker.patch.object(tasks, 'ZARR_DELETION_TIME_SLICE', timedelta(seconds=-1))
    delay = mocker.patch.object(delete_zarr_archive, 'delay')
    delete_zarr_archive(str(deleting_zarr.zarr_id))

    delay.assert_called_once_with(str(deleting_zarr.zarr_id))
    deleting_zarr.refresh_from_db()
    assert deleting_zarr.deletion_lease_expires is None


def test_deletion_waits_for_upload_urls(deleting_zarr):
    url = ZarrUploadURL.objects.create(
        zarr_archive=deleting_zarr,
        path='foo',
        md5='0' * 32,
        expires_at=timezone.now() + timedelta(hours=1),
    )
    delete_zarr_archive(str(deleting_zarr.zarr_id))
    assert s3_files(deleting_zarr) == []

    # The URL is used after the files were deleted
    ZarrFileFactory.create(zarr_archive=deleting_zarr)
    resume_zarr_deletions()
    assert len(s3_files(deleting_zarr)) == 1

    url.expires_at = timezone.now()
    url.save()
    resume_zarr_deletions()
    assert s3_files(deleting_zarr) == []
    assert not ZarrArchive.objects.filter(id=deleting_zarr.id).exists()


def test_deletion_skips_zarr_in_use(owner, zarr_archive):
    ZarrFileFactory.create(zarr_archive=zarr_archive)
    add_zarr_asset(zarr_archive, owner)

    delete_zarr_archive(str(zarr_archive.zarr_id))
    assert len(s3_files(zarr_archive)) == 1

    ZarrArchive.objects.update(status=ZarrArchiveStatus.DELETING)
    with pytest.raises(ZarrDeletionError, match='still in use'):
        delete_zarr_archive(str(zarr_archive.zarr_id))
    assert len(s3_files(zarr_archive)) == 1


def test_delete_s3_objects_reports_failures(mocker):
    client = mocker.Mock()
    client.delete_objects.return_value = {'Errors': [{'Key': 'foo', 'Code': 'SlowDown'}]}
    with pytest.raises(ZarrDeletionError, match='SlowDown'):
        tasks._delete_s3_objects(client, 'bucket', ['foo', 'bar'])
