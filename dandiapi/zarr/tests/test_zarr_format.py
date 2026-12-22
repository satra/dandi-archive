from __future__ import annotations

from django.core.management import call_command
import pytest

from dandiapi.api import tasks
from dandiapi.api.models import Asset
from dandiapi.zarr.models import ZarrArchiveStatus
from dandiapi.zarr.tasks import ingest_zarr_archive


@pytest.fixture
def zarr_asset_factory(draft_version, draft_asset_factory, zarr_archive_factory, zarr_file_factory):
    """Create a draft asset for an ingested zarr that contains files at the given paths."""

    def create(*paths: str, **metadata) -> Asset:
        zarr = zarr_archive_factory(
            dandiset=draft_version.dandiset, status=ZarrArchiveStatus.UPLOADED
        )
        for path in paths:
            zarr_file_factory(zarr_archive=zarr, path=path)
        ingest_zarr_archive(zarr.zarr_id)
        zarr.refresh_from_db()
        asset = draft_asset_factory(zarr=zarr, blob=None)
        asset.metadata.update(metadata)
        asset.save()
        draft_version.assets.add(asset)
        return asset

    return create


@pytest.mark.django_db
def test_zarr_v3_is_valid(zarr_asset_factory):
    asset = zarr_asset_factory('zarr.json', '0/zarr.json', '0/c/0')

    tasks.validate_asset_metadata_task(asset.id)

    asset.refresh_from_db()
    assert asset.status == Asset.Status.VALID
    assert asset.validation_errors == []


@pytest.mark.parametrize(
    'paths',
    [
        ('.zgroup', '.zattrs', '0/.zarray', '0/0'),
        ('.zarray', '0'),
        # The root is what matters
        ('0/zarr.json', '0/c/0'),
    ],
    ids=['v2-group', 'v2-array', 'no-root-metadata'],
)
@pytest.mark.django_db
def test_other_zarr_is_invalid(draft_version, zarr_asset_factory, paths):
    asset = zarr_asset_factory(*paths)

    tasks.validate_asset_metadata_task(asset.id)
    tasks.validate_version_metadata_task(draft_version.id)

    asset.refresh_from_db()
    assert asset.status == Asset.Status.INVALID
    assert len(asset.validation_errors) == 1
    assert 'Only Zarr v3 can be published' in asset.validation_errors[0]['message']
    draft_version.refresh_from_db()
    assert not draft_version.publishable


@pytest.mark.django_db
def test_zarr_v2_error_is_added_to_others(zarr_asset_factory):
    asset = zarr_asset_factory('.zgroup', schemaVersion='xxx')

    tasks.validate_asset_metadata_task(asset.id)

    asset.refresh_from_db()
    assert asset.status == Asset.Status.INVALID
    assert len(asset.validation_errors) == 2


@pytest.mark.django_db
def test_zarr_v2_of_allowed_dandiset_is_valid(draft_version, zarr_asset_factory, settings):
    settings.DANDI_ZARR_V2_ALLOWED_DANDISETS = [draft_version.dandiset.identifier]
    asset = zarr_asset_factory('.zgroup')

    tasks.validate_asset_metadata_task(asset.id)

    asset.refresh_from_db()
    assert asset.status == Asset.Status.VALID


@pytest.mark.django_db
def test_revalidate_zarrs(
    zarr_asset_factory, draft_asset_factory, published_asset_factory, zarr_archive_factory
):
    """Zarr v2 assets which were valid before the format was checked become invalid."""
    v2 = zarr_asset_factory('.zgroup')
    v3 = zarr_asset_factory('zarr.json')
    published = published_asset_factory(zarr=zarr_asset_factory('.zgroup').zarr, blob=None)
    pending = draft_asset_factory(zarr=zarr_archive_factory(), blob=None)
    Asset.objects.filter(id__in=[v2.id, v3.id]).update(status=Asset.Status.VALID)

    call_command('revalidate_zarrs')

    statuses = dict(Asset.objects.values_list('id', 'status'))
    assert statuses[v2.id] == Asset.Status.INVALID
    assert statuses[v3.id] == Asset.Status.VALID
    assert statuses[published.id] == Asset.Status.VALID
    assert statuses[pending.id] == Asset.Status.PENDING
