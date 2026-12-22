from __future__ import annotations

import djclick as click

from dandiapi.api.models import Asset
from dandiapi.api.services.metadata import validate_asset_metadata
from dandiapi.zarr.models import ZarrArchiveStatus


@click.command()
@click.option('--dry-run', is_flag=True, default=False)
def revalidate_zarrs(*, dry_run: bool):
    """
    Revalidate all unpublished zarr assets.

    Assets are only validated when they change, so run this after changing what makes a zarr valid.
    """
    # Zarrs which aren't fully ingested are validated once they are
    assets = Asset.objects.filter(
        published=False, zarr__status=ZarrArchiveStatus.COMPLETE
    ).select_related('zarr__dandiset')
    click.echo(f'Revalidating {assets.count()} zarr assets')
    if dry_run:
        return
    for asset in assets.iterator():
        if not validate_asset_metadata(asset=asset):
            click.echo(f'Unable to validate asset {asset.id}', err=True)
