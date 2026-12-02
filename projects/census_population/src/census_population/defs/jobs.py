import dagster as dg
from .assets import GROUP_NAME

us_census_job: dg.UnresolvedAssetJobDefinition = dg.define_asset_job(
    name="us_census_job",
    selection=dg.AssetSelection.groups(GROUP_NAME),
    description="Refresh all US census tables in Postgres.",
)