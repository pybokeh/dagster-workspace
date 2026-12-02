import dagster as dg
from .assets import GROUP_NAME
from .partitions import MONTHLY_PARTITIONS

# Want to exclude partitioned assets since there will be a separate job to materialize partitioned assets that
# will be triggered with a sensor
PARTITIONED_ASSETS = dg.AssetSelection.assets(
    "county_unemployment_summary_partitioned",
    "state_unemployment_summary_partitioned",
)

# Exclude partitioned assets since they will be in another job to be triggered by a sensor.  state_codes is an
# external asset that dagster doesn't materialize
bls_laus_raw_job: dg.UnresolvedAssetJobDefinition = dg.define_asset_job(
    name="bls_laus_raw_job",
    # Filter assets by group name, exclude partitioned assets, and external state_codes asset
    selection=dg.AssetSelection.groups(GROUP_NAME) - PARTITIONED_ASSETS - dg.AssetSelection.assets("state_codes"),
    description="Refresh all BLS LAUS lookup and raw tables in Postgres.",
)

# This job contains partitioned assets that will be triggered by a sensor
bls_laus_summary_job = dg.define_asset_job(
    name="bls_laus_summary_job",
    selection=PARTITIONED_ASSETS,
    partitions_def=MONTHLY_PARTITIONS,  # from .partitions
    description="Build monthly unemployment summaries, one partition per run.",
)