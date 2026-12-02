import dagster as dg

from .defs import assets
from .defs.assets import state_codes
from .defs.jobs import bls_laus_raw_job, bls_laus_summary_job
from .defs.resources import BlsApiResource, PostgresResource
from .defs.schedules import bls_laus_schedule
from .defs.sensors import bls_laus_summary_after_raw_sensor

# state_codes is an external asset defined with an AssetSpec
# It isn't discoverable with the load_assets_from_modules() method
# So have to add it explicitly in the assets= parameter

all_assets = dg.load_assets_from_modules([assets])

defs: dg.Definitions = dg.Definitions(
    assets=[*all_assets, state_codes],
    # job for raw assets and job for partitioned, summary assets
    jobs=[bls_laus_raw_job, bls_laus_summary_job],
    # First Friday of each month
    schedules=[bls_laus_schedule],
    # A sensor that triggers the summary job when it senses the successful completion of the raw job
    sensors=[bls_laus_summary_after_raw_sensor],
    resources={
        "bls_api": BlsApiResource(
            user_agent=dg.EnvVar("BLS_USER_AGENT"),
        ),
        "postgres": PostgresResource(
            host=dg.EnvVar("DB_HOST"),
            port=dg.EnvVar("DB_PORT"),
            user=dg.EnvVar("DB_USER"),
            password=dg.EnvVar("DB_PASSWORD"),
            database=dg.EnvVar("BLS_DB_NAME"),
        ),
    },
)