import dagster as dg
from .defs import assets
from .defs.jobs import us_census_job
from .defs.resources import PostgresResource

defs: dg.Definitions = dg.Definitions(
    assets=dg.load_assets_from_modules([assets]),
    jobs=[us_census_job],
    resources={
        "postgres": PostgresResource(
            host=dg.EnvVar("DB_HOST"),
            port=dg.EnvVar("DB_PORT"),
            user=dg.EnvVar("DB_USER"),
            password=dg.EnvVar("DB_PASSWORD"),
            database=dg.EnvVar("CENSUS_DB_NAME"),
        ),
    }
)