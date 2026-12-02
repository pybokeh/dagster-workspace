import io
import urllib.request
from typing import Final

import dagster as dg
import polars as pl
from .resources import PostgresResource

GROUP_NAME: Final[str] = "us_census"

RETRY_POLICY: Final[dg.RetryPolicy] = dg.RetryPolicy(
    max_retries=3,
    delay=30,
    backoff=dg.Backoff.EXPONENTIAL,
)


def _df_result(df: pl.DataFrame, table_name: str) -> dg.MaterializeResult:
    """
    Helper function that allows dataframe metadata to be outputted in the dagster UI for each asset that produces
    a dataframe.  Without this helper function, you would have to return dg.MaterializeResult for each
    dataframe-producing asset.  So this is to prevent DRY (Don't Repeat Yourself).
    """

    return dg.MaterializeResult(
        metadata={
            "table_name": dg.MetadataValue.text(table_name),
            "row_count": dg.MetadataValue.int(df.height),
            "columns": dg.MetadataValue.json(df.columns),
            "preview": dg.MetadataValue.md(f"```\n{df.head(10)}\n```"),
        }
    )

def _sql_result(postgres: PostgresResource, table_name: str) -> dg.MaterializeResult:
    """
    Helper function that allows SQL result metadata to be outputted in the dagster UI for each asset that executes
    a table-creating SQL query.  Without this helper function, you would have to return dg.MaterializeResult for each
    table-creating asset.  So this is to prevent DRY (Don't Repeat).
    """

    return dg.MaterializeResult(
        metadata={
            "table_name": dg.MetadataValue.text(table_name),
            "row_count": dg.MetadataValue.int(postgres.row_count(table_name)),
        }
    )

@dg.asset(
    name="county_est_2020_2025",
    group_name=GROUP_NAME,
    description="County population estimates from 2020 through 2025",
    retry_policy=RETRY_POLICY,
    kinds={"postgres"}
)
def county_est_2020_2025(
    context:dg.AssetExecutionContext,
    postgres: PostgresResource
) -> dg.MaterializeResult:
    """
    Table containing county population estimates from 2020 through 2025
    """

    table_name: str = "public.county_est_2020_2025"

    url = "https://www2.census.gov/programs-surveys/popest/datasets/2020-2025/counties/totals/co-est2025-alldata.csv"

    with urllib.request.urlopen(url) as resp:
        raw: bytes = resp.read()

    df = pl.read_csv(
        io.BytesIO(raw),
        encoding="latin1",
        schema_overrides={
            "SUMLEV": pl.String,
            "REGION": pl.String,
            "DIVISION": pl.String,
            "STATE": pl.String,
            "COUNTY": pl.String
        }
    )

    postgres.write_table(df, table_name)
    context.log.info(f"Wrote {df.height} rows to {table_name}")

    return _df_result(df, table_name)