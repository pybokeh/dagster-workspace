import dagster as dg
from typing import Final

MONTHLY_PARTITIONS: Final[dg.MonthlyPartitionsDefinition] = dg.MonthlyPartitionsDefinition(
    start_date="2026-09-01",
    end_offset=-1,  # BLS is roughly 2 months behind when releasing county unemployment data
    timezone="America/New_York",
)