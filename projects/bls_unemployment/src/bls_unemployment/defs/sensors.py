import dagster as dg

from .jobs import bls_laus_raw_job, bls_laus_summary_job
from .partitions import MONTHLY_PARTITIONS


@dg.run_status_sensor(
    name="bls_laus_summary_after_raw_sensor",
    run_status=dg.DagsterRunStatus.SUCCESS,
    monitored_jobs=[bls_laus_raw_job],
    request_job=bls_laus_summary_job,
    default_status=dg.DefaultSensorStatus.STOPPED,
)
def bls_laus_summary_after_raw_sensor(
    context: dg.RunStatusSensorContext,
) -> dg.RunRequest | dg.SkipReason:
    """
    A sensor that watches the raw bls job and triggers the summary job when the raw bls job succeeds.
    """
    partition_key: str | None = MONTHLY_PARTITIONS.get_last_partition_key()
    if partition_key is None:
        return dg.SkipReason("No partitions available yet.")

    return dg.RunRequest(
        run_key=context.dagster_run.run_id,  # OPTIONAL: It is to prevent duplicate runs
        partition_key=partition_key,
    )
