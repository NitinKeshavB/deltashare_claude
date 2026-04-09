"""
Unity Catalog target cleanup helpers for DELETE strategy.

Ensures UC target objects (3-tier FQN) are only removed when no remaining
pipeline or job row still represents an active consumer, accounting for
Databricks resources already removed earlier in the same DELETE pack run.
"""

from dataclasses import dataclass
from datetime import datetime
from datetime import timezone
from typing import Optional
from typing import Set
from uuid import UUID

from dbrx_api.monitoring.structured_log import get_module_logger
from dbrx_api.workflow.db.repository_job import JobRepository
from dbrx_api.workflow.db.repository_pipeline import PipelineRepository

logger = get_module_logger(__name__)


def normalize_uc_target_fqn(fqn: str) -> str:
    """Strip whitespace from a UC 3-tier FQN."""
    return str(fqn or "").strip()


@dataclass
class UcTargetDeleteRunContext:
    """Mutable per-run state for DELETE strategy UC target decisions."""

    pipeline_repo: PipelineRepository
    job_repo: JobRepository
    deleted_databricks_pipeline_ids: Set[str]
    deleted_databricks_job_ids: Set[str]


async def should_delete_uc_target_in_databricks(
    pipeline_repo: PipelineRepository,
    job_repo: JobRepository,
    target_fqn: str,
    *,
    exclude_pipeline_id: Optional[UUID],
    exclude_job_id: Optional[UUID],
    deleted_databricks_pipeline_ids: Set[str],
    deleted_databricks_job_ids: Set[str],
) -> bool:
    """
    Return True if the UC target object may be deleted (no remaining consumers).

    Consumers are active DB rows (pipelines.target_table or jobs.target_asset)
    matching the FQN case-insensitively, excluding:
    - the current pipeline or job row being processed (by business key)
    - rows whose Databricks pipeline/job was already removed this DELETE run
    """
    tnorm = normalize_uc_target_fqn(target_fqn)
    if not tnorm or len(tnorm.split(".")) != 3:
        logger.debug("Skipping UC target guard: invalid or empty 3-tier FQN: {!r}", target_fqn)
        return False

    pipe_rows = await pipeline_repo.list_by_target_table(tnorm, include_deleted=False)
    for row in pipe_rows:
        pid = row.get("pipeline_id")
        if exclude_pipeline_id is not None and pid == exclude_pipeline_id:
            continue
        dbrx_pid = str(row.get("databricks_pipeline_id") or "").strip()
        if dbrx_pid and dbrx_pid in deleted_databricks_pipeline_ids:
            continue
        logger.info(
            "UC target {!r}: remaining pipeline consumer pipeline_id={} databricks_pipeline_id={!r}",
            tnorm,
            pid,
            dbrx_pid or None,
        )
        return False

    job_rows = await job_repo.list_by_target_asset(tnorm, include_deleted=False)
    for row in job_rows:
        jid = row.get("job_id")
        if exclude_job_id is not None and jid == exclude_job_id:
            continue
        dbrx_jid = str(row.get("databricks_job_id") or "").strip()
        if dbrx_jid and dbrx_jid in deleted_databricks_job_ids:
            continue
        logger.info(
            "UC target {!r}: remaining job consumer job_id={} databricks_job_id={!r}",
            tnorm,
            jid,
            dbrx_jid or None,
        )
        return False

    return True


async def delete_uc_target_table_if_allowed(
    workspace_url: str,
    target_fqn: str,
    *,
    exclude_pipeline_id: Optional[UUID],
    exclude_job_id: Optional[UUID],
    ctx: UcTargetDeleteRunContext,
) -> None:
    """
    Drop UC table (best-effort) only when should_delete_uc_target_in_databricks is True.

    Logs WARNING on SDK errors; does not raise.
    """
    allowed = await should_delete_uc_target_in_databricks(
        ctx.pipeline_repo,
        ctx.job_repo,
        target_fqn,
        exclude_pipeline_id=exclude_pipeline_id,
        exclude_job_id=exclude_job_id,
        deleted_databricks_pipeline_ids=ctx.deleted_databricks_pipeline_ids,
        deleted_databricks_job_ids=ctx.deleted_databricks_job_ids,
    )
    if not allowed:
        logger.info("UC target {!r}: not dropping — other consumers still present", target_fqn)
        return
    try:
        from databricks.sdk import WorkspaceClient

        from dbrx_api.dbrx_auth.token_gen import get_auth_token

        session_token = get_auth_token(datetime.now(timezone.utc))[0]
        w_client = WorkspaceClient(host=workspace_url, token=session_token)
        w_client.tables.delete(full_name=normalize_uc_target_fqn(target_fqn))
        logger.info("Deleted UC target table {!r} from Databricks", target_fqn)
    except Exception as e:
        logger.warning("Failed to delete UC target table {!r}: {}", target_fqn, e)
