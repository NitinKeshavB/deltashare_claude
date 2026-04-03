"""Recover pipeline notification emails from workflow DB when Databricks spec has none."""

from __future__ import annotations

import json
from typing import TYPE_CHECKING
from typing import List

from loguru import logger

if TYPE_CHECKING:
    from dbrx_api.workflow.db.repository_pipeline import PipelineRepository


async def recover_notification_emails_from_db(
    pipeline_name: str,
    pipeline_repo: PipelineRepository,
) -> List[str]:
    """Recover notification emails from DB (current or history) when Databricks has none.

    Returns:
        Flat deduplicated list of email addresses, or [] if nothing found.
    """
    try:
        current_records = await pipeline_repo.list_by_pipeline_name(pipeline_name)
        for rec in current_records:
            raw = rec.get("notification_list") or rec.get("notification_emails") or "{}"
            parsed = json.loads(raw) if isinstance(raw, str) else (raw or {})
            emails: list[str] = []
            if isinstance(parsed, dict):
                for v in parsed.values():
                    if isinstance(v, list):
                        emails.extend(v)
            if emails:
                return list(dict.fromkeys(emails))

        if current_records:
            pipeline_id = current_records[0].get("pipeline_id")
            if pipeline_id:
                history = await pipeline_repo.get_history(pipeline_id)
                for version in reversed(history):
                    raw = version.get("notification_list") or version.get("notification_emails") or "{}"
                    parsed = json.loads(raw) if isinstance(raw, str) else (raw or {})
                    hist_emails: list[str] = []
                    if isinstance(parsed, dict):
                        for v in parsed.values():
                            if isinstance(v, list):
                                hist_emails.extend(v)
                    if hist_emails:
                        logger.info(
                            "Pipeline '{}': recovered {} notification email(s) from DB history (version={})",
                            pipeline_name,
                            len(hist_emails),
                            version.get("version"),
                        )
                        return list(dict.fromkeys(hist_emails))
    except Exception as e:
        logger.warning("Pipeline '{}': failed to recover notifications from DB: {}", pipeline_name, e)

    return []
