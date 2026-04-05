"""
Status Tracker

Helper for updating share pack status during provisioning.
"""

from uuid import UUID

from dbrx_api.monitoring.structured_log import get_class_logger


class StatusTracker:
    """
    Helper for updating share pack provisioning status.

    Wraps repository calls to update status and log progress.
    """

    logger = get_class_logger(__name__, "StatusTracker")

    def __init__(self, pool, share_pack_id: UUID):
        """
        Initialize status tracker.

        Args:
            pool: asyncpg connection pool
            share_pack_id: Share pack UUID being provisioned
        """
        self.pool = pool
        self.share_pack_id = share_pack_id

    async def update(self, message: str):
        """Update provisioning status in-place (no SCD2 version).

        Intermediate step progress is written in-place on the current row.
        Step-level history is retained in application logs only.
        Terminal states (complete/fail) still create SCD2 versions via their
        own methods.

        Args:
            message: Status message
        """
        from dbrx_api.workflow.db.repository_share_pack import SharePackRepository

        repo = SharePackRepository(self.pool)
        await repo.update_status_in_place(self.share_pack_id, message)
        self.logger.info(f"[{self.share_pack_id}] {message}")

    async def complete(self, message: str = "All steps completed successfully"):
        """
        Mark share pack as COMPLETED.

        Args:
            message: Status message (default: "All steps completed successfully")
        """
        from dbrx_api.workflow.db.repository_share_pack import SharePackRepository

        repo = SharePackRepository(self.pool)
        await repo.update_status(
            self.share_pack_id,
            "COMPLETED",
            provisioning_status=message,
            updated_by="orchestrator",
        )
        self.logger.success(f"[{self.share_pack_id}] Provisioning COMPLETED: {message}")

    async def complete_with_warnings(self, message: str, warnings: list[str]):
        """
        Mark share pack as COMPLETED with warning details in error_message.

        Args:
            message: Status message
            warnings: List of warning messages to include
        """
        from dbrx_api.workflow.db.repository_share_pack import SharePackRepository

        error_message = "Warnings:\n" + "\n".join(f"- {w}" for w in warnings)
        repo = SharePackRepository(self.pool)
        await repo.update_status(
            self.share_pack_id,
            "COMPLETED",
            provisioning_status=message,
            error_message=error_message,
            updated_by="orchestrator",
        )
        self.logger.warning(
            f"[{self.share_pack_id}] Provisioning COMPLETED with {len(warnings)} warning(s): {message}"
        )
        for w in warnings:
            self.logger.warning(f"[{self.share_pack_id}]   - {w}")

    async def fail(self, error: str, provisioning_status: str = "Provisioning failed"):
        """
        Mark share pack as FAILED.

        Args:
            error: Error message
            provisioning_status: Optional status message (e.g. step where failed); defaults to
                "Provisioning failed" so FAILED row has an explicit message.
        """
        from dbrx_api.workflow.db.repository_share_pack import SharePackRepository

        repo = SharePackRepository(self.pool)
        await repo.update_status(
            self.share_pack_id,
            "FAILED",
            provisioning_status=provisioning_status,
            error_message=error,
            updated_by="orchestrator",
        )
        self.logger.error(f"[{self.share_pack_id}] Provisioning FAILED: {error}")

        # For MVP, skip notification system
        # In full implementation:
        # from dbrx_api.workflow.sync.notification_sender import send_failure_notification
        # await send_failure_notification(self.pool, self.share_pack_id, error)
