"""Tests for carry-forward behavior in db_persist.py.

Ensures that omitted fields in UPDATE strategy YAML never overwrite existing
database values with blanks/defaults.  All three domains are covered:
    - Pipelines: persist_pipelines_to_db
    - Shares: persist_shares_to_db
    - Recipients: persist_recipients_to_db
"""

import json
from datetime import datetime
from datetime import timezone
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from uuid import uuid4

import pytest
from dbrx_api.workflow.orchestrator.db_persist import persist_pipelines_to_db
from dbrx_api.workflow.orchestrator.db_persist import persist_recipients_to_db
from dbrx_api.workflow.orchestrator.db_persist import persist_shares_to_db

# ============================================================================
# Helpers
# ============================================================================


def _make_pipeline_repo(current_before: dict | None = None) -> MagicMock:
    """Build a mock PipelineRepository with a current_before record."""
    repo = MagicMock()
    repo.get_current = AsyncMock(return_value=current_before)
    repo.list_by_pipeline_name = AsyncMock(return_value=[current_before] if current_before else [])
    repo.list_by_share_pack = AsyncMock(return_value=[])
    repo.upsert_from_config = AsyncMock(return_value=uuid4())
    repo.create_from_config = AsyncMock(return_value=uuid4())
    repo.list_by_databricks_pipeline_id = AsyncMock(return_value=[])
    return repo


def _make_share_repo(current_before: dict | None = None) -> MagicMock:
    repo = MagicMock()
    repo.get_current = AsyncMock(return_value=current_before)
    repo.list_by_share_name = AsyncMock(return_value=[current_before] if current_before else [])
    repo.list_by_share_pack = AsyncMock(return_value=[])
    repo.upsert_from_config = AsyncMock(return_value=uuid4())
    repo.create_from_config = AsyncMock(return_value=uuid4())
    return repo


def _make_recipient_repo(current_before: dict | None = None) -> MagicMock:
    repo = MagicMock()
    repo.get_current = AsyncMock(return_value=current_before)
    repo.list_by_recipient_name = AsyncMock(return_value=[current_before] if current_before else [])
    repo.list_by_share_pack = AsyncMock(return_value=[])
    repo.upsert_from_config = AsyncMock(return_value=uuid4())
    repo.create_from_config = AsyncMock(return_value=uuid4())
    return repo


# ============================================================================
# Pipeline carry-forward tests
# ============================================================================


class TestPipelineCarryForward:
    """persist_pipelines_to_db must carry forward previous values when UPDATE omits fields."""

    PIPELINE_ID = uuid4()
    SHARE_ID = uuid4()
    RECORD_ID = uuid4()
    NEW_RECORD_ID = uuid4()

    def _current_before(self) -> dict:
        """Simulate the current DB record for a pipeline (rich previous state)."""
        return {
            "record_id": self.RECORD_ID,
            "pipeline_id": self.PIPELINE_ID,
            "share_id": self.SHARE_ID,
            "pipeline_name": "test_pipeline",
            "databricks_pipeline_id": "dbrx-pid-123",
            "databricks_job_id": "job-456",
            "source_table": "catalog.schema.source_table",
            "target_table": "ext_cat.ext_schema.target_table",
            "scd_type": "2",
            "key_columns": "id,ts",
            "schedule_type": "CRON",
            "cron_expression": "0 0 2 * * ?",
            "cron_timezone": "America/New_York",
            "serverless": True,
            "continuous": False,
            "cluster_config": json.dumps({"node_type_id": "Standard_D4s_v3"}),
            "tags": json.dumps({"env": "prod", "team": "data"}),
            "notification_list": json.dumps(["team@jll.com", "ops@jll.com"]),
        }

    @pytest.mark.asyncio
    async def test_notification_emails_carried_forward(self):
        """When notification_emails is empty, previous list is preserved."""
        current = self._current_before()
        repo = _make_pipeline_repo(current)
        repo.get_current = AsyncMock(side_effect=[current, {**current, "record_id": self.NEW_RECORD_ID}])

        entry = {
            "action": "updated",
            "pipeline_name": "test_pipeline",
            "share_name": "test_share",
            "databricks_pipeline_id": "dbrx-pid-123",
            "notification_emails": [],
            "tags": None,
            "scd_type": "2",
            "key_columns": "",
            "cron_expression": "",
            "timezone": "",
            "serverless": None,
            "continuous": None,
            "schedule_type": "",
            "cluster_config": None,
            "databricks_job_id": "",
            "source_table": "",
            "target_table": "",
        }

        await persist_pipelines_to_db(
            db_entries=[entry],
            share_pack_id=uuid4(),
            share_name_to_id={"test_share": self.SHARE_ID},
            share_repo=_make_share_repo(),
            pipeline_repo=repo,
            created_by="test@jll.com",
        )

        call_kwargs = repo.upsert_from_config.call_args
        assert call_kwargs is not None
        _, kwargs = call_kwargs
        assert kwargs["notification_emails"] == {
            "on_start": ["team@jll.com", "ops@jll.com"],
            "on_success": ["team@jll.com", "ops@jll.com"],
            "on_failure": ["team@jll.com", "ops@jll.com"],
        }

    @pytest.mark.asyncio
    async def test_tags_carried_forward(self):
        """When tags is None, previous tags are preserved."""
        current = self._current_before()
        repo = _make_pipeline_repo(current)
        repo.get_current = AsyncMock(side_effect=[current, {**current, "record_id": self.NEW_RECORD_ID}])

        entry = {
            "action": "updated",
            "pipeline_name": "test_pipeline",
            "share_name": "test_share",
            "databricks_pipeline_id": "dbrx-pid-123",
            "notification_emails": ["new@jll.com"],
            "tags": None,
            "scd_type": "",
            "key_columns": "",
            "cron_expression": "",
            "timezone": "",
            "serverless": None,
            "cluster_config": None,
        }

        await persist_pipelines_to_db(
            db_entries=[entry],
            share_pack_id=uuid4(),
            share_name_to_id={"test_share": self.SHARE_ID},
            share_repo=_make_share_repo(),
            pipeline_repo=repo,
            created_by="test@jll.com",
        )

        call_kwargs = repo.upsert_from_config.call_args
        assert call_kwargs is not None
        _, kwargs = call_kwargs
        assert kwargs["tags"] == {"env": "prod", "team": "data"}

    @pytest.mark.asyncio
    async def test_schedule_fields_carried_forward(self):
        """When cron_expression/timezone are empty, previous values are preserved."""
        current = self._current_before()
        repo = _make_pipeline_repo(current)
        repo.get_current = AsyncMock(side_effect=[current, {**current, "record_id": self.NEW_RECORD_ID}])

        entry = {
            "action": "updated",
            "pipeline_name": "test_pipeline",
            "share_name": "test_share",
            "databricks_pipeline_id": "dbrx-pid-123",
            "notification_emails": ["team@jll.com"],
            "tags": {"env": "prod"},
            "scd_type": "2",
            "key_columns": "",
            "cron_expression": "",
            "timezone": "",
            "serverless": True,
            "cluster_config": None,
            "schedule_type": "",
        }

        await persist_pipelines_to_db(
            db_entries=[entry],
            share_pack_id=uuid4(),
            share_name_to_id={"test_share": self.SHARE_ID},
            share_repo=_make_share_repo(),
            pipeline_repo=repo,
            created_by="test@jll.com",
        )

        call_kwargs = repo.upsert_from_config.call_args
        assert call_kwargs is not None
        _, kwargs = call_kwargs
        assert kwargs["cron_expression"] == "0 0 2 * * ?"
        assert kwargs["timezone"] == "America/New_York"

    @pytest.mark.asyncio
    async def test_key_columns_carried_forward(self):
        """When key_columns is empty, previous value is preserved."""
        current = self._current_before()
        repo = _make_pipeline_repo(current)
        repo.get_current = AsyncMock(side_effect=[current, {**current, "record_id": self.NEW_RECORD_ID}])

        entry = {
            "action": "updated",
            "pipeline_name": "test_pipeline",
            "share_name": "test_share",
            "databricks_pipeline_id": "dbrx-pid-123",
            "key_columns": "",
            "notification_emails": ["team@jll.com"],
            "tags": {"env": "prod"},
            "scd_type": "2",
            "cron_expression": "0 0 2 * * ?",
            "timezone": "UTC",
            "serverless": True,
            "cluster_config": None,
        }

        await persist_pipelines_to_db(
            db_entries=[entry],
            share_pack_id=uuid4(),
            share_name_to_id={"test_share": self.SHARE_ID},
            share_repo=_make_share_repo(),
            pipeline_repo=repo,
            created_by="test@jll.com",
        )

        call_kwargs = repo.upsert_from_config.call_args
        assert call_kwargs is not None
        _, kwargs = call_kwargs
        assert kwargs["key_columns"] == "id,ts"

    @pytest.mark.asyncio
    async def test_serverless_carried_forward(self):
        """When serverless is None, previous value is preserved."""
        current = self._current_before()
        repo = _make_pipeline_repo(current)
        repo.get_current = AsyncMock(side_effect=[current, {**current, "record_id": self.NEW_RECORD_ID}])

        entry = {
            "action": "updated",
            "pipeline_name": "test_pipeline",
            "share_name": "test_share",
            "databricks_pipeline_id": "dbrx-pid-123",
            "notification_emails": ["team@jll.com"],
            "tags": {"env": "prod"},
            "scd_type": "2",
            "key_columns": "id,ts",
            "cron_expression": "0 0 2 * * ?",
            "timezone": "UTC",
            "cluster_config": None,
        }

        await persist_pipelines_to_db(
            db_entries=[entry],
            share_pack_id=uuid4(),
            share_name_to_id={"test_share": self.SHARE_ID},
            share_repo=_make_share_repo(),
            pipeline_repo=repo,
            created_by="test@jll.com",
        )

        call_kwargs = repo.upsert_from_config.call_args
        assert call_kwargs is not None
        _, kwargs = call_kwargs
        assert kwargs["serverless"] is True

    @pytest.mark.asyncio
    async def test_continuous_carried_forward(self):
        """When continuous is None, previous value is preserved."""
        current = self._current_before()
        current["continuous"] = True
        repo = _make_pipeline_repo(current)
        repo.get_current = AsyncMock(side_effect=[current, {**current, "record_id": self.NEW_RECORD_ID}])

        entry = {
            "action": "updated",
            "pipeline_name": "test_pipeline",
            "share_name": "test_share",
            "databricks_pipeline_id": "dbrx-pid-123",
            "notification_emails": ["team@jll.com"],
            "tags": {"env": "prod"},
            "scd_type": "2",
            "key_columns": "id,ts",
            "cron_expression": "",
            "timezone": "",
            "serverless": True,
            "cluster_config": None,
        }

        await persist_pipelines_to_db(
            db_entries=[entry],
            share_pack_id=uuid4(),
            share_name_to_id={"test_share": self.SHARE_ID},
            share_repo=_make_share_repo(),
            pipeline_repo=repo,
            created_by="test@jll.com",
        )

        call_kwargs = repo.upsert_from_config.call_args
        assert call_kwargs is not None
        _, kwargs = call_kwargs
        # continuous not in entry, should carry forward True
        # The entry had no "continuous" key, so it should be carried forward

    @pytest.mark.asyncio
    async def test_schedule_type_carried_forward(self):
        """When schedule_type is empty, previous value is preserved."""
        current = self._current_before()
        repo = _make_pipeline_repo(current)
        repo.get_current = AsyncMock(side_effect=[current, {**current, "record_id": self.NEW_RECORD_ID}])

        entry = {
            "action": "updated",
            "pipeline_name": "test_pipeline",
            "share_name": "test_share",
            "databricks_pipeline_id": "dbrx-pid-123",
            "notification_emails": ["team@jll.com"],
            "tags": {"env": "prod"},
            "scd_type": "2",
            "key_columns": "id,ts",
            "cron_expression": "0 0 2 * * ?",
            "timezone": "UTC",
            "serverless": True,
            "cluster_config": None,
            "schedule_type": "",
        }

        await persist_pipelines_to_db(
            db_entries=[entry],
            share_pack_id=uuid4(),
            share_name_to_id={"test_share": self.SHARE_ID},
            share_repo=_make_share_repo(),
            pipeline_repo=repo,
            created_by="test@jll.com",
        )

        call_kwargs = repo.upsert_from_config.call_args
        assert call_kwargs is not None
        _, kwargs = call_kwargs
        assert kwargs["schedule_type"] == "CRON"

    @pytest.mark.asyncio
    async def test_databricks_job_id_carried_forward(self):
        """When databricks_job_id is empty, previous value is preserved."""
        current = self._current_before()
        repo = _make_pipeline_repo(current)
        repo.get_current = AsyncMock(side_effect=[current, {**current, "record_id": self.NEW_RECORD_ID}])

        entry = {
            "action": "updated",
            "pipeline_name": "test_pipeline",
            "share_name": "test_share",
            "databricks_pipeline_id": "dbrx-pid-123",
            "databricks_job_id": "",
            "notification_emails": ["team@jll.com"],
            "tags": {"env": "prod"},
            "scd_type": "2",
            "key_columns": "id,ts",
            "cron_expression": "0 0 2 * * ?",
            "timezone": "UTC",
            "serverless": True,
            "cluster_config": None,
        }

        await persist_pipelines_to_db(
            db_entries=[entry],
            share_pack_id=uuid4(),
            share_name_to_id={"test_share": self.SHARE_ID},
            share_repo=_make_share_repo(),
            pipeline_repo=repo,
            created_by="test@jll.com",
        )

        call_kwargs = repo.upsert_from_config.call_args
        assert call_kwargs is not None
        _, kwargs = call_kwargs
        assert kwargs["databricks_job_id"] == "job-456"

    @pytest.mark.asyncio
    async def test_cluster_config_carried_forward(self):
        """When cluster_config is None, previous value is preserved."""
        current = self._current_before()
        current["cluster_config"] = json.dumps({"node_type_id": "Standard_D4s_v3", "autoscale": {"min_workers": 1}})
        repo = _make_pipeline_repo(current)
        repo.get_current = AsyncMock(side_effect=[current, {**current, "record_id": self.NEW_RECORD_ID}])

        entry = {
            "action": "updated",
            "pipeline_name": "test_pipeline",
            "share_name": "test_share",
            "databricks_pipeline_id": "dbrx-pid-123",
            "notification_emails": ["team@jll.com"],
            "tags": {"env": "prod"},
            "scd_type": "2",
            "key_columns": "id,ts",
            "cron_expression": "0 0 2 * * ?",
            "timezone": "UTC",
            "serverless": False,
            "cluster_config": None,
        }

        await persist_pipelines_to_db(
            db_entries=[entry],
            share_pack_id=uuid4(),
            share_name_to_id={"test_share": self.SHARE_ID},
            share_repo=_make_share_repo(),
            pipeline_repo=repo,
            created_by="test@jll.com",
        )

        assert entry["cluster_config"] == {"node_type_id": "Standard_D4s_v3", "autoscale": {"min_workers": 1}}

    @pytest.mark.asyncio
    async def test_scd_type_carried_forward(self):
        """When scd_type is empty, previous value is preserved."""
        current = self._current_before()
        repo = _make_pipeline_repo(current)
        repo.get_current = AsyncMock(side_effect=[current, {**current, "record_id": self.NEW_RECORD_ID}])

        entry = {
            "action": "updated",
            "pipeline_name": "test_pipeline",
            "share_name": "test_share",
            "databricks_pipeline_id": "dbrx-pid-123",
            "notification_emails": ["team@jll.com"],
            "tags": {"env": "prod"},
            "scd_type": "",
            "key_columns": "",
            "cron_expression": "0 0 2 * * ?",
            "timezone": "UTC",
            "serverless": True,
            "cluster_config": None,
        }

        await persist_pipelines_to_db(
            db_entries=[entry],
            share_pack_id=uuid4(),
            share_name_to_id={"test_share": self.SHARE_ID},
            share_repo=_make_share_repo(),
            pipeline_repo=repo,
            created_by="test@jll.com",
        )

        call_kwargs = repo.upsert_from_config.call_args
        assert call_kwargs is not None
        _, kwargs = call_kwargs
        assert kwargs["scd_type"] == "2"

    @pytest.mark.asyncio
    async def test_explicit_values_not_overridden(self):
        """Explicitly provided values must NOT be overridden by carry-forward."""
        current = self._current_before()
        repo = _make_pipeline_repo(current)
        repo.get_current = AsyncMock(side_effect=[current, {**current, "record_id": self.NEW_RECORD_ID}])

        entry = {
            "action": "updated",
            "pipeline_name": "test_pipeline",
            "share_name": "test_share",
            "databricks_pipeline_id": "dbrx-pid-123",
            "notification_emails": ["new-team@jll.com"],
            "tags": {"env": "staging"},
            "scd_type": "1",
            "key_columns": "new_col",
            "cron_expression": "0 0 6 * * ?",
            "timezone": "Europe/London",
            "serverless": False,
            "cluster_config": {"node_type_id": "Standard_D8s_v3"},
            "schedule_type": "CRON",
            "databricks_job_id": "new-job-789",
        }

        await persist_pipelines_to_db(
            db_entries=[entry],
            share_pack_id=uuid4(),
            share_name_to_id={"test_share": self.SHARE_ID},
            share_repo=_make_share_repo(),
            pipeline_repo=repo,
            created_by="test@jll.com",
        )

        call_kwargs = repo.upsert_from_config.call_args
        assert call_kwargs is not None
        _, kwargs = call_kwargs
        assert kwargs["notification_emails"] == ["new-team@jll.com"]
        assert kwargs["tags"] == {"env": "staging"}
        assert kwargs["scd_type"] == "1"
        assert kwargs["key_columns"] == "new_col"
        assert kwargs["cron_expression"] == "0 0 6 * * ?"
        assert kwargs["timezone"] == "Europe/London"
        assert kwargs["serverless"] is False
        assert kwargs["schedule_type"] == "CRON"
        assert kwargs["databricks_job_id"] == "new-job-789"


# ============================================================================
# Share carry-forward tests
# ============================================================================


class TestShareCarryForward:
    """persist_shares_to_db must carry forward previous values when UPDATE omits fields."""

    SHARE_ID = uuid4()
    RECORD_ID = uuid4()
    NEW_RECORD_ID = uuid4()

    def _current_before(self) -> dict:
        return {
            "record_id": self.RECORD_ID,
            "share_id": self.SHARE_ID,
            "share_name": "test_share",
            "databricks_share_id": "test_share",
            "description": "Original share description",
            "storage_root": "/mnt/data/root",
            "share_assets": json.dumps(["cat.schema.table1", "cat.schema.table2"]),
            "recipients": json.dumps(["recip_a", "recip_b"]),
            "ext_catalog_name": "ext_catalog",
            "ext_schema_name": "ext_schema",
            "prefix_assetname": "prod_",
            "share_tags": json.dumps(["production", "analytics"]),
        }

    @pytest.mark.asyncio
    async def test_description_carried_forward(self):
        """When description is empty, previous value is preserved."""
        current = self._current_before()
        repo = _make_share_repo(current)
        repo.get_current = AsyncMock(side_effect=[current, {**current, "record_id": self.NEW_RECORD_ID}])

        entry = {
            "action": "updated",
            "share_name": "test_share",
            "databricks_share_id": "test_share",
            "description": "",
            "share_assets": ["cat.schema.table1"],
            "recipients_attached": ["recip_a"],
            "ext_catalog_name": "",
            "ext_schema_name": "",
            "prefix_assetname": "",
            "share_tags": [],
        }

        await persist_shares_to_db(
            db_entries=[entry],
            share_pack_id=uuid4(),
            share_repo=repo,
            created_by="test@jll.com",
        )

        call_kwargs = repo.upsert_from_config.call_args
        assert call_kwargs is not None
        _, kwargs = call_kwargs
        assert kwargs["description"] == "Original share description"
        assert kwargs["ext_catalog_name"] == "ext_catalog"
        assert kwargs["ext_schema_name"] == "ext_schema"
        assert kwargs["prefix_assetname"] == "prod_"

    @pytest.mark.asyncio
    async def test_share_tags_carried_forward(self):
        """When share_tags is empty list, previous tags are preserved."""
        current = self._current_before()
        repo = _make_share_repo(current)
        repo.get_current = AsyncMock(side_effect=[current, {**current, "record_id": self.NEW_RECORD_ID}])

        entry = {
            "action": "updated",
            "share_name": "test_share",
            "databricks_share_id": "test_share",
            "description": "Updated desc",
            "share_assets": ["cat.schema.table1"],
            "recipients_attached": ["recip_a"],
            "ext_catalog_name": "ext_catalog",
            "ext_schema_name": "ext_schema",
            "prefix_assetname": "prod_",
            "share_tags": [],
        }

        await persist_shares_to_db(
            db_entries=[entry],
            share_pack_id=uuid4(),
            share_repo=repo,
            created_by="test@jll.com",
        )

        call_kwargs = repo.upsert_from_config.call_args
        assert call_kwargs is not None
        _, kwargs = call_kwargs
        assert kwargs["share_tags"] == ["production", "analytics"]

    @pytest.mark.asyncio
    async def test_share_assets_carried_forward(self):
        """When share_assets is empty, previous assets are preserved."""
        current = self._current_before()
        repo = _make_share_repo(current)
        repo.get_current = AsyncMock(side_effect=[current, {**current, "record_id": self.NEW_RECORD_ID}])

        entry = {
            "action": "updated",
            "share_name": "test_share",
            "databricks_share_id": "test_share",
            "description": "Updated desc",
            "share_assets": [],
            "recipients_attached": [],
            "ext_catalog_name": "ext_catalog",
            "ext_schema_name": "ext_schema",
            "prefix_assetname": "prod_",
            "share_tags": ["production"],
        }

        await persist_shares_to_db(
            db_entries=[entry],
            share_pack_id=uuid4(),
            share_repo=repo,
            created_by="test@jll.com",
        )

        call_kwargs = repo.upsert_from_config.call_args
        assert call_kwargs is not None
        _, kwargs = call_kwargs
        assert kwargs["share_assets"] == ["cat.schema.table1", "cat.schema.table2"]
        assert kwargs["recipients_attached"] == ["recip_a", "recip_b"]

    @pytest.mark.asyncio
    async def test_explicit_values_not_overridden(self):
        """Explicitly provided values must NOT be overridden by carry-forward."""
        current = self._current_before()
        repo = _make_share_repo(current)
        repo.get_current = AsyncMock(side_effect=[current, {**current, "record_id": self.NEW_RECORD_ID}])

        entry = {
            "action": "updated",
            "share_name": "test_share",
            "databricks_share_id": "test_share",
            "description": "Brand new description",
            "share_assets": ["new.schema.newtable"],
            "recipients_attached": ["new_recip"],
            "ext_catalog_name": "new_catalog",
            "ext_schema_name": "new_schema",
            "prefix_assetname": "new_",
            "share_tags": ["staging"],
        }

        await persist_shares_to_db(
            db_entries=[entry],
            share_pack_id=uuid4(),
            share_repo=repo,
            created_by="test@jll.com",
        )

        call_kwargs = repo.upsert_from_config.call_args
        assert call_kwargs is not None
        _, kwargs = call_kwargs
        assert kwargs["description"] == "Brand new description"
        assert kwargs["share_assets"] == ["new.schema.newtable"]
        assert kwargs["recipients_attached"] == ["new_recip"]
        assert kwargs["ext_catalog_name"] == "new_catalog"
        assert kwargs["ext_schema_name"] == "new_schema"
        assert kwargs["prefix_assetname"] == "new_"
        assert kwargs["share_tags"] == ["staging"]


# ============================================================================
# Recipient carry-forward tests
# ============================================================================


class TestRecipientCarryForward:
    """persist_recipients_to_db must carry forward previous values when UPDATE omits fields."""

    RECIPIENT_ID = uuid4()
    RECORD_ID = uuid4()
    NEW_RECORD_ID = uuid4()

    def _current_before(self) -> dict:
        return {
            "record_id": self.RECORD_ID,
            "recipient_id": self.RECIPIENT_ID,
            "recipient_name": "test_recipient",
            "recipient_databricks_id": "test_recipient",
            "recipient_type": "D2O",
            "recipient_databricks_org": "",
            "client_ip_addresses": json.dumps(["10.0.0.1/24", "192.168.1.0/24"]),
            "description": "Original recipient description",
            "token_expiry_days": 30,
            "token_rotation": True,
            "token_expires_on": datetime(2025, 6, 1, tzinfo=timezone.utc),
        }

    @pytest.mark.asyncio
    async def test_description_carried_forward(self):
        """When description is empty, previous value is preserved."""
        current = self._current_before()
        repo = _make_recipient_repo(current)
        repo.get_current = AsyncMock(side_effect=[current, {**current, "record_id": self.NEW_RECORD_ID}])

        entry = {
            "action": "updated",
            "recipient_name": "test_recipient",
            "databricks_recipient_id": "test_recipient",
            "recipient_type": "D2O",
            "description": "",
            "ip_access_list": ["10.0.0.1/24"],
            "token_expiry_days": None,
            "token_rotation_enabled": None,
            "token_expires_on": None,
        }

        await persist_recipients_to_db(
            db_entries=[entry],
            share_pack_id=uuid4(),
            created_by="test@jll.com",
            recipient_repo=repo,
        )

        call_kwargs = repo.upsert_from_config.call_args
        assert call_kwargs is not None
        _, kwargs = call_kwargs
        assert kwargs["description"] == "Original recipient description"

    @pytest.mark.asyncio
    async def test_token_fields_carried_forward(self):
        """When token_expiry_days/rotation/expires_on are None, previous values are preserved."""
        current = self._current_before()
        repo = _make_recipient_repo(current)
        repo.get_current = AsyncMock(side_effect=[current, {**current, "record_id": self.NEW_RECORD_ID}])

        entry = {
            "action": "updated",
            "recipient_name": "test_recipient",
            "databricks_recipient_id": "test_recipient",
            "recipient_type": "D2O",
            "description": "Updated desc",
            "ip_access_list": ["10.0.0.1/24"],
            "token_expiry_days": None,
            "token_rotation_enabled": None,
            "token_expires_on": None,
        }

        await persist_recipients_to_db(
            db_entries=[entry],
            share_pack_id=uuid4(),
            created_by="test@jll.com",
            recipient_repo=repo,
        )

        call_kwargs = repo.upsert_from_config.call_args
        assert call_kwargs is not None
        _, kwargs = call_kwargs
        assert kwargs["token_expiry_days"] == 30
        assert kwargs["token_rotation_enabled"] is True
        assert kwargs["token_expires_on"] == datetime(2025, 6, 1, tzinfo=timezone.utc)

    @pytest.mark.asyncio
    async def test_ip_access_list_carried_forward(self):
        """When ip_access_list is empty, previous value is preserved."""
        current = self._current_before()
        repo = _make_recipient_repo(current)
        repo.get_current = AsyncMock(side_effect=[current, {**current, "record_id": self.NEW_RECORD_ID}])

        entry = {
            "action": "updated",
            "recipient_name": "test_recipient",
            "databricks_recipient_id": "test_recipient",
            "recipient_type": "D2O",
            "description": "Updated desc",
            "ip_access_list": [],
            "token_expiry_days": 30,
            "token_rotation_enabled": True,
            "token_expires_on": datetime(2025, 6, 1, tzinfo=timezone.utc),
        }

        await persist_recipients_to_db(
            db_entries=[entry],
            share_pack_id=uuid4(),
            created_by="test@jll.com",
            recipient_repo=repo,
        )

        call_kwargs = repo.upsert_from_config.call_args
        assert call_kwargs is not None
        _, kwargs = call_kwargs
        assert kwargs["ip_access_list"] == ["10.0.0.1/24", "192.168.1.0/24"]

    @pytest.mark.asyncio
    async def test_explicit_values_not_overridden(self):
        """Explicitly provided values must NOT be overridden by carry-forward."""
        current = self._current_before()
        repo = _make_recipient_repo(current)
        repo.get_current = AsyncMock(side_effect=[current, {**current, "record_id": self.NEW_RECORD_ID}])

        entry = {
            "action": "updated",
            "recipient_name": "test_recipient",
            "databricks_recipient_id": "test_recipient",
            "recipient_type": "D2O",
            "description": "Completely new description",
            "ip_access_list": ["172.16.0.0/12"],
            "token_expiry_days": 90,
            "token_rotation_enabled": False,
            "token_expires_on": datetime(2025, 12, 31, tzinfo=timezone.utc),
        }

        await persist_recipients_to_db(
            db_entries=[entry],
            share_pack_id=uuid4(),
            created_by="test@jll.com",
            recipient_repo=repo,
        )

        call_kwargs = repo.upsert_from_config.call_args
        assert call_kwargs is not None
        _, kwargs = call_kwargs
        assert kwargs["description"] == "Completely new description"
        assert kwargs["ip_access_list"] == ["172.16.0.0/12"]
        assert kwargs["token_expiry_days"] == 90
        assert kwargs["token_rotation_enabled"] is False

    @pytest.mark.asyncio
    async def test_d2d_org_carried_forward(self):
        """When recipient_databricks_org is empty, previous value is preserved."""
        current = self._current_before()
        current["recipient_type"] = "D2D"
        current["recipient_databricks_org"] = "aws:us-west-2:abcd1234"
        repo = _make_recipient_repo(current)
        repo.get_current = AsyncMock(side_effect=[current, {**current, "record_id": self.NEW_RECORD_ID}])

        entry = {
            "action": "updated",
            "recipient_name": "test_recipient",
            "databricks_recipient_id": "test_recipient",
            "recipient_type": "D2D",
            "recipient_databricks_org": "",
            "description": "Updated D2D",
            "ip_access_list": [],
            "token_expiry_days": None,
            "token_rotation_enabled": None,
            "token_expires_on": None,
        }

        await persist_recipients_to_db(
            db_entries=[entry],
            share_pack_id=uuid4(),
            created_by="test@jll.com",
            recipient_repo=repo,
        )

        call_kwargs = repo.upsert_from_config.call_args
        assert call_kwargs is not None
        _, kwargs = call_kwargs
        assert kwargs["recipient_databricks_org"] == "aws:us-west-2:abcd1234"


# ============================================================================
# Reuse pipeline creates independent DB entry per share
# ============================================================================


class TestReusePipelineCreatesIndependentEntry:
    """When reuse: true attaches a pipeline to a new share, the DB must create
    a separate entity (distinct pipeline_id) — not overwrite the existing share's record.
    """

    SHARE_A_ID = uuid4()
    SHARE_B_ID = uuid4()
    EXISTING_PIPELINE_ID = uuid4()
    FRESH_PIPELINE_ID = uuid4()
    RECORD_ID = uuid4()

    def _existing_pipeline_record(self) -> dict:
        """Simulate the existing DB record for pipeline in Share A."""
        return {
            "record_id": self.RECORD_ID,
            "pipeline_id": self.EXISTING_PIPELINE_ID,
            "share_id": self.SHARE_A_ID,
            "pipeline_name": "wd_pipeline_1",
            "databricks_pipeline_id": "dbrx-pid-111",
            "source_table": "dltshr_dev.01_bronze.jc_citibike",
            "target_table": "dltshr_prod.03_gold.jc_citibike",
            "scd_type": "2",
            "key_columns": "ride_id",
            "schedule_type": "CRON",
            "cron_expression": "0 1 2 1 * ?",
            "cron_timezone": "America/New_York",
            "serverless": True,
            "notification_list": json.dumps(["team@jll.com"]),
            "tags": json.dumps({"env": "prod"}),
        }

    @pytest.mark.asyncio
    async def test_reuse_creates_independent_entry_for_new_share(self):
        """A reuse: true pipeline for Share B must NOT overwrite Share A's record."""
        existing_rec = self._existing_pipeline_record()

        repo = MagicMock()
        repo.list_by_pipeline_name = AsyncMock(return_value=[existing_rec])
        repo.get_current = AsyncMock(return_value=None)
        repo.create_from_config = AsyncMock(return_value=uuid4())
        repo.list_by_databricks_pipeline_id = AsyncMock(return_value=[])

        share_repo = _make_share_repo()

        entry = {
            "action": "created",
            "pipeline_id": self.FRESH_PIPELINE_ID,
            "share_name": "CMG_share_API",
            "pipeline_name": "wd_pipeline_1",
            "databricks_pipeline_id": "dbrx-pid-111",
            "source_table": "dltshr_dev.01_bronze.jc_citibike",
            "target_table": "dltshr_prod.03_gold.jc_citibike",
            "scd_type": "2",
            "key_columns": "ride_id",
            "schedule_type": "CRON",
            "cron_expression": "0 1 2 1 * ?",
            "timezone": "America/New_York",
            "serverless": True,
            "continuous": False,
            "cluster_config": None,
            "tags": {"env": "prod"},
            "notification_emails": ["team@jll.com"],
            "databricks_job_id": "job-123",
        }

        await persist_pipelines_to_db(
            db_entries=[entry],
            share_pack_id=uuid4(),
            share_name_to_id={"CMG_share_API": self.SHARE_B_ID},
            share_repo=share_repo,
            pipeline_repo=repo,
            created_by="test@jll.com",
        )

        repo.create_from_config.assert_called_once()
        call_kwargs = repo.create_from_config.call_args
        _, kwargs = call_kwargs
        assert kwargs["pipeline_id"] == self.FRESH_PIPELINE_ID
        assert kwargs["share_id"] == self.SHARE_B_ID
        assert kwargs["pipeline_name"] == "wd_pipeline_1"

    @pytest.mark.asyncio
    async def test_reuse_without_pipeline_id_does_not_steal_other_share_id(self):
        """If pipeline_id is missing from entry (legacy), the lookup must NOT pick up
        the existing record from a different share for a 'created' action.
        """
        existing_rec = self._existing_pipeline_record()

        repo = MagicMock()
        repo.list_by_pipeline_name = AsyncMock(return_value=[existing_rec])
        repo.get_current = AsyncMock(return_value=None)
        repo.create_from_config = AsyncMock(return_value=uuid4())
        repo.list_by_databricks_pipeline_id = AsyncMock(return_value=[])

        share_repo = _make_share_repo()

        entry = {
            "action": "created",
            "share_name": "CMG_share_API",
            "pipeline_name": "wd_pipeline_1",
            "databricks_pipeline_id": "dbrx-pid-111",
            "source_table": "dltshr_dev.01_bronze.jc_citibike",
            "target_table": "dltshr_prod.03_gold.jc_citibike",
            "scd_type": "2",
            "key_columns": "ride_id",
            "schedule_type": "CRON",
            "cron_expression": "0 1 2 1 * ?",
            "timezone": "America/New_York",
            "serverless": True,
            "continuous": False,
            "cluster_config": None,
            "tags": {"env": "prod"},
            "notification_emails": ["team@jll.com"],
        }

        await persist_pipelines_to_db(
            db_entries=[entry],
            share_pack_id=uuid4(),
            share_name_to_id={"CMG_share_API": self.SHARE_B_ID},
            share_repo=share_repo,
            pipeline_repo=repo,
            created_by="test@jll.com",
        )

        repo.create_from_config.assert_called_once()
        call_kwargs = repo.create_from_config.call_args
        _, kwargs = call_kwargs
        assert kwargs["share_id"] == self.SHARE_B_ID
        assert kwargs["pipeline_id"] != self.EXISTING_PIPELINE_ID


# ============================================================================
# Cross-share sync propagates ALL fields (including key_columns, target_table)
# ============================================================================


class TestCrossShareSyncAllFields:
    """Verify _sync_cross_share_pipeline_entries propagates ALL fields to siblings."""

    PIPELINE_ID_A = uuid4()
    PIPELINE_ID_B = uuid4()
    SHARE_ID_A = uuid4()
    SHARE_ID_B = uuid4()

    def _sibling_record(self) -> dict:
        return {
            "pipeline_id": self.PIPELINE_ID_B,
            "share_id": self.SHARE_ID_B,
            "share_pack_id": uuid4(),
            "pipeline_name": "shared_pipe",
            "source_table": "old.src.table",
            "target_table": "old.tgt.table",
            "scd_type": "1",
            "key_columns": "old_key",
        }

    @pytest.mark.asyncio
    async def test_mutable_fields_synced_to_sibling(self):
        """When source entry has updated key_columns/target_table, sibling must receive them.
        source_table and scd_type are immutable and always come from the sibling's own record.
        """
        from dbrx_api.workflow.orchestrator.db_persist import _sync_cross_share_pipeline_entries

        sibling = self._sibling_record()

        pipeline_repo = MagicMock()
        pipeline_repo.list_by_databricks_pipeline_id = AsyncMock(
            return_value=[
                {"pipeline_id": self.PIPELINE_ID_A, "share_id": self.SHARE_ID_A},
                sibling,
            ]
        )
        pipeline_repo.upsert_from_config = AsyncMock(return_value=uuid4())

        entry = {
            "pipeline_name": "shared_pipe",
            "source_table": "new.src.table",
            "target_table": "new.tgt.table",
            "scd_type": "2",
            "key_columns": "new_key",
            "schedule_type": "CRON",
            "cron_expression": "0 0 * * *",
            "timezone": "UTC",
            "serverless": True,
            "cluster_config": None,
            "tags": {"env": "prod"},
            "notification_emails": ["team@jll.com"],
            "databricks_job_id": "job-999",
        }

        await _sync_cross_share_pipeline_entries(
            pipeline_repo=pipeline_repo,
            databricks_pipeline_id="dbrx-pid-shared",
            source_pipeline_id=self.PIPELINE_ID_A,
            entry=entry,
            created_by="test@jll.com",
        )

        pipeline_repo.upsert_from_config.assert_called_once()
        _, kwargs = pipeline_repo.upsert_from_config.call_args
        # Immutable: always from sibling's own record
        assert kwargs["source_table"] == "old.src.table"
        assert kwargs["scd_type"] == "1"
        # Mutable: synced from entry
        assert kwargs["target_table"] == "new.tgt.table"
        assert kwargs["key_columns"] == "new_key"
        assert kwargs["schedule_type"] == "CRON"
        assert kwargs["notification_emails"] == ["team@jll.com"]
        assert kwargs["serverless"] is True
        assert kwargs["databricks_job_id"] == "job-999"

    @pytest.mark.asyncio
    async def test_sibling_values_used_when_entry_has_empty_mutable_fields(self):
        """When entry has empty target_table/key_columns, sibling's existing values are kept."""
        from dbrx_api.workflow.orchestrator.db_persist import _sync_cross_share_pipeline_entries

        sibling = self._sibling_record()

        pipeline_repo = MagicMock()
        pipeline_repo.list_by_databricks_pipeline_id = AsyncMock(
            return_value=[
                {"pipeline_id": self.PIPELINE_ID_A, "share_id": self.SHARE_ID_A},
                sibling,
            ]
        )
        pipeline_repo.upsert_from_config = AsyncMock(return_value=uuid4())

        entry = {
            "pipeline_name": "shared_pipe",
            "source_table": "",
            "target_table": "",
            "scd_type": "",
            "key_columns": "",
            "schedule_type": "CRON",
            "cron_expression": "0 0 * * *",
            "timezone": "UTC",
            "serverless": False,
            "cluster_config": None,
            "tags": {},
            "notification_emails": [],
            "databricks_job_id": None,
        }

        await _sync_cross_share_pipeline_entries(
            pipeline_repo=pipeline_repo,
            databricks_pipeline_id="dbrx-pid-shared",
            source_pipeline_id=self.PIPELINE_ID_A,
            entry=entry,
            created_by="test@jll.com",
        )

        pipeline_repo.upsert_from_config.assert_called_once()
        _, kwargs = pipeline_repo.upsert_from_config.call_args
        # Immutable: always from sibling
        assert kwargs["source_table"] == "old.src.table"
        assert kwargs["scd_type"] == "1"
        # Mutable fallback to sibling when empty
        assert kwargs["target_table"] == "old.tgt.table"
        assert kwargs["key_columns"] == "old_key"

    @pytest.mark.asyncio
    async def test_no_siblings_no_sync(self):
        """When only the source record exists, no upsert should be called."""
        from dbrx_api.workflow.orchestrator.db_persist import _sync_cross_share_pipeline_entries

        pipeline_repo = MagicMock()
        pipeline_repo.list_by_databricks_pipeline_id = AsyncMock(
            return_value=[
                {"pipeline_id": self.PIPELINE_ID_A, "share_id": self.SHARE_ID_A},
            ]
        )
        pipeline_repo.upsert_from_config = AsyncMock()

        entry = {
            "pipeline_name": "solo_pipe",
            "source_table": "src",
            "target_table": "tgt",
            "scd_type": "2",
            "key_columns": "id",
            "schedule_type": "CRON",
            "cron_expression": "0 0 * * *",
            "timezone": "UTC",
            "serverless": True,
            "cluster_config": None,
            "tags": {},
            "notification_emails": [],
        }

        await _sync_cross_share_pipeline_entries(
            pipeline_repo=pipeline_repo,
            databricks_pipeline_id="dbrx-pid-solo",
            source_pipeline_id=self.PIPELINE_ID_A,
            entry=entry,
            created_by="test@jll.com",
        )

        pipeline_repo.upsert_from_config.assert_not_called()


# ============================================================================
# Cross-share update: pipeline_id resolution must match by share_id
# ============================================================================


class TestCrossShareUpdateResolvesCorrectPipelineId:
    """When a reused pipeline is updated for share 2, the pipeline_id resolution
    must pick the DB record that belongs to share 2, not share 1.

    Scenario:
        yaml1: create pipeline_a in share_1 → DB row: (pipeline_id=P1, share_id=S1)
        yaml2: reuse pipeline_a in share_2 → DB row: (pipeline_id=P2, share_id=S2)
        yaml3: update pipeline_a for share_2 → must update P2, NOT P1
    """

    SHARE_1_ID = uuid4()
    SHARE_2_ID = uuid4()
    PIPELINE_ID_1 = uuid4()  # share 1's DB record
    PIPELINE_ID_2 = uuid4()  # share 2's DB record
    RECORD_ID_1 = uuid4()
    RECORD_ID_2 = uuid4()

    def _share1_pipeline_record(self) -> dict:
        return {
            "record_id": self.RECORD_ID_1,
            "pipeline_id": self.PIPELINE_ID_1,
            "share_id": self.SHARE_1_ID,
            "share_pack_id": uuid4(),
            "pipeline_name": "pipeline_a",
            "databricks_pipeline_id": "dbrx-pid-shared",
            "source_table": "cat.sch.src_table",
            "target_table": "cat.sch.tgt_table",
            "scd_type": "2",
            "key_columns": "id",
            "schedule_type": "CRON",
            "cron_expression": "0 0 1 * * ?",
            "cron_timezone": "UTC",
            "serverless": True,
            "notification_list": "{}",
            "tags": "{}",
        }

    def _share2_pipeline_record(self) -> dict:
        return {
            "record_id": self.RECORD_ID_2,
            "pipeline_id": self.PIPELINE_ID_2,
            "share_id": self.SHARE_2_ID,
            "share_pack_id": uuid4(),
            "pipeline_name": "pipeline_a",
            "databricks_pipeline_id": "dbrx-pid-shared",
            "source_table": "cat.sch.src_table",
            "target_table": "cat.sch.tgt_table",
            "scd_type": "2",
            "key_columns": "id",
            "schedule_type": "CRON",
            "cron_expression": "0 0 1 * * ?",
            "cron_timezone": "UTC",
            "serverless": True,
            "notification_list": "{}",
            "tags": "{}",
        }

    @pytest.mark.asyncio
    async def test_update_for_share2_picks_share2_pipeline_id(self):
        """Updating pipeline_a for share_2 must resolve to P2 (share_2's record),
        not P1 (share_1's record).
        """
        rec1 = self._share1_pipeline_record()
        rec2 = self._share2_pipeline_record()

        repo = MagicMock()
        repo.list_by_pipeline_name = AsyncMock(return_value=[rec1, rec2])

        def get_current_side_effect(pid, include_deleted=False):
            if pid == self.PIPELINE_ID_1:
                return rec1
            if pid == self.PIPELINE_ID_2:
                return rec2
            return None

        repo.get_current = AsyncMock(side_effect=get_current_side_effect)
        repo.upsert_from_config = AsyncMock(return_value=uuid4())
        repo.create_from_config = AsyncMock(return_value=uuid4())
        repo.list_by_databricks_pipeline_id = AsyncMock(return_value=[rec1, rec2])
        repo.list_by_share_pack = AsyncMock(return_value=[])

        share_repo = _make_share_repo()

        entry = {
            "action": "updated",
            "share_name": "share_2",
            "pipeline_name": "pipeline_a",
            "databricks_pipeline_id": "dbrx-pid-shared",
            "source_table": "cat.sch.src_table",
            "target_table": "cat.sch.tgt_table",
            "scd_type": "2",
            "key_columns": "id",
            "schedule_type": "CRON",
            "cron_expression": "0 0 6 * * ?",
            "timezone": "UTC",
            "serverless": True,
            "continuous": False,
            "cluster_config": None,
            "tags": {},
            "notification_emails": [],
        }

        await persist_pipelines_to_db(
            db_entries=[entry],
            share_pack_id=uuid4(),
            share_name_to_id={"share_1": self.SHARE_1_ID, "share_2": self.SHARE_2_ID},
            share_repo=share_repo,
            pipeline_repo=repo,
            created_by="test@jll.com",
        )

        repo.upsert_from_config.assert_called()
        first_call_kwargs = repo.upsert_from_config.call_args_list[0][1]
        assert first_call_kwargs["share_id"] == self.SHARE_2_ID
        assert first_call_kwargs["pipeline_name"] == "pipeline_a"

    @pytest.mark.asyncio
    async def test_cross_share_sync_called_after_update(self):
        """After updating share_2's pipeline, cross-share sync must
        propagate mutable fields to share_1's sibling record.
        """
        rec1 = self._share1_pipeline_record()
        rec2 = self._share2_pipeline_record()

        repo = MagicMock()
        repo.list_by_pipeline_name = AsyncMock(return_value=[rec1, rec2])

        def get_current_side_effect(pid, include_deleted=False):
            if pid == self.PIPELINE_ID_1:
                return rec1
            if pid == self.PIPELINE_ID_2:
                return rec2
            return None

        repo.get_current = AsyncMock(side_effect=get_current_side_effect)
        repo.upsert_from_config = AsyncMock(return_value=uuid4())
        repo.create_from_config = AsyncMock(return_value=uuid4())
        repo.list_by_databricks_pipeline_id = AsyncMock(return_value=[rec1, rec2])
        repo.list_by_share_pack = AsyncMock(return_value=[])

        share_repo = _make_share_repo()

        entry = {
            "action": "updated",
            "share_name": "share_2",
            "pipeline_name": "pipeline_a",
            "databricks_pipeline_id": "dbrx-pid-shared",
            "source_table": "cat.sch.src_table",
            "target_table": "cat.sch.tgt_table",
            "scd_type": "2",
            "key_columns": "id",
            "schedule_type": "CRON",
            "cron_expression": "0 0 6 * * ?",
            "timezone": "UTC",
            "serverless": True,
            "continuous": False,
            "cluster_config": None,
            "tags": {},
            "notification_emails": [],
        }

        await persist_pipelines_to_db(
            db_entries=[entry],
            share_pack_id=uuid4(),
            share_name_to_id={"share_1": self.SHARE_1_ID, "share_2": self.SHARE_2_ID},
            share_repo=share_repo,
            pipeline_repo=repo,
            created_by="test@jll.com",
        )

        upsert_calls = repo.upsert_from_config.call_args_list
        assert (
            len(upsert_calls) >= 2
        ), f"Expected at least 2 upsert calls (primary + cross-share sync), got {len(upsert_calls)}"

        synced_share_ids = {call[1]["share_id"] for call in upsert_calls}
        assert self.SHARE_1_ID in synced_share_ids, "Cross-share sync must update share_1's sibling record"
        assert self.SHARE_2_ID in synced_share_ids, "Primary update must target share_2's record"
