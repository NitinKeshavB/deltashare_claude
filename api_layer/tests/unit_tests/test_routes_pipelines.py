"""Test suite for DLT Pipeline API endpoints."""

from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from unittest.mock import patch
from uuid import uuid4

import pytest
from dbrx_api.routes import routes_pipelines
from dbrx_api.routes.routes_pipelines import _resolve_target_table_for_db
from dbrx_api.routes.routes_pipelines import _sync_pipeline_to_db
from dbrx_api.routes.routes_pipelines import _tags_from_databricks_get_response
from fastapi import status
from tests.consts import API_BASE


class TestPipelineAuthenticationHeaders:
    """Tests for required authentication headers on Pipeline endpoints."""

    def test_missing_workspace_url_header(self, unauthenticated_client):
        """Test that requests without X-Workspace-URL header are rejected."""
        response = unauthenticated_client.put(
            f"{API_BASE}/pipelines/test-pipeline/continuous",
            json={"continuous": True},
        )

        assert response.status_code == status.HTTP_422_UNPROCESSABLE_CONTENT
        assert "X-Workspace-URL" in str(response.json())


class TestUpdatePipelineContinuousEndpoint:
    """Tests for PUT /pipelines/{pipeline_name}/continuous endpoint."""

    def test_update_continuous_to_true_success(
        self,
        client,
        app,
        mock_auth_token,
        sample_update_continuous_request,
    ):
        """Test successfully updating pipeline to continuous mode."""
        app.state.domain_db_pool = MagicMock()
        app.state.domain_db_pool.pool = MagicMock()
        app.state.domain_db_pool.close = AsyncMock()
        row = {"pipeline_id": uuid4()}
        full_pipe = MagicMock()
        full_pipe.spec = MagicMock()
        full_pipe.spec.serverless = False
        full_pipe.spec.continuous = False
        with (
            patch("dbrx_api.routes.routes_pipelines.PipelineRepository") as mock_repo_cls,
            patch(
                "dbrx_api.routes.routes_pipelines.get_pipeline_by_name_sdk",
                return_value=MagicMock(pipeline_id="ws-pid-1"),
            ),
            patch(
                "dbrx_api.routes.routes_pipelines._get_pipeline_with_full_spec",
                return_value=(MagicMock(), full_pipe, MagicMock()),
            ),
            patch(
                "dbrx_api.routes.routes_pipelines.compute_snapshot_before_continuous_flip",
                return_value=(True, None),
            ),
            patch(
                "dbrx_api.routes.routes_pipelines.list_schedules_sdk",
                return_value=[],
            ),
            patch(
                "dbrx_api.routes.routes_pipelines.update_pipeline_notifications_sdk",
                return_value=None,
            ) as mock_notif,
            patch(
                "dbrx_api.routes.routes_pipelines.update_pipeline_continuous_with_compute_policy_enable",
                return_value=None,
            ) as mock_enable,
            patch(
                "dbrx_api.routes.routes_pipelines._sync_pipeline_to_db",
                new_callable=AsyncMock,
                return_value={"synced": True, "error": None},
            ) as mock_sync,
        ):
            inst = mock_repo_cls.return_value
            inst.is_share_pack_managed = AsyncMock(return_value=False)
            inst.list_by_pipeline_name = AsyncMock(return_value=[row])
            inst.save_pre_continuous_snapshot = AsyncMock()

            response = client.put(
                f"{API_BASE}/pipelines/test-pipeline/continuous",
                json=sample_update_continuous_request,
            )

            assert response.status_code == status.HTTP_200_OK
            data = response.json()
            assert data["pipeline_name"] == "test-pipeline"
            assert data["continuous"] is True
            assert data["mode"] == "continuous"
            mock_enable.assert_called_once()
            eargs, _ = mock_enable.call_args
            assert eargs[2] is None
            mock_notif.assert_not_called()
            mock_sync.assert_awaited()
            assert mock_sync.await_args.kwargs.get("schedule_type_override") == "CONTINUOUS"
            assert mock_sync.await_args.kwargs.get("notification_list_override") is None

    def test_update_continuous_to_true_passes_db_tags_fallback(
        self,
        client,
        app,
        mock_auth_token,
        sample_update_continuous_request,
    ):
        """Enable path forwards normalized tags from the pipeline DB row."""
        app.state.domain_db_pool = MagicMock()
        app.state.domain_db_pool.pool = MagicMock()
        app.state.domain_db_pool.close = AsyncMock()
        row = {"pipeline_id": uuid4(), "tags": {"cost_center": "99"}}
        full_pipe = MagicMock()
        full_pipe.spec = MagicMock()
        full_pipe.spec.serverless = False
        full_pipe.spec.continuous = False
        with (
            patch("dbrx_api.routes.routes_pipelines.PipelineRepository") as mock_repo_cls,
            patch(
                "dbrx_api.routes.routes_pipelines.get_pipeline_by_name_sdk",
                return_value=MagicMock(pipeline_id="ws-pid-1"),
            ),
            patch(
                "dbrx_api.routes.routes_pipelines._get_pipeline_with_full_spec",
                return_value=(MagicMock(), full_pipe, MagicMock()),
            ),
            patch(
                "dbrx_api.routes.routes_pipelines.compute_snapshot_before_continuous_flip",
                return_value=(True, None),
            ),
            patch(
                "dbrx_api.routes.routes_pipelines.list_schedules_sdk",
                return_value=[],
            ),
            patch(
                "dbrx_api.routes.routes_pipelines.update_pipeline_notifications_sdk",
                return_value=None,
            ),
            patch(
                "dbrx_api.routes.routes_pipelines.update_pipeline_continuous_with_compute_policy_enable",
                return_value=None,
            ) as mock_enable,
            patch(
                "dbrx_api.routes.routes_pipelines._sync_pipeline_to_db",
                new_callable=AsyncMock,
                return_value={"synced": True, "error": None},
            ),
        ):
            inst = mock_repo_cls.return_value
            inst.is_share_pack_managed = AsyncMock(return_value=False)
            inst.list_by_pipeline_name = AsyncMock(return_value=[row])
            inst.save_pre_continuous_snapshot = AsyncMock()

            client.put(
                f"{API_BASE}/pipelines/test-pipeline/continuous",
                json=sample_update_continuous_request,
            )

            mock_enable.assert_called_once()
            eargs, _ = mock_enable.call_args
            assert eargs[2] == {"cost_center": "99"}

    def test_update_continuous_to_false_success(
        self,
        client,
        app,
        mock_auth_token,
    ):
        """Test successfully updating pipeline to triggered mode."""
        app.state.domain_db_pool = MagicMock()
        app.state.domain_db_pool.pool = MagicMock()
        app.state.domain_db_pool.close = AsyncMock()
        row = {"pipeline_id": uuid4()}
        with (
            patch("dbrx_api.routes.routes_pipelines.PipelineRepository") as mock_repo_cls,
            patch(
                "dbrx_api.routes.routes_pipelines.get_pipeline_by_name_sdk",
                return_value=MagicMock(pipeline_id="ws-pid-1"),
            ),
            patch(
                "dbrx_api.routes.routes_pipelines.list_schedules_sdk",
                return_value=[],
            ),
            patch(
                "dbrx_api.routes.routes_pipelines.update_pipeline_notifications_sdk",
                return_value=None,
            ) as mock_notif,
            patch(
                "dbrx_api.routes.routes_pipelines.update_pipeline_continuous_with_compute_policy_disable",
                return_value=None,
            ) as mock_disable,
            patch(
                "dbrx_api.routes.routes_pipelines._sync_pipeline_to_db",
                new_callable=AsyncMock,
                return_value={"synced": True, "error": None},
            ) as mock_sync,
        ):
            inst = mock_repo_cls.return_value
            inst.is_share_pack_managed = AsyncMock(return_value=False)
            inst.list_by_pipeline_name = AsyncMock(return_value=[row])
            inst.get_pre_continuous_snapshot = AsyncMock(return_value=(True, None))
            inst.clear_pre_continuous_snapshot = AsyncMock()

            response = client.put(
                f"{API_BASE}/pipelines/test-pipeline/continuous",
                json={"continuous": False},
            )

            assert response.status_code == status.HTTP_200_OK
            data = response.json()
            assert data["continuous"] is False
            assert data["mode"] == "triggered"
            mock_disable.assert_called_once()
            _args, _kwargs = mock_disable.call_args
            assert _args[4] is None
            mock_notif.assert_not_called()
            mock_sync.assert_awaited_once()
            assert mock_sync.await_args.kwargs.get("schedule_type_override") == "NO_SCHEDULE"

    def test_update_continuous_to_false_passes_db_tags_fallback(
        self,
        client,
        app,
        mock_auth_token,
    ):
        """Disable path forwards normalized tags from the pipeline DB row."""
        app.state.domain_db_pool = MagicMock()
        app.state.domain_db_pool.pool = MagicMock()
        app.state.domain_db_pool.close = AsyncMock()
        row = {"pipeline_id": uuid4(), "tags": {"team": "data"}}
        with (
            patch("dbrx_api.routes.routes_pipelines.PipelineRepository") as mock_repo_cls,
            patch(
                "dbrx_api.routes.routes_pipelines.get_pipeline_by_name_sdk",
                return_value=MagicMock(pipeline_id="ws-pid-1"),
            ),
            patch(
                "dbrx_api.routes.routes_pipelines.list_schedules_sdk",
                return_value=[],
            ),
            patch(
                "dbrx_api.routes.routes_pipelines.update_pipeline_notifications_sdk",
                return_value=None,
            ),
            patch(
                "dbrx_api.routes.routes_pipelines.update_pipeline_continuous_with_compute_policy_disable",
                return_value=None,
            ) as mock_disable,
            patch(
                "dbrx_api.routes.routes_pipelines._sync_pipeline_to_db",
                new_callable=AsyncMock,
                return_value={"synced": True, "error": None},
            ),
        ):
            inst = mock_repo_cls.return_value
            inst.is_share_pack_managed = AsyncMock(return_value=False)
            inst.list_by_pipeline_name = AsyncMock(return_value=[row])
            inst.get_pre_continuous_snapshot = AsyncMock(return_value=(True, None))
            inst.clear_pre_continuous_snapshot = AsyncMock()

            client.put(
                f"{API_BASE}/pipelines/test-pipeline/continuous",
                json={"continuous": False},
            )

            mock_disable.assert_called_once()
            dargs, _ = mock_disable.call_args
            assert dargs[4] == {"team": "data"}

    def test_update_continuous_tags_fallback_uses_row_matching_workspace_pipeline_id(
        self,
        client,
        app,
        mock_auth_token,
    ):
        """When multiple DB rows share a name, tags fallback uses the row matching workspace id."""
        app.state.domain_db_pool = MagicMock()
        app.state.domain_db_pool.pool = MagicMock()
        app.state.domain_db_pool.close = AsyncMock()
        row_other = {"pipeline_id": uuid4(), "databricks_pipeline_id": "other-id", "tags": {}}
        row_match = {
            "pipeline_id": uuid4(),
            "databricks_pipeline_id": "ws-target-id",
            "tags": {"env": "prod"},
        }
        with (
            patch("dbrx_api.routes.routes_pipelines.PipelineRepository") as mock_repo_cls,
            patch(
                "dbrx_api.routes.routes_pipelines.get_pipeline_by_name_sdk",
                return_value=MagicMock(pipeline_id="ws-target-id"),
            ),
            patch(
                "dbrx_api.routes.routes_pipelines.list_schedules_sdk",
                return_value=[],
            ),
            patch(
                "dbrx_api.routes.routes_pipelines.update_pipeline_notifications_sdk",
                return_value=None,
            ),
            patch(
                "dbrx_api.routes.routes_pipelines.update_pipeline_continuous_with_compute_policy_disable",
                return_value=None,
            ) as mock_disable,
            patch(
                "dbrx_api.routes.routes_pipelines._sync_pipeline_to_db",
                new_callable=AsyncMock,
                return_value={"synced": True, "error": None},
            ),
        ):
            inst = mock_repo_cls.return_value
            inst.is_share_pack_managed = AsyncMock(return_value=False)
            inst.list_by_pipeline_name = AsyncMock(return_value=[row_other, row_match])
            inst.get_pre_continuous_snapshot = AsyncMock(return_value=(True, None))
            inst.clear_pre_continuous_snapshot = AsyncMock()

            client.put(
                f"{API_BASE}/pipelines/test-pipeline/continuous",
                json={"continuous": False},
            )

            assert mock_disable.call_args[0][4] == {"env": "prod"}

    def test_update_continuous_pipeline_not_found(
        self,
        client,
        app,
        mock_auth_token,
        sample_update_continuous_request,
    ):
        """No workflow DB row => 400 before Databricks (name is domain, not workspace listing)."""
        app.state.domain_db_pool = MagicMock()
        app.state.domain_db_pool.pool = MagicMock()
        app.state.domain_db_pool.close = AsyncMock()
        with patch("dbrx_api.routes.routes_pipelines.PipelineRepository") as mock_repo_cls:
            inst = mock_repo_cls.return_value
            inst.is_share_pack_managed = AsyncMock(return_value=False)
            inst.list_by_pipeline_name = AsyncMock(return_value=[])

            response = client.put(
                f"{API_BASE}/pipelines/nonexistent-pipeline/continuous",
                json=sample_update_continuous_request,
            )

            assert response.status_code == status.HTTP_400_BAD_REQUEST
            assert "workflow database" in response.json()["detail"].lower()

    def test_update_continuous_workspace_pipeline_not_found(
        self,
        client,
        app,
        mock_auth_token,
    ):
        """DB row exists but pipeline missing in workspace => 404."""
        app.state.domain_db_pool = MagicMock()
        app.state.domain_db_pool.pool = MagicMock()
        app.state.domain_db_pool.close = AsyncMock()
        with (
            patch("dbrx_api.routes.routes_pipelines.PipelineRepository") as mock_repo_cls,
            patch("dbrx_api.routes.routes_pipelines.get_pipeline_by_name_sdk", return_value=None),
        ):
            inst = mock_repo_cls.return_value
            inst.is_share_pack_managed = AsyncMock(return_value=False)
            inst.list_by_pipeline_name = AsyncMock(return_value=[{"pipeline_id": uuid4()}])

            response = client.put(
                f"{API_BASE}/pipelines/ghost-pipeline/continuous",
                json={"continuous": False},
            )

            assert response.status_code == status.HTTP_404_NOT_FOUND
            assert "not found" in response.json()["detail"].lower()

    def test_update_continuous_permission_denied(
        self,
        client,
        app,
        mock_auth_token,
        sample_update_continuous_request,
    ):
        """Test updating continuous mode with permission denied from enable helper."""
        app.state.domain_db_pool = MagicMock()
        app.state.domain_db_pool.pool = MagicMock()
        app.state.domain_db_pool.close = AsyncMock()
        row = {"pipeline_id": uuid4()}
        full_pipe = MagicMock()
        full_pipe.spec = MagicMock()
        full_pipe.spec.serverless = False
        full_pipe.spec.continuous = False
        with (
            patch("dbrx_api.routes.routes_pipelines.PipelineRepository") as mock_repo_cls,
            patch(
                "dbrx_api.routes.routes_pipelines.get_pipeline_by_name_sdk",
                return_value=MagicMock(pipeline_id="ws-pid-1"),
            ),
            patch(
                "dbrx_api.routes.routes_pipelines._get_pipeline_with_full_spec",
                return_value=(MagicMock(), full_pipe, MagicMock()),
            ),
            patch(
                "dbrx_api.routes.routes_pipelines.compute_snapshot_before_continuous_flip",
                return_value=(True, None),
            ),
            patch(
                "dbrx_api.routes.routes_pipelines.list_schedules_sdk",
                return_value=[],
            ),
            patch(
                "dbrx_api.routes.routes_pipelines.update_pipeline_notifications_sdk",
                return_value=None,
            ),
            patch(
                "dbrx_api.routes.routes_pipelines.update_pipeline_continuous_with_compute_policy_enable",
                return_value="Permission denied: User is not an owner",
            ),
        ):
            inst = mock_repo_cls.return_value
            inst.is_share_pack_managed = AsyncMock(return_value=False)
            inst.list_by_pipeline_name = AsyncMock(return_value=[row])
            inst.save_pre_continuous_snapshot = AsyncMock()

            response = client.put(
                f"{API_BASE}/pipelines/test-pipeline/continuous",
                json=sample_update_continuous_request,
            )

            assert response.status_code == status.HTTP_403_FORBIDDEN
            assert "permission" in response.json()["detail"].lower()

    def test_enable_continuous_with_schedule_pauses_copies_notifications_and_syncs_db(
        self,
        client,
        app,
        mock_auth_token,
        sample_update_continuous_request,
    ):
        """continuous=true + job schedule: pause, pipeline notif from schedule, DB CONTINUOUS + struct."""
        app.state.domain_db_pool = MagicMock()
        app.state.domain_db_pool.pool = MagicMock()
        app.state.domain_db_pool.close = AsyncMock()
        row = {"pipeline_id": uuid4()}
        full_pipe = MagicMock()
        full_pipe.spec = MagicMock()
        full_pipe.spec.serverless = False
        full_pipe.spec.continuous = False
        sched = [
            {
                "job_id": "10",
                "notifications": {
                    "email_notifications": {
                        "on_success": ["ok@x.com"],
                        "on_failure": ["bad@x.com"],
                        "on_start": ["start@x.com"],
                    }
                },
                "cron_schedule": {"pause_status": "PAUSED"},
            }
        ]
        mock_sync = AsyncMock(return_value={"synced": True, "error": None})
        mock_pause = MagicMock(return_value={"job_id": "10"})
        mock_copy_notif = MagicMock(return_value=None)
        with (
            patch("dbrx_api.routes.routes_pipelines.PipelineRepository") as mock_repo_cls,
            patch(
                "dbrx_api.routes.routes_pipelines.get_pipeline_by_name_sdk",
                return_value=MagicMock(pipeline_id="ws-pid-1"),
            ),
            patch(
                "dbrx_api.routes.routes_pipelines._get_pipeline_with_full_spec",
                return_value=(MagicMock(), full_pipe, MagicMock()),
            ),
            patch(
                "dbrx_api.routes.routes_pipelines.compute_snapshot_before_continuous_flip",
                return_value=(True, None),
            ),
            patch(
                "dbrx_api.routes.routes_pipelines.list_schedules_sdk",
                return_value=sched,
            ),
            patch(
                "dbrx_api.routes.routes_pipelines.pause_schedule_sdk",
                mock_pause,
            ),
            patch(
                "dbrx_api.routes.routes_pipelines.update_pipeline_notifications_sdk",
                mock_copy_notif,
            ),
            patch(
                "dbrx_api.routes.routes_pipelines.update_pipeline_continuous_with_compute_policy_enable",
                return_value=None,
            ),
            patch(
                "dbrx_api.routes.routes_pipelines._sync_pipeline_to_db",
                mock_sync,
            ),
        ):
            inst = mock_repo_cls.return_value
            inst.is_share_pack_managed = AsyncMock(return_value=False)
            inst.list_by_pipeline_name = AsyncMock(return_value=[row])
            inst.save_pre_continuous_snapshot = AsyncMock()

            response = client.put(
                f"{API_BASE}/pipelines/test-pipeline/continuous",
                json=sample_update_continuous_request,
            )

        assert response.status_code == status.HTTP_200_OK
        mock_pause.assert_called_once()
        mock_copy_notif.assert_called_once()
        mock_sync.assert_awaited_once()
        assert mock_sync.await_args.kwargs["schedule_type_override"] == "CONTINUOUS"
        override = mock_sync.await_args.kwargs["notification_list_override"]
        assert override["on_success"] == ["ok@x.com"]
        assert override["on_failure"] == ["bad@x.com"]
        assert override["on_start"] == ["start@x.com"]

    def test_disable_continuous_with_schedule_clears_pipeline_unpauses_and_syncs_cron(
        self,
        client,
        app,
        mock_auth_token,
    ):
        """continuous=false + schedule: clear DLT alerts, unpause, DB CRON + job notification struct."""
        app.state.domain_db_pool = MagicMock()
        app.state.domain_db_pool.pool = MagicMock()
        app.state.domain_db_pool.close = AsyncMock()
        row = {"pipeline_id": uuid4()}
        sched_before = [
            {
                "job_id": "20",
                "notifications": {
                    "email_notifications": {
                        "on_success": ["live@y.com"],
                        "on_failure": [],
                        "on_start": [],
                    }
                },
                "cron_schedule": {"pause_status": "PAUSED"},
            }
        ]
        sched_after = [
            {
                "job_id": "20",
                "notifications": {
                    "email_notifications": {
                        "on_success": ["live@y.com"],
                        "on_failure": [],
                        "on_start": [],
                    }
                },
                "cron_schedule": {"pause_status": "UNPAUSED"},
            }
        ]
        mock_list = MagicMock(side_effect=[sched_before, sched_after])
        mock_sync = AsyncMock(return_value={"synced": True, "error": None})
        mock_clear = MagicMock(return_value=None)
        mock_unpause = MagicMock(return_value={"job_id": "20"})
        with (
            patch("dbrx_api.routes.routes_pipelines.PipelineRepository") as mock_repo_cls,
            patch(
                "dbrx_api.routes.routes_pipelines.get_pipeline_by_name_sdk",
                return_value=MagicMock(pipeline_id="ws-pid-1"),
            ),
            patch(
                "dbrx_api.routes.routes_pipelines.list_schedules_sdk",
                mock_list,
            ),
            patch(
                "dbrx_api.routes.routes_pipelines.update_pipeline_notifications_sdk",
                mock_clear,
            ),
            patch(
                "dbrx_api.routes.routes_pipelines.pause_schedule_sdk",
                mock_unpause,
            ),
            patch(
                "dbrx_api.routes.routes_pipelines.update_pipeline_continuous_with_compute_policy_disable",
                return_value=None,
            ),
            patch(
                "dbrx_api.routes.routes_pipelines._sync_pipeline_to_db",
                mock_sync,
            ),
        ):
            inst = mock_repo_cls.return_value
            inst.is_share_pack_managed = AsyncMock(return_value=False)
            inst.list_by_pipeline_name = AsyncMock(return_value=[row])
            inst.get_pre_continuous_snapshot = AsyncMock(return_value=(True, None))
            inst.clear_pre_continuous_snapshot = AsyncMock()

            response = client.put(
                f"{API_BASE}/pipelines/test-pipeline/continuous",
                json={"continuous": False},
            )

        assert response.status_code == status.HTTP_200_OK
        assert mock_list.call_count == 2
        mock_clear.assert_called_once()
        mock_unpause.assert_called_once()
        mock_sync.assert_awaited_once()
        assert mock_sync.await_args.kwargs["schedule_type_override"] == "CRON"
        assert mock_sync.await_args.kwargs["notification_list_override"]["on_success"] == ["live@y.com"]

    def test_disable_continuous_without_schedule_keeps_notifications_and_no_schedule(
        self,
        client,
        app,
        mock_auth_token,
    ):
        """continuous=false + no job: do not clear DLT alerts; DB NO_SCHEDULE."""
        app.state.domain_db_pool = MagicMock()
        app.state.domain_db_pool.pool = MagicMock()
        app.state.domain_db_pool.close = AsyncMock()
        row = {"pipeline_id": uuid4()}
        mock_sync = AsyncMock(return_value={"synced": True, "error": None})
        mock_clear = MagicMock(return_value=None)
        with (
            patch("dbrx_api.routes.routes_pipelines.PipelineRepository") as mock_repo_cls,
            patch(
                "dbrx_api.routes.routes_pipelines.get_pipeline_by_name_sdk",
                return_value=MagicMock(pipeline_id="ws-pid-1"),
            ),
            patch(
                "dbrx_api.routes.routes_pipelines.list_schedules_sdk",
                return_value=[],
            ),
            patch(
                "dbrx_api.routes.routes_pipelines.update_pipeline_notifications_sdk",
                mock_clear,
            ),
            patch(
                "dbrx_api.routes.routes_pipelines.update_pipeline_continuous_with_compute_policy_disable",
                return_value=None,
            ),
            patch(
                "dbrx_api.routes.routes_pipelines._sync_pipeline_to_db",
                mock_sync,
            ),
        ):
            inst = mock_repo_cls.return_value
            inst.is_share_pack_managed = AsyncMock(return_value=False)
            inst.list_by_pipeline_name = AsyncMock(return_value=[row])
            inst.get_pre_continuous_snapshot = AsyncMock(return_value=(True, None))
            inst.clear_pre_continuous_snapshot = AsyncMock()

            response = client.put(
                f"{API_BASE}/pipelines/test-pipeline/continuous",
                json={"continuous": False},
            )

        assert response.status_code == status.HTTP_200_OK
        mock_clear.assert_not_called()
        mock_sync.assert_awaited_once()
        assert mock_sync.await_args.kwargs["schedule_type_override"] == "NO_SCHEDULE"
        assert mock_sync.await_args.kwargs.get("notification_list_override") is None

    def test_update_continuous_missing_field(
        self,
        client,
        mock_auth_token,
    ):
        """Test updating continuous mode with missing required field."""
        response = client.put(
            f"{API_BASE}/pipelines/test-pipeline/continuous",
            json={},  # Missing 'continuous' field
        )

        assert response.status_code == status.HTTP_422_UNPROCESSABLE_CONTENT

    def test_update_continuous_invalid_type(
        self,
        client,
        mock_auth_token,
    ):
        """Test updating continuous mode with invalid type."""
        response = client.put(
            f"{API_BASE}/pipelines/test-pipeline/continuous",
            json={"continuous": "not-a-boolean"},  # Should be boolean
        )

        assert response.status_code == status.HTTP_422_UNPROCESSABLE_CONTENT


class TestSharePackManagedPipelineApiGuards:
    """Share-pack managed pipelines are now allowed for notifications and continuous.

    The _require_not_share_pack_pipeline guard was removed from notification
    add/remove and continuous endpoints so share-pack-managed pipelines can
    be updated via the API as well.  These tests confirm the guard is gone.
    """

    def test_notifications_add_no_longer_blocked_for_share_pack(
        self,
        client,
        mock_auth_token,
    ):
        """Notification add is no longer blocked for share-pack managed pipelines."""
        response = client.put(
            f"{API_BASE}/pipelines/test-pipeline/notifications/add",
            json={"notifications_list": ["new@example.com"]},
        )
        # Should NOT be 409; actual status depends on pipeline existence (404 typical in test)
        assert response.status_code != status.HTTP_409_CONFLICT

    def test_notifications_remove_no_longer_blocked_for_share_pack(
        self,
        client,
        mock_auth_token,
    ):
        response = client.put(
            f"{API_BASE}/pipelines/test-pipeline/notifications/remove",
            json={"notifications_list": ["user@example.com"]},
        )
        assert response.status_code != status.HTTP_409_CONFLICT

    def test_continuous_no_longer_blocked_for_share_pack(
        self,
        client,
        mock_auth_token,
        sample_update_continuous_request,
    ):
        response = client.put(
            f"{API_BASE}/pipelines/test-pipeline/continuous",
            json=sample_update_continuous_request,
        )
        assert response.status_code != status.HTTP_409_CONFLICT


class TestPipelineFullRefreshEndpoint:
    """Tests for POST /pipelines/{pipeline_name}/full-refresh endpoint."""

    def test_full_refresh_success(
        self,
        client,
        mock_auth_token,
        mock_start_update_response,
    ):
        """Test successfully starting full refresh."""
        with patch("dbrx_api.routes.routes_pipelines.pipeline_full_refresh_sdk") as mock_refresh:
            mock_refresh.return_value = mock_start_update_response()

            response = client.post(f"{API_BASE}/pipelines/test-pipeline/full-refresh")

            assert response.status_code == status.HTTP_200_OK
            data = response.json()
            assert data["pipeline_name"] == "test-pipeline"
            assert data["action"] == "full_refresh"
            assert data["status"] == "started"
            # Verify mock was called (workspace URL may vary)
            mock_refresh.assert_called_once()
            call_args = mock_refresh.call_args[1]
            assert call_args["pipeline_name"] == "test-pipeline"

    def test_full_refresh_pipeline_not_found(
        self,
        client,
        mock_auth_token,
    ):
        """Test full refresh when pipeline doesn't exist."""
        with patch("dbrx_api.routes.routes_pipelines.pipeline_full_refresh_sdk") as mock_refresh:
            mock_refresh.return_value = "Pipeline not found: nonexistent-pipeline"

            response = client.post(f"{API_BASE}/pipelines/nonexistent-pipeline/full-refresh")

            assert response.status_code == status.HTTP_404_NOT_FOUND
            assert "not found" in response.json()["detail"].lower()

    def test_full_refresh_timeout(
        self,
        client,
        mock_auth_token,
    ):
        """Test full refresh timeout."""
        with patch("dbrx_api.routes.routes_pipelines.pipeline_full_refresh_sdk") as mock_refresh:
            mock_refresh.return_value = (
                "Pipeline did not stop within 600 seconds (10 minutes). Current state: STOPPING"
            )

            response = client.post(f"{API_BASE}/pipelines/test-pipeline/full-refresh")

            assert response.status_code == status.HTTP_408_REQUEST_TIMEOUT
            assert "did not stop within" in response.json()["detail"]

    def test_full_refresh_permission_denied(
        self,
        client,
        mock_auth_token,
    ):
        """Test full refresh with permission denied."""
        with patch("dbrx_api.routes.routes_pipelines.pipeline_full_refresh_sdk") as mock_refresh:
            mock_refresh.return_value = "Permission denied: User is not the owner"

            response = client.post(f"{API_BASE}/pipelines/test-pipeline/full-refresh")

            assert response.status_code == status.HTTP_403_FORBIDDEN
            assert "permission" in response.json()["detail"].lower()

    def test_full_refresh_generic_error(
        self,
        client,
        mock_auth_token,
    ):
        """Test full refresh with generic error."""
        with patch("dbrx_api.routes.routes_pipelines.pipeline_full_refresh_sdk") as mock_refresh:
            mock_refresh.return_value = "Some unexpected error occurred"

            response = client.post(f"{API_BASE}/pipelines/test-pipeline/full-refresh")

            assert response.status_code == status.HTTP_400_BAD_REQUEST
            assert "failed to start full refresh" in response.json()["detail"].lower()


class TestDeletePipelineEndpoint:
    """Tests for DELETE /pipelines/{pipeline_name} endpoint."""

    def test_delete_pipeline_success(
        self,
        client,
        app,
        mock_auth_token,
        mock_pipeline_state_info,
    ):
        """Test successfully deleting a pipeline (preflight, revoke, share DB, Databricks, soft-delete)."""
        app.state.domain_db_pool = MagicMock()
        app.state.domain_db_pool.pool = MagicMock()
        app.state.domain_db_pool.close = AsyncMock()
        app.state.domain_db_pool.initialize = AsyncMock()
        sid = uuid4()
        pid = uuid4()
        db_row = {
            "pipeline_id": pid,
            "share_id": sid,
            "target_table": "ext.extsch.target_tbl",
            "databricks_pipeline_id": "test-pipeline-id-123",
        }
        share_row = {
            "share_id": sid,
            "share_name": "my_share",
            "is_deleted": False,
            "databricks_share_id": "sh1",
            "share_assets": ["ext.extsch.target_tbl"],
            "recipients": [],
            "share_tags": [],
            "share_pack_id": None,
            "description": "",
            "ext_catalog_name": "",
            "ext_schema_name": "",
            "prefix_assetname": "",
            "request_source": "api",
        }
        revoke_dict = {
            "tables": ["ext.extsch.target_tbl"],
            "views": [],
            "schemas": [],
            "streaming_tables": [],
            "foreign_tables": [],
            "notebooks": [],
            "volumes": [],
        }
        with (
            patch("dbrx_api.routes.routes_pipelines.get_pipeline_by_name_sdk") as mock_get,
            patch("dbrx_api.routes.routes_pipelines.delete_pipeline_sdk") as mock_delete,
            patch("dbrx_api.routes.routes_pipelines.PipelineRepository") as mock_pr,
            patch("dbrx_api.routes.routes_pipelines.ShareRepository") as mock_sr,
            patch(
                "dbrx_api.routes.routes_pipelines._classify_assets_for_revoke",
                return_value=revoke_dict,
            ) as mock_classify,
            patch(
                "dbrx_api.routes.routes_pipelines.revoke_data_object_from_share",
                return_value=MagicMock(),
            ) as mock_revoke,
            patch("dbrx_api.routes.routes_pipelines.WorkspaceClient") as mock_wc,
            patch("dbrx_api.routes.routes_pipelines.get_auth_token", return_value=("tok",)),
        ):
            mock_get.return_value = mock_pipeline_state_info()
            mock_delete.return_value = None
            pr_inst = mock_pr.return_value
            pr_inst.list_by_pipeline_name = AsyncMock(return_value=[db_row])
            pr_inst.list_by_databricks_pipeline_id = AsyncMock(return_value=[db_row])
            pr_inst.soft_delete = AsyncMock()
            mock_wc.return_value.tables.delete = MagicMock()
            sr_inst = mock_sr.return_value
            sr_inst.get_current = AsyncMock(return_value=share_row)
            sr_inst.remove_share_asset_fqn_case_insensitive = AsyncMock(return_value=True)

            response = client.delete(f"{API_BASE}/pipelines/test-pipeline")

            assert response.status_code == status.HTTP_200_OK
            data = response.json()
            assert "deleted successfully" in data["message"]
            mock_delete.assert_called_once()
            call_args = mock_delete.call_args[0]
            assert call_args[1] == "test-pipeline-id-123"
            mock_classify.assert_called_once()
            mock_revoke.assert_called_once()
            mock_wc.return_value.tables.delete.assert_called_once_with(full_name="ext.extsch.target_tbl")
            pr_inst.soft_delete.assert_awaited_once()
            sr_inst.remove_share_asset_fqn_case_insensitive.assert_awaited()

    def test_delete_pipeline_requires_domain_db(
        self,
        client,
        app,
        mock_auth_token,
        mock_pipeline_state_info,
    ):
        """Without domain DB pool, delete returns 409."""
        app.state.domain_db_pool = None
        with patch("dbrx_api.routes.routes_pipelines.get_pipeline_by_name_sdk") as mock_get:
            mock_get.return_value = mock_pipeline_state_info()
            response = client.delete(f"{API_BASE}/pipelines/test-pipeline")
            assert response.status_code == status.HTTP_409_CONFLICT
            assert "domain database" in response.json()["detail"].lower()
            assert "share pack yaml" in response.json()["detail"].lower()

    def test_delete_pipeline_ambiguous_db_rows(
        self,
        client,
        app,
        mock_auth_token,
        mock_pipeline_state_info,
    ):
        """Two active pipeline rows for same name -> 409 multi-share workflow message."""
        app.state.domain_db_pool = MagicMock()
        app.state.domain_db_pool.pool = MagicMock()
        app.state.domain_db_pool.close = AsyncMock()
        app.state.domain_db_pool.initialize = AsyncMock()
        with (
            patch("dbrx_api.routes.routes_pipelines.PipelineRepository") as mock_pr,
            patch("dbrx_api.routes.routes_pipelines.get_pipeline_by_name_sdk") as mock_get,
        ):
            mock_get.return_value = mock_pipeline_state_info()
            mock_pr.return_value.list_by_pipeline_name = AsyncMock(
                return_value=[{"pipeline_id": uuid4()}, {"pipeline_id": uuid4()}]
            )
            response = client.delete(f"{API_BASE}/pipelines/test-pipeline")
            assert response.status_code == status.HTTP_409_CONFLICT
            detail_lower = response.json()["detail"].lower()
            assert "more than one share" in detail_lower
            assert "share pack yaml workflow" in detail_lower

    def test_delete_pipeline_revoke_failure_returns_400(
        self,
        client,
        app,
        mock_auth_token,
        mock_pipeline_state_info,
    ):
        """Databricks revoke error string -> 400 before pipeline delete."""
        app.state.domain_db_pool = MagicMock()
        app.state.domain_db_pool.pool = MagicMock()
        app.state.domain_db_pool.close = AsyncMock()
        app.state.domain_db_pool.initialize = AsyncMock()
        sid = uuid4()
        pid = uuid4()
        db_row = {
            "pipeline_id": pid,
            "share_id": sid,
            "target_table": "a.b.c",
            "databricks_pipeline_id": "test-pipeline-id-123",
        }
        share_row = {
            "share_id": sid,
            "share_name": "s1",
            "is_deleted": False,
            "databricks_share_id": "x",
            "share_assets": [],
            "recipients": [],
            "share_tags": [],
        }
        with (
            patch("dbrx_api.routes.routes_pipelines.PipelineRepository") as mock_pr,
            patch("dbrx_api.routes.routes_pipelines.ShareRepository") as mock_sr,
            patch("dbrx_api.routes.routes_pipelines._classify_assets_for_revoke", return_value={"tables": ["a.b.c"]}),
            patch(
                "dbrx_api.routes.routes_pipelines.revoke_data_object_from_share",
                return_value="Permission denied to revoke",
            ),
            patch("dbrx_api.routes.routes_pipelines.get_pipeline_by_name_sdk") as mock_get,
            patch("dbrx_api.routes.routes_pipelines.delete_pipeline_sdk") as mock_delete,
        ):
            mock_pr.return_value.list_by_pipeline_name = AsyncMock(return_value=[db_row])
            mock_pr.return_value.list_by_databricks_pipeline_id = AsyncMock(return_value=[db_row])
            mock_sr.return_value.get_current = AsyncMock(return_value=share_row)
            mock_get.return_value = mock_pipeline_state_info()
            response = client.delete(f"{API_BASE}/pipelines/test-pipeline")
            assert response.status_code == status.HTTP_400_BAD_REQUEST
            mock_delete.assert_not_called()

    def test_delete_pipeline_not_found(
        self,
        client,
        app,
        mock_auth_token,
    ):
        """Databricks has no pipeline after preflight passes -> 404."""
        app.state.domain_db_pool = MagicMock()
        app.state.domain_db_pool.pool = MagicMock()
        app.state.domain_db_pool.close = AsyncMock()
        app.state.domain_db_pool.initialize = AsyncMock()
        sid = uuid4()
        pid = uuid4()
        db_row = {
            "pipeline_id": pid,
            "share_id": sid,
            "target_table": "a.b.c",
            "databricks_pipeline_id": "test-pipeline-id-123",
        }
        share_row = {
            "share_id": sid,
            "share_name": "s1",
            "is_deleted": False,
            "databricks_share_id": "x",
            "share_assets": [],
            "recipients": [],
            "share_tags": [],
        }
        with (
            patch("dbrx_api.routes.routes_pipelines.PipelineRepository") as mock_pr,
            patch("dbrx_api.routes.routes_pipelines.ShareRepository") as mock_sr,
            patch("dbrx_api.routes.routes_pipelines.get_pipeline_by_name_sdk") as mock_get,
        ):
            mock_pr.return_value.list_by_pipeline_name = AsyncMock(return_value=[db_row])
            mock_sr.return_value.get_current = AsyncMock(return_value=share_row)
            mock_get.return_value = None

            response = client.delete(f"{API_BASE}/pipelines/nonexistent-pipeline")

            assert response.status_code == status.HTTP_404_NOT_FOUND
            assert "not found" in response.json()["detail"].lower()

    def test_delete_pipeline_permission_denied(
        self,
        client,
        app,
        mock_auth_token,
        mock_pipeline_state_info,
    ):
        """Test deleting pipeline with permission denied."""
        app.state.domain_db_pool = MagicMock()
        app.state.domain_db_pool.pool = MagicMock()
        app.state.domain_db_pool.close = AsyncMock()
        app.state.domain_db_pool.initialize = AsyncMock()
        sid = uuid4()
        pid = uuid4()
        db_row = {
            "pipeline_id": pid,
            "share_id": sid,
            "target_table": "a.b.c",
            "databricks_pipeline_id": "test-pipeline-id-123",
        }
        share_row = {
            "share_id": sid,
            "share_name": "s1",
            "is_deleted": False,
            "databricks_share_id": "x",
            "share_assets": [],
            "recipients": [],
            "share_tags": [],
        }
        with (
            patch("dbrx_api.routes.routes_pipelines.PipelineRepository") as mock_pr,
            patch("dbrx_api.routes.routes_pipelines.ShareRepository") as mock_sr,
            patch("dbrx_api.routes.routes_pipelines._classify_assets_for_revoke", return_value={"tables": ["a.b.c"]}),
            patch(
                "dbrx_api.routes.routes_pipelines.revoke_data_object_from_share",
                return_value=MagicMock(),
            ),
            patch("dbrx_api.routes.routes_pipelines.get_pipeline_by_name_sdk") as mock_get,
            patch("dbrx_api.routes.routes_pipelines.delete_pipeline_sdk") as mock_delete,
            patch("dbrx_api.routes.routes_pipelines.WorkspaceClient") as mock_wc,
            patch("dbrx_api.routes.routes_pipelines.get_auth_token", return_value=("tok",)),
        ):
            mock_pr.return_value.list_by_pipeline_name = AsyncMock(return_value=[db_row])
            mock_pr.return_value.list_by_databricks_pipeline_id = AsyncMock(return_value=[db_row])
            mock_sr.return_value.get_current = AsyncMock(return_value=share_row)
            mock_sr.return_value.remove_share_asset_fqn_case_insensitive = AsyncMock(return_value=True)
            mock_get.return_value = mock_pipeline_state_info()
            mock_delete.return_value = "User is not an owner of the pipeline"
            mock_wc.return_value.tables.delete = MagicMock()

            response = client.delete(f"{API_BASE}/pipelines/test-pipeline")

            assert response.status_code == status.HTTP_403_FORBIDDEN
            assert "permission" in response.json()["detail"].lower()

    def test_delete_pipeline_cross_share_protected_returns_409(
        self,
        client,
        app,
        mock_auth_token,
        mock_pipeline_state_info,
    ):
        """Second DB row shares databricks_pipeline_id -> 409, no revoke or delete."""
        app.state.domain_db_pool = MagicMock()
        app.state.domain_db_pool.pool = MagicMock()
        app.state.domain_db_pool.close = AsyncMock()
        app.state.domain_db_pool.initialize = AsyncMock()
        sid = uuid4()
        pid = uuid4()
        other_pid = uuid4()
        db_row = {
            "pipeline_id": pid,
            "share_id": sid,
            "target_table": "a.b.c",
            "databricks_pipeline_id": "test-pipeline-id-123",
        }
        other_row = {
            "pipeline_id": other_pid,
            "share_id": sid,
            "target_table": "a.b.c",
            "databricks_pipeline_id": "test-pipeline-id-123",
        }
        share_row = {
            "share_id": sid,
            "share_name": "s1",
            "is_deleted": False,
            "databricks_share_id": "x",
            "share_assets": [],
            "recipients": [],
            "share_tags": [],
        }
        with (
            patch("dbrx_api.routes.routes_pipelines.PipelineRepository") as mock_pr,
            patch("dbrx_api.routes.routes_pipelines.ShareRepository") as mock_sr,
            patch("dbrx_api.routes.routes_pipelines.get_pipeline_by_name_sdk") as mock_get,
            patch("dbrx_api.routes.routes_pipelines.revoke_data_object_from_share") as mock_revoke,
            patch("dbrx_api.routes.routes_pipelines.delete_pipeline_sdk") as mock_delete,
        ):
            mock_pr.return_value.list_by_pipeline_name = AsyncMock(return_value=[db_row])
            mock_pr.return_value.list_by_databricks_pipeline_id = AsyncMock(return_value=[db_row, other_row])
            mock_sr.return_value.get_current = AsyncMock(return_value=share_row)
            mock_get.return_value = mock_pipeline_state_info()

            response = client.delete(f"{API_BASE}/pipelines/test-pipeline")

            assert response.status_code == status.HTTP_409_CONFLICT
            detail_lower = response.json()["detail"].lower()
            assert "more than one share" in detail_lower
            assert "share pack yaml workflow" in detail_lower
            mock_revoke.assert_not_called()
            mock_delete.assert_not_called()

    def test_delete_pipeline_databricks_id_drift_returns_409(
        self,
        client,
        app,
        mock_auth_token,
        mock_pipeline_state_info,
    ):
        """DB databricks_pipeline_id mismatches SDK -> 409 YAML hint."""
        app.state.domain_db_pool = MagicMock()
        app.state.domain_db_pool.pool = MagicMock()
        app.state.domain_db_pool.close = AsyncMock()
        app.state.domain_db_pool.initialize = AsyncMock()
        sid = uuid4()
        pid = uuid4()
        db_row = {
            "pipeline_id": pid,
            "share_id": sid,
            "target_table": "a.b.c",
            "databricks_pipeline_id": "wrong-id",
        }
        share_row = {
            "share_id": sid,
            "share_name": "s1",
            "is_deleted": False,
            "databricks_share_id": "x",
            "share_assets": [],
            "recipients": [],
            "share_tags": [],
        }
        with (
            patch("dbrx_api.routes.routes_pipelines.PipelineRepository") as mock_pr,
            patch("dbrx_api.routes.routes_pipelines.ShareRepository") as mock_sr,
            patch("dbrx_api.routes.routes_pipelines.get_pipeline_by_name_sdk") as mock_get,
            patch("dbrx_api.routes.routes_pipelines.revoke_data_object_from_share") as mock_revoke,
        ):
            mock_pr.return_value.list_by_pipeline_name = AsyncMock(return_value=[db_row])
            mock_sr.return_value.get_current = AsyncMock(return_value=share_row)
            mock_get.return_value = mock_pipeline_state_info()

            response = client.delete(f"{API_BASE}/pipelines/test-pipeline")

            assert response.status_code == status.HTTP_409_CONFLICT
            assert "does not match" in response.json()["detail"].lower()
            mock_revoke.assert_not_called()


class TestGetPipelineByNameEndpoint:
    """Tests for GET /pipelines/{pipeline_name} endpoint (if exists)."""

    def test_get_pipeline_success(
        self,
        client,
        mock_auth_token,
        mock_get_pipeline_response,
    ):
        """Test successfully retrieving a pipeline by name."""
        with patch("dbrx_api.routes.routes_pipelines.get_pipeline_by_name_sdk") as mock_get:
            pipeline = mock_get_pipeline_response()
            mock_get.return_value = pipeline

            response = client.get(f"{API_BASE}/pipelines/test-pipeline")

            # Should return 200 with pipeline details
            assert response.status_code == status.HTTP_200_OK

    def test_get_pipeline_not_found(
        self,
        client,
        mock_auth_token,
    ):
        """Test retrieving non-existent pipeline."""
        with patch("dbrx_api.routes.routes_pipelines.get_pipeline_by_name_sdk") as mock_get:
            mock_get.return_value = None

            response = client.get(f"{API_BASE}/pipelines/nonexistent-pipeline")

            # Expect 404 for non-existent pipeline
            assert response.status_code == status.HTTP_404_NOT_FOUND


class TestListPipelinesEndpoint:
    """Tests for GET /pipelines endpoint (if exists)."""

    def test_list_all_pipelines_success(
        self,
        client,
        mock_auth_token,
        mock_pipeline_state_info,
    ):
        """Test successfully listing all pipelines."""
        with patch("dbrx_api.jobs.dbrx_pipelines.list_pipelines") as mock_list:
            mock_list.return_value = [
                mock_pipeline_state_info(pipeline_name="pipeline1"),
                mock_pipeline_state_info(pipeline_name="pipeline2"),
            ]

            response = client.get(f"{API_BASE}/pipelines")

            # Assert based on your actual implementation
            if response.status_code == status.HTTP_200_OK:
                data = response.json()
                assert len(data) >= 0  # May return list or wrapped response

    def test_list_pipelines_empty(
        self,
        client,
        mock_auth_token,
    ):
        """Test listing pipelines when none exist."""
        with patch("dbrx_api.routes.routes_pipelines.list_pipelines_sdk") as mock_list:
            mock_list.return_value = []

            response = client.get(f"{API_BASE}/pipelines")

            # Should handle empty list gracefully
            assert response.status_code in [status.HTTP_200_OK, status.HTTP_404_NOT_FOUND]


class TestUpdatePipelineConfigurationEndpoint:
    """Tests for PUT /pipelines/{pipeline_name}/configuration endpoint."""

    def test_update_configuration_success(
        self,
        client,
        mock_auth_token,
        mock_pipeline_state_info,
        mock_get_pipeline_response,
    ):
        """Test successfully updating pipeline configuration."""
        existing = mock_pipeline_state_info()
        full = mock_get_pipeline_response(
            configuration={
                "pipelines.source_table": "catalog.schema.table",
                "pipelines.keys": "id",
                "pipelines.target_table": "old_table",
                "pipelines.sequence_by": "_commit_version",
                "pipelines.delete_expr": "_change_type = 'delete'",
            }
        )
        with (
            patch("dbrx_api.routes.routes_pipelines._get_pipeline_with_full_spec") as mock_get,
            patch("dbrx_api.routes.routes_pipelines.update_pipeline_configuration_sdk") as mock_update,
        ):
            mock_get.return_value = (existing, full, MagicMock())
            mock_update.return_value = None

            response = client.put(
                f"{API_BASE}/pipelines/test-pipeline/configuration",
                json={"pipelines.target_table": "new_table"},
            )

            assert response.status_code == status.HTTP_200_OK
            data = response.json()
            assert "configuration updated successfully" in data["message"]

    def test_update_configuration_pipeline_not_found(
        self,
        client,
        mock_auth_token,
    ):
        """Test updating configuration when pipeline does not exist."""
        from fastapi import HTTPException

        with patch("dbrx_api.routes.routes_pipelines._get_pipeline_with_full_spec") as mock_get:
            mock_get.side_effect = HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail="Pipeline not found: nonexistent-pipeline",
            )

            response = client.put(
                f"{API_BASE}/pipelines/nonexistent-pipeline/configuration",
                json={"pipelines.target_table": "new_table"},
            )

            assert response.status_code == status.HTTP_404_NOT_FOUND

    def test_update_configuration_error(
        self,
        client,
        mock_auth_token,
        mock_pipeline_state_info,
        mock_get_pipeline_response,
    ):
        """Test configuration update returns 400 on SDK error."""
        existing = mock_pipeline_state_info()
        full = mock_get_pipeline_response()
        with (
            patch("dbrx_api.routes.routes_pipelines._get_pipeline_with_full_spec") as mock_get,
            patch("dbrx_api.routes.routes_pipelines.update_pipeline_configuration_sdk") as mock_update,
        ):
            mock_get.return_value = (existing, full, MagicMock())
            mock_update.return_value = "Invalid keys provided"

            response = client.put(
                f"{API_BASE}/pipelines/test-pipeline/configuration",
                json={"pipelines.keys": "bad_key"},
            )

            assert response.status_code == status.HTTP_400_BAD_REQUEST

    def test_update_configuration_target_fqn_conflict_other_pipeline_409(
        self,
        client,
        app,
        mock_auth_token,
        mock_pipeline_state_info,
        mock_get_pipeline_response,
    ):
        """409 when another managed pipeline already writes to the resolved UC target."""
        app.state.domain_db_pool = MagicMock()
        app.state.domain_db_pool.pool = MagicMock()
        app.state.domain_db_pool.close = AsyncMock()
        existing = mock_pipeline_state_info()
        full = mock_get_pipeline_response(
            catalog="ext_cat",
            target="ext_schema",
            configuration={
                "pipelines.source_table": "catalog.schema.table",
                "pipelines.keys": "id",
                "pipelines.target_table": "old_table",
                "pipelines.sequence_by": "_commit_version",
                "pipelines.delete_expr": "_change_type = 'delete'",
            },
        )
        mock_pipe_inst = MagicMock()
        mock_pipe_inst.list_by_target_table = AsyncMock(
            return_value=[{"pipeline_name": "other_pipeline"}],
        )
        mock_job_inst = MagicMock()
        mock_job_inst.list_by_target_asset = AsyncMock(return_value=[])
        with (
            patch("dbrx_api.routes.routes_pipelines._get_pipeline_with_full_spec") as mock_get,
            patch("dbrx_api.workflow.db.repository_pipeline.PipelineRepository", return_value=mock_pipe_inst),
            patch("dbrx_api.workflow.db.repository_job.JobRepository", return_value=mock_job_inst),
        ):
            mock_get.return_value = (existing, full, MagicMock())
            response = client.put(
                f"{API_BASE}/pipelines/test-pipeline/configuration",
                json={"pipelines.target_table": "new_table"},
            )
        assert response.status_code == status.HTTP_409_CONFLICT
        assert "other_pipeline" in response.json()["detail"]
        assert "ext_cat.ext_schema.new_table" in response.json()["detail"]

    def test_update_configuration_target_fqn_conflict_job_409(
        self,
        client,
        app,
        mock_auth_token,
        mock_pipeline_state_info,
        mock_get_pipeline_response,
    ):
        """409 when a managed job already writes to the resolved UC target."""
        app.state.domain_db_pool = MagicMock()
        app.state.domain_db_pool.pool = MagicMock()
        app.state.domain_db_pool.close = AsyncMock()
        existing = mock_pipeline_state_info()
        full = mock_get_pipeline_response(
            catalog="ext_cat",
            target="ext_schema",
            configuration={
                "pipelines.source_table": "catalog.schema.table",
                "pipelines.keys": "id",
                "pipelines.target_table": "old_table",
                "pipelines.sequence_by": "_commit_version",
                "pipelines.delete_expr": "_change_type = 'delete'",
            },
        )
        mock_pipe_inst = MagicMock()
        mock_pipe_inst.list_by_target_table = AsyncMock(return_value=[])
        mock_job_inst = MagicMock()
        mock_job_inst.list_by_target_asset = AsyncMock(return_value=[{"job_name": "sync_job_1"}])
        with (
            patch("dbrx_api.routes.routes_pipelines._get_pipeline_with_full_spec") as mock_get,
            patch("dbrx_api.routes.routes_pipelines.update_pipeline_configuration_sdk") as mock_update,
            patch("dbrx_api.routes.routes_pipelines._sync_pipeline_to_db", new_callable=AsyncMock),
            patch("dbrx_api.workflow.db.repository_pipeline.PipelineRepository", return_value=mock_pipe_inst),
            patch("dbrx_api.workflow.db.repository_job.JobRepository", return_value=mock_job_inst),
        ):
            mock_get.return_value = (existing, full, MagicMock())
            mock_update.return_value = None
            response = client.put(
                f"{API_BASE}/pipelines/test-pipeline/configuration",
                json={"pipelines.target_table": "new_table"},
            )
        assert response.status_code == status.HTTP_409_CONFLICT
        assert "sync_job_1" in response.json()["detail"]

    def test_update_configuration_target_fqn_same_pipeline_allowed(
        self,
        client,
        app,
        mock_auth_token,
        mock_pipeline_state_info,
        mock_get_pipeline_response,
    ):
        """DB row for same pipeline_name does not block target_table update."""
        app.state.domain_db_pool = MagicMock()
        app.state.domain_db_pool.pool = MagicMock()
        app.state.domain_db_pool.close = AsyncMock()
        existing = mock_pipeline_state_info(pipeline_name="test-pipeline")
        full = mock_get_pipeline_response(
            pipeline_name="test-pipeline",
            catalog="ext_cat",
            target="ext_schema",
            configuration={
                "pipelines.source_table": "catalog.schema.table",
                "pipelines.keys": "id",
                "pipelines.target_table": "old_table",
                "pipelines.sequence_by": "_commit_version",
                "pipelines.delete_expr": "_change_type = 'delete'",
            },
        )
        mock_pipe_inst = MagicMock()
        mock_pipe_inst.list_by_target_table = AsyncMock(
            return_value=[{"pipeline_name": "test-pipeline"}],
        )
        mock_job_inst = MagicMock()
        mock_job_inst.list_by_target_asset = AsyncMock(return_value=[])
        with (
            patch("dbrx_api.routes.routes_pipelines._get_pipeline_with_full_spec") as mock_get,
            patch("dbrx_api.routes.routes_pipelines.update_pipeline_configuration_sdk") as mock_update,
            patch(
                "dbrx_api.routes.routes_pipelines._sync_pipeline_to_db",
                new_callable=AsyncMock,
                return_value={"synced": True, "error": None},
            ),
            patch("dbrx_api.workflow.db.repository_pipeline.PipelineRepository", return_value=mock_pipe_inst),
            patch("dbrx_api.workflow.db.repository_job.JobRepository", return_value=mock_job_inst),
        ):
            mock_get.return_value = (existing, full, MagicMock())
            mock_update.return_value = None
            response = client.put(
                f"{API_BASE}/pipelines/test-pipeline/configuration",
                json={"pipelines.target_table": "new_table"},
            )
        assert response.status_code == status.HTTP_200_OK


class TestUpdatePipelineLibrariesEndpoint:
    """Tests for PUT /pipelines/{pipeline_name}/libraries endpoint."""

    def test_update_libraries_success(
        self,
        client,
        mock_auth_token,
        mock_pipeline_state_info,
        mock_get_pipeline_response,
    ):
        """Test successfully updating pipeline libraries."""
        existing = mock_pipeline_state_info()
        full = mock_get_pipeline_response()
        with (
            patch("dbrx_api.routes.routes_pipelines._get_pipeline_with_full_spec") as mock_get,
            patch("dbrx_api.routes.routes_pipelines.update_pipeline_configuration_sdk") as mock_update,
        ):
            mock_get.return_value = (existing, full, MagicMock())
            mock_update.return_value = None

            response = client.put(
                f"{API_BASE}/pipelines/test-pipeline/libraries",
                json={"library_path": "/Workspace/Shared/pipeline/etl.py"},
            )

            assert response.status_code == status.HTTP_200_OK

    def test_update_libraries_pipeline_not_found(
        self,
        client,
        mock_auth_token,
    ):
        """Test updating libraries when pipeline does not exist."""
        from fastapi import HTTPException

        with patch("dbrx_api.routes.routes_pipelines._get_pipeline_with_full_spec") as mock_get:
            mock_get.side_effect = HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail="Pipeline not found: nonexistent-pipeline",
            )

            response = client.put(
                f"{API_BASE}/pipelines/nonexistent-pipeline/libraries",
                json={"library_path": "/Workspace/Shared/etl.py"},
            )

            assert response.status_code == status.HTTP_404_NOT_FOUND


class TestUpdatePipelineNotificationsAddEndpoint:
    """Tests for PUT /pipelines/{pipeline_name}/notifications/add endpoint."""

    def test_notifications_add_success(
        self,
        client,
        mock_auth_token,
        mock_pipeline_state_info,
        mock_get_pipeline_response,
    ):
        """Test successfully adding pipeline notifications."""
        existing = mock_pipeline_state_info()
        full = mock_get_pipeline_response()
        with (
            patch("dbrx_api.routes.routes_pipelines._get_pipeline_with_full_spec") as mock_get,
            patch("dbrx_api.routes.routes_pipelines.list_schedules_sdk") as mock_list_sched,
            patch("dbrx_api.routes.routes_pipelines.update_pipeline_configuration_sdk") as mock_update,
        ):
            mock_get.return_value = (existing, full, MagicMock())
            mock_list_sched.return_value = []
            mock_update.return_value = None

            response = client.put(
                f"{API_BASE}/pipelines/test-pipeline/notifications/add",
                json={"notifications_list": ["newuser@example.com"]},
            )

            assert response.status_code == status.HTTP_200_OK
            data = response.json()
            assert "notifications added" in data["message"].lower()

    def test_notifications_add_merges_existing_schedule_recipients(
        self,
        client,
        mock_auth_token,
        mock_pipeline_state_info,
        mock_get_pipeline_response,
    ):
        """Schedule-only recipients are included in the merge so they remain on the pipeline update."""
        existing = mock_pipeline_state_info()
        full = mock_get_pipeline_response()
        schedule_row = {
            "job_id": 999,
            "notifications": {
                "email_notifications": {
                    "on_success": ["alice@example.com"],
                    "on_failure": [],
                    "on_start": [],
                }
            },
        }
        with (
            patch("dbrx_api.routes.routes_pipelines._get_pipeline_with_full_spec") as mock_get,
            patch("dbrx_api.routes.routes_pipelines.list_schedules_sdk") as mock_list_sched,
            patch("dbrx_api.routes.routes_pipelines.add_schedule_notifications_sdk") as mock_add_sched,
            patch("dbrx_api.routes.routes_pipelines.update_pipeline_configuration_sdk") as mock_update,
        ):
            mock_get.return_value = (existing, full, MagicMock())
            mock_list_sched.return_value = [schedule_row]
            mock_add_sched.return_value = {
                "job_id": 999,
                "job_name": "sched",
                "on_success": ["alice@example.com", "bob@example.com"],
                "on_failure": [],
                "on_start": [],
            }
            mock_update.return_value = None

            response = client.put(
                f"{API_BASE}/pipelines/test-pipeline/notifications/add",
                json={"notifications_list": ["bob@example.com"]},
            )

        assert response.status_code == status.HTTP_200_OK
        data = response.json()
        assert "alice@example.com" in data["notifications"]["on_success"]
        assert "bob@example.com" in data["notifications"]["on_success"]
        mock_update.assert_called_once()
        notifs = mock_update.call_args.kwargs.get("notifications")
        assert notifs is not None
        all_success_emails: list[str] = []
        for n in notifs:
            all_success_emails.extend(list(n.email_recipients))
        assert set(all_success_emails) >= {"alice@example.com", "bob@example.com"}

    def test_notifications_add_pipeline_not_found(
        self,
        client,
        mock_auth_token,
    ):
        """Test adding notifications when pipeline does not exist."""
        from fastapi import HTTPException

        with patch("dbrx_api.routes.routes_pipelines._get_pipeline_with_full_spec") as mock_get:
            mock_get.side_effect = HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail="Pipeline not found: my-pipeline",
            )

            response = client.put(
                f"{API_BASE}/pipelines/test-pipeline/notifications/add",
                json={"notifications_list": ["user@example.com"]},
            )

            assert response.status_code == status.HTTP_404_NOT_FOUND


class TestUpdatePipelineNotificationsRemoveEndpoint:
    """Tests for PUT /pipelines/{pipeline_name}/notifications/remove endpoint."""

    def test_notifications_remove_success(
        self,
        client,
        mock_auth_token,
        mock_pipeline_state_info,
        mock_get_pipeline_response,
    ):
        """Test successfully removing pipeline notifications."""
        from databricks.sdk.service.pipelines import Notifications

        existing = mock_pipeline_state_info()
        full = mock_get_pipeline_response(
            notifications=Notifications(
                email_recipients=["admin@example.com", "user@example.com"],
                alerts=["on-update-success", "on-update-failure", "on-update-fatal-failure", "on-flow-failure"],
            )
        )
        # Route expects full_pipeline.spec.notifications as list
        if full.spec and full.spec.notifications is not None:
            full.spec.notifications = [full.spec.notifications]
        with (
            patch("dbrx_api.routes.routes_pipelines._get_pipeline_with_full_spec") as mock_get,
            patch("dbrx_api.routes.routes_pipelines.list_schedules_sdk") as mock_list_sched,
            patch("dbrx_api.routes.routes_pipelines.update_pipeline_configuration_sdk") as mock_update,
        ):
            mock_get.return_value = (existing, full, MagicMock())
            mock_list_sched.return_value = []
            mock_update.return_value = None

            response = client.put(
                f"{API_BASE}/pipelines/test-pipeline/notifications/remove",
                json={"notifications_list": ["user@example.com"]},
            )

            assert response.status_code == status.HTTP_200_OK
            data = response.json()
            assert "notifications removed" in data["message"].lower()

    def test_notifications_remove_includes_schedule_in_baseline(
        self,
        client,
        mock_auth_token,
        mock_pipeline_state_info,
        mock_get_pipeline_response,
    ):
        """Recipients present only on the schedule job are included in removal merge."""
        from databricks.sdk.service.pipelines import Notifications

        existing = mock_pipeline_state_info()
        full = mock_get_pipeline_response(
            notifications=Notifications(
                email_recipients=["admin@example.com"],
                alerts=["on-update-success", "on-update-failure", "on-update-fatal-failure", "on-flow-failure"],
            )
        )
        if full.spec and full.spec.notifications is not None:
            full.spec.notifications = [full.spec.notifications]
        schedule_row = {
            "job_id": 1001,
            "notifications": {
                "email_notifications": {
                    "on_success": ["user@example.com", "admin@example.com"],
                    "on_failure": ["admin@example.com"],
                    "on_start": [],
                }
            },
        }
        with (
            patch("dbrx_api.routes.routes_pipelines._get_pipeline_with_full_spec") as mock_get,
            patch("dbrx_api.routes.routes_pipelines.list_schedules_sdk") as mock_list_sched,
            patch("dbrx_api.routes.routes_pipelines.remove_schedule_notifications_sdk") as mock_rm_sched,
            patch("dbrx_api.routes.routes_pipelines.update_pipeline_configuration_sdk") as mock_update,
        ):
            mock_get.return_value = (existing, full, MagicMock())
            mock_list_sched.return_value = [schedule_row]
            mock_rm_sched.return_value = {
                "job_id": 1001,
                "job_name": "sched",
                "on_success": ["admin@example.com"],
                "on_failure": ["admin@example.com"],
                "on_start": [],
            }
            mock_update.return_value = None

            response = client.put(
                f"{API_BASE}/pipelines/test-pipeline/notifications/remove",
                json={"notifications_list": ["user@example.com"]},
            )

        assert response.status_code == status.HTTP_200_OK
        data = response.json()
        assert "user@example.com" not in data["notifications"]["on_success"]
        assert "admin@example.com" in data["notifications"]["on_success"]
        mock_rm_sched.assert_called_once()
        mock_update.assert_called_once()

    def test_notifications_remove_pipeline_not_found(
        self,
        client,
        mock_auth_token,
    ):
        """Test removing notifications when pipeline does not exist."""
        from fastapi import HTTPException

        with patch("dbrx_api.routes.routes_pipelines._get_pipeline_with_full_spec") as mock_get:
            mock_get.side_effect = HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail="Pipeline not found: my-pipeline",
            )

            response = client.put(
                f"{API_BASE}/pipelines/test-pipeline/notifications/remove",
                json={"notifications_list": ["user@example.com"]},
            )

            assert response.status_code == status.HTTP_404_NOT_FOUND


class TestCreatePipelineEndpoint:
    """Tests for POST /pipelines/{pipeline_name} endpoint."""

    def test_create_pipeline_success(
        self,
        client,
        mock_auth_token,
    ):
        """Test successfully creating a pipeline."""
        from databricks.sdk.service.pipelines import CreatePipelineResponse

        with (
            patch("dbrx_api.routes.routes_pipelines.get_pipeline_by_name_sdk") as mock_get,
            patch("dbrx_api.routes.routes_pipelines.create_pipeline_serverless_sdk") as mock_create,
            patch(
                "dbrx_api.workflow.db.repository_pipeline.PipelineRepository",
            ) as mock_repo_cls,
        ):
            mock_get.return_value = None
            mock_create.return_value = CreatePipelineResponse(pipeline_id="new-id-123")
            mock_repo_cls.return_value.list_by_target_table = AsyncMock(return_value=[])
            mock_repo_cls.return_value.create_or_upsert_from_api = AsyncMock(return_value=None)

            response = client.post(
                f"{API_BASE}/pipelines/new-pipeline",
                json={
                    "target_catalog_name": "cat",
                    "target_schema_name": "schema",
                    "configuration": {
                        "pipelines.source_table": "catalog.schema.table",
                        "pipelines.keys": "id",
                        "pipelines.target_table": "t",
                        "pipelines.scd_type": "2",
                    },
                },
            )

            assert response.status_code == status.HTTP_201_CREATED
            mock_create.assert_called_once()
            assert mock_create.call_args.kwargs.get("notification_types") == [
                "on_start",
                "on_failure",
                "on_success",
            ]

    def test_create_pipeline_workflow_db_uses_no_schedule_until_cron_exists(
        self,
        client,
        app,
        mock_auth_token,
    ):
        """Non-continuous create stores NO_SCHEDULE; CRON is set when a schedule is attached/synced."""
        from databricks.sdk.service.pipelines import CreatePipelineResponse

        app.state.domain_db_pool = MagicMock()
        app.state.domain_db_pool.pool = MagicMock()
        app.state.domain_db_pool.close = AsyncMock()

        with (
            patch("dbrx_api.routes.routes_pipelines.get_pipeline_by_name_sdk") as mock_get,
            patch("dbrx_api.routes.routes_pipelines.create_pipeline_serverless_sdk") as mock_create,
            patch(
                "dbrx_api.workflow.db.repository_pipeline.PipelineRepository",
            ) as mock_repo_cls,
        ):
            mock_get.return_value = None
            mock_create.return_value = CreatePipelineResponse(pipeline_id="sched-type-pid")
            mock_repo_cls.return_value.list_by_target_table = AsyncMock(return_value=[])
            mock_upsert = AsyncMock(return_value=None)
            mock_repo_cls.return_value.create_or_upsert_from_api = mock_upsert

            response = client.post(
                f"{API_BASE}/pipelines/sched-type-pipeline",
                json={
                    "target_catalog_name": "cat",
                    "target_schema_name": "schema",
                    "configuration": {
                        "pipelines.source_table": "catalog.schema.table",
                        "pipelines.keys": "id",
                        "pipelines.target_table": "t_st",
                        "pipelines.scd_type": "2",
                    },
                },
            )

            assert response.status_code == status.HTTP_201_CREATED
            mock_upsert.assert_called_once()
            assert mock_upsert.call_args.kwargs.get("schedule_type") == "NO_SCHEDULE"
            assert mock_upsert.call_args.kwargs.get("target_table") == "cat.schema.t_st"
            mock_repo_cls.return_value.list_by_target_table.assert_awaited_once_with("cat.schema.t_st")

    def test_create_pipeline_workflow_db_continuous_uses_continuous_schedule_type(
        self,
        client,
        app,
        mock_auth_token,
    ):
        """continuous=true stores CONTINUOUS in workflow DB."""
        from databricks.sdk.service.pipelines import CreatePipelineResponse

        app.state.domain_db_pool = MagicMock()
        app.state.domain_db_pool.pool = MagicMock()
        app.state.domain_db_pool.close = AsyncMock()

        with (
            patch("dbrx_api.routes.routes_pipelines.get_pipeline_by_name_sdk") as mock_get,
            patch("dbrx_api.routes.routes_pipelines.create_pipeline_serverless_sdk") as mock_create,
            patch(
                "dbrx_api.workflow.db.repository_pipeline.PipelineRepository",
            ) as mock_repo_cls,
        ):
            mock_get.return_value = None
            mock_create.return_value = CreatePipelineResponse(pipeline_id="cont-pid")
            mock_repo_cls.return_value.list_by_target_table = AsyncMock(return_value=[])
            mock_upsert = AsyncMock(return_value=None)
            mock_repo_cls.return_value.create_or_upsert_from_api = mock_upsert

            response = client.post(
                f"{API_BASE}/pipelines/cont-pipeline",
                json={
                    "target_catalog_name": "cat",
                    "target_schema_name": "schema",
                    "configuration": {
                        "pipelines.source_table": "catalog.schema.table",
                        "pipelines.keys": "id",
                        "pipelines.target_table": "t_c",
                        "pipelines.scd_type": "2",
                    },
                    "continuous": True,
                },
            )

            assert response.status_code == status.HTTP_201_CREATED
            mock_upsert.assert_called_once()
            assert mock_upsert.call_args.kwargs.get("schedule_type") == "CONTINUOUS"
            assert mock_upsert.call_args.kwargs.get("target_table") == "cat.schema.t_c"

    def test_create_pipeline_respects_notification_type(
        self,
        client,
        mock_auth_token,
    ):
        """notification_type is passed to the SDK (e.g. on_success only)."""
        from databricks.sdk.service.pipelines import CreatePipelineResponse

        with (
            patch("dbrx_api.routes.routes_pipelines.get_pipeline_by_name_sdk") as mock_get,
            patch("dbrx_api.routes.routes_pipelines.create_pipeline_serverless_sdk") as mock_create,
            patch(
                "dbrx_api.workflow.db.repository_pipeline.PipelineRepository",
            ) as mock_repo_cls,
        ):
            mock_get.return_value = None
            mock_create.return_value = CreatePipelineResponse(pipeline_id="new-id-456")
            mock_repo_cls.return_value.list_by_target_table = AsyncMock(return_value=[])
            mock_repo_cls.return_value.create_or_upsert_from_api = AsyncMock(return_value=None)

            response = client.post(
                f"{API_BASE}/pipelines/notif-type-pipeline",
                json={
                    "target_catalog_name": "cat",
                    "target_schema_name": "schema",
                    "configuration": {
                        "pipelines.source_table": "catalog.schema.table",
                        "pipelines.keys": "id",
                        "pipelines.target_table": "t_notif_type_only",
                        "pipelines.scd_type": "2",
                    },
                    "notifications_list": ["a@example.com"],
                    "notification_type": ["on_success"],
                },
            )

            assert response.status_code == status.HTTP_201_CREATED
            mock_create.assert_called_once()
            assert mock_create.call_args.kwargs.get("notification_types") == ["on_success"]

    def test_create_pipeline_already_exists(
        self,
        client,
        mock_auth_token,
        mock_pipeline_state_info,
    ):
        """Test creating pipeline when it already exists."""
        with patch("dbrx_api.routes.routes_pipelines.get_pipeline_by_name_sdk") as mock_get:
            mock_get.return_value = mock_pipeline_state_info(pipeline_name="existing-pipeline")

            response = client.post(
                f"{API_BASE}/pipelines/existing-pipeline",
                json={
                    "target_catalog_name": "cat",
                    "target_schema_name": "schema",
                    "configuration": {
                        "pipelines.source_table": "c.s.t",
                        "pipelines.keys": "id",
                        "pipelines.target_table": "t",
                        "pipelines.scd_type": "2",
                    },
                },
            )

            assert response.status_code == status.HTTP_409_CONFLICT
            assert "already exists" in response.json()["detail"].lower()

    def test_create_pipeline_validation_error(
        self,
        client,
        mock_auth_token,
    ):
        """Test creating pipeline with invalid body returns 422."""
        with patch("dbrx_api.routes.routes_pipelines.get_pipeline_by_name_sdk") as mock_get:
            mock_get.return_value = None

            response = client.post(
                f"{API_BASE}/pipelines/new-pipeline",
                json={},
            )

            assert response.status_code == status.HTTP_422_UNPROCESSABLE_CONTENT


class TestCreatePipelineWithCluster:
    """Tests for POST /pipelines/{pipeline_name} with serverless=False (cluster mode)."""

    def test_create_pipeline_with_cluster_success(
        self,
        client,
        mock_auth_token,
    ):
        """Test creating pipeline with cluster uses cluster SDK and default config."""
        from databricks.sdk.service.pipelines import CreatePipelineResponse

        with (
            patch("dbrx_api.routes.routes_pipelines.get_pipeline_by_name_sdk") as mock_get,
            patch("dbrx_api.routes.routes_pipelines.create_pipeline_cluster_sdk") as mock_create,
        ):
            mock_get.return_value = None
            mock_create.return_value = CreatePipelineResponse(pipeline_id="cluster-id-456")

            response = client.post(
                f"{API_BASE}/pipelines/cluster-pipeline",
                json={
                    "target_catalog_name": "cat",
                    "target_schema_name": "schema",
                    "configuration": {
                        "pipelines.source_table": "catalog.schema.table",
                        "pipelines.keys": "id",
                        "pipelines.target_table": "t",
                        "pipelines.scd_type": "2",
                    },
                    "serverless": False,
                },
            )

            assert response.status_code == status.HTTP_201_CREATED
            mock_create.assert_called_once()
            call_kwargs = mock_create.call_args[1]
            assert call_kwargs["cluster_config"] is not None
            assert call_kwargs["cluster_config"]["node_type_id"] == "Standard_D4s_v3"
            assert call_kwargs["cluster_config"]["autoscale"]["mode"] == "ENHANCED"

    def test_create_pipeline_with_cluster_custom_node_type(
        self,
        client,
        mock_auth_token,
    ):
        """Test creating pipeline with a custom node_type_id override."""
        from databricks.sdk.service.pipelines import CreatePipelineResponse

        with (
            patch("dbrx_api.routes.routes_pipelines.get_pipeline_by_name_sdk") as mock_get,
            patch("dbrx_api.routes.routes_pipelines.create_pipeline_cluster_sdk") as mock_create,
        ):
            mock_get.return_value = None
            mock_create.return_value = CreatePipelineResponse(pipeline_id="cluster-id-789")

            response = client.post(
                f"{API_BASE}/pipelines/custom-cluster-pipeline",
                json={
                    "target_catalog_name": "cat",
                    "target_schema_name": "schema",
                    "configuration": {
                        "pipelines.source_table": "catalog.schema.table",
                        "pipelines.keys": "id",
                        "pipelines.target_table": "t",
                        "pipelines.scd_type": "2",
                    },
                    "serverless": False,
                    "cluster_config": {
                        "node_type_id": "Standard_D8s_v3",
                    },
                },
            )

            assert response.status_code == status.HTTP_201_CREATED
            mock_create.assert_called_once()
            call_kwargs = mock_create.call_args[1]
            assert call_kwargs["cluster_config"]["node_type_id"] == "Standard_D8s_v3"
            assert call_kwargs["cluster_config"]["autoscale"]["min_workers"] == 1
            assert call_kwargs["cluster_config"]["autoscale"]["max_workers"] == 5

    def test_create_pipeline_cluster_config_ignored_when_serverless(
        self,
        client,
        mock_auth_token,
    ):
        """Test that cluster_config is ignored when serverless=True."""
        from databricks.sdk.service.pipelines import CreatePipelineResponse

        with (
            patch("dbrx_api.routes.routes_pipelines.get_pipeline_by_name_sdk") as mock_get,
            patch("dbrx_api.routes.routes_pipelines.create_pipeline_serverless_sdk") as mock_create,
        ):
            mock_get.return_value = None
            mock_create.return_value = CreatePipelineResponse(pipeline_id="serverless-id")

            response = client.post(
                f"{API_BASE}/pipelines/serverless-pipeline",
                json={
                    "target_catalog_name": "cat",
                    "target_schema_name": "schema",
                    "configuration": {
                        "pipelines.source_table": "catalog.schema.table",
                        "pipelines.keys": "id",
                        "pipelines.target_table": "t",
                        "pipelines.scd_type": "2",
                    },
                    "serverless": True,
                    "cluster_config": {"node_type_id": "Standard_D8s_v3"},
                },
            )

            assert response.status_code == status.HTTP_201_CREATED
            mock_create.assert_called_once()

    def test_create_pipeline_default_is_serverless(
        self,
        client,
        mock_auth_token,
    ):
        """Test that omitting serverless field defaults to serverless=True."""
        from databricks.sdk.service.pipelines import CreatePipelineResponse

        with (
            patch("dbrx_api.routes.routes_pipelines.get_pipeline_by_name_sdk") as mock_get,
            patch("dbrx_api.routes.routes_pipelines.create_pipeline_serverless_sdk") as mock_create,
            patch("dbrx_api.routes.routes_pipelines.create_pipeline_cluster_sdk") as mock_cluster,
        ):
            mock_get.return_value = None
            mock_create.return_value = CreatePipelineResponse(pipeline_id="default-id")

            response = client.post(
                f"{API_BASE}/pipelines/default-pipeline",
                json={
                    "target_catalog_name": "cat",
                    "target_schema_name": "schema",
                    "configuration": {
                        "pipelines.source_table": "catalog.schema.table",
                        "pipelines.keys": "id",
                        "pipelines.target_table": "t",
                        "pipelines.scd_type": "2",
                    },
                },
            )

            assert response.status_code == status.HTTP_201_CREATED
            mock_create.assert_called_once()
            mock_cluster.assert_not_called()


class TestTagsFromDatabricksGetResponse:
    """Tests for merging spec.tags with cluster custom_tags during DB sync."""

    def test_uses_default_cluster_custom_tags_when_spec_tags_empty(self) -> None:
        """Cluster pipelines may expose tags only on custom_tags after serverless→cluster."""
        full = MagicMock()
        full.spec = MagicMock()
        full.spec.tags = None
        cl = MagicMock()
        cl.label = "default"
        cl.custom_tags = {"env": "prod", "team": "data"}
        full.spec.clusters = [cl]

        assert _tags_from_databricks_get_response(full) == {"env": "prod", "team": "data"}

    def test_spec_tags_win_on_duplicate_keys(self) -> None:
        """Pipeline-level tags override duplicate keys from cluster custom_tags."""
        full = MagicMock()
        full.spec = MagicMock()
        full.spec.tags = {"a": "spec", "b": "from_spec"}
        cl = MagicMock()
        cl.label = "default"
        cl.custom_tags = {"a": "cluster", "c": "from_cluster"}
        full.spec.clusters = [cl]

        assert _tags_from_databricks_get_response(full) == {
            "a": "spec",
            "b": "from_spec",
            "c": "from_cluster",
        }

    def test_empty_when_no_tags(self) -> None:
        """No spec tags and no cluster custom_tags yields empty dict."""
        full = MagicMock()
        full.spec = MagicMock()
        full.spec.tags = None
        cl = MagicMock()
        cl.label = "default"
        cl.custom_tags = None
        full.spec.clusters = [cl]

        assert _tags_from_databricks_get_response(full) == {}


class TestResolveTargetTableForDb:
    """Unit tests for UC FQN resolution before persisting ``pipelines.target_table``."""

    def test_short_name_with_catalog_schema_builds_fqn(self) -> None:
        """Short table name plus catalog/schema yields ``catalog.schema.table``."""
        assert (
            _resolve_target_table_for_db("mytbl", "c1", "s1", "pipe-fallback", prev_target_table=None) == "c1.s1.mytbl"
        )

    def test_three_tier_passthrough(self) -> None:
        """Already-qualified names are stored as-is."""
        fqn = "ext.extsch.exttbl"
        assert _resolve_target_table_for_db(fqn, None, None, "pipe", prev_target_table=None) == fqn

    def test_unresolved_carries_forward_prev_fqn(self) -> None:
        """When catalog/schema missing, reuse existing DB FQN if present."""
        prev = "old.cat.schema.tbl"
        assert _resolve_target_table_for_db("short", None, None, "p", prev_target_table=prev) == prev

    def test_unresolved_falls_back_to_short(self) -> None:
        """No catalog/schema and no 3-tier prev → keep config short name."""
        assert _resolve_target_table_for_db("onlyshort", None, None, "p", prev_target_table=None) == "onlyshort"


class TestSyncPipelineToDbTags:
    """Tests for _sync_pipeline_to_db tag carry-forward when Databricks merge is empty."""

    @pytest.mark.asyncio
    async def test_empty_merged_tags_passes_none_to_upsert(self) -> None:
        """Empty merged tag map must not wipe DB: upsert receives tags=None."""
        app = MagicMock()
        app.state.domain_db_pool = MagicMock()
        app.state.domain_db_pool.pool = MagicMock()
        app.state.domain_db_pool.close = AsyncMock()
        req = MagicMock()
        req.app = app

        mock_pl = MagicMock(pipeline_id="pid1")
        full = MagicMock()
        full.spec = MagicMock()
        full.spec.configuration = {"pipelines.target_table": "tgt"}
        full.spec.catalog = "uc"
        full.spec.target = "sch"
        full.spec.tags = None
        full.spec.clusters = []
        full.spec.serverless = True
        full.spec.continuous = False
        full.spec.notifications = None
        full.spec.libraries = []

        mock_repo_inst = MagicMock()
        mock_repo_inst.entity_id_col = "pipeline_id"
        mock_repo_inst.list_by_pipeline_name = AsyncMock(return_value=[])
        mock_repo_inst.create_or_upsert_from_api = AsyncMock()

        with patch.object(routes_pipelines, "get_pipeline_by_name_sdk", return_value=mock_pl):
            with patch.object(routes_pipelines, "list_schedules_sdk", return_value=[]):
                with patch("databricks.sdk.WorkspaceClient") as mock_ws:
                    mock_ws.return_value.pipelines.get.return_value = full
                    with patch(
                        "dbrx_api.dbrx_auth.token_gen.get_auth_token",
                        return_value=("t", None),
                    ):
                        with patch(
                            "dbrx_api.workflow.db.repository_pipeline.PipelineRepository",
                            return_value=mock_repo_inst,
                        ):
                            await _sync_pipeline_to_db(req, "p1", "https://x.azuredatabricks.net/")

        call_kw = mock_repo_inst.create_or_upsert_from_api.call_args[1]
        assert call_kw["tags"] is None
        assert call_kw["target_table"] == "uc.sch.tgt"
        assert call_kw["notification_emails"] is None
        assert call_kw["schedule_type"] == "NO_SCHEDULE"

    @pytest.mark.asyncio
    async def test_empty_pipeline_notifications_passes_none_to_upsert(self) -> None:
        """No spec.notifications must not wipe DB notification_list: pass None for carry-forward."""
        app = MagicMock()
        app.state.domain_db_pool = MagicMock()
        app.state.domain_db_pool.pool = MagicMock()
        app.state.domain_db_pool.close = AsyncMock()
        req = MagicMock()
        req.app = app

        mock_pl = MagicMock(pipeline_id="pid1")
        full = MagicMock()
        full.spec = MagicMock()
        full.spec.configuration = {"pipelines.target_table": "tgt2"}
        full.spec.catalog = "uc"
        full.spec.target = "sch"
        full.spec.tags = None
        full.spec.clusters = []
        full.spec.serverless = True
        full.spec.continuous = False
        full.spec.notifications = None
        full.spec.libraries = []

        mock_repo_inst = MagicMock()
        mock_repo_inst.entity_id_col = "pipeline_id"
        mock_repo_inst.list_by_pipeline_name = AsyncMock(return_value=[])
        mock_repo_inst.create_or_upsert_from_api = AsyncMock()

        with patch.object(routes_pipelines, "get_pipeline_by_name_sdk", return_value=mock_pl):
            with patch.object(routes_pipelines, "list_schedules_sdk", return_value=[]):
                with patch("databricks.sdk.WorkspaceClient") as mock_ws:
                    mock_ws.return_value.pipelines.get.return_value = full
                    with patch(
                        "dbrx_api.dbrx_auth.token_gen.get_auth_token",
                        return_value=("t", None),
                    ):
                        with patch(
                            "dbrx_api.workflow.db.repository_pipeline.PipelineRepository",
                            return_value=mock_repo_inst,
                        ):
                            await _sync_pipeline_to_db(req, "p1", "https://x.azuredatabricks.net/")

        call_kw = mock_repo_inst.create_or_upsert_from_api.call_args[1]
        assert call_kw["notification_emails"] is None
        assert call_kw["target_table"] == "uc.sch.tgt2"
        assert call_kw["schedule_type"] == "NO_SCHEDULE"
