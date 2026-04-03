"""Tests for continuous API compute policy (serverless-first + DB snapshot)."""

from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from unittest.mock import patch
from uuid import uuid4

import pytest
from dbrx_api.jobs.dbrx_pipelines import compute_snapshot_before_continuous_flip
from dbrx_api.jobs.dbrx_pipelines import update_pipeline_continuous_with_compute_policy_disable
from dbrx_api.jobs.dbrx_pipelines import update_pipeline_continuous_with_compute_policy_enable
from dbrx_api.workflow.db.repository_pipeline import PipelineRepository


def test_compute_snapshot_serverless_pipeline() -> None:
    """Serverless spec yields snapshot (True, None)."""
    full = MagicMock()
    full.spec.serverless = True
    full.spec.clusters = []
    srv, cc = compute_snapshot_before_continuous_flip(full)
    assert srv is True
    assert cc is None


def test_compute_snapshot_cluster_pipeline() -> None:
    """Cluster spec yields serverless False and cluster_config dict."""
    full = MagicMock()
    full.spec.serverless = False
    cl = MagicMock()
    cl.label = "default"
    cl.node_type_id = "Standard_DS3_v2"
    cl.num_workers = None
    cl.autoscale = MagicMock()
    cl.autoscale.min_workers = 1
    cl.autoscale.max_workers = 4
    full.spec.clusters = [cl]
    srv, cc = compute_snapshot_before_continuous_flip(full)
    assert srv is False
    assert cc is not None
    assert cc["node_type_id"] == "Standard_DS3_v2"
    assert cc["min_workers"] == 1
    assert cc["max_workers"] == 4


@pytest.mark.asyncio
async def test_get_pre_continuous_snapshot_returns_row() -> None:
    """Repository returns parsed snapshot from list_by_pipeline_name."""
    repo = PipelineRepository(MagicMock())
    pid = uuid4()
    row = {
        "pipeline_id": pid,
        "pre_continuous_serverless": False,
        "pre_continuous_cluster_config": {"node_type_id": "x"},
    }
    with patch.object(repo, "list_by_pipeline_name", new_callable=AsyncMock, return_value=[row]):
        srv, cc = await repo.get_pre_continuous_snapshot("p1")
    assert srv is False
    assert cc == {"node_type_id": "x"}


@pytest.mark.asyncio
async def test_enable_continuous_calls_update_target_configuration_twice() -> None:
    """Enabling continuous performs two compute updates: triggered serverless then continuous."""
    with patch("dbrx_api.jobs.dbrx_pipelines.get_pipeline_by_name") as mock_gn:
        mock_gn.return_value = MagicMock(pipeline_id="pl-1")
        mock_client = MagicMock()
        full1 = MagicMock()
        full1.spec = MagicMock()
        full1.spec.configuration = {"k": "v"}
        full1.spec.catalog = "c"
        full1.spec.target = "t"
        full1.spec.libraries = []
        full1.spec.storage = None
        full1.spec.notifications = None
        full1.spec.tags = {}
        full1.spec.serverless = False
        full1.spec.continuous = False
        full2 = MagicMock()
        full2.spec = MagicMock()
        full2.spec.configuration = {"k": "v"}
        full2.spec.catalog = "c"
        full2.spec.target = "t"
        full2.spec.libraries = []
        full2.spec.storage = None
        full2.spec.notifications = None
        full2.spec.tags = {}
        full2.spec.serverless = True
        full2.spec.continuous = False
        mock_client.pipelines.get.side_effect = [full1, full2]
        with patch("dbrx_api.jobs.dbrx_pipelines.WorkspaceClient", return_value=mock_client):
            with patch("dbrx_api.jobs.dbrx_pipelines.get_auth_token", return_value=("tok", None)):
                with patch("dbrx_api.jobs.dbrx_pipelines.update_pipeline_target_configuration") as mock_ut:
                    mock_ut.return_value = None
                    err = update_pipeline_continuous_with_compute_policy_enable("https://adb.x.net", "n1")
    assert err is None
    assert mock_ut.call_count == 2
    assert mock_ut.call_args_list[0].kwargs["continuous"] is False
    assert mock_ut.call_args_list[0].kwargs["serverless"] is True
    assert mock_ut.call_args_list[1].kwargs["continuous"] is True
    assert mock_ut.call_args_list[1].kwargs["serverless"] is True


@pytest.mark.asyncio
async def test_enable_continuous_passes_same_merged_tags_to_both_updates() -> None:
    """Tags from cluster custom_tags (no spec.tags) are sent on both phase 1 and 2."""
    cl = MagicMock()
    cl.label = "default"
    cl.custom_tags = {"cost_center": "123"}
    with patch("dbrx_api.jobs.dbrx_pipelines.get_pipeline_by_name") as mock_gn:
        mock_gn.return_value = MagicMock(pipeline_id="pl-1")
        mock_client = MagicMock()
        full1 = MagicMock()
        full1.spec = MagicMock()
        full1.spec.configuration = {"k": "v"}
        full1.spec.catalog = "c"
        full1.spec.target = "t"
        full1.spec.libraries = []
        full1.spec.storage = None
        full1.spec.notifications = None
        full1.spec.tags = None
        full1.spec.clusters = [cl]
        full1.spec.serverless = False
        full1.spec.continuous = False
        full2 = MagicMock()
        full2.spec = MagicMock()
        full2.spec.configuration = {"k": "v"}
        full2.spec.catalog = "c"
        full2.spec.target = "t"
        full2.spec.libraries = []
        full2.spec.storage = None
        full2.spec.notifications = None
        full2.spec.tags = None
        full2.spec.clusters = []
        full2.spec.serverless = True
        full2.spec.continuous = False
        mock_client.pipelines.get.side_effect = [full1, full2]
        with patch("dbrx_api.jobs.dbrx_pipelines.WorkspaceClient", return_value=mock_client):
            with patch("dbrx_api.jobs.dbrx_pipelines.get_auth_token", return_value=("tok", None)):
                with patch("dbrx_api.jobs.dbrx_pipelines.update_pipeline_target_configuration") as mock_ut:
                    mock_ut.return_value = None
                    err = update_pipeline_continuous_with_compute_policy_enable("https://adb.x.net", "n1")
    assert err is None
    assert mock_ut.call_count == 2
    assert mock_ut.call_args_list[0].kwargs["tags"] == {"cost_center": "123"}
    assert mock_ut.call_args_list[1].kwargs["tags"] == {"cost_center": "123"}


@pytest.mark.asyncio
async def test_disable_continuous_second_phase_uses_initial_tags_not_empty_second_get() -> None:
    """If second GET loses spec.tags, phase 2 still sends tags captured from first GET."""
    with patch("dbrx_api.jobs.dbrx_pipelines.get_pipeline_by_name") as mock_gn:
        mock_gn.return_value = MagicMock(pipeline_id="pl-1")
        mock_client = MagicMock()
        full1 = MagicMock()
        full1.spec = MagicMock()
        full1.spec.configuration = {"k": "v"}
        full1.spec.catalog = "c"
        full1.spec.target = "t"
        full1.spec.libraries = []
        full1.spec.storage = None
        full1.spec.notifications = None
        full1.spec.tags = {"env": "prod"}
        full1.spec.serverless = True
        full1.spec.continuous = True
        full1.spec.clusters = []
        full2 = MagicMock()
        full2.spec = MagicMock()
        full2.spec.configuration = {"k": "v"}
        full2.spec.catalog = "c"
        full2.spec.target = "t"
        full2.spec.libraries = []
        full2.spec.storage = None
        full2.spec.notifications = None
        full2.spec.tags = {}
        full2.spec.serverless = True
        full2.spec.continuous = False
        full2.spec.clusters = []
        mock_client.pipelines.get.side_effect = [full1, full2]
        with patch("dbrx_api.jobs.dbrx_pipelines.WorkspaceClient", return_value=mock_client):
            with patch("dbrx_api.jobs.dbrx_pipelines.get_auth_token", return_value=("tok", None)):
                with patch("dbrx_api.jobs.dbrx_pipelines.update_pipeline_target_configuration") as mock_ut:
                    mock_ut.return_value = None
                    err = update_pipeline_continuous_with_compute_policy_disable(
                        "https://adb.x.net",
                        "n1",
                        True,
                        None,
                    )
    assert err is None
    assert mock_ut.call_count == 2
    assert mock_ut.call_args_list[0].kwargs["tags"] == {"env": "prod"}
    assert mock_ut.call_args_list[1].kwargs["tags"] == {"env": "prod"}


@pytest.mark.asyncio
async def test_disable_continuous_uses_tags_fallback_when_get_merge_empty() -> None:
    """Serverless continuous GET may omit tags; DB fallback is sent on both updates."""
    with patch("dbrx_api.jobs.dbrx_pipelines.get_pipeline_by_name") as mock_gn:
        mock_gn.return_value = MagicMock(pipeline_id="pl-1")
        mock_client = MagicMock()
        full1 = MagicMock()
        full1.spec = MagicMock()
        full1.spec.configuration = {"k": "v"}
        full1.spec.catalog = "c"
        full1.spec.target = "t"
        full1.spec.libraries = []
        full1.spec.storage = None
        full1.spec.notifications = None
        full1.spec.tags = None
        full1.spec.serverless = True
        full1.spec.continuous = True
        full1.spec.clusters = []
        full2 = MagicMock()
        full2.spec = MagicMock()
        full2.spec.configuration = {"k": "v"}
        full2.spec.catalog = "c"
        full2.spec.target = "t"
        full2.spec.libraries = []
        full2.spec.storage = None
        full2.spec.notifications = None
        full2.spec.tags = None
        full2.spec.serverless = True
        full2.spec.continuous = False
        full2.spec.clusters = []
        mock_client.pipelines.get.side_effect = [full1, full2]
        with patch("dbrx_api.jobs.dbrx_pipelines.WorkspaceClient", return_value=mock_client):
            with patch("dbrx_api.jobs.dbrx_pipelines.get_auth_token", return_value=("tok", None)):
                with patch("dbrx_api.jobs.dbrx_pipelines.update_pipeline_target_configuration") as mock_ut:
                    mock_ut.return_value = None
                    err = update_pipeline_continuous_with_compute_policy_disable(
                        "https://adb.x.net",
                        "n1",
                        True,
                        None,
                        {"team": "data"},
                    )
    assert err is None
    assert mock_ut.call_count == 2
    assert mock_ut.call_args_list[0].kwargs["tags"] == {"team": "data"}
    assert mock_ut.call_args_list[1].kwargs["tags"] == {"team": "data"}


@pytest.mark.asyncio
async def test_enable_continuous_merged_tags_get_wins_over_fallback() -> None:
    """Live spec tags override same keys from DB fallback."""
    with patch("dbrx_api.jobs.dbrx_pipelines.get_pipeline_by_name") as mock_gn:
        mock_gn.return_value = MagicMock(pipeline_id="pl-1")
        mock_client = MagicMock()
        full1 = MagicMock()
        full1.spec = MagicMock()
        full1.spec.configuration = {"k": "v"}
        full1.spec.catalog = "c"
        full1.spec.target = "t"
        full1.spec.libraries = []
        full1.spec.storage = None
        full1.spec.notifications = None
        full1.spec.tags = {"a": "from_get"}
        full1.spec.serverless = False
        full1.spec.continuous = False
        full1.spec.clusters = []
        full2 = MagicMock()
        full2.spec = MagicMock()
        full2.spec.configuration = {"k": "v"}
        full2.spec.catalog = "c"
        full2.spec.target = "t"
        full2.spec.libraries = []
        full2.spec.storage = None
        full2.spec.notifications = None
        full2.spec.tags = None
        full2.spec.clusters = []
        full2.spec.serverless = True
        full2.spec.continuous = False
        mock_client.pipelines.get.side_effect = [full1, full2]
        with patch("dbrx_api.jobs.dbrx_pipelines.WorkspaceClient", return_value=mock_client):
            with patch("dbrx_api.jobs.dbrx_pipelines.get_auth_token", return_value=("tok", None)):
                with patch("dbrx_api.jobs.dbrx_pipelines.update_pipeline_target_configuration") as mock_ut:
                    mock_ut.return_value = None
                    err = update_pipeline_continuous_with_compute_policy_enable(
                        "https://adb.x.net",
                        "n1",
                        {"a": "from_db", "b": "only_fallback"},
                    )
    assert err is None
    expected = {"a": "from_get", "b": "only_fallback"}
    assert mock_ut.call_args_list[0].kwargs["tags"] == expected
    assert mock_ut.call_args_list[1].kwargs["tags"] == expected


@pytest.mark.asyncio
async def test_disable_continuous_get_wins_over_fallback_on_key() -> None:
    """If GET returns a tag key, it overrides the same key from fallback (both phases)."""
    with patch("dbrx_api.jobs.dbrx_pipelines.get_pipeline_by_name") as mock_gn:
        mock_gn.return_value = MagicMock(pipeline_id="pl-1")
        mock_client = MagicMock()
        full1 = MagicMock()
        full1.spec = MagicMock()
        full1.spec.configuration = {"k": "v"}
        full1.spec.catalog = "c"
        full1.spec.target = "t"
        full1.spec.libraries = []
        full1.spec.storage = None
        full1.spec.notifications = None
        full1.spec.tags = {"env": "prod"}
        full1.spec.serverless = True
        full1.spec.continuous = True
        full1.spec.clusters = []
        full2 = MagicMock()
        full2.spec = MagicMock()
        full2.spec.configuration = {"k": "v"}
        full2.spec.catalog = "c"
        full2.spec.target = "t"
        full2.spec.libraries = []
        full2.spec.storage = None
        full2.spec.notifications = None
        full2.spec.tags = None
        full2.spec.serverless = True
        full2.spec.continuous = False
        full2.spec.clusters = []
        mock_client.pipelines.get.side_effect = [full1, full2]
        with patch("dbrx_api.jobs.dbrx_pipelines.WorkspaceClient", return_value=mock_client):
            with patch("dbrx_api.jobs.dbrx_pipelines.get_auth_token", return_value=("tok", None)):
                with patch("dbrx_api.jobs.dbrx_pipelines.update_pipeline_target_configuration") as mock_ut:
                    mock_ut.return_value = None
                    err = update_pipeline_continuous_with_compute_policy_disable(
                        "https://adb.x.net",
                        "n1",
                        True,
                        None,
                        {"env": "staging", "team": "keep"},
                    )
    assert err is None
    expected = {"env": "prod", "team": "keep"}
    assert mock_ut.call_args_list[0].kwargs["tags"] == expected
    assert mock_ut.call_args_list[1].kwargs["tags"] == expected
