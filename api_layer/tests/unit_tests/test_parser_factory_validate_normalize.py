"""Tests for upload-time validation calling normalize_sharepack_config_pipelines."""

from unittest.mock import AsyncMock
from unittest.mock import patch

import pytest

from dbrx_api.workflow.models.share_pack import SharePackConfig
from dbrx_api.workflow.parsers.parser_factory import _validate_parsed_config


def _minimal_metadata(*, strategy: str) -> dict:
    return {
        "requestor": "user@jll.com",
        "tenant": "test_tenant",
        "delta_share_region": "AM",
        "workspace_url": "https://adb-12345.azuredatabricks.net",
        "servicenow": "INC0001",
        "strategy": strategy,
    }


def _minimal_recipient() -> list[dict]:
    return [
        {
            "name": "rec_a",
            "type": "D2O",
            "recipient": "rec_a@example.com",
            "recipient_databricks_org": "",
        }
    ]


@pytest.mark.asyncio
async def test_validate_parsed_config_skips_normalize_for_delete() -> None:
    """DELETE configs must not run pipeline normalization."""
    cfg = SharePackConfig.model_validate(
        {
            "metadata": _minimal_metadata(strategy="DELETE"),
            "recipient": _minimal_recipient(),
        }
    )
    with (
        patch(
            "dbrx_api.workflow.orchestrator.provisioning.validate_metadata",
            new_callable=AsyncMock,
        ) as mock_meta,
        patch(
            "dbrx_api.workflow.pipeline_continuous.normalize_sharepack_config_pipelines",
        ) as mock_norm,
    ):
        await _validate_parsed_config(cfg)
    mock_meta.assert_awaited_once()
    mock_norm.assert_not_called()


@pytest.mark.asyncio
async def test_validate_parsed_config_calls_normalize_before_validate_sharepack() -> None:
    """Non-DELETE strategies run normalize then validate_sharepack_config after metadata."""
    cfg = SharePackConfig.model_validate(
        {
            "metadata": _minimal_metadata(strategy="NEW"),
            "recipient": _minimal_recipient(),
        }
    )
    order: list[str] = []

    async def _meta(_m: object) -> None:
        order.append("meta")

    def _norm(_c: object) -> None:
        order.append("norm")

    def _val(_c: object) -> None:
        order.append("val")

    with (
        patch(
            "dbrx_api.workflow.orchestrator.provisioning.validate_metadata",
            side_effect=_meta,
        ),
        patch(
            "dbrx_api.workflow.pipeline_continuous.normalize_sharepack_config_pipelines",
            side_effect=_norm,
        ),
        patch(
            "dbrx_api.workflow.orchestrator.provisioning.validate_sharepack_config",
            side_effect=_val,
        ),
    ):
        await _validate_parsed_config(cfg)

    assert order == ["meta", "norm", "val"]


def test_worker_module_importable() -> None:
    """Queue worker module loads without error (warm-up imports live in main(), not at import)."""
    import dbrx_api.worker  # noqa: F401
