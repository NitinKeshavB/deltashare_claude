"""Unit tests for share-pack continuous / serverless normalization helpers."""

from __future__ import annotations

from dbrx_api.workflow.pipeline_continuous import CONTINUOUS_CLUSTER_TO_SERVERLESS_CHANGE_REASON
from dbrx_api.workflow.pipeline_continuous import completion_warning_cluster_to_serverless_continuous
from dbrx_api.workflow.pipeline_continuous import normalize_sharepack_config_pipelines
from dbrx_api.workflow.pipeline_continuous import pipeline_effective_continuous


def test_pipeline_effective_continuous_flag_and_schedule_shapes() -> None:
    assert pipeline_effective_continuous({"continuous": True}) is True
    assert pipeline_effective_continuous({"continuous": False, "schedule": "continuous"}) is True
    assert pipeline_effective_continuous({"continuous": False, "schedule": {"n1": "continuous"}}) is True
    assert pipeline_effective_continuous({"continuous": False, "schedule": {"action": "remove"}}) is False
    assert pipeline_effective_continuous({"continuous": False, "schedule": {"action": "pause"}}) is False
    assert pipeline_effective_continuous({"reuse": True, "continuous": True}) is False


def test_normalize_sharepack_config_pipelines_coerces_serverless() -> None:
    cfg = {
        "share": [
            {
                "name": "s1",
                "pipelines": [
                    {
                        "name_prefix": "p1",
                        "continuous": True,
                        "serverless": False,
                        "cluster_config": {"spark_version": "3.5"},
                    }
                ],
            }
        ]
    }
    normalize_sharepack_config_pipelines(cfg)
    pipe = cfg["share"][0]["pipelines"][0]
    assert pipe["serverless"] is True
    assert pipe["cluster_config"] is None
    assert pipe["continuous"] is True


def test_change_reason_constant_and_warning_text() -> None:
    assert "serverless" in CONTINUOUS_CLUSTER_TO_SERVERLESS_CHANGE_REASON.lower()
    w = completion_warning_cluster_to_serverless_continuous("my-pipe", "my-share")
    assert "my-pipe" in w and "my-share" in w
