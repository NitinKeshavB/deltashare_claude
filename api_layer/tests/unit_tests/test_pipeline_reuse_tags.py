"""Tests for cross-share pipeline reuse tag snapshot (GET + schedule)."""

from unittest.mock import MagicMock

from dbrx_api.workflow.orchestrator.pipeline_flow import _reuse_snapshot_tags_from_get_and_schedule


class TestReuseSnapshotTagsFromGetAndSchedule:
    """Schedule-only tags and merge precedence for reuse DB rows."""

    @staticmethod
    def _make_get_response(spec_tags=None, cluster_custom_tags=None):
        cluster = MagicMock()
        cluster.label = "default"
        cluster.custom_tags = cluster_custom_tags or {}

        spec = MagicMock()
        spec.tags = spec_tags or {}
        spec.clusters = [cluster]

        existing = MagicMock()
        existing.spec = spec
        return existing

    def test_schedule_tags_when_spec_tags_empty(self):
        """When pipeline spec/cluster tags are empty, snapshot uses schedule tags only."""
        existing = self._make_get_response(spec_tags={}, cluster_custom_tags={})
        schedules = [{"job_id": "1", "tags": {"env": "prod", "team": "data"}}]
        out = _reuse_snapshot_tags_from_get_and_schedule(existing, schedules)
        assert out == {"env": "prod", "team": "data"}

    def test_merges_cluster_and_spec_then_schedule_wins_dup_key(self):
        """Pipeline merge first; duplicate keys are overridden by schedule tags."""
        existing = self._make_get_response(
            spec_tags={"k1": "from_spec", "k2": "spec_only"},
            cluster_custom_tags={"k0": "cluster_only", "k1": "from_cluster"},
        )
        schedules = [{"tags": {"k1": "from_schedule"}}]
        out = _reuse_snapshot_tags_from_get_and_schedule(existing, schedules)
        assert out["k0"] == "cluster_only"
        assert out["k1"] == "from_schedule"
        assert out["k2"] == "spec_only"

    def test_empty_schedules_uses_merge_pipeline_tags_only(self):
        """No schedule entries: result matches merge_pipeline_tags_from_get_response."""
        existing = self._make_get_response(
            spec_tags={"a": "1"},
            cluster_custom_tags={"b": "2"},
        )
        out = _reuse_snapshot_tags_from_get_and_schedule(existing, [])
        assert out == {"a": "1", "b": "2"}
