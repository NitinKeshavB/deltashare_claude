"""Tests for job_flow guards: no job revive from a share without YAML resubscription."""

from dbrx_api.workflow.orchestrator.job_flow import _error_if_deleted_job_blocked
from dbrx_api.workflow.orchestrator.job_flow import _job_row_is_deleted
from dbrx_api.workflow.orchestrator.job_flow import _share_yaml_resubscribes_source_asset


def test_job_row_is_deleted_bool_and_string() -> None:
    """Coerce DB-style is_deleted flags."""
    assert _job_row_is_deleted({"is_deleted": True}) is True
    assert _job_row_is_deleted({"is_deleted": False}) is False
    assert _job_row_is_deleted({"is_deleted": "true"}) is True
    assert _job_row_is_deleted({"is_deleted": "1"}) is True
    assert _job_row_is_deleted({"is_deleted": None}) is False


def test_share_yaml_resubscribes_source_asset() -> None:
    """Reactivation requires listing source on share (declarative or incremental)."""
    src = "dltshr_dev.01_bronze.jc_citibike_02"
    assert _share_yaml_resubscribes_source_asset({}, src) is False
    assert _share_yaml_resubscribes_source_asset({"share_assets": []}, src) is False
    assert _share_yaml_resubscribes_source_asset({"share_assets": [src]}, src) is True
    assert _share_yaml_resubscribes_source_asset({"share_assets": [src.upper()]}, src) is True
    assert _share_yaml_resubscribes_source_asset({"share_assets_to_add": [src]}, src) is True
    assert _share_yaml_resubscribes_source_asset({"share_assets": ["other.table"]}, src) is False
    assert _share_yaml_resubscribes_source_asset({"share_assets": ["dltshr_dev.01_bronze"]}, src) is True


def test_error_if_deleted_job_blocked_skips_update_and_upgrade() -> None:
    """In-place update and upgrade specs are always allowed past this guard."""
    deleted = {"j1"}
    share_cfg: dict = {"share_assets": []}
    assert (
        _error_if_deleted_job_blocked(
            "s1",
            share_cfg,
            {"job_name": "j1", "source_asset": "a.b.c", "_is_update": True},
            deleted,
        )
        is None
    )
    assert (
        _error_if_deleted_job_blocked(
            "s1",
            share_cfg,
            {"job_name": "j1", "source_asset": "a.b.c", "_is_upgrade": True},
            deleted,
        )
        is None
    )


def test_error_if_deleted_job_blocked_requires_resubscription() -> None:
    """New-creation / revive path is blocked unless YAML lists the source."""
    deleted = {"job1_share1_jc_citibike_02"}
    src = "dltshr_dev.01_bronze.jc_citibike_02"
    share_cfg: dict = {"share_assets": []}
    spec = {"job_name": "job1_share1_jc_citibike_02", "source_asset": src}
    err = _error_if_deleted_job_blocked("WD_share", share_cfg, spec, deleted)
    assert err is not None
    assert "WD_share" in err
    assert "reactivate" in err.lower() or "share_assets" in err

    share_ok = {"share_assets": [src]}
    assert _error_if_deleted_job_blocked("WD_share", share_ok, spec, deleted) is None


def test_error_if_deleted_job_blocked_unknown_job() -> None:
    """Jobs not in the deleted set for this share are not blocked."""
    assert (
        _error_if_deleted_job_blocked(
            "s1",
            {"share_assets": []},
            {"job_name": "new_job", "source_asset": "x.y.z"},
            {"old_deleted"},
        )
        is None
    )
