import json
import pathlib

import pytest

import dag

STEPS = {i["step_id"]: i for i in json.loads(pathlib.Path("config/jobs.json").read_text())}


def st(**over):
    base = {s: "PENDING" for s in STEPS}
    base.update(over)
    return base


def test_sample_config_is_valid():
    dag.validate(STEPS)


def test_roots_are_ready_first():
    ready, skip = dag.plan(STEPS, st())
    assert ready == ["bronze_ingestion"] and skip == []


def test_blank_dependency_counts_as_root():
    assert dag.deps_of({"depends_on": [""]}) == []


def test_fan_in_waits_for_both_silvers():
    s = st(bronze_ingestion="SUCCEEDED", silver_average_rating="SUCCEEDED", silver_user_categories="RUNNING")
    ready, _ = dag.plan(STEPS, s)
    assert "gold_property_type_ratings" in ready
    assert "gold_engagement_kpis" not in ready


def test_failure_skips_descendants_only():
    s = st(bronze_ingestion="SUCCEEDED", silver_average_rating="FAILED", silver_user_categories="SUCCEEDED")
    ready, skip = dag.plan(STEPS, s)
    assert set(skip) == {"gold_property_type_ratings", "gold_engagement_kpis"}
    assert ready == ["gold_user_category_summary"]


def test_descendants():
    assert set(dag.descendants(STEPS, "silver_average_rating")) == {"gold_property_type_ratings", "gold_engagement_kpis"}


def test_validate_rejects_unknown_dependency():
    with pytest.raises(ValueError, match="unknown or disabled"):
        dag.validate({"a": {"depends_on": ["ghost"]}})


def test_validate_rejects_cycle():
    with pytest.raises(ValueError, match="cycle"):
        dag.validate({"a": {"depends_on": ["b"]}, "b": {"depends_on": ["a"]}})
