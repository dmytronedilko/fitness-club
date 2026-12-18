"""The batch report (DPC lab 4): reference without Spark, the published pointer, the arguments of the Spark job."""

import json

import duckdb
import pytest
from pydantic import ValidationError

from fitclub.compute import reports
from fitclub.platform import config
from fitclub.platform.problems import Problem


@pytest.fixture
def data(tmp_path, monkeypatch):
    """A tiny data set: 2 trainers, 5 visits; one visit starts exactly at 10:00."""
    root = tmp_path / "tiny"
    (root / "history").mkdir(parents=True)
    (root / "trainers").mkdir()
    con = duckdb.connect()
    con.execute(
        """CREATE TABLE history AS SELECT * FROM (VALUES
             ('v1', 'club-center', 'm1', 't1', TIMESTAMPTZ '2026-09-01 09:30:00+00', 60),
             ('v2', 'club-center', 'm2', 't1', TIMESTAMPTZ '2026-09-01 09:59:59+00', 45),
             ('v3', 'club-center', 'm3', 't1', TIMESTAMPTZ '2026-09-02 10:00:00+00', 90),
             ('v4', 'club-center', 'm4', 't2', TIMESTAMPTZ '2026-09-01 09:10:00+00', 60),
             ('v5', 'club-center', 'm5', 't2', TIMESTAMPTZ '2026-09-01 09:20:00+00', 45))
           t(visit_id, club_id, member_id, trainer_id, start, minutes)"""
    )
    con.execute(f"COPY history TO '{root}/history/part-0.parquet' (FORMAT parquet)")
    con.execute("CREATE TABLE trainers AS SELECT * FROM (VALUES ('t1', 'Анна'), ('t2', 'Борис')) t(trainer_id, name)")
    con.execute(f"COPY trainers TO '{root}/trainers/trainers.parquet' (FORMAT parquet)")
    monkeypatch.setattr(config, "DATA_DIR", str(tmp_path))
    return root


def test_the_reference_has_integer_counters_and_the_average_from_the_sums(data):
    rows = {(r["trainer_id"], r["hour"]): r for r in reports.reference_rows("tiny")}
    assert set(rows) == {("t1", 9), ("t1", 10), ("t2", 9)}
    assert rows[("t1", 9)]["visits"] == 2 and rows[("t1", 9)]["total_minutes"] == 105
    assert rows[("t1", 9)]["avg_minutes"] == pytest.approx(52.5)
    assert rows[("t1", 10)]["visits"] == 1  # a visit that starts at 10:00:00 is in the hour 10, not 9
    assert all(isinstance(r["visits"], int) and isinstance(r["total_minutes"], int) for r in rows.values())


@pytest.mark.parametrize("name", ["../etc", "tiny/../..", "no-such-set", "UPPER", ""])
def test_a_data_set_name_cannot_leave_the_data_folder(data, name):
    with pytest.raises(Problem) as caught:
        reports.dataset_dir(name)
    assert caught.value.status == 404


def test_the_arguments_of_the_job_are_built_from_checked_fields(data):
    args = reports.runner_args(reports.RefreshRequest(dataset="tiny", join="shuffle", skew="salt", partitions=64))
    assert args[args.index("--history") + 1].endswith("/tiny/history")
    assert args[args.index("--run") + 1] == "{run}"
    assert args[args.index("--join") + 1] == "shuffle" and args[args.index("--partitions") + 1] == "64"
    assert "--conf" not in args


def test_a_spark_setting_must_look_like_one(data):
    ok = reports.RefreshRequest(dataset="tiny", conf=["spark.sql.adaptive.enabled=false"])
    assert "--conf" in reports.runner_args(ok)
    with pytest.raises(Problem) as caught:
        reports.runner_args(reports.RefreshRequest(dataset="tiny", conf=["spark.x=1; rm -rf /"]))
    assert caught.value.status == 422


def test_the_request_does_not_accept_unknown_fields():
    with pytest.raises(ValidationError):
        reports.RefreshRequest.model_validate({"dataset": "small", "script": "other.py"})


def test_the_pointer_is_read_whole_or_not_at_all(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "REPORTS_DIR", str(tmp_path))
    assert reports.read_pointer() is None  # nothing published yet
    (tmp_path / "current.json").write_text("", encoding="utf-8")  # what an in-place rewrite shows for a moment
    assert reports.read_pointer() is None
    (tmp_path / "current.json").write_text(json.dumps({"run": "r1", "published_at": 1.0}), encoding="utf-8")
    assert reports.read_pointer() == {"run": "r1", "published_at": 1.0}
