import pytest
from apply import LoadError, apply_source, merge_counts
from staging import read_csv_files

FULL = {"load_type": "full", "key_columns": "id", "watermark_column": None, "on_new_column": "add"}
STEP = {"load_type": "incremental", "key_columns": "id", "watermark_column": "at", "on_new_column": "add"}


@pytest.fixture
def load(spark, tmp_path):
    def run(rows, schema, source=STEP):
        return apply_source(spark, spark.createDataFrame(rows, schema), str(tmp_path / "t"), source, "run")
    run.rows = lambda *c: sorted(tuple(r) for r in spark.read.format("delta").load(str(tmp_path / "t")).select(*c).collect())
    return run


def counts(result):
    return result["rows_inserted"], result["rows_updated"], result["duplicates"]


def test_incremental_adds_updates_and_skips_what_did_not_change(load):
    assert counts(load([(1, "a", 1), (2, "b", 1)], "id int, v string, at int")) == (2, 0, 0)
    assert counts(load([(1, "a", 1), (2, "B", 2), (3, "c", 2)], "id int, v string, at int")) == (1, 1, 0)
    assert load.rows("id", "v") == [(1, "a"), (2, "B"), (3, "c")]


def test_running_the_same_rows_again_changes_nothing(load):
    rows = [(1, "a", 1), (2, "b", 1)]
    load(rows, "id int, v string, at int")
    assert counts(load(rows, "id int, v string, at int")) == (0, 0, 0)


def test_counts_of_an_older_version_are_not_taken_for_this_load():
    last = {"version": 7, "operationMetrics": {"numTargetRowsInserted": "3", "numTargetRowsUpdated": "1", "numTargetRowsDeleted": "2"}}
    assert merge_counts(7, last) == {"rows_inserted": 0, "rows_updated": 0, "rows_deleted": 0}
    assert merge_counts(7, {"version": 7, "operationMetrics": {"numFiles": "1"}}) == {"rows_inserted": 0, "rows_updated": 0, "rows_deleted": 0}
    assert merge_counts(6, last) == {"rows_inserted": 3, "rows_updated": 1, "rows_deleted": 2}


def test_the_latest_row_of_a_key_wins(load):
    assert counts(load([(1, "old", 1), (1, "new", 2)], "id int, v string, at int")) == (1, 0, 1)
    assert load.rows("v") == [("new",)]


def test_full_load_removes_deleted_rows(load):
    load([(1, "a"), (2, "b")], "id int, v string", FULL)
    assert load([(2, "b"), (3, "c")], "id int, v string", FULL)["rows_deleted"] == 1
    assert load.rows("id") == [(2,), (3,)]


def test_an_empty_full_load_keeps_the_table(load):
    load([(1, "a")], "id int, v string", FULL)
    with pytest.raises(LoadError, match="empty"):
        load([], "id int, v string", FULL)
    assert load.rows("id") == [(1,)]


def test_a_new_column_is_added_and_old_rows_are_not_rewritten(load):
    load([(1, "a", 1), (2, "b", 1)], "id int, v string, at int")
    result = load([(1, "a", 1, None), (2, "b", 1, "x")], "id int, v string, at int, extra string")
    assert result["new_columns"] == "extra" and counts(result) == (0, 1, 0)
    assert load.rows("id", "extra") == [(1, None), (2, "x")]


@pytest.mark.parametrize("schema, row, message", [
    ("id int, at int", (1, 2), "column gone from the source: v"),
    ("id int, v int, at int", (1, 5, 2), "another type: v"),
    ("v string, at int", ("a", 2), "key column missing"),
    ("id int, v string, at int", (None, "a", 2), "empty value in key"),
])
def test_broken_sources_are_refused(load, schema, row, message):
    load([(1, "a", 1)], "id int, v string, at int")
    with pytest.raises(LoadError, match=message):
        load([row], schema)
    assert load.rows("id", "v") == [(1, "a")]


def test_a_new_column_can_be_refused(load):
    load([(1, "a", 1)], "id int, v string, at int")
    with pytest.raises(LoadError, match="new column"):
        load([(1, "a", 1, "x")], "id int, v string, at int, extra string", {**STEP, "on_new_column": "fail"})


def test_each_csv_file_keeps_its_own_header(spark, tmp_path):
    for day, text in (("d1", "id,city\n1,Leeds\n"), ("d2", "id,tier,city\n2,Gold,York\n")):
        (tmp_path / day).mkdir()
        (tmp_path / day / "c.csv").write_text(text)
    rows = read_csv_files(spark, [str(tmp_path / d / "c.csv") for d in ("d1", "d2")])
    assert sorted((r.id, r.city, r.tier, r._source_file) for r in rows.collect()) == [
        ("1", "Leeds", None, "d1/c.csv"), ("2", "York", "Gold", "d2/c.csv")]
