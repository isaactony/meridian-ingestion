import json
import re

import pytest
from conftest import ROOT
from erp import TABLES, generate

from deploy import batches, notebook, render

PIPELINE = (ROOT / "pipelines/pl_ingest.json").read_text()


def activities(node):
    if isinstance(node, dict):
        if "type" in node and "dependsOn" in node:
            yield node
        for value in node.values():
            yield from activities(value)
    elif isinstance(node, list):
        for value in node:
            yield from activities(value)


def test_the_pipeline_names_no_source():
    names = re.findall(r"^    \('(\w+)'", (ROOT / "sql/sources.sql").read_text(), re.M)
    assert len(names) == 10 and not [n for n in names if n in PIPELINE]


def test_the_pipeline_has_no_ids():
    assert not re.search(r"[0-9a-f]{8}-[0-9a-f]{4}-", PIPELINE)


def test_every_copy_logs_its_failure():
    found = list(activities(json.loads(PIPELINE)))
    copies = {a["name"] for a in found if a["name"] in ("Copy table", "Copy files", "Fetch document")}
    logged = {d["activity"] for a in found for d in a["dependsOn"] if d["dependencyConditions"] == ["Failed"]}
    assert len(copies) == 3 and copies == logged


def test_dependencies_exist():
    found = list(activities(json.loads(PIPELINE)))
    assert {d["activity"] for a in found for d in a["dependsOn"]} <= {a["name"] for a in found}


def test_render_refuses_a_forgotten_placeholder():
    assert render("{{A}}", {"A": "x"}) == "x"
    with pytest.raises(ValueError, match="B_ID"):
        render("{{B_ID}}", {})


def test_batches_split_on_go():
    assert batches("a\nGO\nb\n") == ["a", "b"]


def test_log_only_ever_gets_new_rows():
    code = PIPELINE + (ROOT / "notebooks/apply_all.py").read_text() + (ROOT / "sql/control.sql").read_text()
    assert not re.search(r"UPDATE\s+ctl\.|MERGE\s+(INTO\s+)?ctl\.|DELETE\s+FROM\s+ctl\.", code, re.I)


def test_notebooks_compile():
    for name in ("apply_all", "fetch_http"):
        text = (ROOT / f"notebooks/{name}.py").read_text()
        compile(text, name, "exec")
        assert json.loads(notebook([text], ["run_id"]))["cells"][0]["metadata"]["tags"] == ["parameters"]


def test_generated_data_is_stable_and_fits_the_tables():
    args = (ROOT / "sources/products.csv").read_text(), (ROOT / "sources/stores.csv").read_text()
    first = generate(*args, movements=500, orders=50)
    assert first == generate(*args, movements=500, orders=50) and set(first) == set(TABLES)
    for table, keys in (("products", 1), ("purchase_orders", 1), ("purchase_order_lines", 2), ("stock_movements", 1)):
        assert len({r[:keys] for r in first[table]}) == len(first[table])
    assert all(re.fullmatch(r"\d+(\.\d+)?", value) for row in first["products"] for value in row[4:6])
