import json
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).parents[1]
sys.path.insert(0, str(ROOT))

import build_notebooks
from parallel_notebooks import build_plan, raise_on_failure, run_plan, step


class FakeNotebook:
    """Stands in for notebookutils.notebook, which exists only in Fabric."""

    def __init__(self, results=None, error=None, valid=True):
        self.results, self.error, self.valid = results, error, valid
        self.plans = []

    def validateDAG(self, plan):
        return self.valid

    def runMultiple(self, plan, config):
        self.plans.append(plan)
        if self.error:
            raise self.error
        return self.results


class RunMultipleFailed(Exception):
    def __init__(self, result):
        super().__init__("One or more activities failed")
        self.result = result


def ok(value=""):
    return {"exitVal": value, "exception": None}


def code_cells(name):
    cells = json.loads((ROOT / name).read_text(encoding="utf-8"))["cells"]
    return ["".join(c["source"]) for c in cells if c["cell_type"] == "code"]


PLAN = build_plan([step("a", "nb"), step("b", "nb", after=["a"])])


def test_plan_uses_the_field_names_from_the_documentation():
    plan = build_plan(
        [step("a", "nb", args={"x": 1}, cell_timeout=60, retry=2), step("b", "nb", after=["a"])],
        concurrency=2,
        timeout=100,
    )
    assert plan == {
        "activities": [
            {"name": "a", "path": "nb", "args": {"x": 1}, "dependencies": [],
             "timeoutPerCellInSeconds": 60, "retry": 2},
            {"name": "b", "path": "nb", "args": {}, "dependencies": ["a"],
             "timeoutPerCellInSeconds": 300, "retry": 0},
        ],
        "concurrency": 2,
        "timeoutInSeconds": 100,
    }


def test_misspelled_option_fails():
    with pytest.raises(TypeError):
        step("a", "nb", aftr=["b"])


def test_all_steps_succeed():
    rows = run_plan(PLAN, FakeNotebook({"a": ok("5 rows"), "b": ok()}))
    assert [r["status"] for r in rows] == ["ok", "ok"]
    assert rows[0]["details"] == "5 rows"
    raise_on_failure(rows)


def test_failed_step_is_reported_with_its_reason():
    error = RunMultipleFailed({"a": {"exitVal": "", "exception": ValueError("bad data")}})
    rows = run_plan(PLAN, FakeNotebook(error=error))
    assert [r["status"] for r in rows] == ["failed", "no result"]
    assert rows[0]["details"] == "bad data"
    with pytest.raises(RuntimeError, match="a, b"):
        raise_on_failure(rows)


def test_error_without_results_is_not_hidden():
    with pytest.raises(ConnectionError):
        run_plan(PLAN, FakeNotebook(error=ConnectionError("session lost")))


def test_invalid_plan_does_not_run():
    fake = FakeNotebook(valid=False)
    with pytest.raises(ValueError):
        run_plan(PLAN, fake)
    assert fake.plans == []


def test_demo_plan_order():
    scope = {}
    helpers, steps = code_cells("run_in_parallel.ipynb")[:2]
    exec(helpers, scope)
    exec(steps, scope)
    order = {s["name"]: s["dependencies"] for s in scope["steps"]}
    reference = ["customers", "products", "stores", "currencies"]
    assert order == {**{t: [] for t in reference}, "sales": reference, "summary": ["sales"]}
    assert all(s["args"] == {"table_name": s["name"]} for s in scope["steps"])


def test_load_table_stops_without_a_parameter():
    parameters, load = code_cells("load_table.ipynb")[:2]
    scope = {}
    exec(parameters, scope)
    with pytest.raises(ValueError, match="Unknown table_name"):
        exec(load, scope)


def test_demo_queries_run_in_spark(monkeypatch):
    pytest.importorskip("pyspark", reason="optional: needs pyspark and Java")
    from pyspark.sql import SparkSession
    from pyspark.sql.readwriter import DataFrameWriter

    # A view replaces the Delta table, so the test needs no Lakehouse.
    monkeypatch.setattr(
        DataFrameWriter, "saveAsTable", lambda self, name: self._df.createOrReplaceTempView(name)
    )
    spark = SparkSession.builder.master("local[2]").config("spark.ui.enabled", "false").getOrCreate()
    load = code_cells("load_table.ipynb")[1]
    counts = {}
    try:
        for table in ("customers", "products", "stores", "currencies", "sales", "summary"):
            scope = {"spark": spark, "table_name": table}
            exec(load, scope)
            counts[table] = scope["row_count"]
        totals = spark.sql("SELECT sum(sale_count), sum(amount_eur) FROM demo_summary").first()
        sales = spark.sql("SELECT count(amount_eur), sum(amount_eur) FROM demo_sales").first()
    finally:
        spark.stop()
    assert counts == {"customers": 100, "products": 50, "stores": 10, "currencies": 3,
                      "sales": 10000, "summary": 10}
    assert tuple(totals) == tuple(sales)


def test_notebooks_match_the_code():
    for name, content in build_notebooks.build().items():
        assert (ROOT / name).read_text(encoding="utf-8") == content
