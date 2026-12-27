"""Build the two Fabric notebooks. Run it after each code change."""

import json
from pathlib import Path

ROOT = Path(__file__).parent

MAIN_INTRO = """# Run notebooks in parallel

Use a **PySpark** notebook. Import `load_table.ipynb` into the same workspace and attach a default Lakehouse to this notebook. Then run all cells.

The demo creates or replaces six tables with the prefix `demo_`."""

MAIN_STEPS = """def load(table, after=()):
    return step(table, "load_table", after=after, args={"table_name": table})


reference_tables = ["customers", "products", "stores", "currencies"]
steps = [load(table) for table in reference_tables]
steps.append(load("sales", after=reference_tables))
steps.append(load("summary", after=["sales"]))"""

MAIN_RUN = """import notebookutils

rows = run_plan(build_plan(steps, concurrency=4), notebookutils.notebook)
print(format_rows(rows))
raise_on_failure(rows)"""

MAIN_COMPARE = """# Optional: compare one at a time with four at a time on your capacity.
# Run this cell more than once, because times change between runs.
import time

for concurrency in (1, 4):
    start = time.perf_counter()
    raise_on_failure(run_plan(build_plan(steps, concurrency=concurrency), notebookutils.notebook))
    print(f"concurrency={concurrency}: {time.perf_counter() - start:.0f} s")"""

LOAD_INTRO = """# Load one demo table

The main notebook runs this notebook once per table and passes `table_name`. Do not attach a Lakehouse here. The notebook uses the one from the main notebook.

The next cell must be marked as the parameters cell."""

LOAD_PARAMETERS = 'table_name = ""'

LOAD_TABLE = '''QUERIES = {
    "customers": """
        SELECT id AS customer_id, concat('Customer ', id) AS customer_name
        FROM range(1, 101)""",
    "products": """
        SELECT id AS product_id, concat('Product ', id) AS product_name,
               CAST(5 + id * 1.5 AS DECIMAL(10, 2)) AS price
        FROM range(1, 51)""",
    "stores": """
        SELECT id AS store_id,
               element_at(array('EUR', 'PLN', 'USD'), CAST(id % 3 + 1 AS INT)) AS currency_code
        FROM range(1, 11)""",
    "currencies": """
        SELECT currency_code, CAST(rate_to_eur AS DECIMAL(10, 4)) AS rate_to_eur
        FROM VALUES ('EUR', 1.0), ('PLN', 0.25), ('USD', 0.9) AS t(currency_code, rate_to_eur)""",
    "sales": """
        SELECT r.id AS sale_id, c.customer_id, p.product_id, s.store_id,
               r.id % 5 + 1 AS quantity,
               CAST((r.id % 5 + 1) * p.price * x.rate_to_eur AS DECIMAL(18, 2)) AS amount_eur
        FROM range(1, 10001) AS r
        JOIN demo_customers AS c ON c.customer_id = r.id % 100 + 1
        JOIN demo_products AS p ON p.product_id = r.id % 50 + 1
        JOIN demo_stores AS s ON s.store_id = r.id % 10 + 1
        JOIN demo_currencies AS x ON x.currency_code = s.currency_code""",
    "summary": """
        SELECT store_id, count(*) AS sale_count, sum(amount_eur) AS amount_eur
        FROM demo_sales
        GROUP BY store_id""",
}

# An empty name means that the parameters cell is not marked. Stop before any write.
if table_name not in QUERIES:
    raise ValueError(f"Unknown table_name {table_name!r}. Use one of: {', '.join(QUERIES)}.")

target = f"demo_{table_name}"
spark.sql(QUERIES[table_name]).write.mode("overwrite").option(
    "overwriteSchema", "true"
).saveAsTable(target)
row_count = spark.table(target).count()'''

LOAD_EXIT = """import notebookutils

notebookutils.notebook.exit(f"{row_count} rows")"""


def cell(kind, source, **metadata):
    result = {"cell_type": kind, "metadata": metadata, "source": source.splitlines(keepends=True)}
    if kind == "code":
        result.update(execution_count=None, outputs=[])
    return result


def notebook(*cells):
    content = {
        "cells": list(cells),
        "metadata": {
            "kernel_info": {"name": "synapse_pyspark"},
            "kernelspec": {
                "display_name": "Synapse PySpark",
                "language": "Python",
                "name": "synapse_pyspark",
            },
            "language_info": {"name": "python"},
        },
        "nbformat": 4,
        "nbformat_minor": 2,
    }
    return json.dumps(content, indent=1, ensure_ascii=False) + "\n"


def build():
    helpers = (ROOT / "parallel_notebooks.py").read_text(encoding="utf-8").rstrip()
    return {
        "run_in_parallel.ipynb": notebook(
            cell("markdown", MAIN_INTRO),
            *(cell("code", s) for s in (helpers, MAIN_STEPS, MAIN_RUN, MAIN_COMPARE)),
        ),
        "load_table.ipynb": notebook(
            cell("markdown", LOAD_INTRO),
            cell("code", LOAD_PARAMETERS, tags=["parameters"]),
            cell("code", LOAD_TABLE),
            cell("code", LOAD_EXIT),
        ),
    }


if __name__ == "__main__":
    for name, content in build().items():
        (ROOT / name).write_text(content, encoding="utf-8", newline="\n")
