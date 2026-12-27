# fabric-parallel-notebooks

Run many Microsoft Fabric notebooks at the same time instead of one after another.

> The plan, the error handling and the demo queries are tested locally. The notebooks are not yet run in Fabric by the author. If you try them there, please open an issue with the result.

## The problem

A pipeline often loads many small tables one by one. Each load waits for the previous one, even when the two have nothing in common.

Fabric has a function for this: `notebookutils.notebook.runMultiple`. It takes a plan and runs the notebooks in one Spark session. This repository adds a short way to write the plan and a clear report of what failed.

## Example

A fictional shop has six tables. Four of them are independent, so they load together. `sales` waits for all four, and `summary` waits for `sales`.

```mermaid
flowchart LR
    customers --> sales
    products --> sales
    stores --> sales
    currencies --> sales
    sales --> summary
```

```python
steps = [
    step("customers", "load_table", args={"table_name": "customers"}),
    step("products", "load_table", args={"table_name": "products"}),
    step("sales", "load_table", after=["customers", "products"], args={"table_name": "sales"}),
]
rows = run_plan(build_plan(steps, concurrency=4), notebookutils.notebook)
print(format_rows(rows))
raise_on_failure(rows)
```

All steps use the same notebook, `load_table`. Only the parameter changes.

If `products` fails, the report has this form:

```text
STATUS     STEP         DETAILS
ok         customers    100 rows
failed     products     <error message>
no result  sales        The step did not run.
```

`raise_on_failure` then stops the notebook with an error, so a scheduled run shows as failed.

## Try it in Fabric

1. Create a Lakehouse in a Fabric workspace. A trial capacity is enough. Use an empty Lakehouse, because the demo creates or replaces six tables with the prefix `demo_`.
2. Import `run_in_parallel.ipynb` and `load_table.ipynb` into the same workspace. Keep the name `load_table`.
3. Open `load_table`. Check that the cell `table_name = ""` is marked as the parameters cell. If it is not, mark it and save. Do not attach a Lakehouse to this notebook.
4. Open `run_in_parallel` and attach the Lakehouse as the default.
5. Run the cells from the top. The last cell is optional.

Expected row counts: customers 100, products 50, stores 10, currencies 3, sales 10000, summary 10.

The last cell runs the same plan with `concurrency=1` and `concurrency=4` and prints both times. This README gives no times, because the result depends on your capacity and data.

I compared these steps with the [Microsoft documentation](https://learn.microsoft.com/en-us/fabric/data-engineering/notebookutils/notebookutils-notebook-run) on 27 December 2026.

## Try it on your laptop

`runMultiple` exists only in Fabric. On a laptop you can run the tests, which replace it with a fake object:

```bash
git clone https://github.com/mcjwochna/fabric-parallel-notebooks
cd fabric-parallel-notebooks
pip install pytest
python -m pytest
```

One test runs the demo queries in Spark. It is skipped unless `pyspark` and Java are installed.

## When to use it

- Many short, independent loads, such as reference tables.
- Each notebook spends time waiting, for example for a source system.

## When not to use it

- Each step needs the previous one. There is nothing to run in parallel.
- One notebook already uses the whole session. All notebooks share the same compute, so more of them can make the run slower.
- The steps need different Spark settings or separate sessions. Use a pipeline.

## Good to know

- `concurrency` is the number of notebooks that run at the same time. Start low and measure.
- Two steps must not write to the same table at the same time.
- If a step is repeated, its notebook runs again from the start. Set `retry` only when that is safe.
- The documentation does not say what happens to steps that wait for a failed step. The report shows `no result` when Fabric returns nothing for a step.

## Files

| File | Purpose |
|---|---|
| `parallel_notebooks.py` | The code: plan, run, report |
| `run_in_parallel.ipynb` | The main notebook with the same code and the demo |
| `load_table.ipynb` | Loads one table, chosen by a parameter |
| `build_notebooks.py` | Builds both notebooks. Run it after a change |

## License

[MIT](LICENSE)
