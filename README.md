# fabric-parallel-notebooks

Run many Microsoft Fabric notebooks at the same time instead of one after another.

> Tested in Microsoft Fabric (trial capacity) on 28 December 2026. See [Test result](#test-result).

## The problem

A pipeline often loads many small tables one by one. Each load waits for the previous one, even when the two have nothing in common.

![Bar chart. 4 tables: 79.8 seconds one by one, 40.6 seconds in parallel. 12 tables: 221.7 seconds one by one, 100.3 seconds in parallel](docs/results.png)

*My test with independent tables. See [More tables](#more-tables) for the conditions.*

## The solution

List the notebooks, build a plan and pass it to `runMultiple`, a function that is built into Fabric:

```python
reference_tables = ["customers", "products", "stores", "currencies"]

notebooks = [
    # name, notebook, timeout per cell in seconds, tables that must load first
    ("customers", "load_table", 120, []),
    ("products", "load_table", 120, []),
    ("stores", "load_table", 120, []),
    ("currencies", "load_table", 120, []),
    ("sales", "load_table", 180, reference_tables),
]

DAG = {
    "activities": [
        {
            "name": name,
            "path": path,
            "timeoutPerCellInSeconds": timeout,
            "args": {"table_name": name},
            "retry": 1,
            "dependencies": dependencies,
        }
        for name, path, timeout, dependencies in notebooks
    ],
    "timeoutInSeconds": 600,
    "concurrency": 4,
}

notebookutils.notebook.validateDAG(DAG)
notebookutils.notebook.runMultiple(DAG, {"displayDAGViaGraphviz": False})
```

The first four tables load at the same time. `sales` starts after them, because it reads their data.

To add a table, add one line to the list. In the demo, all lines use the same notebook, `load_table`, with a different parameter. You can also give each line its own notebook.

## Try it in Fabric

1. Create an empty Lakehouse in a Fabric workspace. A trial capacity is enough.
2. Import `run_in_parallel.ipynb` and `load_table.ipynb` into the workspace. Keep the name `load_table`.
3. In `load_table`, check that the cell `table_name = ""` is marked as the parameters cell. If it is not, mark it and save.
4. Open `run_in_parallel`, attach the Lakehouse as the default and run the notebook.

You get five tables with fictional data: `demo_customers` (100 rows), `demo_products` (50), `demo_stores` (10), `demo_currencies` (3) and `demo_sales` (10,000). Existing tables with these names are replaced.

## Test result

I ran the demo in Fabric on 28 December 2026. To compare, I loaded the same five tables in the same Spark session with `concurrency` set to 1 and then to 4, three times each:

| Mode | Run 1 | Run 2 | Run 3 | Median |
|---|---|---|---|---|
| One by one (`concurrency` 1) | 97.9 s | 92.0 s | 91.9 s | 92.0 s |
| In parallel (`concurrency` 4) | 58.9 s | 61.9 s | 58.9 s | 58.9 s |

The parallel runs took about 36% less time. Row counts and content checksums of all five tables were the same in all six runs. These are very small demo tables on a trial capacity, so your result will be different.

### Larger tables

On the same day I repeated the comparison with larger synthetic tables. The plan was the same: four tables, then `sales`. A separate test notebook read the data from CSV files instead of creating it with a query. Each value is the median of three runs:

| Size | Rows in all five tables | CSV source | One by one | In parallel | Time saved |
|---|---|---|---|---|---|
| Small | 14 thousand | 0.6 MB | 88.9 s | 55.8 s | 33.1 s (37%) |
| Medium | 4 million | 254 MB | 97.8 s | 65.0 s | 32.8 s (34%) |
| Large | 16 million | 1,048 MB | 113.0 s | 79.9 s | 33.1 s (29%) |

- **Larger tables did not increase the gain.** The saving stayed at about 33 seconds, so its share of the total time became smaller.
- In each size, all six runs gave the same row counts and content checksums. The total of `sales` matched a value calculated separately from the source formulas.
- The session had one Spark executor with 8 cores. A different capacity can give a different result.

### More tables

I also compared 4 and 12 independent tables, with no `sales` table that waits for the others. Each table had 500,000 rows from a CSV file. Each value is the median of three runs:

| Tables | `concurrency` | Time | Compared with one by one |
|---|---|---|---|
| 4 | 1 | 79.8 s | |
| 4 | 4 | 40.6 s | 39.2 s less (49%) |
| 12 | 1 | 221.7 s | |
| 12 | 4 | 100.3 s | 121.4 s less (55%) |
| 12 | 12 | 88.6 s | 133.1 s less (60%) |

- **More tables increased the gain.** With three times as many tables, the saving was about three times as large.
- A higher `concurrency` had a smaller effect: 12 notebooks at a time were only about 12 seconds faster than 4, because all of them share the same compute.
- All runs gave the same row counts and content checksums.

## Settings

| Setting | Meaning |
|---|---|
| `concurrency` | How many notebooks run at the same time |
| `timeoutPerCellInSeconds` | Time limit for one cell |
| `timeoutInSeconds` | Time limit for the whole run |
| `retry` | How many times to repeat a failed notebook |
| `dependencies` | Names that must finish first. An empty list means no wait |

All settings are in the [Microsoft documentation](https://learn.microsoft.com/en-us/fabric/data-engineering/notebookutils/notebookutils-notebook-run).

## When to use it

- Many short loads that do not depend on each other, such as reference tables.

## When not to use it

- Each step needs the previous one.
- One notebook already uses the whole session. All notebooks share the same compute, so more of them can make the run slower.
- A notebook is not safe to run twice. In that case, remove `retry`.

## License

[MIT](LICENSE)
