# fabric-parallel-notebooks

Run many Microsoft Fabric notebooks at the same time instead of one after another.

> Not yet run in Fabric by the author in this form. If you try it, please open an issue with the result.

## The problem

A pipeline often loads many small tables one by one. Each load waits for the previous one, even when the two have nothing in common.

## The solution

List the notebooks, build a plan and pass it to `runMultiple`, a function that is built into Fabric:

```python
notebooks = [
    # name, notebook, timeout per cell in seconds
    ("customers", "load_table", 120),
    ("products", "load_table", 120),
    ("stores", "load_table", 120),
    ("currencies", "load_table", 120),
]

DAG = {
    "activities": [
        {
            "name": name,
            "path": path,
            "timeoutPerCellInSeconds": timeout,
            "args": {"table_name": name},
            "retry": 1,
        }
        for name, path, timeout in notebooks
    ],
    "timeoutInSeconds": 600,
    "concurrency": 4,
}

notebookutils.notebook.runMultiple(DAG, {"displayDAGViaGraphviz": False})
```

To add a table, add one line to the list. In the demo, all four lines use the same notebook, `load_table`, with a different parameter. You can also give each line its own notebook.

## Try it in Fabric

1. Create an empty Lakehouse in a Fabric workspace. A trial capacity is enough.
2. Import `run_in_parallel.ipynb` and `load_table.ipynb` into the workspace. Keep the name `load_table`.
3. In `load_table`, check that the cell `table_name = ""` is marked as the parameters cell. If it is not, mark it and save.
4. Open `run_in_parallel`, attach the Lakehouse as the default and run the notebook.

You get four tables with fictional data: `demo_customers` (100 rows), `demo_products` (50), `demo_stores` (10) and `demo_currencies` (3). Existing tables with these names are replaced.

## Settings

| Setting | Meaning |
|---|---|
| `concurrency` | How many notebooks run at the same time |
| `timeoutPerCellInSeconds` | Time limit for one cell |
| `timeoutInSeconds` | Time limit for the whole run |
| `retry` | How many times to repeat a failed notebook |
| `dependencies` | Optional list of names that must finish first |

All settings are in the [Microsoft documentation](https://learn.microsoft.com/en-us/fabric/data-engineering/notebookutils/notebookutils-notebook-run).

## When to use it

- Many short loads that do not depend on each other, such as reference tables.

## When not to use it

- Each step needs the previous one.
- One notebook already uses the whole session. All notebooks share the same compute, so more of them can make the run slower.
- A notebook is not safe to run twice. In that case, remove `retry`.

## License

[MIT](LICENSE)
