"""Run many Fabric notebooks at the same time with notebookutils.notebook.runMultiple."""


def step(name, notebook, *, after=(), args=None, cell_timeout=300, retry=0):
    """Describe one notebook run. `after` lists the steps that must finish first."""
    return {
        "name": name,
        "path": notebook,
        "args": args or {},
        "dependencies": list(after),
        "timeoutPerCellInSeconds": cell_timeout,
        "retry": retry,
    }


def build_plan(steps, *, concurrency=4, timeout=3600):
    """Build the plan that runMultiple expects. `concurrency` limits parallel runs."""
    return {"activities": steps, "concurrency": concurrency, "timeoutInSeconds": timeout}


def run_plan(plan, notebook):
    """Check and run the plan. Return one result row per step, also after a failure.

    `notebook` is notebookutils.notebook. Tests pass a fake object.
    """
    if not notebook.validateDAG(plan):
        raise ValueError("The plan is not valid.")
    try:
        results = notebook.runMultiple(plan, {"displayDAGViaGraphviz": False})
    except Exception as error:
        # RunMultipleFailedException carries the results of all steps that ran.
        results = getattr(error, "result", None)
        if results is None:
            raise

    rows = []
    for activity in plan["activities"]:
        name = activity["name"]
        result = results.get(name)
        if result is None:
            rows.append({"step": name, "status": "no result", "details": "The step did not run."})
        elif result.get("exception"):
            rows.append({"step": name, "status": "failed", "details": str(result["exception"])})
        else:
            rows.append({"step": name, "status": "ok", "details": result.get("exitVal", "")})
    return rows


def format_rows(rows):
    lines = [f"{'STATUS':<10} {'STEP':<12} DETAILS"]
    lines += [f"{r['status']:<10} {r['step']:<12} {r['details']}" for r in rows]
    return "\n".join(lines)


def raise_on_failure(rows):
    """Make a scheduled run show as failed when a step did not succeed."""
    failed = [row["step"] for row in rows if row["status"] != "ok"]
    if failed:
        raise RuntimeError(f"Steps not completed: {', '.join(failed)}")
