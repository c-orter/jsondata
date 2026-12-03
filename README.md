# jsondata

Query very large (1–10 GB) ndjson/jsonl files of deeply nested, inconsistent records, then hand
off to pandas. About 100 lines on top of `dask.bag` (streaming, all cores), `jmespath` (paths and
filters) and `ujson` (parsing).

```python
import jsondata as jd
import plotly.express as px

if __name__ == "__main__":  # required: dask starts worker processes with spawn
    jf = (jd.read("runs.jsonl")
          .query("branch == 'main'")
          .explode("stages")
          .explode("stages.jobs"))
    df = jf.to_pandas(run="run_id", stage="stages.name", job="stages.jobs.name",
                      team="labels[*].team | [0]")
    df["lane"] = df.run + " · " + df.stage + "/" + df.job      # plain pandas from here
    px.histogram(df, x="team").show()
```

The pattern is always `read -> query -> explode -> to_pandas(column=path, ...) -> pandas`.

- `query(expr)`: keep records where a jmespath expression is true. Bare literals work after a
  comparison: `qty > 10`, `x != null`.
- `explode(path, kv=False)`: one record per array element, with all parent data kept;
  `kv=True` turns `[{"A": ...}, {"B": ...}]` or an object into `{"key", "value"}` records.
- `to_pandas(**columns)`: one DataFrame column per `column="jmespath path"`.
- `select(...)`, `unique()`, and every other `dask.bag` method (`map`, `flatten`, `take`,
  `to_textfiles`, …) are also available on the frame.

The JSON side is read-only: compute new values in pandas, and write output with
`df.to_json(path, orient="records", lines=True)`.

## Requirements

Python 3.11 with dask 2023.6, jmespath 0.10, ujson 5.4, pandas 1.5 (plotly 5.9 for the
examples): the versions in Anaconda 2023.07, listed in [packages.md](packages.md).
`jsondata.py` is a single module; copy it or put it on your path.

## Performance

On a 16-core machine, 1 GB of nested CI records: parse in 2.4 s, and query + three explodes +
a 15-column `to_pandas` (355k rows) in 6.3 s. Details in [DESIGN.md](DESIGN.md#performance-notes).
Generate the benchmark data with `python gen_runs.py` (writes `data/runs.jsonl`, ~35 s).

## More

- [DESIGN.md](DESIGN.md): semantics, gotchas, cookbook, and the decisions behind them
- [examples.py](examples.py): six workflows (access logs, errors, traces, revenue, sensors,
  logins), each ending in a plotly figure: `python examples.py access_latency logs.jsonl`
- [timeline_example.py](timeline_example.py): a faceted CI timeline with a step-by-step
  walkthrough of every record transformation: `python timeline_example.py runs.jsonl`
- Tests: `python test_jsondata.py` (or `pytest`)
