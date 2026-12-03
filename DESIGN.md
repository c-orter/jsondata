# jsondata design

A small Python library for querying very large (1–10 GB) ndjson/jsonl files with deeply
nested, unstructured records.

**Target:** x86-64 Linux, Python 3.11. Only the packages in `packages.md` (Anaconda 2023.07).

## Core decision: read-only, no custom engine

`dask.bag` already streams a large text file in byte-range chunks across all cores without
loading it into memory, and provides `filter`, `map`, `flatten`, `distinct` and
`to_textfiles`. jmespath already reads nested data. pandas already does everything once the
data is a table. jsondata only adds what those lack:

- explode with parent data carried along
- projecting nested records into pandas columns (`to_pandas(col=path, ...)`)
- bare literals in comparisons (`qty > 10`) and errors that name the failing record
- a `unique` that doesn't crash on unstructured values
- a thin chainable `Frame`

**The JSON side is read-only.** jsondata never computes or writes values into records. New
values (arithmetic, concatenation, timestamps, defaults, lookups) are computed in pandas after
`to_pandas`, and written out with pandas.

## The happy path: jsondata stops at the table

Most users know pandas, so jsondata does only what pandas can't (stream gigabytes of nested,
inconsistent records) and hands off as soon as the data is flat:

```
read -> query -> explode -> to_pandas(col=path, ...) -> plain pandas
```

jmespath appears only as path strings: filter conditions and column paths. Method names
follow pandas where the concept matches (`query`, `explode`, `unique`, `map`).

The ceiling: `to_pandas` needs the projected rows to fit in memory. A 10 GB nested file
projected to ~10 columns usually does. When it doesn't, narrow with `query` first;
per-partition aggregation is out of scope until a real dataset needs it.

Rejected alternatives:

- **pyarrow / `pd.read_json`:** both need a consistent schema and load everything into memory.
- **JSONPath:** no JSONPath library is in the allowed packages. jmespath is, and it covers
  filters and functions too.
- **A pandas lookalike (`jf["a"] * jf["b"]`, `jf.col`, lazy Series):** that is rebuilding
  `dask.dataframe`, badly. Real pandas after `to_pandas` gives the familiar syntax for free.
- **`pd.json_normalize(record_path=..., meta=...)`:** the pandas-native explode, but it drops
  parents whose array is empty or missing, and needs every level spelled out up front.
- **Writing into records (`assign` with `$`/`@` paths, arithmetic and user functions inside
  jmespath):** built and then cut. It was about a third of the code and a second way to compute
  values. pandas does it with syntax everyone knows; for the rare rewrite of whole records,
  `map` with a plain Python function is clearer.
- **`bag.to_dataframe()`:** it infers column types from the first record only. That silently
  truncates later floats to ints, crashes on later `None` or string values, and crashes when
  the first partition is empty. It also imports `dask.dataframe`, which fails on
  Python ≥ 3.11.9 with dask 2023.6.0.

## Dependencies

| package | version | used for |
|---|---|---|
| dask | 2023.6.0 | streaming, parallelism, terminal ops (`dask.bag` only; never `dask.dataframe`) |
| jmespath | 0.10.0 | every query and path |
| ujson | 5.4.0 | line parsing (~1.5× faster than stdlib `json` on a ~1 KB record) |
| pandas | 1.5.3 | `to_pandas` |
| plotly | 5.9.0 | used by callers directly; jsondata has no plotting code |

Verified against exactly these versions (Python 3.11.4, plus cloudpickle 2.2.1, numpy 1.24.3).

## API

Convention: `import jsondata as jd`, and a `Frame` variable is `jf` (as a DataFrame is `df`).

```python
import jsondata as jd, pandas as pd, plotly.express as px

if __name__ == "__main__":           # required in scripts: dask starts workers with spawn
    jf = (jd.read("events.jsonl")
      .query("user.age > 30 && tags && contains(tags, 'vip')")
      .explode("orders")
      .explode("orders.attrs", kv=True))          # [{"color": "red"}, ...] -> key/value

    df = jf.to_pandas(first="user.first", last="user.last", country="user.country",
                     price="orders.price", qty="orders.qty",
                     attr="orders.attrs.key", value="orders.attrs.value")
    df["full_name"] = df["first"] + " " + df["last"]
    df["total"] = df.price * df.qty
    px.histogram(df, x="total", color="country")
    df.to_json("out.jsonl", orient="records", lines=True)

    statuses = jd.read("events.jsonl").select("status").unique().compute()
```

### `read(path, blocksize="16MiB", **kwargs)`

Returns a `Frame` over `db.read_text(path, blocksize=blocksize, **kwargs).filter(str.strip).map(_loads)`.
`kwargs` pass through to `read_text` (e.g. `errors="replace"`, `compression=`).

### `Frame`

Every method returns a new `Frame`. Records are never modified in place.

| member | behavior |
|---|---|
| `bag` | The underlying `dask.bag.Bag`. Use it for anything dask-specific (`db.concat`, `dask.persist`, …). |
| `query(expr)` | Keeps records where `expr` is true by jmespath rules. Named after pandas `query`; pandas `where` means something else (mask to NaN, keep every row). |
| `explode(path, kv=False)` | One output record per element of the array at `path`. See "Explode". |
| `to_pandas(**columns)` | `pd.DataFrame(self.select(**columns).compute(), columns=list(columns))`. Each keyword is `column=path`. Passing `columns=` keeps the columns (and their order) even when no rows match. pandas picks column types from all values (int + `None` becomes float64). Column names that aren't identifiers: `to_pandas(**{"http.status": "..."})`. |
| `select(expr)` / `select(**columns)` | Replaces each record with `expr`'s result, or with `{column: path result}`. Exactly one form; both or neither raises `TypeError`. `select(**columns)` is the lazy form of `to_pandas`. Each column is compiled separately, so errors name the failing column. |
| `unique()` | `bag.distinct(key=_freeze)`: returns the original values, deduplicated. Unlike dask's `distinct`, it works on list and object values. |
| anything else | `__getattr__` passes the call through to `bag` and wraps any returned `Bag` in a `Frame`: `map`, `flatten`, `take`, `to_textfiles`, … `__getattr__("bag")` raises `AttributeError`; without that, unpickling a `Frame` recurses forever. Dunder names such as `__dask_graph__` pass through **unwrapped**, so `dask.compute(frame, ...)` works: dask compares `__dask_scheduler__` by identity, and a fresh wrapper per Frame makes `dask.compute(jf1, jf2)` fail with "differing default schedulers". |

`_freeze(v)` returns `v` for `str`, `int`, `float`, `bool` and `None`. Otherwise it returns
`(ujson.dumps(v, sort_keys=True),)`; the tuple keeps `[1]` distinct from the string `"[1]"`.

## Semantics

### Expressions

- Every expression argument is a jmespath string, evaluated against the whole record. Inside
  filters and projections (`tags[?@ != 'x']`), `@` is the element being filtered.
- Constants are jmespath literals: `'text'`, `` `30` ``, `` `{"a": 1}` ``. Right after a
  comparison operator, a bare number, `null`, `true` or `false` is also a literal (`qty > 10`,
  `x != null`); see "Bare literals".
- Expressions are compiled (`jmespath.compile`) **when the method is called**, so syntax errors
  surface immediately rather than at compute time. The compiled `ParsedResult` (and its bound
  `.search`) pickles, so it is what ships to workers.
- **Truthiness** (`query`) follows jmespath rules, never Python `bool()`: `null`, `false`,
  `""`, `[]` and `{}` are false; **`0` is true**.
- **Evaluation errors** (jmespath type and arity errors) are re-raised as
  `ValueError("<method>(<expr>) failed (<ErrorType>: <message>) on record: <first 200 chars of the record as JSON>")`
  chained from the original error. The cause is in the text as well because `__cause__` is
  lost when a worker process pickles the exception back. In mixed data a single `"503"` where
  a number was expected would otherwise stop a 10 GB job with a bare `TypeError`.

### Bare literals

Before compiling, one regex pass over the expression, skipping everything inside `'...'`,
`` `...` `` and `"..."`: a bare number, `null`, `true` or `false` right after `==`, `!=`, `<`,
`<=`, `>` or `>=` gets backticks. `qty > 10` becomes ``qty > `10` ``, which is what a pandas
`query` user writes.

```python
_LITERAL = re.compile(r"""('(?:\\.|[^'])*'|`(?:\\.|[^`])*`|"(?:\\.|[^"])*")"""
                      r"""|((?:[=!<>]=|[<>])\s*)(-?\d+(?:\.\d+)?(?:[eE][-+]?\d+)?|null|true|false)\b""")
expr = _LITERAL.sub(lambda m: m.group(1) or f"{m.group(2)}`{m.group(3)}`", expr)
```

- Bare numbers after a comparison are a `ParseError` in jmespath 0.10.0, so that part changes
  no expression that worked before.
- Bare `null`/`true`/`false` there are valid jmespath *field names*, so the rewrite does change
  meaning: `x != null` used to compare against a field called "null" and silently pass. Nobody
  means that. A field really named `null` can still be reached with `"null"`.
- Only the right-hand side is rewritten: `10 < x` stays a syntax error. Write `x > 10`.
- `x == null_count` is left alone (`\b`). Numbers in `a[-1]` and function arguments still need
  backticks.
- The regex is correct for escaped quotes inside literals and has no catastrophic
  backtracking.

### Explode

- The record keeps its shape, and the array at `path` is replaced by one element per output
  record. All parent data comes along without naming it. Explode nested arrays by chaining:
  `.explode("orders").explode("orders.items")`.
- `path` is fields and `[n]` indexes only (`a.b[0].c`, negative indexes allowed). Anything else
  (projections, slices, `[]`, functions, pipes) raises `ValueError` at call time. The keys come
  from walking `jmespath.compile(path).parsed`: `field`, n-ary `subexpression`, and
  `index_expression` whose children after the first are all `index`.
- An empty array keeps one record with `None` at `path` (as in pandas). Filter afterwards with
  `query("path != null")` if needed.
- A missing path, a `null`, a scalar, or a record that isn't an object leaves the record
  unchanged (as in pandas). Reading `path` from it still gives `None` or the scalar.
- An object at `path` raises unless `kv=True`.
- `kv=True`: each `(key, value)` item becomes `{"key": k, "value": v}`. This handles both a
  list of single-key objects (`[{"A": ...}, {"B": ...}]`, one record per key) and a plain
  object (one record per item).
- **Copy-on-write:** each output record copies only the containers along `path`; untouched
  subtrees are shared between sibling records, which is safe because nothing mutates them.

### Bad input

- Blank or whitespace-only lines are skipped.
- Any other line that fails `ujson.loads` raises
  `ValueError("bad ndjson line: <first 200 chars>")`. dask does not track line numbers, so the
  error includes the line's text for `grep`.
- Invalid UTF-8 raises `UnicodeDecodeError` from `read_text` itself, before jsondata sees the
  line. Pass `read(path, errors="replace")` to substitute instead.

## User documentation: known gotchas

- **Scripts need `if __name__ == "__main__":`.** dask 2023.6 starts worker processes with
  `spawn`; without the guard every compute fails with
  `RuntimeError: An attempt has been made to start a new process before...`.
- **Strings use single quotes:** `status == 'failure'`. Double quotes are a field name
  (`"http.status_code"`), not a string.
- **Bare literals only work after a comparison:** `qty > 10`, `x != null`. Anywhere else,
  numbers and `null`/`true`/`false` need backticks: ``x || `[]` ``.
- **Mixed types raise:** `status >= 500` fails on a record where `status` is `"503"`.
  Prefer projecting the raw value and using `pd.to_numeric(df.status, errors="coerce")`.
  Inside jmespath: `to_number(status) >= 500`.
- **A missing path is `None`, not an error:** `to_pandas(x="a.b")` gives `None`/NaN for records
  without `a.b`. plotly express silently drops rows whose `color` value is NaN; fill or
  `astype(str)` such columns first.
- **jmespath built-ins raise on null.** `contains`, `length`, `floor`, `sum`, `sort_by` and
  others fail when a field is missing. Guard with `x && contains(x, 'y')`, or default with
  ``x || `[]` ``.
- **`||` binds tighter than `|`:** `temp || readings.t | [0]` means
  `(temp || readings.t) | [0]` and silently gives `null` when `temp` is present. Parenthesize:
  `temp || (readings.t | [0])`.
- **Projections drop nulls:** `orders[*].price` gives `[6]` for `[{"price": 6}, {}]`, so
  positions don't line up across two projections. Explode, then project one value per row.
- **`join` raises on null elements.** Use `join(',', roles[?@])`, or project the list and use
  `df.roles.str.join(",")`.
- **Exploding two sibling arrays one after the other gives their cross product.**
- **`jf.compute()` on full records pulls the whole dataset into one process.** Use
  `to_pandas` with only the columns you need.
- **Each `to_pandas` / `.compute()` reads the whole file again.** That is cheap (~2.4 s/GB on
  16 cores), so prefer one `to_pandas` with every column you need, and derive the rest in pandas
  (`df.user.nunique()` instead of a second `unique()` pass).
- **Don't batch Frames that share a parent into one `dask.compute`.** It works, but the shared
  step stops dask from fusing each chain into one task, so the multiprocessing scheduler pickles
  every parsed partition through the main process: measured 72 s against 5.2 s for two
  separate passes over 1 GB.

## User documentation: cookbook

**Rule of thumb:** project the inputs with `to_pandas`, compute in pandas.

**Timestamps, time buckets, percentiles:**

```python
df = jf.to_pandas(ts="ts", ep="req.path", lat="resp.ms", status="resp.status")
df["ts"] = pd.to_datetime(df.ts, utc=True)
df["err"] = pd.to_numeric(df.status, errors="coerce") >= 500
g = (df.groupby([df.ts.dt.floor("1min"), "ep"])
       .agg(p95=("lat", lambda s: s.quantile(.95)), err_rate=("err", "mean"))
       .reset_index())
px.line(g, x="ts", y="p95", color="ep")
```

**Schemas that vary by source:** coalesce in the path, then fix units in pandas.

```python
df = jf.to_pandas(ts="ts || timestamp || time",
                  temp="temp || readings.temperature.value || (sensors[?type == 'temp'].v | [0])",
                  unit="sensors[?type == 'temp'].unit | [0]")
fahrenheit = df.unit.eq("F")
df.loc[fahrenheit, "temp"] = (df.temp[fahrenheit] - 32) * 5 / 9
```

**Values derived from siblings:** compute in pandas after exploding.

```python
df["lane"] = df.run + " · " + df.stage + "/" + df.job                      # concat
df["duration_s"] = (df.end - df.start).dt.total_seconds()                  # arithmetic
df["n_attempts"] = df.groupby(["run", "job"]).attempt.transform("size")    # length of the
                                                                           # exploded array
```

**Lookups within a record** (a span's parent name): explode, then self-merge in pandas.

```python
df = jf.explode("spans").to_pandas(trace="trace_id", id="spans.id", parent="spans.parent",
                                   name="spans.name")
names = df[["trace", "id", "name"]].rename(columns={"id": "parent", "name": "parent_name"})
df = df.merge(names, on=["trace", "parent"], how="left")
```

**Lists of single-key objects** (`[{"A": {...}}, {"B": {...}}]`):

- one value: `attrs[*]."http.status_code" | [0]`
- one row per key: `explode("attrs", kv=True)`

**Counts and top-N:** use pandas on a projection:
`to_pandas(svc="service", err="error.type").value_counts()` and `.nlargest(10, "col")`.
dask's own `frequencies` and `topk` pass through on `Frame` but crash on list values
(unhashable) and missing values (`None < str`).

**Dedup and joins across records:** project with `to_pandas`, then `drop_duplicates` and
`merge`.

**Writing output:**

- a table: `df.to_json("out.jsonl", orient="records", lines=True)`
- whole records, rewritten by a plain function, streamed without pandas:
  ```python
  def to_celsius(r):
      r = copy.deepcopy(r)  # records are shared: exploded siblings, other results in one compute
      for s in r.get("sensors") or []:
          if s.get("unit") == "F":
              s["v"], s["unit"] = (s["v"] - 32) * 5 / 9, "C"
      return r

  jf.map(to_celsius).map(ujson.dumps).to_textfiles("out/*.jsonl")
  ```
  Never mutate a record in place without copying it first. `ujson.dumps` escapes `/` and
  non-ASCII by default; pass `ensure_ascii=False, escape_forward_slashes=False` to keep them.

## Performance notes

Measured per-record costs:

| operation | cost |
|---|---|
| `ujson.loads`, ~1 KB record | 4.7 µs (stdlib `json`: 7.1 µs) |
| one column (`ParsedResult.search`, short paths) | ~2.4 µs |
| copy-on-write explode, 3-deep path | ~1.5 µs per output record |

- Columns cost more than parsing: ~10 columns is ~25 µs per record against ~5 µs to parse.
  Project only the columns you need.
- dask.bag uses the multiprocessing scheduler by default, which avoids the GIL.

Measured end to end on 1 GB of synthetic CI runs (`gen_runs.py`: 74k runs of ~13 KB, 16 cores,
file in page cache), running `timeline_example.load()`'s pipeline:

| step | 64 MiB blocks (14 partitions) | 16 MiB blocks (59 partitions) |
|---|---|---|
| `read_text` only | 3.5 s | 1.7 s |
| read + parse | 5.8 s | 2.4 s |
| query + 3 explodes + `to_pandas` of 15 columns (355k rows) | 15.8 s | 6.3 s |

- The default `blocksize` is 16 MiB: at 64 MiB a 1 GB file has fewer partitions than cores.
  8 MiB measured no faster. 10 GB gives ~600 partitions, which is fine.
- The rest of `load()` is small: the step 7 pandas lines take 0.6 s on 355k rows, and the
  markers pass 2.7 s.
- Plotting is the limit at this scale, not jsondata: hundreds of thousands of timeline bars and
  tens of thousands of `add_vline` markers are too much for plotly. Filter or aggregate before
  plotting.
- Filtering raw text before parsing is the biggest speedup. If it turns out to be needed,
  expose a `contains=` argument on `read`.

## Out of scope (until needed)

| skipped | covered by | add when |
|---|---|---|
| Writing values into records | pandas after `to_pandas`; `map(fn)` for whole records | never, unless a rewrite can't be expressed as a plain function |
| Sorting full records out of core | `to_pandas().sort_values()` | a sorted 10 GB output file is needed |
| None-safe `frequencies` / `topk` | pandas `value_counts` / `nlargest` after `to_pandas` | the projection doesn't fit in memory |
| groupby / percentiles before pandas | `to_pandas()` then pandas `groupby` / `quantile`; `bag.foldby` | the projected table does not fit in memory |
| Dedup and joins across records | pandas `drop_duplicates` / `merge` | the projected tables do not fit in memory |
| Plot helper | `to_pandas` + `px` | never; two plain lines are clearer |
| Skipping and recording bad lines | raising on bad lines | a real file needs it; add a `jf.bad` side output of raw lines |
| `.gz` input | dask reads it on a single core (gzip can't be split) | throughput on compressed input matters |

## Layout

```
jsondata.py           # the library, ~100 non-blank lines
jsondata.pyi          # public API stub
test_jsondata.py      # plain asserts: python test_jsondata.py
examples.py           # six workflows, one plotly figure each
timeline_example.py   # CI timeline, with a step-by-step WALKTHROUGH
gen_runs.py           # synthetic ~1 GB benchmark data -> data/ (git-ignored)
```

Tests cover:

- bare literals: numbers (negative, exponent), `null`/`true`/`false`, `null_count` left alone,
  backticked and quoted literals left alone (including escaped quotes)
- `query` truthiness (`0` kept), `null` comparisons, syntax errors at call time
- explode: arrays, empty arrays, missing/scalar/non-object records unchanged, objects with and
  without `kv=True`, nested chains, negative indexes, shared subtrees, input not mutated,
  rejected path shapes
- `select(**columns)` / `to_pandas(**columns)`: column order, columns kept on zero rows,
  mixed int/float/None, missing paths as `None`, `select` with both or neither form raising
  `TypeError`
- evaluation errors wrapped with the expression and record text
- `unique` on list, object and missing values
- `read`: blank and bad lines; `__getattr__` passthrough and Bag wrapping; scheduler identity;
  `pickle.loads(cloudpickle.dumps(frame))` round-trips
- spawned worker processes, two Frames in one `dask.compute`
