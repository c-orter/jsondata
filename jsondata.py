"""Read-only queries over very large ndjson files: dask.bag streams, jmespath reads, pandas
does everything else. See DESIGN.md."""

import functools
import re

import dask.bag as db
import jmespath
import pandas as pd
import ujson

__all__ = ["read", "Frame"]

# Skip quoted literals; backtick a bare number/null/true/false right after a comparison.
_LITERAL = re.compile(r"""('(?:\\.|[^'])*'|`(?:\\.|[^`])*`|"(?:\\.|[^"])*")"""
                      r"""|((?:[=!<>]=|[<>])\s*)(-?\d+(?:\.\d+)?(?:[eE][-+]?\d+)?|null|true|false)\b""")


def _compile(expr):
    return jmespath.compile(_LITERAL.sub(lambda m: m.group(1) or f"{m.group(2)}`{m.group(3)}`", expr))


def _call(rec, src, fn):
    try:
        return fn(rec)
    except Exception as e:
        # cause in the text too: __cause__ is lost when a worker process pickles the error back
        preview = ujson.dumps(rec, ensure_ascii=False, default=str)[:200]
        raise ValueError(f"{src} failed ({type(e).__name__}: {e}) on record: {preview}") from e


def _loads(line):
    try:
        return ujson.loads(line)
    except ValueError as e:
        raise ValueError(f"bad ndjson line: {line[:200]}") from e


def _matches(expr, rec):
    v = expr.search(rec)  # jmespath truthiness: 0 is true
    return not (v is None or v is False or v in ("", [], {}))


def _columns(cols, rec):
    return {name: _call(rec, src, expr.search) for name, src, expr in cols}


def _keys(node, path):
    """Path AST -> keys: "a.b[0]" -> ["a", "b", 0]."""
    t, ch = node["type"], node["children"]
    if t == "field":
        return [node["value"]]
    if t == "subexpression":
        return [k for c in ch for k in _keys(c, path)]
    if t == "index_expression" and all(c["type"] == "index" for c in ch[1:]):
        return _keys(ch[0], path) + [c["value"] for c in ch[1:]]
    raise ValueError(f"can't explode {path!r}: use fields and [n] indexes only")


def _set(obj, keys, value):
    """Copy of obj with value at keys; only the containers along the path are copied."""
    key, *rest = keys
    new = _set(obj[key], rest, value) if rest else value
    if isinstance(obj, dict):
        return {**obj, key: new}
    out = list(obj)
    out[key] = new
    return out


def _explode(keys, expr, kv, rec):
    v = expr.search(rec)
    if isinstance(v, dict):
        if not kv:
            raise ValueError("can't explode an object without kv=True")
        v = [v]
    if not isinstance(v, list):
        return [rec]  # missing or scalar: unchanged, as in pandas
    if kv:
        v = [{"key": k, "value": x} for d in v for k, x in d.items()]
    return [_set(rec, keys, el) for el in v or [None]]


def _freeze(v):
    # Tuple-wrapped so a list can't collide with a string that spells the same JSON.
    return v if isinstance(v, (str, int, float, bool, type(None))) else (ujson.dumps(v, sort_keys=True),)


def read(path, blocksize="16MiB", **kwargs):  # measured fastest: enough partitions for 16 cores at 1 GB
    """Lazy Frame over ndjson. Blank lines are skipped; other bad lines raise ValueError."""
    return Frame(db.read_text(path, blocksize=blocksize, **kwargs).filter(str.strip).map(_loads))


class Frame:
    def __init__(self, bag):
        self.bag = bag

    def query(self, expr):
        fn = functools.partial(_matches, _compile(expr))
        return Frame(self.bag.filter(functools.partial(_call, src=f"query({expr!r})", fn=fn)))

    def explode(self, path, kv=False):
        expr = _compile(path)
        fn = functools.partial(_explode, _keys(expr.parsed, path), expr, kv)
        return Frame(self.bag.map(functools.partial(_call, src=f"explode({path!r})", fn=fn)).flatten())

    def select(self, expr=None, /, **columns):
        if (expr is None) == (not columns):
            raise TypeError("select takes one expression or keyword columns, not both or neither")
        if expr is not None:
            return Frame(self.bag.map(functools.partial(_call, src=f"select({expr!r})", fn=_compile(expr).search)))
        cols = [(k, f"select({k}={v!r})", _compile(v)) for k, v in columns.items()]
        return Frame(self.bag.map(functools.partial(_columns, cols)))

    def to_pandas(self, **columns):
        return pd.DataFrame(self.select(**columns).compute(), columns=list(columns))

    def unique(self):
        return Frame(self.bag.distinct(key=_freeze))

    def __getattr__(self, name):  # everything else (map, flatten, take, ...) is the dask Bag's
        if name == "bag":  # not set yet (unpickling): without this, infinite recursion
            raise AttributeError(name)
        attr = getattr(self.bag, name)
        if not callable(attr) or name.startswith("__"):
            return attr  # dunders unwrapped: dask.compute compares __dask_scheduler__ by identity

        @functools.wraps(attr)
        def passthrough(*args, **kwargs):
            out = attr(*args, **kwargs)
            return Frame(out) if isinstance(out, db.Bag) else out
        return passthrough
