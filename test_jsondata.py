"""Plain-assert tests. Run: python test_jsondata.py  (or pytest)."""

import os
import pickle
import tempfile

import cloudpickle
import dask
import dask.bag as db

import jsondata as jd
from jsondata import _compile


def F(*recs):
    return jd.Frame(db.from_sequence(recs, npartitions=1))


def raises(exc, fn, match=""):
    try:
        fn()
    except exc as e:
        assert match in str(e), f"{match!r} not in {e!r}"
        return e
    raise AssertionError(f"{exc.__name__} not raised")


def test_literals():
    cases = {
        "qty > 10": "qty > `10`",
        "x != null": "x != `null`",
        "a>=1.5e3 && b == true": "a>=`1.5e3` && b == `true`",
        "a[-1] < -2": "a[-1] < `-2`",
        "x == null_count": "x == null_count",
        "x > `10`": "x > `10`",
        "a == '> 10' && b == \"> 1\" && c == `\"> 1\"`": "a == '> 10' && b == \"> 1\" && c == `\"> 1\"`",
        r"a == 'x\' > 1'": r"a == 'x\' > 1'",
    }
    for src, want in cases.items():
        assert _compile(src).expression == want, src


def test_query():
    recs = [{"n": 0}, {"n": None}, {"n": ""}, {"n": []}, {"n": 5}, {}]
    assert F(*recs).query("n").compute() == [{"n": 0}, {"n": 5}]                    # 0 is true
    assert F(*recs).query("n != null").compute() == [{"n": 0}, {"n": ""}, {"n": []}, {"n": 5}]
    assert F({"n": 0}, {"n": None}, {"n": 5}, {}).query("n > 1").compute() == [{"n": 5}]
    raises(Exception, lambda: F({}).query("a >"))                          # syntax error at call time


def test_explode():
    r = {"id": 1, "xs": [{"v": 1}, {"v": 2}]}
    assert F(r).explode("xs").compute() == [{"id": 1, "xs": {"v": 1}}, {"id": 1, "xs": {"v": 2}}]
    assert r["xs"] == [{"v": 1}, {"v": 2}], "input record mutated"
    assert F({"id": 1, "xs": []}).explode("xs").compute() == [{"id": 1, "xs": None}]
    assert F({"id": 1}, {"xs": 3}, [1]).explode("xs").compute() == [{"id": 1}, {"xs": 3}, [1]]  # unchanged
    raises(ValueError, lambda: F({"xs": {"a": 1}}).explode("xs").compute(), "without kv=True")
    kv = [{"key": "A", "value": {"x": 1}}, {"key": "B", "value": 2}]
    assert [r["xs"] for r in F({"xs": [{"A": {"x": 1}}, {"B": 2}]}).explode("xs", kv=True).compute()] == kv
    assert [r["xs"] for r in F({"xs": {"A": {"x": 1}, "B": 2}}).explode("xs", kv=True).compute()] == kv
    nested = {"s": [{"j": [1, 2], "k": {"big": 1}}, {"j": [3]}]}
    out = F(nested).explode("s").explode("s.j").compute()
    assert [r["s"]["j"] for r in out] == [1, 2, 3]
    assert out[0]["s"]["k"] is nested["s"][0]["k"]                        # untouched subtrees shared
    assert F({"a": [[1, 2]]}).explode("a[-1]").compute() == [{"a": [1]}, {"a": [2]}]
    for bad in ("a[*]", "a[0:2]", "a[]", "a | b", "length(a)", "{x: a}", "@"):
        raises(ValueError, lambda: F({}).explode(bad), "can't explode")


def test_select_to_pandas():
    raises(TypeError, lambda: F({}).select())
    raises(TypeError, lambda: F({}).select("a", b="b"))
    recs = [{"a": 1}, {"a": 2.5, "b": "x"}, {"b": None}]
    df = F(*recs).to_pandas(b="b", a="a")
    assert list(df.columns) == ["b", "a"]
    assert df.a.dtype == "float64" and df.a.isna().tolist() == [False, False, True]
    assert df.b.tolist() == [None, "x", None]
    empty = F(*recs).query("a > 100").to_pandas(a="a", b="b")
    assert list(empty.columns) == ["a", "b"] and len(empty) == 0
    assert F({"a": 1}).to_pandas(**{"x.y": "a"}).columns.tolist() == ["x.y"]


def test_errors_wrapped():
    e = raises(ValueError, lambda: F({"s": "503"}).query("s >= 500").compute(), "query('s >= 500') failed (")
    assert '"s":"503"' in str(e)
    raises(ValueError, lambda: F({}).select(x="length(nope)").compute(), "select(x='length(nope)')")


def test_unique():
    vals = [1, "1", None, [1], [1], {"a": 1, "b": 2}, {"b": 2, "a": 1}, "[1]", None]
    out = F(*vals).unique().compute()
    assert len(out) == 6 and [1] in out and {"a": 1, "b": 2} in out and "[1]" in out


def test_read_and_pickle():
    d = tempfile.mkdtemp()
    good = os.path.join(d, "good.jsonl")
    with open(good, "w") as fh:
        fh.write('{"a": 1}\n\n   \n{"a": 2}\n')
    jf = jd.read(good)
    assert jf.compute() == [{"a": 1}, {"a": 2}]
    assert jf.npartitions == 1                                            # passthrough, not callable
    assert isinstance(jf.map(dict), jd.Frame)                             # Bag results wrapped
    assert jf.__dask_scheduler__ is jf.query("a").__dask_scheduler__      # else dask.compute(jf1, jf2) fails
    unpickled = pickle.loads(cloudpickle.dumps(jf.query("a > 1")))
    assert unpickled.compute() == [{"a": 2}]
    bad = os.path.join(d, "bad.jsonl")
    with open(bad, "w") as fh:
        fh.write('{"a": 1}\n{"a": oops}\n')
    raises(ValueError, lambda: jd.read(bad).compute(), 'bad ndjson line: {"a": oops}')


def test_processes():
    # spawn workers, one dask.compute over two Frames with the default scheduler
    d = tempfile.mkdtemp()
    p = os.path.join(d, "x.jsonl")
    with open(p, "w") as fh:
        fh.writelines(f'{{"s": "v{i % 3}", "n": {i}, "xs": [1, 2]}}\n' for i in range(1000))
    jf = jd.read(p, blocksize=2000).query("n >= 10").explode("xs")
    with dask.config.set(scheduler="processes", num_workers=2):
        uniq, rows = dask.compute(jf.select("s").unique(), jf.select(n="n", x="xs"))
    assert sorted(uniq) == ["v0", "v1", "v2"]
    assert len(rows) == 1980 and rows[:2] == [{"n": 10, "x": 1}, {"n": 10, "x": 2}] and jf.npartitions > 1


if __name__ == "__main__":  # required: dask starts worker processes with spawn
    with dask.config.set(scheduler="sync"):
        for name, test in list(globals().items()):
            if name.startswith("test_") and name != "test_processes":
                test()
                print("ok", name)
    test_processes()
    print("ok test_processes")
