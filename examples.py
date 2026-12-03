"""Example jsondata workflows. Each function takes an ndjson path and returns a plotly figure.

Every one follows: read -> query -> explode -> to_pandas(col=path, ...) -> plain pandas.

Run one with:  python examples.py <function_name> <path.jsonl>
"""

import pandas as pd
import plotly.express as px

import jsondata as jd


def access_latency(path):
    """p95 latency per endpoint per minute.

    {"ts": "2026-11-30T12:00:01Z", "req": {"method": "GET", "path": "/api/x"},
     "resp": {"status": 200, "ms": 41.2}}
    """
    df = (jd.read(path)
          .query("req.path != '/health'")
          .to_pandas(ts="ts", ep="req.path", lat="resp.ms", status="resp.status"))
    df["ts"] = pd.to_datetime(df.ts, utc=True)
    df["err"] = pd.to_numeric(df.status, errors="coerce") >= 500   # status is sometimes "503"
    g = (df.groupby([df.ts.dt.floor("1min"), "ep"])
           .agg(p95=("lat", lambda s: s.quantile(.95)), err_rate=("err", "mean"))
           .reset_index())
    return px.line(g, x="ts", y="p95", color="ep", hover_data=["err_rate"])


def app_errors(path):
    """Errors per hour by exception type, with the first in-app stack frame.

    {"ts": "...", "level": "error", "service": "billing",
     "error": {"type": "KeyError", "stack": {"frames": [{"file": "lib/x.py", "function": "f"},
                                                       {"file": "myapp/pay.py", "function": "charge"}]}}}
    """
    df = (jd.read(path)
          .query("level == 'error'")
          .to_pandas(ts="ts", svc="service", type="error.type",
                     frame="error.stack.frames[?file && contains(file, 'myapp/')] | [0].function"))
    df["hour"] = pd.to_datetime(df.ts, utc=True).dt.floor("1h")
    g = df.groupby(["hour", "type"]).size().reset_index(name="n")
    return px.bar(g, x="hour", y="n", color="type", title=f"top frame: {df.frame.mode().iat[0]}")


def trace_spans(path):
    """Span duration by service and HTTP status, with each span's parent name.

    {"trace_id": "t1", "spans": [
        {"id": "s1", "parent": null, "name": "GET /", "service": "web", "duration_ms": 120,
         "attrs": [{"http.status_code": 200}, {"http.route": "/"}]},
        {"id": "s2", "parent": "s1", "name": "SELECT", "service": "db", "duration_ms": 30, "attrs": []}]}
    """
    df = (jd.read(path)
          .explode("spans")
          .to_pandas(trace="trace_id", id="spans.id", parent="spans.parent", name="spans.name",
                     svc="spans.service", dur="spans.duration_ms",
                     code='spans.attrs[*]."http.status_code" | [0]'))
    names = df[["trace", "id", "name"]].rename(columns={"id": "parent", "name": "parent_name"})
    df = df.merge(names, on=["trace", "parent"], how="left")
    df["code"] = df.code.astype("Int64").astype(str)       # px drops rows whose color is NaN
    return px.box(df, x="svc", y="dur", color="code", hover_data=["parent_name"])


def revenue_by_category(path):
    """Daily revenue per category; item attributes are a list of single-key objects.

    {"event_id": "e1", "type": "purchase", "ts": "...", "orders": [
        {"id": "o1", "items": [{"sku": "a", "price": 10.0, "qty": 2,
                                "attrs": [{"category": "shoes"}, {"color": "red"}]}]}]}
    """
    df = (jd.read(path)
          .query("type == 'purchase'")
          .explode("orders")
          .explode("orders.items")
          .explode("orders.items.attrs", kv=True)          # one record per attr, key tracked
          .query("orders.items.attrs.key == 'category'")   # back to one record per item
          .to_pandas(ts="ts", category="orders.items.attrs.value",
                     price="orders.items.price", qty="orders.items.qty"))
    df.loc[df.qty > 10, "price"] *= 0.9                    # bulk discount
    df["revenue"] = df.price * df.qty
    df["day"] = pd.to_datetime(df.ts, utc=True).dt.date
    g = df.groupby(["day", "category"]).revenue.sum().reset_index()
    return px.bar(g, x="day", y="revenue", color="category")


def to_utc(v):
    """Epoch seconds, epoch ms or ISO-8601 -> UTC timestamp."""
    if isinstance(v, str):
        return pd.Timestamp(v).tz_convert("UTC")
    return pd.Timestamp(v, unit="s" if v < 1e12 else "ms", tz="UTC")


def sensor_temps(path):
    """Temperature per device model across three schema versions, coalesced with ||.

    v1: {"device": {"model": "A"}, "ts": 1796040000, "temp": 21.5}
    v2: {"device": {"model": "B"}, "timestamp": 1796040000000, "readings": {"temperature": {"value": 22.1}}}
    v3: {"device": {"model": "C"}, "time": "2026-11-30T12:00:00+00:00",
         "sensors": [{"type": "temp", "v": 70.2, "unit": "F"}]}
    """
    df = (jd.read(path)
          .to_pandas(ts="ts || timestamp || time", model="device.model",
                     temp="temp || readings.temperature.value || (sensors[?type == 'temp'].v | [0])",
                     unit="sensors[?type == 'temp'].unit | [0]")
          .dropna(subset=["temp"]))
    fahrenheit = df.unit.eq("F")
    df.loc[fahrenheit, "temp"] = (df.temp[fahrenheit] - 32) * 5 / 9
    df["ts"] = df.ts.map(to_utc)
    g = df.groupby([df.ts.dt.floor("5min"), "model"]).temp.mean().reset_index()
    return px.line(g, x="ts", y="temp", color="model")


def failed_logins(path):
    """Failed logins: unique users and source IPs, top 10 actor@ip pairs.

    {"action": "login", "outcome": "failure", "actor": {"name": "ada", "roles": ["admin", null]},
     "src": {"ip": "10.0.0.7"}}
    """
    jf = jd.read(path).query("action == 'login' && outcome == 'failure'")
    df = jf.to_pandas(user="actor.name", ip="src.ip", roles="actor.roles[?@]")
    print(f"{df.user.nunique()} users from {df.ip.nunique()} IPs")
    df["who"] = df.user + "@" + df.ip
    df["roles"] = df.roles.str.join(",").fillna("")
    top = df.value_counts(["who", "roles"]).nlargest(10).reset_index(name="n")
    return px.bar(top, x="n", y="who", color="roles", orientation="h")


if __name__ == "__main__":  # required: dask starts worker processes with spawn
    import sys

    name, path = sys.argv[1:3]
    globals()[name](path).show()
