"""CI pipeline timeline: one bar per job attempt, faceted by repo, with deploy and incident markers.

Run:  python timeline_example.py runs.jsonl   (writes SAMPLE to that path first if it doesn't exist)

The WALKTHROUGH at the bottom of this file follows run r1042 and its test/integration job
through every numbered step of load().
"""

import os
import sys

import pandas as pd
import plotly.express as px
import ujson

import jsondata as jd

# One row per attempt: column name = jmespath path. Parent fields come along after explode.
BAR = dict(
    run="run_id", repo="repo", started_at="started_at",
    stage="stages.name", job="stages.jobs.name", runner="stages.jobs.runner",
    attempt="stages.jobs.attempts.n", status="stages.jobs.attempts.status",
    start="stages.jobs.attempts.start", end="stages.jobs.attempts.end",
    error="stages.jobs.attempts.error",
    commit="trigger.commit.msg", sha="trigger.commit.sha",
    actor="trigger.actor.name", team="labels[*].team | [0]",
)


def load(path):
    jf = jd.read(path).query("branch == 'main'")                       # 1
    df = (jf
        .explode("stages")                                              # 2
        .explode("stages.jobs")                                         # 3
        .explode("stages.jobs.attempts")                                # 4
        .query("stages.jobs.attempts != null")                          # 5
        .to_pandas(**BAR))                                              # 6

    # 7: plain pandas from here
    df[["start", "end", "started_at"]] = df[["start", "end", "started_at"]].apply(pd.to_datetime)
    df["duration_s"] = (df.end - df.start).dt.total_seconds()
    df["queue_s"] = (df.start - df.started_at).dt.total_seconds()
    df["lane"] = df.run + " · " + df.stage + "/" + df.job
    df["actor"] = df.actor.fillna("scheduler")
    df.loc[df.status.eq("failure") & df.error.isna(), "error"] = "unknown"
    df["of"] = df.groupby(["run", "stage", "job"]).attempt.transform("size")
    df["flaky"] = df["of"] > 1

    # 8: one marker per non-info event, taken from the runs before any explode. A second pass
    # over the file is faster than sharing one dask.compute (see DESIGN.md, gotchas).
    markers = (jf.select("events[?kind != 'info']").flatten()
                   .to_pandas(t="t", kind="kind", msg="msg", resolved="resolved"))
    markers[["t", "resolved"]] = markers[["t", "resolved"]].apply(pd.to_datetime)
    markers["text"] = markers.kind + ": " + markers.msg
    return df, markers


def plot(df, markers):
    fig = px.timeline(
        df, x_start="start", x_end="end", y="lane", color="status", facet_row="repo",
        color_discrete_map={"success": "#3b8f4f", "failure": "#c8423b"},
        hover_name="lane",
        hover_data={  # tooltip-only values; lane and repo are already shown
            "commit": True, "sha": True, "actor": True, "team": True, "runner": True,
            "attempt": True, "of": True, "flaky": True, "error": True,
            "queue_s": ":.0f", "duration_s": ":.0f", "lane": False, "repo": False,
        },
        title="main-branch CI runs, 2026-11-30",
    )

    # Each facet shows only its own lanes, in order of first start.
    rank = {lane: i for i, lane in enumerate(df.sort_values("start").lane.unique())}
    lanes = {}
    for trace in fig.data:
        lanes.setdefault(trace.yaxis, set()).update(trace.y)
    for axis, names in lanes.items():
        fig.layout["yaxis" + axis[1:]].update(
            matches=None, autorange="reversed",
            categoryorder="array", categoryarray=sorted(names, key=rank.get))

    # Deploys as dotted lines, incidents as shaded windows, labels above the plot.
    for i, m in enumerate(markers.sort_values("t").itertuples()):
        if pd.notna(m.resolved):
            fig.add_vrect(x0=m.t, x1=m.resolved, fillcolor="#c8423b", opacity=0.08, line_width=0)
        fig.add_vline(x=m.t, line_dash="dot", line_color="#666")
        # ponytail: add_vline(annotation_text=...) breaks on date axes in plotly 5.x
        fig.add_annotation(x=m.t, y=1.0 + 0.05 * (i % 2), yref="paper", yanchor="bottom",
                           xanchor="left", text=m.text, showarrow=False)
    fig.update_layout(margin={"t": 130})
    return fig


def _t(hms):
    return f"2026-11-30T{hms}+00:00"


SAMPLE = [
    {"run_id": "r1042", "repo": "payments", "branch": "main", "started_at": _t("09:00:00"),
     "trigger": {"type": "push", "actor": {"name": "ada"},
                 "commit": {"sha": "9f2c1e7", "msg": "Fix rounding in refunds"}},
     "labels": [{"team": "core"}, {"priority": "high"}],
     "stages": [
         {"name": "build", "jobs": [
             {"name": "compile", "runner": "linux-x64", "attempts": [
                 {"n": 1, "start": _t("09:00:20"), "end": _t("09:03:05"), "status": "success"}]}]},
         {"name": "test", "jobs": [
             {"name": "unit", "runner": "linux-x64", "attempts": [
                 {"n": 1, "start": _t("09:03:10"), "end": _t("09:06:40"), "status": "success"}]},
             {"name": "integration", "runner": "linux-arm64", "attempts": [
                 {"n": 1, "start": _t("09:03:10"), "end": _t("09:05:00"), "status": "failure",
                  "error": "timeout: db not ready"},
                 {"n": 2, "start": _t("09:05:30"), "end": _t("09:09:15"), "status": "success"}]}]},
         {"name": "deploy", "jobs": [
             {"name": "prod", "runner": "deployer", "attempts": [
                 {"n": 1, "start": _t("09:10:00"), "end": _t("09:12:30"), "status": "success"}]}]}],
     "events": [
         {"t": _t("09:00:00"), "kind": "info", "msg": "cache warm"},
         {"t": _t("09:12:30"), "kind": "deploy", "msg": "v1.4.2 to prod"},
         {"t": _t("09:20:00"), "kind": "incident", "msg": "refund errors spike",
          "resolved": _t("09:41:00")}]},

    {"run_id": "r1043", "repo": "payments", "branch": "main", "started_at": _t("09:24:00"),
     "trigger": {"type": "push", "actor": {"name": "grace"},
                 "commit": {"sha": "3b8d0aa", "msg": "Revert \"Fix rounding in refunds\""}},
     "labels": [{"team": "core"}],
     "stages": [
         {"name": "build", "jobs": [
             {"name": "compile", "runner": "linux-x64", "attempts": [
                 {"n": 1, "start": _t("09:24:15"), "end": _t("09:26:40"), "status": "success"}]}]},
         {"name": "test", "jobs": [
             {"name": "unit", "runner": "linux-x64", "attempts": [
                 {"n": 1, "start": _t("09:26:45"), "end": _t("09:29:30"), "status": "success"}]}]},
         {"name": "deploy", "jobs": [
             {"name": "prod", "runner": "deployer", "attempts": [
                 {"n": 1, "start": _t("09:30:00"), "end": _t("09:32:10"), "status": "success"}]}]}],
     "events": [
         {"t": _t("09:32:10"), "kind": "deploy", "msg": "v1.4.3 (revert) to prod"}]},

    {"run_id": "r7001", "repo": "ledger", "branch": "main", "started_at": _t("09:05:00"),
     "trigger": {"type": "schedule", "commit": {"sha": "c41e9d2", "msg": "nightly"}},
     "labels": [{"team": "platform"}],
     "stages": [
         {"name": "build", "jobs": [
             {"name": "compile", "runner": "linux-x64", "attempts": [
                 {"n": 1, "start": _t("09:05:10"), "end": _t("09:08:00"), "status": "success"}]}]},
         {"name": "test", "jobs": [
             {"name": "unit", "runner": "linux-x64", "attempts": [
                 {"n": 1, "start": _t("09:08:05"), "end": _t("09:11:50"), "status": "failure"}]}]},
         {"name": "deploy", "jobs": [
             {"name": "prod", "runner": "deployer", "attempts": []}]}],
     "events": [
         {"t": _t("09:05:00"), "kind": "info", "msg": "nightly window open"}]},

    {"run_id": "r1044", "repo": "payments", "branch": "feat/fx-rates", "started_at": _t("09:15:00"),
     "trigger": {"type": "push", "actor": {"name": "linus"},
                 "commit": {"sha": "77ab012", "msg": "WIP fx"}},
     "labels": [], "stages": [], "events": []},
]


if __name__ == "__main__":  # required: dask starts worker processes with spawn
    path = sys.argv[1]
    if not os.path.exists(path):
        with open(path, "w") as fh:
            fh.writelines(ujson.dumps(r, ensure_ascii=False) + "\n" for r in SAMPLE)
    plot(*load(path)).show()


# WALKTHROUGH
#
# Follows run r1042 through load(), checked against a prototype of DESIGN.md's semantics run on
# SAMPLE. Timestamps are shortened to the time of day. "…" means unchanged and not shown.
# Steps 1-6 are jsondata (nested, streamed); step 7 onwards is ordinary pandas.
#
# 0. jd.read(path): one dict per line, 4 runs.
#      {"run_id": "r1042", "repo": "payments", "branch": "main", "started_at": "09:00:00",
#       "trigger": {"type": "push", "actor": {"name": "ada"},
#                   "commit": {"sha": "9f2c1e7", "msg": "Fix rounding in refunds"}},
#       "labels": [{"team": "core"}, {"priority": "high"}],
#       "stages": [
#         {"name": "build",  "jobs": [{"name": "compile", …}]},
#         {"name": "test",   "jobs": [{"name": "unit", …},
#                                     {"name": "integration", "runner": "linux-arm64", "attempts": [
#                                       {"n": 1, "start": "09:03:10", "end": "09:05:00",
#                                        "status": "failure", "error": "timeout: db not ready"},
#                                       {"n": 2, "start": "09:05:30", "end": "09:09:15",
#                                        "status": "success"}]}]},
#         {"name": "deploy", "jobs": [{"name": "prod", …}]}],
#       "events": [{"kind": "info", …}, {"kind": "deploy", …},
#                  {"kind": "incident", …, "resolved": "09:41:00"}]}
#
# 1. query("branch == 'main'")                                          4 runs -> 3
#      Drops r1044, which is on feat/fx-rates. Same idea as pandas df.query(); the string is
#      jmespath.
#
# 2. explode("stages")                                                  3 runs -> 9 records
#      The stages array becomes one stage per record. Everything else comes along:
#        {"run_id": "r1042", …, "stages": {"name": "test", "jobs": [{"name": "unit", …},
#                                                                   {"name": "integration", …}]}}
#
# 3. explode("stages.jobs")                                             9 -> 10
#      r1042's test stage has two jobs, so it becomes two records. The integration one:
#        {…, "stages": {"name": "test",
#                       "jobs": {"name": "integration", "runner": "linux-arm64",
#                                "attempts": [{"n": 1, …}, {"n": 2, …}]}}}
#
# 4. explode("stages.jobs.attempts")                                    10 -> 11
#      The integration job splits into one record per attempt:
#        {…, "stages": {"name": "test", "jobs": {"name": "integration", …,
#             "attempts": {"n": 1, "start": "09:03:10", "end": "09:05:00", "status": "failure", …}}}}
#        {…, "stages": {"name": "test", "jobs": {"name": "integration", …,
#             "attempts": {"n": 2, "start": "09:05:30", "end": "09:09:15", "status": "success"}}}}
#      r7001's deploy/prod has "attempts": [], so it is kept once with "attempts": null
#      (as in pandas explode).
#
# 5. query("stages.jobs.attempts != null")                              11 -> 10
#      Drops r7001's deploy job, which never ran. A bare number/null/true/false right after a
#      comparison is a literal, as you'd write it in pandas query.
#
# 6. to_pandas(**BAR)
#      Each keyword is column=path, evaluated against the whole record, so parent fields
#      (run_id, trigger.*) and the exploded attempt sit side by side. `labels[*].team | [0]`
#      reaches into a list of single-key objects: the projection gives ["core"], the pipe takes
#      the first. A missing path gives None, so r7001's actor is None.
#        run    stage  job          attempt  status   start     end       error                  actor  team
#        r1042  test   integration  1        failure  09:03:10  09:05:00  timeout: db not ready  ada    core
#        r1042  test   integration  2        success  09:05:30  09:09:15  None                   ada    core
#        r7001  test   unit         1        failure  09:08:05  09:11:50  None                   None   platform
#
# 7. plain pandas
#      to_datetime              start/end/started_at become datetime64[ns, UTC]
#      duration_s = end - start            #1: 110.0   #2: 225.0
#      queue_s    = start - started_at     #1: 190.0   #2: 330.0
#      lane       = run + " · " + stage + "/" + job   -> "r1042 · test/integration" for both
#                   attempts, so they become two bars on one row
#      actor.fillna("scheduler")           r7001 is a scheduled run with no actor
#      error = "unknown" where status == failure and error is missing   -> r7001 test/unit
#      of    = groupby(run, stage, job).attempt.transform("size")       -> 2 for integration
#      flaky = of > 1
#
# 8. markers: jf.select("events[?kind != 'info']").flatten().to_pandas(...)
#      `jf` is from step 1, before any explode, so each run's events appear once.
#        events[?kind != 'info']   -> [{"t": "09:12:30", "kind": "deploy", …},
#                                      {"t": "09:20:00", "kind": "incident", …, "resolved": "09:41:00"}]
#      .flatten() (a dask Bag method, passed through) makes each event its own record, then
#      to_pandas picks the columns. resolved is missing on deploys, so it becomes NaT.
#        t         kind      msg                      resolved  text
#        09:12:30  deploy    v1.4.2 to prod           NaT       deploy: v1.4.2 to prod
#        09:20:00  incident  refund errors spike      09:41:00  incident: refund errors spike
#        09:32:10  deploy    v1.4.3 (revert) to prod  NaT       deploy: v1.4.3 (revert) to prod
#
# plot(): bars from x_start/x_end, y=lane, color=status, facet_row=repo. hover_data adds the
#      remaining columns as tooltip-only values. Deploys become dotted lines with labels, and the
#      incident becomes a shaded window from 09:20 to 09:41. The window ends 9 minutes after
#      r1043's revert deploy.
