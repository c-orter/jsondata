"""Write ~1 GB of synthetic CI runs in timeline_example.py's schema, for performance testing.
Beyond the fields the timeline uses, each run carries unused but parsed bulk: build steps, metrics,
env, artifacts and a randomly shaped nested `context`, with mixed types and nulls.

Run:  python gen_runs.py [path] [bytes]     (default: data/runs.jsonl, 1e9). Seeded: same file every time.
"""

import os
import random
import sys
from datetime import datetime, timedelta, timezone

import ujson

TEAMS = {"payments": "core", "ledger": "platform", "web": "frontend", "search": "discovery",
         "auth": "security", "mobile-api": "mobile", "billing": "core", "infra": "platform"}
ACTORS = ["ada", "grace", "linus", "margaret", "ken", "barbara", "dennis", "frances", "guido",
          "zoë", "josé", "søren", "李雷"]
RUNNERS = ["linux-x64", "linux-arm64", "macos-14", "windows-2022"]
STAGES = {"build": ["compile", "lint", "docker"],
          "test": ["unit", "integration", "e2e", "contract"],
          "deploy": ["staging", "prod"]}
ERRORS = ["timeout: db not ready", "OOMKilled", "assertion failed in test_refund_rounding",
          "connection reset by peer", "exit code 137", None]  # None: failed without a message
MSGS = ["Fix rounding in refunds", "Bump deps", "Add retry to webhook sender", "Refactor ledger API",
        "WIP", "Revert \"Add retry to webhook sender\"", "Update README", "Speed up search index",
        "Handle empty carts", "Migrate to new auth flow", "ünïcödé in commit messages ✓"]
START = datetime(2026, 11, 1, tzinfo=timezone.utc)
KEYS = ["id", "name", "value", "meta", "tags", "attrs", "config", "items", "data", "extra", "ref",
        "sha", "ts", "count", "enabled", "weight", "children", "labels", "owner", "path", "http.route"]
WORDS = ["alpha", "beta", "gamma", "delta", "/usr/lib/x86_64", "C:\\Users\\ci", "naïve", "日本語",
         "emoji 🚀", "", "null", "true", "0", "line\nbreak", "tab\there", "quote \"x\""]
STEPS = ["checkout", "restore cache", "setup toolchain", "install deps", "build", "run tests",
         "upload artifacts", "save cache", "post cleanup"]
LOG = ["warning: unused variable `x`", "Downloading 214 packages", "PASS src/refund.test.ts",
       "error[E0308]: mismatched types", "npm WARN deprecated left-pad@1.3.0", "##[group]Run make",
       "Cache restored from key: v2-deps-9f2c", "FAIL test_ledger::reconcile (timeout)"]


def iso(t):
    return t.isoformat(timespec="seconds")


def noise(rng, depth):
    """Random JSON of any shape: unstructured, nested up to `depth` levels."""
    kind = rng.randrange(8 if depth else 6)
    if kind == 0:
        return None
    if kind == 1:
        return rng.random() < 0.5
    if kind == 2:
        return rng.randrange(-10**9, 10**9)
    if kind == 3:
        return round(rng.uniform(-1e4, 1e4), 5)
    if kind == 4:
        return rng.choice(WORDS)
    if kind == 5:
        return f"{rng.getrandbits(64):016x}"
    if kind == 6:
        return [noise(rng, depth - 1) for _ in range(rng.randrange(5))]
    return {rng.choice(KEYS): noise(rng, depth - 1) for _ in range(rng.randrange(1, 6))}


def steps(rng, at):
    out = []
    for name in STEPS[:rng.randint(3, len(STEPS))]:
        ms = rng.randrange(50, 90_000)
        out.append({"name": name, "started": iso(at), "duration_ms": ms,
                    "exit_code": 0 if rng.random() < 0.95 else rng.choice([1, 2, 137, "SIGKILL"]),
                    "cache": {"hit": rng.random() < 0.6, "key": f"v2-{rng.getrandbits(32):08x}",
                              "size_bytes": rng.choice([None, rng.randrange(10**9)])},
                    "log_tail": rng.sample(LOG, rng.randrange(4))})
        at += timedelta(milliseconds=ms)
    return out


def metrics(rng):
    return {"cpu_pct": [round(rng.uniform(0, 100), 1) for _ in range(12)],
            "mem_mb": [rng.randrange(200, 16000) for _ in range(12)],
            "io": {"read_bytes": rng.randrange(10**10), "write_bytes": str(rng.randrange(10**9)),
                   "iops": {"p50": rng.random() * 1e3, "p99": rng.random() * 1e4}}}


def make_run(i, rng):
    repo = rng.choice(list(TEAMS))
    started = START + timedelta(seconds=rng.randrange(30 * 86400))
    scheduled = rng.random() < 0.1
    trigger = {"type": "schedule" if scheduled else "push",
               "commit": {"sha": f"{rng.getrandbits(28):07x}", "msg": rng.choice(MSGS)}}
    if not scheduled:
        trigger["actor"] = {"name": rng.choice(ACTORS)}
    labels = [{"team": TEAMS[repo]}] + ([{"priority": rng.choice(["high", "low"])}] if rng.random() < 0.3 else [])

    t, broken, stages = started + timedelta(seconds=rng.randrange(5, 60)), False, []
    for stage, names in STAGES.items():
        jobs, stage_end = [], t
        for name in rng.sample(names, rng.randint(1, len(names))):
            attempts, at = [], t + timedelta(seconds=rng.randrange(0, 20))
            while not broken and len(attempts) < 3:  # skipped jobs keep "attempts": []
                end = at + timedelta(seconds=rng.randrange(30, 600))
                a = {"n": len(attempts) + 1, "start": iso(at), "end": iso(end), "status": "success",
                     "steps": steps(rng, at), "metrics": metrics(rng),
                     "annotations": [{"retryable": rng.random() < 0.5}, {"owner": rng.choice(ACTORS)},
                                     {"budget_s": rng.choice([300, 600.5, "900", None])}]}
                if rng.random() < 0.12:
                    a["status"] = "failure"
                    if err := rng.choice(ERRORS):
                        a["error"] = err
                attempts.append(a)
                stage_end = max(stage_end, end)
                if a["status"] == "success":
                    break
                at = end + timedelta(seconds=rng.randrange(10, 60))
            jobs.append({"name": name, "runner": rng.choice(RUNNERS), "attempts": attempts})
        broken = broken or any(j["attempts"] and j["attempts"][-1]["status"] == "failure" for j in jobs)
        stages.append({"name": stage, "jobs": jobs})
        t = stage_end + timedelta(seconds=rng.randrange(1, 30))

    events = [{"t": iso(started), "kind": "info", "msg": "run queued"}]
    if not broken and stages[-1]["jobs"]:
        events.append({"t": iso(t), "kind": "deploy", "msg": f"{repo} {rng.getrandbits(16):04x} to prod"})
    if rng.random() < 0.01:
        at = t + timedelta(minutes=rng.randrange(1, 30))
        events.append({"t": iso(at), "kind": "incident", "msg": f"{repo} error rate spike",
                       "resolved": iso(at + timedelta(minutes=rng.randrange(5, 90)))})
    return {"run_id": f"r{i}", "repo": repo, "branch": "main" if rng.random() < 0.7 else f"feat/{rng.getrandbits(20):05x}",
            "started_at": iso(started), "trigger": trigger, "labels": labels, "stages": stages, "events": events,
            "env": {f"VAR_{k}": rng.choice(WORDS + [f"{rng.getrandbits(40):x}"]) for k in range(rng.randrange(5, 20))},
            "artifacts": [{"name": f"{repo}-{n}.tar.gz", "size": rng.randrange(10**8),
                           "sha256": f"{rng.getrandbits(256):064x}", "meta": noise(rng, 3)}
                          for n in range(rng.randrange(4))],
            "context": {k: noise(rng, 4) for k in rng.sample(KEYS, 6)}}


if __name__ == "__main__":
    path = sys.argv[1] if len(sys.argv) > 1 else "data/runs.jsonl"
    target = float(sys.argv[2]) if len(sys.argv) > 2 else 1e9
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    rng = random.Random(42)
    with open(path, "w", encoding="utf-8") as fh:
        i = 0
        while fh.tell() < target:
            fh.write(ujson.dumps(make_run(i, rng), ensure_ascii=False, escape_forward_slashes=False) + "\n")
            i += 1
    print(f"{i} runs, {os.path.getsize(path) / 1e9:.2f} GB -> {path}")
