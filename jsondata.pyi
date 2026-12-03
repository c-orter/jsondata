"""Public API of jsondata. Semantics are specified in DESIGN.md."""

from os import PathLike
from typing import Any, Callable, TypeAlias, overload

import pandas as pd
from dask.bag import Bag

JSON: TypeAlias = dict[str, "JSON"] | list["JSON"] | str | int | float | bool | None

def read(
    path: str | PathLike[str] | list[str],
    blocksize: int | str | None = "16MiB",
    **kwargs: Any,
) -> Frame:
    """Lazy Frame over an ndjson file. Blank lines are skipped; other bad lines raise ValueError.
    kwargs pass through to dask.bag.read_text (e.g. errors="replace")."""

class Frame:
    """Read-only: records are never modified. Compute new values in pandas after to_pandas."""

    bag: Bag
    """The underlying dask bag."""

    def __init__(self, bag: Bag) -> None: ...

    # Lazy until to_pandas. Expressions are jmespath, compiled when called.
    # A bare number/null/true/false right after a comparison is a literal: "qty > 10", "x != null".
    def query(self, expr: str) -> Frame:
        """Keep records where expr is true by jmespath rules (0 is true). Like pandas query."""
    def explode(self, path: str, kv: bool = False) -> Frame:
        """One record per element of the array at path (fields and [n] only), parent data kept.
        kv=True turns each item into {"key": k, "value": v}."""
    def to_pandas(self, **columns: str) -> pd.DataFrame:
        """Eager. One column per keyword, column=path, each evaluated against the whole record:
        to_pandas(run="run_id", status="stages.jobs.attempts.status")."""

    @overload
    def select(self, expr: str, /) -> Frame:
        """Replace each record with expr's result."""
    @overload
    def select(self, **columns: str) -> Frame:
        """Replace each record with {column: path result}; the lazy form of to_pandas, for
        computing several results in one pass with dask.compute."""
    def unique(self) -> Frame:
        """Deduplicated values; lists and objects compared as sorted JSON."""

    # Passed through to the dask Bag (via __getattr__); Bag results come back as Frames.
    def map(self, fn: Callable[[JSON], JSON]) -> Frame:
        """Apply a Python function to each whole record."""
    def __getattr__(self, name: str) -> Any: ...
