"""The rule that decides whether a loaded run may be published (ingestion ADR-0020). No Airflow import."""

from __future__ import annotations

from typing import Any


class RowCountMismatch(Exception):
    """The staged rows don't match the source; the table keeps its previous data."""


def check_rows(expected: int | None, written: int, verify: dict[str, Any]) -> str:
    """A sentence about the check when it passes; RowCountMismatch when it doesn't.

    ``verify`` is the job's block: ``row_count`` is ``exact`` (default), ``tolerance`` (``tolerance_pct``) or ``skip``.
    A run without rows never passes: replacing a good partition with nothing is more likely a fault than the truth.
    """
    policy = verify.get("row_count", "exact")
    if written == 0:
        raise RowCountMismatch(f"The run wrote 0 rows (source: {expected}); an empty result is never published")
    if policy == "skip":
        return f"{written} rows written, not compared (verify.row_count: skip)"
    if expected is None:
        raise RowCountMismatch("The runner reported no source count, so the run can't be verified")
    allowed = expected * verify["tolerance_pct"] / 100 if policy == "tolerance" else 0
    result = f"source {expected}, written {written}, difference {written - expected:+d}, allowed {allowed:g}"
    if abs(written - expected) > allowed:
        raise RowCountMismatch(
            f"Row counts don't match: {result}. Usual causes: the table changed while it was read (use "
            "verify.row_count: tolerance), or source.read.partition_column has NULLs, which a partitioned read skips"
        )
    return f"Row counts match: {result}"
