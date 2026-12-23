"""Which loads may be published (ingestion ADR-0020)."""

from __future__ import annotations

import importlib
from typing import Any

import pytest

TOLERANCE = {"row_count": "tolerance", "tolerance_pct": 1}


@pytest.fixture
def rows(factory: Any) -> Any:
    """``common.row_check``, imported after the factory fixture has put ``dags`` on the path."""
    return importlib.import_module("common.row_check")


@pytest.mark.parametrize(
    ("expected", "written", "verify"),
    [(100, 100, {}), (100, 100, {"row_count": "exact"}), (100, 99, TOLERANCE), (100, 101, TOLERANCE)]
    + [(None, 5, {"row_count": "skip"})],
)
def test_passes(rows: Any, expected: int | None, written: int, verify: dict[str, Any]) -> None:
    assert str(written) in rows.check_rows(expected, written, verify)


@pytest.mark.parametrize(
    ("expected", "written", "verify"),
    [(100, 99, {}), (100, 101, {}), (100, 98, TOLERANCE), (100, 102, TOLERANCE), (None, 5, {})]
    + [(0, 0, {}), (None, 0, {"row_count": "skip"})],
)
def test_fails(rows: Any, expected: int | None, written: int, verify: dict[str, Any]) -> None:
    with pytest.raises(rows.RowCountMismatch):
        rows.check_rows(expected, written, verify)
