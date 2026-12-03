"""Validation of the `batch_date` job parameter.

`batch_date` ends up inside file paths and Delta `replaceWhere` predicates
(`_batch_date = DATE '<batch_date>'`). Accepting only an exact, real ISO calendar date
(`YYYY-MM-DD`) guarantees such a predicate can only ever target that one day: a crafted
value like `2026-01-01' OR '1'='1` would otherwise turn a single-day overwrite into a
full-table overwrite.
"""

from __future__ import annotations

import re
from datetime import date

_ISO_DATE = re.compile(r"\d{4}-\d{2}-\d{2}")


def validate_batch_date(batch_date: str) -> str:
    """Return `batch_date` unchanged if it is a real `YYYY-MM-DD` date, else raise ValueError."""
    if not isinstance(batch_date, str) or not _ISO_DATE.fullmatch(batch_date):
        raise ValueError(f"batch_date must be an ISO date YYYY-MM-DD, got {batch_date!r}")
    try:
        date.fromisoformat(batch_date)  # rejects impossible dates such as 2026-02-30
    except ValueError as exc:
        raise ValueError(f"batch_date is not a valid calendar date: {batch_date!r}") from exc
    return batch_date
