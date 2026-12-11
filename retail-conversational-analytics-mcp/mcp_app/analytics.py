"""Typed query contract, metric definitions, and deterministic comparison arithmetic."""

from datetime import date
from decimal import ROUND_HALF_UP, Decimal
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field

Metric = Literal[
    "gross_sales",
    "credit_value",
    "net_sales",
    "orders",
    "credit_notes",
    "units_sold",
    "units_cancelled",
    "average_order_value",
    "credit_value_rate",
]
METRICS = {
    "gross_sales": "GBP value of positive-quantity, positive-price sales invoice lines.",
    "credit_value": "Positive GBP value of cancellation invoice lines, on the cancellation date.",
    "net_sales": "Gross sales minus credit value, grouped by each document's own date.",
    "orders": "Number of distinct sales invoices; not a count of invoice lines.",
    "credit_notes": "Number of distinct cancellation invoices; not a count of refunded orders.",
    "units_sold": "Sum of positive quantities on valid sales invoice lines.",
    "units_cancelled": "Absolute sum of negative quantities on valid cancellation invoice lines.",
    "average_order_value": (
        "Gross sales divided by sales invoices; null when there are no sales invoices."
    ),
    "credit_value_rate": (
        "Credit value divided by gross sales, expressed as a fraction; null if gross sales is zero."
    ),
}


class AnalysisRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    question: str = Field(min_length=3, max_length=2000)
    metric: Metric | None = None
    start_date: date | None = None
    end_date: date | None = None
    country: str | None = Field(default=None, min_length=1, max_length=80)
    group_by: Literal["total", "country", "day"] = "total"
    compare_start_date: date | None = None
    compare_end_date: date | None = None


def validate_dates(start, end, source_through):
    if start is None or end is None:
        raise ValueError("Provide both start_date and end_date")
    if start > end or (end - start).days >= 93:
        raise ValueError("Use an ordered range of at most 93 inclusive days")
    if start < date(2010, 12, 1) or end > date.fromisoformat(source_through):
        raise ValueError(f"Available business dates are 2010-12-01 through {source_through}")


def cube_query(request, countries, start, end):
    """Only allowlisted semantic members and a server-enforced country filter reach Cube."""
    time_dimension = {
        "dimension": "SalesDaily.business_date",
        "dateRange": [start.isoformat(), end.isoformat()],
    }
    if request.group_by == "day":
        time_dimension["granularity"] = "day"
    return {
        "measures": [f"SalesDaily.{request.metric}"],
        "dimensions": ["SalesDaily.country"] if request.group_by == "country" else [],
        "timeDimensions": [time_dimension],
        "filters": [{"member": "SalesDaily.country", "operator": "equals", "values": countries}],
        "timezone": "UTC",
        "limit": 100,
    }


def comparison(current, previous):
    """Use decimal arithmetic; a zero baseline has no defined percentage change."""
    if current is None or previous is None:
        return {"current": current, "previous": previous, "change": None, "change_percent": None}
    current, previous = Decimal(str(current)), Decimal(str(previous))
    difference = current - previous
    percentage = difference / abs(previous) * 100 if previous else None
    return {
        "current": str(current),
        "previous": str(previous),
        "change": str(difference),
        "change_percent": str(percentage.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP))
        if percentage is not None
        else None,
    }
