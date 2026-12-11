"""Calculate independent expected answers with pandas/Decimal, without Spark or Cube."""

import json
import logging
from decimal import ROUND_HALF_UP, Decimal
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
LOG = logging.getLogger(__name__)


def valid_records(frame):
    # Reconcile stable source identities across overlapping deliveries and revisions.
    frame = frame.copy()
    frame["record_version"] = pd.to_numeric(frame["record_version"])
    frame = frame.sort_values("record_version").drop_duplicates("record_id", keep="last")
    frame["quantity"] = pd.to_numeric(frame["quantity"], errors="coerce")
    price = pd.to_numeric(frame["unit_price"], errors="coerce")
    cancelled = frame["invoice_no"].str.startswith("C")
    valid = (
        frame["invoice_no"].str.fullmatch(r"C?\d{6}")
        & frame["description"].ne("")
        & frame["stock_code"].ne("")
        & frame["country"].ne("")
        & price.gt(0)
        & frame["quantity"].ne(0)
        & frame["quantity"].notna()
        & cancelled.eq(frame["quantity"].lt(0))
    )
    frame = frame.loc[valid].copy()
    frame["business_date"] = frame["invoice_timestamp"].str[:10]
    frame["amount"] = [
        (Decimal(price) * Decimal(int(quantity))).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
        for price, quantity in zip(frame["unit_price"], frame["quantity"], strict=True)
    ]
    return frame


def totals(frame):
    sales, credits = frame[frame.quantity > 0], frame[frame.quantity < 0]
    gross, credit = sum(sales.amount, Decimal(0)), -sum(credits.amount, Decimal(0))
    orders = sales.invoice_no.nunique()
    return {
        "gross_sales": str(gross),
        "credit_value": str(credit),
        "net_sales": str(gross - credit),
        "orders": int(orders),
        "credit_notes": int(credits.invoice_no.nunique()),
        "units_sold": int(sales.quantity.sum()),
        "units_cancelled": int(-credits.quantity.sum()),
        "average_order_value": str(gross / orders) if orders else None,
        "credit_value_rate": str(credit / gross) if gross else None,
        "valid_lines": len(frame),
    }


def build():
    arrivals, stages = [], {}
    for folder in sorted((ROOT / "data/batches").iterdir()):
        arrivals.append(pd.read_csv(folder / "transactions.csv", dtype=str, keep_default_na=False))
        valid = valid_records(pd.concat(arrivals, ignore_index=True))
        # Invoice counts are additive only if an invoice belongs to exactly one date/country.
        memberships = valid.groupby("invoice_no").agg(
            dates=("business_date", "nunique"), countries=("country", "nunique")
        )
        if (memberships > 1).any().any():
            raise ValueError(
                "Source invoices span multiple dates or countries; revise the aggregate grain"
            )
        cases = []
        for country in ["Germany", "United Kingdom", "France", "EIRE"]:
            for start, end in [("2011-11-23", "2011-11-30"), ("2011-12-01", "2011-12-07")]:
                selection = valid[
                    (valid.country == country) & valid.business_date.between(start, end)
                ]
                cases.append(
                    {
                        "country": country,
                        "start_date": start,
                        "end_date": end,
                        "expected": totals(selection),
                    }
                )
        stages[folder.name] = {"totals": totals(valid), "cases": cases}
        LOG.info("Reference %s: %s valid unique lines", folder.name, len(valid))
    path = ROOT / "evals/reference.json"
    path.write_text(json.dumps(stages, indent=2) + "\n")
    LOG.info("Saved independent expected answers to %s", path)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    build()
