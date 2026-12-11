"""Download real retail transactions and arrange them into three reproducible arrivals."""

import csv
import hashlib
import json
import logging
import urllib.request
import zipfile
from collections import Counter
from datetime import datetime
from pathlib import Path

from openpyxl import load_workbook

# These are the only data-preparation settings. Source values and dates are never fabricated.
DATA_DIR = Path(__file__).resolve().parent
DOWNLOAD_URL = "https://archive.ics.uci.edu/static/public/352/online+retail.zip"
BATCH_DATES = ("2011-12-07", "2011-12-08", "2011-12-09")
LATE_RECORD_COUNT = 50
REPLAY_RECORD_COUNT = 100
FIELDS = [
    "record_id",
    "source_row",
    "invoice_no",
    "stock_code",
    "description",
    "quantity",
    "invoice_timestamp",
    "unit_price",
    "customer_id",
    "country",
    "record_version",
]
LOG = logging.getLogger(__name__)


def source_text(value):
    """Keep original business identifiers readable, including blank customer identifiers."""
    if value is None:
        return ""
    if isinstance(value, float) and value.is_integer():
        return str(int(value))
    return str(value).strip()


def prepare():
    archive = DATA_DIR / "online-retail.zip"
    if not archive.exists():
        LOG.info("Downloading the licensed UCI source archive")
        # Write to a temporary sibling so an interrupted download is never reused as complete.
        temporary = archive.with_suffix(".download")
        urllib.request.urlretrieve(DOWNLOAD_URL, temporary)
        temporary.replace(archive)

    output = DATA_DIR / "batches"
    counts = Counter()
    business_dates = {batch: set() for batch in BATCH_DATES}
    late_records, replay_records = [], []
    handles, writers = {}, {}
    source_rows = 0

    try:
        for batch in BATCH_DATES:
            folder = output / batch
            folder.mkdir(parents=True, exist_ok=True)
            # Re-running preparation deterministically replaces local files, not cloud data.
            handles[batch] = (folder / "transactions.csv").open("w", newline="", encoding="utf-8")
            writers[batch] = csv.DictWriter(handles[batch], fieldnames=FIELDS)
            writers[batch].writeheader()

        def emit(batch, record):
            writers[batch].writerow(record)
            counts[batch] += 1
            business_dates[batch].add(record["invoice_timestamp"][:10])

        with zipfile.ZipFile(archive) as bundle:
            workbook_name = next(name for name in bundle.namelist() if name.endswith(".xlsx"))
            # Read the workbook as a stream; no additional generated customer or product tables.
            with bundle.open(workbook_name) as workbook_file:
                workbook = load_workbook(workbook_file, read_only=True, data_only=True)
                sheet = workbook.active
                for source_row, values in enumerate(
                    sheet.iter_rows(min_row=2, values_only=True), 2
                ):
                    invoice, product, description, quantity, timestamp, price, customer, country = (
                        values
                    )
                    source_rows += 1
                    if not isinstance(timestamp, datetime):
                        raise ValueError(f"Missing source timestamp at worksheet row {source_row}")
                    day = timestamp.date().isoformat()
                    record = dict(
                        zip(
                            FIELDS,
                            [
                                f"{source_text(invoice)}:{source_row}",
                                source_row,
                                source_text(invoice),
                                source_text(product),
                                source_text(description),
                                source_text(quantity),
                                timestamp.isoformat(timespec="seconds"),
                                source_text(price),
                                source_text(customer),
                                source_text(country),
                                1,
                            ],
                            strict=True,
                        )
                    )

                    # A source row is a line identity because UCI supplies no invoice-line number.
                    # The original invoice, product and customer IDs remain unchanged alongside it.
                    if day <= BATCH_DATES[0]:
                        batch = BATCH_DATES[0]
                    elif day in BATCH_DATES:
                        batch = day
                    else:
                        raise ValueError(f"Unexpected source date {day}; review BATCH_DATES")

                    # Only delivery timing changes: these genuine November records arrive later.
                    if day == "2011-11-30" and len(late_records) < LATE_RECORD_COUNT:
                        late_records.append(record)
                        continue
                    emit(batch, record)
                    if batch == BATCH_DATES[0] and len(replay_records) < REPLAY_RECORD_COUNT:
                        replay_records.append(record)
                    if source_rows % 100_000 == 0:
                        LOG.info("Prepared %s source rows", source_rows)
                workbook.close()

        for record in replay_records:
            emit(BATCH_DATES[1], record)
        for record in late_records:
            emit(BATCH_DATES[2], record)
    finally:
        for handle in handles.values():
            handle.close()

    previous = None
    for batch in BATCH_DATES:
        path = output / batch / "transactions.csv"
        manifest = {
            "batch_id": batch,
            "previous_batch": previous,
            "data_key": f"raw/{batch}/transactions.csv",
            "sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
            "row_count": counts[batch],
            "source_through": batch,
            "business_dates": sorted(business_dates[batch]),
        }
        (path.parent / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
        LOG.info("Batch %s: %s delivered rows", batch, counts[batch])
        previous = batch

    profile = {
        "source": "https://doi.org/10.24432/C5BW33",
        "license": "CC BY 4.0",
        "archive_sha256": hashlib.sha256(archive.read_bytes()).hexdigest(),
        "source_rows": source_rows,
        "delivered_rows": dict(counts),
        "late_records": len(late_records),
        "replayed_records": len(replay_records),
        "currency": "GBP",
    }
    (DATA_DIR / "profile.json").write_text(json.dumps(profile, indent=2) + "\n")
    LOG.info("Preparation complete; manifests and profile written under %s", DATA_DIR)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    prepare()
