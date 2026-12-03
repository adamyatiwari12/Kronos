from collections import Counter
from csv import DictReader
from io import StringIO
from pathlib import Path


SALES_REPORT_TYPE = "sample_sales_report"
VALIDATE_CSV_TYPE = "validate_sales_csv"
CSV_REPORT_TYPE = "csv_sales_report"
STATIC_DIR = Path(__file__).resolve().parent / "static"
SAMPLE_ORDERS_PATH = STATIC_DIR / "sample-orders.json"
SAMPLE_CSV_PATH = STATIC_DIR / "sales-import.csv"


def validate_sales_csv(source):
    rows = DictReader(StringIO(source), strict=True)
    if rows.fieldnames != ["id", "region", "amount_cents"]:
        raise ValueError("Expected the CSV header id,region,amount_cents.")

    orders = []
    rejected = []
    seen = set()
    for row in rows:
        try:
            if None in row or None in row.values():
                raise ValueError("Expected three fields.")
            order_id = int(row["id"])
            if order_id <= 0 or order_id in seen:
                raise ValueError("Order ID must be positive and unique.")
            region = row["region"].strip()
            if not region:
                raise ValueError("Sales region is missing.")
            try:
                amount = int(row["amount_cents"])
            except ValueError:
                raise ValueError("Amount must be whole cents.") from None
            if amount < 0:
                raise ValueError("Amount must be zero or greater.")
        except ValueError as error:
            rejected.append({"line": rows.line_num, "reason": str(error)})
            continue
        seen.add(order_id)
        orders.append({"id": order_id, "region": region, "amount_cents": amount})

    return {"orders": orders, "rejected": rejected}


def build_sales_report(orders):
    revenue_by_region = Counter()
    for order in orders:
        revenue_by_region[order["region"]] += order["amount_cents"]

    return {
        "order_count": len(orders),
        "total_revenue_cents": sum(revenue_by_region.values()),
        "revenue_by_region_cents": dict(revenue_by_region),
    }
