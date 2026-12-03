from collections import Counter
from pathlib import Path


SALES_REPORT_TYPE = "sample_sales_report"
SAMPLE_ORDERS_PATH = Path(__file__).resolve().parent / "static" / "sample-orders.json"


def build_sales_report(orders):
    revenue_by_region = Counter()
    for order in orders:
        revenue_by_region[order["region"]] += order["amount_cents"]

    return {
        "order_count": len(orders),
        "total_revenue_cents": sum(revenue_by_region.values()),
        "revenue_by_region_cents": dict(revenue_by_region),
    }
