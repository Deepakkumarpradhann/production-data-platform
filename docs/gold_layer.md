# Gold Layer Architecture

## Objective
Transform validated Silver datasets into
business-ready analytical datasets.

## Technology Stack
- Python
- PySpark
- Apache Parquet
- Snappy Compression
- YAML
- Pytest

## Dimensions
- dim_customers
- dim_products
- dim_sellers
- dim_date

## Fact Tables
- fact_orders
- fact_order_items
- fact_payments

## Business Aggregations
- daily_sales
- monthly_sales
- category_performance
- seller_performance

## Data Quality
- Primary key validation
- Foreign key validation
- Business rule validation
- Financial reconciliation

## Reliability
- Deterministic surrogate keys
- Dataset fingerprinting
- Logical idempotency
- Versioned storage
- Atomic manifest replacement
- Snapshot consistency
- Pipeline audit logging

## Execution
PYTHONPATH=. python scripts/run_gold.py

## Testing
python -m pytest tests/ -v

## Business Metrics
- Gross merchandise value
- Average order value
- Customer purchasing behaviour
- Seller performance
- Category performance
- Delivery performance

## Known Limitations
- Local filesystem storage
- Full refresh processing
- No automated crash recovery
- No concurrent Silver snapshot protection
- Full regression results pending verification
