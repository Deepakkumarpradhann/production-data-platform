
# Source System Inventory

## 1. Project Information

- Project: Enterprise E-commerce Data Platform
- Ticket: DE-004
- Owner: Data Engineering Team
- Environment: Development
- Source System: Olist E-commerce
- Source Type: Historical CSV Dataset
- Ingestion Type: Batch
- File Format: CSV
- Encoding: UTF-8 (expected; validation pending)

## 2. Source Location

Local: data/source/olist/

Planned production storage:
s3://<project-bucket>/raw/olist/

Source URL:
https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce

## 3. Dataset Inventory

| Dataset | Physical Lines | Business Purpose |
|---|---:|---|
| Customers | 99442 | Customer information |
| Orders | 99442 | Order lifecycle |
| Order Items | 112651 | Purchased products |
| Payments | 103887 | Payment transactions |
| Reviews | 104720 | Customer feedback |
| Products | 32952 | Product information |
| Sellers | 3096 | Seller information |
| Geolocation | 1000164 | Geographic information |
| Category Translation | 71 | Product category mapping |

Total physical lines: 1556425

Actual record counts will be validated using PySpark.

## 4. Batch Delivery Strategy

- Initial Load: Full historical load
- Subsequent Load: Simulated daily incremental batches
- Batch Frequency: Daily
- Proposed Schedule: 02:00 AM IST
- Processing Engine: PySpark
- Planned Orchestration: Apache Airflow
- Target Architecture: Bronze, Silver, Gold

The historical dataset is static. Daily source deliveries
will be simulated for production training.

## 5. Proposed Primary Keys

| Dataset | Candidate Key |
|---|---|
| Customers | customer_id |
| Orders | order_id |
| Order Items | order_id, order_item_id |
| Payments | order_id, payment_sequential |
| Products | product_id |
| Sellers | seller_id |
| Reviews | Pending profiling |
| Geolocation | Pending profiling |
| Category Translation | product_category_name |

All candidate keys require uniqueness validation.

## 6. Data Quality Requirements

- File availability validation
- Schema validation
- Null value validation
- Duplicate detection
- Primary key validation
- Referential integrity validation
- Timestamp validation
- Record count reconciliation

## 7. Production Failure Scenarios

- Missing source file
- Empty source file
- Duplicate batch delivery
- Schema changes
- Corrupted CSV records
- Late-arriving data
- Invalid business values
- Pipeline failure and retry
- Historical data backfill

## 8. Security Requirements

- Do not commit source datasets to GitHub.
- Do not commit credentials.
- Store environment-specific settings separately.
- Use IAM roles for production AWS access.
- Restrict access to raw customer data.
