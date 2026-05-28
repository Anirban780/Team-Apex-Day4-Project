# Sigma Apex Pipeline

Sigma Apex Pipeline is a Streamlit-based data engineering demo for a fintech payments use case. It deploys a small AWS analytics pipeline, loads daily order files, cleans them with AWS Glue, queries them through Amazon Athena, and uses Amazon Bedrock to generate data quality assessments and business insights.

The sample company in the generated dataset is **SigmaPay**, with transaction data for May 1-5, 2026.

## What This Project Does

- Creates and configures an S3-backed analytics pipeline from the Streamlit UI.
- Uploads reference data for customers and products.
- Loads daily raw order files into partitioned S3 paths.
- Runs an AWS Glue Python Shell ETL job to clean orders.
- Writes processed orders and JSON quality reports back to S3.
- Creates Athena external tables for orders, customers, and products.
- Lets users ask business questions in natural language and converts them to Athena SQL with Amazon Bedrock.
- Shows pipeline health metrics such as total orders, revenue, days loaded, and daily trends.

## Architecture

```text
Local CSV files
    |
    v
Streamlit dashboard
    |
    +--> Amazon S3 raw zone
    |       raw/orders/date=YYYY-MM-DD/orders.csv
    |       raw/customers.csv
    |       raw/products.csv
    |
    +--> AWS Glue Python Shell ETL
    |       cleans order data
    |       flags high-value orders
    |       writes quality reports
    |
    v
Amazon S3 processed zone
    |
    +--> Athena external tables
    |
    +--> Streamlit analytics dashboard
            |
            +--> Amazon Bedrock for quality summaries, SQL generation, and insights
```

## Repository Structure

```text
sigma-apex-pipeline/
|-- app.py                  # Streamlit dashboard and AWS orchestration
|-- requirements.txt        # Python dependencies
|-- glue_scripts/
|   `-- etl.py              # AWS Glue ETL script
`-- data/
    |-- generate_data.py    # Synthetic data generator
    |-- customers.csv       # Customer reference data
    |-- products.csv        # Product reference data
    |-- orders_day1.csv     # May 1, 2026 orders
    |-- orders_day2.csv     # May 2, 2026 orders
    |-- orders_day3.csv     # May 3, 2026 orders with planted quality issues
    |-- orders_day4.csv     # May 4, 2026 orders
    `-- orders_day5.csv     # May 5, 2026 orders
```

## Data Quality Logic

The Glue ETL job performs these transformations on daily order files:

- Drops rows with missing `customer_id`.
- Converts negative `amount` values to positive values.
- Removes duplicate `order_id` records.
- Adds a `processed_at` timestamp.
- Adds an `is_high_value` flag for orders above 10000.
- Writes a JSON quality report with input rows, output rows, dropped rows, null customer IDs, negative amounts, and duplicate order IDs.

Day 3 intentionally includes planted data quality issues so the pipeline can demonstrate detection and remediation.

## AWS Resources Used

The dashboard currently uses these constants in `app.py`:

```text
S3 bucket:      sigma-apex-bucket-4291
Glue job:       sigma-apex-etl
Athena DB:      sigma_apex_db_1
Orders table:    sigma_apex_orders
Customers table: sigma_apex_customers
Products table:  sigma_apex_products
Glue role:      SigmaGlueServiceRole
AWS region:     us-east-1
Bedrock model:  us.amazon.nova-lite-v1:0
```

Update these values in `app.py` if you want to deploy to a different bucket, database, role, region, or Bedrock model.

## Prerequisites

- Python 3.9 or newer.
- AWS credentials configured locally.
- Access to Amazon S3, AWS Glue, Amazon Athena, and Amazon Bedrock in `us-east-1`.
- An IAM role named `SigmaGlueServiceRole` that AWS Glue can assume.
- Athena query result writes allowed to `s3://sigma-apex-bucket-4291/athena-results/`.
- Bedrock model access enabled for `us.amazon.nova-lite-v1:0`.

## Local Setup

From the project folder:

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

Run the dashboard:

```bash
streamlit run app.py
```

## How To Use The Dashboard

1. Open the **Setup Pipeline** tab.
2. Click **Deploy Pipeline** to create the S3 bucket, upload scripts and reference data, create the Glue job, and create Athena tables.
3. Open the **Daily Load** tab.
4. Select a day and run the ETL load.
5. Review the data quality metrics and AI assessment.
6. Open the **Ask Your Data** tab.
7. Ask a question such as:

```text
Top 5 cities by revenue
Daily order trend
High value orders per day
Average order amount by city
```

8. Open the **Pipeline Health** tab to view revenue, order volume, loaded partitions, and an AI-generated executive summary.

## Regenerating Sample Data

The project includes a synthetic data generator with multiple industry templates.

Interactive mode:

```bash
python data/generate_data.py
```

Non-interactive example for fintech/banking:

```bash
python data/generate_data.py --industry 7
```

The script writes new CSV files into the `data/` directory. Day 3 includes planted quality issues by design.

## Notes

- The app creates AWS resources from the UI, so review the constants before running it in a shared AWS account.
- The S3 bucket name must be globally unique. If `sigma-apex-bucket-4291` is unavailable, change `BUCKET` in `app.py`.
- The Glue job is recreated when the setup flow runs.
- Athena tables are external tables over CSV files in S3.
- Natural-language SQL generation depends on Bedrock availability and model access.
