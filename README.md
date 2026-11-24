# AWS Glue + Databricks ETL Pipeline

Hands-on data engineering project: clean messy order data with AWS Glue (PySpark), provision everything with Terraform, and load the result into a Databricks Delta table.

## Architecture

```
Raw CSV (S3) → AWS Glue PySpark job → Curated Parquet (S3) + Quarantine (S3)
             → Databricks Free Edition (Unity Catalog Volume) → Delta table (MERGE INTO)
```

## Tech Stack
- AWS S3, AWS Glue (PySpark), IAM
- Terraform (Infrastructure as Code)
- Databricks Free Edition (Unity Catalog, Delta Lake)

## Features
- Data cleaning: trim, standardize case, type casting
- Quarantine pattern: bad records are separated, not dropped
- Deduplication by `order_id`
- Idempotent loads using Delta `MERGE INTO`

## Project Structure
```
data/          sample messy CSV
scripts/       Glue PySpark script
databricks/    Delta load SQL
*.tf           Terraform configuration
```

## How to Run
1. `terraform init && terraform apply`
2. Start the Glue job: `aws glue start-job-run --job-name hands-on-etl-clean-orders`
3. Download the curated Parquet output and upload it to a Databricks Volume
4. Run `databricks/load_delta_table.sql`
5. Clean up: `terraform destroy`

## Cost Note
A single Glue run costs roughly $0.03 to $0.06. Always run `terraform destroy` when finished.

## Status
In progress. Built step by step as a learning project.
