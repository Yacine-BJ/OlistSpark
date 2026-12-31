# Olist Spark ETL

<img src="docs/assets/banner.svg" alt="Olist Spark ETL: raw e-commerce CSV files to a MySQL star schema" width="100%">

A PySpark pipeline that turns the public Olist dataset of Brazilian e-commerce orders into a star schema in MySQL, ready for reporting.

## How it works

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/architecture-dark.svg">
  <img src="docs/assets/architecture-light.svg" alt="CSV files are extracted, transformed and loaded into MySQL" width="100%">
</picture>

- **Extract:** reads eight CSV files with an explicit schema for each one.
- **Transform:** gives product categories a numeric key, adds locations to customers and sellers, and builds the dimension and fact tables.
- **Load:** writes each table to MySQL over JDBC in overwrite mode, so the job can be run again.

## Data model

| Table | Type | Content |
|---|---|---|
| `fact_orders` | Fact | Status and dates of each order |
| `fact_order_items` | Fact | Products, sellers, prices and freight |
| `fact_order_payments` | Fact | Payment type, instalments and value |
| `dim_customer` | Dimension | City, state and coordinates |
| `dim_seller` | Dimension | City, state and coordinates |
| `dim_product` | Dimension | Category key, size and weight |
| `dim_product_category` | Dimension | Category names in Portuguese and English |

The source files hold 99,441 orders, 112,650 order items and 32,951 products. They support questions on sales by category or region, payment methods and delivery times.

## Quick start

You need Docker and Make.

```bash
docker compose up -d
make pypi-landing
```

This starts Spark and MySQL, then runs `src/landing.py`, which does the whole extract, transform and load. MySQL is available on `localhost:3308`.

## Project layout

```text
data/                Olist CSV files
notebooks/EDA.ipynb  data exploration
src/landing.py       the ETL job
src/staging.py       placeholder for a staging layer
docker-compose.yml   Spark and MySQL
```

## Limits

- The geolocation file has many rows per postcode. The join keeps them all, so `dim_customer` and `dim_seller` contain repeated customers and sellers. Averaging the coordinates per postcode before the join would fix this.
- The review file is included but not loaded yet.
- The passwords in the Compose file are for local use only.
