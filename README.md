## ETL Pipeline with PySpark and MySQL

This project implements an end-to-end ETL (Extract, Transform, Load) pipeline using Apache Spark for distributed data processing and MySQL as the target data warehouse. It is based on the Brazilian E-Commerce Public Dataset (Olist) and demonstrates how to build a structured data warehouse using a star schema model.

## Project Overview

The pipeline reads raw CSV data, applies schema definitions, performs data cleaning and transformations, and loads the processed data into MySQL. The resulting data warehouse can support analytical queries for business intelligence and reporting.

## Features

Schema Definition: Explicit schema definitions for each dataset to ensure consistent data ingestion.

Data Extraction: Reading raw CSV files into Spark DataFrames with enforced schemas.

# Data Transformation:

Normalization of product categories with surrogate keys.

Enrichment of customer and seller tables with geolocation data.

Construction of dimension and fact tables following a star schema approach.

Data Loading: Writing transformed data to MySQL tables through JDBC, using overwrite mode for idempotent runs.

Error Handling: Basic exception handling and informative messages during the load process.

## Data Model

The pipeline creates the following tables in MySQL:

Dimension tables: dim_customer, dim_seller, dim_product, dim_product_category

Fact tables: fact_orders, fact_order_items, fact_order_payments

## Workflow

Extract: Read raw CSV data into Spark DataFrames.

Transform: Apply schema validation, data cleaning, and star schema modeling.

Load: Persist the final DataFrames into MySQL tables.

## Technology Stack

Apache Spark (PySpark) for distributed data processing

Python for pipeline orchestration

MySQL for data warehouse storage

JDBC Connector for database integration

## Use Cases

The resulting data warehouse can be used for:

Sales analysis by product category, customer region, and seller region

Analysis of payment methods and installment patterns

Monitoring order fulfillment and delivery performance
