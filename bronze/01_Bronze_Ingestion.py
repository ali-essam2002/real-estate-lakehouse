# Databricks notebook source
# MAGIC %md
# MAGIC # 1. Bronze Layer (Data Ingestion)
# MAGIC Reads raw files from Databricks Volumes.

# COMMAND ----------

import os
from pyspark.sql.functions import current_timestamp

catalog = "workspace"
schema = "default"
volume = "raw_real_estate"
table_prefix = f"{catalog}.{schema}.real_estate"
bronze_table = f"{table_prefix}_bronze"

print(f"Bronze Table: {bronze_table}")

# COMMAND ----------

# Bronze table is already populated from raw parquet files.
# Loading existing table for preview.

df_bronze = spark.read.table(bronze_table)
display(df_bronze)