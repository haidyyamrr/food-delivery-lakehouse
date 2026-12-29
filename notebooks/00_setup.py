# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 0. Setup
# MAGIC Creates the schema and a volume (a folder for files), then writes the synthetic CSV files.

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath(".."))  # lets the notebook import food_pipeline

from food_pipeline import config
from food_pipeline.generate import generate_files

# COMMAND ----------

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {config.DB}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {config.DB}.raw")
generate_files(config.RAW_PATH)
print(os.listdir(config.RAW_PATH))
