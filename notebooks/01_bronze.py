# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 1. Bronze
# MAGIC Loads each CSV into a table with no changes, so the original data can always be checked.

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath(".."))  # lets the notebook import food_pipeline

from food_pipeline import config
from food_pipeline.transforms import read_raw_csv

# COMMAND ----------

for name in ["customers", "restaurants", "orders"]:
    df = read_raw_csv(spark, f"{config.RAW_PATH}/{name}.csv")
    df.write.mode("overwrite").saveAsTable(f"{config.DB}.bronze_{name}")
    print(name, spark.table(f"{config.DB}.bronze_{name}").count())

# COMMAND ----------

display(spark.table("workspace.food_delivery.bronze_orders"))

# COMMAND ----------

display(spark.sql("""
    SELECT * FROM workspace.food_delivery.bronze_orders
    WHERE amount_egp LIKE '-%'
       OR order_ts = 'not a date'
       OR restaurant_id = 'R999'
       OR customer_id IS NULL
"""))
