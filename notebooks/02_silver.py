# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 2. Silver
# MAGIC Fixes types and text, removes duplicates, and moves bad orders to a separate table with a reason.

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath(".."))  # lets the notebook import food_pipeline

from food_pipeline import config
from food_pipeline import transforms as t
from food_pipeline import quality as q

# COMMAND ----------

for name, key in [("customers", "customer_id"), ("restaurants", "restaurant_id")]:
    clean = t.clean_dimension(spark.table(f"{config.DB}.bronze_{name}"), key)
    clean.write.mode("overwrite").saveAsTable(f"{config.DB}.silver_{name}")

# COMMAND ----------

checked = t.check_orders(
    spark.table(f"{config.DB}.bronze_orders"),
    spark.table(f"{config.DB}.silver_restaurants"),
)
t.valid_orders(checked).write.mode("overwrite").saveAsTable(f"{config.DB}.silver_orders")
t.rejected_orders(checked).write.mode("overwrite").saveAsTable(f"{config.DB}.rejected_orders")

# COMMAND ----------

orders = spark.table(f"{config.DB}.silver_orders")
q.assert_unique(orders, "order_id")
q.assert_no_nulls(orders, ["order_ts", "customer_id", "restaurant_id", "amount_egp"])
print("valid orders:", orders.count())
spark.table(f"{config.DB}.rejected_orders").groupBy("reject_reason").count().show()

# COMMAND ----------

display(spark.table("workspace.food_delivery.rejected_orders"))
