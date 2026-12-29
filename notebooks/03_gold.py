# Databricks notebook source
# MAGIC %md
# MAGIC # 3. Gold
# MAGIC Builds a star schema (one fact table, three dimensions) and a restaurant report.

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath(".."))  # lets the notebook import food_pipeline

from food_pipeline import config
from food_pipeline import transforms as t
from food_pipeline import quality as q

# COMMAND ----------

orders = spark.table(f"{config.DB}.silver_orders")
tables = {
    "dim_customer": spark.table(f"{config.DB}.silver_customers"),
    "dim_restaurant": spark.table(f"{config.DB}.silver_restaurants"),
    "dim_date": t.build_dim_date(orders),
    "fact_orders": t.build_fact_orders(orders),
}
for name, df in tables.items():
    df.write.mode("overwrite").saveAsTable(f"{config.DB}.{name}")

# COMMAND ----------

fact = spark.table(f"{config.DB}.fact_orders")
q.assert_keys_exist(fact, spark.table(f"{config.DB}.dim_customer"), "customer_id")
q.assert_keys_exist(fact, spark.table(f"{config.DB}.dim_restaurant"), "restaurant_id")
q.assert_keys_exist(fact, spark.table(f"{config.DB}.dim_date"), "order_date")

# COMMAND ----------

report = t.build_restaurant_performance(fact, spark.table(f"{config.DB}.dim_restaurant"))
report.write.mode("overwrite").saveAsTable(f"{config.DB}.restaurant_performance")

# COMMAND ----------

# The same kind of question, answered in SQL on the star schema.
spark.sql(f"""
    SELECT r.cuisine, d.is_weekend, COUNT(*) AS orders, SUM(f.amount_egp) AS revenue_egp
    FROM {config.DB}.fact_orders f
    JOIN {config.DB}.dim_restaurant r ON f.restaurant_id = r.restaurant_id
    JOIN {config.DB}.dim_date d ON f.order_date = d.order_date
    WHERE f.status = 'delivered'
    GROUP BY r.cuisine, d.is_weekend
    ORDER BY revenue_egp DESC
""").show()
