"""All the business logic. Each function takes DataFrames and returns a DataFrame."""

from pyspark.sql import functions as F


# ---------- Bronze: keep the raw data exactly as it arrived ----------

def read_raw_csv(spark, path):
    """Read every column as text, so no bad value is lost, and stamp the load time."""
    return (
        spark.read.option("header", True).csv(path)
        .withColumn("ingested_at", F.current_timestamp())
    )


# ---------- Silver: clean, typed and checked ----------

def check_orders(bronze_orders, restaurants):
    """Clean and type the orders, then label each row with the reason it fails, if any."""
    known = restaurants.select("restaurant_id", F.lit(True).alias("is_known"))
    # try_ functions return NULL for bad values instead of stopping the whole job.
    typed = bronze_orders.select(
        F.trim("order_id").alias("order_id"),
        F.expr("try_to_timestamp(order_ts, 'yyyy-MM-dd HH:mm:ss')").alias("order_ts"),
        F.trim("customer_id").alias("customer_id"),
        F.trim("restaurant_id").alias("restaurant_id"),
        F.lower(F.trim("status")).alias("status"),
        F.expr("try_cast(amount_egp AS DECIMAL(10,2))").alias("amount_egp"),
        F.expr("try_cast(delivery_minutes AS INT)").alias("delivery_minutes"),
    )
    return (
        typed.dropDuplicates(["order_id"])
        .join(F.broadcast(known), "restaurant_id", "left")
        .withColumn(
            "reject_reason",
            F.when(F.col("order_ts").isNull(), "bad timestamp")
            .when(F.col("customer_id").isNull() | (F.col("customer_id") == ""), "missing customer")
            .when(F.col("amount_egp").isNull() | (F.col("amount_egp") <= 0), "bad amount")
            .when(F.col("is_known").isNull(), "unknown restaurant"),
        )
        .drop("is_known")
    )


def valid_orders(checked):
    return checked.where("reject_reason IS NULL").drop("reject_reason")


def rejected_orders(checked):
    return checked.where("reject_reason IS NOT NULL")


def clean_dimension(bronze, key):
    """One row per key, without the bronze load column."""
    return bronze.drop("ingested_at").dropDuplicates([key])


# ---------- Gold: a star schema and a reporting table ----------

def build_dim_date(orders):
    return (
        orders.select(F.to_date("order_ts").alias("order_date")).distinct()
        .withColumn("month", F.month("order_date"))
        .withColumn("day_name", F.date_format("order_date", "EEEE"))
        .withColumn("is_weekend", F.dayofweek("order_date").isin(6, 7))  # Friday, Saturday
    )


def build_fact_orders(orders):
    """One row per order: keys that point to the dimensions, plus the numbers to measure."""
    return orders.select(
        "order_id",
        F.to_date("order_ts").alias("order_date"),
        "customer_id",
        "restaurant_id",
        "status",
        "amount_egp",
        "delivery_minutes",
    )


def build_restaurant_performance(fact, dim_restaurant):
    delivered = F.col("status") == "delivered"
    return (
        fact.join(dim_restaurant, "restaurant_id")
        .groupBy("restaurant_id", "restaurant_name", "cuisine", "city")
        .agg(
            F.count("*").alias("total_orders"),
            F.sum(F.when(delivered, F.col("amount_egp")).otherwise(0)).alias("revenue_egp"),
            F.round(F.avg(F.when(delivered, F.col("delivery_minutes"))), 1)
            .alias("avg_delivery_minutes"),
            F.round(F.avg(F.when(delivered, 0).otherwise(1)), 3).alias("cancel_rate"),
        )
    )
