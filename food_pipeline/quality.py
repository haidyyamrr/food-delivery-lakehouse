"""Data quality checks. If one fails, the job stops before bad data reaches a report."""

from pyspark.sql import functions as F


def assert_unique(df, key):
    duplicates = df.groupBy(key).count().where("count > 1").count()
    if duplicates:
        raise ValueError(f"{duplicates} duplicated values in {key}")


def assert_no_nulls(df, columns):
    for column in columns:
        nulls = df.where(F.col(column).isNull()).count()
        if nulls:
            raise ValueError(f"{nulls} NULL values in {column}")


def assert_keys_exist(fact, dimension, key):
    """Every key in the fact table must exist in the dimension table."""
    orphans = fact.join(dimension, key, "left_anti").count()
    if orphans:
        raise ValueError(f"{orphans} rows have a {key} that is not in the dimension")
