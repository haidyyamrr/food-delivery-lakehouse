import pytest
from pyspark.sql import SparkSession

from food_pipeline import quality as q
from food_pipeline import transforms as t
from food_pipeline.generate import generate_files


@pytest.fixture(scope="session")
def spark():
    session = (
        SparkSession.builder.master("local[2]")
        .config("spark.sql.shuffle.partitions", 2)
        .config("spark.sql.ansi.enabled", True)  # strict mode, like Databricks serverless
        .getOrCreate()
    )
    yield session
    session.stop()


@pytest.fixture(scope="session")
def data(spark, tmp_path_factory):
    folder = str(tmp_path_factory.mktemp("raw"))
    generate_files(folder)
    raw = {n: t.read_raw_csv(spark, f"{folder}/{n}.csv")
           for n in ["customers", "restaurants", "orders"]}
    restaurants = t.clean_dimension(raw["restaurants"], "restaurant_id")
    return {
        "raw_orders": raw["orders"],
        "customers": t.clean_dimension(raw["customers"], "customer_id"),
        "restaurants": restaurants,
        "checked": t.check_orders(raw["orders"], restaurants),
    }


def test_duplicates_are_removed(data):
    assert data["raw_orders"].count() == 5100
    assert data["checked"].count() == 5000


def test_each_bad_row_is_rejected_with_a_reason(data):
    counts = {r["reject_reason"]: r["count"]
              for r in t.rejected_orders(data["checked"]).groupBy("reject_reason").count().collect()}
    assert counts == {"bad timestamp": 50, "missing customer": 50,
                      "bad amount": 50, "unknown restaurant": 50}


def test_status_text_is_cleaned(data):
    statuses = {r[0] for r in t.valid_orders(data["checked"]).select("status").distinct().collect()}
    assert statuses == {"delivered", "cancelled"}


def test_star_schema_keys_match(data):
    orders = t.valid_orders(data["checked"])
    fact = t.build_fact_orders(orders)
    q.assert_unique(fact, "order_id")
    q.assert_keys_exist(fact, data["customers"], "customer_id")
    q.assert_keys_exist(fact, data["restaurants"], "restaurant_id")
    q.assert_keys_exist(fact, t.build_dim_date(orders), "order_date")


def test_report_revenue_matches_fact(data):
    fact = t.build_fact_orders(t.valid_orders(data["checked"]))
    report = t.build_restaurant_performance(fact, data["restaurants"])
    expected = fact.where("status = 'delivered'").selectExpr("sum(amount_egp)").first()[0]
    assert report.selectExpr("sum(revenue_egp)").first()[0] == expected


def test_quality_check_catches_duplicates(spark):
    df = spark.createDataFrame([("O1",), ("O1",)], ["order_id"])
    with pytest.raises(ValueError):
        q.assert_unique(df, "order_id")
