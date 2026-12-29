# Food Delivery Lakehouse

A Databricks pipeline that turns messy food delivery orders into a tested star schema, using PySpark, SQL and Delta tables.

The data is synthetic. The generator adds deliberate mistakes (duplicates, missing customers, negative amounts, unreadable dates, unknown restaurants) so the pipeline has real cleaning to do.

## How it works

```
CSV files -> Bronze (raw copy) -> Silver (clean) -> Gold (star schema + report)
                                      |
                                      +-> rejected_orders (bad rows + reason)
```

| Step | Notebook | What it does |
|---|---|---|
| Setup | `00_setup` | Creates the schema and volume, writes the CSV files |
| Bronze | `01_bronze` | Loads each file unchanged, as text |
| Silver | `02_silver` | Fixes types, removes duplicates, separates bad rows |
| Gold | `03_gold` | Builds `fact_orders`, three dimensions and `restaurant_performance` |

The logic lives in `food_pipeline/`, so the same code runs in Databricks and in the tests.

## Run it on Databricks Free Edition

1. In Databricks, choose **Workspace > Create > Git folder** and paste this repository's URL.
2. Open the notebooks in `notebooks/` and run them in order, `00` to `03`, on serverless compute.
3. Look at the tables in **Catalog > workspace > food_delivery**.
4. To automate it, create a job with one task per notebook, each depending on the one before.

If your catalog is not called `workspace`, change `CATALOG` in `food_pipeline/config.py`.

## Run the tests

Needs Java 17 or later.

```
pip install -r requirements-dev.txt
python -m pytest
```

GitHub Actions runs the same tests on every push.

## Design choices

- **Bad rows are kept, not deleted.** Each one goes to `rejected_orders` with a reason.
- **Safe to run again.** Every table is overwritten, so a second run does not create duplicates.
- **Checks stop the job.** A duplicate order or a missing key raises an error before the report is built.

## Limits

It reloads everything on each run. The next step would be to load only new orders with a Delta `MERGE`.
