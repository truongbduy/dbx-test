# Databricks notebook source
import re

from pyspark.sql import Window
from pyspark.sql import functions as F

dbutils.widgets.text("catalog", "retail_dev")
catalog = dbutils.widgets.get("catalog")
if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", catalog):
    raise ValueError("Expected a simple Unity Catalog catalog name.")

silver = f"`{catalog}`.silver_vault"
bronze = spark.table(f"`{catalog}`.bronze.raw_orders")
orders = (
    bronze.where(
        F.col("_rescued_data").isNull()
        & F.col("order_id").isNotNull()
        & F.col("customer_id").isNotNull()
    )
    .select(
        "order_id", "customer_id", "order_status", "order_total_vnd",
        "order_date", "batch_id", F.col("ingested_at").alias("load_dts"),
        F.col("source_file").alias("record_src"),
    )
    .distinct()
)

# The lab source supplies at most one distinct observation per order and batch.
if orders.where("batch_id IS NULL OR load_dts IS NULL OR record_src IS NULL").take(1):
    raise ValueError("Bronze orders require batch_id, ingested_at and source_file.")

if orders.groupBy("order_id", "batch_id").count().where("count > 1").take(1):
    raise ValueError("Conflicting observations for the same order and batch.")

orders = (
    orders.withColumn("order_hk", F.sha2("order_id", 256))
    .withColumn("customer_hk", F.sha2("customer_id", 256))
)
load_order = [F.col(name).asc() for name in ("load_dts", "batch_id", "record_src")]
metadata = ("load_dts", "record_src")


def first_observation(frame, *keys):
    window = Window.partitionBy(*keys).orderBy(*load_order, "order_id", "customer_id")
    return frame.withColumn("_row", F.row_number().over(window)).where("_row = 1").drop("_row")


def merge_new_rows(name, frame, keys):
    table = f"{silver}.{name}"
    columns = ", ".join(f"`{field.name}` {field.dataType.simpleString()}" for field in frame.schema)
    spark.sql(f"CREATE TABLE IF NOT EXISTS {table} ({columns}) USING DELTA")

    frame.createOrReplaceTempView("silver_order_vault_source")
    match = " AND ".join(f"target.`{key}` = source.`{key}`" for key in keys)
    metrics = spark.sql(f"""
        MERGE INTO {table} AS target
        USING silver_order_vault_source AS source
        ON {match}
        WHEN NOT MATCHED THEN INSERT *
    """).collect()
    print(f"{name}: {metrics}")


hub_order = first_observation(orders, "order_id").select("order_hk", "order_id", *metadata)
hub_customer = first_observation(orders, "customer_id").select(
    "customer_hk", "customer_id", *metadata
)
link = (
    first_observation(orders, "customer_id", "order_id")
    .withColumn(
        "customer_order_hk",
        F.sha2(F.to_json(F.struct("customer_hk", "order_hk")), 256),
    )
    .select("customer_order_hk", "customer_hk", "order_hk", *metadata)
)

# Recompute consecutive changes from Bronze's retained ingestion history.
attributes = ("order_status", "order_total_vnd", "order_date")
history = Window.partitionBy("order_hk").orderBy(*load_order)
sat_order = (
    orders.withColumn(
        "hashdiff",
        F.sha2(F.to_json(F.struct(*attributes), {"ignoreNullFields": "false"}), 256),
    )
    .withColumn("previous_hashdiff", F.lag("hashdiff").over(history))
    .where(F.col("previous_hashdiff").isNull() | (F.col("hashdiff") != F.col("previous_hashdiff")))
    .select("order_hk", *attributes, "hashdiff", *metadata, "batch_id")
)

merge_new_rows("hub_order", hub_order, ("order_id",))
merge_new_rows("hub_customer", hub_customer, ("customer_id",))
merge_new_rows("link_customer_order", link, ("customer_hk", "order_hk"))
merge_new_rows("sat_order", sat_order, ("order_hk", "batch_id"))
