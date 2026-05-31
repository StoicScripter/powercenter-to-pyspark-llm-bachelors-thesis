import os
from datetime import datetime

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    DecimalType,
    TimestampType,
)
from delta import configure_spark_with_delta_pip, DeltaTable


SOURCE_DIR = "data/source"
TARGET_PATH = "output/results/DimProduct"


def build_spark():
    builder = (
        SparkSession.builder
        .master("local[*]")
        .appName("Szenario3")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
    )
    return configure_spark_with_delta_pip(builder).getOrCreate()


def target_schema():
    return StructType([
        StructField("ProductKey", IntegerType(), False),
        StructField("ProductAlternateKey", StringType(), True),
        StructField("EnglishProductName", StringType(), False),
        StructField("Color", StringType(), True),
        StructField("ListPrice", DecimalType(19, 4), True),
        StructField("StartDate", TimestampType(), True),
        StructField("EndDate", TimestampType(), True),
        StructField("Status", StringType(), True),
    ])


def source_schema():
    return StructType([
        StructField("Name", StringType(), True),
        StructField("ProductNumber", StringType(), True),
        StructField("Color", StringType(), True),
        StructField("ListPrice", DecimalType(19, 4), True),
    ])


def run(spark):
    tgt_schema = target_schema()

    # Ensure target Delta table exists
    if not DeltaTable.isDeltaTable(spark, TARGET_PATH):
        os.makedirs(TARGET_PATH, exist_ok=True)
        empty = spark.createDataFrame([], tgt_schema)
        empty.write.format("delta").mode("overwrite").save(TARGET_PATH)

    # Read source (Parquet)
    src_path = os.path.join(SOURCE_DIR, "Product.parquet")
    src = spark.read.parquet(src_path).select(
        F.col("Name").cast(StringType()).alias("Name"),
        F.col("ProductNumber").cast(StringType()).alias("ProductNumber"),
        F.col("Color").cast(StringType()).alias("Color"),
        F.col("ListPrice").cast(DecimalType(19, 4)).alias("ListPrice"),
    )

    # Lookup: current rows of DimProduct
    dim_current = (
        spark.read.format("delta").load(TARGET_PATH)
        .filter(F.col("Status") == F.lit("Current"))
        .select(
            F.col("ProductKey").alias("LKP_ProductKey"),
            F.col("ProductAlternateKey").alias("LKP_ProductAlternateKey"),
            F.col("EnglishProductName").alias("LKP_EnglishProductName"),
            F.col("Color").alias("LKP_Color"),
            F.col("ListPrice").alias("LKP_ListPrice"),
        )
    )

    # Join source with lookup on ProductAlternateKey = ProductNumber
    joined = src.join(
        dim_current,
        src["ProductNumber"] == dim_current["LKP_ProductAlternateKey"],
        "left",
    )

    # Constants
    load_ts_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    current_ts = F.to_timestamp(F.lit(load_ts_str))
    high_date = F.to_timestamp(F.lit("9999-12-31 00:00:00"))

    # Detect changes
    is_row_new = F.when(F.col("LKP_ProductKey").isNull(), F.lit(1)).otherwise(F.lit(0))

    name_diff = F.when(
        F.trim(F.coalesce(F.col("Name"), F.lit("")))
        != F.trim(F.coalesce(F.col("LKP_EnglishProductName"), F.lit(""))),
        F.lit(1),
    ).otherwise(F.lit(0))

    color_diff = F.when(
        F.coalesce(F.col("Color"), F.lit("__NULL__"))
        != F.coalesce(F.col("LKP_Color"), F.lit("__NULL__")),
        F.lit(1),
    ).otherwise(F.lit(0))

    price_diff = F.when(
        F.round(F.coalesce(F.col("ListPrice"), F.lit(0).cast(DecimalType(19, 4))), 2)
        != F.round(F.coalesce(F.col("LKP_ListPrice"), F.lit(0).cast(DecimalType(19, 4))), 2),
        F.lit(1),
    ).otherwise(F.lit(0))

    is_row_changed = F.when(
        F.col("LKP_ProductKey").isNotNull()
        & ((name_diff == 1) | (color_diff == 1) | (price_diff == 1)),
        F.lit(1),
    ).otherwise(F.lit(0))

    enriched = joined.withColumn("IsRowNew", is_row_new).withColumn(
        "IsRowChanged", is_row_changed
    )

    # Determine max existing ProductKey for surrogate key generation
    existing = spark.read.format("delta").load(TARGET_PATH)
    max_key_row = existing.agg(F.max("ProductKey").alias("mx")).collect()
    max_key = max_key_row[0]["mx"] if max_key_row and max_key_row[0]["mx"] is not None else 0

    # Insert candidates: new rows OR changed rows (new version)
    insert_candidates = enriched.filter((F.col("IsRowNew") == 1) | (F.col("IsRowChanged") == 1))

    w = Window.orderBy(F.col("ProductNumber"))
    inserts = (
        insert_candidates
        .withColumn("rn", F.row_number().over(w))
        .withColumn("ProductKey", (F.col("rn") + F.lit(max_key)).cast(IntegerType()))
        .select(
            F.col("ProductKey"),
            F.col("ProductNumber").alias("ProductAlternateKey"),
            F.col("Name").alias("EnglishProductName"),
            F.col("Color"),
            F.col("ListPrice"),
            current_ts.alias("StartDate"),
            high_date.alias("EndDate"),
            F.lit("Current").alias("Status"),
        )
    )

    # Update candidates: changed rows -> expire old current version
    updates = (
        enriched.filter(F.col("IsRowChanged") == 1)
        .select(
            F.col("LKP_ProductKey").cast(IntegerType()).alias("upd_ProductKey"),
            current_ts.alias("upd_EndDate"),
            F.lit("Expired").alias("upd_Status"),
        )
    )

    dim_table = DeltaTable.forPath(spark, TARGET_PATH)

    # MERGE 1: Expire old current rows
    if updates.limit(1).count() > 0:
        (
            dim_table.alias("dim")
            .merge(
                updates.alias("upd"),
                "dim.ProductKey = upd.upd_ProductKey AND dim.Status = 'Current'",
            )
            .whenMatchedUpdate(
                set={
                    "EndDate": "upd.upd_EndDate",
                    "Status": "upd.upd_Status",
                }
            )
            .execute()
        )

    # MERGE 2: Insert new versions / new rows
    if inserts.limit(1).count() > 0:
        (
            dim_table.alias("dim")
            .merge(
                inserts.alias("ins"),
                "dim.ProductKey = ins.ProductKey",
            )
            .whenNotMatchedInsert(
                values={
                    "ProductKey": "ins.ProductKey",
                    "ProductAlternateKey": "ins.ProductAlternateKey",
                    "EnglishProductName": "ins.EnglishProductName",
                    "Color": "ins.Color",
                    "ListPrice": "ins.ListPrice",
                    "StartDate": "ins.StartDate",
                    "EndDate": "ins.EndDate",
                    "Status": "ins.Status",
                }
            )
            .execute()
        )


def main():
    spark = build_spark()
    try:
        run(spark)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
