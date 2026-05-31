import os
from datetime import datetime

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, DecimalType, TimestampType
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
        .config("spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog")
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


def main():
    spark = build_spark()

    load_ts_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    current_ts = F.to_timestamp(F.lit(load_ts_str))
    high_date = F.to_timestamp(F.lit("9999-12-31 00:00:00"))

    tgt_schema = target_schema()

    # Source
    src_path = os.path.join(SOURCE_DIR, "Product.parquet")
    product_df = spark.read.parquet(src_path).select(
        F.col("Name").cast(StringType()).alias("Name"),
        F.col("ProductNumber").cast(StringType()).alias("ProductNumber"),
        F.col("Color").cast(StringType()).alias("Color"),
        F.col("ListPrice").cast(DecimalType(19, 4)).alias("ListPrice"),
    )

    # Lookup (existing target with Status = 'Current')
    if DeltaTable.isDeltaTable(spark, TARGET_PATH):
        target_existing = spark.read.format("delta").load(TARGET_PATH)
    else:
        target_existing = spark.createDataFrame([], tgt_schema)
        (spark.createDataFrame([], tgt_schema)
              .write.format("delta").mode("overwrite").save(TARGET_PATH))

    lookup_df = (
        target_existing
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
    joined = product_df.join(
        lookup_df,
        product_df["ProductNumber"] == lookup_df["LKP_ProductAlternateKey"],
        "left"
    )

    # EXP_DETECT_CHANGES
    name_trim = F.trim(F.col("Name"))
    lkp_name_trim = F.trim(F.col("LKP_EnglishProductName"))

    is_row_new = F.when(F.col("LKP_ProductKey").isNull(), F.lit(1)).otherwise(F.lit(0))

    name_changed = F.when(name_trim.eqNullSafe(lkp_name_trim), F.lit(1)).otherwise(F.lit(0))
    color_changed = F.when(F.col("Color").eqNullSafe(F.col("LKP_Color")), F.lit(1)).otherwise(F.lit(0))
    price_changed = F.when(
        F.round(F.col("ListPrice"), 2).eqNullSafe(F.round(F.col("LKP_ListPrice"), 2)),
        F.lit(1)
    ).otherwise(F.lit(0))

    is_row_changed = F.when(
        F.col("LKP_ProductKey").isNotNull() &
        ((name_changed == 0) | (color_changed == 0) | (price_changed == 0)),
        F.lit(1)
    ).otherwise(F.lit(0))

    enriched = joined.withColumn("O_IsRowNew", is_row_new) \
                     .withColumn("O_IsRowChanged", is_row_changed)

    # Router: split into INSERT (new or changed) and UPDATE_OLD (changed)
    insert_rows = enriched.filter((F.col("O_IsRowNew") == 1) | (F.col("O_IsRowChanged") == 1))
    update_old_rows = enriched.filter(F.col("O_IsRowChanged") == 1)

    # Surrogate key generation for inserts (continue from max existing)
    if target_existing.limit(1).count() > 0:
        max_key_row = target_existing.agg(F.max("ProductKey").alias("mx")).collect()
        current_max = max_key_row[0]["mx"] or 0
    else:
        current_max = 0

    w = Window.orderBy(F.col("ProductNumber"))
    inserts_with_key = (
        insert_rows
        .withColumn("ProductKey", (F.row_number().over(w) + F.lit(current_max)).cast(IntegerType()))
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

    # Updates: close old versions
    updates_df = update_old_rows.select(
        F.col("LKP_ProductKey").cast(IntegerType()).alias("ProductKey"),
        current_ts.alias("EndDate"),
        F.lit("Expired").alias("Status"),
    )

    # MERGE updates into target
    dim_table = DeltaTable.forPath(spark, TARGET_PATH)

    if updates_df.limit(1).count() > 0:
        (dim_table.alias("dim")
            .merge(
                updates_df.alias("upd"),
                "dim.ProductKey = upd.ProductKey AND dim.Status = 'Current'"
            )
            .whenMatchedUpdate(set={
                "EndDate": "upd.EndDate",
                "Status": "upd.Status",
            })
            .execute())

    # Append inserts (new records and new versions of changed records)
    inserts_sorted = inserts_with_key.orderBy("ProductKey")
    if inserts_sorted.limit(1).count() > 0:
        (inserts_sorted
            .select(
                "ProductKey", "ProductAlternateKey", "EnglishProductName",
                "Color", "ListPrice", "StartDate", "EndDate", "Status"
            )
            .write.format("delta").mode("append").save(TARGET_PATH))

    spark.stop()


if __name__ == "__main__":
    main()
