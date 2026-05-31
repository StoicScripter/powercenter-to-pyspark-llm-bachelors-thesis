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
    spark.sparkContext.setLogLevel("ERROR")

    tgt_schema = target_schema()

    # Load source (Product.parquet)
    product_path = os.path.join(SOURCE_DIR, "Product.parquet")
    src = spark.read.parquet(product_path)

    # SQ_Product: select fields, cast ListPrice to Decimal(19,4)
    sq = src.select(
        F.col("Name").cast(StringType()).alias("Name"),
        F.col("ProductNumber").cast(StringType()).alias("ProductNumber"),
        F.col("Color").cast(StringType()).alias("Color"),
        F.col("ListPrice").cast(DecimalType(19, 4)).alias("ListPrice"),
    )

    # Ensure target Delta table exists
    if not DeltaTable.isDeltaTable(spark, TARGET_PATH):
        empty = spark.createDataFrame([], tgt_schema)
        (empty.write.format("delta").mode("overwrite").save(TARGET_PATH))

    lookup_full = spark.read.format("delta").load(TARGET_PATH)

    # LOOKUP_DimProduct: filter Status='Current', join on ProductAlternateKey = ProductNumber
    lookup_current = (
        lookup_full.filter(F.col("Status") == F.lit("Current"))
        .select(
            F.col("ProductKey").alias("LKP_ProductKey"),
            F.col("ProductAlternateKey").alias("LKP_ProductAlternateKey"),
            F.col("EnglishProductName").alias("LKP_EnglishProductName"),
            F.col("Color").alias("LKP_Color"),
            F.col("ListPrice").alias("LKP_ListPrice"),
        )
    )

    joined = sq.join(
        lookup_current,
        sq["ProductNumber"] == lookup_current["LKP_ProductAlternateKey"],
        "left",
    ).drop("LKP_ProductAlternateKey")

    # Timestamps
    load_ts_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    current_ts = F.to_timestamp(F.lit(load_ts_str))
    high_date = F.to_timestamp(F.lit("9999-12-31 00:00:00"))

    # EXP_DETECT_CHANGES
    name_trim = F.trim(F.col("Name"))
    lkp_name_trim = F.trim(F.col("LKP_EnglishProductName"))

    name_equal = F.coalesce(name_trim, F.lit("")) == F.coalesce(lkp_name_trim, F.lit(""))
    color_equal = F.coalesce(F.col("Color"), F.lit("__NULL__")) == F.coalesce(F.col("LKP_Color"), F.lit("__NULL__"))
    price_equal = F.coalesce(F.round(F.col("ListPrice"), 2), F.lit(0)) == F.coalesce(F.round(F.col("LKP_ListPrice"), 2), F.lit(0))

    is_row_new = F.when(F.col("LKP_ProductKey").isNull(), F.lit(1)).otherwise(F.lit(0))
    is_row_changed = F.when(
        F.col("LKP_ProductKey").isNotNull() &
        (~name_equal | ~color_equal | ~price_equal),
        F.lit(1),
    ).otherwise(F.lit(0))

    enriched = joined.withColumn("O_IsRowNew", is_row_new) \
                     .withColumn("O_IsRowChanged", is_row_changed) \
                     .withColumn("O_CurrentDate", current_ts) \
                     .withColumn("O_HighDate", high_date) \
                     .withColumn("O_Status_Current", F.lit("Current")) \
                     .withColumn("O_Status_Expired", F.lit("Expired"))

    enriched.cache()

    # Router: New rows (insert new) and Changed rows (insert new version + expire old)
    new_rows = enriched.filter(F.col("O_IsRowNew") == 1)
    changed_rows = enriched.filter(F.col("O_IsRowChanged") == 1)

    # Determine starting surrogate key
    max_key_row = lookup_full.agg(F.max("ProductKey").alias("max_key")).collect()
    max_key = max_key_row[0]["max_key"] if max_key_row and max_key_row[0]["max_key"] is not None else 0

    # Inserts: new + changed (new version)
    inserts_src = new_rows.unionByName(changed_rows)

    w = Window.orderBy("ProductNumber")
    inserts_with_key = inserts_src.withColumn(
        "ProductKey",
        (F.row_number().over(w) + F.lit(max_key)).cast(IntegerType())
    )

    insert_df = inserts_with_key.select(
        F.col("ProductKey"),
        F.col("ProductNumber").alias("ProductAlternateKey"),
        F.col("Name").alias("EnglishProductName"),
        F.col("Color"),
        F.col("ListPrice"),
        F.col("O_CurrentDate").alias("StartDate"),
        F.col("O_HighDate").alias("EndDate"),
        F.col("O_Status_Current").alias("Status"),
    )

    # Updates: expire old versions for changed rows
    update_df = changed_rows.select(
        F.col("LKP_ProductKey").alias("ProductKey"),
        F.col("O_CurrentDate").alias("EndDate"),
        F.col("O_Status_Expired").alias("Status"),
    )

    delta_tbl = DeltaTable.forPath(spark, TARGET_PATH)

    # Apply updates first (expire old rows)
    if update_df.limit(1).count() > 0:
        (delta_tbl.alias("dim")
            .merge(
                update_df.alias("upd"),
                "dim.ProductKey = upd.ProductKey"
            )
            .whenMatchedUpdate(set={
                "EndDate": "upd.EndDate",
                "Status": "upd.Status",
            })
            .execute())

    # Apply inserts
    if insert_df.limit(1).count() > 0:
        insert_sorted = insert_df.orderBy("ProductKey")
        (delta_tbl.alias("dim")
            .merge(
                insert_sorted.alias("ins"),
                "dim.ProductKey = ins.ProductKey AND dim.Status = ins.Status AND dim.Status = 'Current' AND ins.Status = 'Current' AND 1=0"
            )
            .whenNotMatchedInsert(values={
                "ProductKey": "ins.ProductKey",
                "ProductAlternateKey": "ins.ProductAlternateKey",
                "EnglishProductName": "ins.EnglishProductName",
                "Color": "ins.Color",
                "ListPrice": "ins.ListPrice",
                "StartDate": "ins.StartDate",
                "EndDate": "ins.EndDate",
                "Status": "ins.Status",
            })
            .execute())

    enriched.unpersist()
    spark.stop()


if __name__ == "__main__":
    main()
