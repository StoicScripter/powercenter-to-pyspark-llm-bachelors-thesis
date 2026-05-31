import os
from datetime import datetime

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, DecimalType, TimestampType
)
from delta import DeltaTable, configure_spark_with_delta_pip


SOURCE_DIR = "data/source"
TARGET_PATH = "output/results/DimProduct"
PRODUCT_PARQUET = os.path.join(SOURCE_DIR, "Product.parquet")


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

    # Constants
    load_ts_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    current_ts = F.to_timestamp(F.lit(load_ts_str))
    high_date = F.to_timestamp(F.lit("9999-12-31 00:00:00"))

    # Ensure target Delta path exists
    if not DeltaTable.isDeltaTable(spark, TARGET_PATH):
        (spark.createDataFrame([], tgt_schema)
              .write.format("delta").mode("overwrite").save(TARGET_PATH))

    # Read source
    src = spark.read.parquet(PRODUCT_PARQUET)

    # SQ_Product: select relevant cols and cast
    sq = src.select(
        F.col("Name").cast(StringType()).alias("Name"),
        F.col("ProductNumber").cast(StringType()).alias("ProductNumber"),
        F.col("Color").cast(StringType()).alias("Color"),
        F.col("ListPrice").cast(DecimalType(19, 4)).alias("ListPrice"),
    )

    # Lookup on current rows
    dim_current = (
        spark.read.format("delta").load(TARGET_PATH)
        .where(F.col("Status") == F.lit("Current"))
        .select(
            F.col("ProductKey").alias("LKP_ProductKey"),
            F.col("EnglishProductName").alias("LKP_EnglishProductName"),
            F.col("Color").alias("LKP_Color"),
            F.col("ListPrice").alias("LKP_ListPrice"),
            F.col("ProductAlternateKey").alias("LKP_ProductAlternateKey"),
        )
    )

    joined = sq.join(
        dim_current,
        sq["ProductNumber"] == dim_current["LKP_ProductAlternateKey"],
        "left",
    ).drop("LKP_ProductAlternateKey")

    # Detect changes
    name_trim = F.trim(F.col("Name"))
    lkp_name_trim = F.trim(F.col("LKP_EnglishProductName"))

    is_row_new = F.when(F.col("LKP_ProductKey").isNull(), F.lit(1)).otherwise(F.lit(0))

    name_diff = F.when(name_trim.eqNullSafe(lkp_name_trim), F.lit(1)).otherwise(F.lit(0))
    color_diff = F.when(F.col("Color").eqNullSafe(F.col("LKP_Color")), F.lit(1)).otherwise(F.lit(0))
    price_diff = F.when(
        F.round(F.col("ListPrice"), 2).eqNullSafe(F.round(F.col("LKP_ListPrice"), 2)),
        F.lit(1),
    ).otherwise(F.lit(0))

    is_row_changed = F.when(
        F.col("LKP_ProductKey").isNotNull() &
        ((name_diff == 0) | (color_diff == 0) | (price_diff == 0)),
        F.lit(1),
    ).otherwise(F.lit(0))

    detected = joined.withColumn("O_IsRowNew", is_row_new) \
                     .withColumn("O_IsRowChanged", is_row_changed) \
                     .withColumn("O_CurrentDate", current_ts) \
                     .withColumn("O_HighDate", high_date) \
                     .withColumn("O_Status_Current", F.lit("Current")) \
                     .withColumn("O_Status_Expired", F.lit("Expired"))

    # Router: split into INSERT (new or changed) and UPDATE_OLD (changed)
    insert_rows = detected.where((F.col("O_IsRowNew") == 1) | (F.col("O_IsRowChanged") == 1))
    update_rows = detected.where(F.col("O_IsRowChanged") == 1)

    # Determine next surrogate key starting point
    existing = spark.read.format("delta").load(TARGET_PATH)
    max_key_row = existing.agg(F.coalesce(F.max("ProductKey"), F.lit(0)).alias("mx")).collect()
    max_key = max_key_row[0]["mx"] if max_key_row else 0

    w = Window.orderBy(F.col("ProductNumber"))
    inserts_final = insert_rows.withColumn(
        "ProductKey",
        (F.row_number().over(w) + F.lit(max_key)).cast(IntegerType()),
    ).select(
        F.col("ProductKey"),
        F.col("ProductNumber").alias("ProductAlternateKey"),
        F.col("Name").alias("EnglishProductName"),
        F.col("Color").alias("Color"),
        F.col("ListPrice").alias("ListPrice"),
        F.col("O_CurrentDate").alias("StartDate"),
        F.col("O_HighDate").alias("EndDate"),
        F.col("O_Status_Current").alias("Status"),
    )

    updates_final = update_rows.select(
        F.col("LKP_ProductKey").cast(IntegerType()).alias("ProductKey"),
        F.col("O_CurrentDate").alias("EndDate"),
        F.col("O_Status_Expired").alias("Status"),
    )

    dim = DeltaTable.forPath(spark, TARGET_PATH)

    # 1) Expire old current versions for changed rows
    if not updates_final.isEmpty():
        (dim.alias("dim")
            .merge(
                updates_final.alias("upd"),
                "dim.ProductKey = upd.ProductKey AND dim.Status = 'Current'",
            )
            .whenMatchedUpdate(set={
                "EndDate": "upd.EndDate",
                "Status": "upd.Status",
            })
            .execute())

    # 2) Insert new/changed rows as new current versions
    if not inserts_final.isEmpty():
        dim2 = DeltaTable.forPath(spark, TARGET_PATH)
        (dim2.alias("dim")
             .merge(
                 inserts_final.alias("ins"),
                 "dim.ProductKey = ins.ProductKey",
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

    spark.stop()


if __name__ == "__main__":
    main()
