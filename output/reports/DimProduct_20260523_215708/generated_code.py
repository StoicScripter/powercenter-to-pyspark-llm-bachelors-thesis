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


def source_schema():
    return StructType([
        StructField("ProductID", IntegerType(), True),
        StructField("Name", StringType(), True),
        StructField("ProductNumber", StringType(), True),
        StructField("MakeFlag", IntegerType(), True),
        StructField("FinishedGoodsFlag", IntegerType(), True),
        StructField("Color", StringType(), True),
        StructField("SafetyStockLevel", IntegerType(), True),
        StructField("ReorderPoint", IntegerType(), True),
        StructField("StandardCost", DecimalType(19, 4), True),
        StructField("ListPrice", DecimalType(19, 4), True),
        StructField("Size", StringType(), True),
        StructField("SizeUnitMeasureCode", StringType(), True),
        StructField("WeightUnitMeasureCode", StringType(), True),
        StructField("Weight", DecimalType(18, 0), True),
        StructField("DaysToManufacture", IntegerType(), True),
        StructField("ProductLine", StringType(), True),
        StructField("Class", StringType(), True),
        StructField("Style", StringType(), True),
        StructField("ProductSubcategoryID", IntegerType(), True),
        StructField("ProductModelID", IntegerType(), True),
        StructField("SellStartDate", TimestampType(), True),
        StructField("SellEndDate", TimestampType(), True),
        StructField("DiscontinuedDate", TimestampType(), True),
        StructField("rowguid", StringType(), True),
        StructField("ModifiedDate", TimestampType(), True),
    ])


def run():
    spark = build_spark()
    spark.sparkContext.setLogLevel("ERROR")

    tgt_schema = target_schema()

    # Ensure delta target exists for MERGE
    if not DeltaTable.isDeltaTable(spark, TARGET_PATH):
        os.makedirs(TARGET_PATH, exist_ok=True)
        (spark.createDataFrame([], tgt_schema)
              .write.format("delta").mode("overwrite").save(TARGET_PATH))
        lookup_df = spark.createDataFrame([], tgt_schema)
    else:
        lookup_df = spark.read.format("delta").load(TARGET_PATH)

    # Read source
    src = spark.read.schema(source_schema()).parquet(f"{SOURCE_DIR}/Product.parquet")

    # SQ_Product: only Name, ProductNumber, Color, ListPrice
    sq = src.select("Name", "ProductNumber", "Color", "ListPrice")

    # Lookup against current rows only
    lkp_current = (lookup_df
                   .filter(F.col("Status") == F.lit("Current"))
                   .select(
                       F.col("ProductKey").alias("LKP_ProductKey"),
                       F.col("ProductAlternateKey").alias("LKP_ProductAlternateKey"),
                       F.col("EnglishProductName").alias("LKP_EnglishProductName"),
                       F.col("Color").alias("LKP_Color"),
                       F.col("ListPrice").alias("LKP_ListPrice"),
                   ))

    joined = sq.join(
        lkp_current,
        sq["ProductNumber"] == lkp_current["LKP_ProductAlternateKey"],
        "left"
    ).drop("LKP_ProductAlternateKey")

    # Constants
    load_ts_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    current_ts = F.to_timestamp(F.lit(load_ts_str))
    high_date = F.to_timestamp(F.lit("9999-12-31 00:00:00"))

    # EXP_DETECT_CHANGES
    name_eq = F.when(
        F.trim(F.col("Name")).eqNullSafe(F.trim(F.col("LKP_EnglishProductName"))), 1
    ).otherwise(0)
    color_eq = F.when(F.col("Color").eqNullSafe(F.col("LKP_Color")), 1).otherwise(0)
    price_eq = F.when(
        F.round(F.col("ListPrice"), 2).eqNullSafe(F.round(F.col("LKP_ListPrice"), 2)), 1
    ).otherwise(0)

    enriched = joined.withColumn(
        "O_IsRowNew", F.when(F.col("LKP_ProductKey").isNull(), F.lit(1)).otherwise(F.lit(0))
    ).withColumn(
        "O_IsRowChanged",
        F.when(
            F.col("LKP_ProductKey").isNotNull() &
            ((name_eq == 0) | (color_eq == 0) | (price_eq == 0)),
            F.lit(1)
        ).otherwise(F.lit(0))
    ).withColumn("O_CurrentDate", current_ts) \
     .withColumn("O_HighDate", high_date) \
     .withColumn("O_Status_Current", F.lit("Current")) \
     .withColumn("O_Status_Expired", F.lit("Expired"))

    # Router: insert group = new OR changed (changed => insert new version)
    inserts = enriched.filter((F.col("O_IsRowNew") == 1) | (F.col("O_IsRowChanged") == 1))
    # Update group = changed (expire old)
    updates = enriched.filter(F.col("O_IsRowChanged") == 1)

    # Determine current max ProductKey
    if lookup_df.isEmpty():
        max_key = 0
    else:
        mk_row = lookup_df.agg(F.max("ProductKey").alias("mx")).collect()
        max_key = mk_row[0]["mx"] if mk_row and mk_row[0]["mx"] is not None else 0

    # Surrogate key via row_number on business key (ProductNumber) - deterministic
    w = Window.orderBy("ProductNumber")
    insert_df = (inserts
                 .withColumn("rn", F.row_number().over(w))
                 .withColumn("ProductKey", (F.col("rn") + F.lit(max_key)).cast(IntegerType()))
                 .select(
                     F.col("ProductKey"),
                     F.col("ProductNumber").alias("ProductAlternateKey"),
                     F.col("Name").alias("EnglishProductName"),
                     F.col("Color"),
                     F.col("ListPrice"),
                     F.col("O_CurrentDate").alias("StartDate"),
                     F.col("O_HighDate").alias("EndDate"),
                     F.col("O_Status_Current").alias("Status"),
                 ))

    update_df = updates.select(
        F.col("LKP_ProductKey").alias("ProductKey"),
        F.col("O_CurrentDate").alias("EndDate"),
        F.col("O_Status_Expired").alias("Status"),
    )

    delta_tgt = DeltaTable.forPath(spark, TARGET_PATH)

    # 1) Expire old versions via MERGE
    if update_df.limit(1).count() > 0:
        (delta_tgt.alias("dim")
            .merge(update_df.alias("u"),
                   "dim.ProductKey = u.ProductKey AND dim.Status = 'Current'")
            .whenMatchedUpdate(set={
                "EndDate": "u.EndDate",
                "Status": "u.Status",
            })
            .execute())

    # 2) Insert new / changed versions via MERGE (insert-only)
    if insert_df.limit(1).count() > 0:
        (delta_tgt.alias("dim")
            .merge(insert_df.alias("i"),
                   "dim.ProductKey = i.ProductKey")
            .whenNotMatchedInsert(values={
                "ProductKey": "i.ProductKey",
                "ProductAlternateKey": "i.ProductAlternateKey",
                "EnglishProductName": "i.EnglishProductName",
                "Color": "i.Color",
                "ListPrice": "i.ListPrice",
                "StartDate": "i.StartDate",
                "EndDate": "i.EndDate",
                "Status": "i.Status",
            })
            .execute())

    spark.stop()


if __name__ == "__main__":
    run()
