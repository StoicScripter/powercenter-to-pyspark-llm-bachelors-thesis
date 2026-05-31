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
        SparkSession.builder.master("local[*]")
        .appName("Szenario3")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
    )
    return configure_spark_with_delta_pip(builder).getOrCreate()


def target_schema():
    return StructType(
        [
            StructField("ProductKey", IntegerType(), False),
            StructField("ProductAlternateKey", StringType(), True),
            StructField("EnglishProductName", StringType(), False),
            StructField("Color", StringType(), True),
            StructField("ListPrice", DecimalType(19, 4), True),
            StructField("StartDate", TimestampType(), True),
            StructField("EndDate", TimestampType(), True),
            StructField("Status", StringType(), True),
        ]
    )


def main():
    spark = build_spark()
    spark.sparkContext.setLogLevel("ERROR")

    tgt_schema = target_schema()

    # Load source
    src = spark.read.parquet(os.path.join(SOURCE_DIR, "Product.parquet"))
    src = src.select(
        F.col("Name").cast(StringType()).alias("Name"),
        F.col("ProductNumber").cast(StringType()).alias("ProductNumber"),
        F.col("Color").cast(StringType()).alias("Color"),
        F.col("ListPrice").cast(DecimalType(19, 4)).alias("ListPrice"),
    )

    # Ensure target exists
    os.makedirs(TARGET_PATH, exist_ok=True)
    if not DeltaTable.isDeltaTable(spark, TARGET_PATH):
        empty_df = spark.createDataFrame([], tgt_schema)
        empty_df.write.format("delta").mode("overwrite").save(TARGET_PATH)

    # Lookup on Status = 'Current'
    dim_df = spark.read.format("delta").load(TARGET_PATH)
    lookup_df = dim_df.filter(F.col("Status") == F.lit("Current")).select(
        F.col("ProductKey").alias("LKP_ProductKey"),
        F.col("ProductAlternateKey").alias("LKP_ProductAlternateKey"),
        F.col("EnglishProductName").alias("LKP_EnglishProductName"),
        F.col("Color").alias("LKP_Color"),
        F.col("ListPrice").alias("LKP_ListPrice"),
    )

    # Sentinels / load timestamps
    load_ts_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    current_ts = F.to_timestamp(F.lit(load_ts_str))
    high_date = F.to_timestamp(F.lit("9999-12-31 00:00:00"))

    # Join source with lookup on ProductNumber = ProductAlternateKey
    joined = src.join(
        lookup_df,
        src["ProductNumber"] == lookup_df["LKP_ProductAlternateKey"],
        "left",
    )

    # Detect new / changed rows
    is_row_new = F.when(F.col("LKP_ProductKey").isNull(), F.lit(1)).otherwise(F.lit(0))
    is_row_changed = F.when(
        F.col("LKP_ProductKey").isNotNull()
        & (
            (F.trim(F.col("Name")) != F.trim(F.col("LKP_EnglishProductName")))
            | (
                F.coalesce(F.col("Color"), F.lit("\u0000"))
                != F.coalesce(F.col("LKP_Color"), F.lit("\u0000"))
            )
            | (
                F.round(F.col("ListPrice"), 2)
                != F.round(F.col("LKP_ListPrice"), 2)
            )
        ),
        F.lit(1),
    ).otherwise(F.lit(0))

    enriched = joined.withColumn("O_IsRowNew", is_row_new).withColumn(
        "O_IsRowChanged", is_row_changed
    )

    # Determine max existing surrogate key
    max_key_row = dim_df.agg(F.coalesce(F.max("ProductKey"), F.lit(0)).alias("mx")).collect()
    max_key = max_key_row[0]["mx"] if max_key_row else 0
    if max_key is None:
        max_key = 0

    # Inserts: new rows + changed rows (new version)
    inserts = enriched.filter(
        (F.col("O_IsRowNew") == 1) | (F.col("O_IsRowChanged") == 1)
    )

    w = Window.orderBy(F.col("ProductNumber"))
    inserts_keyed = inserts.withColumn(
        "ProductKey",
        (F.row_number().over(w) + F.lit(int(max_key))).cast(IntegerType()),
    )

    inserts_final = inserts_keyed.select(
        F.col("ProductKey"),
        F.col("ProductNumber").alias("ProductAlternateKey"),
        F.col("Name").alias("EnglishProductName"),
        F.col("Color"),
        F.col("ListPrice"),
        current_ts.alias("StartDate"),
        high_date.alias("EndDate"),
        F.lit("Current").alias("Status"),
    )

    # Updates: expire existing current rows for changed products
    updates = (
        enriched.filter(F.col("O_IsRowChanged") == 1)
        .select(
            F.col("LKP_ProductKey").alias("ProductKey"),
            current_ts.alias("EndDate"),
            F.lit("Expired").alias("Status"),
        )
        .dropDuplicates(["ProductKey"])
    )

    dim_table = DeltaTable.forPath(spark, TARGET_PATH)

    # Apply updates (expire old current versions)
    if updates.limit(1).count() > 0:
        (
            dim_table.alias("dim")
            .merge(
                updates.alias("u"),
                "dim.ProductKey = u.ProductKey AND dim.Status = 'Current'",
            )
            .whenMatchedUpdate(
                set={
                    "EndDate": "u.EndDate",
                    "Status": "u.Status",
                }
            )
            .execute()
        )

    # Apply inserts (new rows and new versions)
    if inserts_final.limit(1).count() > 0:
        (
            dim_table.alias("dim")
            .merge(
                inserts_final.alias("i"),
                "dim.ProductKey = i.ProductKey",
            )
            .whenNotMatchedInsert(
                values={
                    "ProductKey": "i.ProductKey",
                    "ProductAlternateKey": "i.ProductAlternateKey",
                    "EnglishProductName": "i.EnglishProductName",
                    "Color": "i.Color",
                    "ListPrice": "i.ListPrice",
                    "StartDate": "i.StartDate",
                    "EndDate": "i.EndDate",
                    "Status": "i.Status",
                }
            )
            .execute()
        )

    spark.stop()


if __name__ == "__main__":
    main()
