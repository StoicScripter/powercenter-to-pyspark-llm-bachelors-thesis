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


def main():
    spark = build_spark()
    spark.sparkContext.setLogLevel("ERROR")

    load_ts_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    current_ts = F.to_timestamp(F.lit(load_ts_str))
    high_date = F.to_timestamp(F.lit("9999-12-31 00:00:00"))

    target_schema = StructType([
        StructField("ProductKey", IntegerType(), False),
        StructField("ProductAlternateKey", StringType(), True),
        StructField("EnglishProductName", StringType(), False),
        StructField("Color", StringType(), True),
        StructField("ListPrice", DecimalType(19, 4), True),
        StructField("StartDate", TimestampType(), True),
        StructField("EndDate", TimestampType(), True),
        StructField("Status", StringType(), True),
    ])

    # Source einlesen
    src_df = spark.read.parquet(os.path.join(SOURCE_DIR, "Product.parquet"))

    # SQ_Product: nur benötigte Spalten projizieren
    sq_df = src_df.select(
        F.col("Name").cast(StringType()).alias("Name"),
        F.col("ProductNumber").cast(StringType()).alias("ProductNumber"),
        F.col("Color").cast(StringType()).alias("Color"),
        F.col("ListPrice").cast(DecimalType(19, 4)).alias("ListPrice"),
    )

    # Sicherstellen, dass Zieltabelle existiert
    if not DeltaTable.isDeltaTable(spark, TARGET_PATH):
        os.makedirs(TARGET_PATH, exist_ok=True)
        empty = spark.createDataFrame([], target_schema)
        empty.write.format("delta").mode("overwrite").save(TARGET_PATH)

    # Lookup: aktive (Current) Zeilen aus DimProduct
    dim_df = spark.read.format("delta").load(TARGET_PATH)
    lookup_df = (
        dim_df.filter(F.col("Status") == F.lit("Current"))
        .select(
            F.col("ProductKey").alias("LKP_ProductKey"),
            F.col("ProductAlternateKey").alias("LKP_ProductAlternateKey"),
            F.col("EnglishProductName").alias("LKP_EnglishProductName"),
            F.col("Color").alias("LKP_Color"),
            F.col("ListPrice").alias("LKP_ListPrice"),
        )
    )

    # Join (linker outer Lookup) auf ProductAlternateKey = ProductNumber
    joined = sq_df.join(
        lookup_df,
        sq_df["ProductNumber"] == lookup_df["LKP_ProductAlternateKey"],
        "left",
    ).drop("LKP_ProductAlternateKey")

    # EXP_DETECT_CHANGES: Flags berechnen
    is_row_new = F.when(F.col("LKP_ProductKey").isNull(), F.lit(1)).otherwise(F.lit(0))

    name_trim_eq = F.when(
        F.trim(F.col("Name")) == F.trim(F.col("LKP_EnglishProductName")), F.lit(1)
    ).otherwise(F.lit(0))
    color_eq = F.when(F.col("Color") == F.col("LKP_Color"), F.lit(1)).otherwise(F.lit(0))
    price_eq = F.when(
        F.round(F.col("ListPrice"), 2) == F.round(F.col("LKP_ListPrice"), 2), F.lit(1)
    ).otherwise(F.lit(0))

    is_row_changed = F.when(
        F.col("LKP_ProductKey").isNotNull()
        & ((name_trim_eq == 0) | (color_eq == 0) | (price_eq == 0)),
        F.lit(1),
    ).otherwise(F.lit(0))

    enriched = joined.withColumn("O_IsRowNew", is_row_new).withColumn(
        "O_IsRowChanged", is_row_changed
    )

    # Router: Insert-Strang (neue Zeilen ODER geänderte Zeilen -> neue Version)
    insert_branch = enriched.filter(
        (F.col("O_IsRowNew") == 1) | (F.col("O_IsRowChanged") == 1)
    )

    # Update-Strang: alte Version schließen (nur bei geänderten Zeilen)
    update_branch = enriched.filter(F.col("O_IsRowChanged") == 1).select(
        F.col("LKP_ProductKey").alias("ProductKey"),
        current_ts.alias("EndDate"),
        F.lit("Expired").alias("Status"),
    )

    # Surrogate-Keys: fortlaufend zum bisherigen Maximum
    max_key_row = dim_df.agg(F.coalesce(F.max("ProductKey"), F.lit(0)).alias("mx")).collect()
    max_key = max_key_row[0]["mx"] if max_key_row else 0

    w = Window.orderBy(F.col("ProductNumber"))
    insert_with_key = (
        insert_branch.withColumn("rn", F.row_number().over(w))
        .withColumn("ProductKey", (F.col("rn") + F.lit(int(max_key))).cast(IntegerType()))
        .drop("rn")
    )

    inserts_df = insert_with_key.select(
        F.col("ProductKey"),
        F.col("ProductNumber").alias("ProductAlternateKey"),
        F.col("Name").alias("EnglishProductName"),
        F.col("Color").alias("Color"),
        F.col("ListPrice").alias("ListPrice"),
        current_ts.alias("StartDate"),
        high_date.alias("EndDate"),
        F.lit("Current").alias("Status"),
    )

    # 1) Updates auf alte Versionen anwenden (Status=Expired, EndDate=current_ts)
    has_updates = update_branch.limit(1).count() > 0
    if has_updates:
        dim_table = DeltaTable.forPath(spark, TARGET_PATH)
        (
            dim_table.alias("dim")
            .merge(
                update_branch.alias("upd"),
                "dim.ProductKey = upd.ProductKey AND dim.Status = 'Current'",
            )
            .whenMatchedUpdate(
                set={
                    "EndDate": "upd.EndDate",
                    "Status": "upd.Status",
                }
            )
            .execute()
        )

    # 2) Neue Versionen / neue Datensätze einfügen
    has_inserts = inserts_df.limit(1).count() > 0
    if has_inserts:
        inserts_sorted = inserts_df.orderBy("ProductAlternateKey", "StartDate")
        (
            inserts_sorted.write.format("delta")
            .mode("append")
            .save(TARGET_PATH)
        )

    spark.stop()


if __name__ == "__main__":
    main()
