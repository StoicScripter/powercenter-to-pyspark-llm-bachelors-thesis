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

    # Source: Product
    product_df = spark.read.parquet(f"{SOURCE_DIR}/Product.parquet")

    # SQ_Product - select relevant columns
    sq = product_df.select(
        F.col("Name").cast(StringType()).alias("Name"),
        F.col("ProductNumber").cast(StringType()).alias("ProductNumber"),
        F.col("Color").cast(StringType()).alias("Color"),
        F.col("ListPrice").cast(DecimalType(19, 4)).alias("ListPrice"),
    )

    # Initialize / read target Delta
    if DeltaTable.isDeltaTable(spark, TARGET_PATH):
        lookup_df = spark.read.format("delta").load(TARGET_PATH)
    else:
        lookup_df = spark.createDataFrame([], tgt_schema)
        (spark.createDataFrame([], tgt_schema)
              .write.format("delta").mode("overwrite").save(TARGET_PATH))

    # Lookup: only current rows, condition: ProductAlternateKey = ProductNumber
    lookup_current = (
        lookup_df.filter(F.col("Status") == F.lit("Current"))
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
        how="left",
    )

    # EXP_DETECT_CHANGES
    exp = joined.withColumn(
        "O_IsRowNew",
        F.when(F.col("LKP_ProductKey").isNull(), F.lit(1)).otherwise(F.lit(0)),
    ).withColumn(
        "O_IsRowChanged",
        F.when(
            F.col("LKP_ProductKey").isNotNull() & (
                (F.coalesce(F.trim(F.col("Name")), F.lit("")) !=
                 F.coalesce(F.trim(F.col("LKP_EnglishProductName")), F.lit(""))) |
                (~(F.coalesce(F.col("Color"), F.lit("\u0000NULL\u0000")) ==
                   F.coalesce(F.col("LKP_Color"), F.lit("\u0000NULL\u0000")))) |
                (F.coalesce(F.round(F.col("ListPrice"), 2), F.lit(0)) !=
                 F.coalesce(F.round(F.col("LKP_ListPrice"), 2), F.lit(0)))
            ),
            F.lit(1),
        ).otherwise(F.lit(0)),
    ).withColumn("O_CurrentDate", current_ts) \
     .withColumn("O_HighDate", high_date) \
     .withColumn("O_Status_Current", F.lit("Current")) \
     .withColumn("O_Status_Expired", F.lit("Expired"))

    # Router: split into insert (new) and update-old (changed) groups
    inserts_new = exp.filter(F.col("O_IsRowNew") == 1)
    changed = exp.filter(F.col("O_IsRowChanged") == 1)

    # Determine starting surrogate key
    if DeltaTable.isDeltaTable(spark, TARGET_PATH):
        max_row = lookup_df.agg(F.max("ProductKey").alias("mx")).collect()
        max_key = max_row[0]["mx"] if max_row and max_row[0]["mx"] is not None else 0
    else:
        max_key = 0

    # For changed rows: a new version row is also inserted (SCD2 standard behavior)
    new_versions = changed.select(
        F.col("Name"),
        F.col("ProductNumber"),
        F.col("Color"),
        F.col("ListPrice"),
        F.col("O_CurrentDate"),
        F.col("O_HighDate"),
        F.col("O_Status_Current"),
    )

    new_inserts = inserts_new.select(
        F.col("Name"),
        F.col("ProductNumber"),
        F.col("Color"),
        F.col("ListPrice"),
        F.col("O_CurrentDate"),
        F.col("O_HighDate"),
        F.col("O_Status_Current"),
    )

    all_new = new_inserts.unionByName(new_versions)

    w = Window.orderBy("ProductNumber", "O_CurrentDate")
    all_new_keyed = all_new.withColumn(
        "ProductKey",
        (F.row_number().over(w) + F.lit(int(max_key))).cast(IntegerType()),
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

    # Updates for old (expired) versions
    expire_updates = changed.select(
        F.col("LKP_ProductKey").cast(IntegerType()).alias("ProductKey"),
        F.col("O_CurrentDate").alias("EndDate"),
        F.col("O_Status_Expired").alias("Status"),
    )

    delta_target = DeltaTable.forPath(spark, TARGET_PATH)

    # Step 1: expire old versions via MERGE
    if not expire_updates.limit(1).count() == 0:
        (delta_target.alias("dim")
            .merge(
                expire_updates.alias("upd"),
                "dim.ProductKey = upd.ProductKey"
            )
            .whenMatchedUpdate(set={
                "EndDate": "upd.EndDate",
                "Status": "upd.Status",
            })
            .execute())

    # Step 2: insert new rows and new versions
    if not all_new_keyed.limit(1).count() == 0:
        all_new_keyed_sorted = all_new_keyed.orderBy("ProductAlternateKey", "StartDate")
        (DeltaTable.forPath(spark, TARGET_PATH).alias("dim")
            .merge(
                all_new_keyed_sorted.alias("ins"),
                "dim.ProductKey = ins.ProductKey"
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
