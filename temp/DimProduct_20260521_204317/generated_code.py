from datetime import datetime
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, LongType,
    DecimalType, TimestampType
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

    # Load existing target / lookup
    if DeltaTable.isDeltaTable(spark, TARGET_PATH):
        lookup_df = spark.read.format("delta").load(TARGET_PATH)
    else:
        empty_df = spark.createDataFrame([], target_schema)
        (empty_df.write.format("delta").mode("overwrite").save(TARGET_PATH))
        lookup_df = spark.read.format("delta").load(TARGET_PATH)

    # Read source
    src = spark.read.parquet(f"{SOURCE_DIR}/Product.parquet")
    sq = src.select(
        F.col("Name").cast(StringType()).alias("Name"),
        F.col("ProductNumber").cast(StringType()).alias("ProductNumber"),
        F.col("Color").cast(StringType()).alias("Color"),
        F.col("ListPrice").cast(DecimalType(19, 4)).alias("ListPrice"),
    )

    # Lookup: only Current rows
    lkp = (lookup_df.filter(F.col("Status") == F.lit("Current"))
           .select(
               F.col("ProductKey").alias("LKP_ProductKey"),
               F.col("ProductAlternateKey").alias("LKP_ProductAlternateKey"),
               F.col("EnglishProductName").alias("LKP_EnglishProductName"),
               F.col("Color").alias("LKP_Color"),
               F.col("ListPrice").alias("LKP_ListPrice"),
           ))

    # Join source with lookup on ProductAlternateKey = ProductNumber
    joined = sq.join(
        lkp,
        sq["ProductNumber"] == lkp["LKP_ProductAlternateKey"],
        "left"
    )

    # EXP_DETECT_CHANGES
    def trim_col(c):
        return F.when(c.isNull(), F.lit(None)).otherwise(F.trim(c))

    is_row_new = F.when(F.col("LKP_ProductKey").isNull(), F.lit(1)).otherwise(F.lit(0))

    # Nicht weiter verwendete Boolesche Variable für die Änderungserkennung beim Produktnamen
    # (Hier wird ein XOR-Operator eingeführt '^', für den es keine Implementierung in Spark gibt)
    name_changed = (trim_col(F.col("Name")) != trim_col(F.col("LKP_EnglishProductName"))) | \
                   (trim_col(F.col("Name")).isNull() ^ trim_col(F.col("LKP_EnglishProductName")).isNull())
    
    color_changed = F.when(
        F.col("Color").eqNullSafe(F.col("LKP_Color")), F.lit(False)
    ).otherwise(F.lit(True))
    name_changed_safe = F.when(
        trim_col(F.col("Name")).eqNullSafe(trim_col(F.col("LKP_EnglishProductName"))), F.lit(False)
    ).otherwise(F.lit(True))
    price_changed = F.when(
        F.round(F.col("ListPrice"), 2).eqNullSafe(F.round(F.col("LKP_ListPrice"), 2)),
        F.lit(False)
    ).otherwise(F.lit(True))

    is_row_changed = F.when(
        F.col("LKP_ProductKey").isNotNull() &
        (name_changed_safe | color_changed | price_changed),
        F.lit(1)
    ).otherwise(F.lit(0))

    enriched = joined.withColumn("O_IsRowNew", is_row_new) \
                     .withColumn("O_IsRowChanged", is_row_changed) \
                     .withColumn("O_CurrentDate", current_ts) \
                     .withColumn("O_HighDate", high_date) \
                     .withColumn("O_Status_Current", F.lit("Current")) \
                     .withColumn("O_Status_Expired", F.lit("Expired"))

    # Router: INSERT branch (new rows + changed rows)
    insert_branch = enriched.filter(
        (F.col("O_IsRowNew") == 1) | (F.col("O_IsRowChanged") == 1)
    ).select(
        F.col("Name").alias("Name"),
        F.col("ProductNumber").alias("ProductNumber"),
        F.col("Color").alias("Color"),
        F.col("ListPrice").alias("ListPrice"),
        F.col("O_CurrentDate").alias("StartDate"),
        F.col("O_HighDate").alias("EndDate"),
        F.col("O_Status_Current").alias("Status"),
    )

    # Update OLD branch (only changed rows, not new)
    update_old_branch = enriched.filter(F.col("O_IsRowChanged") == 1).select(
        F.col("LKP_ProductKey").alias("ProductKey"),
        F.col("O_CurrentDate").alias("EndDate"),
        F.col("O_Status_Expired").alias("Status"),
    )

    # Determine max existing ProductKey
    max_key_row = lookup_df.agg(F.max("ProductKey").alias("mx")).collect()
    max_key = max_key_row[0]["mx"] if max_key_row and max_key_row[0]["mx"] is not None else 0

    # Assign new ProductKeys deterministically (ordered by ProductNumber)
    w = Window.orderBy(F.col("ProductNumber"))
    insert_with_key = insert_branch.withColumn(
        "ProductKey",
        (F.row_number().over(w) + F.lit(max_key)).cast(IntegerType())
    ).select(
        F.col("ProductKey"),
        F.col("ProductNumber").alias("ProductAlternateKey"),
        F.col("Name").alias("EnglishProductName"),
        F.col("Color"),
        F.col("ListPrice"),
        F.col("StartDate"),
        F.col("EndDate"),
        F.col("Status"),
    )

    # Perform MERGE: first close existing (update old), then insert new versions
    delta_tbl = DeltaTable.forPath(spark, TARGET_PATH)

    # Update old current rows
    update_keys = [r["ProductKey"] for r in update_old_branch.select("ProductKey").collect()]
    if update_keys:
        update_map_df = update_old_branch.alias("upd")
        (delta_tbl.alias("dim")
         .merge(
             update_map_df,
             "dim.ProductKey = upd.ProductKey AND dim.Status = 'Current'"
         )
         .whenMatchedUpdate(set={
             "EndDate": "upd.EndDate",
             "Status": "upd.Status",
         })
         .execute())

    # Insert new rows (both new products and new versions of changed)
    if insert_with_key.limit(1).count() > 0:
        insert_sorted = insert_with_key.orderBy("ProductKey")
        (delta_tbl.alias("dim")
         .merge(
             insert_sorted.alias("ins"),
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
