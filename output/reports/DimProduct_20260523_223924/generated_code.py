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


def run(spark):
    load_ts_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    current_ts = F.to_timestamp(F.lit(load_ts_str))
    high_date = F.to_timestamp(F.lit("9999-12-31 00:00:00"))

    tschema = target_schema()

    # Lookup-Input (existierende DimProduct als Delta)
    if DeltaTable.isDeltaTable(spark, TARGET_PATH):
        lookup_df = spark.read.format("delta").load(TARGET_PATH)
    else:
        empty = spark.createDataFrame([], tschema)
        (empty.write.format("delta").mode("overwrite").save(TARGET_PATH))
        lookup_df = spark.read.format("delta").load(TARGET_PATH)

    # Source lesen
    src = spark.read.parquet(f"{SOURCE_DIR}/Product.parquet")

    # SQ_Product: Auswahl der relevanten Spalten
    sq = src.select(
        F.col("Name").cast(StringType()).alias("Name"),
        F.col("ProductNumber").cast(StringType()).alias("ProductNumber"),
        F.col("Color").cast(StringType()).alias("Color"),
        F.col("ListPrice").cast(DecimalType(19, 4)).alias("ListPrice"),
    )

    # LOOKUP_DimProduct: nur Current
    lkp = (
        lookup_df.filter(F.col("Status") == F.lit("Current"))
        .select(
            F.col("ProductKey").alias("LKP_ProductKey"),
            F.col("ProductAlternateKey").alias("LKP_ProductAlternateKey"),
            F.col("EnglishProductName").alias("LKP_EnglishProductName"),
            F.col("Color").alias("LKP_Color"),
            F.col("ListPrice").alias("LKP_ListPrice"),
        )
    )

    # Join Source mit Lookup auf ProductAlternateKey = ProductNumber
    joined = sq.join(
        lkp,
        sq["ProductNumber"] == lkp["LKP_ProductAlternateKey"],
        "left",
    ).drop("LKP_ProductAlternateKey")

    # EXP_DETECT_CHANGES
    exp = joined.withColumn(
        "O_IsRowNew",
        F.when(F.col("LKP_ProductKey").isNull(), F.lit(1)).otherwise(F.lit(0)),
    ).withColumn(
        "O_IsRowChanged",
        F.when(
            F.col("LKP_ProductKey").isNotNull() & (
                (F.trim(F.col("Name")) != F.trim(F.col("LKP_EnglishProductName"))) |
                (~(F.col("Color").eqNullSafe(F.col("LKP_Color")))) |
                (~(F.round(F.col("ListPrice"), 2).eqNullSafe(F.round(F.col("LKP_ListPrice"), 2))))
            ),
            F.lit(1),
        ).otherwise(F.lit(0)),
    ).withColumn("O_CurrentDate", current_ts) \
     .withColumn("O_HighDate", high_date) \
     .withColumn("O_Status_Current", F.lit("Current")) \
     .withColumn("O_Status_Expired", F.lit("Expired"))

    # Router: New (Insert) und Changed (Update old + Insert new)
    new_rows = exp.filter(F.col("O_IsRowNew") == 1)
    changed_rows = exp.filter(F.col("O_IsRowChanged") == 1)

    # Surrogate Keys via row_number, fortlaufend zum Max ProductKey
    max_key_row = lookup_df.agg(F.coalesce(F.max("ProductKey"), F.lit(0)).alias("mx")).collect()
    max_key = max_key_row[0]["mx"] if max_key_row else 0

    # Inserts = neue Rows + neue Versionen geänderter Rows
    insert_new = new_rows.select(
        F.col("Name").alias("EnglishProductName"),
        F.col("ProductNumber").alias("ProductAlternateKey"),
        F.col("Color"),
        F.col("ListPrice"),
        F.col("O_CurrentDate").alias("StartDate"),
        F.col("O_HighDate").alias("EndDate"),
        F.col("O_Status_Current").alias("Status"),
    )
    insert_changed = changed_rows.select(
        F.col("Name").alias("EnglishProductName"),
        F.col("ProductNumber").alias("ProductAlternateKey"),
        F.col("Color"),
        F.col("ListPrice"),
        F.col("O_CurrentDate").alias("StartDate"),
        F.col("O_HighDate").alias("EndDate"),
        F.col("O_Status_Current").alias("Status"),
    )

    all_inserts = insert_new.unionByName(insert_changed)

    w = Window.orderBy("ProductAlternateKey", "StartDate")
    all_inserts_keyed = all_inserts.withColumn(
        "ProductKey", (F.row_number().over(w) + F.lit(max_key)).cast(IntegerType())
    ).select(
        "ProductKey",
        "ProductAlternateKey",
        "EnglishProductName",
        "Color",
        "ListPrice",
        "StartDate",
        "EndDate",
        "Status",
    )

    # Updates auf alte Versionen (changed)
    updates_old = changed_rows.select(
        F.col("LKP_ProductKey").cast(IntegerType()).alias("ProductKey"),
        F.col("O_CurrentDate").alias("EndDate"),
        F.col("O_Status_Expired").alias("Status"),
    )

    dim = DeltaTable.forPath(spark, TARGET_PATH)

    # 1) Update alte Versionen
    if not updates_old.isEmpty():
        (dim.alias("dim")
            .merge(
                updates_old.alias("upd"),
                "dim.ProductKey = upd.ProductKey AND dim.Status = 'Current'"
            )
            .whenMatchedUpdate(set={
                "EndDate": "upd.EndDate",
                "Status": "upd.Status",
            })
            .execute()
        )

    # 2) Insert neue Datensätze (neu + neue Versionen)
    if not all_inserts_keyed.isEmpty():
        inserts_sorted = all_inserts_keyed.orderBy("ProductKey")
        (dim.alias("dim")
            .merge(
                inserts_sorted.alias("ins"),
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
            .execute()
        )


if __name__ == "__main__":
    spark = build_spark()
    try:
        run(spark)
    finally:
        spark.stop()
