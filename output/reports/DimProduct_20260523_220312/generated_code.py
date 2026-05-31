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
        StructField("ProductKey", IntegerType(), nullable=False),
        StructField("ProductAlternateKey", StringType(), nullable=True),
        StructField("EnglishProductName", StringType(), nullable=False),
        StructField("Color", StringType(), nullable=True),
        StructField("ListPrice", DecimalType(19, 4), nullable=True),
        StructField("StartDate", TimestampType(), nullable=True),
        StructField("EndDate", TimestampType(), nullable=True),
        StructField("Status", StringType(), nullable=True),
    ])


def run(spark):
    tgt_schema = target_schema()

    # --- Lookup-Quelle (Zieltabelle) initialisieren ---
    if DeltaTable.isDeltaTable(spark, TARGET_PATH):
        existing_df = spark.read.format("delta").load(TARGET_PATH)
    else:
        os.makedirs(os.path.dirname(TARGET_PATH), exist_ok=True)
        empty = spark.createDataFrame([], tgt_schema)
        empty.write.format("delta").mode("overwrite").save(TARGET_PATH)
        existing_df = spark.read.format("delta").load(TARGET_PATH)

    # --- Quelle einlesen ---
    product_df = spark.read.parquet(os.path.join(SOURCE_DIR, "Product.parquet"))

    # SQ_Product: nur benötigte Spalten
    sq_df = product_df.select(
        F.col("Name").cast(StringType()).alias("Name"),
        F.col("ProductNumber").cast(StringType()).alias("ProductNumber"),
        F.col("Color").cast(StringType()).alias("Color"),
        F.col("ListPrice").cast(DecimalType(19, 4)).alias("ListPrice"),
    )

    # --- Lookup auf DimProduct (Status = 'Current') ---
    lookup_df = (
        existing_df.filter(F.col("Status") == F.lit("Current"))
        .select(
            F.col("ProductAlternateKey").alias("LKP_ProductAlternateKey"),
            F.col("ProductKey").alias("LKP_ProductKey"),
            F.col("EnglishProductName").alias("LKP_EnglishProductName"),
            F.col("Color").alias("LKP_Color"),
            F.col("ListPrice").alias("LKP_ListPrice"),
        )
    )

    joined = sq_df.join(
        lookup_df,
        sq_df["ProductNumber"] == lookup_df["LKP_ProductAlternateKey"],
        how="left",
    ).drop("LKP_ProductAlternateKey")

    # --- EXP_DETECT_CHANGES ---
    load_ts_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    current_ts = F.to_timestamp(F.lit(load_ts_str))
    high_date = F.to_timestamp(F.lit("9999-12-31 00:00:00"))

    def _trim(c):
        return F.trim(c)

    is_row_new = F.when(F.col("LKP_ProductKey").isNull(), F.lit(1)).otherwise(F.lit(0))

    name_eq = (_trim(F.col("Name")).eqNullSafe(_trim(F.col("LKP_EnglishProductName"))))
    color_eq = (_trim(F.col("Color")).eqNullSafe(F.col("LKP_Color")))
    price_eq = (F.round(F.col("ListPrice"), 2).eqNullSafe(F.round(F.col("LKP_ListPrice"), 2)))

    is_row_changed = F.when(
        F.col("LKP_ProductKey").isNotNull()
        & ((~name_eq) | (~color_eq) | (~price_eq)),
        F.lit(1),
    ).otherwise(F.lit(0))

    exp_df = joined.withColumn("O_IsRowNew", is_row_new).withColumn(
        "O_IsRowChanged", is_row_changed
    ).withColumn("O_CurrentDate", current_ts).withColumn(
        "O_HighDate", high_date
    ).withColumn("O_Status_Current", F.lit("Current")).withColumn(
        "O_Status_Expired", F.lit("Expired")
    )

    exp_df.cache()

    # --- Router: neue Zeilen (Insert) ---
    new_rows = exp_df.filter(F.col("O_IsRowNew") == 1)
    # Geänderte Zeilen -> Insert neuer Version + Update der alten Version
    changed_rows = exp_df.filter(F.col("O_IsRowChanged") == 1)

    insert_candidates = new_rows.unionByName(changed_rows)

    # --- Surrogate Key Generierung (fortlaufend zum bisherigen Max) ---
    max_key_row = existing_df.agg(F.coalesce(F.max("ProductKey"), F.lit(0)).alias("mx")).collect()
    max_key = max_key_row[0]["mx"] if max_key_row else 0

    w = Window.orderBy("ProductNumber", "Name")
    insert_with_key = insert_candidates.withColumn(
        "rn", F.row_number().over(w)
    ).withColumn(
        "ProductKey", (F.col("rn") + F.lit(int(max_key))).cast(IntegerType())
    ).drop("rn")

    inserts_final = insert_with_key.select(
        F.col("ProductKey"),
        F.col("ProductNumber").alias("ProductAlternateKey"),
        F.col("Name").alias("EnglishProductName"),
        F.col("Color"),
        F.col("ListPrice"),
        F.col("O_CurrentDate").alias("StartDate"),
        F.col("O_HighDate").alias("EndDate"),
        F.col("O_Status_Current").alias("Status"),
    )

    # Updates für alte Versionen (nur changed)
    updates_old = changed_rows.select(
        F.col("LKP_ProductKey").alias("u_ProductKey"),
        F.col("O_CurrentDate").alias("u_EndDate"),
        F.col("O_Status_Expired").alias("u_Status"),
    )

    delta_tbl = DeltaTable.forPath(spark, TARGET_PATH)

    # --- 1) Updates der alten (aktuellen) Versionen ---
    if not updates_old.isEmpty():
        (
            delta_tbl.alias("dim")
            .merge(
                updates_old.alias("u"),
                "dim.ProductKey = u.u_ProductKey AND dim.Status = 'Current'",
            )
            .whenMatchedUpdate(
                set={
                    "EndDate": F.col("u.u_EndDate"),
                    "Status": F.col("u.u_Status"),
                }
            )
            .execute()
        )

    # --- 2) Inserts (neue Datensätze + neue Versionen) ---
    inserts_sorted = inserts_final.orderBy("ProductAlternateKey", "StartDate")
    if not inserts_sorted.isEmpty():
        (
            DeltaTable.forPath(spark, TARGET_PATH).alias("dim")
            .merge(
                inserts_sorted.alias("src"),
                "dim.ProductKey = src.ProductKey",
            )
            .whenNotMatchedInsert(
                values={
                    "ProductKey": F.col("src.ProductKey"),
                    "ProductAlternateKey": F.col("src.ProductAlternateKey"),
                    "EnglishProductName": F.col("src.EnglishProductName"),
                    "Color": F.col("src.Color"),
                    "ListPrice": F.col("src.ListPrice"),
                    "StartDate": F.col("src.StartDate"),
                    "EndDate": F.col("src.EndDate"),
                    "Status": F.col("src.Status"),
                }
            )
            .execute()
        )


if __name__ == "__main__":
    spark = build_spark()
    try:
        run(spark)
    finally:
        spark.stop()
