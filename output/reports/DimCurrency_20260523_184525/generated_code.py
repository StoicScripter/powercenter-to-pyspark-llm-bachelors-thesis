from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, IntegerType
from delta import configure_spark_with_delta_pip


SOURCE_DIR = "data/source"
TARGET_PATH = "output/results/DimCurrency"

SEQ_START = 211


def build_spark():
    builder = (
        SparkSession.builder
        .master("local[*]")
        .appName("Szenario1")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    )
    return configure_spark_with_delta_pip(builder).getOrCreate()


def run(spark):
    currency_schema = StructType([
        StructField("CurrencyAlternateKey", StringType(), True),
        StructField("CurrencyName", StringType(), True),
    ])

    src = (
        spark.read.parquet(f"{SOURCE_DIR}/Currency.parquet")
        .select("CurrencyAlternateKey", "CurrencyName")
    )

    # EXPTRANS: pass-through; SEQTRANS: deterministic surrogate key
    w = Window.orderBy("CurrencyAlternateKey")
    result = (
        src
        .withColumn("rn", F.row_number().over(w))
        .withColumn("CurrencyKey", (F.col("rn") + F.lit(SEQ_START)).cast(IntegerType()))
        .select(
            F.col("CurrencyKey"),
            F.col("CurrencyAlternateKey").cast(StringType()).alias("CurrencyAlternateKey"),
            F.col("CurrencyName").cast(StringType()).alias("CurrencyName"),
        )
        .orderBy("CurrencyKey")
    )

    (result.write.format("delta").mode("overwrite").save(TARGET_PATH))


if __name__ == "__main__":
    spark = build_spark()
    try:
        run(spark)
        print(f"Wrote DimCurrency to {TARGET_PATH}")
    finally:
        spark.stop()
