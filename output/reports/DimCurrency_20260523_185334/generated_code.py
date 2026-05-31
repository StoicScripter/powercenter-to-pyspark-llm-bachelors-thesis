from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, IntegerType
from delta import configure_spark_with_delta_pip


SOURCE_DIR = "data/source"
TARGET_PATH = "output/results/DimCurrency"
SEQ_START = 212  # PowerCenter Current Value=211, next NEXTVAL = 212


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
    currency_df = spark.read.parquet(f"{SOURCE_DIR}/Currency.parquet")

    # SQ_Currency: SELECT CurrencyAlternateKey, CurrencyName FROM Currency
    sq_df = currency_df.select("CurrencyAlternateKey", "CurrencyName")

    # EXPTRANS: passthrough
    exp_df = sq_df.select("CurrencyAlternateKey", "CurrencyName")

    # SEQTRANS: deterministic surrogate key via row_number ordered by business key
    w = Window.orderBy("CurrencyAlternateKey")
    result_df = (
        exp_df
        .withColumn("rn", F.row_number().over(w))
        .withColumn("CurrencyKey", (F.col("rn") + F.lit(SEQ_START - 1)).cast(IntegerType()))
        .drop("rn")
        .select(
            F.col("CurrencyKey"),
            F.col("CurrencyAlternateKey").cast(StringType()).alias("CurrencyAlternateKey"),
            F.col("CurrencyName").cast(StringType()).alias("CurrencyName"),
        )
        .orderBy("CurrencyAlternateKey")
    )

    (result_df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(TARGET_PATH))


if __name__ == "__main__":
    spark = build_spark()
    try:
        run(spark)
    finally:
        spark.stop()
