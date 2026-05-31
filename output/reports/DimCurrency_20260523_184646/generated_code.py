from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, IntegerType
from delta import configure_spark_with_delta_pip


SOURCE_DIR = "data/source"
TARGET_PATH = "output/results/DimCurrency"
SEQ_START = 212  # PowerCenter Current Value 211, next = 212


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
        StructField("ModifiedDate", StringType(), True),
    ])

    src = spark.read.parquet(f"{SOURCE_DIR}/Currency.parquet")

    # SQ_Currency: select only CurrencyAlternateKey + CurrencyName
    sq = src.select("CurrencyAlternateKey", "CurrencyName")

    # EXPTRANS: pass-through
    exp = sq.select("CurrencyAlternateKey", "CurrencyName")

    # SEQTRANS: deterministic surrogate key via row_number ordered by business key
    w = Window.orderBy(F.col("CurrencyAlternateKey"))
    result = (
        exp.withColumn("rn", F.row_number().over(w))
           .withColumn("CurrencyKey", (F.col("rn") + F.lit(SEQ_START - 1)).cast(IntegerType()))
           .select(
               F.col("CurrencyKey"),
               F.col("CurrencyAlternateKey"),
               F.col("CurrencyName"),
           )
           .orderBy("CurrencyKey")
    )

    (result.write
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
