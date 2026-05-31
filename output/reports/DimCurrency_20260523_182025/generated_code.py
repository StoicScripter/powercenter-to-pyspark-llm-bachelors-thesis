from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, IntegerType
from delta import configure_spark_with_delta_pip, DeltaTable


SOURCE_DIR = "data/source"
TARGET_PATH = "output/results/DimCurrency"
SEQ_START = 211


def build_spark() -> SparkSession:
    builder = (
        SparkSession.builder
        .master("local[*]")
        .appName("Szenario1")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
    )
    return configure_spark_with_delta_pip(builder).getOrCreate()


def main() -> None:
    spark = build_spark()
    spark.sparkContext.setLogLevel("ERROR")

    source_schema = StructType([
        StructField("CurrencyAlternateKey", StringType(), True),
        StructField("CurrencyName", StringType(), True),
    ])

    currency_df = (
        spark.read.parquet(f"{SOURCE_DIR}/Currency.parquet")
        .select("CurrencyAlternateKey", "CurrencyName")
    )

    # EXPTRANS: pass-through
    exp_df = currency_df.select(
        F.col("CurrencyAlternateKey").cast(StringType()).alias("CurrencyAlternateKey"),
        F.col("CurrencyName").cast(StringType()).alias("CurrencyName"),
    )

    # SEQTRANS: deterministic surrogate key starting at SEQ_START, incrementing by 1
    w = Window.orderBy("CurrencyAlternateKey")
    result_df = (
        exp_df
        .withColumn("rn", F.row_number().over(w))
        .withColumn("CurrencyKey", (F.col("rn") + F.lit(SEQ_START - 1)).cast(IntegerType()))
        .select("CurrencyKey", "CurrencyAlternateKey", "CurrencyName")
        .orderBy("CurrencyKey")
    )

    (result_df.write.format("delta").mode("overwrite").save(TARGET_PATH))

    spark.stop()


if __name__ == "__main__":
    main()
