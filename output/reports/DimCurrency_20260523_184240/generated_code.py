from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, IntegerType
from delta import configure_spark_with_delta_pip, DeltaTable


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


def main():
    spark = build_spark()

    source_schema = StructType([
        StructField("CurrencyAlternateKey", StringType(), True),
        StructField("CurrencyName", StringType(), True),
    ])

    currency_df = (
        spark.read.parquet(f"{SOURCE_DIR}/Currency.parquet")
        .select("CurrencyAlternateKey", "CurrencyName")
    )

    # Deterministische Reihenfolge nach fachlichem Schlüssel
    ordered = currency_df.orderBy("CurrencyAlternateKey")

    w = Window.orderBy("CurrencyAlternateKey")
    result = (
        ordered
        .withColumn("rn", F.row_number().over(w))
        .withColumn("CurrencyKey", (F.col("rn") + F.lit(SEQ_START - 1)).cast(IntegerType()))
        .select("CurrencyKey", "CurrencyAlternateKey", "CurrencyName")
        .orderBy("CurrencyKey")
    )

    (result.write
        .format("delta")
        .mode("overwrite")
        .save(TARGET_PATH))

    spark.stop()


if __name__ == "__main__":
    main()
