from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, IntegerType
from delta import configure_spark_with_delta_pip


SOURCE_DIR = "data/source"
TARGET_PATH = "output/results/DimCurrency"
SEQ_START = 211


def build_spark() -> SparkSession:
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
    spark.sparkContext.setLogLevel("ERROR")

    source_schema = StructType([
        StructField("CurrencyAlternateKey", StringType(), True),
        StructField("CurrencyName", StringType(), True),
        StructField("ModifiedDate", StringType(), True),
    ])

    src_df = spark.read.schema(source_schema).parquet(f"{SOURCE_DIR}/Currency.parquet")

    # SQ_Currency: select CurrencyAlternateKey, CurrencyName
    sq_df = src_df.select("CurrencyAlternateKey", "CurrencyName")

    # EXPTRANS: pass-through
    exp_df = sq_df.select("CurrencyAlternateKey", "CurrencyName")

    # SEQTRANS: assign surrogate keys starting at SEQ_START
    w = Window.orderBy("CurrencyAlternateKey")
    seq_df = exp_df.withColumn(
        "CurrencyKey",
        (F.row_number().over(w) + F.lit(SEQ_START - 1)).cast(IntegerType())
    )

    result_df = (
        seq_df
        .select("CurrencyKey", "CurrencyAlternateKey", "CurrencyName")
        .orderBy("CurrencyKey")
    )

    (result_df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(TARGET_PATH))

    spark.stop()


if __name__ == "__main__":
    main()
