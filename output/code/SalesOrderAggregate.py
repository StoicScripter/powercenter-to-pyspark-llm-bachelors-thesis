from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, IntegerType, ShortType, TimestampType
)
from delta import configure_spark_with_delta_pip


SOURCE_DIR = "data/source"
TARGET_PATH = "output/results/SalesOrderAggregate"


def build_spark():
    builder = (
        SparkSession.builder
        .master("local[*]")
        .appName("Szenario2")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    )
    return configure_spark_with_delta_pip(builder).getOrCreate()


def run(spark):
    header_schema = StructType([
        StructField("SalesOrderID", IntegerType(), False),
        StructField("OrderDate", TimestampType(), False),
    ])
    detail_schema = StructType([
        StructField("SalesOrderID", IntegerType(), False),
        StructField("OrderQty", ShortType(), False),
        StructField("ProductID", IntegerType(), False),
    ])

    header_df = (
        spark.read.parquet(f"{SOURCE_DIR}/SalesOrderHeader.parquet")
        .select(
            F.col("SalesOrderID").cast(IntegerType()).alias("SalesOrderID"),
            F.col("OrderDate").cast(TimestampType()).alias("OrderDate"),
        )
    )
    detail_df = (
        spark.read.parquet(f"{SOURCE_DIR}/SalesOrderDetail.parquet")
        .select(
            F.col("SalesOrderID").cast(IntegerType()).alias("SalesOrderID"),
            F.col("OrderQty").cast(ShortType()).alias("OrderQty"),
            F.col("ProductID").cast(IntegerType()).alias("ProductID"),
        )
    )

    detail_renamed = detail_df.withColumnRenamed("SalesOrderID", "SalesOrderID1")

    joined = header_df.join(
        detail_renamed,
        header_df["SalesOrderID"] == detail_renamed["SalesOrderID1"],
        how="inner",
    )

    aggregated = (
        joined.groupBy("ProductID")
        .agg(
            F.sum("OrderQty").cast(IntegerType()).alias("TotalOrderQuantity"),
            F.count("SalesOrderID").cast(IntegerType()).alias("OrdersCount"),
            F.min("OrderDate").alias("FirstOrderDate"),
            F.max("OrderDate").alias("LastOrderDate"),
        )
        .select(
            F.col("ProductID").cast(IntegerType()),
            F.col("TotalOrderQuantity").cast(IntegerType()),
            F.col("OrdersCount").cast(IntegerType()),
            F.col("FirstOrderDate").cast(TimestampType()),
            F.col("LastOrderDate").cast(TimestampType()),
        )
        .orderBy("ProductID")
    )

    (aggregated.write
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
