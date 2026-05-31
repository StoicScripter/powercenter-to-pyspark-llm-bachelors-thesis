import os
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
    header_path = os.path.join(SOURCE_DIR, "SalesOrderHeader.parquet")
    detail_path = os.path.join(SOURCE_DIR, "SalesOrderDetail.parquet")

    header_df = spark.read.parquet(header_path).select(
        F.col("SalesOrderID").cast(IntegerType()).alias("SalesOrderID"),
        F.col("OrderDate").cast(TimestampType()).alias("OrderDate"),
    )

    detail_df = spark.read.parquet(detail_path).select(
        F.col("SalesOrderID").cast(IntegerType()).alias("SalesOrderID_d"),
        F.col("OrderQty").cast(ShortType()).alias("OrderQty"),
        F.col("ProductID").cast(IntegerType()).alias("ProductID"),
    )

    joined = detail_df.join(
        header_df,
        detail_df["SalesOrderID_d"] == header_df["SalesOrderID"],
        "inner",
    ).select(
        F.col("ProductID"),
        F.col("OrderQty"),
        F.col("SalesOrderID"),
        F.col("OrderDate"),
    )

    aggregated = joined.groupBy("ProductID").agg(
        F.sum("OrderQty").cast(IntegerType()).alias("TotalOrderQuantity"),
        F.count("SalesOrderID").cast(IntegerType()).alias("OrdersCount"),
        F.min("OrderDate").alias("FirstOrderDate"),
        F.max("OrderDate").alias("LastOrderDate"),
    ).select(
        "ProductID",
        "TotalOrderQuantity",
        "OrdersCount",
        "FirstOrderDate",
        "LastOrderDate",
    ).orderBy("ProductID")

    (aggregated
        .write
        .format("delta")
        .mode("overwrite")
        .save(TARGET_PATH))


if __name__ == "__main__":
    spark = build_spark()
    try:
        run(spark)
    finally:
        spark.stop()
