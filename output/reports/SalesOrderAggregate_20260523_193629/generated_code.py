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
        F.col("SalesOrderID").cast(IntegerType()).alias("SalesOrderID"),
        F.col("OrderQty").cast(ShortType()).alias("OrderQty"),
        F.col("ProductID").cast(IntegerType()).alias("ProductID"),
    )

    # Joiner: SalesOrderHeader (master) join SalesOrderDetail (detail) on SalesOrderID
    joined_df = header_df.alias("h").join(
        detail_df.alias("d"),
        F.col("h.SalesOrderID") == F.col("d.SalesOrderID"),
        "inner",
    ).select(
        F.col("d.SalesOrderID").alias("SalesOrderID1"),
        F.col("d.OrderQty").alias("OrderQty"),
        F.col("d.ProductID").alias("ProductID"),
        F.col("h.SalesOrderID").alias("SalesOrderID"),
        F.col("h.OrderDate").alias("OrderDate"),
    )

    # Aggregator group by ProductID
    agg_df = (
        joined_df.groupBy("ProductID")
        .agg(
            F.sum("OrderQty").cast(IntegerType()).alias("TotalOrderQuantity"),
            F.count("SalesOrderID").cast(IntegerType()).alias("OrdersCount"),
            F.min("OrderDate").alias("FirstOrderDate"),
            F.max("OrderDate").alias("LastOrderDate"),
        )
        .select(
            F.col("ProductID"),
            F.col("TotalOrderQuantity"),
            F.col("OrdersCount"),
            F.col("FirstOrderDate"),
            F.col("LastOrderDate"),
        )
        .orderBy("ProductID")
    )

    (agg_df.write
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
