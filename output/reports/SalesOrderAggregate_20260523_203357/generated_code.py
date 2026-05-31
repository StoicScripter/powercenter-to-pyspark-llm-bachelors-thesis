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
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
    )
    return configure_spark_with_delta_pip(builder).getOrCreate()


def run(spark):
    header_path = f"{SOURCE_DIR}/SalesOrderHeader.parquet"
    detail_path = f"{SOURCE_DIR}/SalesOrderDetail.parquet"

    header_raw = spark.read.parquet(header_path)
    detail_raw = spark.read.parquet(detail_path)

    header_df = header_raw.select(
        F.col("SalesOrderID").cast(IntegerType()).alias("SalesOrderID"),
        F.col("OrderDate").cast(TimestampType()).alias("OrderDate"),
    )

    detail_df = detail_raw.select(
        F.col("SalesOrderID").cast(IntegerType()).alias("SalesOrderID_det"),
        F.col("OrderQty").cast(ShortType()).alias("OrderQty"),
        F.col("ProductID").cast(IntegerType()).alias("ProductID"),
    )

    # Joiner: SalesOrderID (master/header) = SalesOrderID1 (detail)
    joined = header_df.join(
        detail_df,
        header_df["SalesOrderID"] == detail_df["SalesOrderID_det"],
        "inner",
    ).select(
        F.col("ProductID"),
        F.col("OrderQty"),
        F.col("SalesOrderID"),
        F.col("OrderDate"),
    )

    # Aggregator group by ProductID
    aggregated = joined.groupBy("ProductID").agg(
        F.sum("OrderQty").cast(IntegerType()).alias("TotalOrderQuantity"),
        F.count("SalesOrderID").cast(IntegerType()).alias("OrdersCount"),
        F.min("OrderDate").alias("FirstOrderDate"),
        F.max("OrderDate").alias("LastOrderDate"),
    )

    result = aggregated.select(
        "ProductID",
        "TotalOrderQuantity",
        "OrdersCount",
        "FirstOrderDate",
        "LastOrderDate",
    ).orderBy("ProductID")

    (
        result.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(TARGET_PATH)
    )


if __name__ == "__main__":
    spark = build_spark()
    try:
        run(spark)
    finally:
        spark.stop()
