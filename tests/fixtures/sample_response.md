Hier ist die Migration:

```python
from pyspark.sql import SparkSession

spark = SparkSession.builder.master("local[*]").getOrCreate()
df = spark.read.parquet("data/source/Customer")
df.write.mode("overwrite").parquet("data/output/DimCustomer")
```

Fertig.
