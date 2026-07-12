import time
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType
from pyspark.sql.functions import col

spark = SparkSession.builder \
    .appName("NSL-KDD Data Discovery") \
    .config("spark.hadoop.fs.defaultFS", "hdfs://namenode:8020") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

schema = StructType([
    StructField("duration", IntegerType()),
    StructField("protocol_type", StringType()),
    StructField("service", StringType()),
    StructField("flag", StringType()),
    StructField("src_bytes", IntegerType()),
    StructField("dst_bytes", IntegerType()),
    StructField("land", IntegerType()),
    StructField("wrong_fragment", IntegerType()),
    StructField("urgent", IntegerType()),
    StructField("hot", IntegerType()),
    StructField("num_failed_logins", IntegerType()),
    StructField("logged_in", IntegerType()),
    StructField("num_compromised", IntegerType()),
    StructField("root_shell", IntegerType()),
    StructField("su_attempted", IntegerType()),
    StructField("num_root", IntegerType()),
    StructField("num_file_creations", IntegerType()),
    StructField("num_shells", IntegerType()),
    StructField("num_access_files", IntegerType()),
    StructField("num_outbound_cmds", IntegerType()),
    StructField("is_host_login", IntegerType()),
    StructField("is_guest_login", IntegerType()),
    StructField("count", IntegerType()),
    StructField("srv_count", IntegerType()),
    StructField("serror_rate", DoubleType()),
    StructField("srv_serror_rate", DoubleType()),
    StructField("rerror_rate", DoubleType()),
    StructField("srv_rerror_rate", DoubleType()),
    StructField("same_srv_rate", DoubleType()),
    StructField("diff_srv_rate", DoubleType()),
    StructField("srv_diff_host_rate", DoubleType()),
    StructField("dst_host_count", IntegerType()),
    StructField("dst_host_srv_count", IntegerType()),
    StructField("dst_host_same_srv_rate", DoubleType()),
    StructField("dst_host_diff_srv_rate", DoubleType()),
    StructField("dst_host_same_src_port_rate", DoubleType()),
    StructField("dst_host_srv_diff_host_rate", DoubleType()),
    StructField("dst_host_serror_rate", DoubleType()),
    StructField("dst_host_srv_serror_rate", DoubleType()),
    StructField("dst_host_rerror_rate", DoubleType()),
    StructField("dst_host_srv_rerror_rate", DoubleType()),
    StructField("label", StringType()),
    StructField("difficulty", IntegerType()),
])

print("=" * 80)
print("PHASE 2: DATA DISCOVERY ON NSL-KDD DATASET")
print("=" * 80)

df = spark.read \
    .option("header", "false") \
    .option("inferSchema", "false") \
    .schema(schema) \
    .csv("hdfs://namenode:8020/user/root/nsl-kdd/raw/KDDTrain+.txt")

total_rows = df.count()
print(f"\nTotal rows loaded: {total_rows}")

print("\n--- SCHEMA ---")
df.printSchema()

print("\n--- FIRST 5 ROWS (SAMPLE) ---")
df.show(5, truncate=False)

print("\n--- SUMMARY STATISTICS (NUMERIC FEATURES) ---")
numeric_cols = [f.name for f in schema.fields if isinstance(f.dataType, (IntegerType, DoubleType))]
numeric_cols = [c for c in numeric_cols if c not in ("difficulty",)]
stats_df = df.select(numeric_cols).describe()
stats_df.show(truncate=False)

print("\n--- LABEL DISTRIBUTION ---")
label_counts = df.groupBy("label").count().orderBy("count", ascending=False)
label_counts.show(50, truncate=False)

print("\n--- PROTOCOL TYPE DISTRIBUTION ---")
df.groupBy("protocol_type").count().show()

print("\n--- FLAG DISTRIBUTION ---")
df.groupBy("flag").count().orderBy("count", ascending=False).show()

print("\n--- ANOMALY 1: Features with near-zero variance ---")
from pyspark.sql.functions import stddev, min as _min, max as _max
for col_name in ["num_outbound_cmds", "urgent", "num_shells", "is_host_login"]:
    stats = df.select(
        _min(col_name).alias("min"),
        _max(col_name).alias("max"),
        stddev(col_name).alias("stddev")
    ).collect()[0]
    print(f"  {col_name:25s}: min={stats['min']}, max={stats['max']}, stddev={stats['stddev']:.4f}")

print("\n--- ANOMALY 2: Extreme values in src_bytes (potential outliers) ---")
quantiles = df.approxQuantile("src_bytes", [0.25, 0.5, 0.75, 0.95, 0.99], 0.01)
print(f"  src_bytes percentiles: P25={quantiles[0]}, P50={quantiles[1]}, P75={quantiles[2]}, P95={quantiles[3]}, P99={quantiles[4]}")

print("\n--- ANOMALY 3: Attacks with very few samples ---")
rare_attacks = label_counts.filter(col("count") < 100)
print(f"  Attack types with <100 samples: {rare_attacks.count()}")
rare_attacks.show(truncate=False)

print("\n--- SAMPLE OF RARE ATTACKS ---")
rare_labels = [r.label for r in rare_attacks.select("label").collect()]
if rare_labels:
    df.filter(col("label").isin(rare_labels)).sample(0.5).show(10, truncate=False)

print("\n--- DATA QUALITY SUMMARY ---")
from pyspark.sql.functions import isnan, when, count as sql_count
null_counts = df.select([sql_count(when(col(c).isNull(), c)).alias(c) for c in df.columns])
null_counts.show()

print("\nData Discovery complete.")
spark.stop()
