from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType
from pyspark.sql.functions import col, when

spark = SparkSession.builder \
    .appName("Export NSL-KDD for R") \
    .config("spark.hadoop.fs.defaultFS", "hdfs://namenode:8020") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

schema = StructType([
    StructField("duration", IntegerType()), StructField("protocol_type", StringType()),
    StructField("service", StringType()), StructField("flag", StringType()),
    StructField("src_bytes", IntegerType()), StructField("dst_bytes", IntegerType()),
    StructField("land", IntegerType()), StructField("wrong_fragment", IntegerType()),
    StructField("urgent", IntegerType()), StructField("hot", IntegerType()),
    StructField("num_failed_logins", IntegerType()), StructField("logged_in", IntegerType()),
    StructField("num_compromised", IntegerType()), StructField("root_shell", IntegerType()),
    StructField("su_attempted", IntegerType()), StructField("num_root", IntegerType()),
    StructField("num_file_creations", IntegerType()), StructField("num_shells", IntegerType()),
    StructField("num_access_files", IntegerType()), StructField("num_outbound_cmds", IntegerType()),
    StructField("is_host_login", IntegerType()), StructField("is_guest_login", IntegerType()),
    StructField("count", IntegerType()), StructField("srv_count", IntegerType()),
    StructField("serror_rate", DoubleType()), StructField("srv_serror_rate", DoubleType()),
    StructField("rerror_rate", DoubleType()), StructField("srv_rerror_rate", DoubleType()),
    StructField("same_srv_rate", DoubleType()), StructField("diff_srv_rate", DoubleType()),
    StructField("srv_diff_host_rate", DoubleType()), StructField("dst_host_count", IntegerType()),
    StructField("dst_host_srv_count", IntegerType()), StructField("dst_host_same_srv_rate", DoubleType()),
    StructField("dst_host_diff_srv_rate", DoubleType()), StructField("dst_host_same_src_port_rate", DoubleType()),
    StructField("dst_host_srv_diff_host_rate", DoubleType()), StructField("dst_host_serror_rate", DoubleType()),
    StructField("dst_host_srv_serror_rate", DoubleType()), StructField("dst_host_rerror_rate", DoubleType()),
    StructField("dst_host_srv_rerror_rate", DoubleType()), StructField("label", StringType()),
    StructField("difficulty", IntegerType()),
])

df = spark.read.option("header", "false").schema(schema) \
    .csv("hdfs://namenode:8020/user/root/nsl-kdd/raw/KDDTrain+.txt")

df = df.withColumn("is_attack", when(col("label") == "normal", 0).otherwise(1))

df.select(
    "duration", "protocol_type", "service", "flag",
    "src_bytes", "dst_bytes", "land", "wrong_fragment", "urgent",
    "hot", "num_failed_logins", "logged_in", "num_compromised",
    "root_shell", "su_attempted", "num_root", "num_file_creations",
    "num_shells", "num_access_files", "is_host_login", "is_guest_login",
    "count", "srv_count", "serror_rate", "srv_serror_rate",
    "rerror_rate", "srv_rerror_rate", "same_srv_rate", "diff_srv_rate",
    "srv_diff_host_rate", "dst_host_count", "dst_host_srv_count",
    "dst_host_same_srv_rate", "dst_host_diff_srv_rate",
    "dst_host_same_src_port_rate", "dst_host_srv_diff_host_rate",
    "dst_host_serror_rate", "dst_host_srv_serror_rate",
    "dst_host_rerror_rate", "dst_host_srv_rerror_rate",
    "label", "is_attack", "difficulty"
).coalesce(1).write.mode("overwrite").option("header", "true") \
    .csv("hdfs://namenode:8020/user/root/nsl-kdd/processed/train_with_labels")

df_test = spark.read.option("header", "false").schema(schema) \
    .csv("hdfs://namenode:8020/user/root/nsl-kdd/raw/KDDTest+.txt")

df_test = df_test.withColumn("is_attack", when(col("label") == "normal", 0).otherwise(1))

df_test.select(
    "duration", "protocol_type", "service", "flag",
    "src_bytes", "dst_bytes", "land", "wrong_fragment", "urgent",
    "hot", "num_failed_logins", "logged_in", "num_compromised",
    "root_shell", "su_attempted", "num_root", "num_file_creations",
    "num_shells", "num_access_files", "is_host_login", "is_guest_login",
    "count", "srv_count", "serror_rate", "srv_serror_rate",
    "rerror_rate", "srv_rerror_rate", "same_srv_rate", "diff_srv_rate",
    "srv_diff_host_rate", "dst_host_count", "dst_host_srv_count",
    "dst_host_same_srv_rate", "dst_host_diff_srv_rate",
    "dst_host_same_src_port_rate", "dst_host_srv_diff_host_rate",
    "dst_host_serror_rate", "dst_host_srv_serror_rate",
    "dst_host_rerror_rate", "dst_host_srv_rerror_rate",
    "label", "is_attack", "difficulty"
).coalesce(1).write.mode("overwrite").option("header", "true") \
    .csv("hdfs://namenode:8020/user/root/nsl-kdd/processed/test_with_labels")

train_files = spark._jvm.org.apache.hadoop.fs.FileSystem.get(
    spark._jsc.hadoopConfiguration()
).listStatus(
    spark._jvm.org.apache.hadoop.fs.Path(
        "hdfs://namenode:8020/user/root/nsl-kdd/processed/train_with_labels"
    )
)
print("=== Train directory contents ===")
for f in train_files:
    p = f.getPath().toString()
    if p.endswith(".csv"):
        print(f"  {p} ({f.getLen()} bytes)")

test_files = spark._jvm.org.apache.hadoop.fs.FileSystem.get(
    spark._jsc.hadoopConfiguration()
).listStatus(
    spark._jvm.org.apache.hadoop.fs.Path(
        "hdfs://namenode:8020/user/root/nsl-kdd/processed/test_with_labels"
    )
)
print("=== Test directory contents ===")
for f in test_files:
    p = f.getPath().toString()
    if p.endswith(".csv"):
        print(f"  {p} ({f.getLen()} bytes)")

print("Export complete.")
spark.stop()
