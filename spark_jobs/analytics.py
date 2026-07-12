import time
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType
from pyspark.sql.functions import col, count, avg, sum as _sum, stddev, when

spark = SparkSession.builder \
    .appName("NSL-KDD Big Data Analytics") \
    .config("spark.hadoop.fs.defaultFS", "hdfs://namenode:8020") \
    .config("spark.sql.adaptive.enabled", "true") \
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

print("=" * 80)
print("PHASE 3: BIG DATA ANALYTICS USING HADOOP AND SPARK")
print("=" * 80)

df = spark.read \
    .option("header", "false") \
    .schema(schema) \
    .csv("hdfs://namenode:8020/user/root/nsl-kdd/raw/KDDTrain+.txt")

df = df.repartition(2)
df.cache()
df.count()
print(f"\nDataset loaded: {df.count():,} rows, {len(df.columns)} columns")

# ============================================================
# 1. NARROW TRANSFORMATION: filter + select
# ============================================================
print("\n--- NARROW TRANSFORMATION: filter + select (no shuffle) ---")
t0 = time.time()
narrow_result = df.filter(col("protocol_type") == "tcp") \
    .select("duration", "src_bytes", "dst_bytes", "protocol_type", "label", "flag")
narrow_count = narrow_result.count()
t1 = time.time()
narrow_time = round(t1 - t0, 3)
print(f"  Operation: filter(protocol_type='tcp').select(features)")
print(f"  Result rows: {narrow_count:,}")
print(f"  Time: {narrow_time}s")
print(f"  Why narrow: filter() reads each partition independently; "
      f"no data needs to move between partitions (no shuffle).")

# ============================================================
# 2. WIDE TRANSFORMATION: groupBy + aggregation
# ============================================================
print("\n--- WIDE TRANSFORMATION: groupBy + agg (requires shuffle) ---")
t0 = time.time()
wide_result = df.groupBy("protocol_type", "label") \
    .agg(
        count("*").alias("count"),
        avg("src_bytes").alias("avg_src_bytes"),
        avg("dst_bytes").alias("avg_dst_bytes"),
        avg("duration").alias("avg_duration"),
        stddev("src_bytes").alias("stddev_src_bytes")
    ) \
    .orderBy("protocol_type", col("count").desc())
wide_rows = wide_result.collect()
t1 = time.time()
wide_time = round(t1 - t0, 3)
print(f"  Operation: groupBy(protocol_type, label).agg(count, avg, stddev)")
print(f"  Result rows: {len(wide_rows):,}")
print(f"  Time: {wide_time}s")
print(f"  Why wide: groupBy() requires shuffling data across partitions "
      f"to group matching keys together — this is the shuffle cost.")

# ============================================================
# 3. IN-MEMORY (CACHED) VS DISK-BASED COMPARISON
# ============================================================
print("\n" + "=" * 80)
print("IN-MEMORY (CACHED) VS DISK-BASED PERFORMANCE COMPARISON")
print("=" * 80)

analytics_df = df.select("protocol_type", "label", "src_bytes", "dst_bytes",
                          "duration", "count", "flag", "service")

print("\n--- RUN 1: Without caching (read from disk/network each time) ---")
t0 = time.time()
r1 = analytics_df.groupBy("protocol_type", "label") \
    .agg(count("*").alias("count"), avg("src_bytes").alias("avg_src")) \
    .orderBy("protocol_type", col("count").desc())
r1_count = r1.count()
t1 = time.time()
disk_time = round(t1 - t0, 3)
print(f"  First groupBy+agg: {t1 - t0:.3f}s")

t0 = time.time()
r1b = analytics_df.groupBy("protocol_type", "label") \
    .agg(count("*").alias("count"), avg("src_bytes").alias("avg_src")) \
    .orderBy("protocol_type", col("count").desc())
r1b_count = r1b.count()
t1 = time.time()
disk_time_2 = round(t1 - t0, 3)
print(f"  Second groupBy+agg (same, no cache): {t1 - t0:.3f}s")

print("\n--- RUN 2: With caching (data in memory after first read) ---")
analytics_df.cache()
analytics_df.count()

t0 = time.time()
r2 = analytics_df.groupBy("protocol_type", "label") \
    .agg(count("*").alias("count"), avg("src_bytes").alias("avg_src")) \
    .orderBy("protocol_type", col("count").desc())
r2_count = r2.count()
t1 = time.time()
cached_time = round(t1 - t0, 3)
print(f"  First groupBy+agg (cache): {t1 - t0:.3f}s")

t0 = time.time()
r2b = analytics_df.groupBy("protocol_type", "label") \
    .agg(count("*").alias("count"), avg("src_bytes").alias("avg_src")) \
    .orderBy("protocol_type", col("count").desc())
r2b_count = r2b.count()
t1 = time.time()
cached_time_2 = round(t1 - t0, 3)
print(f"  Second groupBy+agg (cached data): {t1 - t0:.3f}s")

print(f"\n--- Performance Summary ---")
print(f"  Without cache (disk-based, first):  {disk_time}s")
print(f"  Without cache (disk-based, second): {disk_time_2}s")
print(f"  With cache (in-memory, first):      {cached_time}s (includes cache population)")
print(f"  With cache (in-memory, second):     {cached_time_2}s (data already cached)")
if cached_time_2 < disk_time_2:
    speedup = round(disk_time_2 / cached_time_2, 2)
    print(f"  Speedup from caching: {speedup}x")

# ============================================================
# 4. JOIN + BROADCAST JOIN CHECK
# ============================================================
print("\n" + "=" * 80)
print("JOIN OPERATION WITH BROADCAST JOIN ANALYSIS")
print("=" * 80)

attack_categories = spark.createDataFrame([
    ("normal", "normal"),
    ("neptune", "DoS"), ("back", "DoS"), ("smurf", "DoS"), ("pod", "DoS"), ("teardrop", "DoS"),
    ("satan", "Probe"), ("ipsweep", "Probe"), ("portsweep", "Probe"), ("nmap", "Probe"),
    ("guess_passwd", "R2L"), ("warezclient", "R2L"), ("warezmaster", "R2L"),
    ("imap", "R2L"), ("ftp_write", "R2L"), ("multihop", "R2L"), ("phf", "R2L"), ("spy", "R2L"),
    ("buffer_overflow", "U2R"), ("rootkit", "U2R"), ("loadmodule", "U2R"), ("perl", "U2R"),
], ["label", "attack_category"])

print(f"\nReference table (attack categories): {attack_categories.count()} rows")

t0 = time.time()
joined_df = df.join(attack_categories, on="label", how="left")
joined_df = joined_df.select("label", "attack_category", "protocol_type",
                              "src_bytes", "dst_bytes", "duration", "difficulty")
joined_count = joined_df.count()
t1 = time.time()
join_time = round(t1 - t0, 3)
print(f"  Join result rows: {joined_count:,}")
print(f"  Join time: {join_time}s")

print("\n--- Query Plan (check for BroadcastHashJoin) ---")
print(joined_df._jdf.queryExecution().executedPlan().toString())

print("\n--- Aggregation by attack category ---")
cat_stats = joined_df.groupBy("attack_category").agg(
    count("*").alias("count"),
    avg("src_bytes").alias("avg_src_bytes"),
    avg("duration").alias("avg_duration")
).orderBy(col("count").desc())
cat_stats.show(truncate=False)

print("\nAnalytics complete.")
spark.stop()
