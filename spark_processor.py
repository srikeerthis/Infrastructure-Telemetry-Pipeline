import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, window, avg, max, expr
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, TimestampType
from dotenv import load_dotenv
import psycopg2
        
load_dotenv()

# Define the schema of the JSON coming from Kafka
schema = StructType([
    StructField("server_id", StringType()),
    StructField("timestamp", TimestampType()),
    StructField("cpu_pct", DoubleType()),
    StructField("mem_pct", DoubleType()),
])

spark = SparkSession.builder \
    .appName("TelemetryAggregator") \
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.1,org.postgresql:postgresql:42.7.2") \
    .getOrCreate()

# 1. Stream from Kafka
raw_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", os.getenv("KAFKA_BROKER", "localhost:9092")) \
    .option("subscribe", "server-metrics") \
    .load()

# 2. Parse JSON and handle "Watermarking" (late data handling)
json_df = raw_df.selectExpr("CAST(value AS STRING)") \
    .select(from_json(col("value"), schema).alias("data")) \
    .select("data.*") \
    .withWatermark("timestamp", "2 minutes")

# 3. Aggregate into 1-minute windows
agg_df = json_df.groupBy(
    window(col("timestamp"), "1 minute"),
    col("server_id")
).agg(
    avg("cpu_pct").alias("cpu_avg"),
    max("mem_pct").alias("mem_max")
).select(
    col("server_id"),
    col("window.start").alias("window_start"),  # Explicitly match Postgres column
    col("window.end").alias("window_end"),      # Explicitly match Postgres column
    col("cpu_avg"),
    col("mem_max"),
    # Add a placeholder for disk_p95 so the schema matches the table exactly
    expr("CAST(NULL AS DOUBLE)").alias("disk_p95")
)

# 4. Write to Postgres
def write_to_postgres(batch_df, batch_id):
    def upsert_partition(partition):
        try:
            conn = psycopg2.connect(
                host=os.getenv("POSTGRES_HOST", "localhost"),
                port=os.getenv("POSTGRES_PORT", "5432"),
                database=os.getenv("POSTGRES_DB", "telemetry"),
                user=os.getenv("POSTGRES_USER", "user"),
                password=os.getenv("POSTGRES_PASSWORD", "password")
            )
            cur = conn.cursor()
            
            upsert_sql = """
                INSERT INTO metrics_aggregated (server_id, window_start, window_end, cpu_avg, mem_max, disk_p95)
                VALUES (%s, %s, %s, %s, %s, %s)
                ON CONFLICT (server_id, window_start) 
                DO UPDATE SET 
                    cpu_avg = EXCLUDED.cpu_avg,
                    mem_max = EXCLUDED.mem_max;
            """
            
            for row in partition:
                cur.execute(upsert_sql, (
                    row.server_id, row.window_start, row.window_end, 
                    row.cpu_avg, row.mem_max, row.disk_p95
                ))

            conn.commit()
            cur.close()
            conn.close()
        except Exception as e:
            print(f"Database error: {e}")

    batch_df.foreachPartition(upsert_partition)

query = agg_df.writeStream \
    .foreachBatch(write_to_postgres) \
    .outputMode("update") \
    .start()

query.awaitTermination()