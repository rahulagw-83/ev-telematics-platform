"""PySpark + Iceberg job skeleton (bronze -> silver MERGE -> gold).

Runs on AWS Glue / EMR with the Iceberg Spark runtime. Table names and
paths are placeholders — wire to your catalog before running.
"""
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

SILVER = "glue_catalog.telematics.silver_events"
GOLD = "glue_catalog.telematics.gold_daily_fleet"

def build_spark() -> SparkSession:
    return (SparkSession.builder.appName("ev-telematics")
            .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
            .getOrCreate())

def bronze_to_silver(spark: SparkSession, landing_path: str, ingest_date: str) -> None:
    raw = spark.read.json(landing_path)
    clean = (raw
             .filter(F.col("vehicle_id").isNotNull() & F.col("event_ts").isNotNull())
             .filter(F.col("state_of_charge_pct").between(0, 100) | F.col("state_of_charge_pct").isNull())
             .withColumn("event_date", F.to_date("event_ts"))
             .dropDuplicates(["vehicle_id", "event_ts", "event_type"]))
    clean.createOrReplaceTempView("staging")
    # Idempotent upsert: late-arriving / re-delivered events merge, never duplicate.
    spark.sql(f"""
        MERGE INTO {SILVER} t USING staging s
        ON t.vehicle_id = s.vehicle_id AND t.event_ts = s.event_ts AND t.event_type = s.event_type
        WHEN MATCHED AND s.ingest_ts > t.ingest_ts THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)

def silver_to_gold(spark: SparkSession, event_date: str) -> None:
    # event_date filter = partition pruning; only that day's files are scanned.
    spark.sql(f"""
        INSERT OVERWRITE {GOLD} PARTITION (event_date = DATE '{event_date}')
        SELECT vehicle_id, COUNT(*) AS events,
               SUM(CASE WHEN event_type='charging' THEN COALESCE(energy_kwh,0) ELSE 0 END) AS charge_kwh,
               MAX(odometer_km) - MIN(odometer_km) AS distance_km
        FROM {SILVER} WHERE event_date = DATE '{event_date}'
        GROUP BY vehicle_id
    """)

def maintain(spark: SparkSession) -> None:
    spark.sql(f"CALL glue_catalog.system.rewrite_data_files(table => '{SILVER}', strategy => 'sort', sort_order => 'vehicle_id, event_ts')")
    spark.sql(f"CALL glue_catalog.system.expire_snapshots(table => '{SILVER}', older_than => TIMESTAMP '2026-01-01 00:00:00')")


class PartitionedGlueTableWriter:
    """Standardised partitioned write path (production pattern).

    Every Glue job writes through one class: year/month/day partitions,
    database.table from job parameters (never hard-coded), partition
    registration handled centrally instead of per-job MSCK REPAIR.
    """

    def __init__(self, spark: SparkSession, database: str, table: str):
        self.spark = spark
        self.target = f"{database}.{table}"  # from job parameters

    def write(self, df, mode: str = "append") -> None:
        (df.write.mode(mode)
           .partitionBy("year", "month", "day")
           .format("iceberg")
           .saveAsTable(self.target))
