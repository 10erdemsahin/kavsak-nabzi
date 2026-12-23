"""Spark Structured Streaming – pencere tabanlı kavşak göstergeleri.

Girdi : TOPIC_RAW     (şerit düzeyinde anlık ölçümler, SUMO köprüsünden)
Çıktı : TOPIC_METRICS (kavşak x pencere düzeyinde göstergeler)

Bu iş SADECE analiz yapar; kontrol kararı vermez. Kararlar ayrı karar
servisinde üretilir (analiz ve kontrol katmanları ayrıdır).

Göstergeler (her kavşak, her pencere):
    queue_avg      – örnek başına kavşaktaki toplam duran araç sayısının ortalaması
    lane_queue_max – penceredeki en uzun tek şerit kuyruğu
    waiting_avg    – araç başına ortalama bekleme süresi (sn)
    speed_avg      – araç ağırlıklı ortalama hız (m/s)
    occupancy_avg  – ortalama şerit doluluğu (%)
    queue_g0..g3   – yeşil faz grubu bazında ortalama duran araç
    vehicles_avg   – örnek başına ortalama araç sayısı
"""
import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType, IntegerType, LongType, StringType, StructField, StructType,
)


def env(name: str, default: str) -> str:
    value = os.environ.get(name, "").strip()
    return value or default


BOOTSTRAP = env("KAFKA_BOOTSTRAP", "kafka:9092")
TOPIC_RAW = env("TOPIC_RAW", "traffic.raw")
TOPIC_METRICS = env("TOPIC_METRICS", "traffic.metrics")
WINDOW = env("SPARK_WINDOW", "15 seconds")
SLIDE = env("SPARK_SLIDE", WINDOW)
WATERMARK = env("SPARK_WATERMARK", "5 seconds")
TRIGGER = env("SPARK_TRIGGER", "2 seconds")
CHECKPOINT = env("CHECKPOINT_DIR", "/checkpoints/metrics")
PHASE_GROUPS = 4  # karar servisindeki directional.max_groups ile uyumlu

RAW_SCHEMA = StructType([
    StructField("run_id", StringType()),
    StructField("scenario", StringType()),
    StructField("mode", StringType()),
    StructField("seed", IntegerType()),
    StructField("tls_id", StringType()),
    StructField("lane_id", StringType()),
    StructField("edge_id", StringType()),
    StructField("lane_count", IntegerType()),
    StructField("phase_group", IntegerType()),
    StructField("sim_time", DoubleType()),
    StructField("event_ts", LongType()),
    StructField("emit_ts", LongType()),
    StructField("vehicles", IntegerType()),
    StructField("halting", IntegerType()),
    StructField("mean_speed", DoubleType()),
    StructField("occupancy_pct", DoubleType()),
    StructField("waiting_time", DoubleType()),
    StructField("current_plan", StringType()),
])


def main() -> None:
    spark = (
        SparkSession.builder.appName("kavsak-nabzi-metrics")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", BOOTSTRAP)
        .option("subscribe", TOPIC_RAW)
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .load()
    )

    records = (
        raw.select(F.from_json(F.col("value").cast("string"), RAW_SCHEMA).alias("r"))
        .select("r.*")
        .where(F.col("tls_id").isNotNull())
        # olay zamanı = koşu tabanı + simülasyon saati (ms)
        .withColumn("event_time", (F.col("event_ts") / 1000).cast("timestamp"))
    )

    agg = (
        records.withWatermark("event_time", WATERMARK)
        .groupBy(F.window("event_time", WINDOW, SLIDE), "run_id", "scenario", "mode", "seed", "tls_id")
        .agg(
            F.count(F.lit(1)).alias("record_count"),
            F.max("lane_count").alias("lane_count"),
            F.sum("halting").alias("halting_sum"),
            F.max("halting").alias("lane_queue_max"),
            F.sum("vehicles").alias("vehicle_sum"),
            F.sum("waiting_time").alias("waiting_sum"),
            F.sum(F.col("mean_speed") * F.col("vehicles")).alias("speed_weighted"),
            F.avg("occupancy_pct").alias("occupancy_avg"),
            F.min("sim_time").alias("sim_time_start"),
            F.max("sim_time").alias("sim_time_end"),
            F.max("emit_ts").alias("last_emit_ts"),
            F.max_by("current_plan", "sim_time").alias("current_plan"),
            # faz grubu bazında duran araç (yön öncelikli plan seçimi için)
            *[F.sum(F.when(F.col("phase_group") == g, F.col("halting")).otherwise(0)).alias(f"halting_g{g}")
              for g in range(PHASE_GROUPS)],
        )
    )

    samples = F.col("record_count") / F.greatest(F.col("lane_count"), F.lit(1))
    metrics = agg.select(
        "run_id", "scenario", "mode", "seed", "tls_id",
        F.unix_millis(F.col("window.start")).alias("window_start"),
        F.unix_millis(F.col("window.end")).alias("window_end"),
        "sim_time_start", "sim_time_end", "record_count", "lane_count",
        samples.alias("samples"),
        (F.col("halting_sum") / samples).alias("queue_avg"),
        "lane_queue_max",
        (F.col("waiting_sum") / F.greatest(F.col("vehicle_sum"), F.lit(1))).alias("waiting_avg"),
        F.when(F.col("vehicle_sum") > 0, F.col("speed_weighted") / F.col("vehicle_sum")).alias("speed_avg"),
        "occupancy_avg",
        (F.col("vehicle_sum") / samples).alias("vehicles_avg"),
        *[(F.col(f"halting_g{g}") / samples).alias(f"queue_g{g}") for g in range(PHASE_GROUPS)],
        "current_plan", "last_emit_ts",
        F.unix_millis(F.current_timestamp()).alias("processed_ts"),
    )

    query = (
        metrics.select(
            F.col("tls_id").alias("key"),
            F.to_json(F.struct(*[F.col(c) for c in metrics.columns])).alias("value"),
        )
        .writeStream.format("kafka")
        .option("kafka.bootstrap.servers", BOOTSTRAP)
        .option("topic", TOPIC_METRICS)
        .option("checkpointLocation", CHECKPOINT)
        .outputMode("append")
        .trigger(processingTime=TRIGGER)
        .start()
    )
    print(f"[spark] {TOPIC_RAW} -> {TOPIC_METRICS} pencere={WINDOW} kayma={SLIDE} watermark={WATERMARK}",
          flush=True)
    query.awaitTermination()


if __name__ == "__main__":
    main()
