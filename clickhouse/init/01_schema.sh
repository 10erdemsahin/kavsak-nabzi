#!/bin/bash
# ---------------------------------------------------------------
# ClickHouse şeması
# Her Kafka topic'i için:  Kafka motorlu kuyruk tablosu -> materialized view -> MergeTree tablosu
# Broker ve topic adları ortam değişkenlerinden gelir (kod içinde sabit değil).
# ---------------------------------------------------------------
set -e

DB="${CLICKHOUSE_DB:-traffic}"
KAFKA_SETTINGS="kafka_broker_list = '${KAFKA_BOOTSTRAP}', kafka_format = 'JSONEachRow', kafka_skip_broken_messages = 1000, input_format_skip_unknown_fields = 1"

clickhouse client --user "${CLICKHOUSE_USER}" --password "${CLICKHOUSE_PASSWORD}" --multiquery <<SQL
CREATE DATABASE IF NOT EXISTS ${DB};

-- ===================== Ham şerit ölçümleri =====================
CREATE TABLE IF NOT EXISTS ${DB}.raw (
    run_id String, scenario LowCardinality(String), mode LowCardinality(String), seed UInt32,
    tls_id LowCardinality(String), lane_id String, edge_id String, lane_count UInt16, phase_group Int8,
    sim_time Float64, event_ts UInt64, emit_ts UInt64,
    vehicles UInt32, halting UInt32, mean_speed Float64, occupancy_pct Float64, waiting_time Float64,
    current_plan LowCardinality(String),
    ingest_time DateTime64(3) DEFAULT now64(3)
) ENGINE = MergeTree ORDER BY (run_id, tls_id, sim_time) TTL toDateTime(ingest_time) + INTERVAL 30 DAY;

CREATE TABLE IF NOT EXISTS ${DB}.raw_queue (
    run_id String, scenario String, mode String, seed UInt32,
    tls_id String, lane_id String, edge_id String, lane_count UInt16, phase_group Int8,
    sim_time Float64, event_ts UInt64, emit_ts UInt64,
    vehicles UInt32, halting UInt32, mean_speed Float64, occupancy_pct Float64, waiting_time Float64,
    current_plan String
) ENGINE = Kafka SETTINGS kafka_topic_list = '${TOPIC_RAW}', kafka_group_name = 'clickhouse-raw', ${KAFKA_SETTINGS};

CREATE MATERIALIZED VIEW IF NOT EXISTS ${DB}.raw_mv TO ${DB}.raw AS SELECT * FROM ${DB}.raw_queue;

-- ===================== Spark pencere göstergeleri =====================
CREATE TABLE IF NOT EXISTS ${DB}.metrics (
    run_id String, scenario LowCardinality(String), mode LowCardinality(String), seed UInt32,
    tls_id LowCardinality(String),
    window_start UInt64, window_end UInt64, sim_time_start Float64, sim_time_end Float64,
    record_count UInt64, lane_count UInt16, samples Float64,
    queue_avg Float64, lane_queue_max UInt32, waiting_avg Float64, speed_avg Nullable(Float64),
    occupancy_avg Float64, vehicles_avg Float64,
    queue_g0 Float64, queue_g1 Float64, queue_g2 Float64, queue_g3 Float64,
    current_plan LowCardinality(String),
    last_emit_ts UInt64, processed_ts UInt64,
    processed_time DateTime64(3) MATERIALIZED fromUnixTimestamp64Milli(toInt64(processed_ts)),
    spark_latency_ms Int64 MATERIALIZED toInt64(processed_ts) - toInt64(last_emit_ts)
) ENGINE = MergeTree ORDER BY (run_id, tls_id, window_start);

CREATE TABLE IF NOT EXISTS ${DB}.metrics_queue (
    run_id String, scenario String, mode String, seed UInt32, tls_id String,
    window_start UInt64, window_end UInt64, sim_time_start Float64, sim_time_end Float64,
    record_count UInt64, lane_count UInt16, samples Float64,
    queue_avg Float64, lane_queue_max UInt32, waiting_avg Float64, speed_avg Nullable(Float64),
    occupancy_avg Float64, vehicles_avg Float64,
    queue_g0 Float64, queue_g1 Float64, queue_g2 Float64, queue_g3 Float64, current_plan String,
    last_emit_ts UInt64, processed_ts UInt64
) ENGINE = Kafka SETTINGS kafka_topic_list = '${TOPIC_METRICS}', kafka_group_name = 'clickhouse-metrics', ${KAFKA_SETTINGS};

CREATE MATERIALIZED VIEW IF NOT EXISTS ${DB}.metrics_mv TO ${DB}.metrics AS SELECT * FROM ${DB}.metrics_queue;

-- ===================== Karar servisi değerlendirmeleri =====================
CREATE TABLE IF NOT EXISTS ${DB}.decisions (
    run_id String, scenario LowCardinality(String), mode LowCardinality(String), seed UInt32,
    tls_id LowCardinality(String), window_start UInt64, window_end UInt64, sim_time Float64,
    level LowCardinality(String), current_plan LowCardinality(String), target_plan LowCardinality(String),
    action LowCardinality(String), reason String, streak UInt16,
    queue_avg Float64, waiting_avg Float64, occupancy_avg Float64, speed_avg Nullable(Float64),
    source_emit_ts UInt64, spark_processed_ts UInt64, decided_ts UInt64,
    decided_time DateTime64(3) MATERIALIZED fromUnixTimestamp64Milli(toInt64(decided_ts))
) ENGINE = MergeTree ORDER BY (run_id, tls_id, decided_ts);

CREATE TABLE IF NOT EXISTS ${DB}.decisions_queue (
    run_id String, scenario String, mode String, seed UInt32, tls_id String,
    window_start UInt64, window_end UInt64, sim_time Float64,
    level String, current_plan String, target_plan String, action String, reason String, streak UInt16,
    queue_avg Float64, waiting_avg Float64, occupancy_avg Float64, speed_avg Nullable(Float64),
    source_emit_ts UInt64, spark_processed_ts UInt64, decided_ts UInt64
) ENGINE = Kafka SETTINGS kafka_topic_list = '${TOPIC_DECISIONS}', kafka_group_name = 'clickhouse-decisions', ${KAFKA_SETTINGS};

CREATE MATERIALIZED VIEW IF NOT EXISTS ${DB}.decisions_mv TO ${DB}.decisions AS SELECT * FROM ${DB}.decisions_queue;

-- ===================== Uygulanan plan değişiklikleri =====================
CREATE TABLE IF NOT EXISTS ${DB}.signal_events (
    run_id String, scenario LowCardinality(String), mode LowCardinality(String), seed UInt32,
    tls_id LowCardinality(String), sim_time Float64,
    from_plan LowCardinality(String), to_plan LowCardinality(String),
    level LowCardinality(String), reason String,
    source_emit_ts UInt64, spark_processed_ts UInt64, decided_ts UInt64, applied_ts UInt64,
    e2e_latency_ms Int64,
    applied_time DateTime64(3) MATERIALIZED fromUnixTimestamp64Milli(toInt64(applied_ts)),
    analysis_latency_ms Int64 MATERIALIZED toInt64(spark_processed_ts) - toInt64(source_emit_ts),
    decision_latency_ms Int64 MATERIALIZED toInt64(decided_ts) - toInt64(spark_processed_ts),
    actuation_latency_ms Int64 MATERIALIZED toInt64(applied_ts) - toInt64(decided_ts)
) ENGINE = MergeTree ORDER BY (run_id, tls_id, applied_ts);

CREATE TABLE IF NOT EXISTS ${DB}.signal_events_queue (
    run_id String, scenario String, mode String, seed UInt32, tls_id String, sim_time Float64,
    from_plan String, to_plan String, level String, reason String,
    source_emit_ts UInt64, spark_processed_ts UInt64, decided_ts UInt64, applied_ts UInt64,
    e2e_latency_ms Int64
) ENGINE = Kafka SETTINGS kafka_topic_list = '${TOPIC_EVENTS}', kafka_group_name = 'clickhouse-events', ${KAFKA_SETTINGS};

CREATE MATERIALIZED VIEW IF NOT EXISTS ${DB}.signal_events_mv TO ${DB}.signal_events AS SELECT * FROM ${DB}.signal_events_queue;
SQL

echo "[clickhouse] şema hazır (${DB})"
