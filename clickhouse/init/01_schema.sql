-- traffic veritabani CLICKHOUSE_DB ile compose tarafindan olusturulur.
-- Bu dosya sadece bos volume ile ilk acilista calisir.

-- Spark'in her 10 sn'lik sim_time penceresi icin urettigi kavsak metrikleri
CREATE TABLE IF NOT EXISTS traffic.junction_metrics
(
    run_id              String,
    scenario            LowCardinality(String),
    control_mode        LowCardinality(String),
    seed                UInt32,
    junction_id         LowCardinality(String),
    window_start_sim_s  Float64,
    window_end_sim_s    Float64,
    max_event_ts_ms     Int64,
    spark_ts_ms         Int64,
    record_count        UInt32,
    total_queue         Float64,
    main_queue_sum      Float64,
    side_queue_sum      Float64,
    max_lane_queue      Float64,
    avg_waiting_s       Float64,
    avg_speed_mps       Float64,
    avg_occupancy_pct   Float64,
    -- grafana zaman ekseni icin
    ts                  DateTime64(3) MATERIALIZED fromUnixTimestamp64Milli(spark_ts_ms)
)
ENGINE = MergeTree
ORDER BY (run_id, junction_id, window_start_sim_s);

-- Sinyal plani degisiklikleri (traffic.control.decisions)
CREATE TABLE IF NOT EXISTS traffic.signal_changes
(
    run_id            String,
    scenario          LowCardinality(String),
    control_mode      LowCardinality(String),
    seed              UInt32,
    junction_id       LowCardinality(String),
    applied_sim_time  Float64,
    density_level     LowCardinality(String),
    prev_plan         LowCardinality(String),
    new_plan          LowCardinality(String),
    reason            String,
    applied_ts_ms     Int64,
    ts                DateTime64(3) MATERIALIZED fromUnixTimestamp64Milli(applied_ts_ms)
)
ENGINE = MergeTree
ORDER BY (run_id, junction_id, applied_sim_time);

-- Uctan uca gecikme: 4 zaman damgasi + katman kirilimi
CREATE TABLE IF NOT EXISTS traffic.system_latency
(
    run_id           String,
    scenario         LowCardinality(String),
    control_mode     LowCardinality(String),
    seed             UInt32,
    junction_id      LowCardinality(String),
    applied_sim_time Float64,
    max_event_ts_ms  Int64,
    spark_ts_ms      Int64,
    decision_ts_ms   Int64,
    applied_ts_ms    Int64,
    e2e_latency_ms   Int64,
    spark_ms         Int64 MATERIALIZED spark_ts_ms - max_event_ts_ms,
    decision_ms      Int64 MATERIALIZED decision_ts_ms - spark_ts_ms,
    traci_ms         Int64 MATERIALIZED applied_ts_ms - decision_ts_ms,
    ts               DateTime64(3) MATERIALIZED fromUnixTimestamp64Milli(applied_ts_ms)
)
ENGINE = MergeTree
ORDER BY (run_id, junction_id, applied_sim_time);

-- 18 deneyin ozeti (3 senaryo x 2 mod x 3 seed)
CREATE TABLE IF NOT EXISTS traffic.experiment_summary
(
    run_id              String,
    scenario            LowCardinality(String),
    control_mode        LowCardinality(String),
    seed                UInt32,
    avg_waiting_s       Float64,
    avg_queue           Float64,
    max_queue           Float64,
    avg_travel_time_s   Float64,
    throughput_veh_h    Float64,
    avg_speed_mps       Float64,
    avg_stops           Float64,
    completed_vehicles  UInt32
)
ENGINE = MergeTree
ORDER BY (scenario, control_mode, seed);
