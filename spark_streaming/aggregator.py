"""sim_time tabanli pencereleme ve main/side kavsak metrik toplulastirma modulu.

KATMAN AYRIMI: Bu modul yalnizca akis analizi (pencereleme ve toplulastirma) yapar.
Karar mantigi (LOW/MEDIUM/HIGH, hysteresis, cooldown, plan secimi) veya TraCI icermez.
"""

from __future__ import annotations

from pyspark.sql import Column, DataFrame, functions as F

from spark_streaming.config import DEFAULT_JUNCTION_LANE_COUNTS
from spark_streaming.schemas import RAW_JUNCTION_SCHEMA


def parse_kafka_raw_stream(kafka_df: DataFrame) -> DataFrame:
    """Kafka ham bayt akisini traffic.raw.junction JSON semasina ayristirir."""
    return (
        kafka_df.select(
            F.from_json(F.col("value").cast("string"), RAW_JUNCTION_SCHEMA).alias("data")
        )
        .select("data.*")
        .filter(F.col("run_id").isNotNull() & F.col("junction_id").isNotNull())
    )


def _lane_count_expr(
    junction_lane_counts: dict[str, tuple[int, int]],
    approach_idx: int,
) -> Column:
    """Her junction_id icin (main=0, side=1) serit sayisini Catalyst native CASE WHEN ile dondurur."""
    expr: Column | None = None
    for jid, counts in sorted(junction_lane_counts.items()):
        val = float(counts[approach_idx])
        if expr is None:
            expr = F.when(F.col("junction_id") == jid, F.lit(val))
        else:
            expr = expr.when(F.col("junction_id") == jid, F.lit(val))
    if expr is None:
        return F.lit(1.0)
    return expr.otherwise(F.lit(1.0))


def build_windowed_metrics(
    raw_df: DataFrame,
    window_size_sim_s: int = 10,
    watermark_sim_s: int = 5,
    target_run_id: str = "",
    junction_lane_counts: dict[str, tuple[int, int]] | None = None,
) -> DataFrame:
    """sim_time tabanli tumbling pencereleme ve main/side kavsak agregasyonu uygular.

    NOT:
    - Olay zamani duvar saati yerine sim_time alanindan uretilir (UTC oturumunda
      window_start_sim_s ve window_end_sim_s 0.0, 10.0, 20.0 ... seklinde birebir doner).
    - Spark Structured Streaming kisiti geregi COUNT(DISTINCT ...) kullanilmaz.
    - main_queue_sum = (sum_main_queue / count_main_records) * main_lane_count
      formulu penceredeki saniye basina ortalama ana yon kuyruk toplamini verir
      (10 sn pencerede 10 kat sismez; thresholds.yaml high_enter=12.0 olcegindedir).
    """
    lane_counts = junction_lane_counts or DEFAULT_JUNCTION_LANE_COUNTS

    df = raw_df
    if target_run_id:
        df = df.filter(F.col("run_id") == target_run_id)

    df = df.withColumn("event_time", F.timestamp_seconds(F.col("sim_time")))

    agg_df = (
        df.withWatermark("event_time", f"{watermark_sim_s} seconds")
        .groupBy(
            "run_id",
            "scenario",
            "control_mode",
            "seed",
            "junction_id",
            F.window(F.col("event_time"), f"{window_size_sim_s} seconds").alias("w"),
        )
        .agg(
            F.max("event_ts_ms").cast("long").alias("max_event_ts_ms"),
            F.count("*").cast("int").alias("record_count"),
            F.sum(
                F.when(F.col("approach") == "main", F.col("queue_length").cast("double")).otherwise(
                    F.lit(0.0)
                )
            ).alias("_main_q_total"),
            F.sum(
                F.when(F.col("approach") == "main", F.lit(1.0)).otherwise(F.lit(0.0))
            ).alias("_main_rec_cnt"),
            F.sum(
                F.when(F.col("approach") == "side", F.col("queue_length").cast("double")).otherwise(
                    F.lit(0.0)
                )
            ).alias("_side_q_total"),
            F.sum(
                F.when(F.col("approach") == "side", F.lit(1.0)).otherwise(F.lit(0.0))
            ).alias("_side_rec_cnt"),
            F.max("queue_length").cast("double").alias("max_lane_queue"),
            F.round(F.avg("waiting_time_s"), 3).cast("double").alias("avg_waiting_s"),
            F.round(F.avg("mean_speed_mps"), 3).cast("double").alias("avg_speed_mps"),
            F.round(F.avg("occupancy_pct"), 2).cast("double").alias("avg_occupancy_pct"),
        )
    )

    main_lanes_col = _lane_count_expr(lane_counts, 0)
    side_lanes_col = _lane_count_expr(lane_counts, 1)

    main_q_expr = F.round(
        F.when(
            F.col("_main_rec_cnt") > F.lit(0.0),
            (F.col("_main_q_total") / F.col("_main_rec_cnt")) * main_lanes_col,
        ).otherwise(F.lit(0.0)),
        3,
    ).cast("double")

    side_q_expr = F.round(
        F.when(
            F.col("_side_rec_cnt") > F.lit(0.0),
            (F.col("_side_q_total") / F.col("_side_rec_cnt")) * side_lanes_col,
        ).otherwise(F.lit(0.0)),
        3,
    ).cast("double")

    return (
        agg_df.withColumn("main_queue_sum", main_q_expr)
        .withColumn("side_queue_sum", side_q_expr)
        .withColumn(
            "total_queue",
            F.round(F.col("main_queue_sum") + F.col("side_queue_sum"), 3).cast("double"),
        )
        .select(
            F.col("run_id"),
            F.col("scenario"),
            F.col("control_mode"),
            F.col("seed").cast("int").alias("seed"),
            F.col("junction_id"),
            F.unix_timestamp(F.col("w.start")).cast("double").alias("window_start_sim_s"),
            F.unix_timestamp(F.col("w.end")).cast("double").alias("window_end_sim_s"),
            F.col("max_event_ts_ms").cast("long").alias("max_event_ts_ms"),
            F.lit(0).cast("long").alias("spark_ts_ms"),
            F.col("record_count").cast("int").alias("record_count"),
            F.col("total_queue"),
            F.col("main_queue_sum"),
            F.col("side_queue_sum"),
            F.col("max_lane_queue"),
            F.col("avg_waiting_s"),
            F.col("avg_speed_mps"),
            F.col("avg_occupancy_pct"),
        )
    )
