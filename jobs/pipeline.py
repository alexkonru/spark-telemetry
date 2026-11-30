from __future__ import annotations

import json
import os
import time
import urllib.request
from typing import Any

from pyspark.sql import DataFrame, SparkSession, functions as F
from pyspark.sql.types import (
    DoubleType, IntegerType, StringType, StructField, StructType, TimestampType,
)

HR_MIN, HR_MAX = 50, 220
MASTER_WEBUI_PORT = int(os.environ.get("SPARK_MASTER_WEBUI_PORT", "8080"))

TELEMETRY_SCHEMA = StructType([
    StructField("timestamp", TimestampType(), True),
    StructField("device_id", StringType(), True),
    StructField("activity_type", StringType(), True),
    StructField("heart_rate", IntegerType(), True),
    StructField("speed_kmh", DoubleType(), True),
    StructField("elevation_m", DoubleType(), True),
    StructField("gps_accuracy_m", DoubleType(), True),
])


def section(title: str) -> None:
    print(f"\n{'=' * 78}\n{title}\n{'=' * 78}")


def kv(key: str, value: Any) -> None:
    print(f"  {key:<24}: {value}")


def build_session(app_name: str) -> SparkSession:
    spark = SparkSession.builder.appName(app_name).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def wait_for_executors(spark: SparkSession, expected: int, timeout: int = 30) -> int:
    deadline = time.monotonic() + timeout
    granted = 0
    while expected > 0 and time.monotonic() < deadline:
        granted = int(spark.sparkContext.defaultParallelism)
        if granted >= expected:
            return granted
        time.sleep(0.5)
    return granted


def _master_json(master_url: str) -> tuple[str | None, dict[str, Any] | None]:
    if not master_url.startswith("spark://"):
        return None, None
    host = master_url[len("spark://"):].split(":")[0]
    url = f"http://{host}:{MASTER_WEBUI_PORT}/json/"
    with urllib.request.urlopen(url, timeout=10) as resp:
        return url, json.load(resp)


def executors_report(spark: SparkSession) -> dict[str, Any]:
    sc = spark.sparkContext
    if not sc.master.startswith("spark://"):
        return {
            "source": "local", "master_web_ui": None, "workers": [],
            "executors": [{"id": "driver", "host": "local", "cores": int(sc.defaultParallelism),
                           "memory_mb": None, "app_id": sc.applicationId}],
        }
    try:
        url, m = _master_json(sc.master)
        workers = [{
            "id": w.get("id"), "host": w.get("host"), "state": w.get("state"),
            "cores": int(w.get("cores") or 0), "cores_used": int(w.get("coresused") or 0),
            "memory_mb": int(w.get("memory") or 0), "memory_used_mb": int(w.get("memoryused") or 0),
            "web_ui": w.get("webuiaddress"),
        } for w in m.get("workers", [])]
        return {
            "source": "master-rest-api", "master_web_ui": url,
            "master_status": m.get("status"), "alive_workers": m.get("aliveworkers"),
            "total_cores": m.get("cores"), "used_cores": m.get("coresused"),
            "total_memory_mb": m.get("memory"), "workers": workers,
        }
    except Exception as err:
        return {"source": "error", "error": str(err), "workers": [], "executors": []}


def cluster_report(spark: SparkSession) -> dict[str, Any]:
    sc = spark.sparkContext
    try:
        _, m = _master_json(sc.master)
        expected = int(m.get("cores") or 0) if m else int(sc.defaultParallelism)
    except Exception:
        expected = 0
    wait_for_executors(spark, expected)

    report = {
        "spark_version": spark.version, "master_url": sc.master,
        "app_id": sc.applicationId, "app_name": sc.appName, "web_ui": sc.uiWebUrl,
        "default_parallelism": sc.defaultParallelism,
        "shuffle_partitions": int(spark.conf.get("spark.sql.shuffle.partitions", "200")),
        "adaptive_enabled": spark.conf.get("spark.sql.adaptive.enabled", "false"),
        "cluster_state": executors_report(spark),
    }
    section("ШАГ 1. ИНИЦИАЛИЗАЦИЯ SESSION И СВЕДЕНИЯ О КЛАСТЕРЕ")
    for k, v in [("версия Spark", report["spark_version"]), ("адрес master", report["master_url"]),
                 ("applicationId", report["app_id"]), ("defaultParallelism", report["default_parallelism"]),
                 ("shuffle-партиций", report["shuffle_partitions"]), ("adaptive query exec", report["adaptive_enabled"])]:
        kv(k, v)
    return report


def read_raw(spark: SparkSession, path: str) -> DataFrame:
    return (spark.read.schema(TELEMETRY_SCHEMA)
            .option("header", "true").option("timestampFormat", "yyyy-MM-dd'T'HH:mm:ss")
            .option("mode", "PERMISSIVE").csv(path))


def step_read(spark: SparkSession, path: str) -> tuple[DataFrame, dict[str, Any]]:
    t0 = time.perf_counter()
    raw = read_raw(spark, path)
    total, dt = raw.count(), time.perf_counter() - t0
    section("ШАГ 2. ЧТЕНИЕ ДАННЫХ")
    kv("прочитано строк", f"{total:,}")
    kv("время чтения", f"{dt:.2f} с")
    raw.show(5, truncate=False)
    return raw, {"total_rows": total, "read_seconds": round(dt, 3)}


def step_quality(raw: DataFrame) -> dict[str, Any]:
    section("ШАГ 3. ОЦЕНКА КАЧЕСТВА ДАННЫХ")
    t0 = time.perf_counter()
    hr = F.col("heart_rate")
    m = raw.select(
        F.count("*").alias("total"),
        F.sum(F.when(hr.isNull(), 1).otherwise(0)).alias("null"),
        F.sum(F.when(hr < HR_MIN, 1).otherwise(0)).alias("below_min"),
        F.sum(F.when(hr > HR_MAX, 1).otherwise(0)).alias("above_max"),
        F.sum(F.when((hr >= HR_MIN) & (hr <= HR_MAX), 1).otherwise(0)).alias("ok"),
        F.sum(F.when(F.col("speed_kmh").isNull(), 1).otherwise(0)).alias("empty_speed"),
        F.sum(F.when(F.col("gps_accuracy_m").isNull(), 1).otherwise(0)).alias("empty_gps"),
        F.countDistinct("timestamp").alias("distinct_ts"),
    ).first()
    dt = time.perf_counter() - t0
    by_status = {k: int(m[k] or 0) for k in ("ok", "below_min", "above_max", "null")}
    kv("пульс по статусам", by_status)
    kv("время проверки", f"{dt:.2f} с")
    return {
        "total_rows": int(m["total"] or 0), "heart_rate_status": by_status,
        "empty_speed_kmh": int(m["empty_speed"] or 0), "empty_gps_accuracy_m": int(m["empty_gps"] or 0),
        "distinct_timestamps": int(m["distinct_ts"] or 0), "quality_seconds": round(dt, 3),
    }


def step_clean(raw: DataFrame, explain: bool) -> tuple[DataFrame, dict[str, Any]]:
    section("ШАГ 4. ОЧИСТКА ДАННЫХ")
    t0 = time.perf_counter()
    clean = raw.filter(F.col("heart_rate").between(HR_MIN, HR_MAX)).persist()
    s = clean.agg(F.count("*").alias("cnt"), F.min("heart_rate").alias("lo"),
                  F.max("heart_rate").alias("hi"), F.avg("heart_rate").alias("avg_hr")).first()
    dt = time.perf_counter() - t0
    kv("осталось строк", f"{int(s['cnt'] or 0):,}")
    kv("время очистки", f"{dt:.2f} с")
    if explain:
        clean.explain("formatted")
    return clean, {
        "clean_rows": int(s["cnt"] or 0), "clean_seconds": round(dt, 3),
        "min_heart_rate": s["lo"], "max_heart_rate": s["hi"],
        "avg_heart_rate": round(s["avg_hr"], 2) if s["avg_hr"] is not None else None,
    }


def aggregate_by_activity(clean: DataFrame) -> DataFrame:
    return (clean.groupBy("activity_type", "device_id").agg(
        F.count("*").alias("measurements"),
        F.round(F.avg("heart_rate"), 1).alias("avg_heart_rate"),
        F.expr("percentile_approx(heart_rate, 0.5)").alias("median_heart_rate"),
        F.round(F.stddev("heart_rate"), 1).alias("stddev_heart_rate"),
        F.min("heart_rate").alias("min_heart_rate"),
        F.max("heart_rate").alias("max_heart_rate"),
        F.round(F.avg("speed_kmh"), 2).alias("avg_speed_kmh"),
        F.round(F.max("speed_kmh"), 2).alias("max_speed_kmh"),
        F.round(F.min("elevation_m"), 1).alias("min_elevation_m"),
        F.round(F.max("elevation_m"), 1).alias("max_elevation_m"),
        F.round(F.avg("gps_accuracy_m"), 2).alias("avg_gps_accuracy_m"),
    ).orderBy("activity_type", "device_id"))


def aggregate_by_hour(clean: DataFrame) -> DataFrame:
    return (clean.withColumn("hour", F.hour("timestamp")).groupBy("activity_type", "hour").agg(
        F.count("*").alias("measurements"),
        F.round(F.avg("heart_rate"), 1).alias("avg_heart_rate"),
        F.round(F.avg("speed_kmh"), 2).alias("avg_speed_kmh"),
    ).orderBy("activity_type", "hour"))


def step_aggregate(clean: DataFrame, explain: bool) -> dict[str, Any]:
    section("ШАГ 5. АГРЕГАЦИЯ")
    t0 = time.perf_counter()
    stats = aggregate_by_activity(clean).cache()
    rows, agg_dt = stats.collect(), time.perf_counter() - t0
    if explain:
        stats.explain("formatted")
    stats.show(20, truncate=False)

    t1 = time.perf_counter()
    hourly = aggregate_by_hour(clean).cache()
    hourly_cnt, hourly_dt = hourly.count(), time.perf_counter() - t1
    hourly.show(12, truncate=False)
    return {
        "stats": stats, "hourly": hourly, "stats_rows": [r.asDict() for r in rows],
        "hourly_rows": hourly_cnt, "aggregate_seconds": round(agg_dt, 3),
        "hourly_seconds": round(hourly_dt, 3),
    }


def open_for_host_user(path: str) -> None:
    for root, dirs, files in os.walk(path):
        for name in dirs + files:
            try:
                os.chmod(os.path.join(root, name), 0o777)
            except OSError:
                pass
    try:
        os.chmod(path, 0o777)
    except OSError:
        pass


def step_save(result: dict[str, Any], out_dir: str) -> dict[str, Any]:
    section("ШАГ 6. СОХРАНЕНИЕ РЕЗУЛЬТАТОВ")
    t0 = time.perf_counter()
    os.makedirs(out_dir, exist_ok=True)
    paths = {k: os.path.join(out_dir, k) for k in ("stats_parquet", "hourly_parquet", "stats_csv")}
    result["stats"].write.mode("overwrite").parquet(paths["stats_parquet"])
    result["hourly"].write.mode("overwrite").parquet(paths["hourly_parquet"])
    result["stats"].coalesce(1).write.mode("overwrite").option("header", "true").csv(paths["stats_csv"])
    open_for_host_user(out_dir)
    dt = time.perf_counter() - t0
    kv("время записи", f"{dt:.2f} с")
    return {**paths, "save_seconds": round(dt, 3)}


def write_summary(out_dir: str, summary: dict[str, Any]) -> str:
    path = os.path.join(out_dir, "summary.json")
    os.makedirs(out_dir, exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        json.dump(summary, f, ensure_ascii=False, indent=2)
    open_for_host_user(out_dir)
    return path
