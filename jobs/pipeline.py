#!/usr/bin/env python3
"""Конвейер обработки телеметрии на PySpark.

Модуль содержит всю логику задачи и не зависит от способа запуска: его можно
вызвать как в кластере (`spark-submit --master spark://spark-master:7077`),
так и в локальном режиме (`--master local[*]`).
"""

from __future__ import annotations

import json
import os
import time
import urllib.request
from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

# Допустимый физиологический диапазон пульса, уд/мин.
HR_MIN = 50
HR_MAX = 220

MASTER_WEBUI_PORT = int(os.environ.get("SPARK_MASTER_WEBUI_PORT", "8080"))

TELEMETRY_SCHEMA = StructType(
    [
        StructField("timestamp", TimestampType(), True),
        StructField("device_id", StringType(), True),
        StructField("activity_type", StringType(), True),
        StructField("heart_rate", IntegerType(), True),
        StructField("speed_kmh", DoubleType(), True),
        StructField("elevation_m", DoubleType(), True),
        StructField("gps_accuracy_m", DoubleType(), True),
    ]
)

HR_STATUS_LABELS = {
    "null": "нет значения",
    "below_min": f"ниже нормы (< {HR_MIN})",
    "above_max": f"выше нормы (> {HR_MAX})",
    "ok": "в пределах нормы",
}


# --------------------------------------------------------------------------- #
# Вывод в консоль
# --------------------------------------------------------------------------- #
def section(title: str) -> None:
    print()
    print("=" * 78)
    print(title)
    print("=" * 78)


def kv(key: str, value: Any) -> None:
    print(f"  {key:<24}: {value}")


# --------------------------------------------------------------------------- #
# Этап 1. Инициализация и сведения о кластере
# --------------------------------------------------------------------------- #
def build_session(app_name: str) -> SparkSession:
    spark = SparkSession.builder.appName(app_name).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def wait_for_executors(
    spark: SparkSession, expected: int, timeout: int = 30
) -> int:
    """Ждёт, пока мастер зарегистрирует исполнители на все ожидаемые ядра.

    `defaultParallelism` в standalone вычисляется как `max(totalCoreCount, 2)`.
    Сразу после старта сессии счётчик ядер ещё равен 0, и Spark возвращает 2.
    Ожидание гарантирует, что задачи и отчёт стартуют при полной готовности узлов.
    """
    if expected <= 0:
        return 0

    context = spark.sparkContext
    deadline = time.monotonic() + timeout
    granted = 0
    while time.monotonic() < deadline:
        granted = int(context.defaultParallelism)
        if granted >= expected:
            return granted
        time.sleep(0.5)
    return granted


def fetch_json(url: str, timeout: int = 10) -> Any:
    with urllib.request.urlopen(url, timeout=timeout) as response:
        return json.load(response)


def master_webui_host(master_url: str) -> str | None:
    if not master_url.startswith("spark://"):
        return None
    return master_url[len("spark://"):].split(":")[0]


def executors_report(spark: SparkSession) -> dict[str, Any]:
    """Состояние вычислительных узлов по данным REST API мастера."""
    context = spark.sparkContext
    host = master_webui_host(context.master)

    if host is None:
        return {
            "source": "local",
            "master_web_ui": None,
            "workers": [],
            "executors": [
                {
                    "id": "driver",
                    "host": "local",
                    "cores": int(context.defaultParallelism),
                    "memory_mb": None,
                    "app_id": context.applicationId,
                }
            ],
        }

    master_url = f"http://{host}:{MASTER_WEBUI_PORT}/json/"
    try:
        master = fetch_json(master_url)
    except Exception as error:  # noqa: BLE001
        return {
            "source": "error",
            "master_web_ui": master_url,
            "error": str(error),
            "workers": [],
            "executors": [],
        }

    workers = [
        {
            "id": item.get("id"),
            "host": item.get("host"),
            "state": item.get("state"),
            "cores": int(item.get("cores") or 0),
            "cores_used": int(item.get("coresused") or 0),
            "memory_mb": int(item.get("memory") or 0),
            "memory_used_mb": int(item.get("memoryused") or 0),
            "web_ui": item.get("webuiaddress"),
        }
        for item in master.get("workers", [])
    ]

    return {
        "source": "master-rest-api",
        "master_web_ui": master_url,
        "master_status": master.get("status"),
        "alive_workers": master.get("aliveworkers"),
        "total_cores": master.get("cores"),
        "used_cores": master.get("coresused"),
        "total_memory_mb": master.get("memory"),
        "workers": workers,
    }


def cluster_report(spark: SparkSession) -> dict[str, Any]:
    context = spark.sparkContext

    expected_cores = 0
    host = master_webui_host(context.master)
    if host is not None:
        try:
            master_state = fetch_json(f"http://{host}:{MASTER_WEBUI_PORT}/json/")
            expected_cores = int(master_state.get("cores") or 0)
        except Exception:  # noqa: BLE001
            expected_cores = 0
    else:
        expected_cores = int(context.defaultParallelism)
    wait_for_executors(spark, expected_cores)

    report = {
        "spark_version": spark.version,
        "master_url": context.master,
        "app_id": context.applicationId,
        "app_name": context.appName,
        "web_ui": context.uiWebUrl,
        "default_parallelism": context.defaultParallelism,
        "shuffle_partitions": int(
            spark.conf.get("spark.sql.shuffle.partitions", "200")
        ),
        "adaptive_enabled": spark.conf.get("spark.sql.adaptive.enabled", "false"),
        "cluster_state": executors_report(spark),
    }

    section("ШАГ 1. ИНИЦИАЛИЗАЦИЯ SESSION И СВЕДЕНИЯ О КЛАСТЕРЕ")
    kv("версия Spark", report["spark_version"])
    kv("адрес master", report["master_url"])
    kv("имя приложения", report["app_name"])
    kv("applicationId", report["app_id"])
    kv("Web UI драйвера", report["web_ui"])
    kv("defaultParallelism", report["default_parallelism"])
    kv("shuffle-партиций", report["shuffle_partitions"])
    kv("adaptive query exec", report["adaptive_enabled"])

    cluster = report["cluster_state"]
    print(f"  состояние кластера (источник: {cluster['source']}):")
    if cluster["source"] == "master-rest-api":
        print(f"    REST API мастера: {cluster['master_web_ui']}")
        print(
            f"    воркеров в состоянии ALIVE: {cluster['alive_workers']}, "
            f"ядер {cluster['used_cores']}/{cluster['total_cores']}, "
            f"память {cluster['total_memory_mb']} МБ"
        )
        for worker in cluster["workers"]:
            print(
                f"    узел {worker['id']:<44} {worker['state']:<6} "
                f"хост={worker['host']} ядер={worker['cores']} "
                f"память={worker['memory_mb']} МБ"
            )
    elif cluster.get("error"):
        print(f"    ошибка опроса: {cluster['error']}")
    return report


# --------------------------------------------------------------------------- #
# Этап 2. Чтение данных
# --------------------------------------------------------------------------- #
def read_raw(spark: SparkSession, path: str) -> DataFrame:
    return (
        spark.read.schema(TELEMETRY_SCHEMA)
        .option("header", "true")
        .option("timestampFormat", "yyyy-MM-dd'T'HH:mm:ss")
        .option("mode", "PERMISSIVE")
        .csv(path)
    )


def step_read(spark: SparkSession, path: str) -> tuple[DataFrame, dict[str, Any]]:
    started = time.perf_counter()
    raw = read_raw(spark, path)
    total = raw.count()
    read_seconds = time.perf_counter() - started

    section("ШАГ 2. ЧТЕНИЕ ДАННЫХ")
    kv("источник", path)
    kv("режим чтения", "PERMISSIVE (явная StructType-схема)")
    kv("прочитано строк", f"{total:,}")
    kv("время чтения", f"{read_seconds:.2f} с")

    print()
    print("  схема данных:")
    raw.printSchema()

    print()
    print("  первые 5 строк:")
    raw.show(5, truncate=False)

    return raw, {"total_rows": total, "read_seconds": round(read_seconds, 3)}


# --------------------------------------------------------------------------- #
# Этап 3. Оценка качества (за один проход по данным)
# --------------------------------------------------------------------------- #
def step_quality(raw: DataFrame) -> dict[str, Any]:
    section("ШАГ 3. ОЦЕНКА КАЧЕСТВА ДАННЫХ")

    started = time.perf_counter()
    hr = F.col("heart_rate")
    metrics = raw.select(
        F.count("*").alias("total"),
        F.sum(F.when(hr.isNull(), 1).otherwise(0)).alias("null"),
        F.sum(F.when(hr < HR_MIN, 1).otherwise(0)).alias("below_min"),
        F.sum(F.when(hr > HR_MAX, 1).otherwise(0)).alias("above_max"),
        F.sum(F.when((hr >= HR_MIN) & (hr <= HR_MAX), 1).otherwise(0)).alias("ok"),
        F.sum(F.when(F.col("speed_kmh").isNull(), 1).otherwise(0)).alias("empty_speed"),
        F.sum(F.when(F.col("gps_accuracy_m").isNull(), 1).otherwise(0)).alias("empty_gps"),
        F.countDistinct("timestamp").alias("distinct_ts"),
    ).first()
    quality_seconds = time.perf_counter() - started

    total = int(metrics["total"] or 0)
    by_status = {
        "ok": int(metrics["ok"] or 0),
        "below_min": int(metrics["below_min"] or 0),
        "above_max": int(metrics["above_max"] or 0),
        "null": int(metrics["null"] or 0),
    }
    empty_speed = int(metrics["empty_speed"] or 0)
    empty_gps = int(metrics["empty_gps"] or 0)
    distinct_ts = int(metrics["distinct_ts"] or 0)

    print("  распределение показаний пульсометра:")
    for status in ("ok", "below_min", "above_max", "null"):
        count = by_status[status]
        share = count / total * 100 if total else 0.0
        print(f"    {HR_STATUS_LABELS[status]:<22} {count:>10,}  ({share:5.2f} %)")
    print(f"    {'ИТОГО':<22} {total:>10,}")

    print()
    print("  пропуски в остальных колонках:")
    print(f"    speed_kmh = NULL           {empty_speed:>10,}")
    print(f"    gps_accuracy_m = NULL      {empty_gps:>10,}")
    print(f"    уникальных отметок времени {distinct_ts:>10,} из {total:,} строк")
    print(f"  время проверки               {quality_seconds:.2f} с")

    return {
        "total_rows": total,
        "heart_rate_status": by_status,
        "empty_speed_kmh": empty_speed,
        "empty_gps_accuracy_m": empty_gps,
        "distinct_timestamps": distinct_ts,
        "quality_seconds": round(quality_seconds, 3),
    }


# --------------------------------------------------------------------------- #
# Этап 4. Очистка (материализация кеша и статистика за один action)
# --------------------------------------------------------------------------- #
def step_clean(raw: DataFrame, explain: bool) -> tuple[DataFrame, dict[str, Any]]:
    section("ШАГ 4. ОЧИСТКА ДАННЫХ")

    started = time.perf_counter()
    clean = (
        raw.filter(F.col("heart_rate").isNotNull())
        .filter((F.col("heart_rate") >= HR_MIN) & (F.col("heart_rate") <= HR_MAX))
        .persist()
    )
    stats_row = clean.agg(
        F.count("*").alias("cnt"),
        F.min("heart_rate").alias("lo"),
        F.max("heart_rate").alias("hi"),
        F.avg("heart_rate").alias("avg_hr"),
    ).first()
    clean_seconds = time.perf_counter() - started

    clean_count = int(stats_row["cnt"] or 0)
    min_hr = stats_row["lo"]
    max_hr = stats_row["hi"]
    avg_hr = stats_row["avg_hr"]

    print(f"  правило                     heart_rate BETWEEN {HR_MIN} AND {HR_MAX}")
    print(f"  осталось строк              {clean_count:,}")
    print(f"  время очистки               {clean_seconds:.2f} с")
    if min_hr is not None:
        print(f"  пульс после очистки         мин={min_hr}, среднее={avg_hr:.1f}, макс={max_hr}")

    if explain:
        print()
        print("  физический план выполнения (df.explain):")
        clean.explain("formatted")

    return clean, {
        "clean_rows": clean_count,
        "clean_seconds": round(clean_seconds, 3),
        "min_heart_rate": min_hr,
        "max_heart_rate": max_hr,
        "avg_heart_rate": round(avg_hr, 2) if avg_hr is not None else None,
    }


# --------------------------------------------------------------------------- #
# Этап 5. Агрегация
# --------------------------------------------------------------------------- #
def aggregate_by_activity(clean: DataFrame) -> DataFrame:
    return (
        clean.groupBy("activity_type", "device_id")
        .agg(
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
        )
        .orderBy("activity_type", "device_id")
    )


def aggregate_by_hour(clean: DataFrame) -> DataFrame:
    return (
        clean.withColumn("hour", F.hour(F.col("timestamp")))
        .groupBy("activity_type", "hour")
        .agg(
            F.count("*").alias("measurements"),
            F.round(F.avg("heart_rate"), 1).alias("avg_heart_rate"),
            F.round(F.avg("speed_kmh"), 2).alias("avg_speed_kmh"),
        )
        .orderBy("activity_type", "hour")
    )


def step_aggregate(clean: DataFrame, explain: bool) -> dict[str, Any]:
    section("ШАГ 5. АГРЕГАЦИЯ ПО ТИПУ АКТИВНОСТИ И УСТРОЙСТВУ")

    started = time.perf_counter()
    stats = aggregate_by_activity(clean).cache()
    rows = stats.collect()
    aggregate_seconds = time.perf_counter() - started

    if explain:
        print("  физический план выполнения:")
        stats.explain("formatted")
        print()

    stats.show(20, truncate=False)

    started = time.perf_counter()
    hourly = aggregate_by_hour(clean).cache()
    hourly_count = hourly.count()
    hourly_seconds = time.perf_counter() - started

    print()
    print("  почасовой профиль нагрузки (первые 12 строк):")
    hourly.show(12, truncate=False)
    print(f"  строк в почасовом профиле: {hourly_count}")
    print(f"  время агрегации          : {aggregate_seconds:.2f} с")
    print(f"  время почасовой сводки   : {hourly_seconds:.2f} с")

    return {
        "stats": stats,
        "hourly": hourly,
        "stats_rows": [row.asDict() for row in rows],
        "hourly_rows": hourly_count,
        "aggregate_seconds": round(aggregate_seconds, 3),
        "hourly_seconds": round(hourly_seconds, 3),
    }


# --------------------------------------------------------------------------- #
# Этап 6. Сохранение результатов
# --------------------------------------------------------------------------- #
def open_for_host_user(path: str) -> None:
    """Открывает каталог и его содержимое (права 0777) для пользователя хоста."""
    for root, directories, files_list in os.walk(path):
        for name in directories + files_list:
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

    started = time.perf_counter()
    os.makedirs(out_dir, exist_ok=True)

    stats_parquet = os.path.join(out_dir, "stats_parquet")
    hourly_parquet = os.path.join(out_dir, "hourly_parquet")
    stats_csv = os.path.join(out_dir, "stats_csv")

    result["stats"].write.mode("overwrite").parquet(stats_parquet)
    result["hourly"].write.mode("overwrite").parquet(hourly_parquet)
    (
        result["stats"]
        .coalesce(1)
        .write.mode("overwrite")
        .option("header", "true")
        .csv(stats_csv)
    )
    open_for_host_user(out_dir)
    save_seconds = time.perf_counter() - started

    print(f"  Parquet (агрегаты)   -> {stats_parquet}")
    print(f"  Parquet (по часам)   -> {hourly_parquet}")
    print(f"  CSV (один файл)      -> {stats_csv}")
    print(f"  время записи         {save_seconds:.2f} с")

    return {
        "stats_parquet": stats_parquet,
        "hourly_parquet": hourly_parquet,
        "stats_csv": stats_csv,
        "save_seconds": round(save_seconds, 3),
    }


def write_summary(out_dir: str, summary: dict[str, Any]) -> str:
    path = os.path.join(out_dir, "summary.json")
    os.makedirs(out_dir, exist_ok=True)
    with open(path, "w", encoding="utf-8") as handle:
        json.dump(summary, handle, ensure_ascii=False, indent=2)
    open_for_host_user(out_dir)
    return path
