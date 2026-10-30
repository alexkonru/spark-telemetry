#!/usr/bin/env python3
"""Автоматический комплекс проверки архитектурных гарантий Apache Spark 3.5.1.

Запуск отдельного теста:
    spark-submit ... /opt/bitnami/spark/jobs/verify_guarantees.py --test <TEST_ID>

Идентификаторы тестов:
  T1       - Перезапуск упавшей задачи (spark.task.maxFailures=4)
  T1_NEG   - Прерывание задания при превышении лимита ошибок задачи
  T2       - Восстановление вычислений при потере вычислительного узла по таймауту Heartbeat
  T3       - Пересчёт Map-стадии при потере промежуточных Shuffle-блоков (FetchFailedException)
  T4       - Чтение из реплицированного кеша (MEMORY_AND_DISK_2) при отказе узла и отсутствии источника
  T5       - Восстановление состояния Standalone Master (FILESYSTEM recovery) без прерывания расчёта
  T6_T8    - Спекулятивное выполнение медленных задач и атомарная запись без дубликатов (OutputCommitCoordinator)
  T7       - Соблюдение квот ресурсов и барьера готовности (minRegisteredResourcesRatio=1.0)
  T9       - Инвариантность результатов агрегации относительно AQE и числа партиций
  T10      - Политики парсинга повреждённых CSV-записей (PERMISSIVE, DROPMALFORMED, FAILFAST)
  T11_HOLD - Фоновая задача для проверки освобождения ресурсов при аварийной остановке драйвера
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import sys
import threading
import time
from datetime import datetime, timedelta
from typing import Any

from pyspark import StorageLevel, TaskContext
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from pipeline import (
    HR_MAX,
    HR_MIN,
    TELEMETRY_SCHEMA,
    aggregate_by_activity,
    open_for_host_user,
    read_raw,
    wait_for_executors,
)

TRIGGER_DIR = "/opt/bitnami/spark/out/triggers"
REPORT_DIR = "/opt/bitnami/spark/out/guarantees"


def write_trigger(name: str, delay: float = 0.0) -> None:
    """Создаёт сигнальный файл синхронизации для оркестратора."""
    def _fire() -> None:
        if delay > 0:
            time.sleep(delay)
        os.makedirs(TRIGGER_DIR, exist_ok=True)
        path = os.path.join(TRIGGER_DIR, name)
        with open(path, "w", encoding="utf-8") as handle:
            handle.write(f"{time.time()}\n")
        open_for_host_user(TRIGGER_DIR)
        print(f"  [TRIGGER] {path}", flush=True)

    if delay > 0:
        threading.Thread(target=_fire, daemon=True).start()
    else:
        _fire()


def save_test_result(test_id: str, passed: bool, details: dict[str, Any]) -> None:
    os.makedirs(REPORT_DIR, exist_ok=True)
    payload = {
        "test_id": test_id,
        "passed": passed,
        "timestamp": time.strftime("%Y-%m-%dT%H:%M:%S"),
        "details": details,
    }
    path = os.path.join(REPORT_DIR, f"{test_id}.json")
    with open(path, "w", encoding="utf-8") as handle:
        json.dump(payload, handle, ensure_ascii=False, indent=2)
    open_for_host_user(REPORT_DIR)
    status_str = "PASS" if passed else "FAIL"
    print(f"\n=== РЕЗУЛЬТАТ ТЕСТА {test_id}: {status_str} ===", flush=True)
    for k, v in details.items():
        print(f"  {k:<34}: {v}", flush=True)


def get_clean_df(spark: SparkSession, input_path: str, limit_rows: int = 0) -> DataFrame:
    """Возвращает детерминированный срез очищенных данных по временному окну."""
    raw = read_raw(spark, input_path)
    if limit_rows > 0:
        cutoff = (datetime(2026, 9, 18, 10, 0, 0) + timedelta(seconds=limit_rows)).strftime(
            "%Y-%m-%d %H:%M:%S"
        )
        raw = raw.filter(F.col("timestamp") < F.lit(cutoff).cast("timestamp"))
    return (
        raw.filter(F.col("heart_rate").isNotNull())
        .filter((F.col("heart_rate") >= HR_MIN) & (F.col("heart_rate") <= HR_MAX))
    )


def run_t1(spark: SparkSession, args: argparse.Namespace) -> int:
    wait_for_executors(spark, 4)
    clean = get_clean_df(spark, args.input, args.limit)
    expected_count = clean.count()

    fail_dir = os.path.join(TRIGGER_DIR, "t1_attempts")
    shutil.rmtree(fail_dir, ignore_errors=True)
    os.makedirs(fail_dir, exist_ok=True)
    open_for_host_user(fail_dir)

    def flaky_partition(idx: int, iterator):
        ctx = TaskContext.get()
        attempt = ctx.attemptNumber() if ctx else 0
        if idx == 0:
            m1 = os.path.join(fail_dir, "fail_1")
            m2 = os.path.join(fail_dir, "fail_2")
            if not os.path.exists(m1):
                with open(m1, "w") as f:
                    f.write("1")
                raise RuntimeError(f"SIMULATED_TRANSIENT_ERROR_1 partition={idx} attempt={attempt}")
            if not os.path.exists(m2):
                with open(m2, "w") as f:
                    f.write("2")
                raise RuntimeError(f"SIMULATED_TRANSIENT_ERROR_2 partition={idx} attempt={attempt}")
        count = sum(1 for _ in iterator)
        yield (idx, attempt, count)

    results = clean.repartition(8).rdd.mapPartitionsWithIndex(flaky_partition).collect()
    actual_count = sum(r[2] for r in results)
    part0_attempt = next(r[1] for r in results if r[0] == 0)
    both_failures_injected = os.path.exists(os.path.join(fail_dir, "fail_1")) and os.path.exists(
        os.path.join(fail_dir, "fail_2")
    )

    passed = (actual_count == expected_count) and both_failures_injected
    save_test_result(
        "T1",
        passed,
        {
            "expected_rows": expected_count,
            "actual_rows": actual_count,
            "two_failures_injected": both_failures_injected,
            "partition_0_final_attempt_num": part0_attempt,
            "max_failures_conf": spark.conf.get("spark.task.maxFailures", "4"),
        },
    )
    return 0 if passed else 1


def run_t1_neg(spark: SparkSession, args: argparse.Namespace) -> int:
    wait_for_executors(spark, 4)
    clean = get_clean_df(spark, args.input, args.limit)

    def always_failing_partition(idx: int, iterator):
        ctx = TaskContext.get()
        attempt = ctx.attemptNumber() if ctx else 0
        if idx == 0 and attempt < 4:
            raise RuntimeError(f"SIMULATED_FATAL_TASK_ERROR partition={idx} attempt={attempt}")
        yield sum(1 for _ in iterator)

    aborted_correctly = False
    error_snippet = ""
    try:
        clean.repartition(8).rdd.mapPartitionsWithIndex(always_failing_partition).collect()
    except Exception as exc:  # noqa: BLE001
        msg = str(exc)
        if "failed 4 times" in msg or "SIMULATED_FATAL_TASK_ERROR" in msg:
            aborted_correctly = True
            for line in msg.splitlines():
                if "failed 4 times" in line or "Job aborted" in line:
                    error_snippet = line.strip()
                    break
            if not error_snippet:
                error_snippet = msg[:200]

    save_test_result(
        "T1_NEG",
        aborted_correctly,
        {
            "job_aborted_as_expected": aborted_correctly,
            "error_summary": error_snippet,
        },
    )
    return 0 if aborted_correctly else 1


def run_t2(spark: SparkSession, args: argparse.Namespace) -> int:
    wait_for_executors(spark, 4)
    clean = get_clean_df(spark, args.input, args.limit)
    expected_count = clean.count()

    base_rdd = clean.select("heart_rate").rdd.coalesce(4)
    write_trigger("isolate_worker_node", delay=1.0)

    def slow_scan(idx: int, iterator):
        time.sleep(3.5)
        yield sum(1 for _ in iterator)

    started = time.perf_counter()
    actual_scan_count = sum(base_rdd.mapPartitionsWithIndex(slow_scan).collect())
    agg_rows = aggregate_by_activity(clean).collect()
    actual_clean_count = sum(r["measurements"] for r in agg_rows)
    elapsed = round(time.perf_counter() - started, 2)

    passed = (
        (actual_scan_count == expected_count)
        and (actual_clean_count == expected_count)
        and (len(agg_rows) == 9)
    )
    save_test_result(
        "T2",
        passed,
        {
            "expected_clean_rows": expected_count,
            "actual_scan_rows": actual_scan_count,
            "actual_clean_rows": actual_clean_count,
            "agg_groups": len(agg_rows),
            "recovery_elapsed_sec": elapsed,
            "network_timeout": spark.conf.get("spark.network.timeout", "8s"),
        },
    )
    return 0 if passed else 1


def run_t3(spark: SparkSession, args: argparse.Namespace) -> int:
    wait_for_executors(spark, 4)
    clean = get_clean_df(spark, args.input, args.limit)
    expected_count = clean.count()

    pairs = clean.select("activity_type", "device_id", "heart_rate").rdd.map(
        lambda r: (f"{r[0]}_{r[1]}_{r[2] % 32}", 1)
    )
    shuffled = pairs.reduceByKey(lambda a, b: a + b, numPartitions=8)

    flag_path = os.path.join(TRIGGER_DIR, "isolate_shuffle_node")
    if os.path.exists(flag_path):
        os.remove(flag_path)

    def reduce_with_node_loss(idx: int, iterator):
        items = list(iterator)
        if not os.path.exists(flag_path):
            try:
                os.makedirs(TRIGGER_DIR, exist_ok=True)
                with open(flag_path, "w", encoding="utf-8") as f:
                    f.write("1\n")
                os.chmod(flag_path, 0o666)
            except OSError:
                pass
            time.sleep(5.0)
        elif idx < 4:
            time.sleep(5.0)
        yield sum(v for _, v in items)

    started = time.perf_counter()
    actual_count = sum(shuffled.mapPartitionsWithIndex(reduce_with_node_loss).collect())
    elapsed = round(time.perf_counter() - started, 2)

    passed = actual_count == expected_count
    save_test_result(
        "T3",
        passed,
        {
            "expected_rows": expected_count,
            "actual_rows": actual_count,
            "shuffle_recovery_sec": elapsed,
        },
    )
    return 0 if passed else 1


def run_t4(spark: SparkSession, args: argparse.Namespace) -> int:
    wait_for_executors(spark, 4)

    temp_csv_dir = "/opt/bitnami/spark/out/temp_t4_csv"
    shutil.rmtree(temp_csv_dir, ignore_errors=True)
    subset = get_clean_df(spark, args.input, 200_000)
    subset.coalesce(4).write.mode("overwrite").option("header", "true").csv(temp_csv_dir)

    cached_rdd = (
        read_raw(spark, temp_csv_dir)
        .select("activity_type", "device_id", "heart_rate")
        .rdd.map(lambda r: ((r[0], r[1]), (1, int(r[2]))))
        .persist(StorageLevel.MEMORY_AND_DISK_2)
    )
    expected_count = cached_rdd.count()

    shutil.rmtree(temp_csv_dir, ignore_errors=True)
    csv_deleted = not os.path.exists(temp_csv_dir)

    write_trigger("isolate_cache_node")
    ack_file = os.path.join(TRIGGER_DIR, "isolate_cache_node_done")
    deadline = time.monotonic() + 20.0
    while time.monotonic() < deadline and not os.path.exists(ack_file):
        time.sleep(0.3)
    time.sleep(10.0)

    agg_map = cached_rdd.reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1])).collectAsMap()
    actual_count = sum(v[0] for v in agg_map.values())
    cached_rdd.unpersist()

    passed = csv_deleted and (actual_count == expected_count) and (len(agg_map) == 9)
    save_test_result(
        "T4",
        passed,
        {
            "storage_level": "MEMORY_AND_DISK_2",
            "source_csv_deleted_before_query": csv_deleted,
            "expected_cached_rows": expected_count,
            "recovered_from_replica_rows": actual_count,
            "agg_groups": len(agg_map),
        },
    )
    return 0 if passed else 1


def run_t5(spark: SparkSession, args: argparse.Namespace) -> int:
    wait_for_executors(spark, 4)
    clean = get_clean_df(spark, args.input, args.limit)
    expected_count = clean.count()

    write_trigger("restart_master", delay=1.5)

    def work_during_master_restart(idx: int, iterator):
        time.sleep(1.0)
        yield sum(1 for _ in iterator)

    started = time.perf_counter()
    actual_count = sum(
        clean.repartition(16).rdd.mapPartitionsWithIndex(work_during_master_restart).collect()
    )
    agg_rows = aggregate_by_activity(clean).collect()
    elapsed = round(time.perf_counter() - started, 2)

    passed = (actual_count == expected_count) and (len(agg_rows) == 9)
    save_test_result(
        "T5",
        passed,
        {
            "expected_rows": expected_count,
            "actual_rows": actual_count,
            "agg_groups": len(agg_rows),
            "elapsed_during_master_restart_sec": elapsed,
        },
    )
    return 0 if passed else 1


def run_t6_t8(spark: SparkSession, args: argparse.Namespace) -> int:
    wait_for_executors(spark, 4)
    spark.conf.set("spark.sql.adaptive.enabled", "false")

    sample_limit = min(args.limit, 100_000) if args.limit > 0 else 100_000
    clean_rdd = get_clean_df(spark, args.input, sample_limit).rdd.repartition(8).cache()
    expected_count = clean_rdd.count()
    num_parts = clean_rdd.getNumPartitions()

    straggler_flag = os.path.join(TRIGGER_DIR, "t6_straggler_started")
    if os.path.exists(straggler_flag):
        os.remove(straggler_flag)

    def straggler_partition(idx: int, iterator):
        ctx = TaskContext.get()
        attempt = ctx.attemptNumber() if ctx else 0
        rows = list(iterator)
        if idx == 0 and attempt == 0 and not os.path.exists(straggler_flag):
            try:
                os.makedirs(TRIGGER_DIR, exist_ok=True)
                with open(straggler_flag, "w") as f:
                    f.write("1")
            except OSError:
                pass
            time.sleep(25.0)
        else:
            time.sleep(0.4)
        return iter(rows)

    out_parquet = os.path.join(REPORT_DIR, "t6_t8_parquet")
    shutil.rmtree(out_parquet, ignore_errors=True)

    started = time.perf_counter()
    spec_rdd = clean_rdd.mapPartitionsWithIndex(straggler_partition)
    spec_df = spark.createDataFrame(spec_rdd, schema=TELEMETRY_SCHEMA)
    spec_df.write.mode("overwrite").parquet(out_parquet)
    elapsed = round(time.perf_counter() - started, 2)

    saved_count = spark.read.parquet(out_parquet).count()
    shutil.rmtree(out_parquet, ignore_errors=True)
    clean_rdd.unpersist()

    passed = (saved_count == expected_count) and (num_parts == 8) and (elapsed < 18.0)
    save_test_result(
        "T6_T8",
        passed,
        {
            "speculation_enabled": spark.conf.get("spark.speculation", "false"),
            "partitions_count": num_parts,
            "expected_rows": expected_count,
            "parquet_committed_rows": saved_count,
            "zero_duplicates": saved_count == expected_count,
            "stage_elapsed_sec": elapsed,
        },
    )
    return 0 if passed else 1


def run_t7(spark: SparkSession, args: argparse.Namespace) -> int:
    immediate_parallelism = int(spark.sparkContext.defaultParallelism)
    min_ratio = spark.conf.get("spark.scheduler.minRegisteredResourcesRatio", "0.0")
    cores_max = spark.conf.get("spark.cores.max", "not_set")

    passed = immediate_parallelism == 4
    save_test_result(
        "T7",
        passed,
        {
            "minRegisteredResourcesRatio": min_ratio,
            "spark_cores_max": cores_max,
            "immediate_defaultParallelism": immediate_parallelism,
        },
    )
    return 0 if passed else 1


def run_t9(spark: SparkSession, args: argparse.Namespace) -> int:
    wait_for_executors(spark, 4)
    clean = get_clean_df(spark, args.input, args.limit).cache()
    clean.count()

    spark.conf.set("spark.sql.adaptive.enabled", "true")
    spark.conf.set("spark.sql.shuffle.partitions", "32")
    res_aqe_32 = [r.asDict() for r in aggregate_by_activity(clean).collect()]

    spark.conf.set("spark.sql.adaptive.enabled", "false")
    spark.conf.set("spark.sql.shuffle.partitions", "4")
    res_no_aqe_4 = [r.asDict() for r in aggregate_by_activity(clean).collect()]

    clean.unpersist()
    passed = (res_aqe_32 == res_no_aqe_4) and (len(res_aqe_32) == 9)
    save_test_result(
        "T9",
        passed,
        {
            "groups_count": len(res_aqe_32),
            "aqe_32_equals_no_aqe_4": res_aqe_32 == res_no_aqe_4,
        },
    )
    return 0 if passed else 1


def run_t10(spark: SparkSession, args: argparse.Namespace) -> int:
    os.makedirs(REPORT_DIR, exist_ok=True)
    bad_csv = os.path.join(REPORT_DIR, "malformed_sample.csv")
    rows = [
        "timestamp,device_id,activity_type,heart_rate,speed_kmh,elevation_m,gps_accuracy_m",
        "2026-09-18T10:00:00,Galaxy_Watch_4,MTB_Cycling,130,22.5,180.0,5.0",
        "2026-09-18T10:00:01,Galaxy_Watch_4,MTB_Cycling,132,23.0,181.0,5.1",
        "2026-09-18T10:00:02,Garmin_Forerunner,XC_Skiing,BROKEN_HR,15.0,190.0,4.5",
        "2026-09-18T10:00:03,Garmin_Forerunner,XC_Skiing,140,16.0,191.0,4.2",
        "2026-09-18T10:00:04,Smartphone_GPS,Trail_Running,155,BAD_SPEED,200.0,6.0",
        "2026-09-18T10:00:05,Smartphone_GPS,Trail_Running,158,12.4,201.0,6.1",
        "2026-09-18T10:00:06,Galaxy_Watch_4,MTB_Cycling,128,21.0,182.0,5.3",
        "2026-09-18T10:00:07,Galaxy_Watch_4,MTB_Cycling,129,21.5,183.0,5.2",
        "2026-09-18T10:00:08,Garmin_Forerunner,XC_Skiing,135,14.8,192.0,4.8",
        "2026-09-18T10:00:09,Smartphone_GPS,Trail_Running,160,13.0,202.0,5.9",
    ]
    with open(bad_csv, "w", encoding="utf-8") as handle:
        handle.write("\n".join(rows) + "\n")
    open_for_host_user(REPORT_DIR)

    def read_mode(mode: str) -> DataFrame:
        return (
            spark.read.schema(TELEMETRY_SCHEMA)
            .option("header", "true")
            .option("timestampFormat", "yyyy-MM-dd'T'HH:mm:ss")
            .option("mode", mode)
            .csv(bad_csv)
        )

    perm_rows = read_mode("PERMISSIVE").select("*").collect()
    perm_total = len(perm_rows)
    perm_null_hr = sum(1 for r in perm_rows if r["heart_rate"] is None)
    perm_null_spd = sum(1 for r in perm_rows if r["speed_kmh"] is None)

    drop_rows = read_mode("DROPMALFORMED").select("*").collect()
    drop_total = len(drop_rows)

    failfast_raised = False
    try:
        read_mode("FAILFAST").select("*").collect()
    except Exception:  # noqa: BLE001
        failfast_raised = True

    passed = (
        perm_total == 10
        and perm_null_hr == 1
        and perm_null_spd == 1
        and drop_total == 8
        and failfast_raised
    )
    save_test_result(
        "T10",
        passed,
        {
            "PERMISSIVE_rows": f"{perm_total} (null_hr={perm_null_hr}, null_speed={perm_null_spd})",
            "DROPMALFORMED_rows": drop_total,
            "FAILFAST_aborted_correctly": failfast_raised,
        },
    )
    return 0 if passed else 1


def run_t11_hold(spark: SparkSession, args: argparse.Namespace) -> int:
    wait_for_executors(spark, 4)
    write_trigger("driver_ready_to_kill", delay=1.0)
    spark.sparkContext.parallelize(range(100), 4).map(lambda x: (time.sleep(30), x)[1]).collect()
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Автотесты гарантий Apache Spark")
    parser.add_argument("--test", required=True, help="ID теста (T1, T1_NEG, T2, T3, T4, T5, T6_T8, T7, T9, T10, T11_HOLD)")
    parser.add_argument("--input", default="/opt/bitnami/spark/data/telemetry.csv")
    parser.add_argument("--limit", type=int, default=500_000, help="лимит строк выборки (0 = весь датасет)")
    args = parser.parse_args(argv)

    spark = SparkSession.builder.appName(f"SparkGuaranteeTest-{args.test}").getOrCreate()
    spark.sparkContext.setLogLevel("INFO")

    dispatch = {
        "T1": run_t1,
        "T1_NEG": run_t1_neg,
        "T2": run_t2,
        "T3": run_t3,
        "T4": run_t4,
        "T5": run_t5,
        "T6_T8": run_t6_t8,
        "T7": run_t7,
        "T9": run_t9,
        "T10": run_t10,
        "T11_HOLD": run_t11_hold,
    }

    try:
        if args.test not in dispatch:
            raise ValueError(f"Неизвестный тест: {args.test}")
        return dispatch[args.test](spark, args)
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())