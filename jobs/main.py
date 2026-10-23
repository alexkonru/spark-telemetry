#!/usr/bin/env python3
"""Точка входа джоба обработки телеметрии.

Запускается один и тот же файл в двух режимах:

    # кластер
    spark-submit --master spark://spark-master:7077 jobs/main.py \
        --out /opt/bitnami/spark/out/cluster --label cluster --explain

    # локально
    spark-submit --master 'local[*]' jobs/main.py \
        --out /opt/bitnami/spark/out/local --label local --explain
"""

from __future__ import annotations

import argparse
import sys
import time

from pipeline import (
    build_session,
    cluster_report,
    step_aggregate,
    step_clean,
    step_quality,
    step_read,
    step_save,
    write_summary,
)

APP_NAME = "SportsTelemetryAnalytics"


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Аналитика спортивной телеметрии в Spark")
    parser.add_argument("--input", default="/opt/bitnami/spark/data/telemetry.csv")
    parser.add_argument("--out", default="/opt/bitnami/spark/out/cluster")
    parser.add_argument("--label", default="cluster", help="метка прогона для отчёта")
    parser.add_argument(
        "--explain",
        action="store_true",
        help="печатать физический план выполнения (df.explain)",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    spark = build_session(f"{APP_NAME}-{args.label}")
    started = time.perf_counter()

    try:
        cluster = cluster_report(spark)
        raw, read_stats = step_read(spark, args.input)
        quality = step_quality(raw)
        clean, clean_stats = step_clean(raw, explain=args.explain)
        aggregation = step_aggregate(clean, explain=args.explain)
        saved = step_save(aggregation, args.out)

        # Освобождаем кешированные DataFrame после сохранения
        aggregation["stats"].unpersist()
        aggregation["hourly"].unpersist()
        clean.unpersist()

        total_seconds = time.perf_counter() - started
        removed = quality["total_rows"] - clean_stats["clean_rows"]

        summary = {
            "label": args.label,
            "input": args.input,
            "output_dir": args.out,
            "cluster": cluster,
            "read": read_stats,
            "quality": quality,
            "clean": clean_stats,
            "aggregate": {
                key: value
                for key, value in aggregation.items()
                if key not in ("stats", "hourly")
            },
            "saved": saved,
            "totals": {
                "total_rows": quality["total_rows"],
                "clean_rows": clean_stats["clean_rows"],
                "removed_rows": removed,
                "removed_percent": round(removed / quality["total_rows"] * 100, 2)
                if quality["total_rows"]
                else 0.0,
                "total_seconds": round(total_seconds, 3),
            },
            "results": aggregation["stats_rows"],
        }

        print()
        print("=" * 78)
        print(f"ИТОГ ПРОГОНА [{args.label.upper()}]")
        print("=" * 78)
        print(f"  прочитано строк          {summary['totals']['total_rows']:,}")
        print(f"  после очистки            {summary['totals']['clean_rows']:,}")
        print(
            f"  отброшено аномалий       {removed:,} "
            f"({summary['totals']['removed_percent']} %)"
        )
        print(f"  строк в результате       {len(aggregation['stats_rows'])}")
        print(f"  суммарное время джоба    {total_seconds:.2f} с")
        print(f"  каталог результата       {args.out}")

        path = write_summary(args.out, summary)
        print(f"  сводка в JSON            {path}")
        print()
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
