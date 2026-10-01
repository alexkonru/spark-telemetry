#!/usr/bin/env python3
"""Сравнение двух прогонов одного и того же джоба.

Читает сводки `summary.json`, которые джоб оставляет в `out/cluster` и
`out/local`, и печатает готовую markdown-таблицу для технического отчёта.

Запуск:
    python3 jobs/compare.py out/cluster out/local
"""

from __future__ import annotations

import json
import os
import sys


def load(path: str) -> dict:
    with open(path, "r", encoding="utf-8") as handle:
        return json.load(handle)


def seconds(value: float | None) -> str:
    return "—" if value is None else f"{value:.2f}"


def topology(second: dict) -> dict:
    """Сводит сведения о вычислительных узлах для таблицы сравнения."""
    cluster = second["cluster"]["cluster_state"]
    if cluster["source"] == "local":
        return {
            "nodes": "нет, локальный режим",
            "cores": str(cluster["executors"][0]["cores"]),
            "memory": "—",
            "detail": f"весь расчёт внутри драйвера, {second['cluster']['default_parallelism']} потоков",
        }
    workers = cluster["workers"]
    return {
        "nodes": str(len(workers)),
        "cores": str(sum(w["cores"] for w in workers)),
        "memory": f"{cluster['total_memory_mb']} МБ",
        "detail": ", ".join(
            f"{w['host']}: {w['cores']} ядер / {w['memory_mb']} МБ ({w['state']})"
            for w in workers
        ),
    }


def main(argv: list[str]) -> int:
    if len(argv) != 3:
        print(__doc__)
        return 2

    cluster_path = os.path.join(argv[1], "summary.json")
    local_path = os.path.join(argv[2], "summary.json")
    cluster = load(cluster_path)
    local = load(local_path)

    print("### Сравнение режимов выполнения")
    print()
    print("| Метрика | Кластер `spark://` | Локально `local[*]` |")
    print("|---|---|---|")
    cluster_top = topology(cluster)
    local_top = topology(local)
    print(f"| applicationId | `{cluster['cluster']['app_id']}` | `{local['cluster']['app_id']}` |")
    print(f"| Вычислительных узлов | {cluster_top['nodes']} | {local_top['nodes']} |")
    print(f"| Ядер | {cluster_top['cores']} | {local_top['cores']} |")
    print(f"| Память исполнителей | {cluster_top['memory']} | {local_top['memory']} |")
    print(f"| defaultParallelism | {cluster['cluster']['default_parallelism']} | {local['cluster']['default_parallelism']} |")
    print(f"| Топология | {cluster_top['detail']} | {local_top['detail']} |")
    print(f"| Прочитано строк | {cluster['totals']['total_rows']:,} | {local['totals']['total_rows']:,} |")
    print(f"| После очистки | {cluster['totals']['clean_rows']:,} | {local['totals']['clean_rows']:,} |")
    print(f"| Чтение, с | {seconds(cluster['read']['read_seconds'])} | {seconds(local['read']['read_seconds'])} |")
    print(f"| Оценка качества, с | {seconds(cluster['quality']['quality_seconds'])} | {seconds(local['quality']['quality_seconds'])} |")
    print(f"| Очистка, с | {seconds(cluster['clean']['clean_seconds'])} | {seconds(local['clean']['clean_seconds'])} |")
    print(f"| Агрегация, с | {seconds(cluster['aggregate']['aggregate_seconds'])} | {seconds(local['aggregate']['aggregate_seconds'])} |")
    print(f"| Почасовой профиль, с | {seconds(cluster['aggregate']['hourly_seconds'])} | {seconds(local['aggregate']['hourly_seconds'])} |")
    print(f"| Сохранение, с | {seconds(cluster['saved']['save_seconds'])} | {seconds(local['saved']['save_seconds'])} |")
    print(f"| **Итого, с** | **{seconds(cluster['totals']['total_seconds'])}** | **{seconds(local['totals']['total_seconds'])}** |")
    print()

    ratio = "—"
    if local["totals"]["total_seconds"]:
        ratio = f"{cluster['totals']['total_seconds'] / local['totals']['total_seconds']:.2f}"
    print(f"Отношение времени «кластер / локально»: **{ratio}**")

    same = cluster["totals"]["clean_rows"] == local["totals"]["clean_rows"]
    print(f"Результаты обоих режимов совпадают: **{'да' if same else 'нет'}**")

    if same:
        print()
        print("### Итоговая агрегация (одинакова в обоих режимах)")
        print()
        header = (
            "| Активность | Устройство | Замеров | Пульс ср. | Пульс медиана | "
            "Пульс макс. | Скорость ср. | Скорость макс. | GPS ср. |"
        )
        print(header)
        print("|" + "---|" * 9)
        for row in cluster["results"]:
            print(
                f"| {row['activity_type']} | {row['device_id']} | {row['measurements']:,} "
                f"| {row['avg_heart_rate']} | {row['median_heart_rate']} | {row['max_heart_rate']} "
                f"| {row['avg_speed_kmh']} | {row['max_speed_kmh']} | {row['avg_gps_accuracy_m']} |"
            )
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))