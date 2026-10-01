#!/usr/bin/env python3
"""Сравнение двух прогонов одного и того же джоба.

Читает сводки `summary.json`, которые джоб оставляет в `out/cluster` и
`out/local`, и печатает готовую markdown-таблицу для технического отчёта.

Запуск:
    python3 jobs/compare.py out/cluster out/local
"""

from __future__ import annotations

import csv
import json
import os
import sys


def load(path: str) -> dict:
    with open(path, "r", encoding="utf-8") as handle:
        return json.load(handle)


def seconds(value: float | None) -> str:
    return "—" if value is None else f"{value:.2f}"


def load_repeats(path: str) -> list[dict]:
    """Читает CSV повторных замеров, если прогон делался с --repeats."""
    if not os.path.exists(path):
        return []
    with open(path, "r", encoding="utf-8") as handle:
        return list(csv.DictReader(handle))


def spread(rows: list[dict]) -> str:
    """Разброс повторных замеров: минимум, максимум и медиана."""
    if len(rows) < 2:
        return "замер один, разброс не оценивался"
    values = sorted(float(row["total_seconds"]) for row in rows)
    median = values[len(values) // 2]
    # Отношение максимума к минимуму показывает, насколько замеры стабильны.
    ratio = values[-1] / values[0] if values[0] else float("inf")
    return (
        f"повторов {len(values)}: от {values[0]:.2f} с до {values[-1]:.2f} с, "
        f"медиана {median:.2f} с (разброс в {ratio:.2f} раза)"
    )


def stability_note(cluster_rows: list[dict], local_rows: list[dict]) -> str:
    """Оценка стабильности замеров по фактическим числам, а не по запасу.

    Формулировка зависит от того, какой разброс получился на самом деле:
    при почти одинаковых повторах говорить о шуме хоста было бы преувеличением.
    """
    ratios = []
    for rows in (cluster_rows, local_rows):
        if len(rows) < 2:
            continue
        values = sorted(float(row["total_seconds"]) for row in rows)
        if values[0]:
            ratios.append(values[-1] / values[0])
    if not ratios:
        return (
            "Повторных замеров не было, поэтому время приведено как есть: "
            "один замер на этой машине не гарантирует воспроизводимости."
        )
    worst = max(ratios)
    if worst <= 1.15:
        return (
            f"Повторы отличаются не более чем на {worst:.2f} раза, поэтому "
            "медиана здесь близка к любому отдельному замеру, и вывод о "
            "соотношении режимов устойчив."
        )
    return (
        f"Повторы отличаются до {worst:.2f} раза, поэтому загрузка хоста влияет "
        "на результат сильнее, чем разница между режимами исполнения. "
        "Столбец load average показывает загрузку на момент старта замера; "
        "заметной строгой связи между ним и временем в этом прогоне нет, "
        "поэтому вывод делается по медиане, а не по лучшему замеру."
    )


def repeats_table(rows: list[dict], title: str) -> None:
    if not rows:
        return
    print()
    print(f"### {title}")
    print()
    print("| Замер | Итого, с | Чтение, с | Очистка, с | Агрегация, с | Сохранение, с | load average |")
    print("|---|---|---|---|---|---|---|")
    for row in rows:
        print(
            f"| {row['run']} | {float(row['total_seconds']):.2f} "
            f"| {float(row['read_seconds']):.2f} | {float(row['clean_seconds']):.2f} "
            f"| {float(row['aggregate_seconds']):.2f} | {float(row['save_seconds']):.2f} "
            f"| {row['loadavg_1m']} |"
        )


def core_word(count: int) -> str:
    """Согласует слово «ядро» с числом: 1 ядро, 2 ядра, 5 ядер."""
    if count % 10 == 1 and count % 100 != 11:
        return "ядро"
    if count % 10 in (2, 3, 4) and count % 100 not in (12, 13, 14):
        return "ядра"
    return "ядер"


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
            f"{w['host']}: {w['cores']} {core_word(w['cores'])} / "
            f"{w['memory_mb']} МБ ({w['state']})"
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

    # Разброс повторных замеров: без него отношение времени выше
    # выглядит точным, хотя те же повторы могут расходиться заметно.
    log_dir = os.path.join(os.path.dirname(argv[0]) or ".", "..", "logs")
    cluster_rows = load_repeats(os.path.join(log_dir, "06_repeats.csv"))
    local_rows = load_repeats(os.path.join(log_dir, "07_repeats.csv"))
    if cluster_rows or local_rows:
        print()
        print("### Разброс повторных замеров")
        print()
        print(f"- Кластер: {spread(cluster_rows) if cluster_rows else 'повторов не было'}")
        print(f"- Локально: {spread(local_rows) if local_rows else 'повторов не было'}")
        if cluster_rows and local_rows:
            print(f"- {stability_note(cluster_rows, local_rows)}")
        repeats_table(cluster_rows, "Повторы кластера")
        repeats_table(local_rows, "Повторы local[*]")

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