#!/usr/bin/env python3
"""Генератор синтетической телеметрии носимых устройств.

Скрипт намеренно делает две вещи, которые нужны для учебной задачи:

* воспроизводимость — используется фиксированный seed, поэтому при любом
  повторном запуске получается побайтово одинаковый CSV;
* грязные данные — часть записей содержит заведомо негодные показания
  пульсометра (обрыв датчика и выбросы), чтобы было что очищать в Spark.

Запуск:
    python3 generate_data.py                     # 5 000 000 строк в data/telemetry.csv
    python3 generate_data.py --rows 100000       # быстрый прогон для отладки
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import math
import os
import random
import sys
import time
from datetime import datetime, timedelta

SEED = 20260918
DEFAULT_ROWS = 5_000_000
BATCH = 50_000

DEVICES = ("Galaxy_Watch_4", "Smartphone_GPS", "Garmin_Forerunner")

# Профиль активности: базовый пульс, прирост пульса на единицу скорости,
# диапазон скорости и диапазон каденса (об/мин).
ACTIVITY_PROFILES = {
    "MTB_Cycling": {"hr_base": 105.0, "hr_gain": 1.90, "speed": (12.0, 34.0), "cadence": (55, 95)},
    "XC_Skiing": {"hr_base": 125.0, "hr_gain": 1.20, "speed": (8.0, 22.0), "cadence": (60, 110)},
    "Trail_Running": {"hr_base": 135.0, "hr_gain": 2.40, "speed": (6.0, 18.0), "cadence": (150, 178)},
}

HEADER = [
    "timestamp",
    "device_id",
    "activity_type",
    "heart_rate",
    "speed_kmh",
    "elevation_m",
    "gps_accuracy_m",
]

# Доли негодных записей.
DROPOUT_RATE = 0.045  # обрыв пульсометра: 0..40 уд/мин
SPIKE_RATE = 0.005  # выброс: 225..255 уд/мин
EMPTY_SPEED_RATE = 0.003  # устройство не отдало скорость
EMPTY_GPS_RATE = 0.002  # устройство не отдало точность GPS


def clamp(value: float, low: float, high: float) -> float:
    return low if value < low else high if value > high else value


def generate(path: str, rows: int, seed: int) -> dict:
    """Сгенерировать CSV и вернуть сводку по качеству данных."""
    rng = random.Random(seed)
    activities = list(ACTIVITY_PROFILES)
    devices = list(DEVICES)
    start_time = datetime(2026, 9, 18, 10, 0, 0)
    one_second = timedelta(seconds=1)

    counters = {
        "hr_dropout": 0,
        "hr_spike": 0,
        "empty_speed": 0,
        "empty_gps": 0,
    }

    directory = os.path.dirname(os.path.abspath(path))
    os.makedirs(directory, exist_ok=True)

    written = 0
    with open(path, "w", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(HEADER)
        batch: list[list] = []
        append = batch.append
        timestamp = start_time
        gauss = rng.gauss
        random_ = rng.random
        randint = rng.randint
        uniform = rng.uniform

        for index in range(rows):
            activity = activities[randint(0, len(activities) - 1)]
            profile = ACTIVITY_PROFILES[activity]
            speed_low, speed_high = profile["speed"]
            speed = uniform(speed_low, speed_high)

            # Пульс растёт с нагрузкой, к которой добавляется шум датчика.
            heart_rate = profile["hr_base"] + profile["hr_gain"] * (speed - speed_low) + gauss(0.0, 6.0)
            heart_rate = int(clamp(round(heart_rate), 60, 195))

            roll = random_()
            if roll < DROPOUT_RATE:
                heart_rate = randint(0, 40)
                counters["hr_dropout"] += 1
            elif roll < DROPOUT_RATE + SPIKE_RATE:
                heart_rate = randint(225, 255)
                counters["hr_spike"] += 1

            speed_value = ""
            if random_() < EMPTY_SPEED_RATE:
                counters["empty_speed"] += 1
            else:
                speed_value = round(speed, 2)

            gps_value = ""
            if random_() < EMPTY_GPS_RATE:
                counters["empty_gps"] += 1
            else:
                gps_value = round(max(0.5, gauss(6.0, 2.5)), 2)

            # Профиль трассы: две синусоиды разного периода плюс шум рельефа.
            elevation = 180.0 + 40.0 * math.sin(index / 20000.0) + 15.0 * math.sin(index / 7000.0)
            elevation += gauss(0.0, 3.0)

            append(
                [
                    timestamp.isoformat(),
                    devices[randint(0, len(devices) - 1)],
                    activity,
                    heart_rate,
                    speed_value,
                    round(clamp(elevation, 95.0, 420.0), 2),
                    gps_value,
                ]
            )
            timestamp += one_second

            written += 1
            if len(batch) >= BATCH:
                writer.writerows(batch)
                batch = []
                append = batch.append
                if written % 1_000_000 == 0:
                    print(f"    ... {written:,} строк", flush=True)

        if batch:
            writer.writerows(batch)

    counters["rows"] = written
    counters["bad_heart_rate"] = counters["hr_dropout"] + counters["hr_spike"]
    counters["bytes"] = os.path.getsize(path)
    return counters


def sha256(path: str) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for chunk in iter(lambda: handle.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Генерация телеметрии для задачи на Apache Spark")
    parser.add_argument("--rows", type=int, default=DEFAULT_ROWS, help="сколько строк сгенерировать")
    parser.add_argument("--seed", type=int, default=SEED, help="seed генератора")
    parser.add_argument("--output", default="data/telemetry.csv", help="путь к CSV-файлу")
    args = parser.parse_args(argv)

    print("=" * 78)
    print("ГЕНЕРАЦИЯ ДАННЫХ")
    print("=" * 78)
    print(f"  seed              : {args.seed}")
    print(f"  строк             : {args.rows:,}")
    print(f"  устройств         : {', '.join(DEVICES)}")
    print(f"  активностей       : {', '.join(ACTIVITY_PROFILES)}")
    print()

    started = time.perf_counter()
    stats = generate(args.output, args.rows, args.seed)
    elapsed = time.perf_counter() - started

    print(f"  готово за         : {elapsed:.1f} с")
    print(f"  строк в файле     : {stats['rows']:,}")
    print(f"  размер файла      : {stats['bytes'] / (1024 * 1024):.1f} МБ")
    print(f"  пульс вне 50..220 : {stats['bad_heart_rate']:,} "
          f"({stats['bad_heart_rate'] / stats['rows'] * 100:.2f} %)")
    print(f"    обрыв датчика   : {stats['hr_dropout']:,} (0..40 уд/мин)")
    print(f"    выброс          : {stats['hr_spike']:,} (225..255 уд/мин)")
    print(f"  пустых speed_kmh  : {stats['empty_speed']:,}")
    print(f"  пустых gps        : {stats['empty_gps']:,}")
    print(f"  sha256            : {sha256(args.output)}")
    print()

    with open(args.output, "r") as handle:
        print("  первые строки файла:")
        for line_number, line in enumerate(handle):
            if line_number > 3:
                break
            print(f"    {line.rstrip()}")

    return 0


if __name__ == "__main__":
    sys.exit(main())