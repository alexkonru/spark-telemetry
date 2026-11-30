# Тестовая инсталляция Apache Spark 3.5.1 (Standalone)

Развёртывание кластера Apache Spark 3.5.1 в режиме Standalone через Docker Compose, выполнение задачи распределённой обработки данных на PySpark, разбор физического плана и фаз MapReduce, сравнение режимов `spark://` и `local[*]`, а также ручная проверка отказоустойчивости кластера.

## 1. Постановка задачи

Цель работы — развернуть воспроизводимый тестовый кластер Apache Spark из одного координатора и двух вычислительных узлов, выполнить на нём задачу фильтрации и агрегации массива данных на 5 000 000 строк, сравнить кластерный и локальный режимы работы и проверить ключевые гарантии отказоустойчивости Spark.

Для нагрузки выбрана модельная задача пакетной обработки посекундной телеметрии носимых устройств (`Galaxy_Watch_4`, `Garmin_Forerunner`, `Smartphone_GPS`) по трём видам активности (`MTB_Cycling`, `XC_Skiing`, `Trail_Running`). В синтетический набор данных добавлены аппаратные дефекты датчиков:

* обрыв датчика пульса (`4.5 %`): `heart_rate` в диапазоне `0..40` уд/мин (`225 407` строк);
* выбросы пульса (`0.5 %`): `heart_rate` в диапазоне `225..255` уд/мин (`25 058` строк);
* пропуски скорости `speed_kmh` (`0.3 %`, `14 996` строк) и точности GPS `gps_accuracy_m` (`0.2 %`, `10 060` строк).

Конвейер проверяет качество данных, отфильтровывает невалидный пульс вне диапазона `50..220`, кеширует очищенный `DataFrame` в оперативной памяти, рассчитывает агрегаты по активностям и часам и сохраняет итоговые таблицы в Parquet и CSV.

## 2. Архитектура стенда и структура проекта

| Компонент | Сервис / Контейнер | Параметры |
| :--- | :--- | :--- |
| Образ | `bitnamilegacy/spark:3.5.1` | Apache Spark 3.5.1, Hadoop 3.3.4, OpenJDK 17.0.12 |
| Координатор (Master) | `spark-master` | RPC-порт `7077`, Web UI и REST API `8080`, режим восстановления `FILESYSTEM` (`/opt/bitnami/spark/out/master_recovery`) |
| Вычислительные узлы (Workers) | `spark-worker` × 2 | По `2` ядра и `2G` RAM на узел (всего `4` ядра, `4096 МБ`), Web UI `8081` внутри сети кластера |
| Исполнители (Executors) | Настраиваются через `spark-submit` | `spark.executor.cores=2`, `spark.executor.memory=2g` — 1 JVM на узел, суммарно 4 слота задач |
| Клиент / Драйвер | `spark-submit` (профиль `tools`) | `spark.driver.memory=2g`, `spark.sql.shuffle.partitions=16`, `spark.sql.adaptive.enabled=true` |

```text
spark-telemetry/
├── docker-compose.yml   # Описание кластера: master, workers, spark-submit
├── generate_data.py     # Генератор CSV-телеметрии с фиксированным seed
├── jobs/
│   ├── main.py          # Точка входа PySpark-приложения
│   ├── pipeline.py      # Чтение, проверка качества, очистка, кеш, агрегация, запись
│   └── compare.py       # Сравнение результатов cluster и local по summary.json
├── data/                # Входной файл telemetry.csv (5 000 000 строк, 336.2 МБ)
├── out/                 # Результаты Parquet/CSV, summary.json, master_recovery
├── logs/                # Логи прогонов и сводка сравнения
└── docs/                # Скриншоты Web UI мастера, воркеров и приложения
```

## 3. Конвейер обработки и отображение на фазы MapReduce

Декларативные операции PySpark (`filter`, `select`, `groupBy`, `agg`, `orderBy`) компилируются оптимизатором Catalyst в направленный ациклический граф (DAG), реализующий фазы MapReduce (план `df.explain("formatted")` читается снизу вверх):

| Этап в `jobs/pipeline.py` | Фаза MapReduce | Операторы физического плана | Что происходит на узлах кластера |
| :--- | :--- | :--- | :--- |
| `step_read`, `step_clean` | **Map** (чтение и фильтрация) | `Scan csv` → `PushedFilters` → `Filter` → `InMemoryRelation` | Параллельное чтение частей CSV с переносом проверки пульса `50..220` на этап чтения и сохранением `4 749 535` очищенных строк в ОЗУ узлов без сетевого обмена |
| `step_quality` | **Map → Shuffle → Reduce** | `HashAggregate (partial)` → `Exchange SinglePartition` → `HashAggregate (final)` | Локальный подсчёт аномалий и `NULL` на воркерах за один проход, пересылка счётчиков в один раздел и суммирование |
| `aggregate_by_activity` (до обмена) | **Combiner** (предварительная свёртка) | `InMemoryTableScan` → `ObjectHashAggregate (partial)` | Локальная свёртка очищенных данных из ОЗУ в компактные промежуточные итоги для `9` групп по ключу `(activity_type, device_id)` |
| Между локальной и финальной агрегацией | **Shuffle** (сетевое перемешивание) | `Exchange hashpartitioning(..., 16)` → `AQEShuffleRead coalesced` | Перераспределение промежуточных итогов по 16 разделам и динамическое объединение мелких разделов адаптивным планировщиком AQE |
| `aggregate_by_activity` (после обмена) | **Reduce** (финальная сборка) | `ObjectHashAggregate (final)` → `Exchange rangepartitioning` → `Sort` | Объединение итогов со всех узлов в окончательные метрики (`avg`, `percentile_approx`, `stddev`, `min`, `max`), сортировка `9` строк и запись в Parquet/CSV |

Вызов `clean.persist()` удерживает очищенный датасет в оперативной памяти (`InMemoryRelation`), поэтому последующие агрегации читают данные напрямую из ОЗУ (`InMemoryTableScan`), не сканируя `336.2 МБ` CSV с диска повторно. После сохранения результатов память освобождается вызовом `unpersist()`.

## 4. Пошаговое развёртывание и запуск

### 4.1. Подготовка каталогов и генерация данных

```bash
mkdir -p data out/master_recovery logs
chmod -R 777 data out
python3 generate_data.py --rows 5000000 --seed 20260918
```

Права `777` открывают запись в примонтированные каталоги для пользователя `spark` (`UID 1001`) внутри контейнеров. Фиксированный `--seed 20260918` обеспечивает побайтовую воспроизводимость входного файла (`336.2 МБ`, `SHA-256: 4b7061f3a734ab476ff94e46a0de22f10c5e86ce4603c9a060571dc1340036ca`).

### 4.2. Запуск кластера и проверка регистрации узлов

```bash
docker compose up -d --scale spark-worker=2 spark-master spark-worker
docker compose ps
docker compose logs spark-master | grep "Registering worker"
curl -s http://localhost:8080/json/ | python3 -m json.tool
```

Web UI координатора доступен по адресу `http://localhost:8080`. В выводе REST API и логах мастера подтверждается регистрация 2 узлов в состоянии `ALIVE` (`4` ядра, `4096 МБ` памяти).

### 4.3. Запуск задачи в кластере, локально и сравнение результатов

```bash
# Кластерный режим (spark://spark-master:7077)
docker compose --profile tools run --rm spark-submit

# Локальный режим (local[*]) с теми же настройками драйвера и shuffle
docker compose --profile tools run --rm spark-submit \
    /opt/bitnami/spark/bin/spark-submit \
    --master 'local[*]' \
    --conf spark.driver.memory=2g \
    --conf spark.sql.shuffle.partitions=16 \
    --conf spark.sql.adaptive.enabled=true \
    /opt/bitnami/spark/jobs/main.py \
    --input /opt/bitnami/spark/data/telemetry.csv \
    --out /opt/bitnami/spark/out/local \
    --label local \
    --explain

# Сравнение итогов двух режимов по summary.json
python3 jobs/compare.py out/cluster out/local
```

### 4.4. Остановка кластера

```bash
docker compose down --remove-orphans
```

## 5. Результаты выполнения

### 5.1. Регистрация воркеров и очистка данных

```text
master | spark-master   | INFO Master: Registering worker 172.20.0.3:41579 with 2 cores, 2.0 GiB RAM
master | spark-master   | INFO Master: Registering worker 172.20.0.4:41195 with 2 cores, 2.0 GiB RAM
```

* Прочитано строк: `5,000,000`
* Отфильтровано аномалий пульса: `250,465` (`5.01 %` — `225,407` ниже `50`, `25,058` выше `220`)
* Пропуски: `speed_kmh = NULL` (`14,996`), `gps_accuracy_m = NULL` (`10,060`)
* Осталось после очистки: `4,749,535` (`94.99 %`), пульс `мин=80`, `среднее=136.2`, `макс=192`

### 5.2. Сравнение кластерного и локального режимов

| Метрика | Кластер `spark://` | Локально `local[*]` |
| :--- | :--- | :--- |
| `applicationId` | `app-20261023121715-0000` | `local-1792757931143` |
| Вычислительных узлов | 2 | нет |
| Ядер (`defaultParallelism`) | 4 | 8 |
| Память исполнителей | 4096 МБ (`2 × 2048 МБ`) | внутри JVM драйвера (`2048 МБ`) |
| Прочитано / после очистки | `5,000,000` / `4,749,535` | `5,000,000` / `4,749,535` |
| Чтение CSV, с | 10.83 | 8.00 |
| Оценка качества, с | 22.72 | 14.00 |
| Очистка и кеширование, с | 15.59 | 14.66 |
| Агрегация по активностям, с | 12.36 | 8.77 |
| Почасовой профиль, с | 4.83 | 2.79 |
| Сохранение (Parquet + CSV), с | 4.11 | 2.89 |
| **Итого, с** | **83.28** | **56.79** |

Отношение времени «кластер / локально» составило **`1.47`**, итоговые агрегаты совпали на `100 %`. Локальный режим на одном физическом хосте быстрее за счёт использования всех `8` потоков CPU против `4` ядер в контейнерах воркеров и отсутствия межконтейнерного сетевого обмена на стадиях `Exchange`.

### 5.3. Итоговая таблица агрегации (идентична в обоих режимах)

| Активность | Устройство | Замеров | Пульс ср. | Пульс мед. | Пульс σ | Пульс мин. | Пульс макс. | Скорость ср. | Скорость макс. | GPS ср. |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| `MTB_Cycling` | `Galaxy_Watch_4` | 527,433 | 125.9 | 126 | 13.5 | 83 | 171 | 22.99 | 34.0 | 6.01 |
| `MTB_Cycling` | `Garmin_Forerunner` | 526,639 | 125.9 | 126 | 13.5 | 83 | 172 | 23.00 | 34.0 | 6.01 |
| `MTB_Cycling` | `Smartphone_GPS` | 528,425 | 125.9 | 126 | 13.5 | 80 | 169 | 22.99 | 34.0 | 6.01 |
| `Trail_Running` | `Galaxy_Watch_4` | 528,295 | 149.4 | 149 | 10.2 | 113 | 192 | 12.00 | 18.0 | 6.01 |
| `Trail_Running` | `Garmin_Forerunner` | 527,926 | 149.4 | 149 | 10.2 | 112 | 187 | 12.00 | 18.0 | 6.00 |
| `Trail_Running` | `Smartphone_GPS` | 527,931 | 149.4 | 149 | 10.3 | 112 | 192 | 12.00 | 18.0 | 6.01 |
| `XC_Skiing` | `Galaxy_Watch_4` | 528,711 | 133.4 | 133 | 7.7 | 100 | 166 | 15.01 | 22.0 | 6.01 |
| `XC_Skiing` | `Garmin_Forerunner` | 526,974 | 133.4 | 133 | 7.7 | 99 | 167 | 14.99 | 22.0 | 6.01 |
| `XC_Skiing` | `Smartphone_GPS` | 527,201 | 133.4 | 133 | 7.7 | 99 | 167 | 15.00 | 22.0 | 6.01 |

## 6. Ручная проверка отказоустойчивости кластера

Ключевые гарантии Apache Spark проверены вручную в двух терминалах на основной задаче `jobs/main.py` во время **Шага 4 (очистка данных)**.

### 6.1. Команды проверок

```bash
# Проверка 1. Отказ рабочего узла (Терминал 2 во время ШАГ 4)
docker stop -t 0 spark-telemetry-spark-worker-2
curl -s http://localhost:8080/json/ | python3 -c "import json,sys; d=json.load(sys.stdin); print('aliveworkers:', d['aliveworkers'], 'cores:', d['cores'])"
# После завершения расчёта — возврат узла в кластер:
docker start spark-telemetry-spark-worker-2

# Проверка 2. Перезапуск координатора Master (Терминал 2 во время ШАГ 4)
docker restart spark-master
docker compose logs --tail=60 spark-master | grep -iE "recover|alive"

# Проверка 3. Аварийное завершение драйвера
# Терминал 1:
docker compose --profile tools run --rm --name spark-driver-test spark-submit
# Терминал 2 (во время ШАГ 4):
curl -s http://localhost:8080/json/ | python3 -c "import json,sys; d=json.load(sys.stdin); print('до остановки coresused:', d['coresused'])"
docker kill spark-driver-test
sleep 3
curl -s http://localhost:8080/json/ | python3 -c "import json,sys; d=json.load(sys.stdin); print('после остановки coresused:', d['coresused'])"
docker compose logs --tail=30 spark-worker | grep "Killing process"
```

### 6.2. Фактические результаты проверок

| Проверка | Проверяемая гарантия | Подтверждение из логов и REST API |
| :--- | :--- | :--- |
| **1. Отказ `spark-worker-2`** | Пересчёт потерянных разделов по графу происхождения данных при падении узла | В REST API зафиксировано `aliveworkers: 1, cores: 2`; в логе драйвера — `Lost executor 0 on 172.20.0.5: worker lost`; задачи пересчитаны на оставшемся узле без потерь (`4,749,535` строк, `9` групп, `62.54 с`). После `docker start` кластер вернулся к `2` узлам и `4` ядрам |
| **2. Рестарт `spark-master`** | Восстановление Master (`FILESYSTEM recovery`) без прерывания активного расчёта | В логе `spark-master` зафиксированы `New state: RECOVERING`, восстановление `app-20261126182847-0000` и обоих воркеров, затем `Recovery complete - resuming operations!`; драйвер переподключился после `Disconnected from Spark cluster!` и завершил расчёт без потерь (`4,749,535` строк, `9` групп, `58.85 с`) |
| **3. Гибель драйвера** | Автоматическая очистка JVM-исполнителей при обрыве клиента (`client`-режим) | В REST API мастера зафиксировано освобождение ресурсов (`coresused: 4 → 0` через 3 с), в логах обоих воркеров — принудительное завершение исполнителей (`ExecutorRunner: Killing process!`) |