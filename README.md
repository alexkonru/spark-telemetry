# Тестовая инсталляция Apache Spark и анализ спортивной телеметрии

Технический отчёт по развёртыванию кластера Apache Spark 3.5.1 в режиме Standalone (Docker Compose), проверке его работоспособности и выполнению аналитического конвейера обработки данных с сопоставлением кластерного (`spark://`) и локального (`local[*]`) режимов.

## 1. Постановка задачи

### 1.1. Цель работы

Развернуть воспроизводимую тестовую инсталляцию Apache Spark в контейнеризированной среде, настроить выделение вычислительных ресурсов узлам кластера, разработать и выполнить пайплайн очистки и агрегации телеметрии носимых устройств (5 000 000 записей), проанализировать физический план выполнения запросов и сравнить работу кластера с локальным режимом.

### 1.2. Архитектура стенда и конфигурация ресурсов

| Компонент | Контейнер / Сервис | Назначение и параметры |
| ----- | ----- | ----- |
| Образ | `bitnamilegacy/spark:3.5.1` | Apache Spark 3.5.1 (git revision `fd86f85e181`), Hadoop 3.3.4, Java 17.0.12 |
| Координатор (Master) | `spark-master` | Управление кластером; RPC-порт `7077`, Web UI `8080` |
| Вычислительные узлы (Workers) | `spark-worker` ($\times 2$) | Выполнение задач; по `2` ядра и `2 GiB` RAM на узел, Web UI `8081` |
| Исполнители (Executors) | Настраиваются через `spark-submit` | `spark.executor.cores=2`, `spark.executor.memory=2g` (1 JVM на узел, суммарно 4 параллельных слота задач и 4 GiB RAM) |
| Клиент подачи задач | `spark-submit` (профиль `tools`) | Одноразовый контейнер драйвера (`spark.driver.memory=2g`, `spark.sql.shuffle.partitions=16`, `spark.sql.adaptive.enabled=true`) |
| Хост-система | Linux `7.2.11-1-cachyos` (8 CPU) | Docker 29.9.1, Docker Compose 5.6.0, Python 3.14.8 |

### 1.3. Структура проекта

```text
spark-telemetry/
├── docker-compose.yml      # Описание кластера (master, масштабируемые workers, клиент spark-submit)
├── run.sh                  # Скрипт полного воспроизводимого цикла (генерация -> кластер -> тесты -> логи)
├── generate_data.py        # Детерминированный генератор CSV-телеметрии с фиксированным seed
├── jobs/
│   ├── main.py             # Точка входа PySpark-приложения и управление жизненным циклом кеша
│   ├── pipeline.py         # Логика чтения, проверки качества, очистки, агрегации и сохранения
│   └── compare.py          # Скрипт автоматического формирования markdown-отчёта по двум режимам
├── data/                   # Входной датасет telemetry.csv (создаётся при запуске)
├── out/                    # Результаты работы в Parquet, CSV и summary.json (cluster / local)
├── logs/                   # Полный лог прогона, логи контейнеров и дампы REST API
└── docs/                   # Автоматические скриншоты Web UI мастера, воркеров и приложения
```

### 1.4. Описание входных данных и модели аномалий

Скрипт `generate_data.py` с фиксированным параметром `--seed 20260918` генерирует файл `data/telemetry.csv` объёмом `5 000 000` строк (`336.2 МБ`, `SHA-256: 4b7061f3a734ab476ff94e46a0de22f10c5e86ce4603c9a060571dc1340036ca`).

Схема данных (`TELEMETRY_SCHEMA`):

* `timestamp` (`TimestampType`) — метка времени с шагом 1 секунда;
* `device_id` (`StringType`) — устройство (`Galaxy_Watch_4`, `Smartphone_GPS`, `Garmin_Forerunner`);
* `activity_type` (`StringType`) — вид активности (`MTB_Cycling`, `XC_Skiing`, `Trail_Running`);
* `heart_rate` (`IntegerType`) — частота сердечных сокращений (ЧСС), уд/мин (зависит от скорости и типа активности);
* `speed_kmh` (`DoubleType`) — скорость движения, км/ч;
* `elevation_m` (`DoubleType`) — высота над уровнем моря, м;
* `gps_accuracy_m` (`DoubleType`) — погрешность GPS, м.

В данные искусственно внесены дефекты для проверки правил фильтрации и обработки `NULL`:

1. **Обрыв датчика пульса (`4.5 %`)**: значения `heart_rate` в диапазоне $0\dots40$ уд/мин (`225 407` строк).
2. **Высокочастотный выброс (`0.5 %`)**: значения `heart_rate` в диапазоне $225\dots255$ уд/мин (`25 058` строк).
3. **Пропуски скорости (`0.3 %`)**: пустые значения `speed_kmh` (`14 996` строк).
4. **Пропуски GPS (`0.2 %`)**: пустые значения `gps_accuracy_m` (`10 060` строк).

Физиологической нормой для фильтра очистки задан диапазон $50 \le \text{heart\_rate} \le 220$.

---

## 2. Инструкция по развёртыванию, запуску и проверке

### 2.1. Автоматический полный прогон (рекомендуемый способ)

Весь цикл — от проверки окружения и генерации CSV до запуска задач в обоих режимах, снятия дампов REST API, скриншотов Web UI и формирования сравнительной таблицы — выполняется одной командой:

```bash
chmod +x run.sh
./run.sh
```

Дополнительные параметры `run.sh`:

```bash
./run.sh --rows 200000         # Быстрый тестовый прогон на 200 тыс. строк
./run.sh --workers 3           # Запуск кластера с 3 вычислительными узлами
./run.sh --repeats 3           # Запуск каждого режима по 3 раза с выбором медианного прогона
./run.sh --skip-generate       # Использовать существующий data/telemetry.csv
./run.sh --skip-local          # Выполнить только кластерный прогон
./run.sh --keep-up             # Не останавливать кластер после завершения (для работы с Web UI)
```

### 2.2. Пошаговое ручное развёртывание и проверка

1. **Подготовка каталогов и генерация данных:**

   ```bash
   mkdir -p data out logs
   chmod 777 data out
   python3 generate_data.py --rows 5000000 --seed 20260918
   ```

2. **Запуск кластера с двумя воркерами:**

   ```bash
   docker compose up -d --scale spark-worker=2 spark-master spark-worker
   ```

3. **Проверка статуса контейнеров и регистрации узлов:**

   ```bash
   # Проверка состояния healthcheck
   docker compose ps

   # Проверка регистрации воркеров в логах мастера
   docker compose logs spark-master | grep "Registering worker"

   # Запрос состояния кластера через REST API мастера
   curl -s http://localhost:8080/json/ | python3 -m json.tool
   ```

4. **Подача задачи в кластер (`spark://spark-master:7077`):**

   ```bash
   docker compose --profile tools run --rm spark-submit
   ```

5. **Подача той же задачи в локальном режиме (`local[*]`):**

   ```bash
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
   ```

6. **Формирование сравнительного отчёта и остановка стенда:**

   ```bash
   python3 jobs/compare.py out/cluster out/local
   docker compose down --remove-orphans
   ```

---

## 3. Лог действий и результаты выполнения

Полный протокол выполнения сохранён в `logs/run.log`. Ниже приведены ключевые этапы и верификационные данные выполненного прогона.

### Шаг 01–02. Проверка окружения и подготовка каталогов

Скрипт проверяет доступность демона Docker, убеждается, что порты `7077` и `8080` свободны, оценивает ресурсы хоста и выставляет права `0777` на каталоги `data/` и `out/` для беспрепятственной записи из контейнера (пользователь `spark`, `uid=1001`).

```text
│ ✔ Docker-демон доступен
│ контейнеров от предыдущих прогонов нет
│ версия Docker              29.9.1
│ версия Compose             5.6.0
│ версия Python              Python 3.14.8
│ ✔ порты 7077, 8080 свободны
│ свободно на диске          41 ГБ
│ доступно памяти            4303 МБ
│ ядер хоста                 8
│ load average               1.04 (1 мин)
│ образ                      bitnamilegacy/spark:3.5.1 (уже скачан)
│ версия Spark в образе      Spark 3.5.1 (git revision fd86f85e181) built for Hadoop 3.3.4
│ ✔ каталоги data/ и out/ пересозданы (права 777 для записи от uid 1001)
│ владелец data/             alexandr:alexandr 777
│ владелец out/              alexandr:alexandr 777
```

### Шаг 03. Генерация входного набора данных

Команда: `python3 generate_data.py --rows 5000000 --seed 20260918`

```text
  готово за         : 91.0 с
  строк в файле     : 5,000,000
  размер файла      : 336.2 МБ
  пульс вне 50..220 : 250,465 (5.01 %)
    обрыв датчика   : 225,407 (0..40 уд/мин)
    выброс          : 25,058 (225..255 уд/мин)
  пустых speed_kmh  : 14,996
  пустых gps        : 10,060
  sha256            : 4b7061f3a734ab476ff94e46a0de22f10c5e86ce4603c9a060571dc1340036ca

  первые строки файла:
    timestamp,device_id,activity_type,heart_rate,speed_kmh,elevation_m,gps_accuracy_m
    2026-09-18T10:00:00,Garmin_Forerunner,XC_Skiing,124,20.16,179.2,0.5
    2026-09-18T10:00:01,Garmin_Forerunner,MTB_Cycling,131,24.07,181.66,10.59
    2026-09-18T10:00:02,Galaxy_Watch_4,Trail_Running,144,9.47,170.98,9.5
```

### Шаг 04–05. Запуск кластера и верификация топологии

Команда: `docker compose up -d --scale spark-worker=2 spark-master spark-worker`

Оба вычислительных узла проходят проверку `healthcheck` и регистрируются на мастере (`spark://a2e149f21b51:7077`) с заданными лимитами (`2` ядра, `2.0 GiB` RAM):

```text
│ готовых реплик spark-master 1 из 1
│ ✔ spark-master healthy
│ готовых реплик spark-worker 2 из 2
│ ✔ все 2 реплик(и) воркера healthy
│
│ регистрация узлов в мастере:
    master | spark-master   | 26/10/23 12:17:00 INFO Master: Registering worker 172.20.0.3:41579 with 2 cores, 2.0 GiB RAM
    master | spark-master   | 26/10/23 12:17:00 INFO Master: Registering worker 172.20.0.4:41195 with 2 cores, 2.0 GiB RAM
│
│ старт каждого узла:
    worker | spark-worker-2 | 26/10/23 12:16:59 INFO Worker: Starting Spark worker 172.20.0.4:41195 with 2 cores, 2.0 GiB RAM
    worker | spark-worker-2 | 26/10/23 12:17:00 INFO Worker: Successfully registered with master spark://a2e149f21b51:7077
    worker | spark-worker-1 | 26/10/23 12:16:59 INFO Worker: Starting Spark worker 172.20.0.3:41579 with 2 cores, 2.0 GiB RAM
    worker | spark-worker-1 | 26/10/23 12:17:00 INFO Worker: Successfully registered with master spark://a2e149f21b51:7077
│
│ топология по REST API мастера:
    статус ALIVE узлов ALIVE: 2 ядер 4 память 4096 МБ
    узел worker-20261023121658-172.20.0.3-41579 хост=172.20.0.3 ALIVE ядер=2 память=2048 МБ UI=http://172.20.0.3:8081
    узел worker-20261023121659-172.20.0.4-41195 хост=172.20.0.4 ALIVE ядер=2 память=2048 МБ UI=http://172.20.0.4:8081
```

### Шаг 06. Выполнение PySpark-пайплайна в кластере

#### Выделение исполнителей и синхронизация `defaultParallelism`

В логах драйвера (`logs/06_cluster_job.log`) и воркеров (`logs/09_worker.log`) зафиксирован запуск по одному JVM-исполнителю (`CoarseGrainedExecutorBackend`) на каждом узле с параметрами `-Xmx2048M --cores 2`:

```text
26/10/23 12:17:15 INFO StandaloneSchedulerBackend: Connected to Spark cluster with app ID app-20261023121715-0000
26/10/23 12:17:15 INFO StandaloneSchedulerBackend: Granted executor ID app-20261023121715-0000/0 on hostPort 172.20.0.4:41195 with 2 core(s), 2.0 GiB RAM
26/10/23 12:17:15 INFO StandaloneSchedulerBackend: Granted executor ID app-20261023121715-0000/1 on hostPort 172.20.0.3:41579 with 2 core(s), 2.0 GiB RAM
26/10/23 12:17:16 INFO StandaloneAppClient$ClientEndpoint: Executor updated: app-20261023121715-0000/1 is now RUNNING
26/10/23 12:17:16 INFO StandaloneAppClient$ClientEndpoint: Executor updated: app-20261023121715-0000/0 is now RUNNING
```

В режиме Standalone метод `CoarseGrainedSchedulerBackend.defaultParallelism()` вычисляет параллелизм по формуле:

$$\text{defaultParallelism} = \max(\text{totalCoreCount.get()}, 2)$$

Поскольку регистрация исполнителей происходит асинхронно после создания `SparkSession`, функция `wait_for_executors` (`jobs/pipeline.py`) дожидается выделения всех 4 ядер кластера перед началом расчётов:

```text
==============================================================================
ШАГ 1. ИНИЦИАЛИЗАЦИЯ SESSION И СВЕДЕНИЯ О КЛАСТЕРЕ
==============================================================================
  версия Spark            : 3.5.1
  адрес master            : spark://spark-master:7077
  имя приложения          : SportsTelemetryAnalytics-cluster
  applicationId           : app-20261023121715-0000
  Web UI драйвера         : http://0b6fc8e73891:4040
  defaultParallelism      : 4
  shuffle-партиций        : 16
  adaptive query exec     : true
  состояние кластера (источник: master-rest-api):
    REST API мастера: http://spark-master:8080/json/
    воркеров в состоянии ALIVE: 2, ядер 4/4, память 4096 МБ
    узел worker-20261023121658-172.20.0.3-41579       ALIVE  хост=172.20.0.3 ядер=2 память=2048 МБ
    узел worker-20261023121659-172.20.0.4-41195       ALIVE  хост=172.20.0.4 ядер=2 память=2048 МБ
```

#### Результаты чтения, оценки качества и очистки данных

Чтение файла (`10.83 с`), единый проход проверки качества (`22.72 с`) и фильтрация с материализацией кеша (`15.59 с`):

```text
  распределение показаний пульсометра:
    в пределах нормы        4,749,535  (94.99 %)
    ниже нормы (< 50)         225,407  ( 4.51 %)
    выше нормы (> 220)         25,058  ( 0.50 %)
    нет значения                    0  ( 0.00 %)
    ИТОГО                   5,000,000

  пропуски в остальных колонках:
    speed_kmh = NULL               14,996
    gps_accuracy_m = NULL          10,060
    уникальных отметок времени  5,000,000 из 5,000,000 строк
  время проверки               22.72 с

  правило                     heart_rate BETWEEN 50 AND 220
  осталось строк              4,749,535
  время очистки               15.59 с
  пульс после очистки         мин=80, среднее=136.2, макс=192
```

Количества отброшенных записей (`250 465`) и `NULL`-значений полностью совпали с контрольными суммами генератора.

#### Разбор физического плана выполнения (`df.explain("formatted")`)

1. **План фильтрации и кеширования (`step_clean`):**

   ```text
   == Physical Plan ==
   AdaptiveSparkPlan (5)
   +- InMemoryTableScan (1)
         +- InMemoryRelation (2)
               +- * Filter (4)
                  +- Scan csv  (3)

   (3) Scan csv
   Output [7]: [timestamp#0, device_id#1, activity_type#2, heart_rate#3, speed_kmh#4, elevation_m#5, gps_accuracy_m#6]
   PushedFilters: [IsNotNull(heart_rate), GreaterThanOrEqual(heart_rate,50), LessThanOrEqual(heart_rate,220)]
   ```

   * **Predicate Pushdown (`PushedFilters`)**: оптимизатор Catalyst протолкнул условия `heart_rate >= 50` и `heart_rate <= 220` непосредственно в `Scan csv`. Невалидные записи отбрасываются на этапе чтения CSV до размещения в памяти.
   * **Кеширование (`InMemoryRelation`)**: очищенный набор сохраняется в памяти исполнителей (`StorageLevel(disk, memory, deserialized, 1 replicas)`), предотвращая повторное чтение CSV при последующих группировках.

2. **План группировки и агрегации (`step_aggregate`):**

   ```text
   == Physical Plan ==
   AdaptiveSparkPlan (14)
   +- == Final Plan ==
      TableCacheQueryStage (13), Statistics(sizeInBytes=990.0 B, rowCount=9)
      +- InMemoryTableScan (1)
            +- InMemoryRelation (2)
                  +- AdaptiveSparkPlan (12)
                     +- Sort (11)
                        +- Exchange (10)
                           +- ObjectHashAggregate (9)
                              +- Exchange (8)
                                 +- ObjectHashAggregate (7)
                                    +- InMemoryTableScan (3)

   (8) Exchange
   Arguments: hashpartitioning(activity_type#2, device_id#1, 16), ENSURE_REQUIREMENTS, [plan_id=216]
   ```

   * **Двухфазная агрегация (`ObjectHashAggregate`)**: применяется из-за расчёта медианы `percentile_approx(heart_rate, 0.5, 10000)`. На первом этапе `(7)` выполняется локальная частичная агрегация (`partial_count`, `partial_avg`, `partial_percentile_approx`) поверх `InMemoryTableScan (3)`, после чего по сети в стадии `Exchange (8)` передаются уже компактные буферы состояний для 9 групп, а не 4,75 млн строк.
   * **Adaptive Query Execution (`AQEShuffleRead coalesced`)**: планировщик AQE автоматически укрупнил 16 shuffle-партиций после обмена и зафиксировал финальную статистику результата (`sizeInBytes=990.0 B, rowCount=9`).

### Шаг 07–08. Сравнение кластерного (`spark://`) и локального (`local[*]`) режимов

Сводная таблица автоматически сформирована скриптом `jobs/compare.py` (`logs/08_compare.md`):

| Метрика | Кластер `spark://` | Локально `local[*]` |
| ----- | ----- | ----- |
| `applicationId` | `app-20261023121715-0000` | `local-1792757931143` |
| Вычислительных узлов | 2 | нет (локальный режим) |
| Ядер | 4 | 8 |
| Память исполнителей | 4096 МБ | — |
| `defaultParallelism` | 4 | 8 |
| Топология | `172.20.0.3`: 2 ядра / 2048 МБ (`ALIVE`), `172.20.0.4`: 2 ядра / 2048 МБ (`ALIVE`) | весь расчёт внутри драйвера, 8 потоков |
| Прочитано строк | 5,000,000 | 5,000,000 |
| После очистки | 4,749,535 | 4,749,535 |
| Чтение, с | 10.83 | 8.00 |
| Оценка качества, с | 22.72 | 14.00 |
| Очистка, с | 15.59 | 14.66 |
| Агрегация, с | 12.36 | 8.77 |
| Почасовой профиль, с | 4.83 | 2.79 |
| Сохранение, с | 4.11 | 2.89 |
| **Итого, с** | **83.28** | **56.79** |

* **Отношение времени «кластер / локально»**: **`1.47`** (`83.28 с` против `56.79 с`).
* **Совпадение результатов обоих режимов**: **да** (полное совпадение агрегатов).

**Анализ производительности:**
Переход на один исполнитель на узел (`spark.executor.cores=2`, `spark.executor.memory=2g`) и объединение агрегаций сократили время кластерного прогона со `114.97 с` до **`83.28 с`**. Локальный режим `local[*]` выполняется за **`56.79 с`** (в $1.47$ раза быстрее), поскольку на одном физическом хосте он задействует все `8` потоков процессора против `4` ядер, выделенных контейнерам воркеров, и не тратит время на межконтейнерный сетевой обмен при `Exchange`. На этапе очистки с кешированием время обоих режимов практически сравнялось (`15.59 с` в кластере и `14.66 с` локально).

#### Итоговая агрегация (одинакова в обоих режимах)

| Активность | Устройство | Замеров | Пульс ср. | Пульс медиана | Пульс ст. откл. | Пульс мин. | Пульс макс. | Скорость ср. | Скорость макс. | GPS ср. |
| ----- | ----- | ----- | ----- | ----- | ----- | ----- | ----- | ----- | ----- | ----- |
| `MTB_Cycling` | `Galaxy_Watch_4` | 527,433 | 125.9 | 126 | 13.5 | 83 | 171 | 22.99 | 34.0 | 6.01 |
| `MTB_Cycling` | `Garmin_Forerunner` | 526,639 | 125.9 | 126 | 13.5 | 83 | 172 | 23.00 | 34.0 | 6.01 |
| `MTB_Cycling` | `Smartphone_GPS` | 528,425 | 125.9 | 126 | 13.5 | 80 | 169 | 22.99 | 34.0 | 6.01 |
| `Trail_Running` | `Galaxy_Watch_4` | 528,295 | 149.4 | 149 | 10.2 | 113 | 192 | 12.00 | 18.0 | 6.01 |
| `Trail_Running` | `Garmin_Forerunner` | 527,926 | 149.4 | 149 | 10.2 | 112 | 187 | 12.00 | 18.0 | 6.00 |
| `Trail_Running` | `Smartphone_GPS` | 527,931 | 149.4 | 149 | 10.3 | 112 | 192 | 12.00 | 18.0 | 6.01 |
| `XC_Skiing` | `Galaxy_Watch_4` | 528,711 | 133.4 | 133 | 7.7 | 100 | 166 | 15.01 | 22.0 | 6.01 |
| `XC_Skiing` | `Garmin_Forerunner` | 526,974 | 133.4 | 133 | 7.7 | 99 | 167 | 14.99 | 22.0 | 6.01 |
| `XC_Skiing` | `Smartphone_GPS` | 527,201 | 133.4 | 133 | 7.7 | 99 | 167 | 15.00 | 22.0 | 6.01 |

### Шаг 09–10. Сбор логов, дампов REST API и скриншотов Web UI

Все артефакты прогона сохранены автоматически:

* `out/cluster/stats_parquet/`, `out/local/stats_parquet/` — агрегированная статистика по активностям и устройствам (Parquet);
* `out/cluster/hourly_parquet/`, `out/local/hourly_parquet/` — почасовой профиль нагрузки на 72 строки (Parquet);
* `out/cluster/stats_csv/`, `out/local/stats_csv/` и `logs/09_stats.csv` — итоговая таблица одним CSV-файлом;
* `out/cluster/summary.json`, `out/local/summary.json` — полные метрики и тайминги прогонов в JSON;
* `logs/09_webui_master.json`, `logs/09_webui_worker1.json` (`172.20.0.3:8081`), `logs/09_webui_worker2.json` (`172.20.0.4:8081`) — JSON-снимки состояния узлов;
* `docs/webui_master.png`, `docs/webui_worker1.png`, `docs/webui_worker2.png`, `docs/webui_app.png` — скриншоты Web UI, снятые headless-браузером Chromium.

---

## 4. Выводы

1. **Инсталляция и конфигурация кластера.** Кластер Apache Spark 3.5.1 в режиме Standalone развёрнут и протестирован в Docker Compose. Оба вычислительных узла (`172.20.0.3` и `172.20.0.4`) корректно применили лимиты ресурсов (`2` ядра, `2.0 GiB` RAM), прошли проверки `healthcheck` и зарегистрировались на мастере, образовав пул из `4` ядер и `4096 МБ` памяти.
2. **Управление исполнителями и параллелизмом.** Конфигурация `spark.executor.cores=2` и `spark.executor.memory=2g` позволила выделить на каждом воркере по одному JVM-процессу исполнителя с 2 потоками задач (`defaultParallelism = 4`), избежав лишних накладных расходов памяти на дублирующие JVM. Синхронизация старта через опрос REST API мастера устранила проблему чтения неполного числа ядер (`2` вместо `4`) в момент инициализации сессии.
3. **Оптимизация конвейера данных.** Пайплайн обработал `5 000 000` строк телеметрии (`336.2 МБ`), выявил и отфильтровал `250 465` аномальных записей пульса (`5.01 %`) и корректно обработал пропуски скорости (`14 996`) и GPS (`10 060`). Объединение проверок качества в один запрос и кеширование очищенного датафрейма в памяти ускорили выполнение кластерного джоба до `83.28 с`.
4. **Анализ физического плана (`explain`).** Подтверждена работа оптимизатора Catalyst и Adaptive Query Execution: фильтры ЧСС проталкиваются на уровень чтения CSV (`PushedFilters`), а расчёт статистик с медианой выполняется через двухфазный `ObjectHashAggregate` с предварительной локальной свёрткой данных перед сетевым обменом (`Exchange hashpartitioning`) и последующим объединением партиций (`AQEShuffleRead coalesced`).
5. **Сравнение режимов `spark://` и `local[*]`.** Оба режима сформировали идентичные результаты агрегации. На одном физическом сервере режим `local[*]` отработал быстрее кластера (`56.79 с` против `83.28 с`, отношение `1.47`) за счёт использования всех `8` потоков CPU хоста против `4` ядер в кластере и отсутствия межконтейнерной пересылки данных.