#!/usr/bin/env bash
#
# Воспроизводимый прогон лабораторной работы по Apache Spark.
#
# Скрипт выполняет весь цикл от пустого каталога до готового отчёта:
#   проверка окружения -> генерация данных -> подъём кластера ->
#   ожидание регистрации узлов -> прогон джоба в кластере ->
#   прогон того же джоба в local[*] -> сравнение -> сбор логов.
#
# Весь вывод дублируется в logs/run.log, поэтому этот файл и есть
# «лог действий» из технического отчёта.
#
# Использование:
#   ./run.sh                    полный прогон, 5 000 000 строк, 2 воркера
#   ./run.sh --rows 200000      быстрый прогон для отладки
#   ./run.sh --workers 1        один вычислительный узел вместо двух
#   ./run.sh --workers 3        три вычислительных узла
#   ./run.sh --keep-up          не останавливать кластер в конце
#   ./run.sh --skip-generate    использовать уже готовый data/telemetry.csv
#   ./run.sh --skip-local       только кластер, без прогона в local[*]
#   ./run.sh --skip-screenshots не снимать скриншоты Web UI
#   ./run.sh --repeats 3        замерить каждый режим 3 раза и взять медиану
#
set -Eeuo pipefail

PROJECT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
cd "$PROJECT_DIR"

# --------------------------------------------------------------------------- #
# Настройки прогона
# --------------------------------------------------------------------------- #
ROWS=5000000
SEED=20260918
WORKERS=2
REPEATS=1
SKIP_GENERATE=0
SKIP_LOCAL=0
SKIP_SCREENSHOTS=0
KEEP_UP=0
WAIT_TIMEOUT=240

usage() {
    # Печатаем шапку файла до первой строки, не являющейся комментарием, —
    # тогда добавление нового флага не требует править диапазон строк.
    sed -n '3,/^[^#]/p' "${BASH_SOURCE[0]}" | sed '$d; s/^# \{0,1\}//'
    exit "${1:-0}"
}

while [[ $# -gt 0 ]]; do
    case "$1" in
        --rows) ROWS="${2:?}"; shift 2 ;;
        --seed) SEED="${2:?}"; shift 2 ;;
        --workers) WORKERS="${2:?}"; shift 2 ;;
        --repeats) REPEATS="${2:?}"; shift 2 ;;
        --skip-generate) SKIP_GENERATE=1; shift ;;
        --skip-local) SKIP_LOCAL=1; shift ;;
        --skip-screenshots) SKIP_SCREENSHOTS=1; shift ;;
        --keep-up) KEEP_UP=1; shift ;;
        -h | --help) usage 0 ;;
        *) echo "неизвестный аргумент: $1" >&2; usage 2 ;;
    esac
done

# --------------------------------------------------------------------------- #
# Оформление вывода
# --------------------------------------------------------------------------- #
if [[ -t 1 ]]; then
    C_RESET=$'\033[0m'; C_BOLD=$'\033[1m'; C_BLUE=$'\033[1;34m'
    C_GREEN=$'\033[0;32m'; C_YELLOW=$'\033[0;33m'; C_RED=$'\033[0;31m'; C_DIM=$'\033[2m'
else
    C_RESET=''; C_BOLD=''; C_BLUE=''; C_GREEN=''; C_YELLOW=''; C_RED=''; C_DIM=''
fi

step() { printf '\n%s┌─ %s %s\n' "$C_BLUE" "$*" "$(printf '─%.0s' $(seq 1 $((70 - ${#1}))))" ; }
substep() { printf '%s│%s %s\n' "$C_BLUE" "$C_RESET" "$*"; }
kv() { printf '%s│%s %-26s %s\n' "$C_BLUE" "$C_RESET" "$1" "$2"; }
ok() { printf '%s│%s %s✔%s %s\n' "$C_BLUE" "$C_RESET" "$C_GREEN" "$C_RESET" "$*"; }
warn() { printf '%s│%s %s!%s %s\n' "$C_BLUE" "$C_RESET" "$C_YELLOW" "$C_RESET" "$*"; }
fail() { printf '%s│%s %s✘ %s%s\n' "$C_BLUE" "$C_RESET" "$C_RED" "$*" "$C_RESET" >&2; exit 1; }
endstep() { printf '%s└─%s\n' "$C_BLUE" "$C_RESET"; }

COMPOSE=(docker compose)

# --------------------------------------------------------------------------- #
# Логирование и очистка
# --------------------------------------------------------------------------- #
LOG_DIR="$PROJECT_DIR/logs"
RUN_LOG="$LOG_DIR/run.log"
mkdir -p "$LOG_DIR"
: > "$RUN_LOG"

exec > >(tee -a "$RUN_LOG") 2>&1

cleanup() {
    local code=$?
    if [[ $KEEP_UP -eq 1 ]]; then
        printf '\n%sКластер оставлен поднятым (--keep-up).%s\n' "$C_YELLOW" "$C_RESET"
    else
        printf '\n%sОстанавливаю кластер...%s\n' "$C_DIM" "$C_RESET"
        "${COMPOSE[@]}" down --remove-orphans >/dev/null 2>&1 || true
        printf '%sКластер остановлен.%s\n' "$C_DIM" "$C_RESET"
    fi
    sleep 0.3
    exit $code
}
trap cleanup EXIT

port_busy() { nc -z 127.0.0.1 "$1" >/dev/null 2>&1; }

# У мастера задано container_name, поэтому контейнер называется spark-master,
# а реплики воркера — spark-telemetry-spark-worker-1 и -2. Учитываем оба вида имён.
health_of() {
    "${COMPOSE[@]}" ps -a --format '{{.Name}} {{.Health}}' 2>/dev/null \
        | awk -v s="$1" '
            $1 == s || $1 == "spark-telemetry-" s || $1 ~ "^spark-telemetry-" s "-[0-9]+$" {
                print ($2 == "" ? "нет" : $2)
            }'
}

# Ждёт готовности всех реплик сервиса. Сервис воркера запускается в N копий,
# поэтому проверять нужно каждую реплику, а не сервис целиком.
wait_healthy() {
    local service="$1" expected="$2" waited=0
    local -a statuses=()
    while ((waited < WAIT_TIMEOUT)); do
        mapfile -t statuses < <(health_of "$service")
        # Если ни одной строки не нашлось — список пуст, ждём дальше
        [[ ${#statuses[@]} -eq 0 ]] && {
            sleep 3; waited=$((waited + 3)); continue
        }
        local ready=0
        for status in "${statuses[@]:-}"; do
            case "$status" in
                healthy) ((ready++)) ;;
                unhealthy)
                    fail "реплика $service перешла в состояние unhealthy"
                    ;;
            esac
        done
        if ((ready >= expected)); then
            kv "готовых реплик $service" "$ready из $expected"
            return 0
        fi
        sleep 3
        waited=$((waited + 3))
    done
    fail "сервис $service: готово ${ready:-0} реплик вместо $expected за ${WAIT_TIMEOUT} с"
}

banner() {
    printf '%s' "$C_BOLD"
    cat <<'EOF'
╔══════════════════════════════════════════════════════════════════════════════╗
║  Apache Spark 3.5.1 · тестовая инсталляция · анализ спортивной телеметрии   ║
╚══════════════════════════════════════════════════════════════════════════════╝
EOF
    printf '%s' "$C_RESET"
}

# --------------------------------------------------------------------------- #
# ШАГ 01. Проверка окружения
# --------------------------------------------------------------------------- #
step "ШАГ 01. ПРОВЕРКА ОКРУЖЕНИЯ"

docker info >/dev/null 2>&1 || fail "Docker-демон недоступен"
ok "Docker-демон доступен"

# Гасим кластер от предыдущего прогона до проверки портов: иначе поднятые
# контейнеры держат 7077 и 8080, и прогон падает на ровном месте.
if "${COMPOSE[@]}" ps -aq 2>/dev/null | grep -q .; then
    substep "найдены контейнеры предыдущего прогона, останавливаю их:"
    "${COMPOSE[@]}" down --remove-orphans >/dev/null 2>&1 || true
    "${COMPOSE[@]}" ps -a --format '    осталось: {{.Name}}' 2>/dev/null || true
    ok "кластер предыдущего прогона остановлен"
else
    substep "контейнеров от предыдущих прогонов нет"
fi
kv "версия Docker" "$(docker version --format '{{.Server.Version}}')"
kv "версия Compose" "$("${COMPOSE[@]}" version --short)"
kv "версия Python" "$(python3 --version)"
kv "версия Java (хост)" "$(java -version 2>&1 | head -1)"

# На хост публикуются только порты мастера: 7077 (RPC) и 8080 (Web UI).
# Узлы воркеров портов не имеют, иначе вторая реплика не смогла бы занять 8081.
ports_ok=1
for port in 7077 8080; do
    if port_busy "$port"; then
        warn "порт $port уже занят"
        ports_ok=0
    fi
done
[[ $ports_ok -eq 1 ]] && ok "порты 7077, 8080 свободны" \
    || fail "освободите порты 7077 и 8080, затем повторите запуск"

avail_gb="$(df -BG --output=avail "$PROJECT_DIR" | tail -1 | tr -dc '0-9')"
kv "свободно на диске" "${avail_gb} ГБ"
[[ "$avail_gb" -ge 3 ]] || fail "нужно минимум 3 ГБ свободного места"

# Каждый узел резервирует SPARK_WORKER_MEMORY (2G) плюс накладные расходы JVM.
# Замер на этой машине показал ~1,1 ГБ служебных расходов на кластер из двух
# узлов, поэтому проверяем с запасом на мастер и драйвер.
free_mb="$(free -m | awk '/^Mem:/{print $7}')"
node_gb="${WORKER_MEMORY:-2G}"
node_gb="${node_gb%G}"
needed_mb=$(( WORKERS * (node_gb * 1024) + 2500 ))
kv "доступно памяти" "${free_mb} МБ"
kv "требуется примерно" "${needed_mb} МБ (${WORKERS} × ${node_gb} + мастер и драйвер)"
if [[ "$free_mb" -lt "$needed_mb" ]]; then
    warn "доступно меньше расчётного минимума — узлы могут не подняться, уменьшите --workers"
fi

# Загрузка хоста. Время работы Spark зависит от того, делит ли он процессор
# с посторонними программами: если хост занят, повторные прогоны одной и той
# же конфигурации расходятся в два раза. На этой машине те же замеры давали
# 32 с и 65 с при load average около 10. Поэтому загрузка фиксируется в
# логе, а выводы о скорости делаются только по повторным замерам.
load_1m="$(cut -d' ' -f1 /proc/loadavg)"
host_cpus="$(nproc)"
kv "ядер хоста" "$host_cpus"
kv "load average" "${load_1m} (1 мин)"
# Одновременная нагрузка выше числа ядер означает, что задачи Spark делят
# процессор с посторонними процессами и время выполнения завышается.
if awk "BEGIN{exit !($load_1m > $host_cpus)}"; then
    warn "хост перегружен: load ${load_1m} > ${host_cpus} ядер —"
    warn "время в логе завышено, сравнивайте только повторные замеры"
fi

if docker image inspect bitnamilegacy/spark:3.5.1 >/dev/null 2>&1; then
    kv "образ" "bitnamilegacy/spark:3.5.1 (уже скачан)"
else
    substep "скачиваю образ bitnamilegacy/spark:3.5.1 (~1.7 ГБ)..."
    "${COMPOSE[@]}" pull
fi
kv "версия Spark в образе" "$(docker run --rm --entrypoint cat bitnamilegacy/spark:3.5.1 /opt/bitnami/spark/RELEASE 2>/dev/null | head -1)"
endstep

# --------------------------------------------------------------------------- #
# ШАГ 02. Каталоги и права
# --------------------------------------------------------------------------- #
step "ШАГ 02. ПОДГОТОВКА КАТАЛОГОВ"

if [[ $SKIP_GENERATE -eq 1 ]]; then
    substep "--skip-generate: data/ и out/ не трогаю"
    mkdir -p out
    [[ -f data/telemetry.csv ]] || fail "data/telemetry.csv отсутствует, уберите --skip-generate"
    ok "использую существующий data/telemetry.csv ($(du -h data/telemetry.csv | cut -f1))"
else
    # Результаты джоба создаются от uid 1001 (пользователь spark в контейнере).
    # Без прав root на хосте с такими файлами нельзя ничего сделать, поэтому
    # приводим каталоги к владельцу хоста через одноразовый контейнер.
    docker run --rm --user 0:0 \
        -v "$PROJECT_DIR/data:/w/data" -v "$PROJECT_DIR/out:/w/out" \
        --entrypoint sh bitnamilegacy/spark:3.5.1 \
        -c "chown -R $(id -u):$(id -g) /w/data /w/out 2>/dev/null || true"
    rm -rf data out
    mkdir -p data out
    chmod 777 data out
    ok "каталоги data/ и out/ пересозданы (джоб пишет от uid 1001, права 777)"
fi

kv "владелец data/" "$(stat -c '%U:%G %a' data)"
kv "владелец out/" "$(stat -c '%U:%G %a' out)"
endstep

# --------------------------------------------------------------------------- #
# ШАГ 03. Генерация данных
# --------------------------------------------------------------------------- #
if [[ $SKIP_GENERATE -eq 1 ]]; then
    step "ШАГ 03. ГЕНЕРАЦИЯ ДАННЫХ (пропущена, --skip-generate)"
    substep "используется существующий data/telemetry.csv:"
    ls -l data/telemetry.csv
    endstep
else
    step "ШАГ 03. ГЕНЕРАЦИЯ ДАННЫХ"
    substep "python3 generate_data.py --rows ${ROWS} --seed ${SEED}"
    python3 generate_data.py --rows "$ROWS" --seed "$SEED" || fail "генерация данных не удалась"
    ok "файл data/telemetry.csv создан ($(du -h data/telemetry.csv | cut -f1))"
    endstep
fi

# --------------------------------------------------------------------------- #
# ШАГ 04. Подъём кластера
# --------------------------------------------------------------------------- #
step "ШАГ 04. ЗАПУСК КЛАСТЕРА"
kv "вычислительных узлов" "$WORKERS"
kv "ресурсы узла" "${WORKER_CORES:-2} ядра, ${WORKER_MEMORY:-2G}"
substep "docker compose up -d --scale spark-worker=${WORKERS} spark-master spark-worker"
"${COMPOSE[@]}" up -d --scale "spark-worker=${WORKERS}" spark-master spark-worker \
    || fail "не удалось запустить кластер"
"${COMPOSE[@]}" ps
endstep

step "ШАГ 05. ОЖИДАНИЕ РЕГИСТРАЦИИ ВОРКЕРОВ"
substep "жду healthy от мастера и всех ${WORKERS} реплик воркера (таймаут ${WAIT_TIMEOUT} с)..."
wait_healthy spark-master 1 && ok "spark-master healthy"
wait_healthy spark-worker "$WORKERS" && ok "все $WORKERS реплик(и) воркера healthy"
sleep 3
substep ""
substep "регистрация узлов в мастере:"
"${COMPOSE[@]}" logs --no-color spark-master 2>/dev/null \
    | grep -aE "Registering worker .* with" | tail -5 | sed 's/^/    master | /'
substep ""
substep "старт каждого узла:"
"${COMPOSE[@]}" logs --no-color spark-worker 2>/dev/null \
    | grep -aE "Starting Spark worker|Successfully registered" | tail -6 | sed 's/^/    worker | /'

substep ""
substep "топология по REST API мастера:"
curl -fsS "http://localhost:8080/json/" 2>/dev/null \
    | python3 -c "
import json, sys
try:
    d = json.load(sys.stdin)
except Exception:
    print('    (REST API недоступен)')
    raise SystemExit(0)
print('    статус', d['status'], 'узлов ALIVE:', d['aliveworkers'], 'ядер', d['cores'], 'память', d['memory'], 'МБ')
for w in d['workers']:
    print('    узел', w['id'], 'хост=' + w['host'], w['state'], 'ядер=' + str(w['cores']), 'память=' + str(w['memory']) + ' МБ', 'UI=' + w['webuiaddress'])
"
endstep

# --------------------------------------------------------------------------- #
# ШАГ 06. Прогон в кластере
# --------------------------------------------------------------------------- #
step "ШАГ 06. ПРОГОН ДЖОБА В КЛАСТЕРЕ"

# Повторные замеры. Время работы Spark зависит от загрузки хоста: повторы
# одной и той же конфигурации расходятся иногда вдвое. Один замер поэтому
# ничего не доказывает, и при --repeats N берётся медиана, а в
# logs/06_repeats.csv выписываются все результаты.
run_cluster() {
    local log_file="$1" out_dir="$2" label="$3"
    "${COMPOSE[@]}" --profile tools run --rm spark-submit \
        /opt/bitnami/spark/bin/spark-submit \
        --master 'spark://spark-master:7077' \
        --conf spark.driver.memory=2g \
        --conf spark.executor.cores="${EXECUTOR_CORES:-1}" \
        --conf spark.executor.memory="${EXECUTOR_MEMORY:-1g}" \
        --conf "spark.sql.shuffle.partitions=${SHUFFLE_PARTITIONS:-16}" \
        --conf spark.sql.adaptive.enabled=true \
        /opt/bitnami/spark/jobs/main.py \
        --input /opt/bitnami/spark/data/telemetry.csv \
        --out "$out_dir" \
        --label "$label" \
        --explain \
        2>&1 | tee "$log_file"
}

if [[ $REPEATS -gt 1 ]]; then
    substep "повторяю замер ${REPEATS} раз(а), в оценке возьму медиану"
    printf 'run,total_seconds,read_seconds,clean_seconds,aggregate_seconds,save_seconds,clean_rows,loadavg_1m\n' \
        > "$LOG_DIR/06_repeats.csv"
    for ((attempt = 1; attempt <= REPEATS; attempt++)); do
        load_now="$(cut -d' ' -f1 /proc/loadavg)"
        substep ""
        substep "--- замер ${attempt} из ${REPEATS} (load average ${load_now}) ---"
        # У каждой попытки свой каталог: медиана вычисляется по времени из
        # CSV, и если бы попытки писали в один каталог, то каталог содержал
        # бы данные последней попытки, а не медианной.
        attempt_dir="out/attempt_cluster_${attempt}"
        rm -rf "$attempt_dir"
        run_cluster "$LOG_DIR/06_cluster_job_attempt${attempt}.log" \
            "/opt/bitnami/spark/${attempt_dir}" "cluster-attempt${attempt}" \
            || fail "джоб в кластере завершился с ошибкой (лог: logs/06_cluster_job_attempt${attempt}.log)"
        # Результаты всех повторов должны совпадать: иначе сравнивать нечего.
        python3 - "$LOG_DIR/06_repeats.csv" "${attempt_dir}/summary.json" \
            "$attempt" "$load_now" <<'PY' | sed 's/^/    /'
import json, sys

csv_path, summary_path, run_no, loadavg = sys.argv[1:5]
with open(summary_path, "r", encoding="utf-8") as handle:
    data = json.load(handle)
row = [
    run_no,
    data["totals"]["total_seconds"],
    data["read"]["read_seconds"],
    data["clean"]["clean_seconds"],
    data["aggregate"]["aggregate_seconds"],
    data["saved"]["save_seconds"],
    data["totals"]["clean_rows"],
    loadavg,
]
with open(csv_path, "a", encoding="utf-8") as handle:
    handle.write(",".join(str(value) for value in row) + "\n")
print("записано:", " ".join(str(value) for value in row[:2]))
PY
    done
    substep ""
    substep "все замеры (logs/06_repeats.csv):"
    sed 's/^/    /' "$LOG_DIR/06_repeats.csv"

    # Медианный замер становится основным результатом. Берётся номер попытки,
    # а не усреднённое время: результатом становится каталог конкретного
    # повтора, поэтому «медиана» здесь — это одна из попыток, чьё время
    # стоит посередине отсортированного списка. При чётном числе повторов
    # берётся верхняя из двух средних.
    median_attempt="$(python3 - "$LOG_DIR/06_repeats.csv" <<'PY'
import csv, sys

with open(sys.argv[1], "r", encoding="utf-8") as handle:
    rows = list(csv.DictReader(handle))
ordered = sorted(rows, key=lambda item: float(item["total_seconds"]))
print(ordered[len(ordered) // 2]["run"])
PY
)"
    substep "медианный замер: попытка ${median_attempt}"
    rm -rf out/cluster
    cp -r "out/attempt_cluster_${median_attempt}" "out/cluster"
    rm -rf out/attempt_cluster_*
    cp "$LOG_DIR/06_cluster_job_attempt${median_attempt}.log" "$LOG_DIR/06_cluster_job.log"
    ok "медианный замер сохранён в out/cluster и logs/06_cluster_job.log"
else
    substep "docker compose --profile tools run --rm spark-submit"
    run_cluster "$LOG_DIR/06_cluster_job.log" /opt/bitnami/spark/out/cluster cluster \
        || fail "джоб в кластере завершился с ошибкой (лог: logs/06_cluster_job.log)"
    ok "джоб в кластере отработал"
fi
endstep

# --------------------------------------------------------------------------- #
# ШАГ 07. Прогон в локальном режиме
# --------------------------------------------------------------------------- #
if [[ $SKIP_LOCAL -eq 1 ]]; then
    step "ШАГ 07. ЛОКАЛЬНЫЙ РЕЖИМ (пропущен)"
    endstep
else
    step "ШАГ 07. ПРОГОН ТОГО ЖЕ ДЖОБА В РЕЖИМЕ local[*]"
    substep "тот же код, тот же входной файл, те же настройки shuffle"
    substep "отличается только --master, поэтому разница только в топологии"
    # Настройки shuffle обязаны совпадать с кластерным прогоном, иначе
    # сравниваются две разные настройки, а не два режима исполнения.
    run_local() {
        local log_file="$1" out_dir="$2" label="$3"
        "${COMPOSE[@]}" --profile tools run --rm spark-submit \
            /opt/bitnami/spark/bin/spark-submit \
            --master 'local[*]' \
            --conf spark.driver.memory=2g \
            --conf "spark.sql.shuffle.partitions=${SHUFFLE_PARTITIONS:-16}" \
            --conf spark.sql.adaptive.enabled=true \
            /opt/bitnami/spark/jobs/main.py \
            --input /opt/bitnami/spark/data/telemetry.csv \
            --out "$out_dir" \
            --label "$label" \
            2>&1 | tee "$log_file"
    }

    if [[ $REPEATS -gt 1 ]]; then
        # Повторы обязательны с обеих сторон: сравнивать медиану кластера
        # с единственным замером local[*] означало бы сравнивать разное.
        substep "повторяю замер ${REPEATS} раз(а), в оценке возьму медиану"
        printf 'run,total_seconds,read_seconds,clean_seconds,aggregate_seconds,save_seconds,clean_rows,loadavg_1m\n' \
            > "$LOG_DIR/07_repeats.csv"
        for ((attempt = 1; attempt <= REPEATS; attempt++)); do
            load_now="$(cut -d' ' -f1 /proc/loadavg)"
            substep ""
            substep "--- замер ${attempt} из ${REPEATS} (load average ${load_now}) ---"
            # Свой каталог на попытку — по той же причине, что и в кластере.
            attempt_dir="out/attempt_local_${attempt}"
            rm -rf "$attempt_dir"
            run_local "$LOG_DIR/07_local_job_attempt${attempt}.log" \
                "/opt/bitnami/spark/${attempt_dir}" "local-attempt${attempt}" \
                || fail "джоб в local[*] завершился с ошибкой (лог: logs/07_local_job_attempt${attempt}.log)"
            python3 - "$LOG_DIR/07_repeats.csv" "${attempt_dir}/summary.json" \
                "$attempt" "$load_now" <<'PY' | sed 's/^/    /'
import json, sys

csv_path, summary_path, run_no, loadavg = sys.argv[1:5]
with open(summary_path, "r", encoding="utf-8") as handle:
    data = json.load(handle)
row = [
    run_no,
    data["totals"]["total_seconds"],
    data["read"]["read_seconds"],
    data["clean"]["clean_seconds"],
    data["aggregate"]["aggregate_seconds"],
    data["saved"]["save_seconds"],
    data["totals"]["clean_rows"],
    loadavg,
]
with open(csv_path, "a", encoding="utf-8") as handle:
    handle.write(",".join(str(value) for value in row) + "\n")
print("записано:", " ".join(str(value) for value in row[:2]))
PY
        done
        substep ""
        substep "все замеры (logs/07_repeats.csv):"
        sed 's/^/    /' "$LOG_DIR/07_repeats.csv"

        median_attempt="$(python3 - "$LOG_DIR/07_repeats.csv" <<'PY'
import csv, sys

with open(sys.argv[1], "r", encoding="utf-8") as handle:
    rows = list(csv.DictReader(handle))
ordered = sorted(rows, key=lambda item: float(item["total_seconds"]))
print(ordered[len(ordered) // 2]["run"])
PY
)"
        substep "медианный замер: попытка ${median_attempt}"
        rm -rf out/local
        cp -r "out/attempt_local_${median_attempt}" "out/local"
        rm -rf out/attempt_local_*
        cp "$LOG_DIR/07_local_job_attempt${median_attempt}.log" "$LOG_DIR/07_local_job.log"
        ok "медианный замер сохранён в out/local и logs/07_local_job.log"
    else
        run_local "$LOG_DIR/07_local_job.log" /opt/bitnami/spark/out/local local \
            || fail "джоб в local[*] завершился с ошибкой (лог: logs/07_local_job.log)"
        ok "джоб в local[*] отработал"
    fi
    endstep
fi

# --------------------------------------------------------------------------- #
# ШАГ 08. Сравнение
# --------------------------------------------------------------------------- #
step "ШАГ 08. СРАВНЕНИЕ РЕЖИМОВ ВЫПОЛНЕНИЯ"
if [[ $SKIP_LOCAL -eq 1 ]]; then
    substep "локальный прогон пропущен, сравнение не выполняется"
else
    python3 jobs/compare.py out/cluster out/local 2>&1 | tee "$LOG_DIR/08_compare.md"
    ok "таблица сравнения сохранена в logs/08_compare.md"
fi
endstep

# --------------------------------------------------------------------------- #
# ШАГ 09. Сбор логов и артефактов
# --------------------------------------------------------------------------- #
step "ШАГ 09. СБОР ЛОГОВ И АРТЕФАКТОВ"

"${COMPOSE[@]}" logs --no-color --timestamps spark-master > "$LOG_DIR/09_master.log" 2>&1
"${COMPOSE[@]}" logs --no-color --timestamps spark-worker > "$LOG_DIR/09_worker.log" 2>&1
ok "логи мастера и воркера сохранены"

# `docker compose ps --format json` печатает по одному JSON-объекту на строку
# (не массив), поэтому файл называется .jsonl и читается построчно.
"${COMPOSE[@]}" ps --format json > "$LOG_DIR/09_containers.jsonl" 2>&1 || true

# У `docker compose` нет команды inspect — только у `docker`. Полный набор
# параметров контейнеров снимаем через docker inspect по списку ID.
container_ids="$("${COMPOSE[@]}" ps -q 2>/dev/null | tr '\n' ' ')"
if [[ -n "${container_ids// /}" ]]; then
    docker inspect $container_ids > "$LOG_DIR/09_inspect.json" 2>&1 || true
fi

sleep 2
# JSON-эндпоинты Spark отдаёт только на порту самого приложения (4040),
# который закрывается вместе с завершением драйвера. Поэтому снимаем то,
# что доступно после прогона: состояние мастера и каждого узла.
#
# Порты воркеров на хост не публикуются: при нескольких репликах вторая не
# смогла бы занять 8081. Поэтому адреса узлов берём из REST API мастера —
# это реальные IP контейнеров в сети Compose, доступные с хоста.
worker_ips=()
while read -r ip; do
    [[ -n "$ip" ]] && worker_ips+=("$ip")
done < <(curl -fsS "http://localhost:8080/json/" 2>/dev/null | python3 -c "
import json, sys
try:
    data = json.load(sys.stdin)
except Exception:
    raise SystemExit(0)
for worker in data.get('workers', []):
    print(worker['host'])
" 2>/dev/null)

if curl -fsS "http://localhost:8080/json/" -o "$LOG_DIR/09_webui_master.json" 2>/dev/null; then
    ok "Web UI мастера → logs/09_webui_master.json"
else
    warn "не удалось получить http://localhost:8080/json/"
fi

idx=0
for ip in "${worker_ips[@]}"; do
    idx=$((idx + 1))
    if curl -fsS -m 10 "http://${ip}:8081/json/" \
        -o "$LOG_DIR/09_webui_worker${idx}.json" 2>/dev/null; then
        ok "Web UI узла ${ip}:8081 → logs/09_webui_worker${idx}.json"
    else
        warn "не удалось получить http://${ip}:8081/json/"
    fi
done
[[ ${#worker_ips[@]} -eq 0 ]] && warn "REST API мастера не вернул адресов узлов"

if compgen -G "out/cluster/stats_csv/part-*.csv" >/dev/null; then
    cat out/cluster/stats_csv/part-*.csv > "$LOG_DIR/09_stats.csv"
    ok "итоговая агрегация → logs/09_stats.csv"
fi
cp out/cluster/summary.json "$LOG_DIR/09_summary_cluster.json" 2>/dev/null || true
[[ $SKIP_LOCAL -eq 0 ]] && cp out/local/summary.json "$LOG_DIR/09_summary_local.json" 2>/dev/null || true

# Скриншоты Web UI. Кластер ещё поднят, снимаем headless-браузером.
if [[ $SKIP_SCREENSHOTS -eq 0 ]]; then
    if command -v chromium >/dev/null 2>&1; then
        mkdir -p docs
        # Прежние снимки узлов удаляются: при меньшем числе узлов старые
        # файлы остались бы в отчёте как будто узлов было больше.
        rm -f docs/webui_worker*.png
        app_id="$(curl -fsS http://localhost:8080/json/ \
            | python3 -c 'import json,sys; a=json.load(sys.stdin).get("completedapps") or []; print(a[0]["id"] if a else "")' 2>/dev/null || true)"
        shot() {
            local url="$1" out="$2" size="$3"
            if timeout 90 chromium --headless --disable-gpu --no-sandbox --hide-scrollbars \
                --window-size="$size" --virtual-time-budget=5000 \
                --screenshot="$out" "$url" >/dev/null 2>&1; then
                ok "скриншот $out"
            else
                warn "не удалось снять скриншот $url"
            fi
        }
        shot "http://localhost:8080/" "docs/webui_master.png" "1600,1100"
        # Скриншот каждого вычислительного узла: порты узлов на хост не
        # публикуются, обращаемся к ним по IP из REST API мастера.
        # Счётчик начинается заново, иначе после цикла JSON выше он уже
        # был бы равен числу узлов и файлы назывались бы webui_worker3.png.
        shot_no=0
        for ip in "${worker_ips[@]}"; do
            shot_no=$((shot_no + 1))
            shot "http://${ip}:8081/" "docs/webui_worker${shot_no}.png" "1600,1100"
        done
        if [[ -n "$app_id" ]]; then
            shot "http://localhost:8080/app/?appId=${app_id}" "docs/webui_app.png" "1600,1400"
        fi
    else
        warn "chromium не найден, скриншоты Web UI пропущены"
    fi
fi

substep ""
substep "структура результатов:"
find out -maxdepth 2 -type d | sort | sed 's/^/    /'
endstep

# --------------------------------------------------------------------------- #
# ШАГ 10. Итог
# --------------------------------------------------------------------------- #
step "ШАГ 10. ИТОГ"
# В файле есть строка заголовка, поэтому записанных данных на одну меньше,
# чем строк в файле. Без этой поправки число в логе на единицу больше, чем
# строк насчитал Spark, и выглядит как расхождение в подсчёте.
csv_lines="$(( $(wc -l < data/telemetry.csv) - 1 ))"
kv "записей данных в CSV" "${csv_lines}"
kv "строк в файле с заголовком" "$(wc -l < data/telemetry.csv | tr -d ' ')"
kv "размер входа" "$(du -h data/telemetry.csv | cut -f1)"
kv "каталог результатов" "$PROJECT_DIR/out"
kv "полный лог прогона" "$RUN_LOG"
kv "итоговая агрегация" "$PROJECT_DIR/out/cluster/stats_csv"
printf '\n'
ok "прогон завершён успешно"
printf '%sСкриншоты Web UI (мастер на localhost:8080, узлы — по IP из REST API)%s\n' "$C_DIM" "$C_RESET"
printf '%sснимаются при поднятом кластере: запустите с --keep-up.%s\n\n' "$C_DIM" "$C_RESET"