#!/usr/bin/env bash
#
# Воспроизводимый прогон лабораторной работы по Apache Spark.
#
# Скрипт выполняет весь цикл от пустого каталога до готового отчёта:
#   проверка окружения -> генерация данных -> подъём кластера ->
#   ожидание регистрации воркера -> прогон джоба в кластере ->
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
SKIP_GENERATE=0
SKIP_LOCAL=0
SKIP_SCREENSHOTS=0
KEEP_UP=0
WAIT_TIMEOUT=240

usage() {
    sed -n '3,20p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//'
    exit "${1:-0}"
}

while [[ $# -gt 0 ]]; do
    case "$1" in
        --rows) ROWS="${2:?}"; shift 2 ;;
        --seed) SEED="${2:?}"; shift 2 ;;
        --workers) WORKERS="${2:?}"; shift 2 ;;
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

health_of() {
    "${COMPOSE[@]}" ps -a --format '{{.Name}} {{.Health}}' 2>/dev/null \
        | awk -v s="spark-telemetry-$1" '$1 ~ s"-[0-9]+$" {print $2}'
}

# Ждёт готовности всех реплик сервиса. Сервис воркера запускается в N копий,
# поэтому проверять нужно каждую реплику, а не сервис целиком.
wait_healthy() {
    local service="$1" expected="$2" waited=0
    local -a statuses=()
    while ((waited < WAIT_TIMEOUT)); do
        mapfile -t statuses < <(health_of "$service")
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
    fail "сервис $service: готово ${#statuses[@]} реплик вместо $expected за ${WAIT_TIMEOUT} с"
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

docker compose down --remove-orphans >/dev/null 2>&1 || true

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
    | python3 -c '
import json, sys
try:
    d = json.load(sys.stdin)
except Exception:
    print("    (REST API недоступен)")
    raise SystemExit(0)
print(f"    статус {d[\"status\"]}, узлов ALIVE: {d[\"aliveworkers\"]}, "
      f"ядер {d[\"cores\"]}, память {d[\"memory\"]} МБ")
for w in d["workers"]:
    print(f"    узел {w[\"id\"]}  хост={w[\"host\"]}  {w[\"state\"]}  "
          f"ядер={w[\"cores\"]}  память={w[\"memory\"]} МБ  UI={w[\"webuiaddress\"]}")
'
endstep

# --------------------------------------------------------------------------- #
# ШАГ 06. Прогон в кластере
# --------------------------------------------------------------------------- #
step "ШАГ 06. ПРОГОН ДЖОБА В КЛАСТЕРЕ"
substep "docker compose --profile tools run --rm spark-submit"
"${COMPOSE[@]}" --profile tools run --rm spark-submit \
    2>&1 | tee "$LOG_DIR/06_cluster_job.log" \
    || fail "джоб в кластере завершился с ошибкой (лог: logs/06_cluster_job.log)"
ok "джоб в кластере отработал"
endstep

# --------------------------------------------------------------------------- #
# ШАГ 07. Прогон в локальном режиме
# --------------------------------------------------------------------------- #
if [[ $SKIP_LOCAL -eq 1 ]]; then
    step "ШАГ 07. ЛОКАЛЬНЫЙ РЕЖИМ (пропущен)"
    endstep
else
    step "ШАГ 07. ПРОГОН ТОГО ЖЕ ДЖОБА В РЕЖИМЕ local[*]"
    substep "тот же код, тот же входной файл, отличается только --master"
    "${COMPOSE[@]}" --profile tools run --rm spark-submit \
        /opt/bitnami/spark/bin/spark-submit \
        --master 'local[*]' \
        --conf spark.driver.memory=2g \
        --conf spark.sql.shuffle.partitions=8 \
        --conf spark.sql.adaptive.enabled=true \
        /opt/bitnami/spark/jobs/main.py \
        --input /opt/bitnami/spark/data/telemetry.csv \
        --out /opt/bitnami/spark/out/local \
        --label local \
        2>&1 | tee "$LOG_DIR/07_local_job.log" \
        || fail "джоб в local[*] завершился с ошибкой (лог: logs/07_local_job.log)"
    ok "джоб в local[*] отработал"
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

"${COMPOSE[@]}" ps --format json > "$LOG_DIR/09_containers.json" 2>&1 || true
"${COMPOSE[@]}" inspect spark-master spark-worker > "$LOG_DIR/09_inspect.json" 2>&1 || true

sleep 2
# JSON-эндпоинты Spark отдаёт только на порту самого приложения (4040),
# который закрывается вместе с завершением драйвера. Поэтому снимаем то,
# что доступно после прогона: состояние мастера и узлов.
for spec in "8080:/json/" "8081:/json/"; do
    port="${spec%%:*}"
    path="${spec#*:}"
    name="$(echo "$path" | tr -cd 'a-z')"
    if curl -fsS "http://localhost:${port}${path}" -o "$LOG_DIR/09_webui_port${port}_${name}.json"; then
        ok "Web UI localhost:${port}${path} → logs/09_webui_port${port}_${name}.json"
    else
        warn "не удалось получить http://localhost:${port}${path}"
    fi
done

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
        shot "http://localhost:8081/" "docs/webui_worker.png" "1600,1100"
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
kv "строк в исходном CSV" "$(wc -l < data/telemetry.csv | tr -d ' ')"
kv "размер входа" "$(du -h data/telemetry.csv | cut -f1)"
kv "каталог результатов" "$PROJECT_DIR/out"
kv "полный лог прогона" "$RUN_LOG"
kv "итоговая агрегация" "$PROJECT_DIR/out/cluster/stats_csv"
printf '\n'
ok "прогон завершён успешно"
printf '%sСкриншоты Web UI (localhost:8080 и localhost:8081) снимаются при поднятом%s\n' "$C_DIM" "$C_RESET"
printf '%sкластере: запустите с --keep-up.%s\n\n' "$C_DIM" "$C_RESET"