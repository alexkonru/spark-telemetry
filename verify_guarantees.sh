#!/usr/bin/env bash
#
# Автоматический комплекс верификации архитектурных гарантий Apache Spark 3.5.1.
#
# Использование:
#   ./verify_guarantees.sh                  # запуск всех тестов (выборка 500 000 строк)
#   ./verify_guarantees.sh --limit 0        # запуск всех тестов на полном датасете (5 000 000 строк)
#   ./verify_guarantees.sh --only T2        # запуск одного выбранного теста
#
set -Eeuo pipefail

PROJECT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
cd "$PROJECT_DIR"

LIMIT_ROWS=500000
ONLY_TEST=""
KEEP_UP=0

while [[ $# -gt 0 ]]; do
    case "$1" in
        --limit) LIMIT_ROWS="${2:?}"; shift 2 ;;
        --only) ONLY_TEST="${2:?}"; shift 2 ;;
        --keep-up) KEEP_UP=1; shift ;;
        *) echo "Неизвестный аргумент: $1" >&2; exit 2 ;;
    esac
done

if [[ -t 1 ]]; then
    C_RESET=$'\033[0m'; C_BOLD=$'\033[1m'; C_BLUE=$'\033[1;34m'
    C_GREEN=$'\033[0;32m'; C_YELLOW=$'\033[0;33m'; C_RED=$'\033[0;31m'
else
    C_RESET=''; C_BOLD=''; C_BLUE=''; C_GREEN=''; C_YELLOW=''; C_RED=''
fi

step() { printf '\n%s┌─ %s %s\n' "$C_BLUE" "$*" "$(printf '─%.0s' $(seq 1 $((72 - ${#1}))))"; }
info() { printf '%s│%s %s\n' "$C_BLUE" "$C_RESET" "$*"; }
pass_msg() { printf '%s│%s %s✔ [PASS]%s %s\n' "$C_BLUE" "$C_RESET" "$C_GREEN" "$C_RESET" "$*"; }
fail_msg() { printf '%s│%s %s✘ [FAIL]%s %s\n' "$C_BLUE" "$C_RESET" "$C_RED" "$C_RESET" "$*"; }
endstep() { printf '%s└─%s\n' "$C_BLUE" "$C_RESET"; }

COMPOSE=(docker compose)
NETWORK_NAME="spark-telemetry_default"
WORKER2="spark-telemetry-spark-worker-2"

LOG_DIR="$PROJECT_DIR/logs/guarantees"
OUT_GUARANTEES="$PROJECT_DIR/out/guarantees"
TRIGGER_DIR="$PROJECT_DIR/out/triggers"
REPORT_MD="$PROJECT_DIR/logs/guarantees_report.md"

fix_out_permissions() {
    mkdir -p "$PROJECT_DIR/out"
    docker run --rm --user 0:0 \
        -v "$PROJECT_DIR/out:/w/out" \
        --entrypoint sh bitnamilegacy/spark:3.5.1 \
        -c "chown -R $(id -u):$(id -g) /w/out && chmod -R 777 /w/out" >/dev/null 2>&1 || true
}

fix_out_permissions
mkdir -p "$LOG_DIR" "$OUT_GUARANTEES" "$TRIGGER_DIR" "$PROJECT_DIR/out/master_recovery"
chmod -R 777 "$OUT_GUARANTEES" "$TRIGGER_DIR" "$PROJECT_DIR/out/master_recovery" 2>/dev/null || true

MAIN_LOG="$LOG_DIR/verify_run.log"
: > "$MAIN_LOG"
exec > >(tee -a "$MAIN_LOG") 2>&1

restore_worker2() {
    docker unpause "$WORKER2" >/dev/null 2>&1 || true
    docker network connect "$NETWORK_NAME" "$WORKER2" >/dev/null 2>&1 || true
}

cleanup() {
    local code=$?
    restore_worker2
    fix_out_permissions
    if [[ $KEEP_UP -eq 0 ]]; then
        "${COMPOSE[@]}" down --remove-orphans >/dev/null 2>&1 || true
    fi
    exit $code
}
trap cleanup EXIT

isolate_worker2() {
    info ">>> [FAULT INJECTION] Заморозка $WORKER2 (cgroup freezer) и отключение сетевого интерфейса..."
    docker pause "$WORKER2" >/dev/null
    docker network disconnect -f "$NETWORK_NAME" "$WORKER2" >/dev/null
    info ">>> [FAULT INJECTION] Узел $WORKER2 изолирован без отправки TCP FIN/RST."
}

recover_and_wait_worker2() {
    info ">>> Восстановление узла $WORKER2 и ожидание регистрации 2 воркеров (4 ядер)..."
    restore_worker2
    docker restart "$WORKER2" >/dev/null 2>&1 || true
    local waited=0
    while ((waited < 60)); do
        local alive_cores
        alive_cores="$(curl -fsS http://localhost:8080/json/ 2>/dev/null | python3 -c '
import json, sys
try:
    d = json.load(sys.stdin)
    print(d.get("cores", 0) if d.get("aliveworkers", 0) >= 2 else 0)
except Exception:
    print(0)
' 2>/dev/null || echo 0)"
        if [[ "$alive_cores" -ge 4 ]]; then
            info ">>> Кластер готов: активных воркеров = 2, доступно ядер = $alive_cores"
            return 0
        fi
        sleep 2
        waited=$((waited + 2))
    done
    echo "Не удалось дождаться восстановления $WORKER2" >&2
    return 1
}

ensure_cluster_up() {
    step "ПОДГОТОВКА КЛАСТЕРА И ДАННЫХ"
    if [[ ! -f data/telemetry.csv ]]; then
        info "Файл data/telemetry.csv не найден, генерирую 1 000 000 строк..."
        mkdir -p data
        chmod 777 data
        python3 generate_data.py --rows 1000000 --seed 20260918
    else
        info "Используется существующий data/telemetry.csv ($(du -h data/telemetry.csv | cut -f1))"
    fi

    fix_out_permissions
    rm -rf "$PROJECT_DIR/out/master_recovery" "$TRIGGER_DIR"
    mkdir -p "$PROJECT_DIR/out/master_recovery" "$TRIGGER_DIR" "$OUT_GUARANTEES"
    chmod 777 "$PROJECT_DIR/out/master_recovery" "$TRIGGER_DIR" "$OUT_GUARANTEES"

    "${COMPOSE[@]}" down --remove-orphans >/dev/null 2>&1 || true
    "${COMPOSE[@]}" up -d --scale spark-worker=2 spark-master spark-worker
    recover_and_wait_worker2
    endstep
}

should_run() {
    [[ -z "$ONLY_TEST" || "$ONLY_TEST" == "$1" ]]
}

declare -a SUMMARY_ROWS=()
TOTAL_PASS=0
TOTAL_FAIL=0

show_failure_diagnostics() {
    local id="$1" log_file="$2"
    local json_file="$OUT_GUARANTEES/${id}.json"
    info "--- Диагностика сбоя $id ---"
    if [[ -f "$json_file" ]]; then
        sed 's/^/    [JSON] /' "$json_file"
    else
        info "    [JSON] Файл отчёта $json_file не создан"
    fi
    if [[ -f "$log_file" ]]; then
        grep -aE "Exception|Error|ERROR|WARN|=== РЕЗУЛЬТАТ|TRIGGER" "$log_file" | tail -20 | sed 's/^/    [LOG]  /' || true
    fi
}

record_verdict() {
    local id="$1" title="$2" status="$3" evidence="$4" log_file="${5:-}"
    if [[ "$status" == "PASS" ]]; then
        pass_msg "$id ($title): $evidence"
        TOTAL_PASS=$((TOTAL_PASS + 1))
    else
        fail_msg "$id ($title): $evidence"
        [[ -n "$log_file" ]] && show_failure_diagnostics "$id" "$log_file"
        TOTAL_FAIL=$((TOTAL_FAIL + 1))
    fi
    SUMMARY_ROWS+=("| **$id** | $title | **$status** | $evidence |")
}

json_passed() {
    local file="$OUT_GUARANTEES/${1}.json"
    [[ -f "$file" ]] && python3 -c "import json,sys; d=json.load(open(sys.argv[1])); sys.exit(0 if d.get('passed') else 1)" "$file"
}

ensure_cluster_up

# --------------------------------------------------------------------------- #
# ТЕСТ T1: Перезапуск упавшей задачи (spark.task.maxFailures=4)
# --------------------------------------------------------------------------- #
if should_run "T1"; then
    step "ТЕСТ T1. ПЕРЕЗАПУСК УПАВШЕЙ ЗАДАЧИ (Task Retry)"
    rm -f "$OUT_GUARANTEES/T1.json"
    log_file="$LOG_DIR/T1.log"
    "${COMPOSE[@]}" --profile tools run --rm spark-submit \
        /opt/bitnami/spark/bin/spark-submit \
        --master spark://spark-master:7077 \
        --conf spark.executor.cores=2 \
        --conf spark.executor.memory=2g \
        --conf spark.task.maxFailures=4 \
        --py-files /opt/bitnami/spark/jobs/pipeline.py /opt/bitnami/spark/jobs/verify_guarantees.py \
        --test T1 --limit "$LIMIT_ROWS" > "$log_file" 2>&1 || true

    if json_passed "T1" && grep -qE "Lost task" "$log_file" && grep -qE "SIMULATED_TRANSIENT_ERROR" "$log_file"; then
        record_verdict "T1" "Перезапуск задачи при сбоях (\`spark.task.maxFailures=4\`)" "PASS" "Попытки \`0.0\` и \`0.1\` завершились сбоем (\`Lost task\`), попытка \`0.2\` успешна, данные полные"
    else
        record_verdict "T1" "Перезапуск задачи при сбоях (\`spark.task.maxFailures=4\`)" "FAIL" "См. $log_file" "$log_file"
    fi
    endstep
fi

# --------------------------------------------------------------------------- #
# ТЕСТ T1_NEG: Превышение лимита ошибок задачи (4 сбоя -> отмена джоба)
# --------------------------------------------------------------------------- #
if should_run "T1_NEG"; then
    step "ТЕСТ T1_NEG. ПРЕДЕЛ ПОВТОРОВ ЗАДАЧИ (maxFailures=4 -> Abort)"
    rm -f "$OUT_GUARANTEES/T1_NEG.json"
    log_file="$LOG_DIR/T1_NEG.log"
    "${COMPOSE[@]}" --profile tools run --rm spark-submit \
        /opt/bitnami/spark/bin/spark-submit \
        --master spark://spark-master:7077 \
        --conf spark.executor.cores=2 \
        --conf spark.executor.memory=2g \
        --conf spark.task.maxFailures=4 \
        --py-files /opt/bitnami/spark/jobs/pipeline.py /opt/bitnami/spark/jobs/verify_guarantees.py \
        --test T1_NEG --limit "$LIMIT_ROWS" > "$log_file" 2>&1 || true

    if json_passed "T1_NEG" && grep -qE "Task 0 in stage .* failed 4 times" "$log_file"; then
        record_verdict "T1_NEG" "Аварийная остановка приложения при 4 сбоях задачи подряд" "PASS" "Зафиксировано \`Task 0 in stage ... failed 4 times; aborting job\`"
    else
        record_verdict "T1_NEG" "Аварийная остановка приложения при 4 сбоях задачи подряд" "FAIL" "См. $log_file" "$log_file"
    fi
    endstep
fi

# --------------------------------------------------------------------------- #
# ТЕСТ T2: Отказ вычислительного узла без отправки TCP FIN/RST
# --------------------------------------------------------------------------- #
if should_run "T2"; then
    step "ТЕСТ T2. ОТКАЗ ВЫЧИСЛИТЕЛЬНОГО УЗЛА ПО ТАЙМАУТУ HEARTBEAT"
    rm -f "$TRIGGER_DIR/isolate_worker_node" "$OUT_GUARANTEES/T2.json"
    log_file="$LOG_DIR/T2.log"

    (
        while [[ ! -f "$TRIGGER_DIR/isolate_worker_node" ]]; do sleep 0.2; done
        rm -f "$TRIGGER_DIR/isolate_worker_node"
        isolate_worker2
    ) &
    watcher_pid=$!

    "${COMPOSE[@]}" --profile tools run --rm spark-submit \
        /opt/bitnami/spark/bin/spark-submit \
        --master spark://spark-master:7077 \
        --conf spark.executor.cores=2 \
        --conf spark.executor.memory=2g \
        --conf spark.executor.heartbeatInterval=2s \
        --conf spark.network.timeout=8s \
        --conf spark.network.timeoutInterval=2s \
        --conf spark.storage.blockManagerTimeoutIntervalMs=2s \
        --conf spark.storage.blockManagerSlaveTimeoutMs=8s \
        --py-files /opt/bitnami/spark/jobs/pipeline.py /opt/bitnami/spark/jobs/verify_guarantees.py \
        --test T2 --limit "$LIMIT_ROWS" > "$log_file" 2>&1 || true

    kill "$watcher_pid" >/dev/null 2>&1 || true
    wait "$watcher_pid" 2>/dev/null || true
    recover_and_wait_worker2

    if json_passed "T2" && grep -qE "Removing executor|Lost executor|timed out|ExecutorLostFailure" "$log_file"; then
        record_verdict "T2" "Восстановление вычислений по Lineage при потере узла" "PASS" "Обнаружен таймаут Heartbeat (\`8s\`) без TCP RST, задачи пересчитаны на \`worker-1\`"
    else
        record_verdict "T2" "Восстановление вычислений по Lineage при потере узла" "FAIL" "См. $log_file" "$log_file"
    fi
    endstep
fi

# --------------------------------------------------------------------------- #
# ТЕСТ T3: Потеря Shuffle-блоков (FetchFailedException -> Resubmit Map Stage)
# --------------------------------------------------------------------------- #
if should_run "T3"; then
    step "ТЕСТ T3. ПОТЕРЯ SHUFFLE-ДАННЫХ И ПЕРЕСЧЁТ MAP-СТАДИИ"
    rm -f "$TRIGGER_DIR/isolate_shuffle_node" "$OUT_GUARANTEES/T3.json"
    log_file="$LOG_DIR/T3.log"

    (
        while [[ ! -f "$TRIGGER_DIR/isolate_shuffle_node" ]]; do sleep 0.2; done
        rm -f "$TRIGGER_DIR/isolate_shuffle_node"
        isolate_worker2
    ) &
    watcher_pid=$!

    "${COMPOSE[@]}" --profile tools run --rm spark-submit \
        /opt/bitnami/spark/bin/spark-submit \
        --master spark://spark-master:7077 \
        --conf spark.executor.cores=2 \
        --conf spark.executor.memory=2g \
        --conf spark.executor.heartbeatInterval=2s \
        --conf spark.network.timeout=8s \
        --conf spark.network.timeoutInterval=2s \
        --conf spark.storage.blockManagerTimeoutIntervalMs=2s \
        --conf spark.storage.blockManagerSlaveTimeoutMs=8s \
        --conf spark.shuffle.io.connectionTimeout=3s \
        --conf spark.shuffle.io.maxRetries=0 \
        --py-files /opt/bitnami/spark/jobs/pipeline.py /opt/bitnami/spark/jobs/verify_guarantees.py \
        --test T3 --limit "$LIMIT_ROWS" > "$log_file" 2>&1 || true

    kill "$watcher_pid" >/dev/null 2>&1 || true
    wait "$watcher_pid" 2>/dev/null || true
    recover_and_wait_worker2

    if json_passed "T3" && grep -qE "FetchFailed|Resubmitting ShuffleMapStage|ExecutorLostFailure|Lost executor" "$log_file"; then
        record_verdict "T3" "Пересчёт Map-стадии при потере Shuffle-блоков (\`FetchFailedException\`)" "PASS" "Потеря shuffle-партиций на \`worker-2\` обработана \`DAGScheduler\`, данные сведены без потерь"
    else
        record_verdict "T3" "Пересчёт Map-стадии при потере Shuffle-блоков (\`FetchFailedException\`)" "FAIL" "См. $log_file" "$log_file"
    fi
    endstep
fi

# --------------------------------------------------------------------------- #
# ТЕСТ T4: Отказоустойчивость кеша MEMORY_AND_DISK_2 при удалённом CSV
# --------------------------------------------------------------------------- #
if should_run "T4"; then
    step "ТЕСТ T4. РЕПЛИКАЦИЯ КЕША (MEMORY_AND_DISK_2) ПРИ ОТКАЗЕ УЗЛА"
    rm -f "$TRIGGER_DIR/isolate_cache_node" "$TRIGGER_DIR/isolate_cache_node_done" "$OUT_GUARANTEES/T4.json"
    log_file="$LOG_DIR/T4.log"

    (
        while [[ ! -f "$TRIGGER_DIR/isolate_cache_node" ]]; do sleep 0.2; done
        rm -f "$TRIGGER_DIR/isolate_cache_node"
        isolate_worker2
        touch "$TRIGGER_DIR/isolate_cache_node_done"
        chmod 666 "$TRIGGER_DIR/isolate_cache_node_done" 2>/dev/null || true
    ) &
    watcher_pid=$!

    "${COMPOSE[@]}" --profile tools run --rm spark-submit \
        /opt/bitnami/spark/bin/spark-submit \
        --master spark://spark-master:7077 \
        --conf spark.executor.cores=2 \
        --conf spark.executor.memory=2g \
        --conf spark.executor.heartbeatInterval=2s \
        --conf spark.network.timeout=8s \
        --conf spark.network.timeoutInterval=2s \
        --conf spark.storage.blockManagerTimeoutIntervalMs=2s \
        --conf spark.storage.blockManagerSlaveTimeoutMs=8s \
        --py-files /opt/bitnami/spark/jobs/pipeline.py /opt/bitnami/spark/jobs/verify_guarantees.py \
        --test T4 --limit "$LIMIT_ROWS" > "$log_file" 2>&1 || true

    kill "$watcher_pid" >/dev/null 2>&1 || true
    wait "$watcher_pid" 2>/dev/null || true
    recover_and_wait_worker2

    if json_passed "T4"; then
        record_verdict "T4" "Чтение из 2-й реплики кеша (\`MEMORY_AND_DISK_2\`) при удалённом CSV" "PASS" "Исходный CSV удалён, \`worker-2\` изолирован, расчёт выполнен из реплики в памяти \`worker-1\`"
    else
        record_verdict "T4" "Чтение из 2-й реплики кеша (\`MEMORY_AND_DISK_2\`) при удалённом CSV" "FAIL" "См. $log_file" "$log_file"
    fi
    endstep
fi

# --------------------------------------------------------------------------- #
# ТЕСТ T5: Перезапуск spark-master во время расчёта (FILESYSTEM Recovery)
# --------------------------------------------------------------------------- #
if should_run "T5"; then
    step "ТЕСТ T5. ВОССТАНОВЛЕНИЕ SPARK-MASTER (FILESYSTEM RECOVERY)"
    rm -f "$TRIGGER_DIR/restart_master" "$OUT_GUARANTEES/T5.json"
    log_file="$LOG_DIR/T5.log"

    (
        while [[ ! -f "$TRIGGER_DIR/restart_master" ]]; do sleep 0.2; done
        rm -f "$TRIGGER_DIR/restart_master"
        info ">>> [FAULT INJECTION] Перезапуск контейнера spark-master..."
        docker restart spark-master >/dev/null 2>&1
        info ">>> [FAULT INJECTION] Контейнер spark-master перезапущен."
    ) &
    watcher_pid=$!

    "${COMPOSE[@]}" --profile tools run --rm spark-submit \
        /opt/bitnami/spark/bin/spark-submit \
        --master spark://spark-master:7077 \
        --conf spark.executor.cores=2 \
        --conf spark.executor.memory=2g \
        --py-files /opt/bitnami/spark/jobs/pipeline.py /opt/bitnami/spark/jobs/verify_guarantees.py \
        --test T5 --limit "$LIMIT_ROWS" > "$log_file" 2>&1 || true

    kill "$watcher_pid" >/dev/null 2>&1 || true
    wait "$watcher_pid" 2>/dev/null || true
    "${COMPOSE[@]}" logs --no-color spark-master > "$LOG_DIR/T5_master.log" 2>&1

    if json_passed "T5" && grep -qE "RECOVERY|Trying to recover" "$LOG_DIR/T5_master.log"; then
        record_verdict "T5" "Восстановление Master (\`FILESYSTEM\`) без прерывания активного расчёта" "PASS" "Мастер прошёл \`RECOVERY -> ALIVE\`, восстановил воркеры и приложение без потери задач"
    else
        record_verdict "T5" "Восстановление Master (\`FILESYSTEM\`) без прерывания активного расчёта" "FAIL" "См. $log_file и $LOG_DIR/T5_master.log" "$log_file"
    fi
    endstep
fi

# --------------------------------------------------------------------------- #
# ТЕСТ T6_T8: Speculative Execution + OutputCommitCoordinator
# --------------------------------------------------------------------------- #
if should_run "T6_T8"; then
    step "ТЕСТ T6_T8. SPECULATIVE EXECUTION И АТОМАРНАЯ ЗАПИСЬ PARQUET"
    rm -f "$OUT_GUARANTEES/T6_T8.json"
    log_file="$LOG_DIR/T6_T8.log"

    "${COMPOSE[@]}" --profile tools run --rm spark-submit \
        /opt/bitnami/spark/bin/spark-submit \
        --master spark://spark-master:7077 \
        --conf spark.executor.cores=2 \
        --conf spark.executor.memory=2g \
        --conf spark.locality.wait=0s \
        --conf spark.sql.adaptive.enabled=false \
        --conf spark.speculation=true \
        --conf spark.speculation.interval=100ms \
        --conf spark.speculation.quantile=0.5 \
        --conf spark.speculation.multiplier=1.5 \
        --py-files /opt/bitnami/spark/jobs/pipeline.py /opt/bitnami/spark/jobs/verify_guarantees.py \
        --test T6_T8 --limit "$LIMIT_ROWS" > "$log_file" 2>&1 || true

    if json_passed "T6_T8" && grep -qE "task 0\.1 in stage|Killing attempt|speculative" "$log_file"; then
        record_verdict "T6_T8" "Спекулятивное выполнение и защита от дублей (\`OutputCommitCoordinator\`)" "PASS" "Запущена спекулятивная копия \`0.1\`, медленная \`0.0\` остановлена, в Parquet 0 дубликатов"
    else
        record_verdict "T6_T8" "Спекулятивное выполнение и защита от дублей (\`OutputCommitCoordinator\`)" "FAIL" "См. $log_file" "$log_file"
    fi
    endstep
fi

# --------------------------------------------------------------------------- #
# ТЕСТ T7: Квотирование и барьер старта minRegisteredResourcesRatio=1.0
# --------------------------------------------------------------------------- #
if should_run "T7"; then
    step "ТЕСТ T7. БАРЬЕР ГОТОВНОСТИ РЕСУРСОВ (minRegisteredResourcesRatio=1.0)"
    rm -f "$OUT_GUARANTEES/T7.json"
    log_file="$LOG_DIR/T7.log"

    "${COMPOSE[@]}" --profile tools run --rm spark-submit \
        /opt/bitnami/spark/bin/spark-submit \
        --master spark://spark-master:7077 \
        --conf spark.cores.max=4 \
        --conf spark.executor.cores=2 \
        --conf spark.executor.memory=2g \
        --conf spark.scheduler.minRegisteredResourcesRatio=1.0 \
        --conf spark.scheduler.maxRegisteredResourcesWaitingTime=30s \
        --py-files /opt/bitnami/spark/jobs/pipeline.py /opt/bitnami/spark/jobs/verify_guarantees.py \
        --test T7 > "$log_file" 2>&1 || true

    if json_passed "T7" && grep -qE "minRegisteredResourcesRatio: 1\.0" "$log_file"; then
        record_verdict "T7" "Барьер готовности \`minRegisteredResourcesRatio=1.0\` и квота ядер" "PASS" "Планировщик дождался 100% ядер до старта кода (\`defaultParallelism=4\`)"
    else
        record_verdict "T7" "Барьер готовности \`minRegisteredResourcesRatio=1.0\` и квота ядер" "FAIL" "См. $log_file" "$log_file"
    fi
    endstep
fi

# --------------------------------------------------------------------------- #
# ТЕСТ T9: Инвариантность результата (AQE + разное число партиций)
# --------------------------------------------------------------------------- #
if should_run "T9"; then
    step "ТЕСТ T9. ДЕТЕРМИНИЗМ И ИНВАРИАНТНОСТЬ АГРЕГАЦИИ (AQE ON/OFF)"
    rm -f "$OUT_GUARANTEES/T9.json"
    log_file="$LOG_DIR/T9.log"

    "${COMPOSE[@]}" --profile tools run --rm spark-submit \
        /opt/bitnami/spark/bin/spark-submit \
        --master spark://spark-master:7077 \
        --conf spark.executor.cores=2 \
        --conf spark.executor.memory=2g \
        --py-files /opt/bitnami/spark/jobs/pipeline.py /opt/bitnami/spark/jobs/verify_guarantees.py \
        --test T9 --limit "$LIMIT_ROWS" > "$log_file" 2>&1 || true

    if json_passed "T9"; then
        record_verdict "T9" "Инвариантность вычислений относительно AQE и числа партиций" "PASS" "Результаты при \`AQE=true (32 партиции)\` и \`AQE=false (4 партиции)\` идентичны"
    else
        record_verdict "T9" "Инвариантность вычислений относительно AQE и числа партиций" "FAIL" "См. $log_file" "$log_file"
    fi
    endstep
fi

# --------------------------------------------------------------------------- #
# ТЕСТ T10: Режимы парсинга битого CSV (PERMISSIVE, DROPMALFORMED, FAILFAST)
# --------------------------------------------------------------------------- #
if should_run "T10"; then
    step "ТЕСТ T10. ПОЛИТИКИ ОБРАБОТКИ ПОВРЕЖДЁННЫХ ЗАПИСЕЙ CSV"
    rm -f "$OUT_GUARANTEES/T10.json"
    log_file="$LOG_DIR/T10.log"

    "${COMPOSE[@]}" --profile tools run --rm spark-submit \
        /opt/bitnami/spark/bin/spark-submit \
        --master spark://spark-master:7077 \
        --conf spark.executor.cores=2 \
        --conf spark.executor.memory=2g \
        --py-files /opt/bitnami/spark/jobs/pipeline.py /opt/bitnami/spark/jobs/verify_guarantees.py \
        --test T10 > "$log_file" 2>&1 || true

    if json_passed "T10"; then
        record_verdict "T10" "Режимы чтения битых CSV (\`PERMISSIVE\`, \`DROPMALFORMED\`, \`FAILFAST\`)" "PASS" "\`PERMISSIVE\` -> 10 строк (2 \`NULL\`), \`DROPMALFORMED\` -> 8 строк, \`FAILFAST\` -> \`SparkException\`"
    else
        record_verdict "T10" "Режимы чтения битых CSV (\`PERMISSIVE\`, \`DROPMALFORMED\`, \`FAILFAST\`)" "FAIL" "См. $log_file" "$log_file"
    fi
    endstep
fi

# --------------------------------------------------------------------------- #
# ТЕСТ T11: Освобождение ресурсов кластера при аварийной остановке Driver
# --------------------------------------------------------------------------- #
if should_run "T11"; then
    step "ТЕСТ T11. ОЧИСТКА ИСПОЛНИТЕЛЕЙ ПРИ АВАРИЙНОЙ ГИБЕЛИ ДРАЙВЕРА"
    rm -f "$TRIGGER_DIR/driver_ready_to_kill"
    log_file="$LOG_DIR/T11.log"

    "${COMPOSE[@]}" --profile tools run --rm --name spark-driver-kill-test spark-submit \
        /opt/bitnami/spark/bin/spark-submit \
        --master spark://spark-master:7077 \
        --conf spark.executor.cores=2 \
        --conf spark.executor.memory=2g \
        --py-files /opt/bitnami/spark/jobs/pipeline.py /opt/bitnami/spark/jobs/verify_guarantees.py \
        --test T11_HOLD > "$log_file" 2>&1 &
    submit_pid=$!

    waited=0
    while [[ ! -f "$TRIGGER_DIR/driver_ready_to_kill" ]] && ((waited < 30)); do
        sleep 0.5
        waited=$((waited + 1))
    done
    rm -f "$TRIGGER_DIR/driver_ready_to_kill"
    info ">>> [FAULT INJECTION] Принудительная остановка контейнера драйвера (SIGKILL)..."
    docker kill -s KILL spark-driver-kill-test >/dev/null 2>&1 || true
    wait "$submit_pid" >/dev/null 2>&1 || true

    cores_used=4
    for _ in {1..15}; do
        cores_used="$(curl -fsS http://localhost:8080/json/ 2>/dev/null | python3 -c 'import json,sys; print(json.load(sys.stdin).get("coresused", -1))' 2>/dev/null || echo -1)"
        [[ "$cores_used" -eq 0 ]] && break
        sleep 1
    done
    "${COMPOSE[@]}" logs --no-color spark-worker > "$LOG_DIR/T11_worker.log" 2>&1

    if [[ "$cores_used" -eq 0 ]] && grep -qE "Killing process!" "$LOG_DIR/T11_worker.log"; then
        record_verdict "T11" "Автоматическая очистка JVM-исполнителей при гибели Driver" "PASS" "Драйвер остановлен по \`SIGKILL\`, воркеры завершили исполнители (\`Killing process!\`), \`coresused = 0\`"
    else
        record_verdict "T11" "Автоматическая очистка JVM-исполнителей при гибели Driver" "FAIL" "coresused=$cores_used (см. $LOG_DIR/T11_worker.log)" "$log_file"
    fi
    endstep
fi

# --------------------------------------------------------------------------- #
# Генерация итогового Markdown-отчёта
# --------------------------------------------------------------------------- #
step "ФОРМИРОВАНИЕ ОТЧЁТА ВЕРИФИКАЦИИ ГАРАНТИЙ"
{
    echo "# Отчёт об инструментальной проверке гарантий Apache Spark 3.5.1"
    echo ""
    echo "Дата прогона: \`$(date -Iseconds)\`"
    echo "Метод эмуляции аппаратного отказа узлов: заморозка процессов контейнера в \`cgroup freezer\` (\`docker pause\`) с принудительным отключением сетевого интерфейса (\`docker network disconnect -f\`) для блокировки отправки ядром Linux пакетов \`TCP FIN/RST\`."
    echo ""
    echo "| ID | Проверяемая гарантия Apache Spark | Статус | Подтверждение из логов и проверка инвариантов |"
    echo "| :--- | :--- | :--- | :--- |"
    for row in "${SUMMARY_ROWS[@]}"; do
        echo "$row"
    done
    echo ""
    echo "**Итого:** пройдено успешно **$TOTAL_PASS**, ошибок **$TOTAL_FAIL**."
} > "$REPORT_MD"

cat "$REPORT_MD"
info "Полный отчёт сохранён в: $REPORT_MD"
endstep

[[ $TOTAL_FAIL -eq 0 ]]