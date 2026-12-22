#!/bin/bash

set -u

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
LOGS_DIR="$SCRIPT_DIR/logs"
LOG_FILE="$LOGS_DIR/deploy.log"
MAX_LOG_BYTES=$((5 * 1024 * 1024))
MAX_LOG_BACKUPS=3
MODE="${1:-}"
if [ $# -gt 0 ]; then
    shift
fi
PYTHON_BIN="$SCRIPT_DIR/.venv/bin/python3"

if [ ! -x "$PYTHON_BIN" ]; then
    PYTHON_BIN="python3"
fi

log_message() {
    echo "[$(date '+%Y-%m-%d %H:%M:%S')] $1" | tee -a "$LOG_FILE"
}

rotate_log_if_needed() {
    local file="$1"
    if [ -f "$file" ] && [ "$(stat -c%s "$file" 2>/dev/null || echo 0)" -ge "$MAX_LOG_BYTES" ]; then
        rm -f "$file.$MAX_LOG_BACKUPS" 2>/dev/null || true
        local i
        for ((i = MAX_LOG_BACKUPS - 1; i >= 1; i--)); do
            if [ -f "$file.$i" ]; then
                mv "$file.$i" "$file.$((i + 1))" 2>/dev/null || true
            fi
        done
        mv "$file" "$file.1" 2>/dev/null || true
        : > "$file"
    fi
}

check_docker() {
    if ! docker info >/dev/null 2>&1; then
        log_message "❌ Docker is not running"
        exit 1
    fi
}

print_logs_usage() {
    echo "Usage: $0 logs <service>"
    echo ""
    echo "Available log targets:"
    echo "  opcua      - OCF OPC UA Server (logs/opcua.log)"
    echo "  historian  - OCF Historian (logs/historian.log)"
    echo "  watcher    - ACP Watcher (logs/watcher.log)"
    echo "  console    - ACP Management Console (logs/console.log)"
    echo "  deploy     - Orchestration log (deploy.log)"
    echo "  all        - Tail all service logs in logs/*.log"
}

run_python_script() {
    local rel_path="$1"
    local log_name="$2"
    local open_terminal="$3"
    local title="$4"
    shift 4
    local full_path="$SCRIPT_DIR/$rel_path"

    # log_name vazio ou /dev/null -> descarta stdout/stderr (não cria arquivo de log)
    if [ -z "$log_name" ] || [ "$log_name" = "/dev/null" ]; then
        local log_path="/dev/null"
    else
        local log_path="$LOGS_DIR/$log_name"
        rotate_log_if_needed "$log_path"
    fi

    if [ ! -f "$full_path" ]; then
        log_message "⚠️ $rel_path not found"
        return 1
    fi

    if [ "$open_terminal" = true ]; then
        if command -v gnome-terminal >/dev/null 2>&1; then
            local cmd="cd \"$SCRIPT_DIR\" && \"$PYTHON_BIN\" -u \"$full_path\""
            if [ $# -gt 0 ]; then
                local arg
                for arg in "$@"; do
                    cmd+=" $(printf '%q' "$arg")"
                done
            fi
            if [ "$log_path" = "/dev/null" ]; then
                cmd+=" >/dev/null 2>&1; exec bash"
            else
                cmd+=" 2>&1 | tee -a \"$log_path\"; exec bash"
            fi
            gnome-terminal --title="$title" -- bash -c "$cmd" >/dev/null 2>&1 &
            return 0
        else
            log_message "⚠️ gnome-terminal not found; running $rel_path in background (log: logs/$log_name)"
        fi
    fi

    (
        cd "$SCRIPT_DIR" || exit 1
        nohup "$PYTHON_BIN" -u "$full_path" "$@" >>"$log_path" 2>&1 </dev/null &
    )
}

case "$MODE" in
    start)
        DEBUG_MODE=false
        DRY_RUN=false

        while [ $# -gt 0 ]; do
            case "$1" in
                --debug)
                    DEBUG_MODE=true
                    ;;
                --dry-run)
                    DRY_RUN=true
                    ;;
                *)
                    echo "❌ Unknown option for 'start': $1" >&2
                    echo "Usage: $0 start [--debug] [--dry-run]" >&2
                    exit 1
                    ;;
            esac
            shift
        done

        mkdir -p "$LOGS_DIR"
        rotate_log_if_needed "$LOG_FILE"
        log_message "🟢 Starting O-PAS + ACP environment..."
        check_docker

        # 1. Camada OCF: Servidor OPC UA sobe primeiro para o Node-RED conectar sem erro
        log_message "📡 Starting OPC UA Server..."
        run_python_script "OCF/opcua_server.py" "opcua.log" false "OCF - OPC UA Server"
        sleep 2

        # 2. Camada DCN: OpenPLC + Node-RED no Docker Swarm
        if [ -d "$SCRIPT_DIR/DCN/Infra" ]; then
            log_message "📦 Deploying Docker stack (dcn-ws)..."
            (
                cd "$SCRIPT_DIR/DCN/Infra" || exit 1
                docker stack deploy -c WeldingStation.yml dcn-ws
            ) || exit 1
        else
            log_message "❌ DCN/Infra directory not found"
            exit 1
        fi

        # 3. Camada de Campo: Welding Station simulada (Modbus TCP <-> OpenPLC)
        log_message "🏭 Starting Welding Station I/O Simulation..."
        run_python_script "Field/IO_Simulation.py" "/dev/null" false "Field - IO Simulation"

        # 4. Camada OCF: Historian (OPC UA -> SQLite)
        log_message "🗄️ Starting Historian..."
        run_python_script "OCF/historian.py" "historian.log" false "OCF - Historian"

        # 5. Camada ACP: Watcher determinístico -> AI Agent
        #    Dica: rode `./Simulation.sh start --dry-run` para vigiar sem chamar a LLM
        if [ "$DRY_RUN" = true ]; then
            log_message "👀 Starting ACP Watcher (DRY-RUN mode)..."
            run_python_script "ACP/watcher.py" "watcher.log" false "ACP - Watcher" "--dry-run"
        else
            log_message "🤖 Starting ACP Watcher (AI Agent active)..."
            run_python_script "ACP/watcher.py" "watcher.log" false "ACP - Watcher"
        fi

        # 6. Camada ACP: Interface Web de Gestão (Nível 3 MOM/APM, porta 8090)
        if [ "$DEBUG_MODE" = true ]; then
            log_message "🖥️ Starting ACP Management Console (debug terminal)..."
        else
            log_message "🖥️ Starting ACP Management Console..."
        fi
        run_python_script "ACP/console.py" "console.log" "$DEBUG_MODE" "ACP - Management Console"

        log_message "✅ All layers started!"
        log_message ">> Level 2 Local HMI (Node-RED): http://localhost:1881/dashboard/page1"
        log_message ">> Level 3 ACP Management Console: http://localhost:8090"
        log_message ">> Service logs: $LOGS_DIR (use './Simulation.sh logs <service>')"
        ;;

    stop)
        log_message "🔴 Stopping O-PAS + ACP environment..."

        # Envia SIGINT primeiro para o Historian fechar o estado atual como 'shutdown'
        log_message "🐍 Stopping Python services gracefully..."
        for script in "ACP/console.py" "ACP/watcher.py" "OCF/historian.py" "Field/IO_Simulation.py" "OCF/opcua_server.py"; do
            pkill -INT -f "$script" 2>/dev/null || true
        done
        sleep 2

        # Garante encerramento caso algum processo ainda esteja vivo
        for script in "ACP/console.py" "ACP/watcher.py" "OCF/historian.py" "Field/IO_Simulation.py" "OCF/opcua_server.py"; do
            pkill -f "$script" 2>/dev/null || true
        done

        log_message "📦 Removing Docker stack (dcn-ws)..."
        docker stack rm dcn-ws 2>/dev/null || true

        sleep 2
        log_message "✅ Done!"
        ;;

    status)
        echo "📊 O-PAS + ACP Status - $(date)"
        echo "=========================================="

        echo -e "\n📦 Docker Stack:"
        docker stack ls | grep -E "dcn-ws" || echo "  No active stack"
        docker service ls --filter name=dcn-ws 2>/dev/null || true

        echo -e "\n🐍 Python Services:"
        pgrep -af "opcua_server.py|IO_Simulation.py|historian.py|watcher.py|console.py" || echo "  No active scripts"

        echo -e "\n🧪 Active Faults:"
        if [ -f "$SCRIPT_DIR/Field/faults.json" ]; then
            cat "$SCRIPT_DIR/Field/faults.json"
            echo ""
        else
            echo "  None (normal operation)"
        fi

        echo -e "\n📂 Service Logs:"
        echo "  $LOGS_DIR (use '$0 logs <service>' to tail)"

        echo -e "\n📝 Last lines from deploy.log:"
        tail -5 "$LOG_FILE" 2>/dev/null || echo "  No log found"
        ;;

    logs)
        TARGET="${1:-}"
        if [ -z "$TARGET" ]; then
            print_logs_usage
            exit 0
        fi

        case "$TARGET" in
            opcua)     target_file="$LOGS_DIR/opcua.log" ;;
            historian) target_file="$LOGS_DIR/historian.log" ;;
            watcher)   target_file="$LOGS_DIR/watcher.log" ;;
            console)   target_file="$LOGS_DIR/console.log" ;;
            deploy)    target_file="$LOG_FILE" ;;
            all)
                shopt -s nullglob
                log_files=("$LOGS_DIR"/*.log)
                shopt -u nullglob
                if [ ${#log_files[@]} -eq 0 ]; then
                    echo "⚠️ No log files found in $LOGS_DIR. Start the simulation first with: $0 start" >&2
                    exit 1
                fi
                tail -n 20 -f "${log_files[@]}"
                exit 0
                ;;
            *)
                echo "❌ Unknown log target: $TARGET" >&2
                echo "" >&2
                print_logs_usage >&2
                exit 1
                ;;
        esac

        if [ ! -f "$target_file" ]; then
            echo "⚠️ Log file not found: $target_file" >&2
            echo "Start the simulation first with: $0 start" >&2
            exit 1
        fi

        tail -n 50 -f "$target_file"
        ;;

    *)
        echo "Usage: $0 {start [--debug] [--dry-run]|stop|status|logs [service]}"
        echo ""
        echo "Commands:"
        echo "  start             - Start all services in background (logs in logs/)"
        echo "  start --debug     - Same as start, but opens ACP Console in a gnome-terminal"
        echo "  start --dry-run   - Same as start, but Watcher runs without calling the LLM API"
        echo "  stop              - Stop all Python services and remove Docker stack"
        echo "  status            - Show Docker stack, Python services, active faults, and logs location"
        echo "  logs [service]    - Tail logs (opcua|historian|watcher|console|deploy|all)"
        exit 1
        ;;
esac
