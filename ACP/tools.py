"""
Ferramentas (Tools) da camada ACP (Advanced Computing Platform) para o AI Agent.

Em sistemas de agentes de IA, uma "tool" tem sempre DUAS partes:
  1. A função Python real — que consulta o sistema (OPC UA, SQLite, Docker, arquivos).
  2. O Schema JSON (TOOL_SCHEMAS) — o "cardápio" que enviamos à LLM explicando
     o nome da função, para que ela serve e quais parâmetros aceita.

A LLM NUNCA executa código diretamente no sistema OT: ela apenas *pede* para
chamar uma tool pelo nome + argumentos em JSON, e o nosso código Python
(`execute_tool`) valida, executa e devolve o resultado estruturado.

Teste direto sem LLM:
    ./.venv/bin/python ACP/tools.py
"""

import asyncio
import json
import re
import sqlite3
import statistics
import subprocess
import time
import xml.etree.ElementTree as ET
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from asyncua import Client

# ---------------------------------------------------------------------------
# Caminhos e constantes do sistema
# ---------------------------------------------------------------------------
PROJECT_ROOT = Path(__file__).resolve().parent.parent
DB_PATH = PROJECT_ROOT / "OCF" / "data" / "historian.db"
PLC_XML_PATH = PROJECT_ROOT / "DCN" / "Controller" / "plc.xml"
INCIDENTS_DIR = PROJECT_ROOT / "ACP" / "incidents"
WORK_ORDERS_DIR = PROJECT_ROOT / "ACP" / "work_orders"

DOCKER_STACK_NAME = "dcn-ws"

OPCUA_ENDPOINT = "opc.tcp://localhost:4840/OPCUA/SimulationServer"
NAMESPACE_URI = "urn:opas:welding-station"
DCN_ID = "DCN-WS"

ACTUATOR_TAGS = [
    "Conveyor",
    "Base_Up",
    "Base_Rotate",
    "Base_Down",
    "Shield_Down",
    "Shield_Up",
    "Burner",
]

SENSOR_TAGS = [
    "Piece_Pos_Sensor",
    "Base_Up_Sensor",
    "Base_Down_Sensor",
    "Shield_Down_Sensor",
    "Shield_Up_Sensor",
]

STATE_NAMES = {
    0: "WAITING_FOR_PIECE",
    1: "PREPARING_TO_WELD",
    2: "WELDING",
    3: "FINISHING_PROCESS",
    4: "RELEASING_PIECE",
}

# Pares (nome, coluna_atuador, coluna_sensor_fim_de_curso, estado_fsm) usados
# para medir o tempo de curso individual de cada atuador linear a partir da
# tabela `telemetry` (gravada on-change em milissegundos pelo Historian).
ACTUATOR_STROKES: list[tuple[str, str, str, int]] = [
    ("Base_Up -> Base_Up_Sensor", "base_up", "base_up_sensor", 1),
    ("Shield_Down -> Shield_Down_Sensor", "shield_down", "shield_down_sensor", 1),
    ("Shield_Up -> Shield_Up_Sensor", "shield_up", "shield_up_sensor", 3),
    ("Base_Down -> Base_Down_Sensor", "base_down", "base_down_sensor", 3),
]

# Janela recente (últimos N ciclos/cursos) para detectar degradação recente
# sem diluição na média global histórica.
RECENT_WINDOW = 3

# Gap máximo (s) entre linhas consecutivas de telemetria dentro da mesma sessão
# do Historian (heartbeat = 10 s). Gaps maiores indicam reinício de sessão.
SESSION_GAP_SEC = 30.0


def _now_utc_iso() -> str:
    """Retorna o relógio atual do servidor em ISO-8601 UTC (LLMs não têm relógio interno)."""
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _compute_last_telemetry_age_sec(conn: sqlite3.Connection, now_epoch: float) -> float | None:
    """Segundos decorridos desde a última amostra gravada na tabela `telemetry`."""
    row = conn.execute("SELECT MAX(ts_epoch) FROM telemetry;").fetchone()
    if row is None or row[0] is None:
        return None
    return round(max(0.0, now_epoch - float(row[0])), 1)


def _compute_actuator_timings(conn: sqlite3.Connection) -> list[dict[str, Any]]:
    """
    Calcula o tempo de curso individual (atuador ON -> sensor fim de curso ON)
    a partir da tabela `telemetry` do Historian.

    Permite distinguir se a lentidão ocorre em um único mecanismo (ex.: só o
    escudo) ou em todos os movimentos pneumáticos simultaneamente.
    """
    rows = conn.execute(
        """
        SELECT ts_epoch,
               base_up, base_up_sensor,
               shield_down, shield_down_sensor,
               shield_up, shield_up_sensor,
               base_down, base_down_sensor
          FROM telemetry
         ORDER BY id ASC;
        """
    ).fetchall()

    # Estado de rastreamento por par de curso
    open_start: dict[str, float | None] = {label: None for label, _, _, _ in ACTUATOR_STROKES}
    durations: dict[str, list[float]] = {label: [] for label, _, _, _ in ACTUATOR_STROKES}
    prev_epoch: float | None = None

    for row in rows:
        ts = float(row["ts_epoch"])
        # Se houve pausa longa (Historian parado e reiniciado), descarta cursos abertos
        if prev_epoch is not None and (ts - prev_epoch) > SESSION_GAP_SEC:
            for label in open_start:
                open_start[label] = None
        prev_epoch = ts

        for label, act_col, sens_col, _ in ACTUATOR_STROKES:
            act_val = int(row[act_col])
            sens_val = int(row[sens_col])
            started = open_start[label]

            if started is None:
                # Início de curso: atuador acionado e sensor de fim de curso ainda em 0
                if act_val == 1 and sens_val == 0:
                    open_start[label] = ts
            else:
                # IMPORTANTE: checar sensor==1 ANTES de act==0, porque o PLC
                # desliga o atuador no mesmo scan em que o sensor ativa!
                if sens_val == 1:
                    dt = round(ts - started, 2)
                    if dt > 0:
                        durations[label].append(dt)
                    open_start[label] = None
                elif act_val == 0:
                    # Comando abortado antes de atingir fim de curso
                    open_start[label] = None

    results: list[dict[str, Any]] = []
    for label, _, _, state_code in ACTUATOR_STROKES:
        vals = durations[label]
        if not vals:
            continue
        baseline = round(statistics.median(vals), 2)
        recent_vals = vals[-RECENT_WINDOW:]
        recent = round(statistics.median(recent_vals), 2)
        delta_pct = round(((recent - baseline) / baseline) * 100.0, 1) if baseline > 0 else 0.0
        results.append(
            {
                "stroke": label,
                "state": state_code,
                "samples": len(vals),
                "baseline_median_sec": baseline,
                "recent_median_sec": recent,
                "recent_values_sec": recent_vals,
                "delta_pct": delta_pct,
                "min_sec": round(min(vals), 2),
                "max_sec": round(max(vals), 2),
            }
        )
    return results


# ---------------------------------------------------------------------------
# Tool 1: Leitura ao vivo do servidor OPC UA
# ---------------------------------------------------------------------------
async def _fetch_opcua_snapshot() -> dict[str, Any]:
    """Conecta no servidor OPC UA, lê todas as 13 tags em lote e desconecta."""
    all_tags = ["Machine_State", *ACTUATOR_TAGS, *SENSOR_TAGS]
    t0 = time.perf_counter()

    # Timeout curto (3 s) para a tool não travar o agente se o servidor estiver fora
    async with Client(url=OPCUA_ENDPOINT, timeout=3) as client:
        ns_idx = await client.get_namespace_index(NAMESPACE_URI)
        nodes = [client.get_node(f"ns={ns_idx};s={DCN_ID}/{tag}") for tag in all_tags]
        values = await client.read_values(nodes)

    latency_ms = round((time.perf_counter() - t0) * 1000.0, 1)
    data = dict(zip(all_tags, values))
    state_code = int(data["Machine_State"])

    return {
        "server_time_utc": _now_utc_iso(),
        "endpoint": OPCUA_ENDPOINT,
        "latency_ms": latency_ms,
        "dcn_id": DCN_ID,
        "machine_state": state_code,
        "machine_state_name": STATE_NAMES.get(state_code, f"UNKNOWN_{state_code}"),
        "actuators": {tag: bool(data[tag]) for tag in ACTUATOR_TAGS},
        "sensors": {tag: bool(data[tag]) for tag in SENSOR_TAGS},
    }


def get_live_machine_state() -> dict[str, Any]:
    """Lê o estado atual em tempo real da Welding Station via OPC UA."""
    try:
        return asyncio.run(_fetch_opcua_snapshot())
    except Exception as exc:
        # Em vez de deixar a exceção quebrar o agente, devolvemos um erro
        # estruturado — isso é uma evidência útil pro diagnóstico (ex.: OCF offline).
        return {
            "server_time_utc": _now_utc_iso(),
            "error": "Failed to read OPC UA server",
            "endpoint": OPCUA_ENDPOINT,
            "details": str(exc),
        }


# ---------------------------------------------------------------------------
# Tool 2: Estatísticas históricas por estado + tempos por atuador (Historian)
# ---------------------------------------------------------------------------
def _open_historian_readonly() -> sqlite3.Connection:
    """Abre o SQLite em modo somente-leitura (segurança: agente não altera histórico)."""
    if not DB_PATH.exists():
        raise FileNotFoundError(f"Historian database not found at {DB_PATH}")
    # mode=ro garante a nível de SQLite que nenhuma query aqui consegue escrever
    conn = sqlite3.connect(f"file:{DB_PATH}?mode=ro", uri=True)
    conn.row_factory = sqlite3.Row  # Permite acessar colunas por nome (row["avg_sec"])
    return conn


def _has_close_reason_column(conn: sqlite3.Connection) -> bool:
    """Verifica se o banco já possui a coluna `close_reason` (retrocompatibilidade)."""
    cols = {row[1] for row in conn.execute("PRAGMA table_info(state_cycles);").fetchall()}
    return "close_reason" in cols


def get_state_statistics() -> dict[str, Any]:
    """
    Retorna estatísticas robustas (mediana de linha de base, mediana recente dos
    últimos ciclos, desvio percentual, média, mín/máx) de cada estado da FSM,
    além dos tempos de curso individuais de cada atuador linear.
    """
    try:
        conn = _open_historian_readonly()
    except Exception as exc:
        return {"error": str(exc)}

    try:
        now_epoch = time.time()
        has_reason = _has_close_reason_column(conn)
        total_telemetry = conn.execute("SELECT COUNT(*) FROM telemetry;").fetchone()[0]
        total_cycles = conn.execute(
            "SELECT COUNT(DISTINCT cycle_id) FROM state_cycles;"
        ).fetchone()[0]
        last_telemetry_age = _compute_last_telemetry_age_sec(conn, now_epoch)

        reason_filter = (
            "AND (close_reason IS NULL OR close_reason = 'transition')"
            if has_reason
            else ""
        )
        excluded_partial = (
            conn.execute(
                """
                SELECT COUNT(*)
                  FROM state_cycles
                 WHERE close_reason IN ('shutdown', 'partial_startup');
                """
            ).fetchone()[0]
            if has_reason
            else 0
        )

        # Buscamos todas as durações limpas em ordem cronológica para calcular
        # tanto a mediana global (imune a outliers como travamentos) quanto a
        # mediana da janela recente (últimos 3 ciclos).
        raw_rows = conn.execute(
            f"""
            SELECT state, state_name, duration_sec
              FROM state_cycles
             WHERE duration_sec IS NOT NULL
               {reason_filter}
             ORDER BY id ASC;
            """
        ).fetchall()

        grouped: dict[int, tuple[str, list[float]]] = {}
        for r in raw_rows:
            st = int(r["state"])
            st_name = str(r["state_name"])
            if st not in grouped:
                grouped[st] = (st_name, [])
            grouped[st][1].append(float(r["duration_sec"]))

        per_state: list[dict[str, Any]] = []
        for st in sorted(grouped.keys()):
            st_name, vals = grouped[st]
            baseline_med = round(statistics.median(vals), 2)
            recent_vals = [round(v, 2) for v in vals[-RECENT_WINDOW:]]
            recent_med = round(statistics.median(recent_vals), 2)
            delta_pct = (
                round(((recent_med - baseline_med) / baseline_med) * 100.0, 1)
                if baseline_med > 0
                else 0.0
            )
            per_state.append(
                {
                    "state": st,
                    "state_name": st_name,
                    "samples": len(vals),
                    "baseline_median_sec": baseline_med,
                    "recent_median_sec": recent_med,
                    "recent_values_sec": recent_vals,
                    "delta_pct": delta_pct,
                    "avg_sec": round(sum(vals) / len(vals), 2),
                    "min_sec": round(min(vals), 2),
                    "max_sec": round(max(vals), 2),
                }
            )

        baseline_cycle = round(sum(s["baseline_median_sec"] for s in per_state), 2) if per_state else 0.0
        recent_cycle = round(sum(s["recent_median_sec"] for s in per_state), 2) if per_state else 0.0
        baseline_tph = round(3600.0 / baseline_cycle, 1) if baseline_cycle > 0 else 0.0
        recent_tph = round(3600.0 / recent_cycle, 1) if recent_cycle > 0 else 0.0

        actuator_timings = _compute_actuator_timings(conn)

        return {
            "server_time_utc": _now_utc_iso(),
            "last_telemetry_age_sec": last_telemetry_age,
            "total_telemetry_rows": total_telemetry,
            "total_cycles_recorded": total_cycles,
            "excluded_partial_or_shutdown_states": excluded_partial,
            "recent_window_size": RECENT_WINDOW,
            "baseline_full_cycle_sec": baseline_cycle,
            "baseline_throughput_pieces_per_hour": baseline_tph,
            "recent_full_cycle_sec": recent_cycle,
            "recent_throughput_pieces_per_hour": recent_tph,
            "states": per_state,
            "actuator_timings": actuator_timings,
        }
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# Tool 3: Transições recentes e estado atualmente em andamento
# ---------------------------------------------------------------------------
def get_recent_cycles(limit: int = 10) -> dict[str, Any]:
    """Retorna as últimas transições de estado, incluindo frescor dos dados e estado aberto."""
    # Mini-guardrail: evita que a LLM peça 100.000 linhas e estoure o contexto
    safe_limit = max(1, min(int(limit), 50))

    try:
        conn = _open_historian_readonly()
    except Exception as exc:
        return {"error": str(exc)}

    try:
        has_reason = _has_close_reason_column(conn)
        reason_col = ", close_reason" if has_reason else ""

        rows = conn.execute(
            f"""
            SELECT id, cycle_id, state, state_name,
                   started_at, started_epoch, ended_at, duration_sec{reason_col}
              FROM state_cycles
             ORDER BY id DESC
             LIMIT ?;
            """,
            (safe_limit,),
        ).fetchall()

        now_epoch = time.time()
        last_telemetry_age = _compute_last_telemetry_age_sec(conn, now_epoch)
        transitions = []
        has_open_state = False

        # Reverte para apresentar em ordem cronológica (mais antigo -> mais recente)
        for row in reversed(rows):
            item: dict[str, Any] = {
                "cycle_id": row["cycle_id"],
                "state": row["state"],
                "state_name": row["state_name"],
                "started_at": row["started_at"],
                "ended_at": row["ended_at"],
                "duration_sec": row["duration_sec"],
            }
            if has_reason and row["close_reason"] is not None:
                item["close_reason"] = row["close_reason"]

            # Se ended_at é None, a máquina AINDA está neste estado — calculamos
            # quanto tempo já se passou para detectar travamentos imediatamente!
            if row["ended_at"] is None:
                has_open_state = True
                item["status"] = "IN_PROGRESS"
                item["elapsed_sec"] = round(now_epoch - row["started_epoch"], 2)
            else:
                item["status"] = "COMPLETED"
            transitions.append(item)

        # Calcula há quantos segundos ocorreu a última transição registrada
        last_event_age_sec: float | None = None
        if rows:
            newest = rows[0]
            if newest["ended_at"] is None:
                last_event_age_sec = round(max(0.0, now_epoch - float(newest["started_epoch"])), 1)
            elif newest["duration_sec"] is not None:
                last_end_epoch = float(newest["started_epoch"]) + float(newest["duration_sec"])
                last_event_age_sec = round(max(0.0, now_epoch - last_end_epoch), 1)

        return {
            "server_time_utc": _now_utc_iso(),
            "last_telemetry_age_sec": last_telemetry_age,
            "last_event_age_sec": last_event_age_sec,
            "has_open_state": has_open_state,
            "returned_count": len(transitions),
            "transitions": transitions,
        }
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# Tool 4: Leitura limpa da lógica do PLC (DCN/Controller/plc.xml -> ST + variáveis)
# ---------------------------------------------------------------------------
def read_plc_logic() -> dict[str, Any]:
    """
    Extrai o código Structured Text (IEC 61131-3) e o mapa de variáveis do
    arquivo DCN/Controller/plc.xml.

    Boa prática de IA (Context Hygiene): em vez de jogar o XML bruto cheio de
    tags de metadados no prompt, extraímos só o que importa — economiza tokens
    e melhora o raciocínio do modelo.
    """
    if not PLC_XML_PATH.exists():
        return {"error": f"PLC file not found at {PLC_XML_PATH}"}

    try:
        tree = ET.parse(PLC_XML_PATH)
        root = tree.getroot()
        ns = {
            "plc": "http://www.plcopen.org/xml/tc6_0201",
            "xhtml": "http://www.w3.org/1999/xhtml",
        }

        pou = root.find(".//plc:pou", ns)
        pou_name = pou.attrib.get("name", "unknown") if pou is not None else "unknown"

        variables = []
        for var in root.findall(".//plc:pou/plc:interface//plc:variable", ns):
            type_elem = var.find("plc:type", ns)
            var_type = "UNKNOWN"
            if type_elem is not None and len(type_elem) > 0:
                child = type_elem[0]
                tag = child.tag.split("}")[-1]
                var_type = child.attrib.get("name", tag) if tag == "derived" else tag

            variables.append(
                {
                    "name": var.attrib.get("name"),
                    "address": var.attrib.get("address", "internal"),
                    "type": var_type,
                }
            )

        st_elem = root.find(".//plc:pou/plc:body/plc:ST/xhtml:p", ns)
        st_code = (st_elem.text or "").strip() if st_elem is not None else ""

        task_elem = root.find(".//plc:task", ns)
        scan_interval = task_elem.attrib.get("interval", "unknown") if task_elem is not None else "unknown"

        return {
            "program_name": pou_name,
            "scan_interval": scan_interval,
            "variables": variables,
            "structured_text_code": st_code,
        }
    except Exception as exc:
        return {"error": f"Failed to parse {PLC_XML_PATH.name}: {exc}"}


# ---------------------------------------------------------------------------
# Tool 5: Saúde e logs dos serviços do DCN no Docker Swarm (somente leitura)
# ---------------------------------------------------------------------------
def _run_docker_cmd(args: list[str], timeout: float = 5.0) -> subprocess.CompletedProcess:
    """Executa um subcomando `docker` com lista fixa de argumentos (sem shell=True)."""
    return subprocess.run(
        ["docker", *args],
        capture_output=True,
        text=True,
        timeout=timeout,
        check=False,
    )


def get_docker_status(tail_logs: int = 12) -> dict[str, Any]:
    """
    Inspeciona os serviços da stack `dcn-ws` no Docker Swarm (OpenPLC e Node-RED):
    réplicas ativas, imagem em execução, histórico recente de tarefas/restarts,
    estado do container em tempo real (running/paused/exited) e as últimas
    linhas de log de cada serviço.
    """
    # Guardrail de contexto: limita linhas de log para não estourar tokens
    safe_tail = max(0, min(int(tail_logs), 30))

    try:
        ls_proc = _run_docker_cmd(
            [
                "service",
                "ls",
                "--filter",
                f"label=com.docker.stack.namespace={DOCKER_STACK_NAME}",
                "--format",
                "{{json .}}",
            ]
        )
    except FileNotFoundError:
        return {"server_time_utc": _now_utc_iso(), "error": "'docker' CLI not found on host."}
    except subprocess.TimeoutExpired:
        return {"server_time_utc": _now_utc_iso(), "error": "Timeout querying Docker Swarm."}

    if ls_proc.returncode != 0:
        return {
            "server_time_utc": _now_utc_iso(),
            "error": "Failed to query Docker Swarm",
            "stderr": ls_proc.stderr.strip(),
        }

    raw_lines = [line for line in ls_proc.stdout.splitlines() if line.strip()]
    if not raw_lines:
        return {
            "server_time_utc": _now_utc_iso(),
            "stack": DOCKER_STACK_NAME,
            "status": "NOT_DEPLOYED",
            "running": False,
            "active_services_count": 0,
            "services": [],
            "note": "No DCN stack services (OpenPLC/Node-RED) are currently deployed or running in Docker Swarm.",
        }

    services_info: list[dict[str, Any]] = []
    for line in raw_lines:
        svc = json.loads(line)
        svc_name = svc.get("Name", "")

        # Histórico das 5 últimas tarefas (expõe crashes, restarts e rolling updates!)
        ps_proc = _run_docker_cmd(
            ["service", "ps", svc_name, "--no-trunc", "--format", "{{json .}}"]
        )
        tasks = []
        if ps_proc.returncode == 0:
            for tline in ps_proc.stdout.splitlines()[:5]:
                if not tline.strip():
                    continue
                t = json.loads(tline)
                tasks.append(
                    {
                        "name": t.get("Name"),
                        "image": t.get("Image"),
                        "desired_state": t.get("DesiredState"),
                        "current_state": t.get("CurrentState"),
                        "error": t.get("Error") or None,
                    }
                )

        # Estado do(s) container(es) ativo(s) da task do serviço
        # docker ps -a --filter label=com.docker.swarm.service.name=<svc_name> --format "{{json .}}"
        containers: list[dict[str, Any]] = []
        container_state = "unknown"
        container_status = ""
        try:
            ct_proc = _run_docker_cmd(
                [
                    "ps",
                    "-a",
                    "--filter",
                    f"label=com.docker.swarm.service.name={svc_name}",
                    "--format",
                    "{{json .}}",
                ]
            )
            if ct_proc.returncode == 0:
                for cline in ct_proc.stdout.splitlines():
                    if not cline.strip():
                        continue
                    c = json.loads(cline)
                    containers.append(
                        {
                            "id": c.get("ID"),
                            "state": c.get("State"),
                            "status": c.get("Status"),
                        }
                    )
        except Exception:
            # Se falhar ao consultar containers, segue sem essa info
            pass

        # Determina container_state e container_status do primeiro/container ativo
        if containers:
            first = containers[0]
            container_state = (first.get("state") or "unknown").lower()
            container_status = first.get("status") or ""

        # Últimas linhas de log do serviço (Node-RED / OpenPLC)
        logs: list[str] = []
        if safe_tail > 0:
            log_proc = _run_docker_cmd(
                ["service", "logs", "--tail", str(safe_tail), "--no-trunc", svc_name]
            )
            combined = (log_proc.stdout + "\n" + log_proc.stderr).strip()
            if combined:
                logs = [ln[-220:] for ln in combined.splitlines()[-safe_tail:]]

        # Healthy: replicas ok E container running
        replicas_str = svc.get("Replicas", "0/0")
        replicas_ok = False
        if "/" in replicas_str:
            try:
                current, desired = replicas_str.split("/")
                replicas_ok = int(current) >= int(desired) and int(desired) > 0
            except ValueError:
                pass
        healthy = replicas_ok and container_state == "running"

        services_info.append(
            {
                "name": svc_name,
                "image": svc.get("Image"),
                "replicas": svc.get("Replicas"),
                "ports": svc.get("Ports"),
                "recent_tasks": tasks,
                "recent_logs": logs,
                "containers": containers[:3],  # up to 3 most recent
                "container_state": container_state,  # "running", "paused", "exited", "unknown"
                "container_status": container_status,  # e.g. "Up 2 minutes (Paused)"
                "healthy": healthy,  # convenience flag for UIs/agents
            }
        )

    return {
        "server_time_utc": _now_utc_iso(),
        "stack": DOCKER_STACK_NAME,
        "status": "DEPLOYED",
        "running": True,
        "active_services_count": len(services_info),
        "services": services_info,
    }


# ---------------------------------------------------------------------------
# Tool 6: Memória Episódica — Incidentes recentes salvos em ACP/incidents/
# ---------------------------------------------------------------------------
def _parse_incident_markdown(path: Path) -> dict[str, Any]:
    """Extrai cabeçalho e resumo de um relatório `.md` de incidente sem inflar contexto."""
    text = path.read_text(encoding="utf-8", errors="replace")

    # Aceita tanto cabeçalhos antigos em português quanto cabeçalhos em inglês
    kind_match = re.search(
        r"^#\s*(?:Relatório de Incidente|Incident Report)\s*[—-]\s*(.+)$",
        text,
        re.MULTILINE,
    )
    asset_match = re.search(
        r"-\s*\*\*(?:Asset|Ativo|DCN):\*\*\s*`?([^`\n]+?)`?\s*$",
        text,
        re.MULTILINE,
    )
    ts_match = re.search(
        r"-\s*\*\*(?:Data/Hora|Timestamp):\*\*\s*(.+)$",
        text,
        re.MULTILINE,
    )
    trigger_match = re.search(
        r"-\s*\*\*(?:Gatilho Determinístico|Deterministic Trigger):\*\*\s*(.+)$",
        text,
        re.MULTILINE,
    )
    incident_id_match = re.search(
        r"\*\*Incident ID:\*\*\s*`?([^`\n]+?)`?\s*$",
        text,
        re.MULTILINE,
    )

    # Tenta capturar a seção "### Resumo"/"### Summary"; senão usa o início do corpo
    summary_text = ""
    resumo_match = re.search(
        r"###\s*(?:Resumo|Summary)\s*\n+(.+?)(?:\n###|\Z)",
        text,
        re.DOTALL,
    )
    if resumo_match:
        summary_text = resumo_match.group(1).strip()
    else:
        inline_resumo = re.search(
            r"\*\*(?:Resumo|Summary):\*\*\s*(.+)$",
            text,
            re.MULTILINE,
        )
        if inline_resumo:
            summary_text = inline_resumo.group(1).strip()
        else:
            body = text.split("---", 1)[-1].strip()
            summary_text = body[:450] + ("..." if len(body) > 450 else "")

    return {
        "file": path.name,
        "dcn_id": asset_match.group(1).strip() if asset_match else DCN_ID,
        "kind": kind_match.group(1).strip() if kind_match else "unknown",
        "timestamp": ts_match.group(1).strip() if ts_match else "unknown",
        "trigger": trigger_match.group(1).strip() if trigger_match else "unknown",
        "incident_id": (
            incident_id_match.group(1).strip()
            if incident_id_match
            else f"incident-{path.stem}"
        ),
        "summary": summary_text,
    }


def get_recent_incidents(limit: int = 5) -> dict[str, Any]:
    """
    Lê os relatórios de incidentes mais recentes em `ACP/incidents/` (memória
    episódica). Permite correlacionar alertas atuais com falhas passadas e
    identificar problemas recorrentes.
    """
    safe_limit = max(1, min(int(limit), 15))

    if not INCIDENTS_DIR.exists():
        return {"server_time_utc": _now_utc_iso(), "total_incidents_stored": 0, "incidents": []}

    files = sorted(INCIDENTS_DIR.glob("*.md"))
    selected = files[-safe_limit:]

    return {
        "server_time_utc": _now_utc_iso(),
        "total_incidents_stored": len(files),
        "returned_count": len(selected),
        "incidents": [_parse_incident_markdown(f) for f in selected],
    }


# ---------------------------------------------------------------------------
# Tool 7: Ordens de Serviço abertas/em andamento em ACP/work_orders/
# ---------------------------------------------------------------------------
def get_open_work_orders(limit: int = 10) -> dict[str, Any]:
    """
    Lista Ordens de Serviço (Work Orders) atualmente ativas (`OPEN` ou `ACKNOWLEDGED`)
    em `ACP/work_orders/`, mais recentes primeiro, de forma compacta (Context Hygiene).

    Permite ao agente verificar se já existe uma WO cobrindo o mesmo componente/falha
    antes de decidir abrir um novo ticket autonomamente.
    """
    safe_limit = max(1, min(int(limit), 30))

    if not WORK_ORDERS_DIR.exists():
        return {
            "server_time_utc": _now_utc_iso(),
            "total_work_orders_stored": 0,
            "open_count": 0,
            "returned_count": 0,
            "work_orders": [],
        }

    files = sorted(WORK_ORDERS_DIR.glob("*.json"), reverse=True)
    active_orders: list[dict[str, Any]] = []

    for path in files:
        try:
            payload = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            continue
        if not isinstance(payload, dict):
            continue

        status = str(payload.get("status", "OPEN")).strip().upper()
        if status not in ("OPEN", "ACKNOWLEDGED"):
            continue

        conf_raw = payload.get("confidence")
        conf_level = (
            str(conf_raw.get("level", "UNKNOWN"))
            if isinstance(conf_raw, dict)
            else str(conf_raw or "UNKNOWN")
        )
        summary = str(payload.get("diagnosis_summary", "")).strip()
        if len(summary) > 320:
            summary = summary[:317] + "..."

        active_orders.append(
            {
                "ticket_id": payload.get("ticket_id"),
                "status": status,
                "created_at_utc": payload.get("created_at_utc"),
                "created_by": payload.get("created_by"),
                "dcn_id": payload.get("dcn_id", DCN_ID),
                "severity": payload.get("severity"),
                "component": payload.get("component"),
                "title": payload.get("title"),
                "confidence": conf_level,
                "diagnosis_summary": summary,
            }
        )

    selected = active_orders[:safe_limit]
    return {
        "server_time_utc": _now_utc_iso(),
        "total_work_orders_stored": len(files),
        "open_count": len(active_orders),
        "returned_count": len(selected),
        "work_orders": selected,
    }


# ---------------------------------------------------------------------------
# Contratos JSON (Schemas OpenAI-compatible) + Dispatcher
# ---------------------------------------------------------------------------
# Esta lista é enviada no parâmetro `tools=` da chamada à API da Upstage/OpenAI.
# Repare como as descrições são claras: a qualidade da descrição guia diretamente
# QUANDO e COMO a LLM escolhe chamar cada ferramenta!
TOOL_SCHEMAS: list[dict[str, Any]] = [
    {
        "type": "function",
        "function": {
            "name": "get_live_machine_state",
            "description": (
                "Reads the real-time Welding Station snapshot via OPC UA: current FSM "
                "state (Machine_State) and boolean values for all 7 actuators and 5 sensors. "
                "Use to inspect the current live state of the station."
            ),
            "parameters": {
                "type": "object",
                "properties": {},
                "required": [],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "get_state_statistics",
            "description": (
                "Queries the SQLite Historian and returns: (1) per-state FSM statistics "
                "including historical median (baseline_median_sec), recent 3-cycle median "
                "(recent_median_sec), percentage drift (delta_pct), avg/min/max, and "
                "baseline vs. recent throughput; and (2) `actuator_timings` with individual "
                "stroke durations for each linear actuator (Base_Up, Shield_Down, Shield_Up, "
                "Base_Down). Use for baselines, bottlenecks, and isolating local vs. shared degradation."
            ),
            "parameters": {
                "type": "object",
                "properties": {},
                "required": [],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "get_recent_cycles",
            "description": (
                "Queries the SQLite Historian and returns the most recent FSM state "
                "transitions in chronological order, including server clock (`server_time_utc`), "
                "telemetry/event freshness (`last_telemetry_age_sec`, `last_event_age_sec`), "
                "whether a state is currently open (`has_open_state`), and how many seconds "
                "(`elapsed_sec`) it has been active. Use to detect stalls, staleness, or slow cycles."
            ),
            "parameters": {
                "type": "object",
                "properties": {
                    "limit": {
                        "type": "integer",
                        "description": "Number of recent transitions to return (1 to 50, default 10).",
                        "default": 10,
                    }
                },
                "required": [],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "read_plc_logic",
            "description": (
                "Reads the IEC 61131-3 Structured Text control logic and variable/address "
                "table from OpenPLC (`DCN/Controller/plc.xml`). Use to verify which sensors "
                "and conditions drive each FSM transition and actuator."
            ),
            "parameters": {
                "type": "object",
                "properties": {},
                "required": [],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "get_docker_status",
            "description": (
                "Inspects the DCN Docker Swarm stack (`dcn-ws`: OpenPLC and Node-RED), "
                "returning whether the stack is active (`running`), replicas, image/version, "
                "recent task/restart history, and tail logs per service. Use to verify DCN "
                "container health or investigate container crashes."
            ),
            "parameters": {
                "type": "object",
                "properties": {
                    "tail_logs": {
                        "type": "integer",
                        "description": "Number of tail log lines per service (0 to 30, default 12).",
                        "default": 12,
                    }
                },
                "required": [],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "get_recent_incidents",
            "description": (
                "Queries episodic memory of past incidents diagnosed by the Watcher/Agent "
                "in `ACP/incidents/`, returning timestamp, deterministic trigger, and summary. "
                "Use to correlate current alerts with recurring or prior events."
            ),
            "parameters": {
                "type": "object",
                "properties": {
                    "limit": {
                        "type": "integer",
                        "description": "Number of most recent incidents to return (1 to 15, default 5).",
                        "default": 5,
                    }
                },
                "required": [],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "get_open_work_orders",
            "description": (
                "Lists currently active maintenance work orders (status `OPEN` or "
                "`ACKNOWLEDGED`) in `ACP/work_orders/`, newest first, with ticket_id, "
                "status, timestamp, severity, component, title, confidence, and summary. "
                "Always call this before deciding whether to open a new maintenance ticket "
                "so you can avoid creating duplicates for an already-tracked issue."
            ),
            "parameters": {
                "type": "object",
                "properties": {
                    "limit": {
                        "type": "integer",
                        "description": "Maximum number of active work orders to return (1 to 30, default 10).",
                        "default": 10,
                    }
                },
                "required": [],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "search_knowledge_base",
            "description": (
                "Hybrid search (BM25 + fastembed vector + RRF) over ACP knowledge base. "
                "Use for: technical procedures (LOTO, troubleshooting), ISA-18.2 alarm policies, "
                "manuals/playbooks, past incident correlation, work order history. "
                "Scope options: 'all' (default), 'docs' (manuals: 01_manual, 02_playbook, "
                "03_seguranca_loto, 04_alarmes), 'incidents' (past incident reports), "
                "'work_orders' (past WOs). Returns citations [fonte: arquivo#seção]."
            ),
            "parameters": {
                "type": "object",
                "properties": {
                    "query": {
                        "type": "string",
                        "description": "Search query (technical terms, Portuguese questions, tags like Base_Up_Sensor, T_Weld, ISA-18.2)."
                    },
                    "scope": {
                        "type": "string",
                        "enum": ["all", "docs", "incidents", "work_orders"],
                        "description": "Search scope: 'all' (default), 'docs', 'incidents', 'work_orders'.",
                        "default": "all"
                    },
                    "top_k": {
                        "type": "integer",
                        "description": "Number of results (1 to 10, default 5).",
                        "default": 5
                    }
                },
                "required": ["query"],
            },
        },
    },
]

# ---------------------------------------------------------------------------
# Tool 8: Busca Híbrida na Base de Conhecimento (RAG Híbrido: FTS5 + fastembed RRF)
# ---------------------------------------------------------------------------
def search_knowledge_base(
    query: str,
    scope: str = "all",
    top_k: int = 5
) -> dict[str, Any]:
    """
    Busca híbrida (BM25 + Vector + RRF) na base de conhecimento ACP.

    Args:
        query: Texto da busca (termos técnicos, perguntas em português, etc.)
        scope: Escopo da busca - "all" (padrão), "docs" (manuais/playbooks/segurança/alarmes),
               "incidents" (relatórios de incidentes passados), "work_orders" (ordens de serviço).
        top_k: Número de resultados (1 a 10, padrão 5).

    Returns:
        Dict com query, scope, total_chunks_searched, results[].
        Cada result contém: source, scope, section, citation, score, bm25_rank, vector_rank, content.
    """
    # Importação tardia para evitar dependência circular no módulo ACP
    try:
        from ACP.rag import search_knowledge_base as _search
    except ImportError:
        from rag import search_knowledge_base as _search

    try:
        return _search(query, scope=scope, top_k=top_k)
    except Exception as exc:
        return {"error": f"Failed to search knowledge base: {exc}"}


# Mapa nome -> função Python real (usado pelo Agent Loop quando a LLM pedir uma tool)
TOOL_REGISTRY = {
    "get_live_machine_state": get_live_machine_state,
    "get_state_statistics": get_state_statistics,
    "get_recent_cycles": get_recent_cycles,
    "read_plc_logic": read_plc_logic,
    "get_docker_status": get_docker_status,
    "get_recent_incidents": get_recent_incidents,
    "get_open_work_orders": get_open_work_orders,
    "search_knowledge_base": search_knowledge_base,
}


def execute_tool(name: str, arguments: dict[str, Any] | None = None) -> str:
    """
    Executa uma tool registrada pelo nome e sempre devolve uma string JSON.
    (A API OpenAI/Upstage exige que o retorno de uma mensagem `role: "tool"` seja string.)
    """
    func = TOOL_REGISTRY.get(name)
    if func is None:
        return json.dumps(
            {"error": f"Unknown tool: '{name}'", "available_tools": list(TOOL_REGISTRY.keys())},
            ensure_ascii=False,
        )

    try:
        kwargs = arguments or {}
        result = func(**kwargs)
        return json.dumps(result, ensure_ascii=False, indent=2)
    except Exception as exc:
        return json.dumps(
            {"error": f"Failed to execute tool '{name}': {exc}"},
            ensure_ascii=False,
        )


# ---------------------------------------------------------------------------
# Self-test local (sem gastar nenhum token de LLM!)
# ---------------------------------------------------------------------------
if __name__ == "__main__":
    tests = [
        ("get_live_machine_state", {}),
        ("get_state_statistics", {}),
        ("get_recent_cycles", {"limit": 6}),
        ("read_plc_logic", {}),
        ("get_docker_status", {"tail_logs": 5}),
        ("get_recent_incidents", {"limit": 5}),
        ("get_open_work_orders", {"limit": 10}),
        ("search_knowledge_base", {"query": "Base_Up_Sensor", "scope": "docs", "top_k": 3}),
    ]

    for tool_name, tool_args in tests:
        print(f"\n{'=' * 70}")
        print(f"TOOL: {tool_name}({tool_args})")
        print("=" * 70)
        print(execute_tool(tool_name, tool_args))
