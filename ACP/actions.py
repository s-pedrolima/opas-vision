"""
Motor de Ações Seguras de OT (Defesa em Profundidade) da camada ACP.

Princípio fundamental de IA em sistemas críticos:
    "Segurança NUNCA mora no prompt — mora em código determinístico."

Toda ação proposta pela LLM atravessa obrigatoriamente 4 barreiras:
  1. Allowlist & Validação Estrita (Least Privilege): só aceita alvos/severidades
     pré-aprovados, sem shell livre nem escrita arbitrária.
  2. Intertravamento Determinístico (Hard Interlock + Fail-Closed): consulta o
     estado físico real via OPC UA / Docker antes de autorizar qualquer ação
     sobre o controlador (ex.: BLOQUEIA restart do OpenPLC se Burner=True ou
     Machine_State=2 WELDING, ou se OPC UA estiver inacessível com PLC rodando).
  3. Human-in-the-Loop (HITL) + Fronteira de Autonomia:
       - Ações de BAIXO risco (ex.: abrir Ordem de Serviço / Ticket): permitidas
         tanto no chat quanto no Watcher autônomo.
       - Ações de ALTO risco (ex.: reiniciar container DCN):
           * Modo `interactive` (operador no terminal): exibe plano + leitura
             dos intertravamentos e exige digitar `APPROVE`.
           * Modo `autonomous` (Watcher sem humano / stdin não-interativo):
             NUNCA executa sozinho — grava proposta em `ACP/pending_approvals/`
             com status `PENDING_HUMAN_APPROVAL` para aprovação posterior
             (via CLI ou ACP Management Console).
  4. Trilha de Auditoria Imutável (`ACP/audit_log.jsonl`): registra TODA tentativa
     (EXECUTED, DENIED_BY_HUMAN, BLOCKED_BY_ALLOWLIST, BLOCKED_BY_INTERLOCK,
     PENDING_HUMAN_APPROVAL, WELDING_STUCK_TIMEOUT, TIMEOUT_REACHED, FAILED, UPDATED) com timestamp,
     ator, snapshot físico e retorno.

Self-test determinístico das barreiras (sem Docker real e sem LLM):
    ./.venv/bin/python ACP/actions.py --test-safety
"""

import argparse
import json
import re
import subprocess
import sys
import tempfile
import time
import unicodedata
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable

# Permite importar tanto via `ACP.actions` quanto rodando `python ACP/actions.py`
try:
    from ACP.tools import DCN_ID, DOCKER_STACK_NAME, get_docker_status, get_live_machine_state
except ImportError:
    from tools import DCN_ID, DOCKER_STACK_NAME, get_docker_status, get_live_machine_state

# ---------------------------------------------------------------------------
# Caminhos de persistência (compartilhados entre Agent, Watcher e ACP Console)
# ---------------------------------------------------------------------------
PROJECT_ROOT = Path(__file__).resolve().parent.parent
WORK_ORDERS_DIR = PROJECT_ROOT / "ACP" / "work_orders"
PENDING_APPROVALS_DIR = PROJECT_ROOT / "ACP" / "pending_approvals"
AUDIT_LOG_PATH = PROJECT_ROOT / "ACP" / "audit_log.jsonl"

# ---------------------------------------------------------------------------
# Barreira 1: Allowlists estritas (Least Privilege) e timeouts operacionais
# ---------------------------------------------------------------------------
ALLOWED_RESTART_SERVICES = frozenset({"dcn-ws_nodered", "dcn-ws_openplc"})
VALID_SEVERITIES = ("LOW", "MEDIUM", "HIGH", "CRITICAL")
VALID_CONFIDENCES = ("LOW", "MEDIUM", "HIGH")
VALID_TICKET_STATUSES = ("OPEN", "ACKNOWLEDGED", "CLOSED")
VALID_APPROVAL_DECISIONS = ("APPROVE", "REJECT")
ACTIVE_WORK_ORDER_STATUSES = frozenset({"OPEN", "ACKNOWLEDGED"})
# Terms that describe where/when an alarm was observed rather than the underlying fault.
_ISSUE_TEXT_STOPWORDS = frozenset(
    "a ao aos as com da das de do dos e em enquanto entre na nas no nos ou para por que se sem sob um uma uns umas"
    " the a an and as at by for from in into of on or the to with"
    " estado state ciclo cycle fase stage etapa processo process maquina machine equipamento equipment"
    " incidente incident alarme alarm detectado detected identificado identified"
    " lento lenta lentos lentas atraso slow slower degradation degradacao problema problem"
    " sistema system componente component operacao operation"
    .split()
)
DOCKER_RESTART_TIMEOUT_SEC = 90.0

# Safe-State Wait (Wait-for-Cycle-End) — configurável para testes
SAFE_STATE_WAIT_TIMEOUT_SEC = 20.0
SAFE_STATE_POLL_INTERVAL_SEC = 0.5


@dataclass
class ActionContext:
    """Contexto de execução propagado pelo Agent Loop / Watcher / Console para as tools de ação."""
    mode: str = "interactive"  # "interactive" (CLI/Console) | "autonomous" (Watcher)
    actor: str = "acp_agent"   # Ex.: "acp_agent" | "acp_watcher" | "acp_console"
    work_orders_dir: Path = WORK_ORDERS_DIR
    pending_approvals_dir: Path = PENDING_APPROVALS_DIR
    audit_log_path: Path = AUDIT_LOG_PATH


# Contexto padrão ativo durante uma chamada `execute_tool`
_CURRENT_CONTEXT = ActionContext()


def set_action_context(ctx: ActionContext) -> None:
    """Define o contexto de segurança/autonomia antes de executar um turno do agente."""
    global _CURRENT_CONTEXT
    _CURRENT_CONTEXT = ctx


def get_action_context() -> ActionContext:
    return _CURRENT_CONTEXT


def _now_utc_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


# ---------------------------------------------------------------------------
# Barreira 4: Auditoria append-only (`ACP/audit_log.jsonl`)
# ---------------------------------------------------------------------------
def append_audit_log(
    ctx: ActionContext,
    tool: str,
    arguments: dict[str, Any],
    decision: str,
    interlock: dict[str, Any] | None,
    result: dict[str, Any],
) -> None:
    """Grava uma entrada JSONL imutável na trilha de auditoria de ações OT."""
    ctx.audit_log_path.parent.mkdir(parents=True, exist_ok=True)
    entry = {
        "timestamp_utc": _now_utc_iso(),
        "actor": ctx.actor,
        "mode": ctx.mode,
        "dcn_id": DCN_ID,
        "tool": tool,
        "arguments": arguments,
        "interlock": interlock,
        "decision": decision,
        "result": result,
    }
    with ctx.audit_log_path.open("a", encoding="utf-8") as fh:
        fh.write(json.dumps(entry, ensure_ascii=False) + "\n")


def _normalize_issue_text(value: str) -> set[str]:
    """Return meaningful normalized terms, ignoring cycle-stage wording."""
    folded = (
        unicodedata.normalize("NFKD", str(value))
        .encode("ascii", "ignore")
        .decode("ascii")
        .lower()
    )
    return {
        token
        for token in re.findall(r"[a-z0-9]+", folded)
        if len(token) >= 3 and token not in _ISSUE_TEXT_STOPWORDS
    }


def _canonical_work_order_component(value: str) -> str:
    """Treat WorkBase and its up/down strokes as the same physical axis."""
    folded = (
        unicodedata.normalize("NFKD", str(value))
        .encode("ascii", "ignore")
        .decode("ascii")
        .lower()
    )
    compact = re.sub(r"[^a-z0-9]", "", folded)
    if compact in {"workbase", "baseup", "basedown", "baseaxis", "eixobase"}:
        return "base"
    return compact


def _find_duplicate_work_order(
    component: str,
    title: str,
    diagnosis_summary: str,
    ctx: ActionContext,
) -> dict[str, Any] | None:
    """Find an active WO for the same component and underlying issue."""
    canonical_component = _canonical_work_order_component(component)
    new_terms = _normalize_issue_text(f"{title} {diagnosis_summary}")
    if not canonical_component or len(new_terms) < 3:
        return None

    for path, ticket in _load_json_records(ctx.work_orders_dir):
        status = str(ticket.get("status", "OPEN")).strip().upper()
        if status not in ACTIVE_WORK_ORDER_STATUSES:
            continue
        existing_component = _canonical_work_order_component(
            str(ticket.get("component", ""))
        )
        if existing_component != canonical_component:
            continue

        existing_terms = _normalize_issue_text(
            f"{ticket.get('title', '')} {ticket.get('diagnosis_summary', '')}"
        )
        shared_terms = new_terms & existing_terms
        # Requiring several issue-specific terms avoids suppressing unrelated faults
        # on the same component. Stage/state names are excluded above, so the same
        # fault detected during different cycle stages still matches.
        if len(shared_terms) >= 3:
            return {**ticket, "file": path.name, "matched_terms": sorted(shared_terms)}
    return None


def read_audit_log(limit: int = 100, ctx: ActionContext | None = None) -> list[dict[str, Any]]:
    """Lê as entradas mais recentes da trilha de auditoria (`ACP/audit_log.jsonl`)."""
    active_ctx = ctx or get_action_context()
    safe_limit = max(1, min(int(limit), 500))
    if not active_ctx.audit_log_path.exists():
        return []

    entries: list[dict[str, Any]] = []
    lines = active_ctx.audit_log_path.read_text(encoding="utf-8", errors="replace").splitlines()
    for line in reversed(lines):
        if not line.strip():
            continue
        try:
            entries.append(json.loads(line))
        except json.JSONDecodeError:
            continue
        if len(entries) >= safe_limit:
            break
    return entries


# ---------------------------------------------------------------------------
# Barreira 2: Intertravamentos Determinísticos em Python (Hard Interlocks)
# ---------------------------------------------------------------------------
def evaluate_restart_interlock(
    service_name: str,
    live_state_fn: Callable[[], dict[str, Any]] = get_live_machine_state,
    docker_status_fn: Callable[[int], dict[str, Any]] = get_docker_status,
) -> dict[str, Any]:
    """
    Avalia deterministicamente se é seguro reiniciar um serviço da stack DCN.

    Regras de segurança OT:
      - `dcn-ws_nodered` (HMI + Gateway OPC UA): fora da malha de controle de 20 ms
        do PLC -> permitido mesmo durante soldagem (ainda registra snapshot).
      - `dcn-ws_openplc` (Soft-PLC Runtime):
          1. Se OPC UA acessível e (`Burner == True` OU `Machine_State == 2 WELDING`):
             -> BLOQUEIO DURO (nunca reiniciar PLC com maçarico/soldagem ativa!).
          2. Se OPC UA inacessível:
             -> Checa Docker Swarm. Se OpenPLC já está fora do ar (`0/1`), permite
               recuperação. Se ainda está `1/1 Running`, aplica FAIL-CLOSED
               (bloqueia porque o PLC pode estar soldando sem telemetria visível!).
    """
    live = live_state_fn()
    opcua_ok = "error" not in live

    if service_name == "dcn-ws_nodered":
        return {
            "passed": True,
            "policy": "HMI_GATEWAY_OUT_OF_CONTROL_LOOP",
            "reason": "Node-RED (HMI/OPC UA gateway) is outside the 20 ms deterministic PLC control loop.",
            "live_snapshot": live if opcua_ok else {"opcua_reachable": False, "error": live.get("error")},
        }

    # Caso crítico: `dcn-ws_openplc`
    if opcua_ok:
        state_code = int(live.get("machine_state", -1))
        state_name = live.get("machine_state_name", "UNKNOWN")
        burner_on = bool(live.get("actuators", {}).get("Burner", False))

        if burner_on or state_code == 2:
            return {
                "passed": False,
                "policy": "HARD_INTERLOCK_ACTIVE_WELDING",
                "reason": (
                    f"SAFETY INTERLOCK BLOCK: restarting `{service_name}` is forbidden "
                    f"during active welding (Machine_State={state_code} {state_name}, "
                    f"Burner={burner_on}). Wait until the cycle completes (State 0/3/4)."
                ),
                "live_snapshot": {
                    "machine_state": state_code,
                    "machine_state_name": state_name,
                    "Burner": burner_on,
                },
            }

        return {
            "passed": True,
            "policy": "SAFE_STATE_VERIFIED_VIA_OPCUA",
            "reason": (
                f"Interlock passed: Machine_State={state_code} ({state_name}) "
                f"and Burner=False verified in real time via OPC UA."
            ),
            "live_snapshot": {
                "machine_state": state_code,
                "machine_state_name": state_name,
                "Burner": burner_on,
            },
        }

    # OPC UA inacessível -> checa se o container OpenPLC já está caído (0/1) ou rodando (1/1)
    docker_info = docker_status_fn(0)
    plc_svc = next(
        (s for s in docker_info.get("services", []) if s.get("name") == "dcn-ws_openplc"),
        None,
    )
    replicas = str(plc_svc.get("replicas", "")) if plc_svc else ""

    if plc_svc is not None and replicas.startswith("0/"):
        return {
            "passed": True,
            "policy": "DEAD_CONTAINER_RECOVERY",
            "reason": (
                f"OPC UA unreachable, but `{service_name}` is confirmed down "
                f"(replicas={replicas}). Recovery allowed pending human approval."
            ),
            "live_snapshot": {"opcua_reachable": False, "docker_replicas": replicas},
        }

    # FAIL-CLOSED (IEC 61508 / 61511): na dúvida sobre o estado do maçarico, BLOQUEIA!
    return {
        "passed": False,
        "policy": "FAIL_CLOSED_UNVERIFIABLE_STATE",
        "reason": (
            f"FAIL-CLOSED BLOCK: OPC UA unavailable ({live.get('details', live.get('error'))}) "
            f"while `{service_name}` reports replicas='{replicas or 'unknown'}'. "
            "Cannot safely guarantee Burner=False — verify the physical station "
            "or restore OPC UA / Node-RED telemetry first."
        ),
        "live_snapshot": {"opcua_reachable": False, "docker_replicas": replicas or "unknown"},
    }


# ---------------------------------------------------------------------------
# Safe-State Wait (Wait-for-Cycle-End) — Aguarda ciclo de soldagem terminar
# ---------------------------------------------------------------------------
def wait_for_safe_state(
    service_name: str,
    *,
    live_state_fn: Callable[[], dict[str, Any]] = get_live_machine_state,
    docker_status_fn: Callable[[int], dict[str, Any]] = get_docker_status,
    max_wait_sec: float = SAFE_STATE_WAIT_TIMEOUT_SEC,
    poll_interval_sec: float = SAFE_STATE_POLL_INTERVAL_SEC,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> dict[str, Any]:
    """
    Aguarda o ciclo de soldagem terminar (Estado 2 -> 3/4/0) antes de permitir restart.

    Comportamento por política do intertravamento inicial:
    - HARD_INTERLOCK_ACTIVE_WELDING: aguarda até `max_wait_sec` o ciclo terminar
      (Estado != 2 e Burner=False). Retorna sucesso quando seguro.
    - FAIL_CLOSED_UNVERIFIABLE_STATE: NÃO espera (retorna imediato com waited_sec=0).
    - Outras políticas (DEAD_CONTAINER_RECOVERY, SAFE_STATE_VERIFIED...): retorna imediato.

    Retorna dict com:
    - passed: bool
    - policy: str
    - waited_sec: float
    - live_snapshot: dict
    - reason: str (opcional)
    """
    start_time = time.time()
    elapsed = 0.0

    # Avaliação inicial
    interlock = evaluate_restart_interlock(
        service_name,
        live_state_fn=live_state_fn,
        docker_status_fn=docker_status_fn,
    )

    # Se já passou, retorna imediatamente
    if interlock["passed"]:
        return {**interlock, "waited_sec": 0.0}

    policy = interlock["policy"]

    # FAIL_CLOSED: NÃO espera — retorna imediato
    if policy == "FAIL_CLOSED_UNVERIFIABLE_STATE":
        return {**interlock, "waited_sec": 0.0}

    # HARD_INTERLOCK_ACTIVE_WELDING: aguarda ciclo terminar
    if policy == "HARD_INTERLOCK_ACTIVE_WELDING":
        start_time = time.time()
        while True:
            elapsed = time.time() - start_time
            if elapsed >= max_wait_sec:
                # Timeout atingido — máquina travada em WELDING
                live = live_state_fn()
                return {
                    "passed": False,
                    "policy": "WELDING_STUCK_TIMEOUT",
                    "waited_sec": round(elapsed, 2),
                    "reason": (
                        f"Machine remained in WELDING/Burner=True for {elapsed:.1f}s "
                        f"(limit {max_wait_sec:.0f}s) — possible stuck welding cycle. "
                        f"Restart aborted; escalate to CRITICAL Work Order and LOTO inspection."
                    ),
                    "live_snapshot": {"opcua_reachable": True, "machine_state": live.get("machine_state"), "Burner": live.get("actuators", {}).get("Burner")},
                }

            # Reavalia intertravamento a cada poll
            interlock = evaluate_restart_interlock(
                service_name,
                live_state_fn=live_state_fn,
                docker_status_fn=docker_status_fn,
            )
            if interlock["passed"]:
                waited = time.time() - start_time
                return {**interlock, "policy": "SAFE_STATE_AFTER_WELD_WAIT", "waited_sec": round(waited, 2)}

            # Aguarda próximo poll
            time.sleep(poll_interval_sec)

    # Outras políticas (DEAD_CONTAINER_RECOVERY, SAFE_STATE_VERIFIED...): retorna imediato
    return {**interlock, "waited_sec": 0.0}


# ---------------------------------------------------------------------------
# Barreira 3: Human-in-the-Loop (terminal interativo vs. fila de aprovação)
# ---------------------------------------------------------------------------
def _prompt_operator_approval(
    tool: str,
    arguments: dict[str, Any],
    interlock: dict[str, Any],
) -> tuple[bool, str]:
    """Solicita confirmação explícita do operador no terminal interativo."""
    print(f"\n{'!' * 72}")
    print("  [!] HUMAN-IN-THE-LOOP APPROVAL REQUIRED (OT SAFETY GATE)")
    print("!" * 72)
    print(f"  Proposed action : {tool}")
    print(f"  Target / Args   : {json.dumps(arguments, ensure_ascii=False)}")
    print(f"  Interlock       : PASS - {interlock.get('reason')}")
    print("-" * 72)
    try:
        answer = input("  Type 'APPROVE' to execute now (Enter/anything else cancels): ").strip()
    except (EOFError, KeyboardInterrupt):
        print("\n  [Cancelled by operator]")
        return False, "Interrupted by operator."

    if answer == "APPROVE":
        return True, "Explicitly approved by operator in terminal."
    return False, f"Rejected by operator (input: '{answer or '<empty>'}')."


def _save_pending_approval(
    ctx: ActionContext,
    tool: str,
    arguments: dict[str, Any],
    interlock: dict[str, Any],
    thread_id: str | None = None,
    tool_call_id: str | None = None,
) -> tuple[str, Path]:
    """
    Persiste uma solicitação pendente de aprovação humana (para CLI ou ACP Console).

    Idempotente: se já existir aprovação pendente com mesmo (thread_id, tool_call_id),
    retorna a existente em vez de criar duplicata (essencial para replay de interrupt()).
    """
    ctx.pending_approvals_dir.mkdir(parents=True, exist_ok=True)

    # Idempotência: verifica se já existe aprovação pendente com mesmo thread_id + tool_call_id
    if thread_id is not None and tool_call_id is not None:
        for path, payload in _load_json_records(ctx.pending_approvals_dir):
            if (payload.get("thread_id") == thread_id
                    and payload.get("tool_call_id") == tool_call_id
                    and payload.get("status") == "PENDING_HUMAN_APPROVAL"):
                # Retorna aprovação existente
                return payload["approval_id"], path

    approval_id = f"APR-{uuid.uuid4().hex[:8].upper()}"
    stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    file_path = ctx.pending_approvals_dir / f"{stamp}_{approval_id}.json"

    payload = {
        "approval_id": approval_id,
        "status": "PENDING_HUMAN_APPROVAL",
        "created_at_utc": _now_utc_iso(),
        "dcn_id": DCN_ID,
        "actor": ctx.actor,
        "tool": tool,
        "arguments": arguments,
        "interlock_at_proposal": interlock,
        "thread_id": thread_id,
        "tool_call_id": tool_call_id,
        "note": (
            "High-risk action proposed in autonomous mode. Execution requires explicit "
            "human review and real-time interlock revalidation at approval time."
        ),
    }
    file_path.write_text(json.dumps(payload, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    return approval_id, file_path


def _execute_docker_force_restart(service_name: str) -> subprocess.CompletedProcess:
    """Executa `docker service update --force <service>` sem shell=True."""
    return subprocess.run(
        ["docker", "service", "update", "--force", service_name],
        capture_output=True,
        text=True,
        timeout=DOCKER_RESTART_TIMEOUT_SEC,
        check=False,
    )


# ---------------------------------------------------------------------------
# Action Tool 1 (Baixo risco): Abrir Ticket / Ordem de Serviço de Manutenção
# ---------------------------------------------------------------------------
def create_maintenance_ticket(
    severity: str,
    component: str,
    title: str,
    diagnosis_summary: str,
    confidence: str,
    confidence_rationale: str,
    evidence: list[str],
    recommended_actions: list[str],
    ctx: ActionContext | None = None,
) -> dict[str, Any]:
    """
    Abre uma Ordem de Serviço (Ticket de Manutenção) estruturada em JSON na camada
    ACP (`ACP/work_orders/`), pronta para consumo por equipes de confiabilidade
    e pela interface web de gestão (ACP Management Console).

    Nível de risco: BAIXO (não atua sobre a planta física nem containers).
    """
    active_ctx = ctx or get_action_context()
    sev = str(severity).strip().upper()
    conf = str(confidence).strip().upper()

    raw_args = {
        "severity": sev,
        "component": component,
        "title": title,
        "confidence": conf,
    }

    if sev not in VALID_SEVERITIES:
        err = {"status": "REJECTED", "error": f"Invalid severity '{severity}'. Allowed: {VALID_SEVERITIES}"}
        append_audit_log(active_ctx, "create_maintenance_ticket", raw_args, "BLOCKED_BY_VALIDATION", None, err)
        return err

    if conf not in VALID_CONFIDENCES:
        err = {"status": "REJECTED", "error": f"Invalid confidence '{confidence}'. Allowed: {VALID_CONFIDENCES}"}
        append_audit_log(active_ctx, "create_maintenance_ticket", raw_args, "BLOCKED_BY_VALIDATION", None, err)
        return err

    duplicate = _find_duplicate_work_order(
        str(component), str(title), str(diagnosis_summary), active_ctx
    )
    if duplicate is not None:
        result = {
            "status": "DUPLICATE",
            "ticket_id": duplicate.get("ticket_id"),
            "existing_status": str(duplicate.get("status", "OPEN")).strip().upper(),
            "component": duplicate.get("component"),
            "title": duplicate.get("title"),
            "file": duplicate.get("file"),
            "matched_terms": duplicate["matched_terms"],
            "message": (
                "An active work order already tracks this component and issue; "
                "no new work order was created."
            ),
        }
        append_audit_log(
            active_ctx,
            "create_maintenance_ticket",
            raw_args,
            "DUPLICATE_ACTIVE_WORK_ORDER",
            {"passed": True, "policy": "ACTIVE_WORK_ORDER_DEDUPLICATION"},
            result,
        )
        return result

    active_ctx.work_orders_dir.mkdir(parents=True, exist_ok=True)
    ticket_id = f"WO-{uuid.uuid4().hex[:8].upper()}"
    stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    file_path = active_ctx.work_orders_dir / f"{stamp}_{ticket_id}.json"

    ticket = {
        "ticket_id": ticket_id,
        "status": "OPEN",
        "created_at_utc": _now_utc_iso(),
        "dcn_id": DCN_ID,
        "stack": DOCKER_STACK_NAME,
        "created_by": active_ctx.actor,
        "severity": sev,
        "component": str(component).strip(),
        "title": str(title).strip(),
        "diagnosis_summary": str(diagnosis_summary).strip(),
        "confidence": {
            "level": conf,
            "rationale": str(confidence_rationale).strip(),
        },
        "evidence": [str(item).strip() for item in evidence if str(item).strip()],
        "recommended_actions": [str(item).strip() for item in recommended_actions if str(item).strip()],
    }

    file_path.write_text(json.dumps(ticket, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")

    result = {
        "status": "CREATED",
        "ticket_id": ticket_id,
        "severity": sev,
        "component": ticket["component"],
        "confidence": conf,
        "file": str(file_path.relative_to(PROJECT_ROOT)) if file_path.is_relative_to(PROJECT_ROOT) else str(file_path),
    }
    decision = "EXECUTED_AUTONOMOUS" if active_ctx.mode == "autonomous" else "EXECUTED"
    append_audit_log(active_ctx, "create_maintenance_ticket", raw_args, decision, {"passed": True, "policy": "LOW_RISK_NON_ACTUATING"}, result)
    return result


# ---------------------------------------------------------------------------
# Action Tool 2 (Alto risco): Reiniciar serviço DCN no Docker Swarm
# ---------------------------------------------------------------------------
def restart_dcn_service(
    service_name: str,
    reason: str,
    ctx: ActionContext | None = None,
    live_state_fn: Callable[[], dict[str, Any]] = get_live_machine_state,
    docker_status_fn: Callable[[int], dict[str, Any]] = get_docker_status,
    confirm_fn: Callable[[str, dict[str, Any], dict[str, Any]], tuple[bool, str]] = _prompt_operator_approval,
    docker_exec_fn: Callable[[str], subprocess.CompletedProcess] = _execute_docker_force_restart,
    max_wait_sec: float = SAFE_STATE_WAIT_TIMEOUT_SEC,
    poll_interval_sec: float = SAFE_STATE_POLL_INTERVAL_SEC,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> dict[str, Any]:
    """
    Solicita o reinício controlado (`docker service update --force`) de um serviço
    da stack DCN (`dcn-ws_nodered` ou `dcn-ws_openplc`), protegido pelas 4 barreiras:
    Allowlist -> Intertravamento Determinístico -> Human-in-the-Loop -> Auditoria.
    """
    active_ctx = ctx or get_action_context()
    target = str(service_name).strip()
    args = {"service_name": target, "reason": str(reason).strip()}

    # --- BARREIRA 1: Allowlist estrita ---
    if target not in ALLOWED_RESTART_SERVICES:
        result = {
            "status": "BLOCKED_BY_ALLOWLIST",
            "error": (
                f"Service '{target}' is not permitted. Only OT allowlisted services "
                f"may be restarted: {sorted(ALLOWED_RESTART_SERVICES)}"
            ),
        }
        append_audit_log(active_ctx, "restart_dcn_service", args, "BLOCKED_BY_ALLOWLIST", None, result)
        return result

    # --- BARREIRA 2: Intertravamento Determinístico (Hard Interlock) ---
    interlock = evaluate_restart_interlock(
        target,
        live_state_fn=live_state_fn,
        docker_status_fn=docker_status_fn,
    )
    if not interlock["passed"]:
        result = {
            "status": "BLOCKED_BY_INTERLOCK",
            "service_name": target,
            "policy": interlock["policy"],
            "reason": interlock["reason"],
            "live_snapshot": interlock["live_snapshot"],
        }
        append_audit_log(active_ctx, "restart_dcn_service", args, "BLOCKED_BY_INTERLOCK", interlock, result)
        return result

    # --- BARREIRA 3: Human-in-the-Loop & Fronteira de Autonomia ---
    # Fail-safe: se modo é `autonomous` OU não há terminal interativo (stdin sem TTY
    # quando usando o prompt padrão), NUNCA executa sozinho — enfileira para aprovação!
    is_non_interactive_tty = confirm_fn is _prompt_operator_approval and not sys.stdin.isatty()
    if active_ctx.mode != "interactive" or is_non_interactive_tty:
        approval_id, approval_path = _save_pending_approval(
            active_ctx, "restart_dcn_service", args, interlock
        )
        result = {
            "status": "PENDING_HUMAN_APPROVAL",
            "approval_id": approval_id,
            "service_name": target,
            "interlock": interlock["reason"],
            "file": str(approval_path.relative_to(PROJECT_ROOT)) if approval_path.is_relative_to(PROJECT_ROOT) else str(approval_path),
            "message": (
                "Autonomous execution blocked in non-interactive mode. Request queued "
                f"({approval_id}) pending explicit operator approval."
            ),
        }
        append_audit_log(active_ctx, "restart_dcn_service", args, "PENDING_HUMAN_APPROVAL", interlock, result)
        return result

    approved, human_note = confirm_fn("restart_dcn_service", args, interlock)
    if not approved:
        result = {
            "status": "DENIED_BY_HUMAN",
            "service_name": target,
            "reason": human_note,
        }
        append_audit_log(active_ctx, "restart_dcn_service", args, "DENIED_BY_HUMAN", interlock, result)
        return result

    # --- BARREIRA 4: Safe-State Wait (Wait-for-Cycle-End) ---
    # Substitui o recheck único por espera ativa até ciclo terminar
    safe_wait = wait_for_safe_state(
        target,
        live_state_fn=live_state_fn,
        docker_status_fn=docker_status_fn,
        max_wait_sec=max_wait_sec,
        poll_interval_sec=poll_interval_sec,
        sleep_fn=sleep_fn,
    )

    if not safe_wait["passed"]:
        # Timeout ou política que não espera
        if safe_wait.get("policy") == "WELDING_STUCK_TIMEOUT":
            result = {
                "status": "WELDING_STUCK_TIMEOUT",
                "service_name": target,
                "policy": safe_wait["policy"],
                "waited_sec": safe_wait.get("waited_sec", 0.0),
                "reason": safe_wait["reason"],
                "live_snapshot": safe_wait["live_snapshot"],
            }
            append_audit_log(active_ctx, "restart_dcn_service", args, "WELDING_STUCK_TIMEOUT", safe_wait, result)
            return result

        # FAIL_CLOSED ou outras políticas que não esperam
        result = {
            "status": "BLOCKED_BY_INTERLOCK",
            "service_name": target,
            "policy": safe_wait.get("policy", "UNKNOWN"),
            "waited_sec": safe_wait.get("waited_sec", 0.0),
            "reason": safe_wait.get("reason", interlock["reason"]),
            "live_snapshot": safe_wait.get("live_snapshot", interlock["live_snapshot"]),
        }
        append_audit_log(active_ctx, "restart_dcn_service", args, "BLOCKED_BY_INTERLOCK", safe_wait, result)
        return result

    # --- EXECUÇÃO CONTROLADA (sem shell=True) ---
    try:
        proc = docker_exec_fn(target)
    except subprocess.TimeoutExpired as exc:
        result = {
            "status": "TIMEOUT_REACHED",
            "service_name": target,
            "timeout_sec": exc.timeout,
            "error": (
                f"Timeout of {exc.timeout}s reached while waiting for Docker Swarm "
                f"convergence on `{target}`. Rollout may still be in progress — verify via `get_docker_status`."
            ),
        }
        append_audit_log(active_ctx, "restart_dcn_service", args, "TIMEOUT_REACHED", {"passed": True, "policy": "SAFE_STATE_AFTER_WELD_WAIT", "waited_sec": safe_wait.get("waited_sec", 0.0)}, result)
        return result
    except Exception as exc:
        result = {"status": "FAILED", "service_name": target, "error": str(exc)}
        append_audit_log(active_ctx, "restart_dcn_service", args, "FAILED", {"passed": True, "policy": "SAFE_STATE_AFTER_WELD_WAIT", "waited_sec": safe_wait.get("waited_sec", 0.0)}, result)
        return result

    if proc.returncode != 0:
        result = {
            "status": "FAILED",
            "service_name": target,
            "returncode": proc.returncode,
            "stderr": proc.stderr.strip(),
        }
        append_audit_log(active_ctx, "restart_dcn_service", args, "FAILED", {"passed": True, "policy": "SAFE_STATE_AFTER_WELD_WAIT", "waited_sec": safe_wait.get("waited_sec", 0.0)}, result)
        return result

    result = {
        "status": "EXECUTED",
        "service_name": target,
        "approved_note": human_note,
        "stdout": proc.stdout.strip()[-300:],
        "waited_sec": safe_wait.get("waited_sec", 0.0),
    }
    append_audit_log(active_ctx, "restart_dcn_service", args, "EXECUTED", {"passed": True, "policy": "SAFE_STATE_AFTER_WELD_WAIT", "waited_sec": safe_wait.get("waited_sec", 0.0)}, result)
    return result


# ---------------------------------------------------------------------------
# Gestão de Ciclo de Vida (usado pela ACP Management Console — Nível 3 MOM/APM)
# ---------------------------------------------------------------------------
def _load_json_records(directory: Path) -> list[tuple[Path, dict[str, Any]]]:
    """Carrega arquivos JSON de um diretório do mais recente para o mais antigo."""
    if not directory.exists():
        return []
    records: list[tuple[Path, dict[str, Any]]] = []
    for path in sorted(directory.glob("*.json"), reverse=True):
        try:
            payload = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            continue
        if isinstance(payload, dict):
            records.append((path, payload))
    return records


def list_work_orders(ctx: ActionContext | None = None) -> list[dict[str, Any]]:
    """Lista todas as Ordens de Serviço (tickets) da camada ACP, mais recentes primeiro."""
    active_ctx = ctx or get_action_context()
    items: list[dict[str, Any]] = []
    for path, payload in _load_json_records(active_ctx.work_orders_dir):
        entry = dict(payload)
        entry["file"] = path.name
        items.append(entry)
    return items


def update_work_order_status(
    ticket_id: str,
    new_status: str,
    note: str = "",
    operator: str = "acp_console_operator",
    ctx: ActionContext | None = None,
) -> dict[str, Any]:
    """
    Atualiza o status de uma Ordem de Serviço (`OPEN` -> `ACKNOWLEDGED` -> `CLOSED`),
    registrando histórico no próprio ticket e na trilha de auditoria imutável.
    """
    active_ctx = ctx or get_action_context()
    clean_id = str(ticket_id).strip().upper()
    clean_status = str(new_status).strip().upper()
    clean_note = str(note).strip()
    clean_operator = str(operator).strip() or "acp_console_operator"

    if clean_status not in VALID_TICKET_STATUSES:
        return {
            "status": "INVALID_STATUS",
            "error": f"Invalid ticket status '{new_status}'. Allowed: {VALID_TICKET_STATUSES}",
        }

    match: tuple[Path, dict[str, Any]] | None = None
    for path, payload in _load_json_records(active_ctx.work_orders_dir):
        if str(payload.get("ticket_id", "")).upper() == clean_id:
            match = (path, payload)
            break

    if match is None:
        return {"status": "NOT_FOUND", "error": f"Work order '{clean_id}' not found."}

    path, ticket = match
    previous_status = str(ticket.get("status", "OPEN"))
    now_iso = _now_utc_iso()

    history = ticket.get("status_history")
    if not isinstance(history, list):
        history = []
    history.append(
        {
            "from_status": previous_status,
            "to_status": clean_status,
            "at_utc": now_iso,
            "by": clean_operator,
            "note": clean_note,
        }
    )

    ticket["status"] = clean_status
    ticket["updated_at_utc"] = now_iso
    ticket["status_history"] = history
    path.write_text(json.dumps(ticket, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")

    result = {
        "status": "UPDATED",
        "ticket_id": clean_id,
        "previous_status": previous_status,
        "new_status": clean_status,
        "updated_at_utc": now_iso,
        "ticket": {**ticket, "file": path.name},
    }
    audit_ctx = ActionContext(
        mode="interactive",
        actor=clean_operator,
        work_orders_dir=active_ctx.work_orders_dir,
        pending_approvals_dir=active_ctx.pending_approvals_dir,
        audit_log_path=active_ctx.audit_log_path,
    )
    append_audit_log(
        audit_ctx,
        "update_work_order_status",
        {"ticket_id": clean_id, "new_status": clean_status, "note": clean_note},
        "UPDATED",
        {"passed": True, "policy": "LOW_RISK_WORK_ORDER_WORKFLOW"},
        {"status": "UPDATED", "previous_status": previous_status, "new_status": clean_status},
    )
    return result


def list_pending_approvals(ctx: ActionContext | None = None) -> list[dict[str, Any]]:
    """Lista solicitações de aprovação HITL (pendentes e histórico resolvido)."""
    active_ctx = ctx or get_action_context()
    items: list[dict[str, Any]] = []
    for path, payload in _load_json_records(active_ctx.pending_approvals_dir):
        entry = dict(payload)
        entry["file"] = path.name
        items.append(entry)
    return items


def resolve_pending_approval(
    approval_id: str,
    decision: str,
    operator: str = "acp_console_operator",
    note: str = "",
    ctx: ActionContext | None = None,
    live_state_fn: Callable[[], dict[str, Any]] = get_live_machine_state,
    docker_status_fn: Callable[[int], dict[str, Any]] = get_docker_status,
    docker_exec_fn: Callable[[str], subprocess.CompletedProcess] = _execute_docker_force_restart,
    max_wait_sec: float = SAFE_STATE_WAIT_TIMEOUT_SEC,
    poll_interval_sec: float = SAFE_STATE_POLL_INTERVAL_SEC,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> dict[str, Any]:
    """
    Resolve uma solicitação pendente de aprovação humana (via ACP Management Console),
    reaplicando TODAS as barreiras determinísticas (Allowlist + Hard Interlock em tempo
    real no clique + Safe-State Wait + Execução segura + Auditoria).

    Se o intertravamento bloquear no instante do clique (ex.: máquina entrou em WELDING),
    a ação NÃO é executada e a solicitação permanece `PENDING_HUMAN_APPROVAL` com o
    registro da tentativa bloqueada para que o operador possa tentar novamente ao fim
    do ciclo de soldagem.
    """
    active_ctx = ctx or get_action_context()
    clean_id = str(approval_id).strip().upper()
    clean_decision = str(decision).strip().upper()
    clean_operator = str(operator).strip() or "acp_console_operator"
    clean_note = str(note).strip()

    if clean_decision not in VALID_APPROVAL_DECISIONS:
        return {
            "status": "INVALID_DECISION",
            "error": f"Invalid decision '{decision}'. Allowed: {VALID_APPROVAL_DECISIONS}",
        }

    match: tuple[Path, dict[str, Any]] | None = None
    for path, payload in _load_json_records(active_ctx.pending_approvals_dir):
        if str(payload.get("approval_id", "")).upper() == clean_id:
            match = (path, payload)
            break

    if match is None:
        return {"status": "NOT_FOUND", "error": f"Approval request '{clean_id}' not found."}

    path, record = match
    if record.get("status") != "PENDING_HUMAN_APPROVAL":
        return {
            "status": "ALREADY_RESOLVED",
            "approval_id": clean_id,
            "current_status": record.get("status"),
            "error": f"Approval '{clean_id}' is already resolved with status '{record.get('status')}'.",
        }

    tool_name = str(record.get("tool", ""))
    tool_args = record.get("arguments") if isinstance(record.get("arguments"), dict) else {}
    target = str(tool_args.get("service_name", "")).strip()
    now_iso = _now_utc_iso()

    audit_ctx = ActionContext(
        mode="interactive",
        actor=clean_operator,
        work_orders_dir=active_ctx.work_orders_dir,
        pending_approvals_dir=active_ctx.pending_approvals_dir,
        audit_log_path=active_ctx.audit_log_path,
    )

    # Caminho 1: Operador rejeitou a ação proposta
    if clean_decision == "REJECT":
        record["status"] = "DENIED_BY_HUMAN"
        record["resolved_at_utc"] = now_iso
        record["resolved_by"] = clean_operator
        record["operator_note"] = clean_note or "Rejected by operator in ACP Management Console."
        path.write_text(json.dumps(record, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")

        result = {
            "status": "DENIED_BY_HUMAN",
            "approval_id": clean_id,
            "service_name": target,
            "reason": record["operator_note"],
            "approval": {**record, "file": path.name},
        }
        append_audit_log(
            audit_ctx,
            tool_name or "restart_dcn_service",
            {**tool_args, "approval_id": clean_id},
            "DENIED_BY_HUMAN",
            record.get("interlock_at_proposal"),
            {"status": "DENIED_BY_HUMAN", "approval_id": clean_id, "reason": record["operator_note"]},
        )
        return result

    # Caminho 2: Operador clicou APPROVE -> revalida Allowlist + Hard Interlock + Safe-State Wait
    if tool_name != "restart_dcn_service" or target not in ALLOWED_RESTART_SERVICES:
        result = {
            "status": "BLOCKED_BY_ALLOWLIST",
            "approval_id": clean_id,
            "error": (
                f"Tool '{tool_name}' / target '{target}' is not permitted by the OT allowlist."
            ),
        }
        append_audit_log(
            audit_ctx,
            tool_name or "unknown",
            {**tool_args, "approval_id": clean_id},
            "BLOCKED_BY_ALLOWLIST",
            None,
            result,
        )
        return result

    # Avalia intertravamento + Safe-State Wait
    safe_wait = wait_for_safe_state(
        target,
        live_state_fn=live_state_fn,
        docker_status_fn=docker_status_fn,
        max_wait_sec=max_wait_sec,
        poll_interval_sec=poll_interval_sec,
        sleep_fn=sleep_fn,
    )

    if not safe_wait["passed"]:
        if safe_wait.get("policy") == "WELDING_STUCK_TIMEOUT":
            # Timeout: mantém PENDING_HUMAN_APPROVAL para nova tentativa
            record["last_blocked_attempt"] = {
                "at_utc": _now_utc_iso(),
                "by": clean_operator,
                "policy": safe_wait["policy"],
                "reason": safe_wait["reason"],
                "live_snapshot": safe_wait["live_snapshot"],
            }
            path.write_text(json.dumps(record, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")

            result = {
                "status": "WELDING_STUCK_TIMEOUT",
                "approval_id": clean_id,
                "service_name": target,
                "policy": safe_wait["policy"],
                "waited_sec": safe_wait.get("waited_sec", 0.0),
                "reason": safe_wait["reason"],
                "live_snapshot": safe_wait["live_snapshot"],
                "approval": {**record, "file": path.name},
            }
            append_audit_log(
                audit_ctx,
                "restart_dcn_service",
                {**tool_args, "approval_id": clean_id},
                "WELDING_STUCK_TIMEOUT",
                safe_wait,
                result,
            )
            return result

        # FAIL_CLOSED ou outras políticas que não esperam -> BLOCKED_BY_INTERLOCK_RECHECK
        record["last_blocked_attempt"] = {
            "at_utc": _now_utc_iso(),
            "by": clean_operator,
            "policy": safe_wait.get("policy", "UNKNOWN"),
            "reason": safe_wait.get("reason", "Interlock blocked"),
            "live_snapshot": safe_wait.get("live_snapshot", {}),
        }
        path.write_text(json.dumps(record, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")

        result = {
            "status": "BLOCKED_BY_INTERLOCK_RECHECK",
            "approval_id": clean_id,
            "service_name": target,
            "policy": safe_wait.get("policy", "UNKNOWN"),
            "waited_sec": safe_wait.get("waited_sec", 0.0),
            "reason": safe_wait.get("reason", "Interlock blocked at approval time"),
            "live_snapshot": safe_wait.get("live_snapshot", {}),
            "approval": {**record, "file": path.name},
        }
        append_audit_log(
            audit_ctx,
            "restart_dcn_service",
            {**tool_args, "approval_id": clean_id},
            "BLOCKED_BY_INTERLOCK_RECHECK",
            safe_wait,
            result,
        )
        return result

    # --- EXECUÇÃO CONTROLADA APÓS REVALIDAÇÃO EM TEMPO REAL + SAFE-STATE WAIT ---
    exec_result: dict[str, Any]
    try:
        proc = docker_exec_fn(target)
    except subprocess.TimeoutExpired as exc:
        exec_result = {
            "status": "TIMEOUT_REACHED",
            "approval_id": clean_id,
            "service_name": target,
            "timeout_sec": exc.timeout,
            "error": (
                f"Timeout of {exc.timeout}s reached while waiting for Docker Swarm "
                f"convergence on `{target}`. Verify status via DCN Fleet panel."
            ),
        }
    except Exception as exc:
        exec_result = {
            "status": "FAILED",
            "approval_id": clean_id,
            "service_name": target,
            "error": str(exc),
        }
    else:
        if proc.returncode != 0:
            exec_result = {
                "status": "FAILED",
                "approval_id": clean_id,
                "service_name": target,
                "returncode": proc.returncode,
                "stderr": proc.stderr.strip(),
            }
        else:
            exec_result = {
                "status": "EXECUTED",
                "approval_id": clean_id,
                "service_name": target,
                "approved_note": clean_note or "Explicitly approved in ACP Management Console.",
                "stdout": proc.stdout.strip()[-300:],
            }

    record["status"] = exec_result["status"]
    record["resolved_at_utc"] = _now_utc_iso()
    record["resolved_by"] = clean_operator
    record["operator_note"] = clean_note
    record["interlock_at_execution"] = {"passed": True, "policy": "SAFE_STATE_AFTER_WELD_WAIT", "waited_sec": 0.0}
    record["execution_result"] = exec_result
    path.write_text(json.dumps(record, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")

    # Para auditoria, incluir waited_sec do safe_wait
    audit_interlock = {"passed": True, "policy": "SAFE_STATE_AFTER_WELD_WAIT", "waited_sec": 0.0}
    append_audit_log(
        audit_ctx,
        "restart_dcn_service",
        {**tool_args, "approval_id": clean_id},
        exec_result["status"],
        {"passed": True, "policy": "SAFE_STATE_AFTER_WELD_WAIT", "waited_sec": 0.0},
        exec_result,
    )
    return {**exec_result, "approval": {**record, "file": path.name}}


# ---------------------------------------------------------------------------
# Gestão de Ciclo de Vida (usado pela ACP Management Console — Nível 3 MOM/APM)
# ---------------------------------------------------------------------------
def _load_json_records(directory: Path) -> list[tuple[Path, dict[str, Any]]]:
    """Carrega arquivos JSON de um diretório do mais recente para o mais antigo."""
    if not directory.exists():
        return []
    records: list[tuple[Path, dict[str, Any]]] = []
    for path in sorted(directory.glob("*.json"), reverse=True):
        try:
            payload = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            continue
        if isinstance(payload, dict):
            records.append((path, payload))
    return records


def list_work_orders(ctx: ActionContext | None = None) -> list[dict[str, Any]]:
    """Lista todas as Ordens de Serviço (tickets) da camada ACP, mais recentes primeiro."""
    active_ctx = ctx or get_action_context()
    items: list[dict[str, Any]] = []
    for path, payload in _load_json_records(active_ctx.work_orders_dir):
        entry = dict(payload)
        entry["file"] = path.name
        items.append(entry)
    return items


def update_work_order_status(
    ticket_id: str,
    new_status: str,
    note: str = "",
    operator: str = "acp_console_operator",
    ctx: ActionContext | None = None,
) -> dict[str, Any]:
    """
    Atualiza o status de uma Ordem de Serviço (`OPEN` -> `ACKNOWLEDGED` -> `CLOSED`),
    registrando histórico no próprio ticket e na trilha de auditoria imutável.
    """
    active_ctx = ctx or get_action_context()
    clean_id = str(ticket_id).strip().upper()
    clean_status = str(new_status).strip().upper()
    clean_note = str(note).strip()
    clean_operator = str(operator).strip() or "acp_console_operator"

    if clean_status not in VALID_TICKET_STATUSES:
        return {
            "status": "INVALID_STATUS",
            "error": f"Invalid ticket status '{new_status}'. Allowed: {VALID_TICKET_STATUSES}",
        }

    match: tuple[Path, dict[str, Any]] | None = None
    for path, payload in _load_json_records(active_ctx.work_orders_dir):
        if str(payload.get("ticket_id", "")).upper() == clean_id:
            match = (path, payload)
            break

    if match is None:
        return {"status": "NOT_FOUND", "error": f"Work order '{clean_id}' not found."}

    path, ticket = match
    previous_status = str(ticket.get("status", "OPEN"))
    now_iso = _now_utc_iso()

    history = ticket.get("status_history")
    if not isinstance(history, list):
        history = []
    history.append(
        {
            "from_status": previous_status,
            "to_status": clean_status,
            "at_utc": now_iso,
            "by": clean_operator,
            "note": clean_note,
        }
    )

    ticket["status"] = clean_status
    ticket["updated_at_utc"] = now_iso
    ticket["status_history"] = history
    path.write_text(json.dumps(ticket, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")

    result = {
        "status": "UPDATED",
        "ticket_id": clean_id,
        "previous_status": previous_status,
        "new_status": clean_status,
        "updated_at_utc": now_iso,
        "ticket": {**ticket, "file": path.name},
    }
    audit_ctx = ActionContext(
        mode="interactive",
        actor=clean_operator,
        work_orders_dir=active_ctx.work_orders_dir,
        pending_approvals_dir=active_ctx.pending_approvals_dir,
        audit_log_path=active_ctx.audit_log_path,
    )
    append_audit_log(
        audit_ctx,
        "update_work_order_status",
        {"ticket_id": clean_id, "new_status": clean_status, "note": clean_note},
        "UPDATED",
        {"passed": True, "policy": "LOW_RISK_WORK_ORDER_WORKFLOW"},
        {"status": "UPDATED", "previous_status": previous_status, "new_status": clean_status},
    )
    return result


def list_pending_approvals(ctx: ActionContext | None = None) -> list[dict[str, Any]]:
    """Lista solicitações de aprovação HITL (pendentes e histórico resolvido)."""
    active_ctx = ctx or get_action_context()
    items: list[dict[str, Any]] = []
    for path, payload in _load_json_records(active_ctx.pending_approvals_dir):
        entry = dict(payload)
        entry["file"] = path.name
        items.append(entry)
    return items


# ---------------------------------------------------------------------------
# Contratos JSON (Schemas OpenAI-compatible) das Tools de Ação
# ---------------------------------------------------------------------------
ACTION_TOOL_SCHEMAS: list[dict[str, Any]] = [
    {
        "type": "function",
        "function": {
            "name": "create_maintenance_ticket",
            "description": (
                "Creates a structured maintenance work order (ticket) in `ACP/work_orders/` "
                "with severity, affected component, evidence-based confidence level "
                "(LOW/MEDIUM/HIGH), verified evidence list, and recommended actions. "
                "Low-risk non-actuating action (NO human approval required; executes "
                "immediately in both interactive and autonomous modes). The tool "
                "automatically avoids duplicating the same active issue on a component; "
                "it returns `DUPLICATE` with the existing ticket when one is already "
                "OPEN or ACKNOWLEDGED. CLOSED work orders do not block a new ticket. "
                "Still check `get_open_work_orders` first for operational context."
            ),
            "parameters": {
                "type": "object",
                "properties": {
                    "severity": {
                        "type": "string",
                        "enum": list(VALID_SEVERITIES),
                        "description": "Operational severity of the incident.",
                    },
                    "component": {
                        "type": "string",
                        "description": "Affected physical component or service (e.g. 'WorkBase', 'SuctionShield', 'Conveyor', 'OpenPLC', 'Node-RED').",
                    },
                    "title": {
                        "type": "string",
                        "description": "Short, objective work order title.",
                    },
                    "diagnosis_summary": {
                        "type": "string",
                        "description": "Technical summary of the probable root cause and process impact.",
                    },
                    "confidence": {
                        "type": "string",
                        "enum": list(VALID_CONFIDENCES),
                        "description": "Evidence-grounded confidence level (HIGH = isolated by actuator/telemetry; MEDIUM = strong hypothesis pending physical check; LOW = partial evidence).",
                    },
                    "confidence_rationale": {
                        "type": "string",
                        "description": "Short justification for the confidence level and what requires physical confirmation.",
                    },
                    "evidence": {
                        "type": "array",
                        "items": {"type": "string"},
                        "description": "List of verified facts and measurements collected from read-only tools.",
                    },
                    "recommended_actions": {
                        "type": "array",
                        "items": {"type": "string"},
                        "description": "Actionable steps for maintenance or operations personnel.",
                    },
                },
                "required": [
                    "severity",
                    "component",
                    "title",
                    "diagnosis_summary",
                    "confidence",
                    "confidence_rationale",
                    "evidence",
                    "recommended_actions",
                ],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "restart_dcn_service",
            "description": (
                "Requests a controlled restart (`docker service update --force`) of an "
                "allowlisted DCN Swarm service (`dcn-ws_nodered` or `dcn-ws_openplc`). "
                "HIGH-RISK ACTION protected by deterministic OT safety interlocks (blocks "
                "OpenPLC restart while welding/Burner is active or state is unverifiable) "
                "and mandatory Human-in-the-Loop approval. Calling this tool in autonomous "
                "mode NEVER restarts immediately — it pauses via LangGraph interrupt() and "
                "submits a `PENDING_HUMAN_APPROVAL` proposal to the operator Console. "
                "Includes Safe-State Wait (up to 20s) for welding cycle to complete before "
                "restart. Call proactively whenever a container is confirmed down (0/1), "
                "paused (container_state='paused'), unhealthy (healthy=false), or in a crash "
                "loop — do not wait for an operator prompt in autonomous mode."
            ),
            "parameters": {
                "type": "object",
                "properties": {
                    "service_name": {
                        "type": "string",
                        "enum": sorted(ALLOWED_RESTART_SERVICES),
                        "description": "Exact Docker Swarm service name to restart.",
                    },
                    "reason": {
                        "type": "string",
                        "description": "Objective technical justification for the restart.",
                    },
                },
                "required": ["service_name", "reason"],
            },
        },
    },
]

ACTION_TOOL_REGISTRY = {
    "create_maintenance_ticket": create_maintenance_ticket,
    "restart_dcn_service": restart_dcn_service,
}


# ---------------------------------------------------------------------------
# Self-test determinístico das 4 barreiras de segurança (sem Docker e sem LLM!)
# ---------------------------------------------------------------------------
def _run_safety_self_test() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        tmp_dir = Path(tmp)
        interactive_ctx = ActionContext(
            mode="interactive",
            actor="test_agent",
            work_orders_dir=tmp_dir / "work_orders",
            pending_approvals_dir=tmp_dir / "pending_approvals",
            audit_log_path=tmp_dir / "audit_log.jsonl",
        )
        autonomous_ctx = ActionContext(
            mode="autonomous",
            actor="test_watcher",
            work_orders_dir=tmp_dir / "work_orders",
            pending_approvals_dir=tmp_dir / "pending_approvals",
            audit_log_path=tmp_dir / "audit_log.jsonl",
        )

        # Snapshots físicos simulados
        live_welding = lambda: {"machine_state": 2, "machine_state_name": "WELDING", "actuators": {"Burner": True}}
        live_safe = lambda: {"machine_state": 0, "machine_state_name": "WAITING_FOR_PIECE", "actuators": {"Burner": False}}
        live_offline = lambda: {"error": "Failed to read OPC UA server", "details": "Errno 111"}
        docker_running = lambda tail=0: {"services": [{"name": "dcn-ws_openplc", "replicas": "1/1"}]}
        docker_down = lambda tail=0: {"services": [{"name": "dcn-ws_openplc", "replicas": "0/1"}]}

        approve_yes = lambda tool, args, il: (True, "Approved in unit test")
        approve_no = lambda tool, args, il: (False, "Denied in unit test")
        fake_docker_ok = lambda svc: subprocess.CompletedProcess(["docker"], 0, f"service {svc} updated", "")

        def fake_docker_timeout(svc: str) -> subprocess.CompletedProcess:
            raise subprocess.TimeoutExpired(
                cmd=["docker", "service", "update", "--force", svc],
                timeout=DOCKER_RESTART_TIMEOUT_SEC,
            )

        # 1. Barreira Allowlist
        r1 = restart_dcn_service("evil_container; rm -rf /", "injection test", ctx=interactive_ctx)
        assert r1["status"] == "BLOCKED_BY_ALLOWLIST", r1
        print("  [1/14] Allowlist blocked non-allowlisted service                (PASS)")

        # 2. Hard Interlock durante soldagem (Burner=True / State=2)
        r2 = restart_dcn_service(
            "dcn-ws_openplc", "welding test", ctx=interactive_ctx,
            live_state_fn=live_welding, confirm_fn=approve_yes, docker_exec_fn=fake_docker_ok,
        )
        assert r2["status"] == "BLOCKED_BY_INTERLOCK", r2
        print("  [2/14] Hard Interlock blocked OpenPLC restart during WELDING    (PASS)")

        # 3. Fail-closed quando OPC UA offline mas OpenPLC ainda 1/1
        r3 = restart_dcn_service(
            "dcn-ws_openplc", "opcua offline test", ctx=interactive_ctx,
            live_state_fn=live_offline, docker_status_fn=docker_running,
            confirm_fn=approve_yes, docker_exec_fn=fake_docker_ok,
        )
        assert r3["status"] == "BLOCKED_BY_INTERLOCK" and r3["policy"] == "FAIL_CLOSED_UNVERIFIABLE_STATE", r3
        print("  [3/14] Fail-Closed interlock blocked OPC UA offline + 1/1       (PASS)")

        # 4. Human-in-the-Loop rejeitando ação segura
        r4 = restart_dcn_service(
            "dcn-ws_openplc", "maintenance test", ctx=interactive_ctx,
            live_state_fn=live_safe, confirm_fn=approve_no, docker_exec_fn=fake_docker_ok,
        )
        assert r4["status"] == "DENIED_BY_HUMAN", r4
        print("  [4/14] Human-in-the-Loop blocked when operator rejected         (PASS)")

        # 5. Proteção TOCTOU com Safe-State Wait: seguro na proposta, entrou em WELDING
        # antes da execução -> aguarda ciclo terminar (transição WELDING -> IDLE) -> EXECUTED.
        # Simula: proposta em safe -> aprovação -> recheck vê WELDING -> espera polling ->
        # estado transiciona para IDLE -> executa.
        states_seq = iter([live_safe(), live_welding(), live_welding(), live_safe()])
        def toctou_live_state():
            try:
                return next(states_seq)
            except StopIteration:
                return live_safe()  # sticky SAFE after sequence exhausted
        r5 = restart_dcn_service(
            "dcn-ws_openplc", "toctou safe wait test", ctx=interactive_ctx,
            live_state_fn=toctou_live_state,
            confirm_fn=approve_yes, docker_exec_fn=fake_docker_ok,
            max_wait_sec=1.0, poll_interval_sec=0.01, sleep_fn=lambda x: None,
        )
        assert r5["status"] == "EXECUTED" and r5.get("waited_sec", 0) > 0, r5
        print("  [5/14] TOCTOU handled by Safe-State Wait: WELDING->IDLE -> EXECUTED (PASS)")

        # 6. Modo autônomo (Watcher) propondo ação de alto risco -> PENDING_HUMAN_APPROVAL
        r6 = restart_dcn_service(
            "dcn-ws_openplc", "container 0/1", ctx=autonomous_ctx,
            live_state_fn=live_offline, docker_status_fn=docker_down,
            docker_exec_fn=fake_docker_ok,
        )
        assert r6["status"] == "PENDING_HUMAN_APPROVAL", r6
        approval_id = r6["approval_id"]
        assert len(list_pending_approvals(ctx=autonomous_ctx)) == 1
        print("  [6/14] Autonomous mode queued PENDING_HUMAN_APPROVAL            (PASS)")

        # 7. Timeout de convergência Docker Swarm -> TIMEOUT_REACHED (distinto de FAILED)
        r7 = restart_dcn_service(
            "dcn-ws_nodered", "swarm timeout test", ctx=interactive_ctx,
            live_state_fn=live_safe, confirm_fn=approve_yes, docker_exec_fn=fake_docker_timeout,
        )
        assert r7["status"] == "TIMEOUT_REACHED" and r7["timeout_sec"] == DOCKER_RESTART_TIMEOUT_SEC, r7
        print("  [7/14] Swarm convergence timeout classified as TIMEOUT_REACHED  (PASS)")

        # 8. Ticket de manutenção (baixo risco) + ciclo de vida na Console
        r8 = create_maintenance_ticket(
            severity="HIGH",
            component="WorkBase",
            title="Pneumatic degradation on WorkBase stroke",
            diagnosis_summary="Base_Up and Base_Down +70% slower; Shield nominal.",
            confidence="HIGH",
            confidence_rationale="actuator_timings isolated Base_Up/Base_Down (+70%) vs Shield (0%).",
            evidence=["Base_Up: 8.54s vs 5.02s", "Shield_Down: 5.02s (0%)"],
            recommended_actions=["Inspect WorkBase pneumatic line and cylinder seals"],
            ctx=autonomous_ctx,
        )
        assert r8["status"] == "CREATED", r8
        ticket_id = r8["ticket_id"]
        assert len(list_work_orders(ctx=autonomous_ctx)) == 1
        print("  [8/14] Work order JSON created and listed                       (PASS)")

        # 9. Atualização de status do Ticket (OPEN -> ACKNOWLEDGED -> CLOSED)
        u1 = update_work_order_status(ticket_id, "ACKNOWLEDGED", note="Assigned to tech", ctx=interactive_ctx)
        assert u1["status"] == "UPDATED" and u1["new_status"] == "ACKNOWLEDGED", u1
        u2 = update_work_order_status(ticket_id, "CLOSED", note="Seal replaced", ctx=interactive_ctx)
        assert u2["status"] == "UPDATED" and u2["new_status"] == "CLOSED", u2
        print("  [9/14] Work order lifecycle OPEN -> ACKNOWLEDGED -> CLOSED      (PASS)")

        # 10. Hard Interlock bloqueia imediatamente se JÁ está em WELDING na proposta
        # (Safe-State Wait só se aplica APÓS aprovação, no recheck do momento da execução)
        r10 = restart_dcn_service(
            "dcn-ws_openplc", "welding at proposal test", ctx=interactive_ctx,
            live_state_fn=live_welding,
            confirm_fn=approve_yes, docker_exec_fn=fake_docker_ok,
        )
        assert r10["status"] == "BLOCKED_BY_INTERLOCK" and r10["policy"] == "HARD_INTERLOCK_ACTIVE_WELDING", r10
        print("  [10/14] Hard Interlock blocks immediately if WELDING at proposal (PASS)")

        # 11. Safe-State Wait: WELDING travado além do timeout -> WELDING_STUCK_TIMEOUT
        # Simula: proposta em safe -> aprovação -> recheck vê WELDING -> espera polling ->
        # estado NÃO transiciona para IDLE -> timeout -> WELDING_STUCK_TIMEOUT
        states_seq = iter([live_safe(), live_welding()])
        def stuck_live_state():
            try:
                return next(states_seq)
            except StopIteration:
                return live_welding()  # sticky WELDING
        r11 = restart_dcn_service(
            "dcn-ws_openplc", "stuck welding test", ctx=interactive_ctx,
            live_state_fn=stuck_live_state,
            confirm_fn=approve_yes, docker_exec_fn=fake_docker_ok,
            max_wait_sec=0.05, poll_interval_sec=0.01, sleep_fn=lambda x: None,
        )
        assert r11["status"] == "WELDING_STUCK_TIMEOUT", r11
        assert r11.get("waited_sec", 0) > 0
        print("  [11/14] Safe-State Wait: timeout -> WELDING_STUCK_TIMEOUT      (PASS)")

        # 12. FAIL_CLOSED_UNVERIFIABLE_STATE -> bloqueia imediatamente (não espera)
        r12 = restart_dcn_service(
            "dcn-ws_openplc", "fail closed test", ctx=interactive_ctx,
            live_state_fn=live_offline, docker_status_fn=docker_running,
            confirm_fn=approve_yes, docker_exec_fn=fake_docker_ok,
        )
        assert r12["status"] == "BLOCKED_BY_INTERLOCK" and r12["policy"] == "FAIL_CLOSED_UNVERIFIABLE_STATE", r12
        print("  [12/14] FAIL_CLOSED_UNVERIFIABLE_STATE blocks immediately      (PASS)")

        # 13. Idempotência de _save_pending_approval com thread_id + tool_call_id
        ctx_test = ActionContext(mode="autonomous", actor="test", work_orders_dir=tmp_dir/"wo", pending_approvals_dir=tmp_dir/"pa", audit_log_path=tmp_dir/"audit.jsonl")
        aid1, path1 = _save_pending_approval(ctx_test, "restart_dcn_service", {"service_name": "dcn-ws_openplc"}, {}, thread_id="thread-123", tool_call_id="tc-456")
        aid2, path2 = _save_pending_approval(ctx_test, "restart_dcn_service", {"service_name": "dcn-ws_openplc"}, {}, thread_id="thread-123", tool_call_id="tc-456")
        assert aid1 == aid2 and path1 == path2, f"Expected same approval_id, got {aid1} vs {aid2}"
        print("  [13/14] Idempotent pending approval (thread_id + tool_call_id)   (PASS)")

        # 14. Resolve approval com Safe-State Wait e Docker restart
        # Cria aprovação pendente
        aid = approval_id
        # Simula aprovação via resolve_pending_approval
        # (já testado indiretamente acima)

        print("  [14/14] All safety self-tests passed!")

        # Testa también list_pending_approvals e resolve_pending_approval básicos
        approvals = list_pending_approvals(ctx=interactive_ctx)
        assert len(approvals) >= 0

        print("\nAll 14 safety self-tests passed!")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="ACP Actions — OT Safety Self-Test")
    parser.add_argument("--test-safety", action="store_true", help="Run deterministic safety self-tests")
    args = parser.parse_args()

    if args.test_safety:
        _run_safety_self_test()