"""
ACP Management Console — Interface Web de Gestão (Nível 3 MOM/APM) da camada ACP.

Papel na arquitetura Purdue / O-PAS:
  - Separada da HMI local de operação (Node-RED na porta :1881, Nível 2 / DCN).
  - Roda na camada ACP (porta :8090, Nível 3) usando o padrão **Contrato Universal
    de Frota + Adaptador por DCN (`DCNAssetAdapter`)**: a interface e os fluxos de
    Work Orders, Aprovações HITL, Incidentes e Auditoria são agnósticos ao processo
    físico, permitindo registrar múltiplos DCNs heterogêneos sem reescrever a UI.

Segurança OT:
  - Este servidor web NUNCA duplica nem burla regras de segurança: todas as ações
    de escrita delegam diretamente para `ACP/actions.py` (Single Source of Truth).

Como rodar:
    ./.venv/bin/python ACP/console.py
    # Acesse: http://localhost:8090

Self-test HTTP ponta a ponta (sem Docker, OPC UA ou LLM):
    ./.venv/bin/python ACP/console.py --test-api
"""

import argparse
import asyncio
import json
import logging
import os
import socket
import subprocess
import tempfile
import threading
import time
import uuid
import urllib.error
import urllib.request
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable

import uvicorn
from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

# Permite rodar tanto `python ACP/console.py` quanto `python -m ACP.console`
try:
    from ACP.actions import (
        ActionContext,
        create_maintenance_ticket,
        evaluate_restart_interlock,
        list_pending_approvals,
        list_work_orders,
        read_audit_log,
        resolve_pending_approval,
        restart_dcn_service,
        update_work_order_status,
    )
    from ACP.agent import (
        CHECKPOINT_DB_PATH,
        _connect_chat_db,
        _normalize_ui_messages,
        _upsert_thread_metadata,
        get_thread,
        list_visible_threads,
        run_detailed,
        seed_incident_thread_if_needed,
    )
    from ACP.tools import (
        DCN_ID,
        INCIDENTS_DIR,
        OPCUA_ENDPOINT,
        _parse_incident_markdown,
        get_docker_status,
        get_live_machine_state,
        get_recent_cycles,
        get_state_statistics,
    )
except ImportError:
    from actions import (
        ActionContext,
        create_maintenance_ticket,
        evaluate_restart_interlock,
        list_pending_approvals,
        list_work_orders,
        read_audit_log,
        resolve_pending_approval,
        restart_dcn_service,
        update_work_order_status,
    )
    from agent import (
        CHECKPOINT_DB_PATH,
        _connect_chat_db,
        _normalize_ui_messages,
        _upsert_thread_metadata,
        get_thread,
        list_visible_threads,
        run_detailed,
        seed_incident_thread_if_needed,
    )
    from tools import (
        DCN_ID,
        INCIDENTS_DIR,
        OPCUA_ENDPOINT,
        _parse_incident_markdown,
        get_docker_status,
        get_live_machine_state,
        get_recent_cycles,
        get_state_statistics,
    )

UI_DIR = Path(__file__).resolve().parent / "console_ui"
DEFAULT_HOST = "0.0.0.0"
DEFAULT_PORT = 8090
LOCAL_HMI_URL = "http://localhost:1881/dashboard/page1"


# ---------------------------------------------------------------------------
# Adaptador de Ativo DCN (padrão Fleet-first para múltiplos DCNs heterogêneos)
# ---------------------------------------------------------------------------
@dataclass
class DCNAssetAdapter:
    """
    Representa um DCN registrado na frota ACP.
    Cada tipo de planta/máquina conecta seus próprios coletores e regras de
    intertravamento mantendo o mesmo contrato universal para a Console Nível 3.
    """
    dcn_id: str
    name: str
    asset_type: str
    area: str
    hmi_url: str | None = None
    controllable_services: tuple[str, ...] = ("dcn-ws_openplc", "dcn-ws_nodered")
    live_state_fn: Callable[[], dict[str, Any]] = get_live_machine_state
    stats_fn: Callable[[], dict[str, Any]] = get_state_statistics
    cycles_fn: Callable[[int], dict[str, Any]] = get_recent_cycles
    docker_status_fn: Callable[[int], dict[str, Any]] = get_docker_status
    docker_exec_fn: Callable[[str], subprocess.CompletedProcess] | None = None


def default_fleet_adapters() -> list[DCNAssetAdapter]:
    """Frota padrão registrada nesta instalação (hoje 1 ativo: Welding Station)."""
    return [
        DCNAssetAdapter(
            dcn_id=DCN_ID,
            name="Welding Station 01",
            asset_type="Welding Station",
            area="Line A · Assembly",
            hmi_url=LOCAL_HMI_URL,
            controllable_services=("dcn-ws_openplc", "dcn-ws_nodered"),
        )
    ]


# ---------------------------------------------------------------------------
# Modelos de requisição (validação automática via Pydantic)
# ---------------------------------------------------------------------------
class WorkOrderStatusUpdate(BaseModel):
    status: str = Field(..., description="Target status: OPEN, ACKNOWLEDGED, or CLOSED")
    note: str = Field(default="", max_length=500)
    operator: str = Field(default="acp_console_operator", max_length=80)


class ApprovalDecisionRequest(BaseModel):
    decision: str = Field(..., description="Operator decision: APPROVE or REJECT")
    note: str = Field(default="", max_length=500)
    operator: str = Field(default="acp_console_operator", max_length=80)
    max_wait_sec: float | None = Field(default=None, description="Override default Safe-State Wait timeout (seconds)")
    poll_interval_sec: float | None = Field(default=None, description="Override default Safe-State Wait poll interval (seconds)")


def _now_utc_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _build_opcua_status(live: dict[str, Any] | None) -> dict[str, Any]:
    """Constrói o objeto explícito de conectividade OPC UA a partir do snapshot live."""
    if not live:
        return {
            "online": False,
            "endpoint": OPCUA_ENDPOINT,
            "latency_ms": None,
            "last_read_utc": None,
            "error": "No DCN adapters registered",
        }
    online = "error" not in live
    return {
        "online": online,
        "endpoint": live.get("endpoint") or OPCUA_ENDPOINT,
        "latency_ms": live.get("latency_ms") if online else None,
        "last_read_utc": live.get("server_time_utc"),
        "error": None if online else (live.get("details") or live.get("error")),
    }


def _detect_local_services() -> dict[str, dict[str, Any]]:
    """Detecta processos locais Historian e Watcher lendo `/proc/*/cmdline` (sem subprocesso)."""
    result: dict[str, dict[str, Any]] = {
        "historian": {"online": False, "pid": None},
        "watcher": {"online": False, "pid": None, "mode": None},
    }
    proc_dir = Path("/proc")
    if not proc_dir.exists():
        return result

    current_pid = os.getpid()
    try:
        entries = list(proc_dir.iterdir())
    except OSError:
        return result

    for entry in entries:
        if not entry.name.isdigit():
            continue
        pid = int(entry.name)
        if pid == current_pid:
            continue

        try:
            raw = (entry / "cmdline").read_bytes()
        except OSError:
            continue
        if not raw:
            continue

        args = [arg for arg in raw.decode("utf-8", errors="ignore").split("\x00") if arg]
        if not args or "python" not in Path(args[0]).name.lower():
            continue

        if not result["historian"]["online"] and any(
            arg == "historian.py" or arg.endswith("/historian.py") for arg in args[1:]
        ):
            result["historian"] = {"online": True, "pid": pid}

        if not result["watcher"]["online"] and any(
            arg == "watcher.py" or arg.endswith("/watcher.py") for arg in args[1:]
        ):
            mode = "dry-run" if "--dry-run" in args[1:] else "active"
            result["watcher"] = {"online": True, "pid": pid, "mode": mode}

        if result["historian"]["online"] and result["watcher"]["online"]:
            break

    return result


def _build_infra_status(
    opcua_status: dict[str, Any],
    local_services: dict[str, Any] | None,
    last_telemetry_age_sec: float | None = None,
) -> dict[str, Any]:
    """Monta o bloco consolidado `infra` (OPC UA, Historian e Watcher) para `/api/fleet`."""
    services = local_services or {}
    hist = services.get("historian") or {}
    watch = services.get("watcher") or {}

    hist_online = bool(hist.get("online"))
    watch_online = bool(watch.get("online"))

    return {
        "opcua": opcua_status,
        "historian": {
            "online": hist_online,
            "pid": hist.get("pid") if hist_online else None,
            "last_telemetry_age_sec": last_telemetry_age_sec,
            "error": None if hist_online else "Historian process not running",
        },
        "watcher": {
            "online": watch_online,
            "pid": watch.get("pid") if watch_online else None,
            "mode": watch.get("mode") if watch_online else None,
            "error": None if watch_online else "Watcher process not running",
        },
    }


def _list_incidents_in_dir(
    incidents_dir: Path,
    limit: int = 30,
    dcn_id: str | None = None,
) -> dict[str, Any]:
    """Lista relatórios `.md` de incidentes do mais recente para o mais antigo."""
    safe_limit = max(1, min(int(limit), 100))
    if not incidents_dir.exists():
        return {"total_incidents_stored": 0, "items": []}

    files = sorted(incidents_dir.glob("*.md"), reverse=True)
    parsed = [_parse_incident_markdown(f) for f in files]
    if dcn_id:
        parsed = [item for item in parsed if item.get("dcn_id") == dcn_id]
    return {
        "total_incidents_stored": len(parsed),
        "items": parsed[:safe_limit],
    }


def _compute_asset_snapshot(
    adapter: DCNAssetAdapter,
    live: dict[str, Any],
    stats: dict[str, Any],
    docker: dict[str, Any],
    work_orders: list[dict[str, Any]],
    approvals: list[dict[str, Any]],
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    """
    Traduz telemetria específica do DCN para o Contrato Universal de Frota (Nível 3):
    saúde agregada, fase operacional, KPIs genéricos e prévia de intertravamentos.
    """
    opcua_ok = "error" not in live
    services = docker.get("services") or []
    running_services = sum(1 for s in services if str(s.get("replicas", "")).startswith("1/"))
    total_services = len(services)

    # Verifica degradação recente nos subsistemas/atuadores
    timings = stats.get("actuator_timings") or []
    peak_entry = max(timings, key=lambda t: abs(float(t.get("delta_pct", 0.0))), default=None)
    max_drift = abs(float(peak_entry.get("delta_pct", 0.0))) if peak_entry else 0.0
    signed_max_drift = round(float(peak_entry.get("delta_pct", 0.0)), 1) if peak_entry else 0.0
    subsystems_preview = [
        {
            "name": item.get("stroke"),
            "phase": f"State {item.get('state')}",
            "baseline_sec": item.get("baseline_median_sec"),
            "recent_sec": item.get("recent_median_sec"),
            "drift_pct": item.get("delta_pct"),
            "samples": item.get("samples"),
        }
        for item in timings
    ]

    if not opcua_ok and total_services == 0:
        health = "OFFLINE"
        operating_state = "OFFLINE"
    elif not opcua_ok:
        health = "WARNING"
        operating_state = "TELEMETRY_UNREACHABLE"
    elif total_services > 0 and running_services < total_services:
        health = "DEGRADED"
        operating_state = str(live.get("machine_state_name", "UNKNOWN"))
    elif max_drift >= 35.0:
        health = "DEGRADED"
        operating_state = str(live.get("machine_state_name", "UNKNOWN"))
    else:
        health = "NOMINAL"
        operating_state = str(live.get("machine_state_name", "UNKNOWN"))

    burner_on = bool(live.get("actuators", {}).get("Burner", False)) if opcua_ok else False
    safety_alert = (
        "Burner active — controller restart interlocked" if burner_on else None
    )

    # KPIs universais (qualquer tipo de máquina pode preencher esta lista)
    kpis: list[dict[str, Any]] = []
    base_tph = stats.get("baseline_throughput_pieces_per_hour")
    rec_tph = stats.get("recent_throughput_pieces_per_hour")
    if base_tph:
        tph_drift = round(((float(rec_tph) - float(base_tph)) / float(base_tph)) * 100.0, 1)
        kpis.append(
            {
                "label": "Throughput",
                "value": f"{rec_tph}",
                "unit": "pcs/h",
                "baseline": f"{base_tph} pcs/h",
                "drift_pct": tph_drift,
                "status": "degraded" if tph_drift <= -15.0 else "nominal",
            }
        )
    else:
        kpis.append(
            {"label": "Throughput", "value": "—", "unit": "pcs/h", "baseline": "—", "drift_pct": 0.0, "status": "neutral"}
        )

    base_cycle = stats.get("baseline_full_cycle_sec")
    rec_cycle = stats.get("recent_full_cycle_sec")
    if base_cycle:
        cyc_drift = round(((float(rec_cycle) - float(base_cycle)) / float(base_cycle)) * 100.0, 1)
        kpis.append(
            {
                "label": "Cycle Time",
                "value": f"{rec_cycle}",
                "unit": "s",
                "baseline": f"{base_cycle}s",
                "drift_pct": cyc_drift,
                "status": "degraded" if cyc_drift >= 15.0 else "nominal",
            }
        )
    else:
        kpis.append(
            {"label": "Cycle Time", "value": "—", "unit": "s", "baseline": "—", "drift_pct": 0.0, "status": "neutral"}
        )

    svc_status = "nominal" if total_services > 0 and running_services == total_services else (
        "offline" if total_services == 0 else "degraded"
    )
    kpis.append(
        {
            "label": "Services",
            "value": f"{running_services}/{total_services}" if total_services else "0/0",
            "unit": "online",
            "baseline": f"{len(adapter.controllable_services)} expected",
            "drift_pct": None,
            "status": svc_status,
        }
    )

    asset_tickets = [t for t in work_orders if t.get("dcn_id", DCN_ID) == adapter.dcn_id]
    asset_approvals = [a for a in approvals if a.get("dcn_id", DCN_ID) == adapter.dcn_id]

    cached_live = lambda: live
    cached_docker = lambda _tail=0: docker
    interlocks = [
        {
            "service_name": svc_name,
            **evaluate_restart_interlock(
                svc_name, live_state_fn=cached_live, docker_status_fn=cached_docker
            ),
        }
        for svc_name in adapter.controllable_services
    ]

    summary = {
        "dcn_id": adapter.dcn_id,
        "name": adapter.name,
        "asset_type": adapter.asset_type,
        "area": adapter.area,
        "hmi_url": adapter.hmi_url,
        "health": health,
        "operating_state": operating_state,
        "safety_alert": safety_alert,
        "last_telemetry_age_sec": stats.get("last_telemetry_age_sec"),
        "max_drift_pct": signed_max_drift,
        "total_cycles_recorded": int(stats.get("total_cycles_recorded") or 0),
        "subsystems": subsystems_preview,
        "kpis": kpis,
        "counts": {
            "open_tickets": sum(1 for t in asset_tickets if t.get("status") == "OPEN"),
            "total_tickets": len(asset_tickets),
            "pending_approvals": sum(
                1 for a in asset_approvals if a.get("status") == "PENDING_HUMAN_APPROVAL"
            ),
        },
    }
    return summary, interlocks


# ---------------------------------------------------------------------------
# Factory da aplicação FastAPI (facilita injeção de dependências em testes)
# ---------------------------------------------------------------------------
def create_app(
    ctx: ActionContext | None = None,
    incidents_dir: Path = INCIDENTS_DIR,
    fleet_adapters: list[DCNAssetAdapter] | None = None,
    chat_db_path: Path | None = None,
    chat_runner: Callable | None = None,
    local_services_fn: Callable[[], dict[str, Any]] | None = None,
) -> FastAPI:
    """Cria a instância FastAPI da ACP Management Console.

    `chat_db_path` sobrescreve o caminho do SQLite de threads do chat
    (padrão: `ACP/agent_memory.sqlite`). `chat_runner` permite injetar um
    executador de turno substituto (ex.: fake sem LLM) para testes.
    `local_services_fn` permite injetar detector de processos locais em testes.
    """
    active_ctx = ctx or ActionContext(mode="interactive", actor="acp_console")
    adapters = fleet_adapters if fleet_adapters is not None else default_fleet_adapters()
    adapter_by_id = {a.dcn_id: a for a in adapters}
    chat_db = chat_db_path or CHECKPOINT_DB_PATH
    services_detector = local_services_fn if local_services_fn is not None else _detect_local_services

    app = FastAPI(
        title="Vision ACP — Operations Console",
        description="Level 3 MOM/APM Web Console for multi-DCN Fleet Supervision, Work Orders, HITL Approvals, and Audit Trail.",
        version="1.1.0",
    )

    if UI_DIR.exists():
        app.mount("/static", StaticFiles(directory=str(UI_DIR)), name="static")

    @app.get("/", include_in_schema=False)
    async def serve_index() -> FileResponse:
        index_path = UI_DIR / "index.html"
        if not index_path.exists():
            raise HTTPException(status_code=404, detail="Console UI assets not found.")
        return FileResponse(index_path)

    async def _collect_asset_raw(adapter: DCNAssetAdapter, tail_logs: int = 0) -> tuple[dict, dict, dict, dict]:
        # Coleta concorrente em worker threads para não bloquear o event loop do FastAPI
        live, stats, cycles, docker = await asyncio.gather(
            asyncio.to_thread(adapter.live_state_fn),
            asyncio.to_thread(adapter.stats_fn),
            asyncio.to_thread(adapter.cycles_fn, 10),
            asyncio.to_thread(adapter.docker_status_fn, tail_logs),
        )
        return live, stats, cycles, docker

    @app.get("/api/fleet")
    async def api_fleet() -> dict[str, Any]:
        work_orders = list_work_orders(ctx=active_ctx)
        approvals = list_pending_approvals(ctx=active_ctx)
        audit_entries = read_audit_log(limit=500, ctx=active_ctx)
        incidents_info = _list_incidents_in_dir(incidents_dir, limit=1)

        asset_summaries: list[dict[str, Any]] = []
        interlocks_by_asset: dict[str, list[dict[str, Any]]] = {}
        primary_live: dict[str, Any] | None = None

        for adapter in adapters:
            live, stats, _cycles, docker = await _collect_asset_raw(adapter, tail_logs=0)
            if primary_live is None:
                primary_live = live
            summary, interlocks = _compute_asset_snapshot(
                adapter, live, stats, docker, work_orders, approvals
            )
            asset_summaries.append(summary)
            interlocks_by_asset[adapter.dcn_id] = interlocks

        online_count = sum(1 for a in asset_summaries if a["health"] != "OFFLINE")
        opcua_status = _build_opcua_status(primary_live)
        local_services = await asyncio.to_thread(services_detector)
        last_telemetry_age_sec = (
            asset_summaries[0].get("last_telemetry_age_sec") if asset_summaries else None
        )
        return {
            "server_time_utc": _now_utc_iso(),
            "opcua": opcua_status,
            "infra": _build_infra_status(opcua_status, local_services, last_telemetry_age_sec),
            "summary": {
                "total_assets": len(asset_summaries),
                "online_assets": online_count,
                "open_tickets": sum(1 for t in work_orders if t.get("status") == "OPEN"),
                "total_tickets": len(work_orders),
                "pending_approvals": sum(
                    1 for a in approvals if a.get("status") == "PENDING_HUMAN_APPROVAL"
                ),
                "total_incidents": incidents_info["total_incidents_stored"],
                "audit_events": len(audit_entries),
            },
            "assets": asset_summaries,
            "interlocks_by_asset": interlocks_by_asset,
        }

    @app.get("/api/assets/{dcn_id}")
    async def api_asset_detail(dcn_id: str) -> dict[str, Any]:
        adapter = adapter_by_id.get(dcn_id)
        if adapter is None:
            raise HTTPException(status_code=404, detail=f"Asset '{dcn_id}' is not registered.")

        work_orders = list_work_orders(ctx=active_ctx)
        approvals = list_pending_approvals(ctx=active_ctx)
        live, stats, cycles, docker = await _collect_asset_raw(adapter, tail_logs=10)
        summary, interlocks = _compute_asset_snapshot(
            adapter, live, stats, docker, work_orders, approvals
        )

        # Normaliza subsistemas e fases de processo para tabelas genéricas na UI
        subsystems = [
            {
                "name": item.get("stroke"),
                "phase": f"State {item.get('state')}",
                "baseline_sec": item.get("baseline_median_sec"),
                "recent_sec": item.get("recent_median_sec"),
                "drift_pct": item.get("delta_pct"),
                "samples": item.get("samples"),
            }
            for item in (stats.get("actuator_timings") or [])
        ]

        return {
            "server_time_utc": _now_utc_iso(),
            "opcua": _build_opcua_status(live),
            "asset": summary,
            "subsystems": subsystems,
            "process_phases": stats.get("states") or [],
            "total_cycles_recorded": stats.get("total_cycles_recorded", 0),
            "total_telemetry_rows": stats.get("total_telemetry_rows", 0),
            "recent_events": cycles,
            "live_signals": live,
            "runtime": docker,
            "interlocks": interlocks,
        }

    @app.get("/api/work-orders")
    async def api_list_work_orders(dcn_id: str | None = Query(default=None)) -> dict[str, Any]:
        items = list_work_orders(ctx=active_ctx)
        if dcn_id:
            items = [t for t in items if t.get("dcn_id") == dcn_id]
        return {"count": len(items), "items": items}

    @app.patch("/api/work-orders/{ticket_id}")
    async def api_update_work_order(ticket_id: str, body: WorkOrderStatusUpdate) -> JSONResponse:
        res = update_work_order_status(
            ticket_id=ticket_id,
            new_status=body.status,
            note=body.note,
            operator=body.operator,
            ctx=active_ctx,
        )
        status_code = 200
        if res["status"] == "INVALID_STATUS":
            status_code = 400
        elif res["status"] == "NOT_FOUND":
            status_code = 404
        return JSONResponse(status_code=status_code, content=res)

    @app.get("/api/approvals")
    async def api_list_approvals(dcn_id: str | None = Query(default=None)) -> dict[str, Any]:
        items = list_pending_approvals(ctx=active_ctx)
        if dcn_id:
            items = [a for a in items if a.get("dcn_id") == dcn_id]
        pending = sum(1 for a in items if a.get("status") == "PENDING_HUMAN_APPROVAL")
        return {"count": len(items), "pending_count": pending, "items": items}

    @app.post("/api/approvals/{approval_id}/decision")
    async def api_resolve_approval(approval_id: str, body: ApprovalDecisionRequest) -> JSONResponse:
        # Localiza o adaptador correspondente ao DCN da solicitação pendente
        records = list_pending_approvals(ctx=active_ctx)
        matching = next(
            (r for r in records if str(r.get("approval_id", "")).upper() == approval_id.strip().upper()),
            None,
        )
        if not matching:
            return JSONResponse(status_code=404, content={"status": "NOT_FOUND", "error": f"Approval '{approval_id}' not found."})

        target_dcn = matching.get("dcn_id", DCN_ID)
        adapter = adapter_by_id.get(target_dcn, adapters[0])

        # Se a aprovação pendente tem thread_id e há checkpoint interrompido,
        # usa resume_approval_thread (LangGraph native HITL) em vez de resolve_pending_approval
        thread_id = matching.get("thread_id")
        use_langgraph_resume = False
        if thread_id:
            # Verifica se há checkpoint com interrupts pendentes
            try:
                from ACP.agent import CHECKPOINT_DB_PATH
                from langgraph.checkpoint.sqlite import SqliteSaver
                with SqliteSaver.from_conn_string(str(CHECKPOINT_DB_PATH)) as saver:
                    cp = saver.get({"configurable": {"thread_id": thread_id}})
                    if cp and cp.interrupts:
                        use_langgraph_resume = True
            except Exception:
                pass  # Fallback para resolve_pending_approval

        if use_langgraph_resume:
            # Usa LangGraph native interrupt/resume
            from ACP.agent import resume_approval_thread
            decision_payload = {
                "decision": body.decision,
                "operator": body.operator,
                "note": body.note,
            }
            kwargs: dict[str, Any] = {
                "thread_id": thread_id,
                "decision_payload": decision_payload,
                "db_path": CHECKPOINT_DB_PATH,
                "max_steps": 10,
                "live_state_fn": adapter.live_state_fn,
                "docker_status_fn": adapter.docker_status_fn,
            }
            if adapter.docker_exec_fn is not None:
                kwargs["docker_exec_fn"] = adapter.docker_exec_fn

            try:
                res = await asyncio.to_thread(resume_approval_thread, **kwargs)
            except Exception as exc:
                return JSONResponse(status_code=500, content={"status": "FAILED", "error": f"Resume failed: {exc}"})

            code = 200
            if res.get("approval_result", {}).get("status") == "WELDING_STUCK_TIMEOUT":
                code = 409
            # Enriquece resposta com thread_id e post_action_diagnosis
            enriched = {
                **res,
                "thread_id": thread_id,
                "post_action_diagnosis": res.get("reply", ""),
            }
            return JSONResponse(status_code=code, content=enriched)

        # Fallback: resolve_pending_approval original (para aprovações sem thread_id ou legadas)
        kwargs: dict[str, Any] = {
            "approval_id": approval_id,
            "decision": body.decision,
            "operator": body.operator,
            "note": body.note,
            "ctx": active_ctx,
            "live_state_fn": adapter.live_state_fn,
            "docker_status_fn": adapter.docker_status_fn,
        }
        if adapter.docker_exec_fn is not None:
            kwargs["docker_exec_fn"] = adapter.docker_exec_fn
        if body.max_wait_sec is not None:
            kwargs["max_wait_sec"] = body.max_wait_sec
        if body.poll_interval_sec is not None:
            kwargs["poll_interval_sec"] = body.poll_interval_sec

        try:
            res = await asyncio.to_thread(resolve_pending_approval, **kwargs)
        except Exception as exc:
            return JSONResponse(status_code=500, content={"status": "FAILED", "error": f"Resolution failed: {exc}"})

        code = 200
        if res["status"] == "INVALID_DECISION":
            code = 400
        elif res["status"] == "NOT_FOUND":
            code = 404
        elif res["status"] in ("ALREADY_RESOLVED", "BLOCKED_BY_INTERLOCK_RECHECK", "BLOCKED_BY_ALLOWLIST"):
            code = 409
        elif res["status"] == "WELDING_STUCK_TIMEOUT":
            code = 409
        return JSONResponse(status_code=code, content=res)

    @app.get("/api/audit")
    async def api_audit_log(
        limit: int = 150,
        dcn_id: str | None = Query(default=None),
    ) -> dict[str, Any]:
        items = read_audit_log(limit=limit, ctx=active_ctx)
        if dcn_id:
            items = [e for e in items if e.get("dcn_id") == dcn_id]
        return {"count": len(items), "items": items}

    @app.get("/api/incidents")
    async def api_list_incidents(
        limit: int = 30,
        dcn_id: str | None = Query(default=None),
    ) -> dict[str, Any]:
        return _list_incidents_in_dir(incidents_dir, limit=limit, dcn_id=dcn_id)

    @app.get("/api/incidents/{filename}")
    async def api_get_incident(filename: str) -> dict[str, Any]:
        # Proteção contra path traversal: aceita apenas nome simples `.md` dentro de incidents_dir
        if "/" in filename or "\\" in filename or ".." in filename or not filename.endswith(".md"):
            raise HTTPException(status_code=400, detail="Invalid incident filename.")
        target = (incidents_dir / filename).resolve()
        if not target.exists() or target.parent != incidents_dir.resolve():
            raise HTTPException(status_code=404, detail=f"Incident report '{filename}' not found.")
        return {
            "file": target.name,
            "meta": _parse_incident_markdown(target),
            "content": target.read_text(encoding="utf-8", errors="replace"),
        }

    # ---------------------------------------------------------------------------
    # Chat interativo (aba AI Agent) — LangGraph + persistência de threads
    # ---------------------------------------------------------------------------
    class ChatMessageRequest(BaseModel):
        message: str = Field(..., min_length=1, description="Texto da mensagem do operador")
        thread_id: str | None = Field(default=None, description="Thread para retomada de conversa")
        incident_id: str | None = Field(default=None, description="Incidente (novo chat ou retomada vinculada)")
        operator: str = Field(default="acp_console_operator", max_length=80)

    def _resolve_incident_file(incident_id: str) -> tuple[Path | None, dict[str, Any] | None]:
        """Localiza o relatório `.md` do incidente por Incident ID ou fallback por stem/filename."""
        if not incidents_dir.exists():
            return None, None
        # 1. correspondência exata pelo cabeçalho **Incident ID:**
        for path in sorted(incidents_dir.glob("*.md")):
            meta = _parse_incident_markdown(path)
            if meta.get("incident_id") == incident_id:
                return path, meta
        # 2. fallback por stem do arquivo (incident-<stem> ou stem bruto)
        stem = incident_id[len("incident-"):] if incident_id.startswith("incident-") else incident_id
        for path in sorted(incidents_dir.glob("*.md")):
            if path.stem == stem:
                return path, _parse_incident_markdown(path)
        # 3. nome de arquivo direto (protegido contra path traversal)
        if "/" not in incident_id and "\\" not in incident_id and ".." not in incident_id:
            direct = (incidents_dir / f"{incident_id}.md").resolve()
            if direct.exists() and direct.parent == incidents_dir.resolve():
                return direct, _parse_incident_markdown(direct)
        return None, None

    def _thread_meta(thread_id: str) -> dict[str, Any] | None:
        with _connect_chat_db(chat_db) as conn:
            row = conn.execute("SELECT * FROM chat_threads WHERE thread_id = ?", (thread_id,)).fetchone()
            return dict(row) if row is not None else None

    @app.get("/api/chat/threads")
    async def api_list_chat_threads() -> dict[str, Any]:
        items = list_visible_threads(chat_db)
        return {"count": len(items), "items": items}

    @app.get("/api/chat/threads/{thread_id}")
    async def api_get_chat_thread(thread_id: str) -> dict[str, Any]:
        data = get_thread(thread_id, chat_db)
        if data is None:
            raise HTTPException(status_code=404, detail=f"Thread '{thread_id}' not found.")
        return data

    @app.get("/api/chat/incidents/{incident_id}")
    async def api_get_chat_incident(incident_id: str) -> dict[str, Any]:
        incident_file, incident_meta = _resolve_incident_file(incident_id)
        if incident_file is None:
            raise HTTPException(status_code=404, detail=f"Incident '{incident_id}' not found.")
        # NÃO marca visible_in_console = 1 apenas por ler o incidente.
        data = get_thread(incident_id, chat_db)
        visible_in_console = 0
        if data is not None:
            visible_in_console = int(data["thread"].get("visible_in_console") or 0)
            messages = data["messages"]
            seeded_from_markdown = False
        else:
            seeded_from_markdown = True
            # Preview: conteúdo do .md como diagnóstico inicial do assistente (não semeia ainda)
            messages = [
                {
                    "role": "assistant",
                    "content": incident_file.read_text(encoding="utf-8", errors="replace"),
                    "tool_calls": [],
                }
            ]
        return {
            "thread_id": incident_id,
            "incident_id": incident_id,
            "incident_file": incident_file.name,
            "incident_meta": incident_meta,
            "seeded_from_markdown": seeded_from_markdown,
            "visible_in_console": bool(visible_in_console),
            "messages": messages,
        }

    @app.post("/api/chat/messages")
    async def api_post_chat_message(body: ChatMessageRequest) -> dict[str, Any]:
        if not body.message or not body.message.strip():
            raise HTTPException(status_code=400, detail="message nao pode estar vazio.")
        message = body.message.strip()
        operator = body.operator or "acp_console_operator"

        runner = chat_runner if chat_runner is not None else run_detailed

        title: str | None = None
        inc_id: str | None = None
        inc_file_path: Path | None = None
        seed_content: str | None = None

        if body.incident_id:
            incident_file, incident_meta = _resolve_incident_file(body.incident_id)
            if incident_file is None:
                raise HTTPException(status_code=404, detail=f"Incident '{body.incident_id}' not found.")
            thread_id = body.incident_id
            inc_id = body.incident_id
            inc_file_path = incident_file
            title = message[:60]
            # Semeia incidentes legados sem checkpoint (contexto do .md antes da mensagem do usuário)
            seed = seed_incident_thread_if_needed(
                thread_id, body.incident_id, incident_file, db_path=chat_db
            )
            seed_content = seed["content"] if seed else None
        elif body.thread_id:
            thread_id = body.thread_id
        else:
            thread_id = f"session-{uuid.uuid4().hex[:12]}"
            title = message[:60]

        runner_kwargs: dict[str, Any] = {
            "thread_id": thread_id,
            "mode": "interactive",
            "actor": operator,
            "source": "console",
            "visible_in_console": True,
            "incident_id": inc_id,
            "incident_file": inc_file_path,
            "title": title,
            "seed_content": seed_content,
        }
        if chat_runner is None:
            runner_kwargs["db_path"] = chat_db

        try:
            result = await asyncio.to_thread(runner, message, **runner_kwargs)
        except HTTPException:
            raise
        except Exception as exc:
            logging.exception("Chat execution failed for thread_id=%s", thread_id)
            raise HTTPException(status_code=502, detail=f"Agent execution failed: {exc}")

        # Garante metadados da thread visiveis no console: o run_detailed grava
        # quando eh o runner real; um runner substituto (testes sem LLM) nao grava.
        # Nao executa se o runner falhou (HTTPException ja foi propagado acima).
        with _connect_chat_db(chat_db) as conn:
            _upsert_thread_metadata(
                conn,
                thread_id,
                title=title,
                source="console",
                incident_id=inc_id,
                incident_file=str(inc_file_path) if inc_file_path else None,
                visible_in_console=True,
                message_count=len(_normalize_ui_messages(result.get("messages", []) or [])),
            )

        thread = _thread_meta(result["thread_id"]) or {}
        return {
            "thread_id": result["thread_id"],
            "thread": {
                "thread_id": result["thread_id"],
                "title": thread.get("title"),
                "source": thread.get("source"),
                "incident_id": thread.get("incident_id"),
                "visible_in_console": int(thread.get("visible_in_console") or 0),
            },
            "reply": result["reply"],
            "tool_calls": result["tool_calls"],
            "messages": result["messages"],
        }

    return app


# ---------------------------------------------------------------------------
# Self-test HTTP ponta a ponta (sem Docker, OPC UA ou LLM)
# ---------------------------------------------------------------------------
def _http_request(
    base_url: str,
    method: str,
    path: str,
    payload: dict[str, Any] | None = None,
) -> tuple[int, Any]:
    url = f"{base_url}{path}"
    data = json.dumps(payload).encode("utf-8") if payload is not None else None
    headers = {"Content-Type": "application/json"} if data is not None else {}
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=5) as resp:
            raw = resp.read().decode("utf-8")
            ctype = resp.headers.get("Content-Type", "")
            return resp.status, json.loads(raw) if "application/json" in ctype else raw
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode("utf-8")
        try:
            return exc.code, json.loads(raw)
        except json.JSONDecodeError:
            return exc.code, raw


def _run_api_self_test() -> None:
    import sqlite3

    with tempfile.TemporaryDirectory() as tmp:
        tmp_dir = Path(tmp)
        test_ctx = ActionContext(
            mode="autonomous",
            actor="test_watcher",
            work_orders_dir=tmp_dir / "work_orders",
            pending_approvals_dir=tmp_dir / "pending_approvals",
            audit_log_path=tmp_dir / "audit_log.jsonl",
        )
        inc_dir = tmp_dir / "incidents"
        inc_dir.mkdir(parents=True, exist_ok=True)
        # Incidente LEGADO (sem cabeçalho **Incident ID:**) -> incident_id derivado do stem
        (inc_dir / "20261126_120000_slow_degradation.md").write_text(
            "# Incident Report — slow_degradation\n\n"
            "- **Timestamp:** 2026-11-26 12:00:00\n"
            "- **Deterministic Trigger:** State 1 median 8.54s\n\n"
            "---\n\n### Summary\nBase_Up actuator degraded by +70%.\n",
            encoding="utf-8",
        )
        # Incidente NOVO com cabeçalho **Incident ID:** (formato do watcher)
        (inc_dir / "20261215_010530_slow_degradation-state_1.md").write_text(
            "# Incident Report — slow_degradation\n\n"
            "- **Asset:** `DCN-WS`\n"
            "- **Incident ID:** incident-20261215_010530-slow_degradation-state_1\n"
            "- **Timestamp:** 2026-12-15 01:05:30\n"
            "- **Deterministic Trigger:** State 1 median 8.54s\n\n"
            "---\n\n### Summary\nShield_Down stroke degradado.\n",
            encoding="utf-8",
        )
        chat_db = tmp_dir / "chat.sqlite"
        runner_calls: list[dict[str, Any]] = []

        def fake_runner(
            message: str,
            *,
            thread_id: str | None = None,
            mode: str = "interactive",
            actor: str = "acp_agent",
            source: str | None = None,
            visible_in_console: bool | None = None,
            incident_id: str | None = None,
            incident_file: str | Path | None = None,
            title: str | None = None,
            seed_content: str | None = None,
            **kwargs: Any,
        ) -> dict[str, Any]:
            runner_calls.append(
                {
                    "message": message,
                    "thread_id": thread_id,
                    "mode": mode,
                    "actor": actor,
                    "source": source,
                    "visible_in_console": visible_in_console,
                    "incident_id": incident_id,
                    "incident_file": str(incident_file) if incident_file else None,
                    "title": title,
                    "seed_content": seed_content,
                }
            )
            return {
                "thread_id": thread_id,
                "reply": f"ECO[{actor}]: {message}",
                "tool_calls": [],
                "messages": [
                    {"role": "user", "content": message},
                    {"role": "assistant", "content": f"ECO[{actor}]: {message}"},
                ],
            }

        # Semeia 1 ticket e 1 aprovação pendente usando o motor real (`ACP/actions.py`)
        ticket = create_maintenance_ticket(
            severity="HIGH",
            component="WorkBase",
            title="Base pneumatic degradation",
            diagnosis_summary="Base_Up stroke rose to 8.54s (+70%).",
            confidence="HIGH",
            confidence_rationale="Isolated via actuator_timings vs nominal Shield.",
            evidence=["Base_Up: 8.54s vs 5.02s"],
            recommended_actions=["Inspect pneumatic line"],
            ctx=test_ctx,
        )
        ticket_id = ticket["ticket_id"]

        live_state_holder = {
            "state": {
                "server_time_utc": _now_utc_iso(),
                "endpoint": OPCUA_ENDPOINT,
                "latency_ms": 12.4,
                "dcn_id": DCN_ID,
                "machine_state": 2,
                "machine_state_name": "WELDING",
                "actuators": {"Burner": True, "Base_Rotate": True},
                "sensors": {"Base_Up_Sensor": True, "Shield_Down_Sensor": True},
            }
        }
        fake_docker = lambda tail=0: {
            "server_time_utc": _now_utc_iso(),
            "stack": "dcn-ws",
            "status": "DEPLOYED",
            "running": True,
            "active_services_count": 2,
            "services": [
                {"name": "dcn-ws_openplc", "replicas": "0/1", "image": "soft-plc", "recent_tasks": [], "recent_logs": []},
                {"name": "dcn-ws_nodered", "replicas": "1/1", "image": "nodered", "recent_tasks": [], "recent_logs": []},
            ],
        }
        fake_exec = lambda svc: subprocess.CompletedProcess(["docker"], 0, f"service {svc} updated", "")

        queued = restart_dcn_service(
            "dcn-ws_openplc",
            "Container down 0/1",
            ctx=test_ctx,
            live_state_fn=lambda: {"error": "OPC UA offline"},
            docker_status_fn=fake_docker,
            docker_exec_fn=fake_exec,
        )
        approval_id = queued["approval_id"]

        test_adapter = DCNAssetAdapter(
            dcn_id=DCN_ID,
            name="Welding Station 01",
            asset_type="Welding Station",
            area="Line A · Assembly",
            hmi_url=LOCAL_HMI_URL,
            live_state_fn=lambda: live_state_holder["state"],
            stats_fn=lambda: {
                "baseline_full_cycle_sec": 25.1,
                "recent_full_cycle_sec": 28.6,
                "baseline_throughput_pieces_per_hour": 143.4,
                "recent_throughput_pieces_per_hour": 125.9,
                "last_telemetry_age_sec": 1.2,
                "states": [],
                "actuator_timings": [{"stroke": "Base_Up -> Base_Up_Sensor", "state": 1, "baseline_median_sec": 5.02, "recent_median_sec": 8.54, "delta_pct": 70.1, "samples": 100}],
            },
            cycles_fn=lambda limit=10: {"transitions": [], "has_open_state": False},
            docker_status_fn=fake_docker,
            docker_exec_fn=fake_exec,
        )

        fake_local_services = lambda: {
            "historian": {"online": True, "pid": 1234},
            "watcher": {"online": True, "pid": 1235, "mode": "active"},
        }

        app = create_app(
            ctx=test_ctx,
            incidents_dir=inc_dir,
            fleet_adapters=[test_adapter],
            chat_db_path=chat_db,
            chat_runner=fake_runner,
            local_services_fn=fake_local_services,
        )

        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
        sock.close()

        config = uvicorn.Config(app, host="127.0.0.1", port=port, log_level="error")
        server = uvicorn.Server(config)
        thread = threading.Thread(target=server.run, daemon=True)
        thread.start()

        base_url = f"http://127.0.0.1:{port}"
        for _ in range(40):
            if server.started:
                break
            time.sleep(0.05)

        try:
            # 1. Página HTML principal
            code, html = _http_request(base_url, "GET", "/")
            assert code == 200 and "Vision ACP" in html, (code, len(str(html)))
            print("  [1/14] GET / serves multi-DCN Console UI                        (PASS)")

            # 2. Fleet overview (contrato universal)
            code, fleet = _http_request(base_url, "GET", "/api/fleet")
            assert code == 200 and fleet["summary"]["total_assets"] == 1, fleet
            assert fleet["assets"][0]["health"] == "DEGRADED", fleet["assets"][0]
            assert fleet["interlocks_by_asset"][DCN_ID][0]["passed"] is False, fleet["interlocks_by_asset"]
            assert fleet["opcua"]["online"] is True, fleet["opcua"]
            assert fleet["opcua"]["endpoint"] == OPCUA_ENDPOINT, fleet["opcua"]
            assert fleet["opcua"]["latency_ms"] == 12.4, fleet["opcua"]
            assert fleet["opcua"]["last_read_utc"] is not None, fleet["opcua"]
            assert fleet["opcua"]["error"] is None, fleet["opcua"]
            assert fleet["infra"]["opcua"] == fleet["opcua"], fleet["infra"]
            assert fleet["infra"]["historian"] == {
                "online": True,
                "pid": 1234,
                "last_telemetry_age_sec": 1.2,
                "error": None,
            }, fleet["infra"]["historian"]
            assert fleet["infra"]["watcher"] == {
                "online": True,
                "pid": 1235,
                "mode": "active",
                "error": None,
            }, fleet["infra"]["watcher"]
            offline_status = _build_opcua_status(
                {"server_time_utc": _now_utc_iso(), "error": "Failed to read OPC UA server", "details": "Connection refused"}
            )
            assert offline_status["online"] is False and offline_status["error"] == "Connection refused", offline_status
            assert _build_opcua_status(None)["online"] is False
            offline_infra = _build_infra_status(
                offline_status,
                {"historian": {"online": False, "pid": None}, "watcher": {"online": False, "pid": None, "mode": None}},
                None,
            )
            assert offline_infra["historian"]["online"] is False, offline_infra["historian"]
            assert offline_infra["historian"]["error"] == "Historian process not running", offline_infra["historian"]
            assert offline_infra["watcher"]["online"] is False, offline_infra["watcher"]
            assert offline_infra["watcher"]["mode"] is None, offline_infra["watcher"]
            assert offline_infra["watcher"]["error"] == "Watcher process not running", offline_infra["watcher"]
            print("  [2/14] GET /api/fleet returns universal asset summary           (PASS)")

            # 3. Asset detail + 404 para ativo inexistente
            code, detail = _http_request(base_url, "GET", f"/api/assets/{DCN_ID}")
            assert code == 200 and len(detail["subsystems"]) == 1, detail
            assert detail["opcua"]["online"] is True, detail["opcua"]
            assert detail["opcua"]["endpoint"] == OPCUA_ENDPOINT, detail["opcua"]
            assert detail["opcua"]["latency_ms"] == 12.4, detail["opcua"]
            assert detail["opcua"]["error"] is None, detail["opcua"]
            code_404, _ = _http_request(base_url, "GET", "/api/assets/DCN-UNKNOWN")
            assert code_404 == 404, code_404
            print("  [3/14] GET /api/assets/{dcn_id} returns drill-down + 404 guard  (PASS)")

            # 4. Work order lifecycle PATCH + filtro por dcn_id
            code, upd = _http_request(
                base_url, "PATCH", f"/api/work-orders/{ticket_id}",
                {"status": "ACKNOWLEDGED", "note": "Investigating base cylinder", "operator": "pedro"},
            )
            assert code == 200 and upd["new_status"] == "ACKNOWLEDGED", (code, upd)
            code, wo_filt = _http_request(base_url, "GET", f"/api/work-orders?dcn_id={DCN_ID}")
            assert code == 200 and wo_filt["count"] == 1, wo_filt
            print("  [4/14] PATCH /api/work-orders/{id} + dcn_id filtering           (PASS)")

            # 5. HITL Approve durante WELDING -> Safe-State Wait timeout -> WELDING_STUCK_TIMEOUT (HTTP 409)
            # Passa timeout curto via request body
            code, blocked = _http_request(
                base_url, "POST", f"/api/approvals/{approval_id}/decision",
                {"decision": "APPROVE", "operator": "pedro", "max_wait_sec": 0.05, "poll_interval_sec": 0.01},
            )
            # Com Safe-State Wait, espera ciclo terminar; se não termina -> WELDING_STUCK_TIMEOUT
            assert code == 409 and blocked["status"] == "WELDING_STUCK_TIMEOUT", (code, blocked)
            print("  [5/14] POST /api/approvals/{id}/decision WELDING_STUCK_TIMEOUT  (PASS)")

            # 6. Máquina volta a WAITING_FOR_PIECE -> Approve agora executa (HTTP 200)
            live_state_holder["state"] = {
                "server_time_utc": _now_utc_iso(),
                "dcn_id": DCN_ID,
                "machine_state": 0,
                "machine_state_name": "WAITING_FOR_PIECE",
                "actuators": {"Burner": False},
                "sensors": {},
            }
            code, executed = _http_request(
                base_url, "POST", f"/api/approvals/{approval_id}/decision",
                {"decision": "APPROVE", "operator": "pedro", "note": "Cycle completed"},
            )
            assert code == 200 and executed["status"] == "EXECUTED", (code, executed)
            print("  [6/14] POST /api/approvals/{id}/decision executes in safe state (PASS)")

            # 7. Incidentes + proteção contra path traversal
            code, inc_list = _http_request(base_url, "GET", "/api/incidents")
            assert code == 200 and inc_list["total_incidents_stored"] == 2, inc_list
            code, inc_doc = _http_request(base_url, "GET", "/api/incidents/20261126_120000_slow_degradation.md")
            assert code == 200 and "Base_Up actuator degraded" in inc_doc["content"], inc_doc
            code, _ = _http_request(base_url, "GET", "/api/incidents/..%2Factions.py")
            assert code in (400, 404), code
            print("  [7/14] GET /api/incidents + path traversal guard                (PASS)")

            # 8. Trilha de auditoria completa + filtro por dcn_id
            code, audit = _http_request(base_url, "GET", f"/api/audit?limit=20&dcn_id={DCN_ID}")
            assert code == 200 and audit["count"] == 5, (code, audit)
            print("  [8/14] GET /api/audit returns complete filtered history         (PASS)")

            # --- Chat interativo (aba AI Agent) sem LLM real ---

            # 9. Listagem de threads vazia no início
            code, threads = _http_request(base_url, "GET", "/api/chat/threads")
            assert code == 200 and threads["count"] == 0 and threads["items"] == [], threads
            print("  [9/14] GET /api/chat/threads vazio inicialmente                  (PASS)")

            # 10. Novo chat sem thread_id/incident_id -> session-<12hex>, visível
            code, posted = _http_request(
                base_url, "POST", "/api/chat/messages",
                {"message": "Qual o estado da Base_Up agora?", "operator": "pedro"},
            )
            assert code == 200, (code, posted)
            assert posted["thread_id"].startswith("session-"), posted
            assert len(posted["thread_id"]) == len("session-") + 12, posted
            assert posted["reply"] == "ECO[pedro]: Qual o estado da Base_Up agora?", posted
            assert posted["thread"]["visible_in_console"] == 1, posted
            assert posted["thread"]["title"] == "Qual o estado da Base_Up agora?", posted
            assert posted["thread"]["source"] == "console", posted
            assert posted["thread"]["incident_id"] is None, posted
            session_thread_id = posted["thread_id"]
            assert len(runner_calls) == 1 and runner_calls[0]["visible_in_console"] is True
            assert runner_calls[0]["actor"] == "pedro", runner_calls
            assert runner_calls[0]["seed_content"] is None
            print("  [10/14] POST /api/chat/messages cria nova thread visível       (PASS)")

            # 11. Thread aparece na listagem visível
            code, threads = _http_request(base_url, "GET", "/api/chat/threads")
            assert code == 200 and threads["count"] == 1, threads
            assert threads["items"][0]["thread_id"] == session_thread_id, threads
            assert threads["items"][0]["visible_in_console"] == 1, threads
            print("  [11/14] GET /api/chat/threads lista threads visíveis             (PASS)")

            # 12. Retomada de thread existente garante visible_in_console = 1 e preserva título original
            code, posted2 = _http_request(
                base_url, "POST", "/api/chat/messages",
                {"message": "E o ciclo de soldagem?", "thread_id": session_thread_id, "operator": "pedro"},
            )
            assert code == 200 and posted2["thread_id"] == session_thread_id, (code, posted2)
            assert posted2["thread"]["visible_in_console"] == 1, posted2
            assert posted2["thread"]["title"] == "Qual o estado da Base_Up agora?", posted2
            assert runner_calls[-1]["thread_id"] == session_thread_id
            code, fetched_thread = _http_request(base_url, "GET", f"/api/chat/threads/{session_thread_id}")
            assert code == 200, (code, fetched_thread)
            assert fetched_thread["thread"]["title"] == "Qual o estado da Base_Up agora?", fetched_thread
            print("  [12/14] POST /api/chat/messages retoma thread + preserva titulo  (PASS)")

            # 13. Thread do watcher (source=watcher, visible=0) fica oculta até o console nela
            now_iso = _now_utc_iso()
            with _connect_chat_db(chat_db) as conn:
                conn.execute(
                    "INSERT INTO chat_threads "
                    "(thread_id, title, source, incident_id, incident_file, visible_in_console, message_count, created_at, updated_at) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    ("watcher-thread-1", "Alarme watcher oculto", "watcher", "incident-watcher-1", None, 0, 0, now_iso, now_iso),
                )
                conn.commit()
            code, threads = _http_request(base_url, "GET", "/api/chat/threads")
            assert code == 200 and threads["count"] == 1, threads  # watcher continua oculto
            code, posted3 = _http_request(
                base_url, "POST", "/api/chat/messages",
                {"message": "Sobre esse alarme do watcher...", "thread_id": "watcher-thread-1", "operator": "ana"},
            )
            assert code == 200 and posted3["thread"]["visible_in_console"] == 1, (code, posted3)
            code, threads = _http_request(base_url, "GET", "/api/chat/threads")
            assert code == 200 and threads["count"] == 2, threads  # agora visível
            assert posted3["reply"] == "ECO[ana]: Sobre esse alarme do watcher...", posted3
            print("  [13/14] Thread watcher oculta ate mensagem do console (PASS)")

            # 14. Incidente legado semeado via .md (seeded_from_markdown) e depois visível
            legacy_id = "incident-20261126_120000_slow_degradation"
            code, inc = _http_request(base_url, "GET", f"/api/chat/incidents/{legacy_id}")
            assert code == 200, (code, inc)
            assert inc["thread_id"] == legacy_id and inc["incident_id"] == legacy_id, inc
            assert inc["incident_meta"]["kind"] == "slow_degradation", inc
            assert inc["seeded_from_markdown"] is True, inc
            assert inc["visible_in_console"] is False, inc
            assert "Base_Up actuator degraded" in inc["messages"][0]["content"], inc

            code, posted4 = _http_request(
                base_url, "POST", "/api/chat/messages",
                {"message": "Analise esse incidente legado", "incident_id": legacy_id, "operator": "pedro"},
            )
            assert code == 200, (code, posted4)
            assert posted4["thread_id"] == legacy_id, posted4
            assert posted4["thread"]["visible_in_console"] == 1, posted4
            last_call = runner_calls[-1]
            assert last_call["visible_in_console"] is True, last_call
            assert last_call["incident_id"] == legacy_id, last_call
            assert last_call["seed_content"] is not None and "Base_Up" in last_call["seed_content"], last_call

            # Agora o incidente ja teve mensagem do console: nao e mais apenas preview do markdown
            code, inc2 = _http_request(base_url, "GET", f"/api/chat/incidents/{legacy_id}")
            assert code == 200 and inc2["seeded_from_markdown"] is False, (code, inc2)
            assert inc2["visible_in_console"] is True, inc2
            assert inc2["incident_id"] == legacy_id, inc2
            print("  [14/14] Incidente legado semeado via .md + visivel apos chat   (PASS)")

            # 15. Aprovação HITL LangGraph nativa: interrupt -> resume via POST /api/approvals/{id}/decision
            # Cria aprovação pendente com thread_id que tem checkpoint interrompido
            from ACP.agent import CHECKPOINT_DB_PATH, resume_approval_thread
            from langgraph.checkpoint.sqlite import SqliteSaver
            from langgraph.types import Command, interrupt as lg_interrupt

            # Semeia aprovação pendente com thread_id
            test_thread_id = "hitl-test-thread-1"
            test_approval_id = "APR-HITLTEST1"
            with _connect_chat_db(chat_db) as conn:
                conn.execute(
                    "INSERT INTO chat_threads "
                    "(thread_id, title, source, incident_id, incident_file, visible_in_console, message_count, created_at, updated_at) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    (test_thread_id, "HITL Test", "console", None, None, 1, 0, _now_utc_iso(), _now_utc_iso()),
                )
                conn.commit()

            # Mock do resume_approval_thread para testar a integração
            import ACP.agent as agent_module
            orig_agent_resume = agent_module.resume_approval_thread

            def mock_resume(thread_id, decision_payload, **kwargs):
                assert thread_id == test_thread_id
                assert decision_payload["decision"] == "APPROVE"
                return {
                    "thread_id": thread_id,
                    "reply": "Restart executado com sucesso. Diagnóstico pós-ação: serviço reiniciado.",
                    "tool_calls": [{"name": "restart_dcn_service", "arguments": '{"service_name": "dcn-ws_openplc"}', "result": '{"status": "EXECUTED"}'}],
                    "messages": [
                        {"role": "user", "content": "Aprovar restart"},
                        {"role": "assistant", "content": "Restart executado com sucesso. Diagnóstico pós-ação: serviço reiniciado."},
                    ],
                    "approval_result": {"status": "EXECUTED", "service_name": "dcn-ws_openplc"},
                    "interrupted": False,
                }

            agent_module.resume_approval_thread = mock_resume

            # Mock do SqliteSaver.get para retornar checkpoint com interrupts
            from langgraph.checkpoint.sqlite import SqliteSaver
            orig_get = SqliteSaver.get
            def mock_get(self, config):
                if config.get("configurable", {}).get("thread_id") == test_thread_id:
                    class MockCheckpoint:
                        def __init__(self):
                            self.interrupts = [{"value": {"approval_id": test_approval_id, "thread_id": test_thread_id}}]
                    return MockCheckpoint()
                return None
            SqliteSaver.get = mock_get

            # Cria aprovação pendente com thread_id usando o MESMO contexto do teste (test_ctx)
            from ACP.actions import _save_pending_approval
            real_approval_id, _ = _save_pending_approval(
                test_ctx,
                "restart_dcn_service",
                {"service_name": "dcn-ws_openplc", "reason": "test"},
                {"passed": True, "policy": "SAFE_STATE_VERIFIED_VIA_OPCUA", "reason": "OK"},
                thread_id=test_thread_id,
                tool_call_id="tc-hitl-1",
            )

            code, hitl_res = _http_request(
                base_url, "POST", f"/api/approvals/{real_approval_id}/decision",
                {"decision": "APPROVE", "operator": "pedro", "note": "Aprovado via teste"},
            )
            assert code == 200, (code, hitl_res)
            assert hitl_res["thread_id"] == test_thread_id, hitl_res
            assert "post_action_diagnosis" in hitl_res, hitl_res
            assert "Restart executado com sucesso" in hitl_res["post_action_diagnosis"], hitl_res
            assert hitl_res["approval_result"]["status"] == "EXECUTED", hitl_res

            # Restaura mocks
            SqliteSaver.get = orig_get
            agent_module.resume_approval_thread = orig_agent_resume

            print("  [15/15] POST /api/approvals/{id}/decision resume LangGraph HITL (PASS)")

        finally:
            server.should_exit = True
            thread.join(timeout=3)

    print("\nAll 15 ACP Management Console API checks passed.")


app = create_app()


def main() -> None:
    parser = argparse.ArgumentParser(description="Vision ACP — Operations Console (Level 3 MOM/APM)")
    parser.add_argument("--host", default=DEFAULT_HOST, help=f"Bind host (default: {DEFAULT_HOST})")
    parser.add_argument("--port", type=int, default=DEFAULT_PORT, help=f"Bind port (default: {DEFAULT_PORT})")
    parser.add_argument(
        "--test-api",
        action="store_true",
        help="Run end-to-end HTTP self-test of all Console API endpoints (no Docker/OPC UA/LLM)",
    )
    args = parser.parse_args()

    if args.test_api:
        _run_api_self_test()
        return

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(message)s",
    )
    logging.info("Starting Vision ACP Operations Console at http://localhost:%d", args.port)
    logging.info("Purdue Level 3 (MOM/APM) — decoupled from DCN Local HMI (%s)", LOCAL_HMI_URL)
    uvicorn.run(app, host=args.host, port=args.port, log_level="info")


if __name__ == "__main__":
    main()
