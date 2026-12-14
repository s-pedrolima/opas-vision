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
import socket
import subprocess
import tempfile
import threading
import time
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
    from ACP.tools import (
        DCN_ID,
        INCIDENTS_DIR,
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
    from tools import (
        DCN_ID,
        INCIDENTS_DIR,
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


def _now_utc_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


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
) -> FastAPI:
    """Cria a instância FastAPI da ACP Management Console."""
    active_ctx = ctx or ActionContext(mode="interactive", actor="acp_console")
    adapters = fleet_adapters if fleet_adapters is not None else default_fleet_adapters()
    adapter_by_id = {a.dcn_id: a for a in adapters}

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

        for adapter in adapters:
            live, stats, _cycles, docker = await _collect_asset_raw(adapter, tail_logs=0)
            summary, interlocks = _compute_asset_snapshot(
                adapter, live, stats, docker, work_orders, approvals
            )
            asset_summaries.append(summary)
            interlocks_by_asset[adapter.dcn_id] = interlocks

        online_count = sum(1 for a in asset_summaries if a["health"] != "OFFLINE")
        return {
            "server_time_utc": _now_utc_iso(),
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
        target_dcn = matching.get("dcn_id", DCN_ID) if matching else DCN_ID
        adapter = adapter_by_id.get(target_dcn, adapters[0])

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

        # Executa em worker thread porque `docker service update --force` pode levar até 90s
        res = await asyncio.to_thread(resolve_pending_approval, **kwargs)
        code = 200
        if res["status"] == "INVALID_DECISION":
            code = 400
        elif res["status"] == "NOT_FOUND":
            code = 404
        elif res["status"] in ("ALREADY_RESOLVED", "BLOCKED_BY_INTERLOCK_RECHECK", "BLOCKED_BY_ALLOWLIST"):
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
        (inc_dir / "20261126_120000_slow_degradation.md").write_text(
            "# Incident Report — slow_degradation\n\n"
            "- **Timestamp:** 2026-11-26 12:00:00\n"
            "- **Deterministic Trigger:** State 1 median 8.54s\n\n"
            "---\n\n### Summary\nBase_Up actuator degraded by +70%.\n",
            encoding="utf-8",
        )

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
                "states": [],
                "actuator_timings": [{"stroke": "Base_Up -> Base_Up_Sensor", "state": 1, "baseline_median_sec": 5.02, "recent_median_sec": 8.54, "delta_pct": 70.1, "samples": 100}],
            },
            cycles_fn=lambda limit=10: {"transitions": [], "has_open_state": False},
            docker_status_fn=fake_docker,
            docker_exec_fn=fake_exec,
        )

        app = create_app(ctx=test_ctx, incidents_dir=inc_dir, fleet_adapters=[test_adapter])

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
            print("  [1/8] GET / serves multi-DCN Console UI                        (PASS)")

            # 2. Fleet overview (contrato universal)
            code, fleet = _http_request(base_url, "GET", "/api/fleet")
            assert code == 200 and fleet["summary"]["total_assets"] == 1, fleet
            assert fleet["assets"][0]["health"] == "DEGRADED", fleet["assets"][0]
            assert fleet["interlocks_by_asset"][DCN_ID][0]["passed"] is False, fleet["interlocks_by_asset"]
            print("  [2/8] GET /api/fleet returns universal asset summary           (PASS)")

            # 3. Asset detail + 404 para ativo inexistente
            code, detail = _http_request(base_url, "GET", f"/api/assets/{DCN_ID}")
            assert code == 200 and len(detail["subsystems"]) == 1, detail
            code_404, _ = _http_request(base_url, "GET", "/api/assets/DCN-UNKNOWN")
            assert code_404 == 404, code_404
            print("  [3/8] GET /api/assets/{dcn_id} returns drill-down + 404 guard  (PASS)")

            # 4. Work order lifecycle PATCH + filtro por dcn_id
            code, upd = _http_request(
                base_url, "PATCH", f"/api/work-orders/{ticket_id}",
                {"status": "ACKNOWLEDGED", "note": "Investigating base cylinder", "operator": "pedro"},
            )
            assert code == 200 and upd["new_status"] == "ACKNOWLEDGED", (code, upd)
            code, wo_filt = _http_request(base_url, "GET", f"/api/work-orders?dcn_id={DCN_ID}")
            assert code == 200 and wo_filt["count"] == 1, wo_filt
            print("  [4/8] PATCH /api/work-orders/{id} + dcn_id filtering           (PASS)")

            # 5. HITL Approve bloqueado em tempo real durante WELDING (HTTP 409)
            code, blocked = _http_request(
                base_url, "POST", f"/api/approvals/{approval_id}/decision",
                {"decision": "APPROVE", "operator": "pedro"},
            )
            assert code == 409 and blocked["status"] == "BLOCKED_BY_INTERLOCK_RECHECK", (code, blocked)
            print("  [5/8] POST /api/approvals/{id}/decision blocks during WELDING  (PASS)")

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
            print("  [6/8] POST /api/approvals/{id}/decision executes in safe state (PASS)")

            # 7. Incidentes + proteção contra path traversal
            code, inc_list = _http_request(base_url, "GET", "/api/incidents")
            assert code == 200 and inc_list["total_incidents_stored"] == 1, inc_list
            code, inc_doc = _http_request(base_url, "GET", "/api/incidents/20261126_120000_slow_degradation.md")
            assert code == 200 and "Base_Up actuator degraded" in inc_doc["content"], inc_doc
            code, _ = _http_request(base_url, "GET", "/api/incidents/..%2Factions.py")
            assert code in (400, 404), code
            print("  [7/8] GET /api/incidents + path traversal guard                (PASS)")

            # 8. Trilha de auditoria completa + filtro por dcn_id
            code, audit = _http_request(base_url, "GET", f"/api/audit?limit=20&dcn_id={DCN_ID}")
            assert code == 200 and audit["count"] == 5, (code, audit)
            print("  [8/8] GET /api/audit returns complete filtered history         (PASS)")
        finally:
            server.should_exit = True
            thread.join(timeout=3)

    print("\nAll 8 ACP Management Console API checks passed.")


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
