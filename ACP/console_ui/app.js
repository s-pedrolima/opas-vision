// Frontend da Vision ACP Operations Console (Nível 3 MOM/APM — Multi-DCN Vanilla JS)

const POLL_INTERVAL_MS = 3000;

const SVG_ARROW_RIGHT = `<svg width="13" height="13" viewBox="0 0 20 20" fill="none" stroke="currentColor" stroke-width="1.9" stroke-linecap="square" aria-hidden="true"><path d="M4.5 10h10.5M10.5 5l5 5-5 5" /></svg>`;
const SVG_EXTERNAL = `<svg width="12" height="12" viewBox="0 0 20 20" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="square" aria-hidden="true"><path d="M8 4.5h7.5V12M15.5 4.5 7 13" /></svg>`;

const state = {
  activeView: "fleet",
  selectedDcnId: null,
  activeAssetTab: "performance",

  // Filtros multi-ativo e por status
  ticketAssetFilter: "ALL",
  ticketStatusFilter: "ALL",
  approvalAssetFilter: "ALL",
  incidentAssetFilter: "ALL",
  auditAssetFilter: "ALL",
  auditDecisionFilter: "ALL",

  // Seleções de master-detail
  selectedTicketId: null,
  selectedIncidentFile: null,

  // AI Agent (View 6)
  aiAgent: {
    activeThreadId: null,
    activeIncidentId: null,
    mode: null,
    threads: [],
    messages: [],
    sending: false,
  },

  // Controle de polling ao vivo
  pollingEnabled: true,
  pollTimer: null,

  // Fingerprints evitam re-renderização desnecessária (preservam inputs e <details> abertos)
  fingerprints: {
    assetsSelect: "",
    tickets: "",
    ticketDetail: "",
    approvals: "",
    audit: "",
    incidents: "",
    detailServices: "",
    interlocks: "",
    threads: "",
    aiMessages: "",
  },

  data: {
    fleet: null,
    assetDetail: null,
    tickets: [],
    approvals: [],
    audit: [],
    incidents: [],
  },

  modalAction: null,

  // In-flight async mutation tracking (prevents double/concurrent clicks)
  pendingActions: new Set(),
  pendingDecisionByApproval: new Map(),
};

// ---------------------------------------------------------------------------
// Utilitários seguros (escape HTML, formatação, badges e faixas hachuradas)
// ---------------------------------------------------------------------------
function esc(value) {
  return String(value ?? "")
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;")
    .replace(/'/g, "&#39;");
}

function getOperatorName() {
  const input = document.getElementById("operatorInput");
  const val = (input?.value || "").trim();
  return val || "acp_console_operator";
}

function showFeedback(kind, message) {
  const banner = document.getElementById("feedbackBanner");
  banner.className = `feedback-banner ${kind}`;
  banner.innerHTML = `
    <div>${esc(message)}</div>
    <button class="btn btn-sm btn-ghost" type="button" id="dismissFeedbackBtn">Dismiss</button>
  `;
  banner.classList.remove("hidden");
  document.getElementById("dismissFeedbackBtn").onclick = () => {
    banner.classList.add("hidden");
  };
}

function shortTime(iso) {
  if (!iso) return "—";
  const value = String(iso);
  const hasTimezone = /(?:Z|[+-]\d{2}:\d{2})$/i.test(value);
  const hasIsoDateTime = /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}/.test(value);

  // Preserve naive space-separated local timestamps instead of interpreting them as UTC.
  if (!hasTimezone && !hasIsoDateTime) return value;

  const date = new Date(value);
  if (Number.isNaN(date.getTime())) return value;

  const pad = (part) => String(part).padStart(2, "0");
  return `${date.getFullYear()}-${pad(date.getMonth() + 1)}-${pad(date.getDate())} ${pad(date.getHours())}:${pad(date.getMinutes())}:${pad(date.getSeconds())}`;
}

function humanizeSlug(text) {
  if (!text) return "Incident Report";
  return String(text)
    .replace(/[_-]+/g, " ")
    .replace(/\b\w/g, (c) => c.toUpperCase());
}

function pillForHealth(health) {
  const h = String(health || "").toUpperCase();
  if (h === "NOMINAL") return "pill-success";
  if (h === "DEGRADED") return "pill-accent";
  if (h === "WARNING") return "pill-warn";
  if (h === "OFFLINE") return "pill-neutral";
  return "pill-danger";
}

function dotClassForHealth(health) {
  const h = String(health || "").toLowerCase();
  if (h === "nominal") return "nominal";
  if (h === "degraded") return "degraded";
  if (h === "warning") return "warning";
  return "offline";
}

function pillForSeverity(sev) {
  const s = String(sev || "").toUpperCase();
  if (s === "CRITICAL" || s === "HIGH") return "pill-danger";
  if (s === "MEDIUM") return "pill-warn";
  return "pill-info";
}

function pillForConfidence(level) {
  const c = String(level || "").toUpperCase();
  if (c === "HIGH") return "pill-success";
  if (c === "MEDIUM") return "pill-warn";
  return "pill-neutral";
}

function pillForTicketStatus(status) {
  const s = String(status || "").toUpperCase();
  if (s === "OPEN") return "pill-accent";
  if (s === "ACKNOWLEDGED") return "pill-warn";
  if (s === "CLOSED") return "pill-success";
  return "pill-neutral";
}

function pillForDecision(dec) {
  const d = String(dec || "").toUpperCase();
  if (d.includes("BLOCKED") || d === "FAILED") return "pill-danger";
  if (d.includes("PENDING") || d === "DENIED_BY_HUMAN" || d === "TIMEOUT_REACHED") return "pill-warn";
  if (d.includes("EXECUTED") || d === "UPDATED" || d === "CREATED") return "pill-success";
  return "pill-neutral";
}

function pillForDrift(driftPct) {
  const val = Math.abs(Number(driftPct || 0));
  if (val >= 35) return "pill-accent";
  if (val >= 15) return "pill-warn";
  return "pill-success";
}

function classifyDrift(driftPct) {
  const mag = Math.abs(Number(driftPct || 0));
  if (mag >= 35) return "drift";
  if (mag >= 15) return "warn";
  return "nominal";
}

/**
 * Renderiza uma faixa hachurada de tolerância (assinatura Eleven-Step Zone Ledger).
 * - nominal (< 15%): hachura diagonal suave em verde
 * - warn (15–35%): hachura diagonal em âmbar
 * - drift (≥ 35%): hachura diagonal em magenta dicroico com marcação de borda
 * - conflict (intertravado): hachura cruzada a 90° em vermelho (legível sem cor)
 */
function renderHatchBar({ driftPct = 0, label = "", meta = "", conflict = false, offline = false, compact = false }) {
  const num = Number(driftPct || 0);
  const mag = Math.abs(num);
  let fillClass = "nominal";
  let textClass = "";
  let widthPct = 100;

  if (conflict) {
    fillClass = "conflict";
    textClass = "conflict-text";
    widthPct = 100;
  } else if (offline) {
    fillClass = "offline";
    widthPct = 100;
  } else if (mag >= 35) {
    fillClass = "drift";
    textClass = "drift-accent";
    widthPct = Math.max(38, Math.min(96, Math.round(28 + mag * 0.72)));
  } else if (mag >= 15) {
    fillClass = "warn";
    widthPct = Math.max(26, Math.min(72, Math.round(18 + mag * 1.1)));
  } else {
    fillClass = "nominal";
    widthPct = 100;
  }

  return `
    <div class="hatch-bar${compact ? " compact" : ""}" role="img" aria-label="${esc(label)}${meta ? ` (${esc(meta)})` : ""}">
      <div class="hatch-fill ${fillClass}" style="width:${widthPct}%"></div>
      <span class="hatch-text ${textClass}">${esc(label)}</span>
      ${meta ? `<span class="hatch-meta">${esc(meta)}</span>` : ""}
    </div>
  `;
}

function setNavBadge(id, count, isAlert = false) {
  const el = document.getElementById(id);
  if (!el) return;
  const n = Number(count || 0);
  el.textContent = String(n);
  el.classList.toggle("hidden", n <= 0);
  el.classList.toggle("alert", isAlert && n > 0);
}

function renderOpcuaStatus(opcua) {
  const row = document.getElementById("opcuaStatusRow");
  const dot = document.getElementById("opcuaDot");
  const label = document.getElementById("opcuaLabel");
  if (!row || !dot || !label) return;

  if (!opcua || typeof opcua.online !== "boolean") {
    dot.className = "live-dot";
    label.textContent = "OPC UA · Unknown";
    row.title = "OPC UA server status unavailable";
    return;
  }

  const details = [];
  if (opcua.endpoint) details.push(`Endpoint: ${opcua.endpoint}`);

  if (opcua.online) {
    dot.className = "live-dot active";
    label.textContent = "OPC UA · Online";
    if (opcua.latency_ms !== null && opcua.latency_ms !== undefined) {
      details.push(`Latency: ${opcua.latency_ms} ms`);
    }
    if (opcua.last_read_utc) {
      details.push(`Last read: ${shortTime(opcua.last_read_utc)}`);
    }
    row.title = details.length ? details.join("\n") : "OPC UA server online";
  } else {
    dot.className = "live-dot offline";
    label.textContent = "OPC UA · Offline";
    if (opcua.error) {
      details.push(`Error: ${opcua.error}`);
    }
    if (opcua.last_read_utc) {
      details.push(`Last attempt: ${shortTime(opcua.last_read_utc)}`);
    }
    row.title = details.length ? details.join("\n") : "OPC UA server offline";
  }
}

function renderHistorianStatus(historian) {
  const row = document.getElementById("historianStatusRow");
  const dot = document.getElementById("historianDot");
  const label = document.getElementById("historianLabel");
  if (!row || !dot || !label) return;

  if (!historian || typeof historian.online !== "boolean") {
    dot.className = "live-dot";
    label.textContent = "Historian · Unknown";
    row.title = "Historian status unavailable";
    return;
  }

  const details = [];
  if (historian.pid !== null && historian.pid !== undefined) {
    details.push(`PID: ${historian.pid}`);
  }
  if (historian.last_telemetry_age_sec !== null && historian.last_telemetry_age_sec !== undefined) {
    details.push(`Last sample: ${historian.last_telemetry_age_sec}s ago`);
  }

  if (historian.online) {
    dot.className = "live-dot active";
    label.textContent = "Historian · Online";
    row.title = details.length ? details.join("\n") : "Historian online";
  } else {
    dot.className = "live-dot offline";
    label.textContent = "Historian · Offline";
    if (historian.error) {
      details.push(`Error: ${historian.error}`);
    }
    row.title = details.length ? details.join("\n") : "Historian offline";
  }
}

function renderWatcherStatus(watcher) {
  const row = document.getElementById("watcherStatusRow");
  const dot = document.getElementById("watcherDot");
  const label = document.getElementById("watcherLabel");
  if (!row || !dot || !label) return;

  if (!watcher || typeof watcher.online !== "boolean") {
    dot.className = "live-dot";
    label.textContent = "Watcher · Unknown";
    row.title = "Watcher status unavailable";
    return;
  }

  const details = [];
  if (watcher.mode) {
    details.push(`Mode: ${watcher.mode}`);
  }
  if (watcher.pid !== null && watcher.pid !== undefined) {
    details.push(`PID: ${watcher.pid}`);
  }

  if (watcher.online) {
    dot.className = "live-dot active";
    label.textContent = "Watcher · Online";
    row.title = details.length ? details.join("\n") : "Watcher online";
  } else {
    dot.className = "live-dot offline";
    label.textContent = "Watcher · Offline";
    if (watcher.error) {
      details.push(`Error: ${watcher.error}`);
    }
    row.title = details.length ? details.join("\n") : "Watcher offline";
  }
}

function renderInfraStatus(infra, fallbackOpcua) {
  const opcua = (infra && infra.opcua) || fallbackOpcua || null;
  const historian = (infra && infra.historian) || null;
  const watcher = (infra && infra.watcher) || null;

  renderOpcuaStatus(opcua);
  renderHistorianStatus(historian);
  renderWatcherStatus(watcher);
}

// ---------------------------------------------------------------------------
// API REST Client & Ciclo de Sincronização
// ---------------------------------------------------------------------------
async function fetchJson(url, options = {}) {
  const resp = await fetch(url, options);
  const body = await resp.json().catch(() => ({}));
  return { ok: resp.ok, status: resp.status, body };
}

async function refreshAll(force = false) {
  try {
    const requests = [
      fetchJson("/api/fleet"),
      fetchJson("/api/work-orders"),
      fetchJson("/api/approvals"),
      fetchJson("/api/audit?limit=150"),
      fetchJson("/api/incidents?limit=30"),
    ];

    const needDetail = state.activeView === "asset-detail" && Boolean(state.selectedDcnId);
    if (needDetail) {
      requests.push(fetchJson(`/api/assets/${encodeURIComponent(state.selectedDcnId)}`));
    }

    const [fl, wo, ap, au, inc, det] = await Promise.all(requests);

    if (wo.ok) {
      const items = wo.body.items || [];
      const fp = JSON.stringify(items);
      if (force || fp !== state.fingerprints.tickets) {
        state.fingerprints.tickets = fp;
        state.data.tickets = items;
        renderWorkOrders(force);
        renderFleetWorkOrderLedger();
      }
    }

    if (fl.ok) {
      state.data.fleet = fl.body;
      renderInfraStatus(fl.body.infra, fl.body.opcua);
      syncAssetFilterDropdowns(fl.body.assets || []);
      renderFleet(fl.body);
      const ilFp = JSON.stringify(fl.body.interlocks_by_asset || {});
      if (ilFp !== state.fingerprints.interlocks) {
        state.fingerprints.interlocks = ilFp;
        if (state.data.approvals.length) {
          renderApprovals();
        }
      }
    }

    if (needDetail && det && det.ok) {
      state.data.assetDetail = det.body;
      if (det.body.opcua) renderOpcuaStatus(det.body.opcua);
      renderAssetDetail(det.body, force);
    }

    if (ap.ok) {
      const items = ap.body.items || [];
      const fp = JSON.stringify(items);
      if (force || fp !== state.fingerprints.approvals) {
        state.fingerprints.approvals = fp;
        state.data.approvals = items;
        renderApprovals();
      }
    }

    if (au.ok) {
      const items = au.body.items || [];
      const fp = JSON.stringify(items);
      if (force || fp !== state.fingerprints.audit) {
        state.fingerprints.audit = fp;
        state.data.audit = items;
        renderAuditLog();
      }
    }

    if (inc.ok) {
      const items = inc.body.items || [];
      const fp = JSON.stringify(items);
      if (force || fp !== state.fingerprints.incidents) {
        state.fingerprints.incidents = fp;
        state.data.incidents = items;
        renderIncidentsList(inc.body.total_incidents_stored || items.length);
      }
    }

    if (state.activeView === "ai-agent") {
      await loadAiThreads(force);
    }

    document.getElementById("lastUpdatedLabel").textContent =
      `Synced ${new Date().toLocaleTimeString()}`;
  } catch (err) {
    showFeedback("error", `Unable to reach Operations Console API: ${err.message}`);
  }
}

function syncAssetFilterDropdowns(assets) {
  const fp = JSON.stringify(assets.map((a) => [a.dcn_id, a.name]));
  if (fp === state.fingerprints.assetsSelect) return;
  state.fingerprints.assetsSelect = fp;

  const selects = [
    { id: "ticketAssetFilter", current: state.ticketAssetFilter },
    { id: "approvalAssetFilter", current: state.approvalAssetFilter },
    { id: "incidentAssetFilter", current: state.incidentAssetFilter },
    { id: "auditAssetFilter", current: state.auditAssetFilter },
  ];

  selects.forEach(({ id, current }) => {
    const el = document.getElementById(id);
    if (!el) return;
    const options = [
      `<option value="ALL">All Assets</option>`,
      ...assets.map(
        (a) => `<option value="${esc(a.dcn_id)}">${esc(a.name)} (${esc(a.dcn_id)})</option>`
      ),
    ];
    el.innerHTML = options.join("");
    el.value = assets.some((a) => a.dcn_id === current) ? current : "ALL";
  });
}

// ---------------------------------------------------------------------------
// View 1A: Fleet Overview (Eleven-Step Zone Ledger Multi-DCN)
// ---------------------------------------------------------------------------
function renderFleet(fleet) {
  const summary = fleet.summary || {};
  const assets = fleet.assets || [];

  // Sidebar counters (Dichroic Magenta alert for open work orders & pending HITL)
  setNavBadge("navBadgeFleet", summary.total_assets, false);
  setNavBadge("navBadgeTickets", summary.open_tickets, Number(summary.open_tickets || 0) > 0);
  setNavBadge("navBadgeApprovals", summary.pending_approvals, Number(summary.pending_approvals || 0) > 0);
  setNavBadge("navBadgeIncidents", summary.total_incidents, false);
  setNavBadge("navBadgeAudit", summary.audit_events, false);

  // Header KPI ledger boxes
  document.getElementById("sumAssets").textContent =
    `${summary.online_assets ?? 0} / ${summary.total_assets ?? 0}`;

  const sumTicketsEl = document.getElementById("sumTickets");
  sumTicketsEl.textContent = String(summary.open_tickets ?? 0);
  sumTicketsEl.classList.toggle("accent-text", Number(summary.open_tickets || 0) > 0);

  const sumApprovalsEl = document.getElementById("sumApprovals");
  sumApprovalsEl.textContent = String(summary.pending_approvals ?? 0);
  sumApprovalsEl.classList.toggle("alert-text", Number(summary.pending_approvals || 0) > 0);

  const grid = document.getElementById("fleetGrid");
  if (!assets.length) {
    grid.innerHTML = `<div class="empty-ledger">No control nodes registered in this fleet yet.</div>`;
    renderFleetSubsystemBands([]);
    return;
  }

  grid.innerHTML = assets
    .map((asset) => {
      const kpis = asset.kpis || [];
      const throughput = kpis[0] || { value: "—", unit: "pcs/h" };
      const cycleTime = kpis[1] || { value: "—", unit: "s" };
      const servicesKpi = kpis[2] || { value: "—", unit: "online" };

      const openTickets = asset.counts?.open_tickets ?? 0;
      const pendingApprovals = asset.counts?.pending_approvals ?? 0;
      const maxDrift = Number(asset.max_drift_pct ?? 0);
      const driftSign = maxDrift > 0 ? "+" : "";
      const cyclesCount = Number(asset.total_cycles_recorded || 0);
      const isOffline = String(asset.health || "").toUpperCase() === "OFFLINE";
      const hasInterlock = Boolean(asset.safety_alert);

      const bandLabel = hasInterlock
        ? "INTERLOCKED · BURNER ACTIVE"
        : isOffline
          ? "TELEMETRY OFFLINE"
          : `DRIFT ${driftSign}${maxDrift.toFixed(1)}% · ${Math.abs(maxDrift) >= 35 ? "DEGRADED" : Math.abs(maxDrift) >= 15 ? "WATCH" : "NOMINAL"}`;
      const bandMeta = cyclesCount > 0 ? `${cyclesCount} cyc` : `${servicesKpi.value} svc`;

      return `
        <article class="asset-row" data-asset-row="${esc(asset.dcn_id)}">
          <div>
            <div class="asset-id-line">
              <span class="status-dot ${dotClassForHealth(asset.health)}" title="${esc(asset.health)}"></span>
              <span class="asset-dcn-code">${esc(asset.dcn_id)}</span>
            </div>
            <div class="asset-name">${esc(asset.name)}</div>
            <div class="asset-area">${esc(asset.area)} · ${esc(asset.asset_type || "Control Node")}</div>
          </div>

          <div class="asset-state-col">
            <span class="pill ${pillForHealth(asset.health)}">${esc(asset.health)}</span>
            <span class="asset-op-state">${esc(
              String(asset.operating_state || "").toUpperCase() === String(asset.health || "").toUpperCase()
                ? isOffline
                  ? "Awaiting OPC UA"
                  : "Active"
                : asset.operating_state
            )}</span>
          </div>

          <div class="asset-telemetry-col">
            <div class="asset-primary-metric">${esc(throughput.value)} <span class="muted" style="font-size:11px;font-weight:500;">${esc(throughput.unit)}</span></div>
            <div class="asset-secondary-metric">Cycle ${esc(cycleTime.value)}${esc(cycleTime.unit)} · Svc ${esc(servicesKpi.value)}</div>
          </div>

          <div class="asset-band-col">
            ${renderHatchBar({
              driftPct: maxDrift,
              label: bandLabel,
              meta: bandMeta,
              conflict: hasInterlock,
              offline: isOffline,
            })}
            ${
              openTickets > 0 || pendingApprovals > 0
                ? `<div class="badge-row">
                    ${openTickets > 0 ? `<span class="pill pill-accent">${openTickets} open WO</span>` : ""}
                    ${pendingApprovals > 0 ? `<span class="pill pill-danger">${pendingApprovals} HITL</span>` : ""}
                   </div>`
                : ""
            }
          </div>

          <div class="asset-actions-col">
            <div class="asset-action-links">
              ${
                asset.hmi_url
                  ? `<a class="btn btn-sm btn-secondary" href="${esc(asset.hmi_url)}" target="_blank" rel="noopener" data-stop-card-click="true"><span>HMI</span>${SVG_EXTERNAL}</a>`
                  : ""
              }
              <button class="btn btn-sm btn-primary asset-inspect-btn" data-open-asset="${esc(asset.dcn_id)}" type="button"><span>Inspect</span>${SVG_ARROW_RIGHT}</button>
            </div>
          </div>
        </article>
      `;
    })
    .join("");

  grid.querySelectorAll("[data-open-asset]").forEach((btn) => {
    btn.addEventListener("click", (ev) => {
      ev.stopPropagation();
      openAssetDetail(btn.dataset.openAsset);
    });
  });

  grid.querySelectorAll("[data-asset-row]").forEach((row) => {
    row.addEventListener("click", (ev) => {
      if (ev.target.closest("a, button")) return;
      openAssetDetail(row.dataset.assetRow);
    });
  });

  renderFleetSubsystemBands(assets);
  renderFleetWorkOrderLedger();
}

function renderFleetSubsystemBands(assets) {
  const container = document.getElementById("fleetSubsystemBands");
  const metaEl = document.getElementById("fleetSubsystemMeta");
  if (!container) return;

  const entries = [];
  assets.forEach((asset) => {
    (asset.subsystems || []).forEach((s) => {
      entries.push({
        dcn_id: asset.dcn_id,
        asset_name: asset.name,
        ...s,
      });
    });
  });

  if (!entries.length) {
    if (metaEl) metaEl.textContent = "Awaiting Baseline Cycles";
    container.innerHTML = `<div class="empty-ledger">No subsystem timing baselines recorded yet. Run process cycles to calibrate tolerance bands.</div>`;
    return;
  }

  // Ordena pelo maior desvio absoluto primeiro para leitura imediata
  entries.sort((a, b) => Math.abs(Number(b.drift_pct || 0)) - Math.abs(Number(a.drift_pct || 0)));
  if (metaEl) metaEl.textContent = `${entries.length} Monitored Stroke${entries.length === 1 ? "" : "s"}`;

  container.innerHTML = entries
    .slice(0, 6)
    .map((item) => {
      const drift = Number(item.drift_pct || 0);
      const sign = drift > 0 ? "+" : "";
      const tier = classifyDrift(drift);
      const timingLabel = `${item.recent_sec}s vs ${item.baseline_sec}s`;
      return `
        <button class="subband-row" type="button" data-open-sub-asset="${esc(item.dcn_id)}" title="Open ${esc(item.asset_name)} performance">
          <span class="subband-label">
            <span class="subband-name">${esc(item.name)}</span>
            <span class="subband-asset">${esc(item.dcn_id)} · ${esc(item.phase)}</span>
          </span>
          ${renderHatchBar({
            driftPct: drift,
            label: timingLabel,
            compact: true,
          })}
          <span class="subband-delta ${tier}">${sign}${drift.toFixed(1)}%</span>
        </button>
      `;
    })
    .join("");

  container.querySelectorAll("[data-open-sub-asset]").forEach((btn) => {
    btn.addEventListener("click", () => {
      switchAssetTab("performance");
      openAssetDetail(btn.dataset.openSubAsset);
    });
  });
}

function renderFleetWorkOrderLedger() {
  const container = document.getElementById("fleetWorkOrderLedger");
  if (!container) return;

  const all = state.data.tickets || [];
  if (!all.length) {
    container.innerHTML = `<div class="empty-ledger">No maintenance work orders logged. Fleet operating without open dispatches.</div>`;
    return;
  }

  const sorted = all.slice().sort((a, b) => {
    const rank = (s) => (s === "OPEN" ? 0 : s === "ACKNOWLEDGED" ? 1 : 2);
    return rank(String(a.status || "").toUpperCase()) - rank(String(b.status || "").toUpperCase());
  });
  const displayList = sorted.slice(0, 3);

  container.innerHTML = displayList
    .map((t) => {
      const status = String(t.status || "OPEN").toUpperCase();
      const rowStateCls = status === "OPEN" ? " is-open" : status === "CLOSED" ? " is-closed" : "";
      return `
        <button class="wo-preview-row${rowStateCls}" type="button" data-jump-ticket="${esc(t.ticket_id)}">
          <div class="wo-preview-top">
            <div class="badge-row">
              <span class="pill ${pillForTicketStatus(status)}">${esc(status)}</span>
              <span class="pill ${pillForSeverity(t.severity)}">${esc(t.severity)}</span>
              <span class="mono muted-sm" style="margin:0;">${esc(t.dcn_id || "—")}</span>
            </div>
            <span class="mono muted-sm" style="margin:0;">${esc(t.ticket_id)}</span>
          </div>
          <div class="wo-preview-title">${esc(t.title)}</div>
          <p class="wo-preview-summary">${esc(t.diagnosis_summary || "")}</p>
        </button>
      `;
    })
    .join("");

  container.querySelectorAll("[data-jump-ticket]").forEach((btn) => {
    btn.addEventListener("click", () => {
      state.selectedTicketId = btn.dataset.jumpTicket;
      state.ticketAssetFilter = "ALL";
      state.ticketStatusFilter = "ALL";
      const assetSel = document.getElementById("ticketAssetFilter");
      if (assetSel) assetSel.value = "ALL";
      document.querySelectorAll("#ticketStatusFilter .seg-btn").forEach((b) => {
        b.classList.toggle("active", b.dataset.filter === "ALL");
      });
      switchView("work-orders");
      renderWorkOrders(true);
    });
  });
}

// ---------------------------------------------------------------------------
// View 1B: Asset Detail Drill-Down (Divulgação Progressiva)
// ---------------------------------------------------------------------------
async function openAssetDetail(dcnId) {
  state.selectedDcnId = dcnId;
  state.fingerprints.detailServices = "";
  switchView("asset-detail");

  const res = await fetchJson(`/api/assets/${encodeURIComponent(dcnId)}`);
  if (res.ok) {
    state.data.assetDetail = res.body;
    if (res.body.opcua) renderOpcuaStatus(res.body.opcua);
    renderAssetDetail(res.body, true);
  } else {
    showFeedback("error", `Failed to load asset details: ${res.body?.detail || res.status}`);
  }
}

function renderAssetDetail(detail, force = false) {
  const asset = detail.asset || {};
  document.getElementById("detailCrumbId").textContent = asset.dcn_id || "—";
  document.getElementById("detailName").textContent = asset.name || "Unknown Asset";
  document.getElementById("detailMeta").textContent =
    `${asset.asset_type || "Control Node"} · ${asset.area || "—"}`;

  const healthPill = document.getElementById("detailHealthPill");
  healthPill.className = `pill ${pillForHealth(asset.health)}`;
  healthPill.textContent = asset.health || "—";

  const statePill = document.getElementById("detailStatePill");
  statePill.className = "pill pill-neutral mono";
  statePill.textContent = asset.operating_state || "—";

  const hmiLink = document.getElementById("detailHmiLink");
  if (asset.hmi_url) {
    hmiLink.href = asset.hmi_url;
    hmiLink.classList.remove("hidden");
  } else {
    hmiLink.classList.add("hidden");
  }

  const alertEl = document.getElementById("detailSafetyAlert");
  if (asset.safety_alert) {
    alertEl.textContent = `SAFETY INTERLOCK ACTIVE — ${asset.safety_alert}`;
    alertEl.classList.remove("hidden");
  } else {
    alertEl.classList.add("hidden");
  }

  // Asset KPI ledger strip
  const kpiContainer = document.getElementById("detailKpis");
  kpiContainer.innerHTML = (asset.kpis || [])
    .map((kpi) => {
      const driftBadge =
        kpi.drift_pct !== null && kpi.drift_pct !== undefined && kpi.baseline !== "—"
          ? ` (${Number(kpi.drift_pct) > 0 ? "+" : ""}${kpi.drift_pct}%)`
          : "";
      const valCls = kpi.status === "degraded" ? "degraded" : "";
      return `
        <div class="detail-kpi-card">
          <div class="detail-kpi-label">${esc(kpi.label)}</div>
          <div class="detail-kpi-val mono ${valCls}">
            ${esc(kpi.value)} <span class="muted" style="font-size:13px;font-weight:500;">${esc(kpi.unit)}</span>
          </div>
          <div class="detail-kpi-sub mono">Baseline: ${esc(kpi.baseline || "—")}${esc(driftBadge)}</div>
        </div>
      `;
    })
    .join("");

  // Subtab 1: Performance (Subsystems + Process Phases with Hatched Tolerance Bands)
  const totalCycles = detail.total_cycles_recorded || 0;
  const totalRows = detail.total_telemetry_rows || 0;
  document.getElementById("detailStatsCount").textContent = totalCycles
    ? `${totalCycles} cycles · ${totalRows} samples`
    : "No historical data yet";

  const subBody = document.getElementById("detailSubsystemsBody");
  const subsystems = detail.subsystems || [];
  if (!subsystems.length) {
    subBody.innerHTML = `<tr><td colspan="7" class="muted">No subsystem timing baselines recorded yet.</td></tr>`;
  } else {
    subBody.innerHTML = subsystems
      .map((s) => {
        const drift = Number(s.drift_pct || 0);
        const sign = drift > 0 ? "+" : "";
        return `
          <tr>
            <td class="mono"><strong>${esc(s.name)}</strong></td>
            <td class="mono">${esc(s.phase)}</td>
            <td class="mono">${esc(s.baseline_sec)}s</td>
            <td class="mono">${esc(s.recent_sec)}s</td>
            <td>${renderHatchBar({ driftPct: drift, label: `${s.recent_sec}s / ${s.baseline_sec}s`, compact: true })}</td>
            <td><span class="pill ${pillForDrift(drift)}">${sign}${esc(s.drift_pct)}%</span></td>
            <td class="mono">${esc(s.samples)}</td>
          </tr>
        `;
      })
      .join("");
  }

  const phasesBody = document.getElementById("detailPhasesBody");
  const phases = detail.process_phases || [];
  if (!phases.length) {
    phasesBody.innerHTML = `<tr><td colspan="6" class="muted">No completed process phases recorded yet.</td></tr>`;
  } else {
    phasesBody.innerHTML = phases
      .map((p) => {
        const drift = Number(p.delta_pct || 0);
        const sign = drift > 0 ? "+" : "";
        return `
          <tr>
            <td class="mono"><strong>${esc(p.state)} · ${esc(p.state_name)}</strong></td>
            <td class="mono">${esc(p.baseline_median_sec)}s</td>
            <td class="mono">${esc(p.recent_median_sec)}s</td>
            <td>${renderHatchBar({ driftPct: drift, label: `${p.recent_median_sec}s / ${p.baseline_median_sec}s`, compact: true })}</td>
            <td><span class="pill ${pillForDrift(drift)}">${sign}${esc(p.delta_pct)}%</span></td>
            <td class="mono">${esc(p.min_sec)}s / ${esc(p.max_sec)}s</td>
          </tr>
        `;
      })
      .join("");
  }

  // Subtab 2: Live Field Signals & Runtime Services
  const live = detail.live_signals || {};
  const signalStatus = document.getElementById("detailSignalStatus");
  const signalError = document.getElementById("detailSignalError");
  if (live.error) {
    signalStatus.className = "pill pill-danger";
    signalStatus.textContent = "OFFLINE";
    signalError.textContent = live.details || live.error;
    signalError.classList.remove("hidden");
  } else {
    const burnerOn = Boolean(live.actuators?.Burner);
    signalStatus.className = burnerOn ? "pill pill-warn" : "pill pill-success";
    signalStatus.textContent = burnerOn ? "ACTIVE · BURNER ON" : "ONLINE";
    signalError.classList.add("hidden");
  }
  renderSignalGrid("detailActuators", live.actuators || {}, true);
  renderSignalGrid("detailSensors", live.sensors || {}, false);

  renderDetailServices(detail.runtime || {}, force);
  renderRecentTransitions(detail.recent_events || {});

  // Subtab 3: Safety Interlocks
  const interlockEl = document.getElementById("detailInterlocksBody");
  const interlocks = detail.interlocks || [];
  if (!interlocks.length) {
    interlockEl.innerHTML = `<div class="muted">No controllable services configured for this asset.</div>`;
  } else {
    interlockEl.innerHTML = interlocks
      .map((item) => renderInterlockCard(item, null))
      .join("");
  }
}

function renderSignalGrid(containerId, signals, isActuator) {
  const el = document.getElementById(containerId);
  const entries = Object.entries(signals);
  if (!entries.length) {
    el.innerHTML = `<div class="muted-sm">No live signal readings available.</div>`;
    return;
  }
  el.innerHTML = entries
    .map(([tag, val]) => {
      const on = Boolean(val);
      const cls = on
        ? isActuator && tag === "Burner"
          ? "signal-chip burner-on"
          : "signal-chip on"
        : "signal-chip";
      return `
        <div class="${cls}">
          <span>${esc(tag)}</span>
          <span class="signal-dot" title="${on ? "ACTIVE" : "INACTIVE"}"></span>
        </div>
      `;
    })
    .join("");
}

function renderDetailServices(runtime, force = false) {
  const pill = document.getElementById("detailRuntimeStatus");
  const container = document.getElementById("detailServices");
  const fp = JSON.stringify(runtime);

  if (runtime.error) {
    pill.className = "pill pill-danger";
    pill.textContent = "ERROR";
    if (force || fp !== state.fingerprints.detailServices) {
      state.fingerprints.detailServices = fp;
      container.innerHTML = `<div class="muted-sm">${esc(runtime.error)}</div>`;
    }
    return;
  }

  const services = runtime.services || [];
  if (!services.length) {
    pill.className = "pill pill-neutral";
    pill.textContent = "NOT RUNNING";
    if (force || fp !== state.fingerprints.detailServices) {
      state.fingerprints.detailServices = fp;
      container.innerHTML = `<div class="muted-sm">No active runtime services detected for this control node.</div>`;
    }
    return;
  }

  const healthyCount = services.filter((s) => String(s.replicas || "").startsWith("1/")).length;
  pill.className = healthyCount === services.length ? "pill pill-success" : "pill pill-warn";
  pill.textContent = `${healthyCount}/${services.length} ONLINE`;

  if (!force && fp === state.fingerprints.detailServices) return;
  state.fingerprints.detailServices = fp;

  container.innerHTML = services
    .map((svc) => {
      const ok = String(svc.replicas || "").startsWith("1/");
      const latestTask = (svc.recent_tasks || [])[0];
      const logs = (svc.recent_logs || []).join("\n");
      return `
        <div class="service-item">
          <div class="service-item-top">
            <strong class="mono">${esc(svc.name)}</strong>
            <span class="pill ${ok ? "pill-success" : "pill-danger"}">${esc(svc.replicas)}</span>
          </div>
          <div class="service-meta mono">
            ${esc(svc.image)}${svc.ports ? ` · ${esc(svc.ports)}` : ""}
          </div>
          ${
            latestTask
              ? `<div class="service-meta">Task: <span class="mono">${esc(latestTask.current_state)}</span>${latestTask.error ? ` · <span style="color:var(--danger)">${esc(latestTask.error)}</span>` : ""}</div>`
              : ""
          }
          ${
            logs
              ? `<details class="log-box"><summary>Recent logs (${svc.recent_logs.length} lines)</summary><pre>${esc(logs)}</pre></details>`
              : ""
          }
        </div>
      `;
    })
    .join("");
}

function renderRecentTransitions(recent) {
  const tbody = document.getElementById("detailCyclesBody");
  const freshness = document.getElementById("detailFreshness");
  if (recent.last_telemetry_age_sec !== undefined && recent.last_telemetry_age_sec !== null) {
    freshness.textContent = `Last sample ${recent.last_telemetry_age_sec}s ago`;
  } else {
    freshness.textContent = "—";
  }

  const transitions = (recent.transitions || []).slice().reverse();
  if (!transitions.length) {
    tbody.innerHTML = `<tr><td colspan="5" class="muted">No state transitions recorded yet.</td></tr>`;
    return;
  }

  tbody.innerHTML = transitions
    .map((tr) => {
      const isOpen = tr.status === "IN_PROGRESS";
      const dur = isOpen ? `${tr.elapsed_sec}s (in progress)` : `${tr.duration_sec}s`;
      const reasonTag = tr.close_reason && tr.close_reason !== "transition" ? ` · ${tr.close_reason}` : "";
      return `
        <tr>
          <td class="mono">#${esc(tr.cycle_id)}</td>
          <td class="mono">${esc(tr.state)} · ${esc(tr.state_name)}</td>
          <td class="mono">${esc(shortTime(tr.started_at))}</td>
          <td class="mono">${esc(dur)}</td>
          <td>
            <span class="pill ${isOpen ? "pill-info" : "pill-neutral"}">${esc(tr.status)}${esc(reasonTag)}</span>
          </td>
        </tr>
      `;
    })
    .join("");
}

function renderInterlockCard(item, assetLabel) {
  const passed = Boolean(item.passed);
  return `
    <div class="interlock-item ${passed ? "safe" : "blocked"}">
      <div class="service-item-top">
        <div>
          ${assetLabel ? `<span class="muted-sm mono" style="margin-right:8px;">${esc(assetLabel)}</span>` : ""}
          <strong class="mono">${esc(item.service_name)}</strong>
        </div>
        <span class="pill ${passed ? "pill-success" : "pill-danger"}">
          ${passed ? "READY" : "INTERLOCK BLOCKED"}
        </span>
      </div>
      <div class="interlock-reason">${esc(item.reason)}</div>
      <div class="interlock-policy mono">Policy: ${esc(item.policy)}</div>
    </div>
  `;
}

// ---------------------------------------------------------------------------
// View 2: Work Orders (Master-Detail)
// ---------------------------------------------------------------------------
function getFilteredTickets() {
  return (state.data.tickets || []).filter((t) => {
    const assetMatch =
      state.ticketAssetFilter === "ALL" || (t.dcn_id || "") === state.ticketAssetFilter;
    const statusMatch =
      state.ticketStatusFilter === "ALL" ||
      String(t.status || "").toUpperCase() === state.ticketStatusFilter;
    return assetMatch && statusMatch;
  });
}

function renderWorkOrders(forceDetail = false) {
  const listEl = document.getElementById("ticketsMasterList");
  const countEl = document.getElementById("ticketsQueueCount");
  const filtered = getFilteredTickets();

  if (countEl) {
    countEl.textContent = `${filtered.length} item${filtered.length === 1 ? "" : "s"}`;
  }

  if (!filtered.length) {
    state.selectedTicketId = null;
    state.fingerprints.ticketDetail = "";
    listEl.innerHTML = `<div class="empty-pane">No work orders match the active filters.</div>`;
    document.getElementById("ticketDetailPane").innerHTML =
      `<div class="empty-pane">No work order selected.</div>`;
    return;
  }

  if (!filtered.some((t) => t.ticket_id === state.selectedTicketId)) {
    state.selectedTicketId = filtered[0].ticket_id;
    forceDetail = true;
  }

  listEl.innerHTML = filtered
    .map((t) => {
      const active = t.ticket_id === state.selectedTicketId ? "active" : "";
      const status = String(t.status || "OPEN").toUpperCase();
      return `
        <button class="master-row ${active}" data-select-ticket="${esc(t.ticket_id)}" type="button">
          <div class="master-row-top">
            <div class="badge-row">
              <span class="pill ${pillForTicketStatus(status)}">${esc(status)}</span>
              <span class="pill ${pillForSeverity(t.severity)}">${esc(t.severity)}</span>
            </div>
            <span class="mono muted-sm" style="margin:0;">${esc(t.dcn_id || "—")}</span>
          </div>
          <div class="master-row-title">${esc(t.title)}</div>
          <div class="master-row-meta mono">
            ${esc(t.ticket_id)} · ${esc(t.component || "—")} · ${esc(shortTime(t.created_at_utc))}
          </div>
        </button>
      `;
    })
    .join("");

  listEl.querySelectorAll("[data-select-ticket]").forEach((btn) => {
    btn.addEventListener("click", () => {
      state.selectedTicketId = btn.dataset.selectTicket;
      renderWorkOrders(true);
    });
  });

  const selected = filtered.find((t) => t.ticket_id === state.selectedTicketId);
  if (selected) {
    renderTicketDetail(selected, forceDetail);
  }
}

function renderTicketDetail(t, force = false) {
  // Preserve in-flight loading state while a mutation on this ticket is pending
  if (state.pendingActions.has(t.ticket_id) && !force) return;
  const fp = JSON.stringify(t);
  if (!force && fp === state.fingerprints.ticketDetail) return;
  state.fingerprints.ticketDetail = fp;

  const pane = document.getElementById("ticketDetailPane");
  const status = String(t.status || "OPEN").toUpperCase();
  const conf = t.confidence || {};
  const evidence = (t.evidence || []).map((e) => `<li>${esc(e)}</li>`).join("");
  const actions = (t.recommended_actions || []).map((a) => `<li>${esc(a)}</li>`).join("");
  const history = (t.status_history || [])
    .map(
      (h) =>
        `<div class="detail-meta mono">${esc(shortTime(h.at_utc))} · ${esc(h.from_status)} -> ${esc(h.to_status)} by ${esc(h.by)}${h.note ? ` — "${esc(h.note)}"` : ""}</div>`
    )
    .join("");

  pane.innerHTML = `
    <div class="badge-row">
      <span class="pill ${pillForTicketStatus(status)}">${esc(status)}</span>
      <span class="pill ${pillForSeverity(t.severity)}">SEVERITY: ${esc(t.severity)}</span>
      <span class="pill ${pillForConfidence(conf.level)}">CONFIDENCE: ${esc(conf.level || "N/A")}</span>
      <span class="pill pill-neutral mono">${esc(t.dcn_id || "—")} · ${esc(t.component || "—")}</span>
    </div>

    <div class="detail-title">${esc(t.title)}</div>
    <div class="detail-meta mono">
      ${esc(t.ticket_id)} · Created ${esc(shortTime(t.created_at_utc))} by ${esc(t.created_by || "agent")}
    </div>

    <p class="detail-summary">${esc(t.diagnosis_summary)}</p>

    ${
      conf.rationale
        ? `<div class="confidence-box"><strong>Confidence Rationale (${esc(conf.level)}):</strong> ${esc(conf.rationale)}</div>`
        : ""
    }

    <div class="two-col-lists">
      <div>
        <h5>Verified Evidence</h5>
        <ul>${evidence || "<li class='muted'>None listed</li>"}</ul>
      </div>
      <div>
        <h5>Recommended Actions</h5>
        <ul>${actions || "<li class='muted'>None listed</li>"}</ul>
      </div>
    </div>

    ${
      history
        ? `<div class="history-list"><div class="section-label">Status History</div>${history}</div>`
        : ""
    }

    <div class="action-bar">
      <input class="note-input" id="ticketNoteInput" type="text" placeholder="Optional maintenance or operator note..." />
      ${
        status === "OPEN"
          ? `<button class="btn btn-sm btn-primary" data-ticket-action="ACKNOWLEDGED" type="button">Acknowledge</button>`
          : ""
      }
      ${
        status !== "CLOSED"
          ? `<button class="btn btn-sm btn-success" data-ticket-action="CLOSED" type="button">Close Work Order</button>`
          : ""
      }
      ${
        status === "CLOSED"
          ? `<button class="btn btn-sm btn-secondary" data-ticket-action="OPEN" type="button">Reopen</button>`
          : ""
      }
    </div>
  `;

  pane.querySelectorAll("[data-ticket-action]").forEach((btn) => {
    btn.addEventListener("click", async () => {
      const newStatus = btn.dataset.ticketAction;
      const note = (document.getElementById("ticketNoteInput")?.value || "").trim();
      const ticketId = t.ticket_id;

      // Prevent concurrent mutations on this work order
      if (state.pendingActions.has(ticketId)) return;
      state.pendingActions.add(ticketId);

      const detailPane = document.getElementById("ticketDetailPane");
      detailPane?.querySelectorAll("button").forEach((b) => (b.disabled = true));
      btn.classList.add("is-loading");

      try {
        const res = await fetchJson(`/api/work-orders/${encodeURIComponent(ticketId)}`, {
          method: "PATCH",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ status: newStatus, note, operator: getOperatorName() }),
        });

        if (res.ok) {
          showFeedback("success", `Work order ${ticketId} updated to ${newStatus}.`);
        } else {
          showFeedback("error", `Unable to update ${ticketId}: ${res.body?.error || res.status}`);
        }
      } finally {
        state.pendingActions.delete(ticketId);
        btn.classList.remove("is-loading");
        detailPane?.querySelectorAll("button").forEach((b) => (b.disabled = false));
      }

      await refreshAll(true);
    });
  });
}

// ---------------------------------------------------------------------------
// View 3: HITL Approvals (contextual safety gate per pending request)
// ---------------------------------------------------------------------------
function findLiveInterlock(dcnId, serviceName) {
  const list = state.data.fleet?.interlocks_by_asset?.[dcnId] || [];
  return list.find((item) => item.service_name === serviceName) || null;
}

function renderApprovals() {
  const all = (state.data.approvals || []).filter(
    (a) => state.approvalAssetFilter === "ALL" || (a.dcn_id || "") === state.approvalAssetFilter
  );
  const pending = all.filter((a) => a.status === "PENDING_HUMAN_APPROVAL");
  const resolved = all.filter((a) => a.status !== "PENDING_HUMAN_APPROVAL");

  const pendingEl = document.getElementById("pendingApprovalsList");
  const resolvedEl = document.getElementById("resolvedApprovalsList");

  if (!pending.length) {
    pendingEl.innerHTML = `
      <div class="empty-ledger">
        No pending high-risk actions awaiting operator approval.
      </div>
    `;
  } else {
    pendingEl.innerHTML = pending
      .map((a) => {
        const args = a.arguments || {};
        const lastBlocked = a.last_blocked_attempt;
        const pendingDecision = state.pendingDecisionByApproval.get(a.approval_id);
        const isPending = Boolean(pendingDecision);
        const gate = findLiveInterlock(a.dcn_id, args.service_name);
        const isBlockedNow = gate ? !gate.passed : false;
        const gatePill = gate
          ? `<span class="pill ${gate.passed ? "pill-success" : "pill-danger"}" title="${esc(gate.reason)}">${gate.passed ? "GATE: READY" : "GATE: INTERLOCKED"}</span>`
          : "";
        return `
          <article class="approval-entry pending ${isBlockedNow ? "interlocked" : ""} ${isPending ? "is-loading" : ""}" data-approval-id="${esc(a.approval_id)}" ${isPending ? 'data-busy="true"' : ""}>
            <div class="badge-row">
              <span class="pill pill-accent">PENDING APPROVAL</span>
              <span class="pill pill-neutral mono">${esc(a.dcn_id || "—")}</span>
              <span class="pill pill-info mono">${esc(args.service_name || a.tool)}</span>
              ${gatePill}
            </div>
            <div class="detail-title" style="font-size:16px;">
              Restart Service: <span class="mono">${esc(args.service_name || "unknown")}</span>
            </div>
            <div class="detail-meta mono">
              ${esc(a.approval_id)} · Proposed ${esc(shortTime(a.created_at_utc))} by ${esc(a.actor)}
            </div>

            ${
              isBlockedNow
                ? `<div class="approval-gate-strip">${renderHatchBar({
                    conflict: true,
                    compact: true,
                    label: `LIVE GATE BLOCKED · ${gate.reason}`,
                  })}</div>`
                : ""
            }

            <p class="detail-summary" style="margin-top:10px;">
              <strong>Justification:</strong> ${esc(args.reason || "—")}
            </p>
            <div class="confidence-box">
              <strong>Interlock at Proposal:</strong> ${esc(a.interlock_at_proposal?.reason || "—")}
            </div>

            ${
              lastBlocked
                ? `<div class="inline-alert danger" style="margin-top:12px;margin-bottom:0;">
                     <strong>Last Attempt Blocked (${esc(shortTime(lastBlocked.at_utc))} by ${esc(lastBlocked.by)}):</strong>
                     ${esc(lastBlocked.reason)}
                   </div>`
                : ""
            }

            <div class="action-bar">
              <input class="note-input" id="appr-note-${esc(a.approval_id)}" type="text" placeholder="Operator note (recorded in audit log)..." />
              <button class="btn btn-sm btn-danger" data-appr-decision="APPROVE" data-appr-id="${esc(a.approval_id)}" data-appr-svc="${esc(args.service_name || "")}" data-appr-dcn="${esc(a.dcn_id || "")}" type="button" ${isPending ? "disabled" : ""}>
                ${pendingDecision === "APPROVE" ? '<span class="btn-spinner" aria-hidden="true"></span> Executing...' : "Approve &amp; Execute"}
              </button>
              <button class="btn btn-sm btn-secondary" data-appr-decision="REJECT" data-appr-id="${esc(a.approval_id)}" data-appr-svc="${esc(args.service_name || "")}" data-appr-dcn="${esc(a.dcn_id || "")}" type="button" ${isPending ? "disabled" : ""}>
                ${pendingDecision === "REJECT" ? '<span class="btn-spinner" aria-hidden="true"></span> Rejecting...' : "Reject"}
              </button>
            </div>
          </article>
        `;
      })
      .join("");

    pendingEl.querySelectorAll("[data-appr-decision]").forEach((btn) => {
      btn.addEventListener("click", async () => {
        const approvalId = btn.dataset.apprId;
        if (state.pendingActions.has(approvalId)) return;
        const decision = btn.dataset.apprDecision;
        const serviceName = btn.dataset.apprSvc;
        const dcnId = btn.dataset.apprDcn;
        const note = (document.getElementById(`appr-note-${approvalId}`)?.value || "").trim();

        if (decision === "APPROVE") {
          // The approval is locked only after the operator confirms the modal.
          openConfirmModal(approvalId, serviceName, dcnId, note);
        } else {
          await submitApprovalDecision(approvalId, "REJECT", note);
        }
      });
    });
  }

  if (!resolved.length) {
    resolvedEl.innerHTML = `<div class="empty-ledger">No resolved approval decisions yet.</div>`;
  } else {
    resolvedEl.innerHTML = resolved
      .map((a) => {
        const args = a.arguments || {};
        return `
          <article class="approval-entry">
            <div class="badge-row">
              <span class="pill ${pillForDecision(a.status)}">${esc(a.status)}</span>
              <span class="pill pill-neutral mono">${esc(a.dcn_id || "—")}</span>
              <span class="pill pill-neutral mono">${esc(args.service_name || a.tool)}</span>
            </div>
            <div class="detail-meta mono" style="margin-top:8px;">
              ${esc(a.approval_id)} · Resolved ${esc(shortTime(a.resolved_at_utc))} by ${esc(a.resolved_by || "operator")}
              ${a.operator_note ? ` · "${esc(a.operator_note)}"` : ""}
            </div>
          </article>
        `;
      })
      .join("");
  }
}

function openConfirmModal(approvalId, serviceName, dcnId, note) {
  state.modalAction = { approvalId, serviceName, dcnId, note };
  document.getElementById("modalDescription").innerHTML = `
    You are about to restart <strong class="mono">${esc(serviceName)}</strong> on asset
    <strong class="mono">${esc(dcnId || "—")}</strong> for request
    <strong class="mono">${esc(approvalId)}</strong> as operator
    <strong class="mono">${esc(getOperatorName())}</strong>.
  `;
  document.getElementById("confirmModal").classList.remove("hidden");
}

function closeConfirmModal() {
  const action = state.modalAction;
  // Keep the confirmation visible until the in-flight request and refresh finish.
  if (action && state.pendingActions.has(action.approvalId)) return;
  state.modalAction = null;
  document.getElementById("confirmModal").classList.add("hidden");
}

async function submitApprovalDecision(approvalId, decision, note) {
  // Guard against concurrent mutations on the same approval
  if (state.pendingActions.has(approvalId)) return;
  state.pendingActions.add(approvalId);
  state.pendingDecisionByApproval.set(approvalId, decision);
  const card = [...document.querySelectorAll("article.approval-entry[data-approval-id]")]
    .find((entry) => entry.dataset.approvalId === approvalId);
  if (card) {
    card.classList.add("is-loading");
    card.setAttribute("data-busy", "true");
    card.querySelectorAll("button").forEach((button) => {
      button.disabled = true;
      const buttonDecision = button.dataset.apprDecision;
      if (buttonDecision === decision) {
        button.innerHTML = `<span class="btn-spinner" aria-hidden="true"></span> ${decision === "APPROVE" ? "Executing..." : "Rejecting..."}`;
      }
    });
  }

  try {
    if (decision === "APPROVE") {
      showFeedback("warn", `Waiting for safe-state window & executing ${approvalId}...`);
    }

    const res = await fetchJson(`/api/approvals/${encodeURIComponent(approvalId)}/decision`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ decision, note, operator: getOperatorName() }),
    });

    const status = res.body?.status || `HTTP_${res.status}`;
    if (res.ok && status === "EXECUTED") {
      const waited = Number(res.body?.waited_sec ?? 0);
      const waitedSuffix = waited > 0 ? ` (waited ${waited}s for safe state)` : "";
      showFeedback("success", `Action EXECUTED (${approvalId}): ${res.body.service_name} restarted safely.${waitedSuffix}`);
    } else if (res.ok && status === "DENIED_BY_HUMAN") {
      showFeedback("warn", `Request ${approvalId} rejected by operator.`);
    } else if (status === "BLOCKED_BY_INTERLOCK_RECHECK") {
      showFeedback("error", `HARD INTERLOCK BLOCKED (${approvalId}): ${res.body.reason}`);
    } else if (status === "WELDING_STUCK_TIMEOUT") {
      showFeedback("error", `WELDING STUCK TIMEOUT (${approvalId}): ${res.body.reason || "Machine remained in WELDING beyond safe-state wait window."}`);
    } else if (status === "TIMEOUT_REACHED") {
      showFeedback("warn", `Rollout timeout reached (${approvalId}): ${res.body.error}`);
    } else {
      showFeedback("error", `Decision failed (${status}): ${res.body?.reason || res.body?.error || "Unknown error"}`);
    }

    // Render Post-Action Agent Diagnosis panel if present
    if (res.body?.post_action_diagnosis) {
      renderPostActionDiagnosis({
        approvalId,
        status,
        diagnosis: res.body.post_action_diagnosis,
        threadId: res.body.thread_id || null,
      });
    }

    await refreshAll(true);
  } finally {
    state.pendingActions.delete(approvalId);
    state.pendingDecisionByApproval.delete(approvalId);
    if (card) {
      card.classList.remove("is-loading");
      card.removeAttribute("data-busy");
      card.querySelectorAll("button").forEach((button) => (button.disabled = false));
    }
    renderApprovals();
  }
}

// ---------------------------------------------------------------------------
// Post-Action Agent Diagnosis Panel (Approvals View)
// ---------------------------------------------------------------------------
function renderPostActionDiagnosis({ approvalId, status, diagnosis, threadId }) {
  const container = document.getElementById("postActionDiagnosisContainer");
  if (!container) return;

  const statusPillClass = pillForDecision(status);
  const threadButton = threadId
    ? `<button class="btn btn-sm btn-primary" data-open-thread="${esc(threadId)}" type="button">Open in AI Agent</button>`
    : "";

  container.innerHTML = `
    <article class="post-action-diagnosis" data-approval-id="${esc(approvalId)}">
      <div class="post-action-head">
        <div>
          <span class="sheet-head-title">Post-Action Agent Diagnosis</span>
          <span class="badge-row" style="margin-top:4px;">
            <span class="pill ${statusPillClass} mono">${esc(status)}</span>
            <span class="pill pill-neutral mono">${esc(approvalId)}</span>
          </span>
        </div>
        <button class="btn btn-sm btn-ghost post-action-dismiss" type="button" aria-label="Dismiss diagnosis">Dismiss</button>
      </div>
      <div class="post-action-body md-body">
        ${renderMarkdown(diagnosis)}
      </div>
      <div class="post-action-foot">
        ${threadButton}
      </div>
    </article>
  `;

  // Wire up dismiss button
  container.querySelector(".post-action-dismiss")?.addEventListener("click", () => {
    container.innerHTML = "";
    container.classList.add("hidden");
  });

  // Wire up "Open in AI Agent" button
  if (threadId) {
    container.querySelector("[data-open-thread]")?.addEventListener("click", () => {
      container.innerHTML = "";
      container.classList.add("hidden");
      switchView("ai-agent");
      loadAiThreads();
      openAiThread(threadId);
    });
  }

  container.classList.remove("hidden");
}

function clearPostActionDiagnosis() {
  const container = document.getElementById("postActionDiagnosisContainer");
  if (container) {
    container.innerHTML = "";
    container.classList.add("hidden");
  }
}

// ---------------------------------------------------------------------------
// Renderizador Markdown leve, offline e seguro contra XSS (sem CDN)
// ---------------------------------------------------------------------------
function renderInlineMarkdown(raw) {
  const parts = String(raw ?? "").split(/(`[^`]+`)/g);
  return parts
    .map((part) => {
      if (part.startsWith("`") && part.endsWith("`") && part.length >= 2) {
        return `<code>${esc(part.slice(1, -1))}</code>`;
      }
      let out = esc(part);
      out = out.replace(/\*\*(.+?)\*\*/g, "<strong>$1</strong>");
      out = out.replace(/(^|[^\w*])\*([^*\s](?:[^*]*[^*\s])?)\*(?!\w)/g, "$1<em>$2</em>");
      return out;
    })
    .join("");
}

function parseTableRow(line) {
  let trimmed = line.trim();
  if (trimmed.startsWith("|")) trimmed = trimmed.slice(1);
  if (trimmed.endsWith("|")) trimmed = trimmed.slice(0, -1);
  return trimmed.split("|").map((c) => c.trim());
}

function highlightCodeBlock(rawCode) {
  const tokenRegex =
    /(\(\*[\s\S]*?\*\)|\/\/[^\n]*|--[^\n]*|"(?:\\.|[^"\\])*"|'(?:\\.|[^'\\])*'|\b(?:IF|THEN|ELSE|ELSIF|END_IF|CASE|OF|END_CASE|WHILE|DO|END_WHILE|FOR|TO|END_FOR|AND|OR|NOT|XOR|VAR|VAR_INPUT|VAR_OUTPUT|END_VAR|PROGRAM|END_PROGRAM|FUNCTION|RETURN|SELECT|FROM|WHERE|ORDER|BY|LIMIT|BEGIN|END)\b|\b(?:TRUE|FALSE|NULL|None|true|false|null)\b|:=|<=|>=|<>|=>|\b\d+(?:\.\d+)?\b)/g;

  let result = "";
  let lastIndex = 0;
  let match;
  while ((match = tokenRegex.exec(rawCode)) !== null) {
    if (match.index > lastIndex) {
      result += esc(rawCode.slice(lastIndex, match.index));
    }
    const tok = match[0];
    let cls = "tok-kw";
    if (tok.startsWith("//") || tok.startsWith("--") || tok.startsWith("(*")) {
      cls = "tok-comment";
    } else if (tok.startsWith("\"") || tok.startsWith("'")) {
      cls = "tok-str";
    } else if (/^(?:TRUE|FALSE|NULL|None|true|false|null)$/.test(tok)) {
      cls = "tok-bool";
    } else if (/^(?::=|<=|>=|<>|=>)$/.test(tok)) {
      cls = "tok-op";
    } else if (/^\d/.test(tok)) {
      cls = "tok-num";
    }
    result += `<span class="${cls}">${esc(tok)}</span>`;
    lastIndex = tokenRegex.lastIndex;
  }
  if (lastIndex < rawCode.length) {
    result += esc(rawCode.slice(lastIndex));
  }
  return result;
}

function renderMarkdown(markdownText) {
  const lines = String(markdownText ?? "").replace(/\r\n/g, "\n").split("\n");
  const html = [];
  let i = 0;

  while (i < lines.length) {
    const line = lines[i];
    const trimmed = line.trim();

    if (!trimmed) {
      i += 1;
      continue;
    }

    // Fenced code block (```lang ... ```)
    if (trimmed.startsWith("```")) {
      const lang = trimmed.slice(3).trim() || "code";
      const codeLines = [];
      i += 1;
      while (i < lines.length && !lines[i].trim().startsWith("```")) {
        codeLines.push(lines[i]);
        i += 1;
      }
      if (i < lines.length) i += 1;
      html.push(
        `<div class="md-code-block"><div class="md-code-head"><span>${esc(lang)}</span></div><pre><code>${highlightCodeBlock(codeLines.join("\n"))}</code></pre></div>`
      );
      continue;
    }

    // Horizontal rule
    if (/^([-*_]\s*){3,}$/.test(trimmed)) {
      html.push("<hr />");
      i += 1;
      continue;
    }

    // Headings (# .. ####)
    const headingMatch = trimmed.match(/^(#{1,4})\s+(.+)$/);
    if (headingMatch) {
      const lvl = headingMatch[1].length;
      html.push(`<h${lvl}>${renderInlineMarkdown(headingMatch[2])}</h${lvl}>`);
      i += 1;
      continue;
    }

    // GFM Table
    if (
      trimmed.includes("|") &&
      i + 1 < lines.length &&
      /^\s*\|?[\s:-]+\|[\s|:-]*$/.test(lines[i + 1].trim())
    ) {
      const headers = parseTableRow(trimmed);
      i += 2;
      const bodyRows = [];
      while (i < lines.length && lines[i].trim() && lines[i].includes("|")) {
        bodyRows.push(parseTableRow(lines[i]));
        i += 1;
      }
      const thHtml = headers.map((h) => `<th>${renderInlineMarkdown(h)}</th>`).join("");
      const tbHtml = bodyRows
        .map(
          (row) =>
            `<tr>${headers
              .map((_, idx) => `<td>${renderInlineMarkdown(row[idx] ?? "")}</td>`)
              .join("")}</tr>`
        )
        .join("");
      html.push(
        `<div class="md-table-wrap"><table><thead><tr>${thHtml}</tr></thead><tbody>${tbHtml}</tbody></table></div>`
      );
      continue;
    }

    // Blockquote
    if (trimmed.startsWith(">")) {
      const quoteLines = [];
      while (i < lines.length && lines[i].trim().startsWith(">")) {
        quoteLines.push(lines[i].trim().replace(/^>\s?/, ""));
        i += 1;
      }
      html.push(
        `<blockquote><p>${quoteLines.map((q) => renderInlineMarkdown(q)).join("<br />")}</p></blockquote>`
      );
      continue;
    }

    // Unordered list
    if (/^[-*+]\s+/.test(trimmed)) {
      const items = [];
      while (i < lines.length && /^\s*[-*+]\s+/.test(lines[i])) {
        items.push(lines[i].replace(/^\s*[-*+]\s+/, ""));
        i += 1;
      }
      html.push(
        `<ul>${items.map((it) => `<li>${renderInlineMarkdown(it)}</li>`).join("")}</ul>`
      );
      continue;
    }

    // Ordered list
    if (/^\d+\.\s+/.test(trimmed)) {
      const items = [];
      while (i < lines.length && /^\s*\d+\.\s+/.test(lines[i])) {
        items.push(lines[i].replace(/^\s*\d+\.\s+/, ""));
        i += 1;
      }
      html.push(
        `<ol>${items.map((it) => `<li>${renderInlineMarkdown(it)}</li>`).join("")}</ol>`
      );
      continue;
    }

    // Paragraph
    const paraLines = [];
    while (i < lines.length) {
      const cur = lines[i].trim();
      if (
        !cur ||
        cur.startsWith("```") ||
        /^#{1,4}\s+/.test(cur) ||
        /^([-*_]\s*){3,}$/.test(cur) ||
        cur.startsWith(">") ||
        /^[-*+]\s+/.test(cur) ||
        /^\d+\.\s+/.test(cur)
      ) {
        break;
      }
      if (
        cur.includes("|") &&
        i + 1 < lines.length &&
        /^\s*\|?[\s:-]+\|[\s|:-]*$/.test(lines[i + 1].trim())
      ) {
        break;
      }
      paraLines.push(cur);
      i += 1;
    }
    html.push(`<p>${paraLines.map((pl) => renderInlineMarkdown(pl)).join("<br />")}</p>`);
  }

  return html.join("\n");
}

// ---------------------------------------------------------------------------
// View 4: Incidents (Master-Detail)
// ---------------------------------------------------------------------------
function renderIncidentsList(totalCount) {
  const all = state.data.incidents || [];
  const items = all.filter(
    (inc) => state.incidentAssetFilter === "ALL" || (inc.dcn_id || "") === state.incidentAssetFilter
  );
  const shownCount = state.incidentAssetFilter === "ALL" ? totalCount : items.length;
  document.getElementById("incidentsCountLabel").textContent =
    `${shownCount} report${shownCount === 1 ? "" : "s"}`;

  const listEl = document.getElementById("incidentsMasterList");
  const assetLinkBtn = document.getElementById("incidentAssetLink");
  const chatLinkBtn = document.getElementById("incidentChatLink");

  if (!items.length) {
    state.selectedIncidentFile = null;
    listEl.innerHTML = `<div class="empty-pane">No incident reports match the active filter.</div>`;
    document.getElementById("incidentViewerTitle").textContent = "Incident Report";
    document.getElementById("incidentViewerMeta").textContent = "—";
    assetLinkBtn.classList.add("hidden");
    chatLinkBtn.classList.add("hidden");
    document.getElementById("incidentViewerBody").innerHTML =
      `<p class="muted">Automated diagnostic reports will appear here when monitoring rules trigger.</p>`;
    return;
  }

  if (!items.some((inc) => inc.file === state.selectedIncidentFile)) {
    state.selectedIncidentFile = items[0].file;
    loadIncidentContent(items[0].file);
  }

  listEl.innerHTML = items
    .map((inc) => {
      const active = inc.file === state.selectedIncidentFile ? "active" : "";
      return `
        <button class="master-row ${active}" data-incident-file="${esc(inc.file)}" type="button">
          <div class="master-row-top">
            <div class="badge-row">
              <span class="pill pill-warn">${esc(humanizeSlug(inc.kind))}</span>
              <span class="pill pill-neutral mono">${esc(inc.dcn_id || "—")}</span>
            </div>
            <span class="mono muted-sm" style="margin:0;">${esc(inc.timestamp)}</span>
          </div>
          <div class="master-row-title">${esc(inc.trigger || "Triggered anomaly")}</div>
        </button>
      `;
    })
    .join("");

  listEl.querySelectorAll("[data-incident-file]").forEach((btn) => {
    btn.addEventListener("click", () => loadIncidentContent(btn.dataset.incidentFile));
  });
}

async function loadIncidentContent(filename) {
  state.selectedIncidentFile = filename;
  document.querySelectorAll("[data-incident-file]").forEach((el) => {
    el.classList.toggle("active", el.dataset.incidentFile === filename);
  });

  const assetLinkBtn = document.getElementById("incidentAssetLink");
  const chatLinkBtn = document.getElementById("incidentChatLink");
  const res = await fetchJson(`/api/incidents/${encodeURIComponent(filename)}`);
  if (!res.ok) {
    document.getElementById("incidentViewerTitle").textContent = "Incident Report";
    document.getElementById("incidentViewerMeta").textContent = "Unavailable";
    assetLinkBtn.classList.add("hidden");
    chatLinkBtn.classList.add("hidden");
    document.getElementById("incidentViewerBody").innerHTML =
      `<p class="muted">Unable to load report: ${esc(res.body?.detail || res.status)}</p>`;
    return;
  }

  const meta = res.body.meta || {};
  const dcnId = meta.dcn_id || "";
  const incidentId = meta.incident_id || filename;
  document.getElementById("incidentViewerTitle").textContent = humanizeSlug(meta.kind);
  document.getElementById("incidentViewerMeta").textContent =
    `${meta.timestamp || "—"} · ${meta.trigger || ""}`;

  if (dcnId) {
    assetLinkBtn.innerHTML = `<span class="mono">${esc(dcnId)}</span>${SVG_ARROW_RIGHT}`;
    assetLinkBtn.dataset.dcnId = dcnId;
    assetLinkBtn.classList.remove("hidden");
  } else {
    assetLinkBtn.classList.add("hidden");
  }

  if (incidentId) {
    chatLinkBtn.innerHTML = `<span>Ask AI Agent</span>${SVG_ARROW_RIGHT}`;
    chatLinkBtn.dataset.incidentId = incidentId;
    chatLinkBtn.classList.remove("hidden");
  } else {
    chatLinkBtn.classList.add("hidden");
  }

  document.getElementById("incidentViewerBody").innerHTML = renderMarkdown(res.body.content || "");
}

// ---------------------------------------------------------------------------
// View 5: Audit Log
// ---------------------------------------------------------------------------
function renderAuditLog() {
  const tbody = document.getElementById("auditTableBody");
  const countEl = document.getElementById("auditCountLabel");
  const filtered = (state.data.audit || []).filter((e) => {
    const assetMatch =
      state.auditAssetFilter === "ALL" || (e.dcn_id || "") === state.auditAssetFilter;
    const decMatch =
      state.auditDecisionFilter === "ALL" ||
      String(e.decision || "").toUpperCase().includes(state.auditDecisionFilter);
    return assetMatch && decMatch;
  });

  if (countEl) {
    countEl.textContent = `${filtered.length} entr${filtered.length === 1 ? "y" : "ies"}`;
  }

  if (!filtered.length) {
    tbody.innerHTML = `<tr><td colspan="7" class="muted">No audit entries match the active filters.</td></tr>`;
    return;
  }

  tbody.innerHTML = filtered
    .map((entry) => {
      const args = entry.arguments || {};
      const target =
        args.service_name ||
        args.ticket_id ||
        args.title ||
        entry.result?.ticket_id ||
        entry.result?.status ||
        "—";
      return `
        <tr>
          <td class="mono">${esc(shortTime(entry.timestamp_utc))}</td>
          <td class="mono">${esc(entry.dcn_id || "—")}</td>
          <td class="mono">${esc(entry.actor)} <span class="muted">(${esc(entry.mode)})</span></td>
          <td class="mono">${esc(entry.tool)}</td>
          <td><span class="pill ${pillForDecision(entry.decision)}">${esc(entry.decision)}</span></td>
          <td>${esc(target)}</td>
          <td>
            <button class="btn btn-sm btn-ghost" data-audit-inspect="${esc(entry.timestamp_utc)}" type="button" title="Inspect audit entry">Inspect</button>
          </td>
        </tr>
      `;
    })
    .join("");

  // Wire up audit inspect buttons (delegated per render since innerHTML is rebuilt)
  tbody.querySelectorAll("[data-audit-inspect]").forEach((btn) => {
    btn.addEventListener("click", () => {
      const ts = btn.dataset.auditInspect;
      const entry = (state.data.audit || []).find((e) => shortTime(e.timestamp_utc) === ts);
      if (!entry) return;
      openAuditInspectModal(entry);
    });
  });
}

function openAuditInspectModal(entry) {
  const modal = document.getElementById("auditInspectModal");
  const statusPill = document.getElementById("auditInspectStatusPill");
  const metaStrip = document.getElementById("auditInspectMetaStrip");
  const jsonPre = document.getElementById("auditInspectJson");

  statusPill.className = `pill ${pillForDecision(entry.decision)} mono`;
  statusPill.textContent = entry.decision || "—";

  metaStrip.innerHTML = `
    <span class="meta-item"><strong>Timestamp</strong> ${esc(shortTime(entry.timestamp_utc))}</span>
    <span class="meta-item"><strong>Actor</strong> ${esc(entry.actor)} (${esc(entry.mode || "—")})</span>
    <span class="meta-item"><strong>Tool</strong> ${esc(entry.tool || "—")}</span>
    <span class="meta-item"><strong>DCN</strong> ${esc(entry.dcn_id || "—")}</span>
    <span class="meta-item"><strong>Status</strong> ${esc(entry.decision || "—")}</span>
  `;

  jsonPre.textContent = JSON.stringify(entry, null, 2);

  modal.classList.remove("hidden");
}

function closeAuditInspectModal() {
  document.getElementById("auditInspectModal").classList.add("hidden");
}

// ---------------------------------------------------------------------------
// View 6: AI Agent (chat interativo com o agente de operações)
// ---------------------------------------------------------------------------

async function loadAiThreads(force = false) {
  const res = await fetchJson("/api/chat/threads");
  if (!res.ok) {
    showFeedback("error", `Não foi possível carregar conversas: ${res.body?.detail || res.status}`);
    return;
  }
  const items = res.body.items || [];
  const fp = JSON.stringify(items);
  if (!force && fp === state.fingerprints.threads) return;
  state.fingerprints.threads = fp;
  state.aiAgent.threads = items;
  setNavBadge("navBadgeChats", items.length, false);
  renderAiThreads();
}

function renderAiThreads() {
  const listEl = document.getElementById("aiThreadsList");
  const countEl = document.getElementById("aiThreadsCount");
  const items = state.aiAgent.threads || [];
  countEl.textContent = `${items.length} conversation${items.length === 1 ? "" : "s"}`;

  if (!items.length) {
    listEl.innerHTML = `<div class="empty-pane">Nenhuma conversa ainda. Use "New Chat" ou retome um incidente para começar.</div>`;
    return;
  }

  listEl.innerHTML = items
    .map((t) => {
      const active = t.thread_id === state.aiAgent.activeThreadId;
      const when = shortTime(t.updated_at || t.created_at);
      const msgCount = Number(t.message_count || 0);
      return `
        <button class="master-row ${active ? "active" : ""}" data-select-thread="${esc(t.thread_id)}" type="button">
          <div class="master-row-top">
            <div class="badge-row">
              ${t.incident_id ? `<span class="pill pill-neutral mono">INCIDENT</span>` : ""}
              <span class="pill pill-neutral">${esc(t.source || "console")}</span>
            </div>
            <span class="mono muted-sm" style="margin:0;">${when}</span>
          </div>
          <div class="master-row-title">${esc(t.title || "Sem título")}</div>
          <div class="master-row-meta mono">
            ${esc(t.thread_id)} · ${msgCount} ${msgCount === 1 ? "mensagem" : "mensagens"}${t.incident_id && t.incident_id !== t.thread_id ? ` · ${esc(t.incident_id)}` : ""}
          </div>
        </button>
      `;
    })
    .join("");

  listEl.querySelectorAll("[data-select-thread]").forEach((btn) => {
    btn.addEventListener("click", () => {
      openAiThread(btn.dataset.selectThread);
    });
  });
}

async function openAiThread(threadId) {
  const res = await fetchJson(`/api/chat/threads/${encodeURIComponent(threadId)}`);
  if (!res.ok) {
    showFeedback("error", `Não foi possível carregar a conversa: ${res.body?.detail || res.status}`);
    return;
  }
  setAiMode("chat");
  document.getElementById("aiIncidentNotice").classList.add("hidden");
  document.getElementById("aiNewChatView").classList.add("hidden");
  document.getElementById("aiResumeView").classList.add("hidden");
  displayAiThread(res.body.thread || {}, res.body.messages || []);
}

function displayAiThread(thread, messages) {
  state.aiAgent.activeThreadId = thread.thread_id || null;
  state.aiAgent.activeIncidentId = thread.incident_id || null;
  state.fingerprints.aiMessages = "";

  document.getElementById("aiEmptyChat").classList.add("hidden");

  renderAiChatHeader(thread);
  renderAiMessages(messages);
  renderAiThreads();
  scrollAiMessagesToBottom();
  document.getElementById("aiComposer")?.focus();
}

function renderAiChatHeader(thread) {
  document.getElementById("aiChatTitle").textContent = thread.title || (thread.incident_meta ? humanizeSlug(thread.incident_meta.kind) : null) || thread.thread_id || "Conversa";
  const metaParts = [thread.thread_id || "—"];
  if (thread.incident_id && thread.incident_id !== thread.thread_id) metaParts.push(`incidente ${thread.incident_id}`);
  document.getElementById("aiChatMeta").textContent = metaParts.join(" · ");

  const badge = document.getElementById("aiIncidentBadge");
  if (thread.incident_id) {
    badge.textContent = `INCIDENT · ${thread.incident_id}`;
    badge.classList.remove("hidden");
  } else {
    badge.classList.add("hidden");
  }
}

function renderAiMessages(messages) {
  const container = document.getElementById("aiMessages");
  const wrap = document.getElementById("aiMessagesWrap");
  const empty = document.getElementById("aiEmptyChat");
  const fp = JSON.stringify(messages);

  if (!state.aiAgent.sending && fp === state.fingerprints.aiMessages) return;
  state.fingerprints.aiMessages = fp;
  state.aiAgent.messages = messages || [];

  const wasAtBottom = container.scrollHeight - container.scrollTop <= container.clientHeight + 2;
  const prevScroll = container.scrollTop;
  const prevHeight = container.scrollHeight;

  if (!messages.length) {
    wrap.classList.add("hidden");
    empty.classList.remove("hidden");
    container.innerHTML = "";
    return;
  }
  wrap.classList.remove("hidden");
  empty.classList.add("hidden");

  container.innerHTML = messages.map((m) => renderAiMessage(m)).join("");

  if (prevHeight > 0 && prevHeight > container.clientHeight && !wasAtBottom) {
    container.scrollTop = (prevScroll / prevHeight) * container.scrollHeight;
  } else {
    container.scrollTop = container.scrollHeight;
  }
}

function renderAiMessage(m) {
  const role = String(m.role || "user");
  const isUser = role === "user";
  const avatar = isUser ? "U" : "A";
  const label = isUser ? "Operador" : "Agente";
  const contentHtml = isUser ? `<p>${esc(m.content || "")}</p>` : renderMarkdown(m.content || "");
  const toolBlocks = m.tool_calls && m.tool_calls.length ? renderAiToolCalls(m.tool_calls) : "";

  return `
    <div class="ai-message ${isUser ? "user" : "assistant"}">
      <div class="ai-avatar">${esc(avatar)}</div>
      <div>
        <div class="ai-bubble ${isUser ? "user" : ""}">
          ${toolBlocks}
          <div class="ai-content">${contentHtml}</div>
        </div>
        <div class="ai-message-meta mono">${esc(label)}</div>
      </div>
    </div>
  `;
}

function formatJsonValue(value) {
  if (value === null || value === undefined) return "null";
  if (typeof value === "string") {
    try {
      value = JSON.parse(value);
    } catch (_) {
      return String(value);
    }
  }
  return JSON.stringify(value, null, 2);
}

function renderAiToolCalls(toolCalls) {
  return `
    <details class="ai-tool-block">
      <summary>
        <span class="ai-tool-summary-label">${toolCalls.length} ${toolCalls.length === 1 ? "ferramenta carregada" : "ferramentas carregadas"}</span>
      </summary>
      <div class="ai-tool-body">
        ${toolCalls
          .map(
            (tc, idx) => `
            <div class="ai-tool-item">
              <div class="ai-tool-head"><span class="ai-tool-name mono">#${idx + 1} · ${esc(tc.name)}</span></div>
              <div class="ai-tool-args"><strong>Argumentos</strong><pre>${esc(formatJsonValue(tc.arguments ?? null))}</pre></div>
              <div class="ai-tool-result"><strong>Resultado</strong><pre>${esc(formatJsonValue(tc.result ?? null))}</pre></div>
            </div>
          `
          )
          .join("")}
      </div>
    </details>
  `;
}

function setAiSending(sending) {
  state.aiAgent.sending = sending;
  const input = document.getElementById("aiComposer");
  const btn = document.getElementById("aiSendBtn");
  const status = document.getElementById("aiSendingStatus");
  const hasText = Boolean(input?.value?.trim());
  status.classList.toggle("hidden", !sending);
  btn.disabled = sending || !hasText;
  btn.classList.toggle("is-loading", sending);
}

function appendAiUserMessage(text) {
  const container = document.getElementById("aiMessages");
  const wrap = document.getElementById("aiMessagesWrap");
  const empty = document.getElementById("aiEmptyChat");
  wrap.classList.remove("hidden");
  empty.classList.add("hidden");
  container.insertAdjacentHTML(
    "beforeend",
    `
    <div class="ai-message user">
      <div class="ai-avatar">U</div>
      <div>
        <div class="ai-bubble user">
          <div class="ai-content"><p>${esc(text)}</p></div>
        </div>
        <div class="ai-message-meta mono">Operador</div>
      </div>
    </div>
  `
  );
  container.scrollTop = container.scrollHeight;
  return container.lastElementChild;
}

async function sendAiMessageText(text, existingFailedEl = null) {
  const container = document.getElementById("aiMessages");
  const wrap = document.getElementById("aiMessagesWrap");
  const empty = document.getElementById("aiEmptyChat");

  let userEl = existingFailedEl;
  if (!userEl) {
    wrap.classList.remove("hidden");
    empty.classList.add("hidden");
    container.insertAdjacentHTML(
      "beforeend",
      `
      <div class="ai-message user">
        <div class="ai-avatar">U</div>
        <div>
          <div class="ai-bubble user">
            <div class="ai-content"><p>${esc(text)}</p></div>
          </div>
          <div class="ai-message-meta mono">Operador</div>
        </div>
      </div>
    `
    );
    userEl = container.lastElementChild;
  }

  const input = document.getElementById("aiComposer");
  const btn = document.getElementById("aiSendBtn");

  const threadId = state.aiAgent.activeThreadId || null;
  const incidentId = state.aiAgent.activeIncidentId || null;

  input.disabled = true;
  btn.disabled = true;
  setAiSending(true);
  input.value = "";

  document.getElementById("aiNewChatView").classList.add("hidden");
  document.getElementById("aiEmptyChat").classList.add("hidden");
  document.getElementById("aiMessagesWrap").classList.remove("hidden");

  try {
    const res = await fetchJson("/api/chat/messages", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        message: text,
        thread_id: threadId,
        incident_id: incidentId,
        operator: getOperatorName(),
      }),
    });
    if (!res.ok) throw new Error(res.body?.detail || res.body?.error || `HTTP ${res.status}`);

    const body = res.body || {};
    state.aiAgent.activeThreadId = body.thread_id || threadId;
    if (body.thread && body.thread.incident_id) {
      state.aiAgent.activeIncidentId = body.thread.incident_id;
    } else if (incidentId) {
      state.aiAgent.activeIncidentId = incidentId;
    }

    await loadAiThreads();
    setAiMode("chat");
    document.getElementById("aiIncidentNotice").classList.add("hidden");
    await openAiThread(state.aiAgent.activeThreadId);
  } catch (err) {
    showFeedback("error", `Não foi possível enviar a mensagem: ${err.message}`);

    userEl.classList.add("ai-message-failed");
    const errorBar = document.createElement("div");
    errorBar.className = "ai-message-error-bar";
    errorBar.innerHTML = `
      <svg width="13" height="13" viewBox="0 0 20 20" fill="none" stroke="currentColor" stroke-width="1.9" stroke-linecap="square" stroke-linejoin="round" aria-hidden="true"><path d="M10 3.2 17 15.8H3L10 3.2Z" /><path d="M10 8v3.5M10 13.8h.01" stroke-linecap="square" /></svg>
      <span class="mono"><strong>Falha ao enviar</strong></span>
      <span class="mono muted-sm">${esc(err.message)}</span>
      <button class="btn btn-sm btn-primary ai-retry-btn" type="button">Tentar novamente</button>
      <button class="btn btn-sm btn-secondary ai-cancel-btn" type="button">Cancelar</button>
    `;
    userEl.querySelector(".ai-content").after(errorBar);

    const retryBtn = errorBar.querySelector(".ai-retry-btn");
    const cancelBtn = errorBar.querySelector(".ai-cancel-btn");
    retryBtn.addEventListener("click", () => {
      errorBar.remove();
      userEl.classList.remove("ai-message-failed");
      sendAiMessageText(text, userEl);
    });
    cancelBtn.addEventListener("click", () => {
      userEl.remove();
      const msgsEl = document.getElementById("aiMessages");
      if (!msgsEl.hasChildNodes() && !state.aiAgent.activeThreadId) {
        document.getElementById("aiMessagesWrap").classList.add("hidden");
        document.getElementById("aiNewChatView").classList.remove("hidden");
      }
    });
  } finally {
    input.disabled = false;
    setAiSending(false);
    if (!state.aiAgent.sending) input.focus();
  }
}

async function handleAiSend() {
  const input = document.getElementById("aiComposer");
  const text = (input.value || "").trim();
  if (!text || state.aiAgent.sending) return;
  await sendAiMessageText(text);
}

function handleAiNewChat() {
  state.aiAgent.activeThreadId = null;
  state.aiAgent.activeIncidentId = null;
  state.fingerprints.aiMessages = "";

  document.getElementById("aiMessages").innerHTML = "";

  setAiMode("new-chat");

  document.getElementById("aiChatTitle").textContent = "New Chat";
  document.getElementById("aiChatMeta").textContent = "Escreva abaixo para criar uma nova conversa com o agente.";
  document.getElementById("aiIncidentBadge").classList.add("hidden");
  document.getElementById("aiSendBtn").disabled = true;

  renderAiThreads();
  document.getElementById("aiComposer").focus();
}

function handleAiResumeIncident() {
  setAiMode("resume-incident");
  document.getElementById("aiChatTitle").textContent = "Resume Incident";
  document.getElementById("aiChatMeta").textContent =
    "Selecione um incidente abaixo para abrir ou retomar o diagnóstico.";
  document.getElementById("aiIncidentBadge").classList.add("hidden");
  document.getElementById("aiIncidentSearch")?.focus();
  renderAiResumeList();
}

function handleAiSearchIncidents() {
  const q = document.getElementById("aiIncidentSearch").value || "";
  renderAiResumeList(q);
}

function openAiIncidentBySearch() {
  const q = (document.getElementById("aiIncidentSearch").value || "").trim();
  if (!q) return;
  openAiIncident(q);
}

let aiResumeLatestQuery = "";

function setAiMode(mode) {
  state.aiAgent.mode = mode;

  const newChatView = document.getElementById("aiNewChatView");
  const resumeView = document.getElementById("aiResumeView");
  const messagesWrap = document.getElementById("aiMessagesWrap");
  const emptyChat = document.getElementById("aiEmptyChat");
  const composerWrap = document.getElementById("aiComposerWrap");
  const notice = document.getElementById("aiIncidentNotice");

  newChatView.classList.add("hidden");
  resumeView.classList.add("hidden");
  messagesWrap.classList.add("hidden");
  emptyChat.classList.add("hidden");
  composerWrap.classList.add("hidden");
  notice.classList.add("hidden");

  const isChat = mode === "chat";
  const isResume = mode === "resume-incident";
  const isNew = mode === "new-chat";

  if (isChat) {
    messagesWrap.classList.remove("hidden");
    composerWrap.classList.remove("hidden");
  } else if (isResume) {
    resumeView.classList.remove("hidden");
  } else {
    newChatView.classList.remove("hidden");
    composerWrap.classList.remove("hidden");
  }

  // Feedback visual dos botões de modo no header
  const newChatBtn = document.getElementById("aiNewChatBtn");
  const resumeBtn = document.getElementById("aiResumeIncidentBtn");
  if (newChatBtn && resumeBtn) {
    if (isChat) {
      newChatBtn.classList.remove("btn-primary", "active");
      newChatBtn.classList.add("btn-secondary");
      resumeBtn.classList.remove("btn-primary", "active");
      resumeBtn.classList.add("btn-secondary");
    } else if (isNew) {
      newChatBtn.classList.remove("btn-secondary");
      newChatBtn.classList.add("btn-primary", "active");
      resumeBtn.classList.remove("btn-primary", "active");
      resumeBtn.classList.add("btn-secondary");
    } else if (isResume) {
      resumeBtn.classList.remove("btn-secondary");
      resumeBtn.classList.add("btn-primary", "active");
      newChatBtn.classList.remove("btn-primary", "active");
      newChatBtn.classList.add("btn-secondary");
    }
  }

  document.getElementById("aiSendBtn").disabled = state.aiAgent.sending || !(document.getElementById("aiComposer").value || "").trim();
}

async function loadAiIncidents(query = "") {
  let incidents = state.data.incidents || [];
  if (!incidents.length) {
    const res = await fetchJson("/api/incidents?limit=50");
    if (res.ok) incidents = res.body.items || [];
  }
  const q = (query || "").toLowerCase().trim();
  return incidents.filter((inc) => {
    const haystack = `${inc.incident_id || inc.file || ""} ${inc.kind || ""} ${inc.dcn_id || ""} ${inc.timestamp || ""} ${inc.trigger || ""}`.toLowerCase();
    return !q || haystack.includes(q);
  });
}

function renderAiResumeList(query = "") {
  aiResumeLatestQuery = query;
  const listEl = document.getElementById("aiResumeList");
  const emptyEl = document.getElementById("aiResumeEmpty");
  const countEl = document.getElementById("aiResumeCount");

  loadAiIncidents(query).then((incidents) => {
    if (query !== aiResumeLatestQuery) return;
    const filtered = incidents.slice(0, 50);
    countEl.textContent = `${filtered.length} incidente${filtered.length === 1 ? "" : "s"}`;
    listEl.innerHTML = "";
    if (!filtered.length) {
      emptyEl.classList.remove("hidden");
      return;
    }
    emptyEl.classList.add("hidden");
    listEl.innerHTML = filtered
      .map((inc) => {
        const id = inc.incident_id || inc.file || "—";
        return `
          <button class="master-row ai-incident-row" data-incident-id="${esc(id)}" type="button" role="option">
            <div class="master-row-top">
              <div class="badge-row">
                <span class="pill pill-neutral">${esc(inc.kind || "unknown")}</span>
                <span class="pill pill-neutral mono">${esc(inc.dcn_id || "—")}</span>
              </div>
              <span class="mono muted-sm" style="margin:0;">${esc(shortTime(inc.timestamp))}</span>
            </div>
            <div class="master-row-title mono">${esc(id)}</div>
            <div class="master-row-meta mono">${esc(inc.trigger || "Sem gatilho informado")}</div>
          </button>
        `;
      })
      .join("");
    listEl.querySelectorAll("[data-incident-id]").forEach((btn) => {
      btn.addEventListener("click", () => openAiIncident(btn.dataset.incidentId));
    });
  });
}

async function openAiIncident(incidentId) {
  const res = await fetchJson(`/api/chat/incidents/${encodeURIComponent(incidentId)}`);
  if (!res.ok) {
    showFeedback("error", `Não foi possível carregar o incidente ${esc(incidentId)}: ${res.body?.detail || res.status}`);
    return;
  }
  const data = res.body || {};
  setAiMode("chat");
  const thread = data.thread || data;
  const messages = data.messages || [];
  displayAiThread(thread, messages);
  document.getElementById("aiIncidentNotice").classList.toggle("hidden", Boolean(data.visible_in_console));
}

function scrollAiMessagesToBottom() {
  const container = document.getElementById("aiMessages");
  if (container) container.scrollTop = container.scrollHeight;
}

// ---------------------------------------------------------------------------
// Navegação, Drawer Mobile, Polling & Bootstrap
// ---------------------------------------------------------------------------
function setMobileMenuOpen(open) {
  const rail = document.getElementById("sidebarRail");
  const backdrop = document.getElementById("sidebarBackdrop");
  const btn = document.getElementById("mobileMenuBtn");
  if (!rail || !backdrop || !btn) return;
  rail.classList.toggle("open", open);
  backdrop.classList.toggle("hidden", !open);
  btn.setAttribute("aria-expanded", open ? "true" : "false");
}

function switchView(viewName) {
  state.activeView = viewName;
  const navHighlight = viewName === "asset-detail" ? "fleet" : viewName;

  document.querySelectorAll(".nav-item").forEach((btn) => {
    btn.classList.toggle("active", btn.dataset.view === navHighlight);
  });
  document.querySelectorAll(".view").forEach((sec) => {
    sec.classList.toggle("active", sec.id === `view-${viewName}`);
  });
  setMobileMenuOpen(false);
}

function switchAssetTab(tabName) {
  state.activeAssetTab = tabName;
  document.querySelectorAll(".utab-btn").forEach((btn) => {
    const isActive = btn.dataset.assetTab === tabName;
    btn.classList.toggle("active", isActive);
    btn.setAttribute("aria-selected", isActive ? "true" : "false");
  });
  document.querySelectorAll(".utab-panel").forEach((panel) => {
    panel.classList.toggle("active", panel.id === `asset-tab-${tabName}`);
  });
}

function startPolling() {
  stopPolling();
  state.pollTimer = setInterval(() => {
    if (state.pollingEnabled) {
      refreshAll(false);
    }
  }, POLL_INTERVAL_MS);
}

function stopPolling() {
  if (state.pollTimer) {
    clearInterval(state.pollTimer);
    state.pollTimer = null;
  }
}

function init() {
  const opInput = document.getElementById("operatorInput");
  const savedOp = localStorage.getItem("acp_console_operator");
  if (savedOp) opInput.value = savedOp;
  opInput.addEventListener("change", () => {
    localStorage.setItem("acp_console_operator", getOperatorName());
  });

  // Mobile drawer controls
  document.getElementById("mobileMenuBtn")?.addEventListener("click", () => {
    const rail = document.getElementById("sidebarRail");
    setMobileMenuOpen(!rail.classList.contains("open"));
  });
  document.getElementById("sidebarBackdrop")?.addEventListener("click", () => {
    setMobileMenuOpen(false);
  });

  // Escape closes modal or mobile drawer
  document.addEventListener("keydown", (ev) => {
    if (ev.key === "Escape") {
      if (!document.getElementById("confirmModal").classList.contains("hidden")) {
        closeConfirmModal();
      } else if (!document.getElementById("auditInspectModal").classList.contains("hidden")) {
        closeAuditInspectModal();
      } else {
        setMobileMenuOpen(false);
      }
    }
  });

  // Navegação principal da sidebar
  document.querySelectorAll(".nav-item").forEach((btn) => {
    btn.addEventListener("click", () => {
      switchView(btn.dataset.view);
      if (btn.dataset.view === "fleet") {
        refreshAll(false);
      }
      if (btn.dataset.view === "ai-agent") {
        loadAiThreads();
        if (state.aiAgent.mode === null) {
          handleAiNewChat();
        }
      }
    });
  });

  // Atalhos nos KPIs e cabeçalhos de folha
  document.querySelectorAll("[data-jump-view]").forEach((el) => {
    el.addEventListener("click", () => switchView(el.dataset.jumpView));
  });

  // Breadcrumb e ações no Asset Detail
  document.getElementById("backToFleetBtn").addEventListener("click", () => {
    switchView("fleet");
  });

  document.getElementById("detailTicketsBtn").addEventListener("click", () => {
    if (state.selectedDcnId) {
      state.ticketAssetFilter = state.selectedDcnId;
      document.getElementById("ticketAssetFilter").value = state.selectedDcnId;
    }
    switchView("work-orders");
    renderWorkOrders(true);
  });

  // Subtabs de Asset Detail
  document.querySelectorAll(".utab-btn").forEach((btn) => {
    btn.addEventListener("click", () => switchAssetTab(btn.dataset.assetTab));
  });

  // Filtros de Work Orders
  document.getElementById("ticketAssetFilter").addEventListener("change", (ev) => {
    state.ticketAssetFilter = ev.target.value;
    renderWorkOrders(true);
  });
  document.querySelectorAll("#ticketStatusFilter .seg-btn").forEach((btn) => {
    btn.addEventListener("click", () => {
      state.ticketStatusFilter = btn.dataset.filter;
      document.querySelectorAll("#ticketStatusFilter .seg-btn").forEach((b) => {
        b.classList.toggle("active", b === btn);
      });
      renderWorkOrders(true);
    });
  });

  // Filtro de Approvals
  document.getElementById("approvalAssetFilter").addEventListener("change", (ev) => {
    state.approvalAssetFilter = ev.target.value;
    renderApprovals();
  });

  // Filtro e link de ativo em Incidents
  document.getElementById("incidentAssetFilter").addEventListener("change", (ev) => {
    state.incidentAssetFilter = ev.target.value;
    renderIncidentsList(state.data.incidents.length);
  });
  document.getElementById("incidentAssetLink").addEventListener("click", (ev) => {
    const dcnId = ev.currentTarget.dataset.dcnId;
    if (dcnId) openAssetDetail(dcnId);
  });
  document.getElementById("incidentChatLink").addEventListener("click", (ev) => {
    const incidentId = ev.currentTarget.dataset.incidentId;
    if (!incidentId) return;
    switchView("ai-agent");
    loadAiThreads();
    openAiIncident(incidentId);
  });

  // Filtros de Audit Log
  document.getElementById("auditAssetFilter").addEventListener("change", (ev) => {
    state.auditAssetFilter = ev.target.value;
    renderAuditLog();
  });
  document.querySelectorAll("#auditDecisionFilter .seg-btn").forEach((btn) => {
    btn.addEventListener("click", () => {
      state.auditDecisionFilter = btn.dataset.filter;
      document.querySelectorAll("#auditDecisionFilter .seg-btn").forEach((b) => {
        b.classList.toggle("active", b === btn);
      });
      renderAuditLog();
    });
  });

  // Controles de polling e refresh manual
  document.getElementById("togglePollBtn").addEventListener("click", () => {
    state.pollingEnabled = !state.pollingEnabled;
    document.getElementById("pollDot").classList.toggle("active", state.pollingEnabled);
    document.getElementById("pollLabel").textContent = state.pollingEnabled ? "Live · 3s" : "Paused";
  });
  document.getElementById("refreshNowBtn").addEventListener("click", () => refreshAll(true));

  // Modal de confirmação HITL
  document.getElementById("modalCloseBtn").addEventListener("click", closeConfirmModal);
  document.getElementById("modalCancelBtn").addEventListener("click", closeConfirmModal);
  document.getElementById("confirmModal").addEventListener("click", (ev) => {
    if (ev.target === ev.currentTarget) closeConfirmModal();
  });
  document.getElementById("modalConfirmBtn").addEventListener("click", async () => {
    const action = state.modalAction;
    if (!action) return;

    const btn = document.getElementById("modalConfirmBtn");
    const dismissButtons = [
      document.getElementById("modalCancelBtn"),
      document.getElementById("modalCloseBtn"),
    ];
    [btn, ...dismissButtons].forEach((control) => {
      control.disabled = true;
    });
    btn.classList.add("is-loading");

    try {
      closeConfirmModal();
      await submitApprovalDecision(action.approvalId, "APPROVE", action.note);
    } finally {
      btn.classList.remove("is-loading");
      [btn, ...dismissButtons].forEach((control) => {
        control.disabled = false;
      });
      closeConfirmModal();
    }
  });

  // Audit Inspect Modal — close handlers
  document.getElementById("auditInspectCloseBtn")?.addEventListener("click", closeAuditInspectModal);
  document.getElementById("auditInspectDismissBtn")?.addEventListener("click", closeAuditInspectModal);
  document.getElementById("auditInspectModal")?.addEventListener("click", (ev) => {
    if (ev.target === ev.currentTarget) closeAuditInspectModal();
  });

  // ---------------------------------------------------------------------------
  // View 6: AI Agent — event listeners
  // ---------------------------------------------------------------------------
  const aiNewChatBtn = document.getElementById("aiNewChatBtn");
  const aiResumeIncidentBtn = document.getElementById("aiResumeIncidentBtn");
  const aiSendBtn = document.getElementById("aiSendBtn");
  const aiComposer = document.getElementById("aiComposer");
  const aiIncidentSearch = document.getElementById("aiIncidentSearch");
  const aiIncidentGoBtn = document.getElementById("aiIncidentGoBtn");

  aiNewChatBtn?.addEventListener("click", handleAiNewChat);
  aiResumeIncidentBtn?.addEventListener("click", handleAiResumeIncident);
  aiSendBtn?.addEventListener("click", handleAiSend);

  aiComposer?.addEventListener("input", () => {
    aiSendBtn.disabled = state.aiAgent.sending || !(aiComposer.value || "").trim();
  });
  aiComposer?.addEventListener("keydown", (ev) => {
    if (ev.key === "Enter" && !ev.shiftKey) {
      ev.preventDefault();
      handleAiSend();
    }
  });

  aiIncidentSearch?.addEventListener("input", (ev) => {
    renderAiResumeList(ev.target.value);
  });
  aiIncidentSearch?.addEventListener("keydown", (ev) => {
    if (ev.key === "Enter") {
      ev.preventDefault();
      openAiIncidentBySearch();
    }
  });
  aiIncidentGoBtn?.addEventListener("click", openAiIncidentBySearch);

  refreshAll(true);
  startPolling();
}

document.addEventListener("DOMContentLoaded", init);
