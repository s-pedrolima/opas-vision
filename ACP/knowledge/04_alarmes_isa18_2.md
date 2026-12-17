# Gerenciamento de Alarmes ISA-18.2 — Watcher Determinístico ACP

> **Implementação:** `ACP/watcher.py` — `AlarmManager` + avaliadores determinísticos (SQLite, sem LLM).
> **Princípio:** *Determinístico vigia, Probabilístico investiga.* Custo zero de LLM na vigilância contínua (2 s intervalo).

---

## 1. Visão Geral da Arquitetura de Alarmes

O Watcher roda a cada **2 segundos** (`CHECK_INTERVAL_SEC = 2.0`) e avalia **3 canais de alarme** independentes sobre o banco `OCF/data/historian.db`:

| Canal | Tipo | Fonte | Frequência | Custo LLM |
|-------|------|-------|------------|-----------|
| **State Timeout** | Travamento real (stall) | `state_cycles` (estado aberto) | 2 s | Zero (só dispara Agent se `RAISED`/`ESCALATED`) |
| **Slow Degradation** | Degradação pneumática/mecânica | `state_cycles` (mediana 3 ciclos) | 2 s | Zero |
| **Stale Telemetry** | Telemetria congelada | `telemetry` (heartbeat 10 s) | 2 s | Zero |

**Máquina de estados por canal (ISA-18.2 edge-triggered):**
```
NORMAL → RAISED (cross raise_threshold) → ACTIVE
ACTIVE → SUPPRESSED (persist above clear_threshold)
ACTIVE → ESCALATED (worsen ≥ escalation_factor + min_interval)
ACTIVE → RESOLVED (cross clear_threshold + off_delay)
```

---

## 2. Canal 1 — State Timeout (Travamento Real)

### 2.1 Lógica
Monitora **todos os 5 estados da FSM** quanto a tempo aberto excessivo (`ended_at IS NULL`).

| Estado | Nome | Timeout (RAISE) | Clear (histerese 80%) | Off-Delay |
|--------|------|-----------------|----------------------|-----------|
| 0 | `WAITING_FOR_PIECE` | 16.0 s | 12.8 s | 45 s |
| 1 | `PREPARING_TO_WELD` | 18.0 s | 14.4 s | 45 s |
| 2 | `WELDING` | 15.0 s | 12.0 s | 45 s |
| 3 | `FINISHING_PROCESS` | 18.0 s | 14.4 s | 45 s |
| 4 | `RELEASING_PIECE` | 5.0 s | 4.0 s | 45 s |

**Por que estes valores?**
- Estado 0: regime ~4.5 s, mas 1ª peça (cold start X=0→50 cm) = 10 s → 16 s separa claramente esteira parada de cold start.
- Estados 1 e 3: nominal ~5.0 s; degradação severa (factor 0.4) ~12.5 s → 18 s separa "movimento degradado" de "mecanismo travado".
- Estado 2: timer fixo `T_Weld = 10.0 s` → 15 s permite margem para jitter de scan.
- Estado 4: nominal ~0.5 s → 5 s ampla margem.

### 2.2 Histerese + Off-Delay Anti-Chattering (45 s)
- **Problema:** Estado muito degradado (ex.: 19 s) ultrapassa 18 s a cada ciclo, dispara, fecha, dispara de novo → *chattering* (tempestade de alarmes).
- **Solução ISA-18.2:** `clear_threshold = 80% × raise_threshold` + `off_delay_sec = 45 s`.
- Só `RESOLVED` se métrica ≤ clear_threshold **continuamente por 45 s** (~1–2 ciclos limpos).
- Se métrica voltar acima de clear_threshold antes de completar off-delay → cancela contagem, permanece `SUPPRESSED`.

### 2.3 Prompt Enviado ao Agent (se `RAISED`)
```
EVENTO DO WATCHER (state_timeout): O Estado 1 (PREPARING_TO_WELD)
no Ciclo #1234 atingiu 18.5 segundos aberto
(limiar configurado: 18.0s, início em 2026-12-15T19:20:10Z).

Verifique o estado ao vivo no OPC UA, os ciclos recentes no Historian,
a saúde do Docker Swarm, o histórico de incidentes, as Work Orders
abertas (get_open_work_orders) e a lógica do PLC.
Confirme se o travamento ainda persiste ou se já foi normalizado
(evento transitório), apresente o diagnóstico técnico e tome a
decisão operacional autônoma (abrir WO, enfileirar restart se houver
falha confirmada de container, ou justificar não abrir) registrando
o resultado na seção Decisão Operacional.
```

---

## 3. Canal 2 — Slow Degradation (Degradação Lenta Pneumática/Mecânica)

### 3.1 Lógica
Monitora **Estados 1 e 3** (movimentos pneumáticos) via **mediana dos últimos 3 ciclos concluídos** da sessão atual.

| Parâmetro | Valor | Justificativa |
|-----------|-------|---------------|
| `DEGRADATION_STATES` | (1, 3) | Estados com movimento pneumático (Base_Up/Down, Shield_Down/Up) |
| `DEGRADATION_WINDOW` | 3 ciclos | Janela curta para detectar degradação sustentada |
| `DEGRADATION_BASELINE_SEC` | 5.0 s | Tempo nominal de curso (Base_Up→Sensor, etc.) |
| `RAISE_FACTOR` | 1.35 (> 6.75 s) | +35% sobre baseline = degradação clara |
| `CLEAR_FACTOR` | 1.15 (≤ 5.75 s) | Histerese: normaliza só se cair para ≤ +15% |
| `ESCALATION_FACTOR` | 1.30 (+30%) | Re-alerta só se piorar ≥ 30% sobre último alerta |
| `ESCALATION_MIN_INTERVAL` | 120 s | Intervalo mínimo entre escalações |
| `MAX_CYCLE_AGE_SEC` | 600 s | Ignora ciclos > 10 min (protege subida da planta) |

### 3.2 Histerese (Banda Morta 5.75 s — 6.75 s)
```
Baseline: 5.0 s
RAISE  (> 6.75 s):  NORMAL → RAISED (dispara 1ª vez!)
CLEAR  (≤ 5.75 s):  ACTIVE → RESOLVED (histerese evita chattering na banda 5.75–6.75)
ESCALATED (≥ 1.30× último alerta + 120 s):  Re-alerta só se piorar significativamente
```

### 3.3 Guardas Contra Falso Alarme na Subida da Planta
1. **Fronteira de sessão:** Ignora ciclos anteriores ao último `close_reason IN ('shutdown','partial_startup')` (marcador de restart do Historian).
2. **Frescor de ciclo:** Ignora ciclos iniciados há > 600 s (`DEGRADATION_MAX_CYCLE_AGE_SEC`) — protege mesmo em encerramento abrupto sem marcador.
3. **Janela mínima:** Requer ≥ 3 ciclos concluídos na sessão atual (`DEGRADATION_WINDOW = 3`).

### 3.4 Prompt Enviado ao Agent (se `RAISED`)
```
EVENTO PREDITIVO DO WATCHER (slow_degradation): A mediana das
durações dos últimos 3 ciclos concluídos do
Estado 1 (PREPARING_TO_WELD) está em 8.54 s
(durações: [8.54, 8.54, 8.54] s; nominal ~5.0 s).

Consulte o Historian (incluindo estatísticas por estado e tempos
individuais de atuadores), o estado ao vivo, incidentes recentes,
Work Orders abertas (get_open_work_orders), saúde do Docker e o
código PLC para diagnosticar a causa raiz, estimar o impacto no
throughput e tomar a decisão operacional autônoma (abrir WO ou
justificar por que não abrir) na seção Decisão Operacional.
```

### 3.5 Escalação (`ESCALATED`)
- Dispara se métrica ≥ `último_alerta × 1.30` (+30%) **E** intervalo ≥ 120 s.
- Ex.: alerta anterior em 8.03 s → escala se ≥ 10.44 s após 120 s.
- Permite acompanhar degradação progressiva (ex.: vazamento piorando) sem *spam*.

---

## 4. Canal 3 — Stale Telemetry (Telemetria Congelada)

### 4.1 Lógica
Monitora **frescor da tabela `telemetry`** (heartbeat do Historian = 10 s).

| Parâmetro | Valor |
|-----------|-------|
| `STALE_TELEMETRY_RAISE_SEC` | 22.0 s (> 22 s sem amostra → RAISED) |
| `STALE_TELEMETRY_CLEAR_SEC` | 12.0 s (≤ 12 s → RESOLVED, histerese) |

### 4.2 Histerese
- **RAISE:** > 22 s sem nova linha (2.2× heartbeat nominal).
- **CLEAR:** ≤ 12 s (heartbeat voltou ao normal).
- Banda morta 12–22 s evita chattering se heartbeat oscilar.

### 4.3 Prompt Enviado ao Agent (se `RAISED`)
```
EVENTO DO WATCHER (stale_telemetry): O Historian não registra nenhuma
nova amostra nem heartbeat há 25.3 segundos (última leitura em
2026-12-15T19:25:10Z).

Verifique o estado ao vivo no OPC UA, a saúde/logs dos containers no
Docker Swarm, os últimos ciclos no Historian, incidentes recentes e
Work Orders abertas (get_open_work_orders) para identificar em qual
camada O-PAS ocorreu a interrupção e tomar a decisão operacional
autônoma (abrir WO e/ou enfileirar restart se houver falha confirmada
de container, ou justificar não agir) na seção Decisão Operacional.
```

---

## 5. Máquina de Estados Unificada (`AlarmManager`)

```python
class AlarmManager:
    def process(self, ev: AlarmEvaluation, now_epoch: float) -> AlarmTransition:
        # NORMAL
        if alarm_id not in active:
            if ev.metric > ev.raise_threshold:
                active[alarm_id] = ActiveAlarm(...)
                return RAISED
            return NONE

        # ACTIVE
        current = active[alarm_id]
        
        # 1. Normalizou? (histerese + off_delay)
        if ev.metric <= ev.clear_threshold:
            if ev.off_delay_sec <= 0: return RESOLVED
            if current.clear_since is None: current.clear_since = now; return SUPPRESSED
            if (now - current.clear_since) >= ev.off_delay_sec:
                del active[alarm_id]; return RESOLVED
            return SUPPRESSED
        
        # 2. Voltou acima do clear → cancela off_delay
        current.clear_since = None
        
        # 3. Escalação?
        if ev.allow_escalation and ev.metric >= current.last_notified_metric * escalation_factor \
           and (now - current.last_notified_at) >= escalation_min_interval:
            current.last_notified_metric = ev.metric
            current.last_notified_at = now
            current.escalations += 1
            return ESCALATED
        
        # 4. Mesmo patamar → SUPPRESSED (zero spam!)
        return SUPPRESSED
```

### 5.1 Transições Possíveis
| Ação | Quando | Próximo Estado |
|------|--------|----------------|
| `NONE` | Métrica ≤ raise_threshold | NORMAL |
| `RAISED` | Métrica > raise_threshold (vindo de NORMAL) | ACTIVE |
| `SUPPRESSED` | Métrica > clear_threshold mas ≤ raise_threshold OU off_delay não completado | ACTIVE (silenciado) |
| `ESCALATED` | Piorou ≥ +30% + intervalo ≥ 120 s | ACTIVE (re-alerta) |
| `RESOLVED` | Métrica ≤ clear_threshold + off_delay completado | NORMAL (rearmado) |

### 5.2 Propriedades-Chave (Anti-Flooding / Anti-Chattering)
| Propriedade | Como é Garantida |
|-------------|-----------------|
| **Zero spam em alarme ativo** | `SUPPRESSED` enquanto métrica > clear_threshold; só `RAISED`/`ESCALATED`/`RESOLVED` geram prompt pro Agent |
| **Anti-chattering em limiar** | Histerese (`clear < raise`) + banda morta impede oscilação NORMAL↔ACTIVE |
| **Off-delay (state_timeout)** | 45 s contínuos abaixo do clear antes de `RESOLVED` |
| **Escalação controlada** | Só se piorar ≥ 30% + 120 s desde último alerta |
| **Guarda de sessão (degradação)** | Ignora ciclos antes de `shutdown`/`partial_startup` e > 600 s |

---

## 6. Critérios Autônomos para Abertura de Work Order (Watcher → Agent)

O Agent (modo `autonomous`) **só abre WO** se **TODOS** critérios forem atendidos:

| Critério | Verificação |
|----------|-------------|
| 1. Anomalia confirmada | Não é `shutdown`/`partial_startup` nem oscilação isolada normalizada |
| 2. Severidade | `MEDIUM`, `HIGH` ou `CRITICAL` (ou `LOW` se recorrente confirmada) |
| 3. Confiança | `MEDIUM` ou `HIGH` (diagnóstico ou isolamento de componente) |
| 4. Sem WO duplicada | `get_open_work_orders()` → sem `OPEN`/`ACKNOWLEDGED` mesmo componente + mesmo problema + mesma severidade |
| 5. Agravamento relevante | Se WO existe mas houve escalação (`ESCALATED`) ou novo `state_timeout` sobre degradação prévia → avalia nova WO |

**Se NÃO abrir WO:** Relatório deve conter seção `### Decisão Operacional` com justificativa objetiva:
- `"Evento transitório normalizado"`
- `"Evidência insuficiente (confiança LOW)"`
- `"WO-XXXX já aberta para WorkBase — sem agravamento relevante"`

---

## 7. Fluxo Completo: Watcher → Agent → Relatório

```
┌─────────────────────────────────────────────────────────────────┐
│                    WATCHER (2 s loop)                           │
├─────────────────────────────────────────────────────────────────┤
│  1. Lê SQLite (state_cycles, telemetry)                         │
│  2. Avalia 3 canais → AlarmEvaluation[]                         │
│  3. AlarmManager.process() → AlarmTransition[]                  │
│  4. Se RAISED/ESCALATED:                                        │
│       - Gera incident_id = "incident-{stamp}-{alarm_id}"        │
│       - Chama Agent.run(prompt, mode="autonomous",             │
│           thread_id=incident_id, source="watcher",             │
│           visible_in_console=False)                             │
│       - Agent executa tools, decide, retorna diagnóstico        │
│       - Salva em ACP/incidents/{stamp}_{kind}.md               │
└─────────────────────────────────────────────────────────────────┘
```

---

## 8. Self-Test Determinístico (Sem Banco, Sem LLM)

```bash
./.venv/bin/python ACP/watcher.py --test-alarms
```

**Cenários cobertos (22 testes):**
1. **Slow Degradation** (12 casos): histerese, anti-flooding, escalação, fronteira de sessão, frescor
2. **State Timeout** (8 casos): off-delay 45 s anti-chattering, TOCTOU
3. **Guards de fronteira/frescor** (2 casos): startup limpo após sessão degradada, 3 ciclos frescos detectados

---

## 9. Referências Cruzadas

- **Código fonte:** `ACP/watcher.py` (`AlarmManager`, `evaluate_state_timeouts`, `evaluate_slow_degradation`, `evaluate_stale_telemetry`, `run_watcher`)
- **Agent autônomo:** `ACP/agent.py` (`run()` com `mode="autonomous"`, `source="watcher"`)
- **Playbook Troubleshooting:** `ACP/knowledge/02_playbook_troubleshooting.md` (matriz sintoma→ação)
- **Segurança LOTO/Intertravamentos:** `ACP/knowledge/03_seguranca_loto_ot.md`
- **Manual DCN-WS:** `ACP/knowledge/01_manual_dcn_ws.md` (tempos nominais, FSM, I/O)