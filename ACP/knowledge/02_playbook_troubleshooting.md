# Playbook de Troubleshooting — Estação de Soldagem DCN-WS

> **Objetivo:** Matriz sintoma → causas prováveis → verificações → ação recomendada.
> **Escopo:** Diagnóstico operacional para confiabilidade da `DCN-WS`.
> **Regra de ouro:** *NUNCA chute — use as tools (`get_live_machine_state`, `get_state_statistics`, `get_recent_cycles`, `get_docker_status`, `read_plc_logic`, `get_open_work_orders`, `get_recent_incidents`).*

---

## 1. Degradação Lenta (Pneumática / Mecânica / Fricção)

### Sintoma
- `get_state_statistics` mostra `delta_pct > +35%` em Estados 1 e/ou 3 (Watchdog `slow_degradation` disparou).
- `actuator_timings` revelam curso específico degradado (ex.: `Base_Up → Base_Up_Sensor` +70%, `Base_Down → Base_Down_Sensor` +65%), enquanto `Shield_Down/Up` permanecem nominais (~0% drift).

### Causas Prováveis (ordem de probabilidade)
| Causa | Evidência Discriminadora | Verificação Física |
|-------|-------------------------|-------------------|
| Vazamento pneumático no cilindro da Base (vedação do pistão) | Apenas `Base_Up`/`Base_Down` degradados; `Shield` nominal | Inspecionar cilindro Base, vedações, conexões pneumáticas |
| Desgaste mecânico / fricção excessiva no eixo da Base | Degradação progressiva ao longo de ciclos (não salto súbito) | Verificar guias lineares, lubrificação, alinhamento |
| Queda de pressão na rede pneumática (compressor/filtro) | Afeta **todos** atuadores pneumáticos simultaneamente | Verificar manômetro da rede, filtro regulador (FRL) |
| Válvula solenoide Base parcialmente entupida/falha | Apenas um sentido (Up OU Down) degradado | Testar válvula individualmente, medir vazão |

### Verificações via Tools (sem ir a campo)
```python
# 1. Confirmar degradação isolada na Base
get_state_statistics()  # → actuator_timings: Base +70%, Shield 0%

# 2. Verificar se é artefato de shutdown/partial_startup
get_recent_cycles(limit=10)  # → close_reason deve ser "transition" (não shutdown)

# 3. Verificar se já existe WO aberta para WorkBase
get_open_work_orders()  # → evitar duplicata

# 4. Correlacionar com incidentes passados
get_recent_incidents(limit=5)  # → slow_degradation prévios?
```

### Ação Recomendada
1. **Se degradação confirmada + severidade ≥ MEDIUM + confiança ≥ MEDIUM + sem WO aberta:**
   - `create_maintenance_ticket(severity="HIGH", component="WorkBase", ...)`
2. **Se dúvida / evidência insuficiente:** Não abrir WO — registrar hipótese no diagnóstico e monitorar.
3. **Se vazamento pneumático confirmado em campo:** Substituir vedação do cilindro Base / reparar conexão.

---

## 2. Timeout de Estado (Sensor Fim-de-Curso Travado / Desalinhado / Falha de Atuador)

### Sintoma
- Watcher dispara `state_timeout` (ex.: `State 1 elapsed 18.5s > limit 18.0s`).
- `get_recent_cycles` mostra estado `IN_PROGRESS` com `elapsed_sec` alto.
- `get_live_machine_state` mostra atuador ligado mas sensor correspondente **não** ativa.

### Causas por Estado

| Estado | Atuador Envolvido | Sensor Fim-de-Curso | Causa Mais Provável |
|--------|-------------------|---------------------|---------------------|
| **0** (16s) | `Conveyor_Run` | `Piece_Pos_Sensor` | Esteira parada, peça não avança, sensor desalinhado/falhou |
| **1** (18s) | `Base_Up` / `Shield_Down` | `Base_Up_Sensor` / `Shield_Down_Sensor` | Sensor travado em FALSE, cilindro não atinge fim de curso, vazamento impede curso completo |
| **2** (15s) | `Burner` + `Base_Rotate` | Timer `T_Weld` (10s fixo) | OpenPLC travado, timer não avança, falha no PLC runtime |
| **3** (18s) | `Shield_Up` / `Base_Down` | `Shield_Up_Sensor` / `Base_Down_Sensor` | Sensor travado, cilindro não retorna, vazamento |
| **4** (5s) | `Conveyor_Run` | `Piece_Pos_Sensor` | Sensor colado em TRUE (não detecta saída da peça), esteira parada |

### Verificações via Tools
```python
# 1. Status ao vivo — qual atuador ligado, qual sensor NÃO ativo?
get_live_machine_state()  # → actuators vs sensors

# 2. Ciclos recentes — há quanto tempo o estado está aberto?
get_recent_cycles(limit=5)  # → elapsed_sec, has_open_state

# 3. Histórico — timeout recorrente ou evento isolado?
get_state_statistics()  # → total_cycles_recorded, estado com timeout

# 4. Lógica PLC — qual condição deveria liberar a transição?
read_plc_logic()  # → ver IF Base_Up_Sensor THEN Machine_Step := 2

# 5. Docker — OpenPLC rodando?
get_docker_status(tail_logs=20)  # → replicas, logs recentes
```

### Ação Recomendada
| Cenário | Ação |
|---------|------|
| Sensor travado em FALSE (cilindro chegou, sensor não sinaliza) | **WO HIGH** — `component="WorkBase"` ou `"SuctionShield"` — inspecionar/reposicionar sensor fim-de-curso |
| Sensor travado em TRUE (falso positivo) | **WO HIGH** — limpar/contatar sensor, verificar fiação |
| Cilindro não atinge fim de curso (vazamento/pressão) | **WO HIGH** — inspecionar pneumática, vedação do cilindro |
| OpenPLC travado (State 2, timer não avança) | `restart_dcn_service("dcn-ws_openplc", ...)` **após** confirmar State ≠ 2 e Burner=False (HITL obrigatório) |
| **Node-RED Gateway Frozen** (`container_state: "paused"`, `healthy: false`) | `restart_dcn_service("dcn-ws_nodered", reason="Gateway Modbus→OPC UA frozen — container paused")` **imediato** (Node-RED está fora do laço de 20 ms — `HMI_GATEWAY_OUT_OF_CONTROL_LOOP`; modo autônomo enfileira `PENDING_HUMAN_APPROVAL` no Console) |
| Evento transitório já normalizado (elapsed_sec caiu sozinho) | **Não abrir WO** — registrar no diagnóstico como transitório |

> **Nota:** Intertravamento `evaluate_restart_interlock` **bloqueia** restart do OpenPLC se `Burner=True` ou `Machine_State=2` (WELDING). Nunca force restart durante soldagem ativa!
>
> **Dica chave para diferenciar:** Se `get_live_machine_state()` responde (sem erro OPC UA) mas `elapsed_sec` do estado não muda E `get_docker_status()` mostra `dcn-ws_nodered` com `container_state: "paused"` / `healthy: false` enquanto `dcn-ws_openplc` está `running`/`healthy: true` → **Gateway Node-RED congelado**, não falha de sensor nem PLC.

---

## 3. Telemetria Congelada / Stale (OPC UA Offline, Historian Parado, Stack Docker NOT_DEPLOYED)

### Sintoma
- `get_live_machine_state` → `error: "Failed to read OPC UA server"`, `Connection refused` (porta 4840).
- `get_docker_status` → `status: "NOT_DEPLOYED"`, `running: false`, `active_services_count: 0`.
- `get_recent_cycles` / `get_state_statistics` → `last_telemetry_age_sec` > 300 s (5+ min), `has_open_state: true` com `elapsed_sec` enorme.
- Watcher dispara `stale_telemetry` (age > 22 s).

### Causa Raiz Comum
**Stack Docker `dcn-ws` não está implantada / containers derrubados.**
- OpenPLC não roda → sem PLC → sem escrita coils %QX → simulação não recebe comandos.
- Node-RED não roda → sem Gateway OPC UA → porta 4840 fechada.
- Historian para de gravar (sem dados OPC UA) → `last_telemetry_age_sec` cresce indefinidamente.

### Caso Especial: Gateway Node-RED Congelado (NÃO é stack offline)
**Sintoma:** `get_live_machine_state()` **responde sem erro** (servindo o último snapshot congelado do `opcua_server.py`), mas `get_recent_cycles()` mostra `elapsed_sec` crescendo sem mudança de estado (ex.: `WELDING` ou `FINISHING_PROCESS` travado). `get_docker_status()` mostra `dcn-ws_openplc` saudável (`running`, `healthy: true`, `1/1`), mas `dcn-ws_nodered` com `container_state: "paused"` e `healthy: false`.
**Classificação:** `container_state: "paused"` com `healthy: false` **É uma falha confirmada de container congelado** (mesmo que o Swarm ainda exiba `1/1`).
**Ação obrigatória (modo autônomo ou interativo):** Chame **`restart_dcn_service("dcn-ws_nodered", reason="Gateway Modbus->OPC UA frozen (container paused / healthy=false)")` imediatamente** — não se limite a recomendar em texto. No modo autônomo, chamar a tool **NÃO reinicia sozinho**: ela pausa o grafo via LangGraph `interrupt()` e enfileira **`PENDING_HUMAN_APPROVAL`** na aba Approvals do Console, que é justamente o mecanismo oficial de aprovação humana (`HMI_GATEWAY_OUT_OF_CONTROL_LOOP`). **NÃO** reinicie `dcn-ws_openplc`.

### Verificações via Tools
```python
# 1. Confirmar stack não implantada
get_docker_status()  # → status: NOT_DEPLOYED, running: false

# 2. Verificar se há WO aberta para infraestrutura
get_open_work_orders()  # → component "OpenPLC" ou "Node-RED" ou "Docker Stack"

# 3. Verificar incidentes recentes de stale_telemetry
get_recent_incidents(limit=5)  # → stale_telemetry prévios?
```

### Ação Recomendada
| Passo | Comando / Ação |
|-------|----------------|
| 1. Verificar host Docker Swarm | `docker stack ls`, `docker service ls`, `docker node ls` |
| 2. Reimplantar stack | `docker stack deploy -c <compose> dcn-ws` |
| 3. Confirmar serviços subiram | `get_docker_status()` → `running: true`, `replicas: 1/1` |
| 4. Validar OPC UA | `get_live_machine_state()` → sem erro, `machine_state` válido |
| 5. Validar telemetria | `get_state_statistics()` → `last_telemetry_age_sec < 30s` |
| 6. Fechar estado aberto no Historian (se necessário) | Avaliar reset manual do ciclo #N no SQLite |

> **NÃO execute `restart_dcn_service` agora** — o problema é **ausência de deploy**, não crash de container. O intertravamento `DEAD_CONTAINER_RECOVERY` só permite restart se `replicas=0/1` confirmado.

---

## 4. Artefatos de `shutdown` / `partial_startup` (NÃO São Falha Física!)

### Sintoma
- `get_state_statistics` ou `get_recent_cycles` mostram ciclos com `close_reason = "shutdown"` ou `"partial_startup"`.
- `duration_sec` anômalo (ex.: Estado 0 = 56 s, Estado 1 = 45 s) misturado com ciclos normais.

### O Que São
| Marcador | Significado | Por Que Não É Falha |
|----------|-------------|---------------------|
| `shutdown` | Serviço Historian **parado** no meio de um estado (ex.: `docker stop`, reboot, crash do processo `historian.py`) | O estado ficou "aberto" artificialmente — o Historian não gravou o `ended_at` |
| `partial_startup` | Historian **iniciou** no meio de um estado já em andamento (ex.: `historian.py` subiu com PLC já no Estado 1) | O `started_at` é o momento do start do Historian, não do início real do estado |

### Como Identificar e Ignorar
```python
# Tools já filtram automaticamente:
get_state_statistics()  # → exclui shutdown/partial_startup das medianas (baseline)
get_recent_cycles()     # → mostra close_reason, permite identificar visualmente

# Watcher também ignora:
# evaluate_slow_degradation() filtra por close_reason IN ('shutdown','partial_startup')
# e por DEGRADATION_MAX_CYCLE_AGE_SEC (600s) — protege contra falso alarme na subida da planta
```

### Ação Recomendada
- **NUNCA** abra WO baseada apenas em ciclos com `shutdown`/`partial_startup`.
- **NUNCA** interprete `duration_sec` inflado nesses ciclos como degradação/mecânica.
- Use `get_state_statistics()` (que já usa mediana robusta e exclui esses artefatos) para baseline real.

---

## 5. Matriz Rápida de Decisão (Agent Autônomo / Watcher)

| Critério | Abre WO? | Enfileira Restart? | Justificativa no Relatório |
|----------|----------|-------------------|---------------------------|
| Anomalia confirmada + severidade ≥ MEDIUM + confiança ≥ MEDIUM + sem WO aberta | **SIM** | NÃO | `ticket_id`, `severity`, `confidence`, `status=CREATED` |
| Falha de container confirmada (`0/1`, crash loop, ou `container_state="paused"` / `healthy=false`) | NÃO | **SIM** (`PENDING_HUMAN_APPROVAL` via `interrupt()`) | `approval_id`, serviço, `status=PENDING_HUMAN_APPROVAL` |
| Gateway `dcn-ws_nodered` congelado (`container_state="paused"` / `healthy=false`) causando `state_timeout` com OpenPLC saudável | NÃO | **SIM** (`restart_dcn_service("dcn-ws_nodered")` → `PENDING_HUMAN_APPROVAL`) | `approval_id`, `dcn-ws_nodered`, `status=PENDING_HUMAN_APPROVAL` |
| Evento transitório normalizado | NÃO | NÃO | `"Nenhuma ação autônoma executada — evento transitório normalizado"` |
| Evidência insuficiente (confiança LOW) | NÃO | NÃO | `"Nenhuma ação autônoma executada — evidência insuficiente"` |
| WO aberta existente mesmo componente/severidade | NÃO | NÃO | `"WO-XXXX já aberta para WorkBase — sem agravamento relevante"` |
| Degradação +70% isolada na Base (Shield nominal) | **SIM** (HIGH) | NÃO | Isolado via `actuator_timings` vs Shield |

---

## 6. Checklist de Diagnóstico Completo (para Agent antes de concluir)

- [ ] `get_live_machine_state` — status OPC UA, estado atual, atuadores, sensores
- [ ] `get_recent_cycles(10)` — sequência cronológica, estado aberto?, `elapsed_sec`
- [ ] `get_state_statistics()` — baselines, drifts, `actuator_timings`, throughput
- [ ] `get_docker_status(12)` — stack deployed?, réplicas, logs recentes
- [ ] `read_plc_logic()` — confirmar condições de transição no ST
- [ ] `get_open_work_orders()` — evitar duplicata
- [ ] `get_recent_incidents(5)` — correlacionar recorrência
- [ ] **Se autônomo:** `### Decisão Operacional` obrigatória com status de ferramentas

---

## 7. Referências Cruzadas

- **Limiares Watcher (ISA-18.2):** `ACP/knowledge/04_alarmes_isa18_2.md`
- **Segurança LOTO / Intertravamentos:** `ACP/knowledge/03_seguranca_loto_ot.md`
- **Manual DCN-WS (I/O, FSM, tempos):** `ACP/knowledge/01_manual_dcn_ws.md`
- **Código fonte:** `ACP/watcher.py`, `ACP/tools.py`, `ACP/actions.py`, `ACP/agent.py`