# Procedimentos de Segurança LOTO e Classificação de Risco OT — DCN-WS

> **Normas de referência:** NR-10 (Segurança em Eletricidade), NR-12 (Segurança no Trabalho em Máquinas), IEC 61508/61511 (SIL), ISA-18.2 (Gerenciamento de Alarmes), ISO 12100 (Segurança de Máquinas).
> **Princípio:** *Segurança NUNCA mora no prompt — mora em código determinístico.* (`ACP/actions.py`)

---

## 1. LOTO (Lockout/Tagout) — Intervenção Mecânica/Pneumática na Estação

### 1.1 Quando Aplicar LOTO Obrigatório
| Atividade | Requer LOTO? | Justificativa |
|-----------|--------------|---------------|
| Substituição de vedação do cilindro Base (WorkBase) | **SIM** | Energia pneumática residual + movimento inesperado |
| Reposição/ajuste de sensor fim-de-curso (Base_Up, Base_Down, Shield_Down, Shield_Up) | **SIM** | Risco de acionamento acidental do cilindro |
| Limpeza/desentupimento de válvula solenoide | **SIM** | Pressão residual na linha, movimento residual |
| Lubrificação de guias lineares / eixo da Base | **SIM** | Movimento inesperado por comando remoto/autônomo |
| Troca do maçarico (Burner) / bico de soldagem | **SIM** | Risco térmico + gás combustível + ignição acidental |
| Manutenção na esteira transportadora (Conveyor) | **SIM** | Energia elétrica (motor) + movimento mecânico |
| **Apenas leitura de sensores / diagnóstico visual** | NÃO | Sem intervenção em fontes de energia |

### 1.2 Procedimento Padrão LOTO (6 Passos)

```text
1. PREPARAÇÃO
   - Identificar TODAS as fontes de energia: Pneumática (rede + acumulador), Elétrica (painel 24V DC), Térmica (Burner/gás)
   - Notificar operador/turno: "LOTO iniciado na DCN-WS — [componente] — [responsável]"

2. DESLIGAMENTO (Shutdown)
   - PLC: Colocar OpenPLC em STOP (via Node-RED ou `docker service scale dcn-ws_openplc=0`)
   - Pneumática: Fechar registro principal da estação + purga da linha (acionar válvula de alívio)
   - Elétrica: Desligar disjuntor 24V DC do painel da estação (travar com cadeado)
   - Gás (Burner): Fechar registro de gás na parede + purga da linha

3. ISOLAMENTO (Lockout)
   - Aplicar cadeado(s) pessoal(is) em: registro pneumático, disjuntor 24V, registro de gás
   - Cada pessoa da equipe aplica SEU próprio cadeado (múltiplos cadeados = múltiplas chaves)
   - Testar: tentar acionar Conveyor/Base/Shield/Burner via Node-RED → DEVE FALHAR

4. VERIFICAÇÃO DE ENERGIA ZERO (Tryout)
   - Tentar mover Base manualmente → deve mover livremente (sem pressão pneumática)
   - Verificar manômetro da estação → 0 bar
   - Verificar Burner → sem chama, sem cheiro de gás
   - Multímetro no painel 24V → 0 VDC

5. EXECUÇÃO DO TRABALHO
   - Realizar intervenção (troca vedação, sensor, lubrificação, etc.)
   - Manter cadeados aplicados durante TODO o trabalho

6. RESTAURAÇÃO (Remoção LOTO)
   - Remover ferramentas, limpar área, reinstalar guardas/proteções
   - Cada pessoa remove SEU cadeado (último a sair = responsável final)
   - Abrir registro pneumático → pressurizar linha lentamente
   - Ligar disjuntor 24V DC
   - Abrir registro de gás
   - Iniciar OpenPLC (`docker service scale dcn-ws_openplc=1`)
   - Validar: `get_live_machine_state()` → State 0, sensores/atuadores nominais
   - Registrar no log: "LOTO removido — DCN-WS restaurada — [responsável] — [timestamp]"
```

### 1.3 Dispositivos de Bloqueio Obrigatórios na Estação
| Ponto de Isolamento | Dispositivo | Responsável pela Chave |
|---------------------|-------------|------------------------|
| Registro pneumático principal (FRL) | Cadeado tipo hasp + etiqueta "LOTO - DCN-WS" | Técnico executor |
| Disjuntor 24V DC painel | Cadeado + trava de disjuntor | Eletricista / Técnico |
| Registro de gás (Burner) | Cadeado + etiqueta "GÁS - LOTO" | Soldador / Técnico |
| Válvula de alívio/purga | Trava aberta (zip-tie ou cadeado) | Técnico executor |

---

## 2. Classificação de Risco das Ações do Agente (ACP/actions.py)

| Ação | Risco | Atua na Planta? | Aprovação Humana | Modo Autônomo (Watcher) |
|------|-------|-----------------|------------------|-------------------------|
| `create_maintenance_ticket` | **BAIXO** | NÃO (apenas escreve JSON em `ACP/work_orders/`) | **NÃO** (executa imediato) | Executa imediato (baixo risco) |
| `restart_dcn_service` | **ALTO** | SIM (`docker service update --force`) | **OBRIGATÓRIA** (HITL) | Enfileira `PENDING_HUMAN_APPROVAL` — **NUNCA executa sozinho** |

### 2.1 Por Que `create_maintenance_ticket` É Baixo Risco?
- **Não atua** sobre equipamento físico, containers, nem malha de controle.
- Apenas cria arquivo JSON estruturado em `ACP/work_orders/` (append-only).
- Possui deduplicação automática (`_find_duplicate_work_order`) — evita tickets duplicados.
- Auditoria imutável em `ACP/audit_log.jsonl` (decisão `EXECUTED` ou `EXECUTED_AUTONOMOUS`).

### 2.2 Por Que `restart_dcn_service` É Alto Risco?
- Reinicia container no Docker Swarm (`docker service update --force`).
- **OpenPLC (`dcn-ws_openplc`):** Está na malha de controle determinística de 20 ms. Reinício durante soldagem = **perda de controle do maçarico + movimento não coordenado** → risco de incêndio, dano à peça, dano ao equipamento.
- **Node-RED (`dcn-ws_nodered`):** Fora da malha (HMI + Gateway OPC UA), mas reinício derruba telemetria OPC UA temporariamente.

---

## 3. Os 4 Intertravamentos Determinísticos (Hard Interlocks) — `evaluate_restart_interlock()`

Implementados em `ACP/actions.py::evaluate_restart_interlock()` — **código determinístico, fail-closed, sem LLM**.

### Intertravamento 1 — Allowlist Estrita (Barreira 1)
```python
ALLOWED_RESTART_SERVICES = frozenset({"dcn-ws_nodered", "dcn-ws_openplc"})
```
- Qualquer serviço fora da lista → `BLOCKED_BY_ALLOWLIST` imediato.
- Impede injeção de comando (`evil_container; rm -rf /`).

### Intertravamento 2 — Soldagem Ativa / Maçarico Ligado (Barreira 2 — OPC UA Acessível)
```python
if opcua_ok and (burner_on or state_code == 2):  # State 2 = WELDING
    return BLOCKED_BY_INTERLOCK  # policy: HARD_INTERLOCK_ACTIVE_WELDING
```
- **NUNCA** reinicia OpenPLC se `Burner=True` OU `Machine_State=2` (WELDING).
- Motivo: PLC controla maçarico em tempo real; reinício = perda de comando de segurança.
- Aplica-se mesmo se operador digitar `APPROVE` no terminal (hard interlock > HITL).

### Intertravamento 3 — Fail-Closed: OPC UA Offline + OpenPLC Rodando (Barreira 2 — OPC UA Inacessível)
```python
if not opcua_ok:
    if plc_replicas.startswith("0/"):  # 0/1 = container caído
        return PASSED  # DEAD_CONTAINER_RECOVERY — recuperação permitida
    else:  # 1/1 = rodando, mas sem telemetria
        return BLOCKED_BY_INTERLOCK  # FAIL_CLOSED_UNVERIFIABLE_STATE
```
- **Princípio IEC 61508/61511 (Fail-Closed):** Na dúvida sobre estado do maçarico, **BLOQUEIA**.
- Se OPC UA offline mas OpenPLC `1/1 Running`: pode estar soldando sem telemetria visível → **não reinicie**.
- Só permite se OpenPLC já confirmado caído (`0/1`).

### Intertravamento 4 — Revalidação TOCTOU no Momento da Execução (Barreira 3+4)
```python
# Recheck IMEDIATAMENTE antes do docker service update --force
recheck = evaluate_restart_interlock(...)
if not recheck["passed"]:
    return BLOCKED_BY_INTERLOCK_RECHECK
```
- Protege contra **janela TOCTOU**: operador aprovou (`APPROVE`), mas máquina entrou em WELDING antes da execução.
- Se estado mudou → bloqueia e mantém `PENDING_HUMAN_APPROVAL` para nova tentativa após ciclo.

---

## 4. Human-in-the-Loop (HITL) + Fronteira de Autonomia

### 4.1 Modo Interativo (`interactive`) — Operador no Terminal
```python
# _prompt_operator_approval()
answer = input("Type 'APPROVE' to execute now: ").strip()
if answer == "APPROVE":  # only exact match
    return True
```
- Exibe: ação proposta, target, razão, resultado do intertravamento (`PASS` + reason).
- Exige digitação **exata** de `APPROVE` (case-sensitive).
- Qualquer outra entrada (Enter, "sim", "yes", "y") → `DENIED_BY_HUMAN`.

### 4.2 Modo Autônomo (`autonomous`) — Watcher Sem Humano
```python
if active_ctx.mode != "interactive" or not sys.stdin.isatty():
    # NUNCA executa sozinho!
    approval_id = _save_pending_approval(...)
    return PENDING_HUMAN_APPROVAL
```
- **NUNCA** executa ação de alto risco sozinho.
- Grava proposta em `ACP/pending_approvals/` com `status: PENDING_HUMAN_APPROVAL`.
- Visível na **ACP Management Console** (Nível 3) para aprovação posterior.
- Inclui: `interlock_at_proposal` (snapshot do intertravamento no momento da proposta).

### 4.3 Resolução via ACP Management Console (`resolve_pending_approval`)
- Operador clica `APPROVE` ou `REJECT` na Console Web.
- **No clique:** Revalida **TODAS** as barreiras em tempo real (Allowlist + Hard Interlock TOCTOU).
- Se intertravamento bloquear no clique (ex.: máquina entrou em WELDING): **não executa**, mantém `PENDING_HUMAN_APPROVAL`, registra `last_blocked_attempt` com policy/reason.
- Auditoria imutável em `ACP/audit_log.jsonl` (decisão `EXECUTED`, `DENIED_BY_HUMAN`, `BLOCKED_BY_INTERLOCK_RECHECK`, etc.).

---

## 5. Safe-State Wait (Wait-for-Cycle-End) — Espera Ativa do Fim do Ciclo de Soldagem

### 5.1 Motivação
O intertravamento `HARD_INTERLOCK_ACTIVE_WELDING` bloqueia o restart do OpenPLC durante soldagem ativa (State 2 / Burner=True). No modelo anterior, a proteção TOCTOU fazia um **único recheck** no momento da execução: se a máquina tivesse entrado em WELDING, a ação era bloqueada com `BLOCKED_BY_INTERLOCK_RECHECK`.

**Problema:** Em ciclos de soldagem longos, o operador pode aprovar a ação sabendo que o ciclo terminará em breve. Bloquear imediatamente força o operador a esperar manualmente e tentar novamente.

**Solução — Safe-State Wait:** Quando o operador aprova (via terminal ou Console) e o intertravamento indica `HARD_INTERLOCK_ACTIVE_WELDING`, o sistema **aguarda ativamente** o fim do ciclo de soldagem (transição para State 0/3/4 e Burner=False) por até **20 segundos** (configurável), fazendo polling a cada **0.5 segundos** (configurável).

### 5.2 Comportamento por Política do Intertravamento Inicial

| Política Inicial | Comportamento do Safe-State Wait |
|------------------|----------------------------------|
| `HARD_INTERLOCK_ACTIVE_WELDING` | **Aguarda** até `max_wait_sec` (padrão 20s) o ciclo terminar (Estado ≠ 2 e Burner=False). Retorna sucesso quando seguro. |
| `FAIL_CLOSED_UNVERIFIABLE_STATE` | **NÃO espera** — retorna imediato com `waited_sec=0` (fail-closed: na dúvida, bloqueia). |
| `DEAD_CONTAINER_RECOVERY`, `SAFE_STATE_VERIFIED_VIA_OPCUA`, `HMI_GATEWAY_OUT_OF_CONTROL_LOOP` | Retorna imediato (já é seguro). |

### 5.3 Timeouts e Escalation

- **Timeout atingido (`WELDING_STUCK_TIMEOUT`):** Se a máquina permanecer em WELDING/Burner=True além de `max_wait_sec` (padrão 20s), o restart é **abortado** e retorna status `WELDING_STUCK_TIMEOUT`.
  - A solicitação permanece `PENDING_HUMAN_APPROVAL` para nova tentativa.
  - **Ação requerida:** Escalar para Work Order **CRITICAL** + inspeção LOTO física (máquina possivelmente travada em ciclo de soldagem).
  - Auditoria registra `waited_sec` e snapshot do estado.

- **Parâmetros configuráveis (para testes):**
  - `SAFE_STATE_WAIT_TIMEOUT_SEC = 20.0` — tempo máximo de espera
  - `SAFE_STATE_POLL_INTERVAL_SEC = 0.5` — intervalo entre polls

### 5.4 Integração com HITL Nativo (LangGraph `interrupt()` + `Command(resume=...)`)

No fluxo com **LangGraph nativo** (`ACP/agent.py`):
1. Agente propõe `restart_dcn_service` → grafo roteia para nó `approval`
2. Nó `approval` verifica Allowlist + Intertravamento inicial
3. Se `HARD_INTERLOCK_ACTIVE_WELDING`: **prossegue para `interrupt()`** (não bloqueia!) — Safe-State Wait trata na aprovação
4. `interrupt()` pausa o grafo e devolve payload com `approval_id`, `thread_id`, `service_name`, `interlock`
5. Operador decide na Console → `POST /api/approvals/{id}/decision` → `resume_approval_thread(..., Command(resume={decision, operator, note}))`
6. No resume: `resolve_pending_approval` executa **Safe-State Wait + Docker restart + Auditoria**
7. Grafo retoma → LLM produz **diagnóstico pós-ação** automático

### 5.5 Decisões de Auditoria Relacionadas
| Decisão | Significado |
|---------|-------------|
| `WELDING_STUCK_TIMEOUT` | Máquina travada em WELDING além do timeout — restart abortado, requer WO CRITICAL + LOTO |
| `BLOCKED_BY_INTERLOCK_RECHECK` | (Legado) Intertravamento bloqueou no recheck único (substituído por Safe-State Wait) |

---

## 6. Trilha de Auditoria Imutável (`ACP/audit_log.jsonl`)

**Toda tentativa** (sucesso, bloqueio, rejeição, timeout) gera entrada JSONL append-only:

```json
{
  "timestamp_utc": "2026-12-15T21:30:45+00:00",
  "actor": "acp_watcher",
  "mode": "autonomous",
  "dcn_id": "DCN-WS",
  "tool": "restart_dcn_service",
  "arguments": {"service_name": "dcn-ws_openplc", "reason": "Container 0/1 confirmed down"},
  "interlock": {"passed": true, "policy": "DEAD_CONTAINER_RECOVERY", "reason": "..."},
  "decision": "PENDING_HUMAN_APPROVAL",
  "result": {"status": "PENDING_HUMAN_APPROVAL", "approval_id": "APR-A1B2C3D4", ...}
}
```

**Decisões possíveis:**
| Decisão | Significado |
|---------|-------------|
| `EXECUTED` / `EXECUTED_AUTONOMOUS` | Ação concluída com sucesso |
| `BLOCKED_BY_ALLOWLIST` | Serviço não está na allowlist |
| `BLOCKED_BY_INTERLOCK` | Hard interlock bloqueou (WELDING, fail-closed, etc.) |
| `BLOCKED_BY_INTERLOCK_RECHECK` | TOCTOU: estado mudou entre aprovação e execução |
| `PENDING_HUMAN_APPROVAL` | Enfileirado para aprovação humana (modo autônomo) |
| `DENIED_BY_HUMAN` | Operador rejeitou (digitou ≠ `APPROVE` ou clicou REJECT) |
| `TIMEOUT_REACHED` | Docker Swarm não convergiu em 90 s (distinto de FAILED) |
| `FAILED` | Erro inesperado na execução |
| `UPDATED` | Work order status alterado |
| `DENIED_BY_HUMAN` (Console) | Operador clicou REJECT na Console |

---

## 7. Resumo — Matriz de Decisão para Agente Autônomo (Watcher)

| Situação | `create_maintenance_ticket` | `restart_dcn_service` |
|----------|----------------------------|------------------------|
| Degradação confirmada + severidade ≥ MEDIUM + confiança ≥ MEDIUM + sem WO aberta | **EXECUTA** (baixo risco) | NÃO |
| Container confirmado caído (0/1) + OPC UA offline | NÃO | **Enfileira** `PENDING_HUMAN_APPROVAL` |
| Soldagem ativa (State 2 / Burner=True) | N/A | **BLOQUEIA** (Hard Interlock) |
| OPC UA offline + OpenPLC 1/1 Running | N/A | **BLOQUEIA** (Fail-Closed) |
| Operador aprovou mas máquina entrou em WELDING | N/A | **BLOQUEIA** (TOCTOU recheck) |
| Operador rejeitou / timeout / erro | N/A | Registra decisão na auditoria |

---

## 8. Referências Cruzadas

- **Código fonte intertravamentos:** `ACP/actions.py` (linhas 225–321 `evaluate_restart_interlock`, 503–640 `restart_dcn_service`, 327–378 HITL)
- **Safe-State Wait:** `ACP/actions.py` (linhas 332–411 `wait_for_safe_state`, 693–726 integração em `restart_dcn_service`, 1002–1042 em `resolve_pending_approval`)
- **Auditoria:** `ACP/actions.py` (linhas 113–135 `append_audit_log`, `ACP/audit_log.jsonl`)
- **Work Orders:** `ACP/actions.py` (linhas 395–497 `create_maintenance_ticket`, 661–749 lifecycle)
- **Aprovações Pendentes:** `ACP/actions.py` (linhas 351–378 `_save_pending_approval`, 763–970 `resolve_pending_approval`)
- **HITL Nativo LangGraph:** `ACP/agent.py` (nós `node_approval`, `node_act`, `resume_approval_thread`, `interrupt()`)
- **Playbook Troubleshooting:** `ACP/knowledge/02_playbook_troubleshooting.md`
- **Alarmes ISA-18.2:** `ACP/knowledge/04_alarmes_isa18_2.md`
- **Manual DCN-WS:** `ACP/knowledge/01_manual_dcn_ws.md`