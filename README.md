# O-PAS ACP AI Agent — Diagnóstico & Manutenção Preditiva em Automação Aberta

Evolução do protótipo de **Nó de Controle Distribuído (DCN)** baseado no padrão **O-PAS** ([`s-pedrolima/tcc-opas`](https://github.com/s-pedrolima/tcc-opas)), adicionando a camada **OCF** programática (OPC UA + Historian) e materializando a camada **ACP (Advanced Computing Platform)** com um **Agente de IA** para diagnóstico de causa raiz, análise de gargalos e monitoramento preditivo de uma estação de soldagem industrial (*Welding Station*).

---

## Propósito & Princípio Híbrido

Este repositório foi construído para explorar na prática como integrar **LLMs e Agentes de IA a sistemas reais de Engenharia/OT** sem violar princípios de confiabilidade industrial.

O projeto aplica um princípio fundamental de sistemas híbridos:

> **Determinístico controla e vigia. Probabilístico investiga.**

- **Malha de controle (`DCN` / OpenPLC, 20 ms):** 100% determinística em IEC 61131-3 (*Structured Text*). A IA **nunca** entra na malha de tempo real.
- **Vigilância contínua (`ACP/watcher.py`):** regras determinísticas baratas (timeouts por estado, mediana de degradação e heartbeat de telemetria) rodam continuamente sobre o SQLite com **custo zero de LLM**.
- **Investigação e diagnóstico (`ACP/agent.py`):** acionado sob demanda (chat/CLI) ou automaticamente pelo Watcher quando uma anomalia real ocorre. O agente cruza múltiplas fontes via **Tool Calling** (OPC UA ao vivo, Historian, lógica do PLC, Docker Swarm e memória de incidentes) para apontar a causa raiz e recomendar ações de manutenção.

---

## Arquitetura O-PAS + Estrutura de Diretórios

![Arquitetura O-PAS + ACP AI Agent](assets/architecture.png)

```text
./
├── Field/                      # Camada de Campo (planta simulada + injeção de falhas)
│   ├── IO_Simulation.py        # Simulação cinemática da Welding Station (Modbus TCP)
│   └── inject_fault.py         # CLI para injetar/limpar falhas em tempo real
├── DCN/                        # Distributed Control Node
│   ├── Controller/             # Lógica IEC 61131-3 em Structured Text (plc.xml)
│   ├── HMI/                    # Fluxos Node-RED: Dashboard local + Gateway OPC UA
│   └── Infra/                  # Manifesto Docker Swarm (WeldingStation.yml) e Dockerfile
├── OCF/                        # O-PAS Connectivity Framework
│   ├── opcua_server.py         # Servidor OPC UA em Python (asyncua, ns=2)
│   ├── historian.py            # Cliente OPC UA -> SQLite (on-change + ciclos da FSM)
│   └── data/                   # Banco historian.db (ignorado pelo git)
├── ACP/                        # Advanced Computing Platform
│   ├── tools.py                # 8 ferramentas somente-leitura (+ search_knowledge_base RAG híbrido)
│   ├── actions.py              # 2 Action Tools OT (create_maintenance_ticket, restart_dcn_service) com 4 barreiras de segurança
│   ├── agent.py                # Agent LangGraph + ChatOpenAI (tool-calling, checkpointer, interrupt/Command HITL nativo)
│   ├── console.py              # ACP Management Console (FastAPI, Level 3 MOM/APM, porta 8090)
│   ├── console_ui/             # Interface web single-page (React-like vanilla JS, servida estaticamente)
│   ├── watcher.py              # Detector determinístico de alarmes ISA-18.2 (aciona o agente autônomo)
│   ├── rag.py                  # Agentic RAG híbrido (SQLite FTS5 + fastembed embeddings ONNX, RRF)
│   ├── knowledge/              # Documentos técnicos grounded (manuais, playbooks, segurança, alarmes ISA-18.2)
│   ├── incidents/              # Relatórios de incidentes gerados automaticamente (memória episódica)
│   ├── work_orders/            # Ordens de serviço (Work Orders) estruturadas
│   ├── pending_approvals/      # Fila de aprovações HITL pendentes (JSON por aprovação)
│   ├── audit_log.jsonl         # Trilha de auditoria imutável append-only (JSON Lines)
│   └── agent_memory.sqlite     # Checkpointer LangGraph (threads de chat persistentes)
├── assets/                     # Recursos visuais da documentação (architecture.png)
├── Simulation.sh               # Orquestração local de todas as camadas (start/stop/status)
├── requirements.txt            # Dependências Python do projeto
└── .env.example                # Modelo de configuração da API da LLM
```

---

## Orquestração do Agente (LangGraph + `ChatOpenAI`)

O agente roda sobre **LangGraph** com **`ChatOpenAI`** (LangChain), o que traz:
- **Grafo declarativo** (nós + arestas) em vez de loop `while` manual
- **Checkpointer SQLite** (`ACP/agent_memory.sqlite`) — memória persistente entre sessões
- **Interrupt nativo** (`interrupt()` + `Command(resume=...)`) — HITL sem polling nem callbacks manuais
- **Time-travel / replay** — inspeção e refazimento de passos de um diagnóstico

O cliente **`ChatOpenAI`** lê `LLM_BASE_URL` do `.env`, tornando o ACP **provider-agnostic e pronto para plantas air-gapped** (LLM local via Ollama/vLLM + embeddings locais `fastembed`).

### Grafo de Execução (Mermaid)

```mermaid
flowchart TD
    START --> reason[reason: LLM + Tools]
    
    reason -->|tool_calls high-risk| approval[approval: interrupt&#40;&#41;]
    reason -->|tool_calls low-risk| act[act: exec tools]
    reason -->|sem tool_calls| END
    
    act -->|high-risk pendente| approval
    act -->|step >= max_steps| synthesize[synthesize: LLM sem tools]
    act -->|continua| reason
    
    approval -.->|interrupt&#40;payload&#41;| HITL{{HITL: Operador decide<br/>APPROVE / REJECT}}
    HITL -->|Command&#40;resume=...&#41;| resolve[resolve_pending_approval<br/>Safe-State Wait + Docker + Auditoria]
    resolve -->|ToolMessage resultado| reason
    
    synthesize --> END
```

**Fluxo HITL nativo (`restart_dcn_service`):**
1. `reason` propõe `restart_dcn_service` → grafo roteia para nó `approval`
2. `approval` verifica Allowlist + Intertravamento inicial (se `FAIL_CLOSED` → bloqueia imediato; se `HARD_INTERLOCK_ACTIVE_WELDING` → prossegue)
3. `interrupt()` pausa o grafo e devolve payload (`approval_id`, `thread_id`, `service_name`, `interlock`)
4. Operador decide na Console → `POST /api/approvals/{id}/decision` → `resume_approval_thread(..., Command(resume={decision, operator, note}))`
5. No resume: `resolve_pending_approval` executa **Safe-State Wait** (polling até fim de `WELDING`, máx 20 s) + **Docker restart** + **Auditoria**
6. Grafo retoma em `reason` → LLM produz **diagnóstico pós-ação** automático

---

## Catálogo Completo das 10 Tools

### 8 Tools Somente-Leitura (`ACP/tools.py`)

| Tool | Fonte de Dados | Papel no Diagnóstico |
| :--- | :--- | :--- |
| `get_live_machine_state` | Servidor OPC UA (`asyncua`) | Lê em tempo real o `Machine_State`, 7 atuadores e 5 sensores |
| `get_state_statistics` | Historian (`SQLite`) | Média, mín/máx por estado, ciclo médio e throughput (peças/h) |
| `get_recent_cycles` | Historian (`SQLite`) | Últimas transições da FSM e tempo decorrido (`elapsed_sec`) do estado aberto |
| `read_plc_logic` | `DCN/Controller/plc.xml` | Extrai variáveis (`%IX`, `%QX`, `%MW`) e o código Structured Text limpo |
| `get_docker_status` | Docker Swarm CLI | Checa réplicas, versão da imagem, histórico de restarts e logs de OpenPLC/Node-RED |
| `get_recent_incidents` | `ACP/incidents/*.md` | Memória episódica de incidentes anteriores para correlacionar recorrências |
| `get_open_work_orders` | `ACP/work_orders/*.json` | Lista WOs ativas (OPEN/ACKNOWLEDGED) para evitar duplicatas |
| `search_knowledge_base` | `ACP/knowledge/`, `incidents/`, `work_orders/` | **RAG Híbrido (BM25 + fastembed + RRF)**: manuais, playbooks, LOTO, ISA-18.2, incidentes passados, WOs passadas |

### 2 Action Tools OT (`ACP/actions.py`)

| Action Tool | Risco | Atua na Planta? | Aprovação Humana | Modo Autônomo (Watcher) |
| :--- | :--- | :--- | :--- | :--- |
| `create_maintenance_ticket` | **BAIXO** | NÃO (apenas escreve JSON em `ACP/work_orders/`) | **NÃO** (executa imediato) | Executa imediato (baixo risco) |
| `restart_dcn_service` | **ALTO** | SIM (`docker service update --force`) | **OBRIGATÓRIA** (HITL) | Enfileira `PENDING_HUMAN_APPROVAL` — **NUNCA executa sozinho** |

> **`create_maintenance_ticket`** cria Ordem de Serviço estruturada (severidade, componente, confiança, evidências, ações recomendadas) com deduplicação automática.  
> **`restart_dcn_service`** reinicia `dcn-ws_nodered` ou `dcn-ws_openplc` no Docker Swarm, protegido pelas 4 barreiras abaixo.

---

## Segurança OT (Defesa em Profundidade) & HITL Nativo

Toda ação de alto risco atravessa **4 barreiras determinísticas** implementadas em **`ACP/actions.py`** — *segurança NUNCA mora no prompt, mora em código determinístico*.

| Barreira | Implementação | Decisões de Auditoria |
| :--- | :--- | :--- |
| **1. Allowlist Estrita (Least Privilege)** | `ALLOWED_RESTART_SERVICES = frozenset({"dcn-ws_nodered", "dcn-ws_openplc"})` | `BLOCKED_BY_ALLOWLIST` |
| **2. Intertravamento Determinístico (Hard Interlock + Fail-Closed)** | `evaluate_restart_interlock()` — OPC UA + Docker Swarm:<br/>• `HARD_INTERLOCK_ACTIVE_WELDING`: `Burner=True` OU `Machine_State=2` → **BLOQUEIA**<br/>• `FAIL_CLOSED_UNVERIFIABLE_STATE`: OPC UA offline + OpenPLC `1/1 Running` → **BLOQUEIA** (IEC 61508/61511: na dúvida, bloqueia)<br/>• `DEAD_CONTAINER_RECOVERY`: OPC UA offline + OpenPLC `0/1` → **PERMITE**<br/>• `SAFE_STATE_VERIFIED_VIA_OPCUA`: `Burner=False` e `State≠2` → **PERMITE** | `BLOCKED_BY_INTERLOCK`<br/>`BLOCKED_BY_INTERLOCK_RECHECK` (TOCTOU) |
| **3. Safe-State Wait (Wait-for-Cycle-End)** | `wait_for_safe_state()` — **polling ativo** (padrão 20 s, 0.5 s intervalo):<br/>• Se `HARD_INTERLOCK_ACTIVE_WELDING` → **aguarda** fim do ciclo (`State≠2` e `Burner=False`)<br/>• Se `FAIL_CLOSED` → **não espera** (`waited_sec=0`)<br/>• **Timeout** → `WELDING_STUCK_TIMEOUT` (aborta restart, exige WO **CRITICAL** + inspeção **LOTO** físico) | `WELDING_STUCK_TIMEOUT`<br/>`EXECUTED` (com `waited_sec`) |
| **4. HITL Nativo (LangGraph `interrupt()` + `Command(resume=...)`)** | `ACP/agent.py::node_approval`:<br/>• Enfileira aprovação idempotente (`thread_id` + `tool_call_id`)<br/>• `interrupt()` pausa grafo → operador decide na Console<br/>• `Command(resume=...)` retoma → `resolve_pending_approval` reaplica barreiras 1–3 em tempo real<br/>• **Zero replay** de tools de baixo risco (`create_maintenance_ticket` executa **uma vez** antes do interrupt) | `EXECUTED`<br/>`DENIED_BY_HUMAN`<br/>`PENDING_HUMAN_APPROVAL` (modo autônomo) |
| **5. Trilha de Auditoria Imutável** | `ACP/audit_log.jsonl` (JSON Lines append-only): timestamp, ator, modo, DCN, tool, args, interlock, decisão, resultado | Todas acima + `UPDATED` (WO) |

---

## Gestão de Alarmes ISA-18.2 (`ACP/watcher.py`)

O **Watcher** roda continuamente (custo zero de LLM) e aciona o agente autônomo quando anomalias reais são detectadas. Implementa **3 canais independentes** com anti-flooding, histerese e guardas de fronteira de sessão/frescor:

| Canal | Trigger | Histerese / Anti-Flooding | Escalação |
| :--- | :--- | :--- | :--- |
| **`state_timeout`** | Estado aberto > threshold (ex.: State 1 > 15 s) | Off-delay **45 s** (anti-chattering) | — |
| **`slow_degradation`** | Mediana do estado > baseline + 30% (mín. 3 ciclos) | Histerese **dupla** (raise/resolve) + anti-flooding 120 s | **Escalação +30%** após 2 janelas persistentes (ex.: State 1 degradado → State 2 timeout) |
| **`stale_telemetry`** | Sem dados OPC UA > **22 s** (Warning) / **12 s** (Critical) | Debounce 5 s | — |

**Guardas de Sessão & Frescor:**
- Ignora degradação detectada na sessão anterior (não contamina startup limpo)
- Exige **3 ciclos frescos** na sessão atual antes de disparar `slow_degradation`

---

## Agentic RAG Híbrido (`ACP/rag.py` + `ACP/knowledge/`)

Motor de busca híbrido **BM25 (SQLite FTS5) + Vector (fastembed ONNX) + Reciprocal Rank Fusion (RRF, k=60)** sobre três fontes:

| Fonte (`scope`) | Conteúdo | Atualização |
| :--- | :--- | :--- |
| `docs` | `ACP/knowledge/01_manual_dcn_ws.md`, `02_playbook_troubleshooting.md`, `03_seguranca_loto_ot.md`, `04_alarmes_isa18_2.md` | Estáticos (manuais, playbooks, segurança LOTO, política ISA-18.2) |
| `incidents` | `ACP/incidents/*.md` | Dinâmico — novos relatórios indexados automaticamente |
| `work_orders` | `ACP/work_orders/*.json` | Dinâmico — novas WOs indexadas automaticamente |

**Como funciona:**
1. **Chunking inteligente**: Markdowns divididos por headings (`##`/`###`) com overlap; WOs como chunks estruturados únicos.
2. **Indexação incremental**: SHA-256 por arquivo — só reindexa modificados; remove chunks de arquivos deletados.
3. **Busca híbrida**: BM25 léxico (FTS5 unicode61, tokenização segura) + cosine similarity (fastembed `paraphrase-multilingual-MiniLM-L12-v2`, dim=384) fundidos via RRF (k=60).
4. **Citações**: Resultados incluem `[fonte: arquivo#seção]` para rastreabilidade no diagnóstico do agente.

**Exemplos de uso pelo agente:**
- `"procedimento LOTO cilindro base"` → `scope="docs"` → cita `03_seguranca_loto_ot.md#Procedimento Padrão LOTO`
- `"histerese off-delay anti-chattering"` → `scope="docs"` → cita `04_alarmes_isa18_2.md#Canal 1`
- `"incidente anterior Base_Up degradação"` → `scope="incidents"` → correlaciona relatórios passados
- `"WO anterior WorkBase vedação"` → `scope="work_orders"` → histórico de WOs do componente

---

## ACP Management Console (`http://127.0.0.1:8090`)

**Level 3 MOM/APM Web Console** (FastAPI + vanilla JS, desacoplada da HMI local Node-RED porta 1881). Padrão **Contrato Universal de Frota + Adaptador por DCN** — registra múltiplos DCNs heterogêneos sem reescrever a UI.

**Abas principais:**
| Aba | Funcionalidades |
| :--- | :--- |
| **Fleet & Asset Drill-Down** | Saúde agregada (NOMINAL/DEGRADED/WARNING/OFFLINE), fase operacional, KPIs universais (Throughput, Cycle Time, Services), prévia de intertravamentos por serviço |
| **Work Orders** | Lista, filtro por DCN, PATCH `OPEN`→`ACKNOWLEDGED`→`CLOSED` com nota/operador, histórico de status no ticket |
| **Approvals (HITL)** | Lista `PENDING_HUMAN_APPROVAL`, detalhe com snapshot do interlock na proposta, botões **APPROVE/REJECT** → chama `resume_approval_thread` (Safe-State Wait + Docker + diagnóstico pós-ação) → retorna `thread_id` + `post_action_diagnosis` |
| **Incidents** | Lista + visualizador Markdown com *Ask AI Agent* (injeta relatório como contexto inicial no chat) |
| **Audit Log** | Trilha completa filtrável por DCN, decisões coloridas |
| **AI Agent** | Chat persistente com threads no SQLite (`ACP/agent_memory.sqlite`), retomada de conversa, incidentes legados semeados via `.md`, threads do Watcher ocultas até o Console enviar mensagem |

---

## Como Usar, Injeção de Falhas & Testes Automatizados

### Setup + Orquestração

```bash
# 1. Inicialize o Docker Swarm e baixe as imagens do DCN
docker swarm init
docker pull spedrol/soft-plc-ws:1.0
docker pull spedrol/system-monitor-ws:1.0

# 2. Crie o ambiente virtual Python na raiz e instale as dependências
python3 -m venv .venv
./.venv/bin/pip install -r requirements.txt

# 3. Configure a API da LLM
cp .env.example .env
# Edite o .env preenchendo LLM_API_KEY, LLM_BASE_URL e LLM_MODEL

# 4. Subir Todas as Camadas (OPC UA → Docker Swarm → Simulação → Historian → Watcher)
./Simulation.sh start

# (Opcional) Sobe o Watcher em modo dry-run (detecta anomalias sem chamar a LLM)
./Simulation.sh start --dry-run

# Verifica containers, processos Python e falhas ativas
./Simulation.sh status

# Encerra todos os serviços Python de forma limpa e remove a stack Swarm
./Simulation.sh stop
```

- **Dashboard HMI (Node-RED):** `http://localhost:1881/dashboard/page1` (aguarde ~25 s após o `start`)
- **ACP Management Console:** `http://localhost:8090` (sobe junto com o Watcher)
- **Resumo do Historian (SQLite):**
  ```bash
  ./.venv/bin/python OCF/historian.py --summary
  ```

### Conversar com o Agente Sob Demanda

```bash
# Modo chat interativo (use -v para ver o JSON completo de cada tool call)
./.venv/bin/python ACP/agent.py -v

# Pergunta única direta via CLI
./.venv/bin/python ACP/agent.py "Qual o desempenho histórico da máquina e qual o maior gargalo?"
```

### Injeção de Falhas Reais ao Vivo (Testando Watcher + Agente)

Com o ambiente rodando, dispare falhas sem reiniciar a simulação:

```bash
# Falha 1: Travamento de sensor de fim de curso (dispara `state_timeout`)
./.venv/bin/python Field/inject_fault.py sensor-stuck shield_down false

# Falha 2: Degradação pneumática lenta (dispara `slow_degradation` após ~3 ciclos)
./.venv/bin/python Field/inject_fault.py pneumatic-leak --factor 0.6

# Falha 3: Travamento mecânico da esteira
./.venv/bin/python Field/inject_fault.py conveyor-jam

# Cenário completo de container congelado (testa ciclo Watcher -> Agent -> interrupt -> Approve -> Restart -> Diagnóstico)
docker pause $(docker ps -q -f name=dcn-ws_nodered)

# Consultar perfil ativo / restaurar operação normal
./.venv/bin/python Field/inject_fault.py status
./.venv/bin/python Field/inject_fault.py clear
docker unpause $(docker ps -q -f name=dcn-ws_nodered)
```

Quando o Watcher detecta alguma falha, o agente é disparado automaticamente, e os relatórios gerados ficam salvos em `ACP/incidents/`.

### Testes Automatizados (5 Suítes — Determinísticas, Sem Docker/OPC UA/LLM Real)

```bash
# 1. Barreiras de Segurança OT (actions.py) — 14 checks
./.venv/bin/python ACP/actions.py --test-safety
# Allowlist, Hard Interlock, Fail-Closed, HITL, TOCTOU,
# Safe-State Wait (WELDING->IDLE, WELDING_STUCK_TIMEOUT),
# FAIL_CLOSED waited_sec=0, idempotent pending approval

# 2. Grafo LangGraph (agent.py) — 5 checks
./.venv/bin/python ACP/agent.py --test-graph
# MAX_STEPS -> synthesize, retomada step=0, roteamento reason/act/approval,
# estrutura HITL APPROVE (zero replay), estrutura HITL REJECT

# 3. Console API (console.py) — 15 checks
./.venv/bin/python ACP/console.py --test-api
# Fleet/Asset, Work Orders, Approvals (WELDING_STUCK_TIMEOUT + safe state execute),
# Incidents, Audit, Chat threads, Legacy incident seeding, LangGraph HITL resume

# 4. Alarmes ISA-18.2 (watcher.py) — 22 checks
./.venv/bin/python ACP/watcher.py --test-alarms
# slow_degradation (histerese + anti-flooding + escalação),
# state_timeout (off-delay 45s), session-boundary & frescor

# 5. Agentic RAG Híbrido (rag.py) — 5 checks
./.venv/bin/python ACP/rag.py --test-rag
# Indexação idempotente, busca exata, busca semântica PT,
# scope filtering (incidents + work_orders), deletion cleanup
```

> **Todos os testes rodam em < 30 s** em CI/local, sem dependências externas (mockam OPC UA, Docker Swarm, LLM e checkpointer SQLite).

---

## Licença

MIT — Uso livre para fins educacionais, de pesquisa e industriais.  
Baseado no padrão **O-PAS** ([`s-pedrolima/tcc-opas`](https://github.com/s-pedrolima/tcc-opas)).