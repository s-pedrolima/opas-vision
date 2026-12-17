# Manual Técnico — Estação de Soldagem DCN-WS (Welding Station)

> **Versão:** 1.0 | **DCN-ID:** `DCN-WS` | **Camada:** O-PAS (Field/DCN/OCF/ACP)

---

## 1. Arquitetura O-PAS da Estação

A Estação de Soldagem (`DCN-WS`) implementa o padrão **O-PAS** (Open Process Automation Standard) em quatro camadas hierárquicas:

| Camada | Nível Purdue | Responsabilidade | Tecnologias |
|--------|--------------|------------------|-------------|
| **Field** | 0–1 | Simulação cinemática (Modbus TCP), injeção de falhas ao vivo | `Field/IO_Simulation.py`, `Field/inject_fault.py` |
| **DCN** | 2 | Controle determinístico (IEC 61131-3), HMI local, Gateway OPC UA | OpenPLC (Structured Text), Node-RED, Docker Swarm |
| **OCF** | 2–3 | Conectividade: Servidor OPC UA (asyncua) + Historian SQLite (on-change + ciclos FSM) | `OCF/opcua_server.py`, `OCF/historian.py` |
| **ACP** | 3 | IA Agêntica: Watcher determinístico + Agent LangGraph/ChatOpenAI, Console Web Nível 3 | `ACP/watcher.py`, `ACP/agent.py`, `ACP/console.py` |

**Princípio fundamental:** *Determinístico vigia e controla. Probabilístico investiga.*
- Malha de controle (OpenPLC): 20 ms fixo, 100% determinístico — IA **nunca** entra na malha de tempo real.
- Watcher (ACP): Regras SQL baratas a cada 2 s (custo zero de LLM) → dispara Agent apenas em anomalias reais.
- Agent (ACP): Tool calling multi-fonte (OPC UA, Historian, PLC logic, Docker, incidentes) para diagnóstico de causa raiz.

---

## 2. Mapa Completo de I/O (plc.xml)

### 2.1 Atuadores (Coils %QX — Saídas do PLC)

| Endereço | Variável | Descrição | Uso no ST |
|----------|----------|-----------|-----------|
| `%QX0.0` | `Conveyor_Run` | Motor da esteira transportadora | Estado 0 (liga), Estado 1 (desliga) |
| `%QX0.1` | `Base_Up` | Sobe a base de soldagem (cilindro pneumático) | Estado 1 |
| `%QX0.2` | `Base_Rotate` | Rotaciona a base 360° durante soldagem | Estado 2 |
| `%QX0.3` | `Base_Down` | Desce a base de soldagem | Estado 3 |
| `%QX0.4` | `Shield_Down` | Baixa o escudo de sucção/gás | Estado 1 |
| `%QX0.5` | `Shield_Up` | Sobe o escudo de sucção/gás | Estado 3 |
| `%QX0.6` | `Burner` | Liga/desliga o maçarico de soldagem | Estado 2 (com timer `T_Weld`) |

### 2.2 Sensores (Coils %IX — Entradas do PLC)

| Endereço | Variável | Descrição | Trigger de Transição |
|----------|----------|-----------|---------------------|
| `%IX0.0` | `Piece_Pos_Sensor` | Presença de peça na posição de soldagem | Estado 0 → 1 |
| `%IX0.1` | `Base_Up_Sensor` | Fim de curso: Base subida (batente superior) | Estado 1 → 2 |
| `%IX0.2` | `Base_Down_Sensor` | Fim de curso: Base descida (batente inferior) | Estado 3 → 4 |
| `%IX0.3` | `Shield_Down_Sensor` | Fim de curso: Escudo baixado | Estado 1 → 2 |
| `%IX0.4` | `Shield_Up_Sensor` | Fim de curso: Escudo levantado | Estado 3 → 4 |

### 2.3 Variáveis Internas (%M / %MW)

| Endereço | Variável | Tipo | Descrição |
|----------|----------|------|-----------|
| `%M0.0` | `Piece_Welded` | BOOL | Flag: peça soldada no ciclo atual |
| `%MW0` | `Machine_Step` | INT | Estado atual da FSM (0–4) |
| `T_Weld` | `T_Weld` | TON | Timer de soldagem (PT = `T#10s`) |

---

## 3. Sequência dos Estados da FSM (Machine_Step)

O PLC implementa uma **Máquina de Estados Finitos (FSM)** com 5 estados:

### Estado 0 — `WAITING_FOR_PIECE` (Aguardando Peça)
- **Ações:** `Conveyor_Run := TRUE` (esteira ligada)
- **Transição 0→1:** `Piece_Pos_Sensor = TRUE` (peça chegou na posição)
- **Tempo nominal:** ~4.5 s (1ª peça cold-start pode levar ~10 s por percorrer X=0→50 cm)
- **Timeout configurado (Watcher):** 16.0 s

### Estado 1 — `PREPARING_TO_WELD` (Preparando para Soldar)
- **Ações:** `Conveyor_Run := FALSE`, `Base_Up := TRUE`, `Shield_Down := TRUE`
- **Condições de saída:** `Base_Up_Sensor AND Shield_Down_Sensor = TRUE`
  - Ao atingir fim de curso: `Base_Up := FALSE`, `Shield_Down := FALSE` (mesmo scan!)
- **Transição 1→2:** Ambos sensores de fim de curso ativos
- **Tempo nominal:** ~5.0 s
- **Timeout configurado (Watcher):** 18.0 s

### Estado 2 — `WELDING` (Soldagem)
- **Ações:** `Base_Rotate := TRUE`, `Burner := TRUE`
- **Timer fixo:** `T_Weld(IN:=TRUE, PT:=T#10s)` — 10 s exatos de soldagem
- **Transição 2→3:** `T_Weld.Q = TRUE` → `Piece_Welded := TRUE`, `T_Weld(IN:=FALSE)`
- **Tempo nominal:** 10.0 s (fixo pelo timer)
- **Timeout configurado (Watcher):** 15.0 s

### Estado 3 — `FINISHING_PROCESS` (Finalizando e Liberando)
- **Ações:** `Base_Rotate := FALSE`, `Burner := FALSE`, `Shield_Up := TRUE`, `Base_Down := TRUE`
- **Condições de saída:** `Shield_Up_Sensor AND Base_Down_Sensor = TRUE`
  - Ao atingir: `Shield_Up := FALSE`, `Base_Down := FALSE`
- **Transição 3→4:** Ambos sensores ativos
- **Tempo nominal:** ~5.0 s
- **Timeout configurado (Watcher):** 18.0 s

### Estado 4 — `RELEASING_PIECE` (Liberando Peça na Esteira)
- **Ações:** `Conveyor_Run := TRUE` (esteira ligada novamente)
- **Transição 4→0:** `NOT Piece_Pos_Sensor` (peça saiu da posição)
  - Reseta: `Piece_Welded := FALSE`, `Machine_Step := 0`
- **Tempo nominal:** ~0.5 s
- **Timeout configurado (Watcher):** 5.0 s

---

## 4. Tempos Nominais de Ciclo (Baseline Histórica)

| Métrica | Baseline | Recente (janela 3) | Drift |
|---------|----------|-------------------|-------|
| Ciclo completo | 25.11 s | 25.12 s | +0.0% |
| Throughput | 143.4 pç/h | 143.3 pç/h | -0.0% |
| Estado 0 | 4.52 s | 4.52 s | 0.0% |
| Estado 1 | 5.02 s | 5.02 s | 0.0% |
| Estado 2 | 10.05 s | 10.05 s | 0.0% |
| Estado 3 | 5.03 s | 5.03 s | 0.0% |
| Estado 4 | 0.50 s | 0.50 s | 0.0% |

**Atuadores (tempos de curso individuais — mediana):**
- `Base_Up → Base_Up_Sensor`: 5.02 s (Estado 1)
- `Shield_Down → Shield_Down_Sensor`: 5.02 s (Estado 1)
- `Shield_Up → Shield_Up_Sensor`: 5.03 s (Estado 3)
- `Base_Down → Base_Down_Sensor`: 5.03 s (Estado 3)

> **Nota:** Tempos fixos como `T_Weld = 10.0 s` (Estado 2) não variam — drift ocorre apenas nos movimentos pneumáticos (Estados 1 e 3).

---

## 5. Serviços Docker Swarm (Stack `dcn-ws`)

| Serviço | Imagem | Função | Porta | Crítico para Malha de Controle? |
|---------|--------|--------|-------|---------------------------------|
| `dcn-ws_openplc` | `soft-plc-ws:1.0` | Runtime OpenPLC (IEC 61131-3, 20 ms scan) | — | **SIM** (malha determinística) |
| `dcn-ws_nodered` | `system-monitor-ws:1.0` | HMI Dashboard + Gateway OPC UA | 1881, 4840 | NÃO (fora da malha de 20 ms) |

**Política de Restart (ACP/actions.py):**
- `dcn-ws_openplc`: **Bloqueado** durante `WELDING` (State 2, Burner=True) ou se OPC UA offline + container 1/1 (FAIL-CLOSED).
- `dcn-ws_nodered`: Permitido sempre (fora da malha de controle), mas exige HITL.
- Ambos exigem aprovação humana explícita (`APPROVE` no terminal / `PENDING_HUMAN_APPROVAL` no modo autônomo).

---

## 6. Endpoints e Conectividade

| Componente | Endpoint/Arquivo | Protocolo |
|------------|------------------|-----------|
| Servidor OPC UA | `opc.tcp://localhost:4840/OPCUA/SimulationServer` | OPC UA (asyncua) |
| Namespace OPC UA | `urn:opas:welding-station` | — |
| Node-RED Dashboard | `http://localhost:1881/dashboard/page1` | HTTP |
| Historian SQLite | `OCF/data/historian.db` | SQLite (WAL mode) |
| Checkpoint Agent | `ACP/agent_memory.sqlite` | SQLite (WAL mode) |

---

## 7. Referências Cruzadas

- **Código PLC (Structured Text):** `DCN/Controller/plc.xml` (linhas 104–176)
- **Simulação Field:** `Field/IO_Simulation.py` (mapeamento coils %QX/%IX linhas 27–48)
- **Injeção de Falhas:** `Field/inject_fault.py` (sensor-stuck, pneumatic-leak, conveyor-jam)
- **Tools de Leitura ACP:** `ACP/tools.py` (`get_live_machine_state`, `get_state_statistics`, etc.)
- **Ações Seguras ACP:** `ACP/actions.py` (intertravamentos, HITL, auditoria)
- **Watcher Determinístico:** `ACP/watcher.py` (limiares ISA-18.2)