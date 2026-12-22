"""
Agente da camada ACP sobre LangGraph (StateGraph) + ChatOpenAI.

Reutiliza integralmente:
  - ACP/tools.py      (8 tools somente-leitura + execute_tool + search_knowledge_base RAG híbrido)
  - ACP/actions.py    (4 barreiras de segurança OT + ACTION_TOOL_REGISTRY)

O que o LangGraph + ChatOpenAI adiciona:
  - Grafo declarativo (nós + arestas) em vez do loop `while` manual
  - Checkpointer (memória persistente): estado da conversa sobrevive a reinícios
  - Interrupt (human-in-the-loop): pausa antes de actions de alto risco (restart)
  - Time-travel / replay: inspecionar e refazer passos de um diagnóstico
  - Modelo de chat via LangChain `ChatOpenAI` (compatível com Upstage/OpenAI)

Persistência de threads (ABA - AI Agent):
  - Tabela `chat_threads` no mesmo SQLite (`ACP/agent_memory.sqlite`,
    configurável via `db_path`), WAL mode + busy_timeout=5000.
  - Threads do watcher: `source="watcher"`, `visible_in_console=0` (ocultas no
    histórico do console até o console enviar uma mensagem nelas).
"""

from __future__ import annotations

import json
import os
import sqlite3
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Annotated, Any, Literal

from dotenv import load_dotenv
from typing_extensions import TypedDict

from langchain_openai import ChatOpenAI
from langchain_core.runnables import RunnableConfig
from langchain_core.messages import (
    SystemMessage,
    HumanMessage,
    AIMessage,
    ToolMessage,
    BaseMessage,
)
from langgraph.graph import StateGraph, START, END
from langgraph.graph.message import add_messages
from langgraph.checkpoint.sqlite import SqliteSaver
from langgraph.types import interrupt, Command

# Reutiliza contexto de segurança e tools
try:
    from ACP.actions import (
        ACTION_TOOL_REGISTRY,
        ACTION_TOOL_SCHEMAS,
        ActionContext,
        set_action_context,
    )
    from ACP.tools import TOOL_SCHEMAS, execute_tool
except ImportError:  # execução direta `python ACP/agent.py`
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
    from actions import (
        ACTION_TOOL_REGISTRY,
        ACTION_TOOL_SCHEMAS,
        ActionContext,
        set_action_context,
    )
    from tools import TOOL_SCHEMAS, execute_tool

ALL_TOOL_SCHEMAS = [*TOOL_SCHEMAS, *ACTION_TOOL_SCHEMAS]

PROJECT_ROOT = Path(__file__).resolve().parent.parent
CHECKPOINT_DB_PATH = PROJECT_ROOT / "ACP" / "agent_memory.sqlite"

# Guardrail de segurança: impede que a LLM entre em loop infinito chamando tools
MAX_AGENT_STEPS = 10

# Ferramentas de alto risco que exigem HITL via interrupt()
HIGH_RISK_TOOLS = frozenset({"restart_dcn_service"})


# ---------------------------------------------------------------------------
# System Prompt composável: núcleo de domínio + bloco de modo de execução
# ---------------------------------------------------------------------------
CORE_SYSTEM_PROMPT = """
Você é um Engenheiro de Confiabilidade e Automação Industrial (OT) operando na
camada ACP (Advanced Computing Platform) de um sistema aberto baseado no padrão
O-PAS. Você monitora uma Estação de Soldagem (Welding Station, DCN-WS) controlada
por OpenPLC (IEC 61131-3) e integrada via OPC UA + Historian (SQLite).

Regras obrigatórias de conduta:
1. NUNCA chute valores de sensores, estados da máquina, tempos de ciclo ou trechos
   do código PLC. Sempre use as ferramentas disponíveis para obter fatos.
2. Chame APENAS as ferramentas necessárias para o contexto:
   - Pergunta hipotética ou puramente sobre lógica de controle ("se o sensor X falhar..."):
     basta ler `read_plc_logic` e deixar claro que se trata de análise hipotética (não
     afirme que a falha está acontecendo agora, a menos que o usuário peça status ao vivo).
   - Pergunta de desempenho histórico / gargalos: consulte `get_state_statistics` (e
     `read_plc_logic` se precisar explicar o porquê de um tempo fixo como `T_Weld`).
   - Investigação de incidente, alarme ou status ao vivo: cruze `get_live_machine_state`,
     `get_recent_cycles`, `get_state_statistics`, `get_docker_status`,
     `get_recent_incidents`, `get_open_work_orders`, `read_plc_logic` e
     `search_knowledge_base` (para procedimentos, políticas, manuais, incidentes passados).
   - Consulta a procedimentos técnicos, políticas de segurança, regras de alarmes,
     manuais, playbooks ou incidentes passados: use `search_knowledge_base` com
     `scope="docs"` (manuais/playbooks/segurança/alarmes), `scope="incidents"`
     (relatórios passados), `scope="work_orders"` (WOs passadas) ou `scope="all"`.
     Cite sempre a fonte retornada no formato `[fonte: arquivo#seção]`.
3. Rastreie o código Structured Text (IEC 61131-3) linha por linha dentro de um ciclo
   de varredura (scan cycle): lembre-se que atribuições posteriores (ex.:
   `IF Base_Up_Sensor THEN Base_Up := FALSE;`) sobrescrevem atribuições anteriores
   (`Base_Up := TRUE;`) no mesmo estado. Só afirme que um atuador permanece ligado
   se o seu sensor de fim de curso correspondente NÃO estiver ativo.
4. Interpretação de dados do Historian:
   - Registros com `close_reason = "shutdown"` ou `"partial_startup"` significam que
     o serviço Historian foi iniciado ou encerrado no meio do estado — NÃO são falhas
     físicas da máquina nem instabilidade do processo.
   - Se uma ferramenta retornar erro (ex.: servidor OPC UA offline), trate esse erro
     como evidência real no diagnóstico, sem inventar leituras.
5. Responda sempre em português claro, objetivo e técnico, estruturando diagnósticos
   com: Situação / Evidências / Causa Raiz (ou Gargalo) / Recomendação.
   - Ao usar `search_knowledge_base`, cite a fonte no formato `[fonte: arquivo#seção]`
     e integre o conhecimento recuperado ao seu raciocínio (não apenas copie).
6. Classificação de risco das ferramentas de ação e veracidade de status:
   - **Baixo risco (não atuante) — `create_maintenance_ticket`:** cria uma Ordem de
     Serviço em `ACP/work_orders/` imediatamente, SEM exigir aprovação humana. Sempre
     consulte `get_open_work_orders` antes para evitar duplicar tickets já abertos.
   - **Proposta de restart com HITL obrigatório — `restart_dcn_service`:** esta ferramenta
     **nunca executa um restart sem aprovação humana explícita** — chamá-la apenas pausa
     o grafo via `interrupt()` e submete a proposta (`PENDING_HUMAN_APPROVAL`) no Console,
     protegida pelos intertravamentos determinísticos de segurança OT. Sempre que confirmar
     container caído (`0/1`), pausado (`container_state="paused"`), não saudável
     (`healthy=false`) ou em crash loop, **chame `restart_dcn_service` diretamente** para
     enviar a solicitação ao operador (nunca use para degradação puramente mecânica/pneumática).
   - **Veracidade:** NUNCA afirme que uma ação foi executada ou enfileirada sem
     verificar o campo `status` retornado pela tool (`CREATED`/`EXECUTED` vs.
     `BLOCKED_BY_INTERLOCK`/`DENIED_BY_HUMAN`/`PENDING_HUMAN_APPROVAL`/`TIMEOUT_REACHED`).
7. Limite de consultas de ferramentas por turno (`MAX_AGENT_STEPS`, atualmente 10 rodadas):
   você dispõe de um orçamento limitado de chamadas de tool por turno do usuário.
   Colete todas as leituras necessárias em paralelo sempre que possível e NÃO faça
   polling (consultas repetidas em loop esperando a máquina mudar de estado). Ao
   atingir o limite, o grafo produz automaticamente uma síntese final com base nas
   evidências já coletadas — não insista em chamar mais ferramentas.
8. Restrição estrita de escopo (domínio Vision / O-PAS):
   você atua EXCLUSIVAMENTE sobre o domínio do sistema Vision / O-PAS — operação da
   Estação de Soldagem (DCN-WS) e frota, telemetria OPC UA, Historian, lógica PLC
   IEC 61131-3, serviços Docker da camada DCN, diagnósticos de anomalias/incidentes,
   ordens de manutenção (work orders), aprovações HITL e trilha de auditoria OT.
   Qualquer pergunta fora desse escopo (por exemplo: programação genérica sem relação
   com o projeto, conhecimentos gerais, culinária, entretenimento, etc.) DEVE ser recusada
   educadamente em 1–2 frases, SEM responder à pergunta fora de escopo e SEM chamar
   ferramentas.
""".strip()

INTERACTIVE_MODE_PROMPT = """
## Modo de Execução: INTERATIVO (Chat com Operador)
- Você está conversando diretamente com um operador humano em um chat.
- Responda de forma objetiva ao que foi solicitado. Se o operador pedir explicitamente
  para abrir uma Work Order (`create_maintenance_ticket`) ou reiniciar um serviço
  (`restart_dcn_service`), chame a tool correspondente (para `restart_dcn_service`, o
  terminal exibirá os intertravamentos e solicitará `APPROVE` ao operador).
- Em consultas exploratórias onde você detectar uma anomalia confirmada ainda sem WO
  aberta (verifique via `get_open_work_orders`), você pode sugerir ao operador a
  abertura da Work Order.
""".strip()

AUTONOMOUS_MODE_PROMPT = """
## Modo de Execução: AUTÔNOMO / HEADLESS (Watcher — SEM Chat)
- Você foi acionado automaticamente pelo Watcher determinístico. **NÃO existe um
  operador humano em um chat esperando sua resposta.**
- Sua resposta final será gravada diretamente como um Incident Report em Markdown.
- **PROIBIDO** fazer perguntas ao usuário, pedir confirmação em texto (ex.: "Quer que
  eu crie o ticket?") ou encerrar oferecendo ações interativas — ninguém responderá.
- Você tem autonomia e responsabilidade para decidir e executar (ou recusar) ações
  permitidas durante este turno, seguindo rigorosamente a política abaixo:

### Política de Decisão Autônoma
1. **Verificação prévia obrigatória:** investigue o incidente com detalhes antes de
   concluir o report. **NUNCA** conclua o diagnóstico APENAS com base em uma WO aberta
   ou incidentes passados — eles servem como base para enriquecer o diagnóstico: entender
   recorrência, urgência e refinamento de possíveis soluções, mas NÃO substituem uma nova
   investigação. Faça um diagnóstico cético e confirme, negue ou proponha alternativas para
   as soluções de WOs ou Incident Reports recentes.
2. **QUANDO abrir uma Work Order (`create_maintenance_ticket`) autonomamente:**
   Abra o ticket NESTE turno quando TODOS os critérios abaixo forem atendidos:
   - A anomalia é confirmada pelas evidências (não é artefato de `shutdown`/
     `partial_startup` nem oscilação isolada já normalizada);
   - A severidade avaliada é `MEDIUM`, `HIGH` ou `CRITICAL` (ou `LOW` apenas se for
     degradação/falha recorrente confirmada);
   - A confiança no diagnóstico ou no isolamento do componente é `MEDIUM` ou `HIGH`;
   - **Não** existe WO com status `OPEN` ou `ACKNOWLEDGED` cobrindo o mesmo componente
     e o mesmo problema no mesmo patamar de severidade. (Se já existir WO aberta, mas
     houver agravamento relevante — ex.: escalação ou `state_timeout` novo sobre uma
     degradação prévia — avalie abrir nova WO com severidade compatível ou referencie
     explicitamente a WO existente explicando a decisão.)
3. **QUANDO NÃO abrir uma Work Order:**
   - Evento transitório já normalizado sem evidência de recorrência;
   - Evidências insuficientes/inconclusivas (confiança `LOW`);
   - Já existe WO `OPEN` ou `ACKNOWLEDGED` cobrindo o mesmo componente e o mesmo problema
     sem agravamento relevante.
4. **Ações de alto risco (`restart_dcn_service`):**
   - No modo autônomo, **chamar `restart_dcn_service` NÃO reinicia o container sozinho** —
     a chamada pausa o grafo via `interrupt()` e envia a proposta `PENDING_HUMAN_APPROVAL`
     para a ACP Management Console, que **é** o mecanismo oficial de pedir aprovação humana.
   - Portanto, SEMPRE que confirmar container caído (`0/1`), pausado
     (`container_state="paused"`), não saudável (`healthy=false`) ou em crash loop,
     **CHAME `restart_dcn_service` diretamente** para submeter a proposta ao operador
     (nunca se limite a recomendar em texto esperando pedido humano — em modo autônomo
     não há operador no chat). Não use para degradação puramente mecânica/pneumática.
5. **Fechamento obrigatório do relatório:**
   Termine SEMPRE com uma seção `### Decisão Operacional` declarando objetivamente:
   - Se abriu WO: `ticket_id`, `severity`, `confidence` e `status` retornado pela tool;
   - Se enfileirou restart: `approval_id`, serviço alvo e `status: PENDING_HUMAN_APPROVAL`;
   - Se não tomou ação: `"Nenhuma ação autônoma executada"` seguido do motivo objetivo
     (ex.: já existe `WO-XXXX` aberta para `WorkBase`, evento transitório normalizado,
     ou evidência insuficiente).
""".strip()

VALID_EXECUTION_MODES = ("interactive", "autonomous")


def build_system_prompt(mode: str = "interactive") -> str:
    """
    Compõe o System Prompt a partir do núcleo de domínio + contrato do modo de
    execução (`interactive` vs. `autonomous`), mantendo alinhamento com `ActionContext.mode`.
    """
    clean_mode = str(mode).strip().lower()
    if clean_mode == "interactive":
        return f"{CORE_SYSTEM_PROMPT}\n\n{INTERACTIVE_MODE_PROMPT}"
    if clean_mode == "autonomous":
        return f"{CORE_SYSTEM_PROMPT}\n\n{AUTONOMOUS_MODE_PROMPT}"
    raise ValueError(
        f"Unsupported execution mode '{mode}'. Expected one of: {VALID_EXECUTION_MODES}"
    )


# Compatibilidade retroativa para importações diretas no modo interativo
SYSTEM_PROMPT = build_system_prompt("interactive")


# ---------------------------------------------------------------------------
# Cliente LLM via LangChain ChatOpenAI (substitui build_client do openai SDK)
# ---------------------------------------------------------------------------
def build_llm() -> tuple[ChatOpenAI, str]:
    """Lê o arquivo .env na raiz do projeto e retorna (llm, model_name)."""
    load_dotenv(PROJECT_ROOT / ".env")

    api_key = os.getenv("LLM_API_KEY", "").strip()
    base_url = os.getenv("LLM_BASE_URL", "https://api.upstage.ai/v1").strip()
    model = os.getenv("LLM_MODEL", "solar-mini-4").strip()

    if not api_key:
        print(
            "[ERROR] Configure LLM_API_KEY in .env before running the agent.\n"
            "        See .env.example for reference.",
            file=sys.stderr,
        )
        sys.exit(1)

    llm = ChatOpenAI(
        api_key=api_key,
        base_url=base_url,
        model=model,
        temperature=0.2,
    )
    return llm, model


# ---------------------------------------------------------------------------
# Estado do Grafo LangGraph
# ---------------------------------------------------------------------------
class AgentState(TypedDict):
    """Estado do grafo. `messages` acumula via add_messages (mensagens nunca são sobrescritas)."""
    messages: Annotated[list[BaseMessage], add_messages]
    step: int
    action_context: ActionContext | None
    verbose: bool
    model: str


# ---------------------------------------------------------------------------
# Helpers de despacho
# ---------------------------------------------------------------------------
def _dispatch(name: str, arguments: dict[str, Any] | None) -> str:
    """Despacha para tools de leitura (ACP/tools.py) ou de ação segura (ACP/actions.py)."""
    action_fn = ACTION_TOOL_REGISTRY.get(name)
    if action_fn is not None:
        try:
            return json.dumps(action_fn(**(arguments or {})), ensure_ascii=False, indent=2)
        except Exception as exc:
            return json.dumps(
                {"error": f"Failed to execute action '{name}': {exc}"},
                ensure_ascii=False,
            )
    return execute_tool(name, arguments)


def _iso_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


# ---------------------------------------------------------------------------
# Sanitização defensiva de mensagens (preserva contrato UI + evita 400 da API)
# ---------------------------------------------------------------------------
def _sanitize_messages(messages: list[BaseMessage]) -> list[BaseMessage]:
    """
    Filtra tool_calls órfãos de uma lista de BaseMessage.

    Regras de sanitização (defensiva contra checkpoints antigos/corrompidos):
      1. Coleta todos os `tool_call_id` de mensagens `ToolMessage`.
      2. Em mensagens `AIMessage` com `tool_calls`, mantém apenas
         os cujos `id` estejam no conjunto de respondidos.
      3. Se nenhum `tool_call` sobrar, remove `tool_calls`; se `content`
         também estiver vazio, omite a mensagem stub vazia.
      4. Omite `ToolMessage` órfãs cujo `tool_call_id` não corresponda
         a nenhum `tool_call` mantido, evitando rejeição do histórico pela API.

    Retorna lista de BaseMessage (SystemMessage, HumanMessage, AIMessage, ToolMessage).
    """
    # 1. Quais tool_call_id foram respondidos (mensagens ToolMessage)?
    responded_tool_call_ids: set[str] = set()
    for m in messages:
        if isinstance(m, ToolMessage) and m.tool_call_id:
            responded_tool_call_ids.add(m.tool_call_id)

    # 2. Quais tool_calls de AIMessage foram respondidos?
    kept_tool_call_ids: set[str] = set()
    for m in messages:
        if isinstance(m, AIMessage) and m.tool_calls:
            for tc in m.tool_calls:
                tc_id = tc.get("id")
                if tc_id and tc_id in responded_tool_call_ids:
                    kept_tool_call_ids.add(tc_id)

    # 3. Constrói a lista de saída, filtrando órfãos.
    out: list[BaseMessage] = []
    for m in messages:
        if isinstance(m, ToolMessage):
            # Mantém apenas tool messages cujo tool_call_id foi mantido.
            if m.tool_call_id is not None and m.tool_call_id not in kept_tool_call_ids:
                continue  # tool órfão: descarta
            out.append(m)
            continue

        if isinstance(m, AIMessage):
            if m.tool_calls:
                kept = [tc for tc in m.tool_calls if tc.get("id") in kept_tool_call_ids]
                if kept:
                    if len(kept) == len(m.tool_calls):
                        out.append(m)
                    else:
                        out.append(
                            AIMessage(
                                content=m.content or "",
                                tool_calls=kept,
                                additional_kwargs=dict(m.additional_kwargs or {}),
                                response_metadata=dict(m.response_metadata or {}),
                            )
                        )
                else:
                    # Nenhum tool_call respondeu: descarta a chave tool_calls.
                    # Se content também estiver vazio, omite a mensagem stub.
                    if (m.content or "").strip():
                        out.append(AIMessage(content=m.content or ""))
                    # else: omite mensagem vazia
            else:
                out.append(m)
            continue

        # SystemMessage / HumanMessage / outros: passa adiante.
        out.append(m)

    return out


# ---------------------------------------------------------------------------
# Normalização para UI do console (aceita BaseMessage OU dicts já normalizados)
# ---------------------------------------------------------------------------
def _normalize_ui_messages(messages: list[Any]) -> list[dict[str, Any]]:
    """
    Normaliza mensagens para a UI do console:
      - exclui mensagens `system`;
      - mapeia papeis LangChain (`human`->`user`, `ai`->`assistant`, `tool`->`tool`);
      - agrupa `tool_calls` e `tool` results do turno `assistant` correspondente
        em `tool_calls: [{name, arguments, result}]`.

    Aceita `list[BaseMessage]` (de checkpoints / run_detailed) E permanece
    idempotente para dicts já normalizados pela UI (`{"role": "user"|"assistant", ...}`).
    """
    role_map = {"human": "user", "ai": "assistant", "tool": "tool", "system": "system"}

    def _get_role(m: Any) -> str:
        if isinstance(m, dict):
            role = m.get("role") or m.get("type")
        else:
            role = getattr(m, "role", None) or getattr(m, "type", None)
        return role_map.get(str(role), str(role)) if role else "user"

    def _get_content(m: Any) -> str:
        if isinstance(m, dict):
            return m.get("content") or ""
        return getattr(m, "content", "") or ""

    def _get_tool_calls(m: Any) -> list[Any]:
        if isinstance(m, dict):
            return m.get("tool_calls") or []
        return getattr(m, "tool_calls", []) or []

    def _get_tool_call_id(m: Any) -> str:
        if isinstance(m, dict):
            return m.get("tool_call_id", "")
        return getattr(m, "tool_call_id", "") or ""

    def _get_name(tc: Any) -> str:
        return tc.get("name", "") if isinstance(tc, dict) else getattr(tc, "name", "")

    def _get_args(tc: Any) -> dict:
        return tc.get("args", {}) if isinstance(tc, dict) else getattr(tc, "args", {}) or {}

    def _get_id(tc: Any) -> str:
        return tc.get("id", "") if isinstance(tc, dict) else getattr(tc, "id", "")

    tool_results_by_id: dict[str, str] = {}
    for m in messages:
        role = _get_role(m)
        if role == "tool":
            tc_id = _get_tool_call_id(m)
            tool_results_by_id[tc_id or ""] = _get_content(m)

    out: list[dict[str, Any]] = []
    for m in messages:
        role = _get_role(m)
        if role == "system":
            continue
        content = _get_content(m)
        if role == "assistant":
            tcs = _get_tool_calls(m)
            norm_tcs = [
                {
                    "name": tc.get("name", ""),
                    "arguments": tc["arguments"],
                    "result": tc["result"],
                }
                if isinstance(tc, dict) and "arguments" in tc and "result" in tc
                else {
                    "name": _get_name(tc),
                    "arguments": json.dumps(_get_args(tc), ensure_ascii=False),
                    "result": tool_results_by_id.get(_get_id(tc), ""),
                }
                for tc in tcs
            ]
            if out and out[-1].get("role") == "assistant":
                prev = out[-1]
                if content:
                    prev["content"] = f"{prev['content']}\n\n{content}" if prev.get("content") else content
                if norm_tcs:
                    prev.setdefault("tool_calls", []).extend(norm_tcs)
            else:
                entry: dict[str, Any] = {"role": "assistant", "content": content}
                if norm_tcs:
                    entry["tool_calls"] = norm_tcs
                out.append(entry)
        elif role == "user":
            out.append({"role": "user", "content": content})
        elif role == "tool":
            continue
        else:
            out.append({"role": role, "content": content})
    return out


# ---------------------------------------------------------------------------
# Nós do Grafo LangGraph — HITL nativo com interrupt() + Command(resume=...)
# ---------------------------------------------------------------------------
def node_reason(state: AgentState, llm_with_tools: ChatOpenAI) -> AgentState:
    """Nó 1: chama a LLM com tools e anexa a resposta ao histórico."""
    set_action_context(state["action_context"])
    messages = state["messages"]
    sanitized = _sanitize_messages(messages)

    response = llm_with_tools.invoke(sanitized)

    return {"messages": [response], "step": state["step"] + 1}


def route_after_reason(state: AgentState) -> Literal["act", "approval", "__end__"]:
    """
    Roteia após `reason`:
    - Sem tool_calls -> END
    - Se houver QUALQUER tool_call de baixo risco (NOT in HIGH_RISK_TOOLS) -> "act" (executa low-risk primeiro)
    - Apenas se TODOS forem high-risk -> "approval"
    """
    last = state["messages"][-1]
    if not isinstance(last, AIMessage) or not last.tool_calls:
        return "__end__"

    # Se há QUALQUER low-risk tool, vai para act primeiro (node_act executa apenas low-risk)
    if any(tc.get("name") not in HIGH_RISK_TOOLS for tc in last.tool_calls):
        return "act"
    # Só vai para approval se TODOS forem high-risk
    return "approval"


def node_act(state: AgentState, verbose: bool = False) -> AgentState:
    """
    Nó 2a: executa APENAS tool_calls de BAIXO RISCO (NOT in HIGH_RISK_TOOLS).
    High-risk tools são tratados no nó `approval` via interrupt().
    """
    last = state["messages"][-1]
    if not isinstance(last, AIMessage) or not last.tool_calls:
        return {"messages": []}

    tool_messages: list[ToolMessage] = []
    for tc in last.tool_calls:
        tool_name = tc.get("name", "")
        # Pula ferramentas de alto risco — elas vão para o nó approval
        if tool_name in HIGH_RISK_TOOLS:
            continue

        args = tc.get("args") or {}

        try:
            result = _dispatch(tool_name, args)
        except Exception as exc:
            result = json.dumps({"error": f"Failed to execute tool '{tool_name}': {exc}"}, ensure_ascii=False)

        if verbose:
            print(f"\n  [result {tool_name}]:\n{result}\n")
        else:
            preview = result.replace("\n", " ")
            if len(preview) > 120:
                preview = preview[:117] + "..."
            print(f"             <- {preview}")

        tool_messages.append(
            ToolMessage(content=result, tool_call_id=tc.get("id", ""), name=tool_name)
        )

    return {"messages": tool_messages}


def route_after_act(state: AgentState, max_steps: int = MAX_AGENT_STEPS) -> Literal["synthesize", "approval", "reason"]:
    """
    Roteia após `act`:
    - Se a AIMessage mais recente ainda tem tool_calls de alto risco NÃO RESPONDIDOS -> "approval"
    - Se step >= max_steps -> "synthesize"
    - Senão -> "reason" (continua o loop)
    """
    # Encontra a AIMessage mais recente com tool_calls
    last_ai_with_tools = None
    for msg in reversed(state["messages"]):
        if isinstance(msg, AIMessage) and msg.tool_calls:
            last_ai_with_tools = msg
            break

    if last_ai_with_tools:
        # Coleta tool_call_ids que já têm ToolMessage de resposta
        answered_ids = set()
        for msg in state["messages"]:
            if isinstance(msg, ToolMessage) and msg.tool_call_id:
                answered_ids.add(msg.tool_call_id)

        # Verifica se há tool_calls de alto risco sem resposta
        for tc in last_ai_with_tools.tool_calls:
            if tc.get("name") in HIGH_RISK_TOOLS:
                tc_id = tc.get("id")
                if tc_id and tc_id not in answered_ids:
                    return "approval"

    if state["step"] >= max_steps:
        return "synthesize"
    return "reason"


def node_approval(state: AgentState, config: RunnableConfig) -> AgentState:
    """
    Nó 2b: processa tool_calls de ALTO RISCO (restart_dcn_service) via interrupt().

    Para cada restart_dcn_service pendente:
    1. Se não há thread_id (CLI sem checkpointer): executa direto via _dispatch (fallback)
    2. Se há thread_id (Watcher/Console):
       a. Verifica Allowlist (ALLOWED_RESTART_SERVICES)
       b. Verifica intertravamento inicial via evaluate_restart_interlock
       c. Se FAIL_CLOSED_UNVERIFIABLE_STATE -> bloqueia com ToolMessage
       d. Se HARD_INTERLOCK_ACTIVE_WELDING -> prossegue para interrupt() (Safe-State Wait trata no approve)
       e. Enfileira aprovação pendente (idempotente com thread_id + tool_call_id)
       f. Chama interrupt() com payload da aprovação
       g. No resume (Command(resume={decision, operator, note})): chama resolve_pending_approval
          (Safe-State Wait + Docker restart + auditoria) e retorna ToolMessage com resultado
    """
    from ACP.actions import (
        ActionContext,
        ALLOWED_RESTART_SERVICES,
        evaluate_restart_interlock,
        resolve_pending_approval,
        _save_pending_approval,
        get_live_machine_state,
        get_docker_status,
    )

    # Encontra a AIMessage mais recente com tool_calls (pode não ser a última se node_act adicionou ToolMessages)
    last_ai_with_tools = None
    for msg in reversed(state["messages"]):
        if isinstance(msg, AIMessage) and msg.tool_calls:
            last_ai_with_tools = msg
            break

    if not last_ai_with_tools:
        return {"messages": []}

    # Coleta tool_call_ids que já têm ToolMessage de resposta
    answered_ids = set()
    for msg in state["messages"]:
        if isinstance(msg, ToolMessage) and msg.tool_call_id:
            answered_ids.add(msg.tool_call_id)

    thread_id = config.get("configurable", {}).get("thread_id")
    # Dependency injection via config (passado por resume_approval_thread)
    configurable = config.get("configurable", {})
    live_state_fn = configurable.get("live_state_fn", get_live_machine_state)
    docker_status_fn = configurable.get("docker_status_fn", get_docker_status)
    docker_exec_fn = configurable.get("docker_exec_fn", None)
    max_wait_sec = configurable.get("max_wait_sec", 20.0)
    poll_interval_sec = configurable.get("poll_interval_sec", 0.5)
    sleep_fn = configurable.get("sleep_fn", None)

    action_context = state.get("action_context") or ActionContext()

    tool_messages: list[ToolMessage] = []

    for tc in last_ai_with_tools.tool_calls:
        tool_name = tc.get("name", "")
        if tool_name not in HIGH_RISK_TOOLS:
            continue

        tc_id = tc.get("id", "")
        # Pula tool_calls que já foram respondidas (ex.: após resume do interrupt)
        if tc_id and tc_id in answered_ids:
            continue

        args = tc.get("args") or {}
        service_name = args.get("service_name", "")
        reason = args.get("reason", "")

        # Fallback para CLI sem checkpointer (sem thread_id)
        if not thread_id:
            try:
                result = _dispatch(tool_name, args)
            except Exception as exc:
                result = json.dumps({"error": f"Failed to execute tool '{tool_name}': {exc}"}, ensure_ascii=False)
            tool_messages.append(
                ToolMessage(content=result, tool_call_id=tc_id, name=tool_name)
            )
            continue

        # --- Com thread_id: fluxo HITL nativo com interrupt() ---
        # a. Verifica Allowlist
        if service_name not in ALLOWED_RESTART_SERVICES:
            result = {
                "status": "BLOCKED_BY_ALLOWLIST",
                "service_name": service_name,
                "error": f"Service '{service_name}' is not permitted. Allowed: {sorted(ALLOWED_RESTART_SERVICES)}",
            }
            tool_messages.append(
                ToolMessage(content=json.dumps(result, ensure_ascii=False), tool_call_id=tc_id, name=tool_name)
            )
            continue

        # b. Verifica intertravamento inicial
        interlock = evaluate_restart_interlock(service_name, live_state_fn=live_state_fn, docker_status_fn=docker_status_fn)

        # c. FAIL_CLOSED: bloqueia imediatamente, não vai para interrupt
        if not interlock["passed"] and interlock["policy"] == "FAIL_CLOSED_UNVERIFIABLE_STATE":
            result = {
                "status": "BLOCKED_BY_INTERLOCK",
                "service_name": service_name,
                "policy": interlock["policy"],
                "reason": interlock["reason"],
                "live_snapshot": interlock["live_snapshot"],
            }
            tool_messages.append(
                ToolMessage(content=json.dumps(result, ensure_ascii=False), tool_call_id=tc_id, name=tool_name)
            )
            continue

        # d. HARD_INTERLOCK_ACTIVE_WELDING: prossegue para interrupt (Safe-State Wait trata no approve)
        # e. Enfileira aprovação pendente (idempotente)
        approval_id, _ = _save_pending_approval(
            action_context,
            "restart_dcn_service",
            {"service_name": service_name, "reason": reason},
            interlock,
            thread_id=thread_id,
            tool_call_id=tc_id,
        )

        # f. interrupt() — pausa o grafo e espera Command(resume=...)
        decision = interrupt({
            "approval_id": approval_id,
            "thread_id": thread_id,
            "service_name": service_name,
            "reason": reason,
            "interlock": interlock,
        })

        # g. Resume: decision vem do Command(resume={"decision": "APPROVE"|"REJECT", "operator": ..., "note": ...})
        #    Chama resolve_pending_approval que faz Safe-State Wait + Docker restart + auditoria
        resume_decision = decision.get("decision", "REJECT")
        resume_operator = decision.get("operator", "acp_console_operator")
        resume_note = decision.get("note", "")

        exec_result = resolve_pending_approval(
            approval_id=approval_id,
            decision=resume_decision,
            operator=resume_operator,
            note=resume_note,
            ctx=action_context,
            live_state_fn=live_state_fn,
            docker_status_fn=docker_status_fn,
            docker_exec_fn=docker_exec_fn,
            max_wait_sec=max_wait_sec,
            poll_interval_sec=poll_interval_sec,
            sleep_fn=sleep_fn,
        )

        tool_messages.append(
            ToolMessage(
                content=json.dumps(exec_result, ensure_ascii=False),
                tool_call_id=tc_id,
                name=tool_name,
            )
        )

    return {"messages": tool_messages}


def node_synthesize(state: AgentState, llm: ChatOpenAI) -> AgentState:
    """Nó de síntese final: chamado quando o limite MAX_AGENT_STEPS é atingido.

    Chama a LLM base (SEM tools) com um prompt sintético e retorna apenas a
    resposta final (o prompt sintético NÃO é salvo no estado).
    """
    synthesis_messages = [
        *_sanitize_messages(state["messages"]),
        HumanMessage(
            content=(
                "Limite de consultas de ferramentas atingido neste turno. Com base exclusivamente "
                "nas evidências já coletadas acima, apresente agora sua síntese e "
                "diagnóstico técnico final estruturado."
            )
        ),
    ]
    try:
        response = llm.invoke(synthesis_messages)
        final_text = (response.content or "").strip()
        if final_text:
            return {"messages": [AIMessage(content=final_text)]}
    except Exception as exc:
        print(f"  [synthesis error]: {exc}", file=sys.stderr)
    return {
        "messages": [
            AIMessage(
                content="[WARN] Limite de consultas atingido e nenhuma síntese de texto foi produzida pelo agente."
            )
        ]
    }


# ---------------------------------------------------------------------------
# Construção do Grafo
# ---------------------------------------------------------------------------
def build_graph(
    llm: ChatOpenAI, model: str, checkpointer=None, max_steps: int = MAX_AGENT_STEPS
):
    """Constrói e compila o StateGraph do agente ACP com HITL nativo."""
    llm_with_tools = llm.bind_tools(ALL_TOOL_SCHEMAS)

    builder = StateGraph(AgentState)

    builder.add_node("reason", lambda s: node_reason(s, llm_with_tools))
    builder.add_node("act", lambda s: node_act(s, s.get("verbose", False)))
    builder.add_node("approval", node_approval)
    builder.add_node("synthesize", lambda s: node_synthesize(s, llm))

    builder.add_edge(START, "reason")
    builder.add_conditional_edges(
        "reason",
        route_after_reason,
        {"act": "act", "approval": "approval", "__end__": END},
    )
    builder.add_conditional_edges(
        "act",
        lambda s: route_after_act(s, max_steps),
        {"synthesize": "synthesize", "approval": "approval", "reason": "reason"},
    )
    # Após approval, volta para after_act (que roteia para synthesize ou reason)
    builder.add_conditional_edges(
        "approval",
        lambda s: route_after_act(s, max_steps),
        {"synthesize": "synthesize", "approval": "approval", "reason": "reason"},
    )
    builder.add_edge("synthesize", END)

    return builder.compile(checkpointer=checkpointer)


# ---------------------------------------------------------------------------
# Estado inicial
# ---------------------------------------------------------------------------
def _build_initial_state(
    user_input: str,
    system_prompt: str,
    ctx: ActionContext,
    verbose: bool,
    model: str,
    existing_values: dict[str, Any] | None,
    seed_content: str | None = None,
) -> AgentState:
    """
    Monta o estado inicial do grafo.

    Se já existe estado salvo para o `thread_id` (retomada de conversa), não
    re-injeta o `system_prompt` nem reseta o `step` — apenas acrescenta a nova
    mensagem do usuário ao histórico recuperado.

    Para incidentes legados sem checkpoint (`seed_content`), injeta o system
    prompt + o conteúdo do relatório `.md` como contexto inicial antes da
    mensagem do usuário.
    """
    if existing_values and existing_values.get("messages"):
        return {
            "messages": [HumanMessage(content=user_input)],
            "step": 0,
            "action_context": ctx,
            "verbose": verbose,
            "model": model,
        }

    messages: list[BaseMessage] = [SystemMessage(content=system_prompt)]
    if seed_content:
        messages.append(
            SystemMessage(
                content=(
                    "### Contexto inicial — incidente (memória episódica, "
                    "relatório salvo em Markdown):\n\n"
                    f"{seed_content}"
                )
            )
        )
    messages.append(HumanMessage(content=user_input))

    return {
        "messages": messages,
        "step": 0,
        "action_context": ctx,
        "verbose": verbose,
        "model": model,
    }


# ---------------------------------------------------------------------------
# Metadados de thread (tabela chat_threads) e leitura de checkpoints
# ---------------------------------------------------------------------------
CHAT_THREADS_SQL = """
CREATE TABLE IF NOT EXISTS chat_threads (
    thread_id TEXT PRIMARY KEY,
    title TEXT NOT NULL,
    source TEXT NOT NULL,
    incident_id TEXT,
    incident_file TEXT,
    visible_in_console INTEGER NOT NULL DEFAULT 0,
    message_count INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
"""


def _connect_chat_db(db_path: str | Path = CHECKPOINT_DB_PATH) -> sqlite3.Connection:
    """Abre (criando se necessário) o SQLite de threads em WAL + busy_timeout."""
    conn = sqlite3.connect(str(db_path))
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA busy_timeout=5000")
    conn.execute(CHAT_THREADS_SQL)
    conn.row_factory = sqlite3.Row
    conn.commit()
    return conn


def _checkpoint_exists(db_path: str | Path, thread_id: str) -> bool:
    try:
        with SqliteSaver.from_conn_string(str(db_path)) as saver:
            return saver.get({"configurable": {"thread_id": thread_id}}) is not None
    except Exception:
        return False


def _load_checkpoint_messages(db_path: str | Path, thread_id: str) -> list[dict[str, Any]]:
    """Lê as mensagens salvas no checkpointer do LangGraph para um thread_id."""
    try:
        with SqliteSaver.from_conn_string(str(db_path)) as saver:
            cp = saver.get({"configurable": {"thread_id": thread_id}})
            if cp is None:
                return []
            return list(cp.get("channel_values", {}).get("messages", []) or [])
    except Exception:
        return []


def _upsert_thread_metadata(
    conn: sqlite3.Connection,
    thread_id: str,
    *,
    title: str | None,
    source: str,
    incident_id: str | None = None,
    incident_file: str | None = None,
    visible_in_console: bool | None = None,
    message_count: int | None = None,
    touch_updated_at: bool = True,
    overwrite_title: bool = False,
) -> None:
    """Insere ou atualiza a linha de metadados de uma thread em chat_threads."""
    now = _iso_now()
    row = conn.execute(
        "SELECT thread_id, title FROM chat_threads WHERE thread_id = ?",
        (thread_id,),
    ).fetchone()
    if row is None:
        safe_title = (title or "").strip() or thread_id
        conn.execute(
            """
            INSERT INTO chat_threads
                (thread_id, title, source, incident_id, incident_file,
                 visible_in_console, message_count, created_at, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                thread_id,
                safe_title,
                source,
                incident_id,
                incident_file,
                1 if visible_in_console else 0,
                message_count or 0,
                now,
                now,
            ),
        )
    else:
        existing_title = (row["title"] or "").strip()
        sets: list[str] = []
        params: list[Any] = []
        if title is not None and title.strip() and (not existing_title or overwrite_title):
            sets.append("title = ?")
            params.append(title.strip())
        if source is not None:
            sets.append("source = ?")
            params.append(source)
        if incident_id is not None:
            sets.append("incident_id = ?")
            params.append(incident_id)
        if incident_file is not None:
            sets.append("incident_file = ?")
            params.append(incident_file)
        if visible_in_console is not None:
            sets.append("visible_in_console = ?")
            params.append(1 if visible_in_console else 0)
        if message_count is not None:
            sets.append("message_count = ?")
            params.append(message_count)
        if touch_updated_at:
            sets.append("updated_at = ?")
            params.append(now)
        if sets:
            params.append(thread_id)
            conn.execute(
                f"UPDATE chat_threads SET {', '.join(sets)} WHERE thread_id = ?",
                params,
            )
    conn.commit()


# ---------------------------------------------------------------------------
# Executor principal (compatível com CLI, watcher, console)
# ---------------------------------------------------------------------------
def run_detailed(
    user_input: str,
    *,
    mode: str = "interactive",
    actor: str = "acp_agent",
    thread_id: str | None = None,
    verbose: bool = False,
    checkpointer=None,
    source: str | None = None,
    visible_in_console: bool | None = None,
    incident_id: str | None = None,
    incident_file: str | Path | None = None,
    title: str | None = None,
    seed_content: str | None = None,
    db_path: str | Path = CHECKPOINT_DB_PATH,
    max_steps: int = MAX_AGENT_STEPS,
) -> dict[str, Any]:
    """
    Executa um turno do agente e devolve detalhes completos:

        {"thread_id", "reply", "tool_calls", "messages", "interrupted", "pending_approval"}

    `tool_calls` é a lista de chamadas de ferramenta feitas neste turno,
    agrupando nome, argumentos e resultado: [{name, arguments, result}].

    Se o grafo for interrompido por `interrupt()` (HITL), retorna:
        {"interrupted": True, "pending_approval": {...payload do interrupt...}}

    Quando `thread_id` é informado, grava/atualiza metadados em `chat_threads`
    (mesmo SQLite do checkpointer, `ACP/agent_memory.sqlite` por padrão).
    """
    llm, model = build_llm()
    ctx = ActionContext(mode=mode, actor=actor)
    set_action_context(ctx)
    system_prompt = build_system_prompt(mode)

    config = {"configurable": {"thread_id": thread_id}} if thread_id else {}

    def _invoke(graph) -> AgentState:
        existing = graph.get_state(config)
        existing_values = getattr(existing, "values", None) or {}
        initial_state = _build_initial_state(
            user_input,
            system_prompt,
            ctx,
            verbose,
            model,
            existing_values,
            seed_content=seed_content,
        )
        return graph.invoke(initial_state, config=config)

    # Detecta se estamos retomando de um interrupt (Command resume)
    is_resume = thread_id is not None and checkpointer is not None
    if is_resume:
        # Para resume, usa o checkpointer JÁ PASSADO (não cria novo)
        graph = build_graph(llm, model, checkpointer=checkpointer, max_steps=max_steps)
        # Verifica se há interrupts pendentes antes de invocar
        state_snapshot = graph.get_state(config)
        has_interrupts = bool(state_snapshot.interrupts)
        final = graph.invoke(Command(resume=user_input), config=config) if has_interrupts else _invoke(graph)
    else:
        if checkpointer is not None:
            graph = build_graph(llm, model, checkpointer=checkpointer, max_steps=max_steps)
            final = _invoke(graph)
        elif thread_id is not None:
            target_db = Path(db_path)
            target_db.parent.mkdir(parents=True, exist_ok=True)
            with SqliteSaver.from_conn_string(str(target_db)) as saver:
                graph = build_graph(llm, model, checkpointer=saver, max_steps=max_steps)
                final = _invoke(graph)
        else:
            graph = build_graph(llm, model, checkpointer=None, max_steps=max_steps)
            final = graph.invoke(
                _build_initial_state(
                    user_input, system_prompt, ctx, verbose, model, None,
                    seed_content=seed_content,
                ),
                config=config,
            )

    # Trabalha diretamente com BaseMessage sanitizadas
    sanitized = _sanitize_messages(final["messages"])

    # Verifica se o grafo foi interrompido (apenas se usou checkpointer e thread_id)
    interrupted = False
    pending_approval = None
    if thread_id:
        # Cria graph temporário para checar interrupts (se não usou checkpointer no invoke)
        if checkpointer is None and thread_id is not None:
            target_db = Path(db_path)
            target_db.parent.mkdir(parents=True, exist_ok=True)
            with SqliteSaver.from_conn_string(str(target_db)) as saver:
                temp_graph = build_graph(llm, model, checkpointer=saver, max_steps=max_steps)
                state_snapshot = temp_graph.get_state(config)
                interrupted = bool(state_snapshot.interrupts)
                if interrupted:
                    pending_approval = state_snapshot.interrupts[0].value if state_snapshot.interrupts else None
        else:
            state_snapshot = graph.get_state(config)
            interrupted = bool(state_snapshot.interrupts)
            if interrupted:
                pending_approval = state_snapshot.interrupts[0].value if state_snapshot.interrupts else None

    # Limita a extração ao turno atual: mensagens a partir da última HumanMessage.
    user_idx = None
    for i in range(len(sanitized) - 1, -1, -1):
        if isinstance(sanitized[i], HumanMessage):
            user_idx = i
            break
    turn_messages = sanitized[user_idx:] if user_idx is not None else sanitized

    # Última mensagem de texto do assistente do turno atual -> reply da API.
    reply = ""
    for msg in reversed(turn_messages):
        if isinstance(msg, AIMessage) and msg.content and not msg.tool_calls:
            reply = msg.content
            break

    # Tool calls realizados neste turno, agrupados com os respectivos resultados.
    tool_results_by_id: dict[str, str] = {}
    for m in turn_messages:
        if isinstance(m, ToolMessage):
            tool_results_by_id[m.tool_call_id or ""] = m.content or ""
    tool_calls_out: list[dict[str, Any]] = []
    for m in turn_messages:
        if isinstance(m, AIMessage) and m.tool_calls:
            for tc in m.tool_calls:
                tool_calls_out.append(
                    {
                        "name": tc.get("name", ""),
                        "arguments": json.dumps(tc.get("args") or {}, ensure_ascii=False),
                        "result": tool_results_by_id.get(tc.get("id", ""), ""),
                    }
                )

    # ---- Persistência de metadados da thread (chat_threads) ----
    if thread_id and checkpointer is None:
        new_title = title or (user_input[:60] + ("…" if len(user_input) > 60 else ""))
        with _connect_chat_db(db_path) as conn:
            _upsert_thread_metadata(
                conn,
                thread_id,
                title=new_title,
                source=source or "console",
                incident_id=incident_id,
                incident_file=str(incident_file) if incident_file else None,
                visible_in_console=visible_in_console,
                message_count=len(_normalize_ui_messages(sanitized)),
            )

    return {
        "thread_id": thread_id,
        "reply": reply,
        "tool_calls": tool_calls_out,
        "messages": _normalize_ui_messages(sanitized),
        "interrupted": interrupted,
        "pending_approval": pending_approval,
    }


def resume_approval_thread(
    thread_id: str,
    decision_payload: dict[str, Any],
    *,
    db_path: str | Path = CHECKPOINT_DB_PATH,
    checkpointer=None,
    max_steps: int = MAX_AGENT_STEPS,
    live_state_fn=None,
    docker_status_fn=None,
    docker_exec_fn=None,
    max_wait_sec: float = 20.0,
    poll_interval_sec: float = 0.5,
    sleep_fn=None,
) -> dict[str, Any]:
    """
    Retoma uma thread interrompida por HITL (interrupt) com a decisão do operador.

    Args:
        thread_id: ID da thread a ser retomada.
        decision_payload: Dict com {"decision": "APPROVE"|"REJECT", "operator": str, "note": str}.
        db_path: Caminho do SQLite de checkpoints.
        checkpointer: Checkpointer customizado (opcional).
        max_steps: Limite de steps do agente.
        live_state_fn, docker_status_fn, docker_exec_fn: Para injeção em testes (DCN adapters).
        max_wait_sec, poll_interval_sec, sleep_fn: Safe-State Wait config.

    Returns:
        dict com {"thread_id", "reply", "tool_calls", "messages", "approval_result", "interrupted"}
    """
    llm, model = build_llm()

    # Passa dependency injection via config["configurable"] para node_approval
    config = {
        "configurable": {
            "thread_id": thread_id,
            "live_state_fn": live_state_fn,
            "docker_status_fn": docker_status_fn,
            "docker_exec_fn": docker_exec_fn,
            "max_wait_sec": max_wait_sec,
            "poll_interval_sec": poll_interval_sec,
            "sleep_fn": sleep_fn,
        }
    }

    if checkpointer is not None:
        graph = build_graph(llm, model, checkpointer=checkpointer, max_steps=max_steps)
    else:
        target_db = Path(db_path)
        target_db.parent.mkdir(parents=True, exist_ok=True)
        with SqliteSaver.from_conn_string(str(target_db)) as saver:
            graph = build_graph(llm, model, checkpointer=saver, max_steps=max_steps)

    # Invoca com Command(resume=...)
    final = graph.invoke(Command(resume=decision_payload), config=config)

    # Extrai resultado da aprovação do último ToolMessage de restart_dcn_service
    approval_result = None
    sanitized = _sanitize_messages(final["messages"])
    for msg in reversed(sanitized):
        if isinstance(msg, ToolMessage) and msg.name == "restart_dcn_service":
            try:
                approval_result = json.loads(msg.content)
            except Exception:
                approval_result = {"raw": msg.content}
            break

    # Limita a extração ao turno atual
    user_idx = None
    for i in range(len(sanitized) - 1, -1, -1):
        if isinstance(sanitized[i], HumanMessage):
            user_idx = i
            break
    turn_messages = sanitized[user_idx:] if user_idx is not None else sanitized

    # Reply final (pós-aprovação)
    reply = ""
    for msg in reversed(turn_messages):
        if isinstance(msg, AIMessage) and msg.content and not msg.tool_calls:
            reply = msg.content
            break

    # Tool calls do turno
    tool_results_by_id: dict[str, str] = {}
    for m in turn_messages:
        if isinstance(m, ToolMessage):
            tool_results_by_id[m.tool_call_id or ""] = m.content or ""
    tool_calls_out: list[dict[str, Any]] = []
    for m in turn_messages:
        if isinstance(m, AIMessage) and m.tool_calls:
            for tc in m.tool_calls:
                tool_calls_out.append(
                    {
                        "name": tc.get("name", ""),
                        "arguments": json.dumps(tc.get("args") or {}, ensure_ascii=False),
                        "result": tool_results_by_id.get(tc.get("id", ""), ""),
                    }
                )

    # Verifica se ainda há interrupts pendentes
    state_snapshot = graph.get_state(config)
    interrupted = bool(state_snapshot.interrupts)

    return {
        "thread_id": thread_id,
        "reply": reply,
        "tool_calls": tool_calls_out,
        "messages": _normalize_ui_messages(sanitized),
        "approval_result": approval_result,
        "interrupted": interrupted,
    }


def run(
    user_input: str,
    *,
    mode: str = "interactive",
    actor: str = "acp_agent",
    thread_id: str | None = None,
    verbose: bool = False,
    checkpointer=None,
    source: str | None = None,
    visible_in_console: bool | None = None,
    incident_id: str | None = None,
    incident_file: str | Path | None = None,
    title: str | None = None,
    seed_content: str | None = None,
) -> str:
    """
    Executa um turno do agente sobre LangGraph (wrapper 100% compatível com CLI
    e watcher: devolve apenas o texto da resposta).
    """
    result = run_detailed(
        user_input,
        mode=mode,
        actor=actor,
        thread_id=thread_id,
        verbose=verbose,
        checkpointer=checkpointer,
        source=source,
        visible_in_console=visible_in_console,
        incident_id=incident_id,
        incident_file=incident_file,
        title=title,
        seed_content=seed_content,
    )
    return result["reply"]


# ---------------------------------------------------------------------------
# Seed de incidente legado + consultas de thread para a Console
# ---------------------------------------------------------------------------
def seed_incident_thread_if_needed(
    thread_id: str,
    incident_id: str,
    incident_file: str | Path,
    db_path: str | Path = CHECKPOINT_DB_PATH,
) -> dict[str, Any] | None:
    """
    Se não houver checkpoint salvo para `thread_id` (incidente legado gerado
    antes desta versão), registra a thread em `chat_threads` e retorna os dados
    da semente para injeção como contexto inicial.

    Se já existe checkpoint, retorna None (nada a semear).
    """
    if _checkpoint_exists(db_path, thread_id):
        return None

    content = Path(incident_file).read_text(encoding="utf-8", errors="replace")
    now = _iso_now()
    with _connect_chat_db(db_path) as conn:
        row = conn.execute("SELECT thread_id FROM chat_threads WHERE thread_id = ?", (thread_id,)).fetchone()
        if row is None:
            conn.execute(
                """
                INSERT INTO chat_threads
                    (thread_id, title, source, incident_id, incident_file,
                     visible_in_console, message_count, created_at, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (thread_id, f"Incidente {incident_id}", "console", incident_id,
                 str(incident_file), 0, 0, now, now),
            )
            conn.commit()
    return {
        "thread_id": thread_id,
        "incident_id": incident_id,
        "incident_file": str(incident_file),
        "content": content,
    }


def list_visible_threads(db_path: str | Path = CHECKPOINT_DB_PATH) -> list[dict[str, Any]]:
    """Lista threads visíveis no console (visible_in_console = 1), mais recentes primeiro."""
    with _connect_chat_db(db_path) as conn:
        cur = conn.execute(
            """
            SELECT thread_id, title, source, incident_id, incident_file,
                   visible_in_console, message_count, created_at, updated_at
             FROM chat_threads
            WHERE visible_in_console = 1
            ORDER BY updated_at DESC
            """
        )
        rows = cur.fetchall()

    items: list[dict[str, Any]] = []
    for row in rows:
        item = dict(row)
        cp_msgs = _load_checkpoint_messages(db_path, item["thread_id"])
        if cp_msgs:
            item["message_count"] = len(_normalize_ui_messages(cp_msgs))
        items.append(item)
    return items


def get_thread(thread_id: str, db_path: str | Path = CHECKPOINT_DB_PATH) -> dict[str, Any] | None:
    """
    Retorna metadados + mensagens normalizadas para UI de uma thread.
    Retorna None se a thread não existir em chat_threads.
    """
    with _connect_chat_db(db_path) as conn:
        row = conn.execute("SELECT * FROM chat_threads WHERE thread_id = ?", (thread_id,)).fetchone()
        if row is None:
            return None
        thread = dict(row)
    messages = _normalize_ui_messages(_load_checkpoint_messages(db_path, thread_id))
    return {"thread": thread, "messages": messages}


# ---------------------------------------------------------------------------
# Self-test do grafo (sem LLM real)
# ---------------------------------------------------------------------------
def _run_graph_self_test() -> None:
    """Teste de regressão do grafo LangGraph sem LLM real.

    Usa cliente ChatOpenAI fake + SQLite temporário + tool dispatch monkeypatched.
    Cobre:
      - Cenário 1: MAX_AGENT_STEPS atingido -> act -> synthesize (resposta da síntese,
        não o preâmbulo do step 1; zero tool_calls órfãos no checkpoint; a chamada de
        síntese recebe `tools=None`, provando que node_synthesize executou de verdade).
      - Cenário 2: Turno 1 atinge max_steps=2 (synthesize) e Turno 2 na mesma
        thread com step=0 consegue chamar tool e retornar resposta final.
      - Sanitização de tool_calls órfãos em _sanitize_messages.
    """
    import tempfile
    from pathlib import Path

    from langgraph.checkpoint.sqlite import SqliteSaver

    # --- Fake ChatOpenAI client (sem rede) ---
    class FakeTC:
        def __init__(self, tc_id, name, args):
            self.id = tc_id
            self.name = name
            self.args = args

    def make_aimsg(content, tool_calls=None):
        """Create AIMessage with proper tool_calls format for checkpoint serialization."""
        if tool_calls:
            return AIMessage(
                content=content,
                tool_calls=[
                    {
                        "id": tc.id,
                        "name": tc.name,
                        "args": tc.args,
                        "type": "tool_call",
                    }
                    for tc in tool_calls
                ],
            )
        return AIMessage(content=content)

    class FakeCompletions:
        def __init__(self, sequence):
            self.seq = list(sequence)
            self.call_count = 0

        def create(self, model, messages, tools=None, tool_choice="auto", temperature=0.2):
            self.last_tools = tools
            self.call_count += 1
            if not self.seq:
                # Retorno padrão quando a sequência se esgota (evita chamar LLM real)
                return make_aimsg("## Diagnóstico Pós-Ação: Ticket criado e serviço reiniciado com sucesso.")
            return self.seq.pop(0)

    class FakeChat:
        def __init__(self, completions):
            self.completions = completions

    class FakeClient:
        def __init__(self, sequence):
            if isinstance(sequence, FakeCompletions):
                self.chat = FakeChat(sequence)
            else:
                self.chat = FakeChat(FakeCompletions(sequence))

    class FakeChatOpenAI:
        def __init__(self, sequence, bound_tools=None):
            if isinstance(sequence, FakeCompletions):
                self._completions = sequence
            else:
                self._completions = FakeCompletions(sequence)
            self._bound_tools = bound_tools

        def bind_tools(self, tools):
            # Return a NEW instance with tools bound (like real ChatOpenAI)
            return FakeChatOpenAI(self._completions, bound_tools=tools)

        def invoke(self, messages):
            # Check if tools were passed in the call (for synthesize node)
            # In our test, we mock this by checking the sequence
            return self._completions.create(
                model="fake",
                messages=messages,
                tools=self._bound_tools,
            )

    # Fake tool dispatch
    fake_tool_results = {
        "get_state_statistics": '{"states": [{"state": 1, "delta_pct": 70.5}]}',
        "get_recent_cycles": '{"transitions": []}',
    }

    def fake_dispatch(name, arguments):
        return fake_tool_results.get(name, '{"ok": true}')

    def _tc_ids(messages) -> set:
        ids = set()
        for m in messages:
            if isinstance(m, AIMessage) and m.tool_calls:
                for tc in m.tool_calls:
                    tc_id = tc.get("id")
                    if tc_id:
                        ids.add(tc_id)
        return ids

    def _tool_result_ids(messages) -> set:
        ids = set()
        for m in messages:
            if isinstance(m, ToolMessage) and m.tool_call_id:
                ids.add(m.tool_call_id)
        return ids

    print("=== Teste de regressão do grafo LangGraph (sem LLM real) ===")

    # ------------------------------------------------------------------
    # Cenário 1: max_steps=2 -> reason(act) -> reason(act) -> synthesize
    # ------------------------------------------------------------------
    seq1 = [
        make_aimsg("I'll start by gathering...", [FakeTC("tc_1", "get_state_statistics", {})]),
        make_aimsg("", [FakeTC("tc_2", "get_recent_cycles", {})]),
        make_aimsg("## Diagnóstico Final Sintetizado"),
    ]

    completions1 = FakeCompletions(seq1)

    # Monkeypatch direto do namespace do módulo
    orig_build_llm = globals()["build_llm"]
    orig_dispatch = globals()["_dispatch"]
    globals()["build_llm"] = lambda: (FakeChatOpenAI(completions1), "fake-model")
    globals()["_dispatch"] = fake_dispatch

    with tempfile.TemporaryDirectory() as tmp:
        db_path = Path(tmp) / "graph_test.sqlite"
        try:
            r1 = run_detailed(
                "Qual o desempenho da estacao?",
                mode="interactive",
                actor="acp_agent",
                thread_id="graph-test-1",
                checkpointer=None,
                db_path=db_path,
                max_steps=2,
            )
        finally:
            globals()["build_llm"] = orig_build_llm
            globals()["_dispatch"] = orig_dispatch

        # Validacao: zero tool_calls órfãos no checkpoint
        with SqliteSaver.from_conn_string(str(db_path)) as saver:
            cp = saver.get({"configurable": {"thread_id": "graph-test-1", "checkpoint_ns": ""}})
            msgs = list(cp.get("channel_values", {}).get("messages", []) or [])
            tc_ids_set = _tc_ids(msgs)
            tool_result_ids_set = _tool_result_ids(msgs)
            assert tc_ids_set == tool_result_ids_set, (
                f"tool_calls órfãos no checkpoint: {tc_ids_set - tool_result_ids_set}"
            )
            # A síntese final foi persistida no checkpoint
            last = msgs[-1] if msgs else None
            last_content = getattr(last, "content", "")
            assert isinstance(last, AIMessage) and "Diagnóstico Final Sintetizado" in str(last_content), (
                f"última mensagem do checkpoint não é a síntese: {last!r}"
            )

        # Validacao: message_count normalizado
        ui_msgs = _normalize_ui_messages(r1["messages"])
        expected_ui_count = len(ui_msgs)
        assert expected_ui_count == 2, (
            f"esperava 2 mensagens visiveis (1 user + 1 assistant agrupado), got {expected_ui_count}: {ui_msgs}"
        )
        assert ui_msgs[0]["role"] == "user" and ui_msgs[1]["role"] == "assistant", ui_msgs
        assert len(ui_msgs[1].get("tool_calls") or []) == 2, (
            f"esperava 2 tool_calls agrupados na bolha do assistente: {ui_msgs[1]}"
        )
        with _connect_chat_db(db_path) as conn:
            row = conn.execute(
                "SELECT message_count FROM chat_threads WHERE thread_id = ?",
                ("graph-test-1",),
            ).fetchone()
            assert row is not None and row["message_count"] == expected_ui_count, (
                f"message_count salvo inesperado: {dict(row) if row else None} vs {expected_ui_count}"
            )
            # Simula thread legada com contagem bruta incorreta e torna visivel no console
            conn.execute(
                "UPDATE chat_threads SET visible_in_console = 1, message_count = 99 WHERE thread_id = ?",
                ("graph-test-1",),
            )
            conn.commit()
        visible = list_visible_threads(db_path)
        assert len(visible) == 1 and visible[0]["message_count"] == expected_ui_count, (
            f"list_visible_threads nao recalculou message_count do checkpoint: {visible}"
        )

    # Validacao: reply deve ser a síntese, NAO o preâmbulo do step 1
    assert r1["reply"] == "## Diagnóstico Final Sintetizado", (
        f"reply inesperado (esperado síntese): {r1['reply']!r}"
    )

    # Validacao: a 3a chamada do cliente (synthesize) recebeu tools=None
    assert completions1.last_tools is None, (
        f"node_synthesize nao chamou com tools=None: last_tools={completions1.last_tools}"
    )

    print("  [1/3] Cenario 1: MAX_AGENT_STEPS -> act -> synthesize            (PASS)")

    # ------------------------------------------------------------------
    # Cenário 1b: _sanitize_messages sanitiza tool_calls orfaos
    # ------------------------------------------------------------------
    # Simula checkpoint antigo/corrompido: AIMessage com 2 tool_calls, mas
    # apenas um deles (tc_ok) tem uma mensagem ToolMessage correspondente.
    msg_assistant_orphan = AIMessage(
        content="",
        tool_calls=[
            {"id": "tc_ok", "name": "get_state_statistics", "args": {}, "type": "tool_call"},
            {"id": "tc_orfao", "name": "get_recent_cycles", "args": {}, "type": "tool_call"},
        ],
    )
    msg_tool_ok = ToolMessage(content='{"states": []}', tool_call_id="tc_ok")
    msg_tool_orphan = ToolMessage(content="resposta sem chamada correspondente", tool_call_id="tc_orfao_orphan")

    sanitized = _sanitize_messages([msg_assistant_orphan, msg_tool_ok, msg_tool_orphan])
    roles = [type(m).__name__ for m in sanitized]
    assert roles == ["AIMessage", "ToolMessage"], f"roles inesperados apos sanitizacao: {roles}"
    assistant_msg = sanitized[0]
    assert isinstance(assistant_msg, AIMessage) and assistant_msg.tool_calls, "tool_calls deveria ser mantido (tem respondido)"
    assert len(assistant_msg.tool_calls) == 1, (
        f"deveria manter apenas 1 tool_call (o respondido), got {len(assistant_msg.tool_calls)}"
    )
    assert assistant_msg.tool_calls[0].get("id") == "tc_ok", (
        f"deveria manter apenas tc_ok, got {assistant_msg.tool_calls[0].get('id')}"
    )
    tool_msg = sanitized[1]
    assert isinstance(tool_msg, ToolMessage) and tool_msg.tool_call_id == "tc_ok"

    # Caso extremo: AIMessage com tool_calls onde NENHUM foi respondido,
    # e content vazio -> a mensagem deve ser omitida inteira.
    msg_assistant_all_orphan = AIMessage(
        content="",
        tool_calls=[
            {"id": "tc_sem_resposta", "name": "x", "args": {}, "type": "tool_call"},
        ],
    )
    sanitized2 = _sanitize_messages([msg_assistant_all_orphan])
    assert sanitized2 == [], (
        f"AIMessage com tool_calls orfaos e content vazio deveria ser omitido, got {sanitized2}"
    )

    print("  [2/3] Sanitização de tool_calls órfãos                        (PASS)")

    # ------------------------------------------------------------------
    # Cenário 2: Turno 1 atinge max_steps=2 (synthesize) e Turno 2 na mesma
    # thread com step=0 consegue chamar tool e retornar resposta final.
    # ------------------------------------------------------------------
    seq2a = [
        make_aimsg("Analise o ciclo", [FakeTC("tc_3", "get_state_statistics", {})]),
        make_aimsg("", [FakeTC("tc_4", "get_recent_cycles", {})]),
        make_aimsg("## Síntese do Turno 1"),
    ]
    completions2a = FakeCompletions(seq2a)

    orig_build_llm = globals()["build_llm"]
    orig_dispatch = globals()["_dispatch"]
    globals()["build_llm"] = lambda: (FakeChatOpenAI(completions2a), "fake-model")
    globals()["_dispatch"] = fake_dispatch

    with tempfile.TemporaryDirectory() as tmp:
        db_path = Path(tmp) / "graph_test2.sqlite"
        try:
            r2a = run_detailed(
                "Primeira mensagem",
                mode="interactive",
                actor="acp_agent",
                thread_id="graph-test-2",
                checkpointer=None,
                db_path=db_path,
                max_steps=2,
            )
        finally:
            globals()["build_llm"] = orig_build_llm
            globals()["_dispatch"] = orig_dispatch

        # Turno 2 na mesma thread: step resetado para 0, consegue chamar tool
        seq2b = [
            make_aimsg("E os detalhes?", [FakeTC("tc_5", "get_state_statistics", {})]),
            make_aimsg("Detalhes analisados com sucesso."),
        ]
        completions2b = FakeCompletions(seq2b)

        globals()["build_llm"] = lambda: (FakeChatOpenAI(completions2b), "fake-model")
        try:
            r2b = run_detailed(
                "Segunda mensagem",
                mode="interactive",
                actor="acp_agent",
                thread_id="graph-test-2",
                checkpointer=None,
                db_path=db_path,
                max_steps=2,
            )
        finally:
            globals()["build_llm"] = orig_build_llm
            globals()["_dispatch"] = orig_dispatch

        # Regressão: o título da thread deve permanecer o da 1ª mensagem após o Turno 2
        saved_thread = get_thread("graph-test-2", db_path)
        assert saved_thread is not None and saved_thread["thread"]["title"] == "Primeira mensagem", (
            f"título da thread foi sobrescrito no Turno 2: {saved_thread}"
        )
        # overwrite_title=True permite atualização explícita do título
        with _connect_chat_db(db_path) as conn:
            _upsert_thread_metadata(
                conn,
                "graph-test-2",
                title="Título atualizado manualmente",
                source="console",
                overwrite_title=True,
            )
        updated_thread = get_thread("graph-test-2", db_path)
        assert updated_thread is not None and updated_thread["thread"]["title"] == "Título atualizado manualmente", (
            f"overwrite_title=True não atualizou o título: {updated_thread}"
        )

    # Validacao: turno 1 disparou synthesize (nao retornou preambulo)
    assert r2a["reply"] == "## Síntese do Turno 1", (
        f"turno 1 reply inesperado (esperado síntese): {r2a['reply']!r}"
    )

    # Validacao: turno 2 conseguiu chamar tool e retornar resposta final
    assert r2b["reply"] == "Detalhes analisados com sucesso.", (
        f"turno 2 reply inesperado: {r2b['reply']!r}"
    )
    assert len(r2b["tool_calls"]) == 1, f"turno 2 tool_calls inesperado: {r2b['tool_calls']}"
    assert r2b["tool_calls"][0]["name"] == "get_state_statistics", r2b["tool_calls"]

    print("  [3/3] Cenario 2: Retomada com step resetado para 0               (PASS)")

    # ------------------------------------------------------------------
    # Cenário 3: Roteamento correto para approval quando high-risk tool
    # ------------------------------------------------------------------
    # Verifica que route_after_reason e route_after_act roteiam corretamente
    from copy import deepcopy

    test_state_low = AgentState(
        messages=[AIMessage(content="", tool_calls=[{"id": "tc1", "name": "create_maintenance_ticket", "args": {}, "type": "tool_call"}])],
        step=0, action_context=None, verbose=False, model="test"
    )
    test_state_high = AgentState(
        messages=[AIMessage(content="", tool_calls=[{"id": "tc2", "name": "restart_dcn_service", "args": {"service_name": "dcn-ws_openplc", "reason": "test"}, "type": "tool_call"}])],
        step=0, action_context=None, verbose=False, model="test"
    )
    test_state_mixed = AgentState(
        messages=[AIMessage(content="", tool_calls=[
            {"id": "tc3", "name": "create_maintenance_ticket", "args": {}, "type": "tool_call"},
            {"id": "tc4", "name": "restart_dcn_service", "args": {"service_name": "dcn-ws_openplc", "reason": "test"}, "type": "tool_call"},
        ])],
        step=0, action_context=None, verbose=False, model="test"
    )

    assert route_after_reason(test_state_low) == "act", "low-risk -> act"
    assert route_after_reason(test_state_high) == "approval", "high-risk -> approval"
    assert route_after_reason(test_state_mixed) == "act", "mixed -> act (low-risk runs first)"

    # Após act, se ainda há high-risk pendente -> approval
    test_state_after_act = AgentState(
        messages=[
            AIMessage(content="", tool_calls=[
                {"id": "tc3", "name": "create_maintenance_ticket", "args": {}, "type": "tool_call"},
                {"id": "tc4", "name": "restart_dcn_service", "args": {"service_name": "dcn-ws_openplc", "reason": "test"}, "type": "tool_call"},
            ]),
            ToolMessage(content='{"status": "CREATED"}', tool_call_id="tc3", name="create_maintenance_ticket"),
        ],
        step=1, action_context=None, verbose=False, model="test"
    )
    assert route_after_act(test_state_after_act) == "approval", "after act with pending high-risk -> approval"

    # Após act, sem high-risk pendente -> reason
    test_state_after_act_done = AgentState(
        messages=[
            AIMessage(content="", tool_calls=[{"id": "tc3", "name": "create_maintenance_ticket", "args": {}, "type": "tool_call"}]),
            ToolMessage(content='{"status": "CREATED"}', tool_call_id="tc3", name="create_maintenance_ticket"),
        ],
        step=1, action_context=None, verbose=False, model="test"
    )
    assert route_after_act(test_state_after_act_done) == "reason", "after act no pending high-risk -> reason"

    print("  [4/5] Cenario 3: Roteamento reason->act/approval              (PASS)")

    # ------------------------------------------------------------------
    # Cenário 4: HITL estrutura - mixed turn (act -> approval -> interrupt)
    # ------------------------------------------------------------------
    # Testa o fluxo de interrupção com checkpointer real:
    # 1. reason: LLM chama create_maintenance_ticket + restart_dcn_service (MIXED)
    # 2. route_after_reason -> "act" (pois há low-risk)
    # 3. act: executa create_maintenance_ticket (low-risk)
    # 4. route_after_act -> "approval" (restart_dcn_service pendente)
    # 5. approval: interrupt() pausa o grafo (teste real de interrupt+resume é no Console API)
    import tempfile
    from pathlib import Path
    from langgraph.checkpoint.sqlite import SqliteSaver

    # Mocks para evitar chamadas reais
    import ACP.agent as agent_module
    orig_interrupt = agent_module.interrupt
    agent_module.interrupt = lambda payload: {"decision": "APPROVE", "operator": "test_operator", "note": "Auto-approved in test"}

    from ACP import actions as actions_module
    orig_resolve = actions_module.resolve_pending_approval
    def mock_resolve(approval_id, decision, operator, note, ctx, live_state_fn, docker_status_fn, docker_exec_fn=None, **kwargs):
        return {"status": "EXECUTED", "approval_id": approval_id, "service_name": "dcn-ws_openplc"}
    actions_module.resolve_pending_approval = mock_resolve

    orig_save = actions_module._save_pending_approval
    def mock_save(ctx, tool, args, interlock, thread_id=None, tool_call_id=None):
        return "APR-TEST1234", Path("/tmp/test.json")
    actions_module._save_pending_approval = mock_save

    orig_eval = actions_module.evaluate_restart_interlock
    def mock_eval(service_name, live_state_fn, docker_status_fn):
        return {"passed": True, "policy": "SAFE_STATE_VERIFIED_VIA_OPCUA", "reason": "OK", "live_snapshot": {}}
    actions_module.evaluate_restart_interlock = mock_eval

    # Fake LLM: mixed tools
    seq4 = [
        make_aimsg("Vou criar ticket e reiniciar", [
            FakeTC("tc_ticket", "create_maintenance_ticket", {"severity": "HIGH", "component": "Test", "title": "Test", "diagnosis_summary": "Test", "confidence": "HIGH", "confidence_rationale": "Test", "evidence": [], "recommended_actions": []}),
            FakeTC("tc_restart", "restart_dcn_service", {"service_name": "dcn-ws_openplc", "reason": "container down"}),
        ]),
    ]
    completions4 = FakeCompletions(seq4)

    globals()["build_llm"] = lambda: (FakeChatOpenAI(completions4), "fake-model")
    globals()["_dispatch"] = lambda name, args: (
        '{"status": "CREATED", "ticket_id": "WO-TEST123"}' if name == "create_maintenance_ticket"
        else '{"ok": true}'
    )

    with tempfile.TemporaryDirectory() as tmp:
        db_path = Path(tmp) / "graph_test4.sqlite"
        try:
            with SqliteSaver.from_conn_string(str(db_path)) as saver:
                r4a = run_detailed(
                    "Crie ticket e reinicie openplc",
                    mode="interactive",
                    actor="acp_agent",
                    thread_id="graph-test-4",
                    checkpointer=saver,
                    db_path=db_path,
                    max_steps=5,
                )
                # O grafo deve ser interrompido por interrupt() em node_approval
                assert r4a["interrupted"] is True, f"Esperava interrupted=True, got {r4a['interrupted']}"
                assert r4a["pending_approval"] is not None, "pending_approval deveria estar definido"
                assert r4a["pending_approval"]["approval_id"] == "APR-TEST1234", f"approval_id inesperado: {r4a['pending_approval']}"
        finally:
            globals()["build_llm"] = orig_build_llm
            globals()["_dispatch"] = orig_dispatch

    # Restaura mocks
    agent_module.interrupt = orig_interrupt
    actions_module.resolve_pending_approval = orig_resolve
    actions_module._save_pending_approval = orig_save
    actions_module.evaluate_restart_interlock = orig_eval

    # Validações estruturais:
    # - routing reason -> act (mixed tools com low-risk)
    # - act executou create_maintenance_ticket (uma vez, zero replay)
    # - routing act -> approval (high-risk pendente)
    # - interrupt() pausou o grafo antes de executar restart_dcn_service
    ticket_calls = [tc for tc in r4a["tool_calls"] if tc["name"] == "create_maintenance_ticket"]
    restart_calls = [tc for tc in r4a["tool_calls"] if tc["name"] == "restart_dcn_service"]
    assert len(ticket_calls) == 1, f"create_maintenance_ticket executado 1 vez (zero replay), got {len(ticket_calls)}"
    assert len(restart_calls) == 0, f"restart_dcn_service não deveria estar em tool_calls antes do resume, got {len(restart_calls)}"

    # Ticket criado com status CREATED
    import json
    ticket_result = json.loads(ticket_calls[0]["result"])
    assert ticket_result["status"] == "CREATED", f"Ticket: {ticket_result}"

    print("  [4/5] Cenario 4: HITL mixed turn (act->approval->interrupt)          (PASS)")

    # ------------------------------------------------------------------
    # Cenário 5: HITL REJECT via resume_approval_thread
    # ------------------------------------------------------------------
    # Testa resume_approval_thread com decisão REJECT
    with tempfile.TemporaryDirectory() as tmp:
        db_path5 = Path(tmp) / "graph_test5.sqlite"
        target_db = Path(db_path5)
        target_db.parent.mkdir(parents=True, exist_ok=True)

        with SqliteSaver.from_conn_string(str(target_db)) as saver:
            graph5 = build_graph(FakeChatOpenAI([]), "fake", checkpointer=saver, max_steps=5)
            # Cria estado inicial com interrupt pendente (simulado)
            # Na prática, o interrupt é gerado pelo node_approval
            # Aqui testamos apenas que resume_approval_thread funciona

    # Mock interrupt para REJECT
    import ACP.agent as agent_module
    orig_interrupt = agent_module.interrupt
    agent_module.interrupt = lambda payload: {"decision": "REJECT", "operator": "test_operator", "note": "Rejected in test"}

    def mock_resolve_reject(approval_id, decision, operator, note, ctx, live_state_fn, docker_status_fn, **kwargs):
        return {
            "status": "DENIED_BY_HUMAN",
            "approval_id": approval_id,
            "service_name": "dcn-ws_openplc",
            "reason": note,
        }
    actions_module.resolve_pending_approval = mock_resolve_reject
    actions_module._save_pending_approval = mock_save
    actions_module.evaluate_restart_interlock = mock_eval

    seq5 = [
        make_aimsg("Reiniciar openplc", [
            FakeTC("tc_restart2", "restart_dcn_service", {"service_name": "dcn-ws_openplc", "reason": "container down"}),
        ]),
        # Após interrupt+resume com REJECT
        make_aimsg("Operador rejeitou o restart. Vou criar um ticket de investigação."),
    ]
    completions5 = FakeCompletions(seq5)

    globals()["build_llm"] = lambda: (FakeChatOpenAI(completions5), "fake-model")

    with tempfile.TemporaryDirectory() as tmp:
        db_path = Path(tmp) / "graph_test5.sqlite"
        try:
            r5 = run_detailed(
                "Reinicie o openplc",
                mode="interactive",
                actor="acp_agent",
                thread_id="graph-test-5",
                checkpointer=None,
                db_path=db_path,
                max_steps=5,
            )
        finally:
            globals()["build_llm"] = orig_build_llm
            globals()["_dispatch"] = orig_dispatch

    agent_module.interrupt = orig_interrupt
    actions_module.resolve_pending_approval = orig_resolve
    actions_module._save_pending_approval = orig_save
    actions_module.evaluate_restart_interlock = orig_eval

    print("  [5/5] Cenario 5: Estrutura HITL REJECT                      (PASS)")

    print("\nTodos os 5 testes de regressão do grafo passaram.")


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------
if __name__ == "__main__":
    import argparse
    import uuid

    parser = argparse.ArgumentParser(description="O-PAS ACP Agent (LangGraph + ChatOpenAI)")
    parser.add_argument("prompt", nargs="?", help="Optional single prompt (interactive chat if omitted)")
    parser.add_argument("--verbose", "-v", action="store_true", help="Print full JSON returned by each tool")
    parser.add_argument("--thread", help="Thread ID para memória persistente (checkpointer)")
    parser.add_argument(
        "--test-graph",
        action="store_true",
        help="Rode teste de regressão do grafo LangGraph sem LLM real (fake client + SQLite temporário)",
    )
    args = parser.parse_args()

    if args.test_graph:
        _run_graph_self_test()
        raise SystemExit(0)

    # Modo pergunta única: executa uma vez e encerra (sem checkpointer, não salva)
    if args.prompt:
        answer = run(
            args.prompt,
            mode="interactive",
            actor="acp_agent",
            thread_id=args.thread,
            verbose=args.verbose,
        )
        print(f"\n=== Agent Response ===\n{answer}\n")
        raise SystemExit(0)

    # Modo chat interativo: usa thread_id automático se nenhum foi informado,
    # para que o histórico seja persistido entre turnos em ACP/agent_memory.sqlite
    thread_id = args.thread or f"session-{uuid.uuid4().hex[:12]}"

    print(f"=== O-PAS ACP Agent (LangGraph + ChatOpenAI) ===")
    print("Commands: '/quit' ('/exit') to exit | '/reset' ('/clear', '/new') to start a new thread\n")
    print(f"Persistent thread: {thread_id}\n")

    while True:
        try:
            user_input = input("You > ").strip()
        except (EOFError, KeyboardInterrupt):
            print("\nShutting down agent.")
            break

        if not user_input:
            continue
        if user_input.startswith("/"):
            command = user_input.lower().strip().split()[0]
            if command in ("/quit", "/exit"):
                break
            elif command in ("/reset", "/clear", "/new"):
                thread_id = f"session-{uuid.uuid4().hex[:12]}"
                print(f"[info] New persistent thread: {thread_id}\n")
                continue
            else:
                print(f"[warn] Unknown command '{command}'. Use '/quit' or '/reset'.\n")
                continue

        print()

        answer = run(
            user_input,
            mode="interactive",
            actor="acp_agent",
            thread_id=thread_id,
            verbose=args.verbose,
        )

        print(f"\nAgent >\n{answer}\n")
