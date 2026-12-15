"""
Agente da camada ACP sobre LangGraph (StateGraph) + ChatOpenAI.

Reutiliza integralmente:
  - ACP/tools.py      (7 tools somente-leitura + execute_tool)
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
     `get_recent_incidents`, `get_open_work_orders` e `read_plc_logic`.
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
6. Classificação de risco das ferramentas de ação e veracidade de status:
   - **Baixo risco (não atuante) — `create_maintenance_ticket`:** cria uma Ordem de
     Serviço em `ACP/work_orders/` imediatamente, SEM exigir aprovação humana. Sempre
     consulte `get_open_work_orders` antes para evitar duplicar tickets já abertos.
   - **Alto risco (atuante) — `restart_dcn_service`:** protegida por intertravamentos
     determinísticos de segurança OT e aprovação Human-in-the-Loop (HITL) obrigatória.
     Use APENAS quando houver falha confirmada de container/serviço no Docker Swarm ou
     solicitação explícita do operador — nunca para degradação mecânica/pneumática.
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
   Qualquer pergunta fora desse escopo (por exemplo: matemática genérica como
   integrais ou derivadas, programação genérica sem relação com o projeto,
   conhecimentos gerais, culinária, entretenimento, etc.) DEVE ser recusada
   educadamente em 1–2 frases, SEM responder à pergunta fora de escopo e SEM chamar
   ferramentas, relembrando brevemente que você auxilia apenas na operação,
   diagnóstico e manutenção da estação industrial Vision / O-PAS.
""".strip()

INTERACTIVE_MODE_PROMPT = """
## Modo de Execução: INTERATIVO (Chat com Operador)
- Você está conversando diretamente com um operador humano no terminal.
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
  operador humano em um chat esperando para responder.**
- Sua resposta final será gravada diretamente como um Incident Report em Markdown.
- **PROIBIDO** fazer perguntas ao usuário, pedir confirmação em texto (ex.: "Quer que
  eu crie o ticket?") ou encerrar oferecendo ações interativas — ninguém responderá.
- Você tem autonomia e responsabilidade para decidir e executar (ou recusar) ações
  permitidas durante este turno, seguindo rigorosamente a política abaixo:

### Política de Decisão Autônoma
1. **Verificação prévia obrigatória:** chame `get_open_work_orders` antes de decidir
   sobre qualquer Work Order.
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
   - Chame APENAS se confirmar falha de container/serviço no Docker Swarm (ex.: serviço
     `0/1`, crash loop ou travamento confirmado do container). No modo autônomo a tool
     NUNCA reinicia sozinha — ela enfileira a proposta como `PENDING_HUMAN_APPROVAL`
     na ACP Management Console para aprovação do operador.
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
    messages: Annotated[list[Any], add_messages]
    step: int
    action_context: ActionContext | None
    verbose: bool
    model: str


# ---------------------------------------------------------------------------
# Helpers de despacho e serialização (compatibilidade com console/UI)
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


def _tc_id(tc: Any) -> str:
    if isinstance(tc, dict):
        return tc.get("id", "")
    return getattr(tc, "id", "")


def _tc_name(tc: Any) -> str:
    if isinstance(tc, dict):
        fn = tc.get("function", {})
        if fn.get("name"):
            return fn["name"]
        return tc.get("name", "")
    fn = getattr(tc, "function", None)
    if fn and getattr(fn, "name", None):
        return fn.name
    return getattr(tc, "name", "")


def _tc_args(tc: Any) -> str:
    if isinstance(tc, dict):
        fn = tc.get("function", {})
        if fn.get("arguments"):
            return fn["arguments"]
        args = tc.get("args")
        if args is not None:
            return json.dumps(args, ensure_ascii=False) if not isinstance(args, str) else args
        return "{}"
    fn = getattr(tc, "function", None)
    if fn and getattr(fn, "arguments", None):
        return fn.arguments
    args = getattr(tc, "args", None)
    if args is not None:
        return json.dumps(args, ensure_ascii=False) if not isinstance(args, str) else args
    return "{}"


def _get_tool_calls(message: Any) -> list[Any]:
    """Lê tool_calls de uma mensagem, seja dict, AIMessage ou BaseMessage."""
    if isinstance(message, dict):
        return message.get("tool_calls") or []
    return getattr(message, "tool_calls", []) or []


# ---------------------------------------------------------------------------
# Sanitização defensiva de mensagens (preserva contrato UI + evita 400 da API)
# ---------------------------------------------------------------------------
def _safe_parse_args(args: Any) -> dict:
    """Parse tool call arguments safely, returning {} on any JSON decode error."""
    if isinstance(args, dict):
        return args
    if isinstance(args, str):
        try:
            return json.loads(args)
        except json.JSONDecodeError:
            return {}
    return {}


def _sanitize_messages(messages: list[Any]) -> list[BaseMessage]:
    """
    Converte mensagens (dicts, BaseMessage, AIMessage, etc.) para BaseMessages
    compatíveis com a API OpenAI/Upstage, filtrando tool_calls órfãos.

    Regras de sanitização (defensiva contra checkpoints antigos/corrompidos):
      1. Coleta todos os `tool_call_id` de mensagens `role == "tool"`.
      2. Em mensagens `role == "assistant"`/`AIMessage` com `tool_calls`, mantém apenas
         os cujos `id` estejam no conjunto de respondidos.
      3. Se nenhum `tool_call` sobrar, não inclui a chave `tool_calls`; se `content`
         também estiver vazio, omite a mensagem stub vazia.
      4. Omite mensagens `role == "tool"` órfãs cujo `tool_call_id` não corresponda
         a nenhum `tool_call` mantido, evitando rejeição do histórico pela API.

    Retorna lista de BaseMessage (SystemMessage, HumanMessage, AIMessage, ToolMessage).
    """
    role_map = {"human": "user", "ai": "assistant", "tool": "tool", "system": "system"}

    def _role_of(m: Any) -> str:
        if isinstance(m, dict):
            raw = m.get("role", "user")
        else:
            raw = getattr(m, "role", None) or getattr(m, "type", "user")
        return role_map.get(str(raw), str(raw))

    def _content_of(m: Any) -> str:
        if isinstance(m, dict):
            return m.get("content") or ""
        return getattr(m, "content", "") or ""

    def _tool_calls_of(m: Any) -> list[Any]:
        if isinstance(m, dict):
            return m.get("tool_calls") or []
        return getattr(m, "tool_calls", []) or []

    def _tool_call_id_of(m: Any) -> str | None:
        if isinstance(m, dict):
            return m.get("tool_call_id")
        return getattr(m, "tool_call_id", None)

    # 1. Quais tool_call_id foram respondidos (mensagens role == "tool")?
    responded_tool_call_ids: set[str] = set()
    for m in messages:
        if _role_of(m) == "tool":
            tc_id = _tool_call_id_of(m)
            if tc_id:
                responded_tool_call_ids.add(str(tc_id))

    # 2. Quais tool_calls de assistant foram respondidos?
    kept_tool_call_ids: set[str] = set()
    for m in messages:
        if _role_of(m) == "assistant":
            for tc in _tool_calls_of(m):
                tc_id = _tc_id(tc)
                if tc_id and str(tc_id) in responded_tool_call_ids:
                    kept_tool_call_ids.add(str(tc_id))

    # 3. Constrói a lista de saída, filtrando órfãos e convertendo para BaseMessage.
    out: list[BaseMessage] = []
    for m in messages:
        role = _role_of(m)
        content = _content_of(m)

        if role == "tool":
            tc_id = _tool_call_id_of(m)
            # Mantém apenas tool messages cujo tool_call_id foi mantido.
            if tc_id is not None and str(tc_id) not in kept_tool_call_ids:
                continue  # tool órfão: descarta
            out.append(ToolMessage(content=content, tool_call_id=tc_id or ""))
            continue

        if role == "assistant":
            tool_calls = _tool_calls_of(m)
            if tool_calls:
                kept = [tc for tc in tool_calls if str(_tc_id(tc) or "") in kept_tool_call_ids]
                if kept:
                    out.append(
                        AIMessage(
                            content=content,
                            tool_calls=[
                                {
                                    "id": _tc_id(tc),
                                    "name": _tc_name(tc),
                                    "args": _safe_parse_args(_tc_args(tc)),
                                    "type": "tool_call",
                                }
                                for tc in kept
                            ],
                        )
                    )
                else:
                    # Nenhum tool_call respondeu: descarta a chave tool_calls.
                    # Se content também estiver vazio, omite a mensagem stub.
                    if content.strip():
                        out.append(AIMessage(content=content))
                    # else: omite mensagem vazia
            else:
                out.append(AIMessage(content=content))
            continue

        # user / system / outros: passa adiante.
        if role == "user":
            out.append(HumanMessage(content=content))
        elif role == "system":
            out.append(SystemMessage(content=content))
        else:
            # fallback genérico
            out.append(HumanMessage(content=content))

    return out


# ---------------------------------------------------------------------------
# Conversão para dicts puros (compatibilidade com run_detailed, get_thread, console)
# ---------------------------------------------------------------------------
def _to_openai_messages(messages: list[Any]) -> list[dict[str, Any]]:
    """
    Converte mensagens para dicts puros compatíveis com a API OpenAI-compatible
    e com o contrato de serialização da UI.

    Reutiliza _sanitize_messages() (que já filtra tool_calls órfãos) e converte
    a lista de BaseMessage resultante para o formato de dict esperado pela UI.
    """
    sanitized = _sanitize_messages(messages)

    out: list[dict[str, Any]] = []
    for msg in sanitized:
        if isinstance(msg, SystemMessage):
            out.append({"role": "system", "content": msg.content})
        elif isinstance(msg, HumanMessage):
            out.append({"role": "user", "content": msg.content})
        elif isinstance(msg, AIMessage):
            entry: dict[str, Any] = {"role": "assistant", "content": msg.content or ""}
            if msg.tool_calls:
                entry["tool_calls"] = [
                    {
                        "id": tc.get("id", ""),
                        "type": "function",
                        "function": {
                            "name": tc.get("name", ""),
                            "arguments": json.dumps(tc.get("args", {})) if isinstance(tc.get("args"), dict) else tc.get("args", "{}"),
                        },
                    }
                    for tc in msg.tool_calls
                ]
            out.append(entry)
        elif isinstance(msg, ToolMessage):
            entry = {"role": "tool", "content": msg.content or "", "tool_call_id": msg.tool_call_id or ""}
            out.append(entry)
        else:
            # fallback genérico
            out.append({"role": "assistant", "content": getattr(msg, "content", "") or ""})
    return out


# ---------------------------------------------------------------------------
# Nós do Grafo LangGraph
# ---------------------------------------------------------------------------
def node_reason(state: AgentState, llm_with_tools: ChatOpenAI) -> AgentState:
    """Nó 1: chama a LLM com tools e anexa a resposta ao histórico."""
    set_action_context(state["action_context"])
    messages = state["messages"]
    sanitized = _sanitize_messages(messages)

    response = llm_with_tools.invoke(sanitized)

    return {"messages": [response], "step": state["step"] + 1}


def node_act(state: AgentState, verbose: bool = False) -> AgentState:
    """Nó 2: executa cada tool chamada pela LLM e injeta os resultados como ToolMessage."""
    last = state["messages"][-1]
    tool_calls = _get_tool_calls(last)

    tool_messages: list[ToolMessage] = []
    for tc in tool_calls:
        tool_name = _tc_name(tc)
        raw_args = _tc_args(tc)
        try:
            parsed_args = json.loads(raw_args)
        except json.JSONDecodeError as exc:
            result = json.dumps({"error": f"Invalid JSON arguments: {exc}"}, ensure_ascii=False)
        else:
            result = _dispatch(tool_name, parsed_args)

        if verbose:
            print(f"\n  [result {tool_name}]:\n{result}\n")
        else:
            preview = result.replace("\n", " ")
            if len(preview) > 120:
                preview = preview[:117] + "..."
            print(f"             <- {preview}")

        tool_messages.append(
            ToolMessage(content=result, tool_call_id=_tc_id(tc), name=tool_name)
        )

    return {"messages": tool_messages}


def should_continue(state: AgentState) -> Literal["act", "__end__"]:
    """Aresta condicional após `reason`: se a LLM pediu tools, executa; senão, encerra."""
    last = state["messages"][-1]
    return "act" if _get_tool_calls(last) else "__end__"


def after_act(state: AgentState, max_steps: int = MAX_AGENT_STEPS) -> Literal["synthesize", "reason"]:
    """Aresta condicional após `act`: se o orçamento de steps se esgotou, dispara a síntese."""
    if state["step"] >= max_steps:
        return "synthesize"
    return "reason"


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
    """Constrói e compila o StateGraph do agente ACP."""
    llm_with_tools = llm.bind_tools(ALL_TOOL_SCHEMAS)

    builder = StateGraph(AgentState)

    builder.add_node("reason", lambda s: node_reason(s, llm_with_tools))
    builder.add_node("act", lambda s: node_act(s, s.get("verbose", False)))
    builder.add_node("synthesize", lambda s: node_synthesize(s, llm))

    builder.add_edge(START, "reason")
    builder.add_conditional_edges(
        "reason",
        should_continue,
        {"act": "act", "__end__": END},
    )
    builder.add_conditional_edges(
        "act",
        lambda s: after_act(s, max_steps),
        {"synthesize": "synthesize", "reason": "reason"},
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

        {"thread_id", "reply", "tool_calls", "messages"}

    `tool_calls` é a lista de chamadas de ferramenta feitas neste turno,
    agrupando nome, argumentos e resultado: [{name, arguments, result}].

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

    openai_messages = _to_openai_messages(final["messages"])

    # Limita a extração ao turno atual: mensagens a partir da última
    # mensagem `role == "user"`.
    user_idx = None
    for i in range(len(openai_messages) - 1, -1, -1):
        if openai_messages[i].get("role") == "user":
            user_idx = i
            break
    turn_messages = openai_messages[user_idx:] if user_idx is not None else openai_messages

    # Última mensagem de texto do assistente do turno atual -> reply da API.
    reply = ""
    for msg in reversed(turn_messages):
        if (
            msg.get("role") == "assistant"
            and msg.get("content")
            and not msg.get("tool_calls")
        ):
            reply = msg["content"]
            break

    # Tool calls realizados neste turno, agrupados com os respectivos resultados.
    tool_results_by_id: dict[str, str] = {}
    for m in turn_messages:
        if m.get("role") == "tool":
            tool_results_by_id[m.get("tool_call_id", "")] = m.get("content", "") or ""
    tool_calls_out: list[dict[str, Any]] = []
    for m in turn_messages:
        if m.get("role") == "assistant" and m.get("tool_calls"):
            for tc in m["tool_calls"]:
                tool_calls_out.append(
                    {
                        "name": _tc_name(tc),
                        "arguments": _tc_args(tc),
                        "result": tool_results_by_id.get(_tc_id(tc), ""),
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
                message_count=len(_normalize_ui_messages(openai_messages)),
            )

    return {
        "thread_id": thread_id,
        "reply": reply,
        "tool_calls": tool_calls_out,
        "messages": openai_messages,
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


def _normalize_ui_messages(messages: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """
    Normaliza mensagens para a UI do console:
      - exclui mensagens `system`;
      - mapeia papeis LangChain (`human`->`user`, `ai`->`assistant`, `tool`->`tool`);
      - agrupa `tool_calls` e `tool` results do turno `assistant` correspondente
        em `tool_calls: [{name, arguments, result}]`.
    """
    role_map = {"human": "user", "ai": "assistant", "tool": "tool", "system": "system"}
    
    def _get_role(m: Any) -> str:
        if isinstance(m, dict):
            # Checkpoint messages use 'type' key, others use 'role'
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
                    "name": _tc_name(tc),
                    "arguments": _tc_args(tc),
                    "result": tool_results_by_id.get(_tc_id(tc), ""),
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
      - Sanitização de tool_calls órfãos em _sanitize_messages / _to_openai_messages.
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

    class FakeMsg(AIMessage):
        def __init__(self, content, tool_calls=None):
            super().__init__(content=content)
            if tool_calls:
                self.tool_calls = [
                    {
                        "id": tc.id,
                        "name": tc.name,
                        "args": tc.args,
                        "type": "tool_call",
                    }
                    for tc in tool_calls
                ]

    class FakeCompletions:
        def __init__(self, sequence):
            self.seq = list(sequence)

        def create(self, model, messages, tools=None, tool_choice="auto", temperature=0.2):
            self.last_tools = tools
            if not self.seq:
                raise RuntimeError("NO MORE FAKE RESPONSES")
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
            # Handle both dict and BaseMessage objects
            if isinstance(m, dict):
                role = m.get("role", "") or m.get("type", "")
                tcs = m.get("tool_calls") or []
            else:
                role = getattr(m, "type", None) or getattr(m, "role", "")
                tcs = getattr(m, "tool_calls", []) or []
            if role in ("assistant", "ai"):
                for tc in tcs:
                    tc_id = tc.get("id") if isinstance(tc, dict) else getattr(tc, "id", "")
                    ids.add(tc_id)
        return ids

    def _tool_result_ids(messages) -> set:
        ids = set()
        for m in messages:
            if isinstance(m, dict):
                role = m.get("role", "") or m.get("type", "")
                tc_id = m.get("tool_call_id", "")
            else:
                role = getattr(m, "type", None) or getattr(m, "role", "")
                tc_id = getattr(m, "tool_call_id", "")
            if role == "tool":
                ids.add(tc_id)
        return ids

    print("=== Teste de regressão do grafo LangGraph (sem LLM real) ===")

    # ------------------------------------------------------------------
    # Cenário 1: max_steps=2 -> reason(act) -> reason(act) -> synthesize
    # ------------------------------------------------------------------
    seq1 = [
        FakeMsg("I'll start by gathering...", [FakeTC("tc_1", "get_state_statistics", {})]),
        FakeMsg("", [FakeTC("tc_2", "get_recent_cycles", {})]),
        FakeMsg("## Diagnóstico Final Sintetizado"),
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
            cp = saver.get({"configurable": {"thread_id": "graph-test-1"}})
            msgs = list(cp.get("channel_values", {}).get("messages", []) or [])
            tc_ids_set = _tc_ids(msgs)
            tool_result_ids_set = _tool_result_ids(msgs)
            assert tc_ids_set == tool_result_ids_set, (
                f"tool_calls órfãos no checkpoint: {tc_ids_set - tool_result_ids_set}"
            )
            # A síntese final foi persistida no checkpoint
            last = msgs[-1] if msgs else None
            last_role = (
                last.get("role") if isinstance(last, dict)
                else getattr(last, "role", None) or getattr(last, "type", None)
            )
            last_content = (
                last.get("content") if isinstance(last, dict)
                else getattr(last, "content", "")
            )
            assert last_role in ("assistant", "ai") and "Diagnóstico Final Sintetizado" in str(last_content), (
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
    # Cenário 1b: _sanitize_messages / _to_openai_messages sanitizam tool_calls orfaos
    # ------------------------------------------------------------------
    # Simula checkpoint antigo/corrompido: assistant com 2 tool_calls, mas
    # apenas um deles (tc_ok) tem uma mensagem role="tool" correspondente.
    msg_assistant_orphan = {
        "role": "assistant",
        "content": "",
        "tool_calls": [
            {"id": "tc_ok", "type": "function", "function": {"name": "get_state_statistics", "arguments": "{}"}},
            {"id": "tc_orfao", "type": "function", "function": {"name": "get_recent_cycles", "arguments": "{}"}},
        ],
    }
    msg_tool_ok = {
        "role": "tool",
        "tool_call_id": "tc_ok",
        "content": '{"states": []}',
    }
    msg_tool_orphan = {
        "role": "tool",
        "tool_call_id": "tc_orfao_orphan",
        "content": "resposta sem chamada correspondente",
    }
    sanitized = _to_openai_messages(
        [msg_assistant_orphan, msg_tool_ok, msg_tool_orphan]
    )
    roles = [m["role"] for m in sanitized]
    assert roles == ["assistant", "tool"], f"roles inesperados apos sanitizacao: {roles}"
    assistant_msg = sanitized[0]
    assert "tool_calls" in assistant_msg, "tool_calls deveria ser mantido (tem respondido)"
    assert len(assistant_msg["tool_calls"]) == 1, (
        f"deveria manter apenas 1 tool_call (o respondido), got {len(assistant_msg['tool_calls'])}"
    )
    assert assistant_msg["tool_calls"][0]["id"] == "tc_ok", (
        f"deveria manter apenas tc_ok, got {assistant_msg['tool_calls'][0]['id']}"
    )
    tool_msg = sanitized[1]
    assert tool_msg["role"] == "tool" and tool_msg["tool_call_id"] == "tc_ok"

    # Caso extremo: assistant com tool_calls onde NENHUM foi respondido,
    # e content vazio -> a mensagem deve ser omitida inteira.
    msg_assistant_all_orphan = {
        "role": "assistant",
        "content": "",
        "tool_calls": [
            {"id": "tc_sem_resposta", "type": "function", "function": {"name": "x", "arguments": "{}"}},
        ],
    }
    sanitized2 = _to_openai_messages([msg_assistant_all_orphan])
    assert sanitized2 == [], (
        f"assistant com tool_calls orfaos e content vazio deveria ser omitido, got {sanitized2}"
    )

    print("  [2/3] Sanitização de tool_calls órfãos                        (PASS)")

    # ------------------------------------------------------------------
    # Cenário 2: Turno 1 atinge max_steps=2 (synthesize) e Turno 2 na mesma
    # thread com step=0 consegue chamar tool e retornar resposta final.
    # ------------------------------------------------------------------
    seq2a = [
        FakeMsg("Analise o ciclo", [FakeTC("tc_3", "get_state_statistics", {})]),
        FakeMsg("", [FakeTC("tc_4", "get_recent_cycles", {})]),
        FakeMsg("## Síntese do Turno 1"),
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
            FakeMsg("E os detalhes?", [FakeTC("tc_5", "get_state_statistics", {})]),
            FakeMsg("Detalhes analisados com sucesso."),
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
    print("\nTodos os testes de regressão do grafo passaram.")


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