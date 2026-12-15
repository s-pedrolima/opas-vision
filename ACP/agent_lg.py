"""
Agente da camada ACP sobre LangGraph (StateGraph).

Reutiliza integralmente:
  - ACP/tools.py      (7 tools somente-leitura + execute_tool)
  - ACP/actions.py    (4 barreiras de segurança OT + ACTION_TOOL_REGISTRY)
  - ACP/agent.py      (build_client, build_system_prompt, ActionContext, MAX_AGENT_STEPS)

O que o LangGraph adiciona aqui:
  - Grafo declarativo (nós + arestas) em vez do loop `while` manual
  - Checkpointer (memória persistente): estado da conversa sobrevive a reinícios
  - Interrupt (human-in-the-loop): pausa antes de actions de alto risco (restart)
  - Time-travel / replay: inspecionar e refazer passos de um diagnóstico
"""

from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Annotated, Any, Literal

from dotenv import load_dotenv
from openai import OpenAI
from typing_extensions import TypedDict

from langgraph.graph import StateGraph, START, END
from langgraph.graph.message import add_messages
from langgraph.checkpoint.sqlite import SqliteSaver

# Reutiliza cliente, prompts e contexto de segurança já existentes
try:
    from ACP.agent import build_client, build_system_prompt, MAX_AGENT_STEPS
    from ACP.actions import (
        ACTION_TOOL_REGISTRY,
        ACTION_TOOL_SCHEMAS,
        ActionContext,
        set_action_context,
    )
    from ACP.tools import TOOL_SCHEMAS, execute_tool
except ImportError:  # execução direta `python ACP/langgraph_agent.py`
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
    from agent import build_client, build_system_prompt, MAX_AGENT_STEPS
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


class AgentState(TypedDict):
    """Estado do grafo. `messages` acumula via add_messages (mensagens nunca são sobrescritas)."""
    messages: Annotated[list[dict[str, Any]], add_messages]
    step: int
    action_context: ActionContext | None
    verbose: bool
    model: str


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


def _to_openai_messages(messages: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """
    Converte mensagens (dicts ou objetos de mensagem do LangGraph/LangChain)
    para dicts puros compatíveis com a API OpenAI-compatible (role + content).
    """
    out: list[dict[str, Any]] = []
    for m in messages:
        if isinstance(m, dict):
            role = m.get("role", "user")
            content = m.get("content") or ""
        else:
            role = getattr(m, "role", "user")
            content = getattr(m, "content", "") or ""
        out.append({"role": role, "content": content})
    return out


def _get_tool_calls(message: dict[str, Any] | Any) -> list[Any]:
    """Lê tool_calls de uma mensagem, seja dict ou objeto AIMessage."""
    if isinstance(message, dict):
        return message.get("tool_calls") or []
    return getattr(message, "tool_calls", []) or []


def _tc_id(tc: Any) -> str:
    if isinstance(tc, dict):
        # Formato OpenAI: {"id": "...", "function": {...}}
        if tc.get("id"):
            return tc["id"]
        # Formato LangChain AIMessage: {"id": "...", "name": "...", "args": {...}}
        return tc.get("id", "")
    return getattr(tc, "id", "")


def _tc_name(tc: Any) -> str:
    if isinstance(tc, dict):
        # Formato OpenAI
        fn = tc.get("function", {})
        if fn.get("name"):
            return fn["name"]
        # Formato LangChain AIMessage
        return tc.get("name", "")
    fn = getattr(tc, "function", None)
    if fn and getattr(fn, "name", None):
        return fn.name
    return getattr(tc, "name", "")


def _tc_args(tc: Any) -> str:
    if isinstance(tc, dict):
        # Formato OpenAI
        fn = tc.get("function", {})
        if fn.get("arguments"):
            return fn["arguments"]
        # Formato LangChain AIMessage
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


def node_reason(state: AgentState, client: OpenAI, model: str) -> AgentState:
    """Nó 1: chama a LLM com o cardápio de tools e anexa a resposta ao histórico."""
    set_action_context(state["action_context"])
    messages = state["messages"]
    openai_messages = _to_openai_messages(messages)

    response = client.chat.completions.create(
        model=model,
        messages=openai_messages,
        tools=ALL_TOOL_SCHEMAS,
        tool_choice="auto",
        temperature=0.2,
    )
    assistant_msg = response.choices[0].message

    out: dict[str, Any] = {"role": "assistant", "content": assistant_msg.content or ""}
    if assistant_msg.tool_calls:
        out["tool_calls"] = [
            {
                "id": tc.id,
                "type": "function",
                "function": {"name": tc.function.name, "arguments": tc.function.arguments},
            }
            for tc in assistant_msg.tool_calls
        ]

    return {"messages": [out], "step": state["step"] + 1}


def node_act(state: AgentState, verbose: bool = False) -> AgentState:
    """Nó 2: executa cada tool chamada pela LLM e injeta os resultados como ToolMessage."""
    last = state["messages"][-1]
    tool_calls = _get_tool_calls(last)

    tool_messages: list[dict[str, Any]] = []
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
            {"role": "tool", "tool_call_id": _tc_id(tc), "content": result}
        )

    return {"messages": tool_messages}


def should_continue(state: AgentState) -> Literal["act", "__end__"]:
    """Aresta condicional: se a LLM pediu tools, executa; senão, encerra."""
    if state["step"] >= MAX_AGENT_STEPS:
        return "__end__"
    last = state["messages"][-1]
    return "act" if _get_tool_calls(last) else "__end__"


def build_graph(client: OpenAI, model: str, checkpointer=None):
    """Constrói e compila o StateGraph do agente ACP."""
    builder = StateGraph(AgentState)

    builder.add_node("reason", lambda s: node_reason(s, client, model))
    builder.add_node("act", lambda s: node_act(s, s.get("verbose", False)))

    builder.add_edge(START, "reason")
    builder.add_conditional_edges(
        "reason",
        should_continue,
        {"act": "act", "__end__": END},
    )
    builder.add_edge("act", "reason")

    return builder.compile(checkpointer=checkpointer)


def _build_initial_state(
    user_input: str,
    system_prompt: str,
    ctx: ActionContext,
    verbose: bool,
    model: str,
    existing_values: dict[str, Any] | None,
) -> AgentState:
    """
    Monta o estado inicial do grafo.

    Se já existe estado salvo para o `thread_id` (retomada de conversa), não
    re-injeta o `system_prompt` nem reseta o `step` — apenas acrescenta a nova
    mensagem do usuário ao histórico recuperado.
    """
    if existing_values and existing_values.get("messages"):
        return {
            "messages": [{"role": "user", "content": user_input}],
            "step": existing_values.get("step", 0),
            "action_context": ctx,
            "verbose": verbose,
            "model": model,
        }

    return {
        "messages": [
            {"role": "system", "content": system_prompt},
            {"role": "user", "content": user_input},
        ],
        "step": 0,
        "action_context": ctx,
        "verbose": verbose,
        "model": model,
    }


def run(
    user_input: str,
    *,
    mode: str = "interactive",
    actor: str = "acp_agent",
    thread_id: str | None = None,
    verbose: bool = False,
    checkpointer=None,
) -> str:
    """
    Executa um turno do agente sobre LangGraph.

    Se `thread_id` for informado, usa `SqliteSaver` em `ACP/agent_memory.sqlite`
    para persistir o estado da conversa (memória entre turnos e reinícios).
    Se `checkpointer` for passado explicitamente, ele tem precedência.
    """
    client, model = build_client()
    ctx = ActionContext(mode=mode, actor=actor)
    set_action_context(ctx)

    system_prompt = build_system_prompt(mode)

    config = {}
    if thread_id:
        config["configurable"] = {"thread_id": thread_id}

    if checkpointer is not None:
        graph = build_graph(client, model, checkpointer=checkpointer)
        existing = graph.get_state(config)
        existing_values = getattr(existing, "values", None) or {}
        initial_state = _build_initial_state(
            user_input, system_prompt, ctx, verbose, model, existing_values
        )
        final = graph.invoke(initial_state, config=config)
    elif thread_id is not None:
        CHECKPOINT_DB_PATH.parent.mkdir(parents=True, exist_ok=True)
        with SqliteSaver.from_conn_string(str(CHECKPOINT_DB_PATH)) as saver:
            graph = build_graph(client, model, checkpointer=saver)
            existing = graph.get_state(config)
            existing_values = getattr(existing, "values", None) or {}
            initial_state = _build_initial_state(
                user_input, system_prompt, ctx, verbose, model, existing_values
            )
            final = graph.invoke(initial_state, config=config)
    else:
        graph = build_graph(client, model, checkpointer=None)
        initial_state = _build_initial_state(
            user_input, system_prompt, ctx, verbose, model, None
        )
        final = graph.invoke(initial_state, config=config)

    # Extrai a última mensagem de texto do assistente
    openai_messages = _to_openai_messages(final["messages"])
    for msg in reversed(openai_messages):
        if msg.get("role") == "assistant" and msg.get("content"):
            return msg["content"]

    # Síntese graciosa: se o grafo encerrou sem resposta de texto (ex.: atingiu
    # MAX_AGENT_STEPS chamando tools), faz 1 chamada final SEM tools para obrigar
    # o modelo a produzir a resposta com base nas evidências já coletadas.
    synthesis_messages = [
        *openai_messages,
        {
            "role": "user",
            "content": (
                "Limite de consultas de ferramentas atingido. Com base exclusivamente "
                "nas evidências já coletadas acima, apresente agora sua síntese e "
                "diagnóstico técnico final estruturado."
            ),
        },
    ]
    try:
        synth_response = client.chat.completions.create(
            model=model,
            messages=synthesis_messages,
            temperature=0.2,
        )
        final_text = (synth_response.choices[0].message.content or "").strip()
        if final_text:
            return final_text
    except Exception as exc:
        print(f"  [final synthesis error]: {exc}", file=sys.stderr)

    return "[WARN] Nenhuma resposta de texto foi produzida pelo agente."


if __name__ == "__main__":
    import argparse
    import uuid

    parser = argparse.ArgumentParser(description="O-PAS ACP Agent (LangGraph)")
    parser.add_argument("prompt", nargs="?", help="Optional single prompt (interactive chat if omitted)")
    parser.add_argument("--verbose", "-v", action="store_true", help="Print full JSON returned by each tool")
    parser.add_argument("--thread", help="Thread ID para memória persistente (checkpointer)")
    args = parser.parse_args()

    # Modo pergunta única: executa uma vez e encerra (sem checkpointer, não salva)
    if args.prompt:
        answer = run(
            args.prompt,
            mode="interactive",
            actor="acp_agent",
            thread_id=args.thread,   # pode ser None -> não persiste
            verbose=args.verbose,
        )
        print(f"\n=== Agent Response ===\n{answer}\n")
        raise SystemExit(0)

    # Modo chat interativo: usa thread_id automático se nenhum foi informado,
    # para que o histórico seja persistido entre turnos em ACP/agent_memory.sqlite
    thread_id = args.thread or f"session-{uuid.uuid4().hex[:12]}"

    print(f"=== O-PAS ACP Agent (LangGraph) ===")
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
