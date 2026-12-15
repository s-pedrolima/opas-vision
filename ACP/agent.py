"""
Agent da camada ACP (Advanced Computing Platform) — Python puro + OpenAI SDK.

Este arquivo implementa o "coração" de um Agente de IA sem caixas-pretas:
um loop `while` que conversa com a LLM, executa as tools de leitura (OPC UA,
Historian SQLite, lógica IEC 61131-3, Docker, incidentes) e as tools de ação
protegidas por Defesa em Profundidade (Allowlist, Interlock, HITL e Auditoria).

Como rodar:
    # Modo chat interativo (permite aprovação Human-in-the-Loop no terminal):
    ./.venv/bin/python ACP/agent.py

    # Pergunta única direta:
    ./.venv/bin/python ACP/agent.py "Qual o desempenho histórico da máquina e qual o maior gargalo?"

    # Modo detalhado (mostra o JSON completo retornado por cada tool):
    ./.venv/bin/python ACP/agent.py --verbose
"""

import argparse
import json
import os
import sys
from pathlib import Path
from typing import Any

# Apenas importar `readline` ativa edição de linha (Backspace, setas ←/→ e histórico ↑/↓) no input()
try:
    import readline  # noqa: F401
except ImportError:
    pass

from dotenv import load_dotenv
from openai import OpenAI

# Permite rodar tanto `python ACP/agent.py` quanto `python -m ACP.agent`
try:
    from ACP.actions import (
        ACTION_TOOL_REGISTRY,
        ACTION_TOOL_SCHEMAS,
        ActionContext,
        set_action_context,
    )
    from ACP.tools import TOOL_SCHEMAS, execute_tool
except ImportError:
    from actions import (
        ACTION_TOOL_REGISTRY,
        ACTION_TOOL_SCHEMAS,
        ActionContext,
        set_action_context,
    )
    from tools import TOOL_SCHEMAS, execute_tool

PROJECT_ROOT = Path(__file__).resolve().parent.parent

ALL_TOOL_SCHEMAS: list[dict[str, Any]] = [*TOOL_SCHEMAS, *ACTION_TOOL_SCHEMAS]


def dispatch_tool(name: str, arguments: dict[str, Any] | None = None) -> str:
    """Despacha para tools de leitura (`ACP/tools.py`) ou de ação segura (`ACP/actions.py`)."""
    action_fn = ACTION_TOOL_REGISTRY.get(name)
    if action_fn is not None:
        try:
            result = action_fn(**(arguments or {}))
            return json.dumps(result, ensure_ascii=False, indent=2)
        except Exception as exc:
            return json.dumps(
                {"error": f"Failed to execute action '{name}': {exc}"},
                ensure_ascii=False,
            )
    return execute_tool(name, arguments)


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

# Guardrail de segurança: impede que a LLM entre em loop infinito chamando tools
MAX_AGENT_STEPS = 10


# ---------------------------------------------------------------------------
# Configuração do cliente OpenAI-compatible (Upstage / Groq / OpenRouter / etc.)
# ---------------------------------------------------------------------------
def build_client() -> tuple[OpenAI, str]:
    """Lê o arquivo .env na raiz do projeto e retorna (client, model_name)."""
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

    client = OpenAI(api_key=api_key, base_url=base_url)
    return client, model


# ---------------------------------------------------------------------------
# O Agent Loop (o núcleo de qualquer agente de IA!)
# ---------------------------------------------------------------------------
def _print_token_usage(prompt_tokens: int, completion_tokens: int) -> None:
    if prompt_tokens or completion_tokens:
        print(
            f"\n[tokens] prompt={prompt_tokens} | "
            f"completion={completion_tokens} | "
            f"total={prompt_tokens + completion_tokens}"
        )


def run_agent_turn(
    client: OpenAI,
    model: str,
    messages: list[dict[str, Any]],
    user_input: str,
    verbose: bool = False,
    action_context: ActionContext | None = None,
) -> str:
    """
    Executa um turno completo de conversa (pergunta do usuário -> 0..N chamadas
    de tools -> resposta final fundamentada da LLM).
    """
    if action_context is not None:
        set_action_context(action_context)

    messages.append({"role": "user", "content": user_input})

    total_prompt_tokens = 0
    total_completion_tokens = 0

    for step in range(1, MAX_AGENT_STEPS + 1):
        # 1. Envia todo o histórico + o "cardápio" de tools para a LLM decidir o próximo passo
        response = client.chat.completions.create(
            model=model,
            messages=messages,
            tools=ALL_TOOL_SCHEMAS,
            tool_choice="auto",  # A própria LLM decide se chama tool(s) ou já responde
            temperature=0.2,     # Temperatura baixa = mais precisão técnica, menos "criatividade"
        )

        # Contabiliza consumo de tokens (ótimo para aprender custo de agentes!)
        if response.usage:
            total_prompt_tokens += response.usage.prompt_tokens or 0
            total_completion_tokens += response.usage.completion_tokens or 0

        assistant_msg = response.choices[0].message

        # 2. Caso A: a LLM NÃO pediu nenhuma tool -> ela terminou de investigar!
        if not assistant_msg.tool_calls:
            final_text = assistant_msg.content or "(No textual response from LLM)"
            messages.append({"role": "assistant", "content": final_text})
            _print_token_usage(total_prompt_tokens, total_completion_tokens)
            return final_text

        # 3. Caso B: a LLM pediu 1 ou mais tools (suporta parallel tool calls!).
        #    REGRA DO PROTOCOLO: primeiro gravamos a mensagem do assistente contendo
        #    os pedidos `tool_calls`, e logo depois gravamos uma mensagem `role: "tool"`
        #    para CADA `tool_call.id`, senão a API rejeita o histórico.
        messages.append(
            {
                "role": "assistant",
                "content": assistant_msg.content or "",
                "tool_calls": [
                    {
                        "id": tc.id,
                        "type": "function",
                        "function": {
                            "name": tc.function.name,
                            "arguments": tc.function.arguments,
                        },
                    }
                    for tc in assistant_msg.tool_calls
                ],
            }
        )

        # 4. Executa cada tool localmente no nosso Python e devolve o JSON pro histórico
        for tc in assistant_msg.tool_calls:
            tool_name = tc.function.name
            raw_args = tc.function.arguments or "{}"

            print(f"  [step {step}] -> calling tool: {tool_name}({raw_args})")

            try:
                parsed_args = json.loads(raw_args)
            except json.JSONDecodeError as exc:
                tool_result = json.dumps(
                    {"error": f"Invalid JSON arguments sent by LLM: {exc}"},
                    ensure_ascii=False,
                )
            else:
                tool_result = dispatch_tool(tool_name, parsed_args)

            if verbose:
                print(f"  [result {tool_name}]:\n{tool_result}\n")
            else:
                # Resumo curto de 1 linha para acompanhar o raciocínio sem poluir o terminal
                preview = tool_result.replace("\n", " ")
                if len(preview) > 120:
                    preview = preview[:117] + "..."
                print(f"             <- {preview}")

            messages.append(
                {
                    "role": "tool",
                    "tool_call_id": tc.id,
                    "content": tool_result,
                }
            )

        # Ao chegar aqui, o `for` volta ao topo e manda os resultados das tools para a LLM!

    # Síntese graciosa: se consumiu todos os passos chamando tools, faz 1 chamada final
    # SEM tools para obrigar o modelo a sintetizar tudo o que já coletou (em vez de
    # jogar fora o trabalho dos 8 passos!).
    print(f"  [limit {MAX_AGENT_STEPS} steps] -> requesting final synthesis without tools...")
    synthesis_messages = [
        *messages,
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
        if synth_response.usage:
            total_prompt_tokens += synth_response.usage.prompt_tokens or 0
            total_completion_tokens += synth_response.usage.completion_tokens or 0

        final_text = (synth_response.choices[0].message.content or "").strip()
        if final_text:
            messages.append({"role": "assistant", "content": final_text})
            _print_token_usage(total_prompt_tokens, total_completion_tokens)
            return final_text
    except Exception as exc:
        print(f"  [final synthesis error]: {exc}", file=sys.stderr)

    _print_token_usage(total_prompt_tokens, total_completion_tokens)
    return (
        f"[WARN] Agent reached max limit of {MAX_AGENT_STEPS} steps "
        "without producing a final response."
    )


# ---------------------------------------------------------------------------
# Interface de linha de comando (chat interativo ou pergunta única)
# ---------------------------------------------------------------------------
def main() -> None:
    parser = argparse.ArgumentParser(description="O-PAS ACP AI Agent (Welding Station)")
    parser.add_argument(
        "prompt",
        nargs="?",
        help="Optional single prompt (if omitted, starts interactive chat)",
    )
    parser.add_argument(
        "--verbose",
        "-v",
        action="store_true",
        help="Print full JSON returned by each tool",
    )
    args = parser.parse_args()

    client, model = build_client()
    interactive_ctx = ActionContext(mode="interactive", actor="acp_agent")

    # O histórico de mensagens começa SEMPRE com o System Prompt alinhado ao ActionContext.
    # É mantendo essa lista viva entre turnos que o agente tem "memória de curto prazo"!
    system_prompt = build_system_prompt(interactive_ctx.mode)
    messages: list[dict[str, Any]] = [{"role": "system", "content": system_prompt}]

    # Modo pergunta única (ex.: python ACP/agent.py "Como está a máquina?")
    if args.prompt:
        print(f"Model: {model}\n")
        answer = run_agent_turn(
            client,
            model,
            messages,
            args.prompt,
            verbose=args.verbose,
            action_context=interactive_ctx,
        )
        print(f"\n=== Agent Response ===\n{answer}\n")
        return

    # Modo chat interativo
    print(f"=== O-PAS ACP Agent ({model}) ===")
    print("Commands: '/quit' ('/exit') to exit | '/reset' ('/clear', '/new') to clear memory\n")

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
                messages = [{"role": "system", "content": system_prompt}]
                print("[conversation memory cleared]\n")
                continue
            else:
                print(
                    f"[warn] Unknown command '{command}'. "
                    "Use '/quit' ('/exit') or '/reset' ('/clear', '/new').\n"
                )
                continue

        print()

        answer = run_agent_turn(
            client,
            model,
            messages,
            user_input,
            verbose=args.verbose,
            action_context=interactive_ctx,
        )

        print(f"\nAgent >\n{answer}\n")


if __name__ == "__main__":
    main()
