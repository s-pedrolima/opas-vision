"""
Hybrid Agentic RAG Engine (SQLite FTS5 + fastembed RRF) para a camada ACP.

Combina busca léxica (BM25 via SQLite FTS5) + busca semântica (embeddings ONNX via fastembed)
com fusão Reciprocal Rank Fusion (RRF, k=60).

Fontes indexadas:
  - scope="docs": ACP/knowledge/*.md (manuais, playbooks, segurança, alarmes)
  - scope="incidents": ACP/incidents/*.md (relatórios de incidentes passados)
  - scope="work_orders": ACP/work_orders/*.json (ordens de serviço estruturadas)

Uso:
    from ACP.rag import search_knowledge_base, sync_index
    results = search_knowledge_base("procedimento LOTO cilindro base", scope="docs", top_k=3)
    sync_index()  # indexa novos arquivos incrementalmente
"""

from __future__ import annotations

import hashlib
import json
import re
import sqlite3
import sys
import tempfile
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import numpy as np

# ---------------------------------------------------------------------------
# Configuração de caminhos e constantes
# ---------------------------------------------------------------------------
PROJECT_ROOT = Path(__file__).resolve().parent.parent
KNOWLEDGE_DIR = PROJECT_ROOT / "ACP" / "knowledge"
INCIDENTS_DIR = PROJECT_ROOT / "ACP" / "incidents"
WORK_ORDERS_DIR = PROJECT_ROOT / "ACP" / "work_orders"
INDEX_DB_PATH = PROJECT_ROOT / "ACP" / "knowledge_index.sqlite"

EMBEDDING_MODEL = "sentence-transformers/paraphrase-multilingual-MiniLM-L12-v2"
CHUNK_MAX_CHARS = 1200
CHUNK_OVERLAP = 150
RRF_K = 60
DEFAULT_TOP_K = 5
MAX_TOP_K = 10

VALID_SCOPES = ("all", "docs", "incidents", "work_orders")

# ---------------------------------------------------------------------------
# Lazy Embedding Singleton
# ---------------------------------------------------------------------------
_embedding_model = None


def _get_embedding_model():
    """Carrega o modelo fastembed sob demanda (lazy singleton)."""
    global _embedding_model
    if _embedding_model is None:
        from fastembed import TextEmbedding
        _embedding_model = TextEmbedding(model_name=EMBEDDING_MODEL)
    return _embedding_model


def _embed_texts(texts: list[str]) -> np.ndarray:
    """Gera embeddings normalizados (L2=1.0) para uma lista de textos."""
    model = _get_embedding_model()
    embeddings = list(model.embed(texts))
    arr = np.array(embeddings, dtype=np.float32)
    # Normaliza L2
    norms = np.linalg.norm(arr, axis=1, keepdims=True)
    norms[norms == 0] = 1.0
    return arr / norms


def _embed_query(query: str) -> np.ndarray:
    """Gera embedding normalizado para uma única query."""
    return _embed_texts([query])[0]


# ---------------------------------------------------------------------------
# Utilitários de chunking
# ---------------------------------------------------------------------------
def _sha256_file(path: Path) -> str:
    """Calcula SHA-256 de um arquivo."""
    h = hashlib.sha256()
    h.update(path.read_bytes())
    return h.hexdigest()


def _iso_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _split_markdown_sections(content: str, title: str) -> list[dict[str, Any]]:
    """
    Divide Markdown por headings (## / ###), mantendo hierarquia.
    Retorna lista de {section, content}.
    """
    sections = []
    current_section = "Introdução"
    current_content = []
    heading_stack = []  # [(level, title)]

    for line in content.splitlines():
        heading_match = re.match(r"^(#{2,3})\s+(.+)$", line)
        if heading_match:
            # Salva seção anterior
            if current_content:
                sections.append({
                    "section": " > ".join([title] + [h[1] for h in heading_stack]),
                    "content": "\n".join(current_content).strip()
                })
            # Nova seção
            level = len(heading_match.group(1))
            heading_title = heading_match.group(2).strip()
            # Ajusta stack
            while heading_stack and heading_stack[-1][0] >= level:
                heading_stack.pop()
            heading_stack.append((level, heading_title))
            current_content = []
        else:
            current_content.append(line)

    # Última seção
    if current_content:
        sections.append({
            "section": " > ".join([title] + [h[1] for h in heading_stack]),
            "content": "\n".join(current_content).strip()
        })

    # Sub-divide seções longas (> CHUNK_MAX_CHARS) com overlap
    final_sections = []
    for sec in sections:
        text = sec["content"]
        if len(text) <= CHUNK_MAX_CHARS:
            final_sections.append(sec)
        else:
            # Divide por parágrafos
            paragraphs = [p.strip() for p in text.split("\n\n") if p.strip()]
            chunk_parts = []
            current_chunk = ""
            for para in paragraphs:
                if len(current_chunk) + len(para) + 2 <= CHUNK_MAX_CHARS:
                    current_chunk += (para + "\n\n")
                else:
                    if current_chunk:
                        chunk_parts.append(current_chunk.strip())
                    current_chunk = para + "\n\n"
            if current_chunk:
                chunk_parts.append(current_chunk.strip())

            # Adiciona overlap entre chunks
            for i, chunk in enumerate(chunk_parts):
                overlap_text = ""
                if i > 0:
                    prev = chunk_parts[i - 1]
                    overlap_text = prev[-CHUNK_OVERLAP:] + "\n\n"
                final_sections.append({
                    "section": sec["section"] + (f" (parte {i + 1})" if len(chunk_parts) > 1 else ""),
                    "content": overlap_text + chunk
                })

    return final_sections


def _chunk_work_order(wo: dict[str, Any], file_name: str) -> list[dict[str, Any]]:
    """Cria 1 chunk estruturado por Work Order JSON."""
    content_parts = [
        f"# Work Order: {wo.get('ticket_id', 'N/A')}",
        f"**Status:** {wo.get('status', 'N/A')}",
        f"**Severidade:** {wo.get('severity', 'N/A')}",
        f"**Componente:** {wo.get('component', 'N/A')}",
        f"**Título:** {wo.get('title', 'N/A')}",
        f"**Criado em:** {wo.get('created_at_utc', 'N/A')}",
        f"**Criado por:** {wo.get('created_by', 'N/A')}",
        "",
        f"## Resumo do Diagnóstico",
        wo.get('diagnosis_summary', 'N/A'),
        "",
        f"## Confiança",
        f"Nível: {wo.get('confidence', {}).get('level', 'N/A')}",
        f"Racional: {wo.get('confidence', {}).get('rationale', 'N/A')}",
        "",
        f"## Evidências",
    ]
    for ev in wo.get('evidence', []):
        content_parts.append(f"- {ev}")
    content_parts.extend([
        "",
        f"## Ações Recomendadas",
    ])
    for act in wo.get('recommended_actions', []):
        content_parts.append(f"- {act}")

    if 'status_history' in wo:
        content_parts.extend(["", "## Histórico de Status"])
        for h in wo['status_history']:
            content_parts.append(f"- {h.get('at_utc', '')}: {h.get('from_status', '')} → {h.get('to_status', '')} (por {h.get('by', '')}) {h.get('note', '')}")

    return [{
        "section": f"Work Order {wo.get('ticket_id', file_name)}",
        "content": "\n".join(content_parts).strip()
    }]


# ---------------------------------------------------------------------------
# SQLite Index (FTS5 + embeddings)
# ---------------------------------------------------------------------------
def _connect_index_db(db_path: Path = INDEX_DB_PATH) -> sqlite3.Connection:
    """Abre/cria SQLite com FTS5 e tabela de embeddings."""
    conn = sqlite3.connect(str(db_path))
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA busy_timeout=5000")
    conn.execute("PRAGMA foreign_keys=ON")

    # Tabela de arquivos indexados
    conn.execute("""
        CREATE TABLE IF NOT EXISTS indexed_files (
            file_path TEXT PRIMARY KEY,
            scope TEXT NOT NULL,
            sha256 TEXT NOT NULL,
            updated_at TEXT NOT NULL
        )
    """)

    # Tabela de chunks com embeddings (BLOB = float32 little-endian)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS chunks (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            file_path TEXT NOT NULL,
            source_name TEXT NOT NULL,
            scope TEXT NOT NULL,
            section TEXT NOT NULL,
            content TEXT NOT NULL,
            embedding BLOB NOT NULL
        )
    """)

    # Tabela virtual FTS5 para busca BM25
    conn.execute("""
        CREATE VIRTUAL TABLE IF NOT EXISTS chunks_fts USING fts5(
            section, content,
            content='chunks',
            content_rowid='id',
            tokenize='unicode61 remove_diacritics 2'
        )
    """)

    # Triggers para manter FTS5 sincronizado
    conn.execute("""
        CREATE TRIGGER IF NOT EXISTS chunks_ai AFTER INSERT ON chunks BEGIN
            INSERT INTO chunks_fts(rowid, section, content) VALUES (new.id, new.section, new.content);
        END
    """)
    conn.execute("""
        CREATE TRIGGER IF NOT EXISTS chunks_ad AFTER DELETE ON chunks BEGIN
            INSERT INTO chunks_fts(chunks_fts, rowid, section, content) VALUES ('delete', old.id, old.section, old.content);
        END
    """)
    conn.execute("""
        CREATE TRIGGER IF NOT EXISTS chunks_au AFTER UPDATE ON chunks BEGIN
            INSERT INTO chunks_fts(chunks_fts, rowid, section, content) VALUES ('delete', old.id, old.section, old.content);
            INSERT INTO chunks_fts(rowid, section, content) VALUES (new.id, new.section, new.content);
        END
    """)

    # Índices para performance
    conn.execute("CREATE INDEX IF NOT EXISTS idx_chunks_file ON chunks(file_path)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_chunks_scope ON chunks(scope)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_files_scope ON indexed_files(scope)")

    conn.commit()
    return conn


def _serialize_embedding(vec: np.ndarray) -> bytes:
    """Serializa array float32 normalizado para bytes little-endian."""
    return vec.astype(np.float32).tobytes()


def _deserialize_embedding(blob: bytes) -> np.ndarray:
    """Deserializa bytes para array float32."""
    return np.frombuffer(blob, dtype=np.float32)


def sync_index(
    db_path: Path = INDEX_DB_PATH,
    dirs: dict[str, Path] | None = None
) -> dict[str, int]:
    """
    Sincroniza índice incrementalmente:
    - Escaneia diretórios configurados
    - Pula arquivos inalterados (SHA-256)
    - Reindexa novos/modificados
    - Remove chunks de arquivos deletados
    Retorna {indexed, skipped, removed, total_chunks}.
    """
    if dirs is None:
        dirs = {
            "docs": KNOWLEDGE_DIR,
            "incidents": INCIDENTS_DIR,
            "work_orders": WORK_ORDERS_DIR,
        }

    conn = _connect_index_db(db_path)
    cur = conn.cursor()

    stats = {"indexed": 0, "skipped": 0, "removed": 0, "total_chunks": 0}
    seen_files: set[str] = set()

    for scope, dir_path in dirs.items():
        if not dir_path.exists():
            continue

        # Coleta arquivos esperados
        if scope == "work_orders":
            expected_files = {str(p): p for p in dir_path.glob("*.json")}
        else:
            expected_files = {str(p): p for p in dir_path.glob("*.md")}

        # Carrega hashes atuais do banco
        cur.execute("SELECT file_path, sha256 FROM indexed_files WHERE scope = ?", (scope,))
        db_hashes = {row[0]: row[1] for row in cur.fetchall()}

        for file_path_str, file_path in expected_files.items():
            seen_files.add(file_path_str)
            sha = _sha256_file(file_path)

            if db_hashes.get(file_path_str) == sha:
                stats["skipped"] += 1
                continue

            # Arquivo novo ou modificado: reindexa
            if file_path_str in db_hashes:
                # Remove chunks antigos
                cur.execute("DELETE FROM chunks WHERE file_path = ?", (file_path_str,))
                stats["removed"] += 1

            # Processa arquivo
            if scope == "work_orders":
                wo = json.loads(file_path.read_text(encoding="utf-8"))
                chunks = _chunk_work_order(wo, file_path.name)
            else:
                content = file_path.read_text(encoding="utf-8")
                title = file_path.stem.replace("_", " ").title()
                chunks = _split_markdown_sections(content, title)

            # Insere chunks com embeddings (batch para performance)
            if chunks:
                embeddings = _embed_texts([chunk["content"] for chunk in chunks])
                for chunk, embedding in zip(chunks, embeddings):
                    cur.execute("""
                        INSERT INTO chunks (file_path, source_name, scope, section, content, embedding)
                        VALUES (?, ?, ?, ?, ?, ?)
                    """, (file_path_str, file_path.name, scope, chunk["section"], chunk["content"], _serialize_embedding(embedding)))

            # Atualiza hash
            cur.execute("""
                INSERT OR REPLACE INTO indexed_files (file_path, scope, sha256, updated_at)
                VALUES (?, ?, ?, ?)
            """, (file_path_str, scope, sha, _iso_now()))

            stats["indexed"] += 1

        # Remove arquivos que não existem mais
        for db_file in db_hashes:
            if db_file not in seen_files:
                cur.execute("DELETE FROM chunks WHERE file_path = ?", (db_file,))
                cur.execute("DELETE FROM indexed_files WHERE file_path = ? AND scope = ?", (db_file, scope))
                stats["removed"] += 1

    conn.commit()

    # Conta total de chunks
    cur.execute("SELECT COUNT(*) FROM chunks")
    stats["total_chunks"] = cur.fetchone()[0]
    conn.close()

    return stats


# ---------------------------------------------------------------------------
# Busca Híbrida (BM25 + Vector + RRF)
# ---------------------------------------------------------------------------
def _tokenize_query(query: str) -> str:
    """
    Tokeniza query para FTS5 BM25 de forma segura.
    Mantém tokens alfanuméricos (inclui Unicode/acentos), junta com OR.
    Evita erros de sintaxe FTS5 com hífens, pontos, parênteses.
    O tokenizer FTS5 `unicode61 remove_diacritics 2` normaliza acentos.
    """
    # Extrai tokens Unicode (inclui acentos, termos compostos como Base_Up_Sensor)
    tokens = re.findall(r"\w+", query, flags=re.UNICODE)
    # Remove duplicatas preservando ordem
    seen = set()
    unique_tokens = []
    for t in tokens:
        if t.lower() not in seen:
            seen.add(t.lower())
            unique_tokens.append(t)
    if not unique_tokens:
        return '""'  # query vazia -> match nada
    return " OR ".join(f'"{t}"*' for t in unique_tokens)


def search_knowledge_base(
    query: str,
    scope: str = "all",
    top_k: int = DEFAULT_TOP_K,
    db_path: Path = INDEX_DB_PATH,
    dirs: dict[str, Path] | None = None
) -> dict[str, Any]:
    """
    Busca híbrida (BM25 + Vector + RRF) na base de conhecimento.

    Args:
        query: Texto da busca (suporta termos técnicos, português, etc.)
        scope: "all", "docs", "incidents", "work_orders"
        top_k: Número de resultados (1-10)
        db_path: Caminho do SQLite index
        dirs: Override dos diretórios (para testes)

    Returns:
        Dict com query, scope, total_chunks_searched, results[]
        Cada result: {source, scope, section, citation, score, bm25_rank, vector_rank, content}
    """
    if scope not in VALID_SCOPES:
        raise ValueError(f"scope inválido: {scope}. Use: {VALID_SCOPES}")

    top_k = max(1, min(int(top_k), MAX_TOP_K))

    # Garante índice sincronizado (novos incidentes/WOs ficam buscáveis imediatamente)
    sync_index(db_path, dirs)

    conn = _connect_index_db(db_path)
    conn.row_factory = sqlite3.Row
    cur = conn.cursor()

    # Build scope filter for different query types
    if scope != "all":
        scope_filter_bm25 = "AND c.scope = ?"
        scope_filter_vector = "AND scope = ?"
        scope_params = [scope]
    else:
        scope_filter_bm25 = ""
        scope_filter_vector = ""
        scope_params = []

    # Total de chunks no escopo
    cur.execute(f"SELECT COUNT(*) FROM chunks c WHERE 1=1 {scope_filter_vector}", scope_params)
    total_chunks = cur.fetchone()[0]

    if total_chunks == 0:
        conn.close()
        return {
            "query": query,
            "scope": scope,
            "total_chunks_searched": 0,
            "results": []
        }

    # --- BM25 (FTS5) ---
    fts_query = _tokenize_query(query)
    bm25_results = []
    if fts_query != '""':
        cur.execute(f"""
            SELECT c.id, c.file_path, c.source_name, c.scope, c.section, c.content,
                   bm25(chunks_fts) as bm25_score
            FROM chunks_fts f
            JOIN chunks c ON c.id = f.rowid
            WHERE chunks_fts MATCH ? {scope_filter_bm25}
            ORDER BY bm25_score ASC
            LIMIT 50
        """, [fts_query] + scope_params)
        bm25_rows = cur.fetchall()
        for rank, row in enumerate(bm25_rows, 1):
            bm25_results.append({
                "id": row["id"],
                "file_path": row["file_path"],
                "source_name": row["source_name"],
                "scope": row["scope"],
                "section": row["section"],
                "content": row["content"],
                "bm25_rank": rank,
                "bm25_score": row["bm25_score"],
            })

    # --- Vector (cosine similarity) ---
    query_embedding = _embed_query(query)

    # Busca todos os chunks no scope (para small datasets; para escala usar ANN)
    cur.execute(f"""
        SELECT id, file_path, source_name, scope, section, content, embedding
        FROM chunks
        WHERE 1=1 {scope_filter_vector}
    """, scope_params)
    vector_rows = cur.fetchall()

    vector_results = []
    for row in vector_rows:
        chunk_emb = _deserialize_embedding(row["embedding"])
        # Cosine similarity (já normalizados L2=1)
        sim = float(np.dot(query_embedding, chunk_emb))
        vector_results.append({
            "id": row["id"],
            "file_path": row["file_path"],
            "source_name": row["source_name"],
            "scope": row["scope"],
            "section": row["section"],
            "content": row["content"],
            "vector_score": sim,
        })

    # Ordena por similaridade decrescente
    vector_results.sort(key=lambda x: x["vector_score"], reverse=True)
    for rank, r in enumerate(vector_results, 1):
        r["vector_rank"] = rank

    # --- RRF Fusion (k=60) ---
    # Cria mapas de rank
    bm25_rank_map = {r["id"]: r["bm25_rank"] for r in bm25_results}
    vector_rank_map = {r["id"]: r["vector_rank"] for r in vector_results}

    # União de todos os IDs
    all_ids = set(bm25_rank_map.keys()) | set(vector_rank_map.keys())

    fused = []
    for cid in all_ids:
        r_bm25 = bm25_rank_map.get(cid, RRF_K + 1000)  # penaliza ausência
        r_vec = vector_rank_map.get(cid, RRF_K + 1000)
        score = 1.0 / (RRF_K + r_bm25) + 1.0 / (RRF_K + r_vec)

        # Encontra o registro original (prioriza bm25_results se tiver)
        orig = next((r for r in bm25_results if r["id"] == cid), None)
        if orig is None:
            orig = next((r for r in vector_results if r["id"] == cid))

        fused.append({
            "source": orig["source_name"],
            "scope": orig["scope"],
            "section": orig["section"],
            "citation": f"[fonte: {orig['source_name']}#{orig['section']}]",
            "score": round(score, 6),
            "bm25_rank": bm25_rank_map.get(cid),
            "vector_rank": vector_rank_map.get(cid),
            "content": orig["content"],
        })

    # Ordena por score RRF desc
    fused.sort(key=lambda x: x["score"], reverse=True)
    top_results = fused[:top_k]

    conn.close()

    return {
        "query": query,
        "scope": scope,
        "total_chunks_searched": total_chunks,
        "results": top_results
    }


# ---------------------------------------------------------------------------
# Self-test CLI
# ---------------------------------------------------------------------------
def _run_rag_self_test() -> None:
    """Teste de regressão do RAG híbrido (sem LLM real)."""
    import shutil

    print("=== Teste de Regressão RAG Híbrido ===")

    with tempfile.TemporaryDirectory() as tmp:
        tmp_path = Path(tmp)
        test_db = tmp_path / "test_rag.sqlite"
        test_incidents = tmp_path / "incidents"
        test_work_orders = tmp_path / "work_orders"
        test_incidents.mkdir()
        test_work_orders.mkdir()

        # Diretórios de teste (knowledge real + temp mocks)
        test_dirs = {
            "docs": KNOWLEDGE_DIR,
            "incidents": test_incidents,
            "work_orders": test_work_orders,
        }

        # --- 1. Indexação inicial + idempotência ---
        print("\n[1/5] Indexação inicial + 2ª sync idempotente...")
        r1 = sync_index(test_db, test_dirs)
        print(f"  indexed={r1['indexed']}, skipped={r1['skipped']}, removed={r1['removed']}, total={r1['total_chunks']}")
        assert r1["indexed"] > 0, "Deveria indexar docs reais + mocks"

        r2 = sync_index(test_db, test_dirs)
        print(f"  2ª sync: indexed={r2['indexed']}, skipped={r2['skipped']}")
        assert r2["indexed"] == 0, "2ª sync deve ser idempotente (indexed=0)"
        assert r2["skipped"] > 0, "Deve pular arquivos inalterados"

        # --- 2. Cria mock incident .md ---
        mock_incident = test_incidents / "20261215_120000_test_loto.md"
        mock_incident.write_text("""
# Incident Report — test_loto

- **Asset:** `DCN-WS`
- **Incident ID:** incident-test-loto-001
- **Timestamp:** 2026-12-15 12:00:00
- **Deterministic Trigger:** Manual test

---

### Resumo
Teste de procedimento LOTO antes de manutenção no cilindro da Base.

### Decisão Operacional
WO criada para inspeção do cilindro.
""", encoding="utf-8")

        # --- 3. Cria mock work_order .json ---
        mock_wo = test_work_orders / "20261215_120000_WO-TEST123.json"
        mock_wo.write_text(json.dumps({
            "ticket_id": "WO-TEST123",
            "status": "OPEN",
            "created_at_utc": "2026-12-15T12:00:00+00:00",
            "dcn_id": "DCN-WS",
            "severity": "HIGH",
            "component": "WorkBase",
            "title": "Inspeção cilindro Base",
            "diagnosis_summary": "Verificar vedação do cilindro pneumático da Base.",
            "confidence": {"level": "HIGH", "rationale": "Isolado via actuator_timings"},
            "evidence": ["Base_Up: +70% drift", "Shield nominal"],
            "recommended_actions": ["Inspecionar vedação do cilindro Base", "Testar pressão pneumática"],
        }, ensure_ascii=False, indent=2), encoding="utf-8")

        # --- 4. Re-sync com novos arquivos ---
        r3 = sync_index(test_db, test_dirs)
        print(f"  Re-sync: indexed={r3['indexed']}, skipped={r3['skipped']}, total={r3['total_chunks']}")
        assert r3["indexed"] > 0, "Deve indexar novos mocks"

        # --- 5. Busca exata: tag técnica ---
        print("\n[2/5] Busca exata: 'Base_Up_Sensor T_Weld'...")
        res = search_knowledge_base("Base_Up_Sensor T_Weld", scope="docs", top_k=3, db_path=test_db, dirs=test_dirs)
        assert len(res["results"]) >= 1
        top_source = res["results"][0]["source"]
        assert "01_manual_dcn_ws" in top_source, f"Esperava 01_manual_dcn_ws no topo, got {top_source}"
        print(f"  Top 1: {res['results'][0]['citation']} (score={res['results'][0]['score']:.4f})")

        # --- 6. Busca semântica: português LOTO ---
        print("\n[3/5] Busca semântica PT: 'como fazer bloqueio de energia antes de mexer no cilindro pneumático?'...")
        res = search_knowledge_base(
            "como fazer bloqueio de energia antes de mexer no cilindro pneumático?",
            scope="docs", top_k=2, db_path=test_db, dirs=test_dirs
        )
        assert len(res["results"]) >= 1
        top_source = res["results"][0]["source"]
        assert "03_seguranca_loto_ot" in top_source, f"Esperava 03_seguranca_loto_ot no topo, got {top_source}"
        print(f"  Top 1: {res['results'][0]['citation']} (score={res['results'][0]['score']:.4f})")

        # --- 7. Busca política de alarmes ---
        print("\n[4/5] Busca política alarmes: 'histerese e off-delay anti-chattering'...")
        res = search_knowledge_base(
            "histerese e off-delay anti-chattering",
            scope="docs", top_k=2, db_path=test_db, dirs=test_dirs
        )
        assert len(res["results"]) >= 1
        top_source = res["results"][0]["source"]
        assert "04_alarmes_isa18_2" in top_source, f"Esperava 04_alarmes_isa18_2 no topo, got {top_source}"
        print(f"  Top 1: {res['results'][0]['citation']} (score={res['results'][0]['score']:.4f})")

        # --- 8. Scope filtering incidents ---
        print("\n[5/5] Scope filtering (incidents + work_orders)...")
        res_inc = search_knowledge_base("test_loto", scope="incidents", top_k=3, db_path=test_db, dirs=test_dirs)
        assert len(res_inc["results"]) >= 1
        assert res_inc["results"][0]["scope"] == "incidents"
        print(f"  Incidents: {len(res_inc['results'])} resultado(s) - {res_inc['results'][0]['citation']}")

        res_wo = search_knowledge_base("WO-TEST123", scope="work_orders", top_k=3, db_path=test_db, dirs=test_dirs)
        assert len(res_wo["results"]) >= 1
        assert res_wo["results"][0]["scope"] == "work_orders"
        print(f"  Work Orders: {len(res_wo['results'])} resultado(s) - {res_wo['results'][0]['citation']}")

        # --- 9. Deletion cleanup ---
        mock_incident.unlink()
        r4 = sync_index(test_db, test_dirs)
        assert r4["removed"] >= 1, "Deve remover chunks do incidente deletado"
        print(f"  Deletion cleanup: removed={r4['removed']}")

        res_inc2 = search_knowledge_base("test_loto", scope="incidents", top_k=3, db_path=test_db, dirs=test_dirs)
        assert len(res_inc2["results"]) == 0, "Incidente deletado não deve mais aparecer"
        print(f"  Verificação pós-delete: 0 resultados (OK)")

    print("\n=== Todos os 5 testes RAG PASS ===")


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------
if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="ACP Hybrid Agentic RAG (SQLite FTS5 + fastembed RRF)")
    parser.add_argument("--sync", action="store_true", help="Sincroniza índice incrementalmente")
    parser.add_argument("--search", type=str, help="Query de busca")
    parser.add_argument("--scope", type=str, default="all", choices=VALID_SCOPES, help="Escopo da busca")
    parser.add_argument("--top-k", type=int, default=DEFAULT_TOP_K, help="Número de resultados (1-10)")
    parser.add_argument("--test-rag", action="store_true", help="Executa self-test completo do RAG")
    args = parser.parse_args()

    if args.test_rag:
        _run_rag_self_test()
        raise SystemExit(0)

    if args.sync:
        stats = sync_index()
        print(f"Sync: {stats}")
        raise SystemExit(0)

    if args.search:
        res = search_knowledge_base(args.search, scope=args.scope, top_k=args.top_k)
        print(json.dumps(res, ensure_ascii=False, indent=2))
        raise SystemExit(0)

    parser.print_help()