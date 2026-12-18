"""A5: Local RAG nodes — heading-aware chunking, SQLite vector store, BM25+vector hybrid retrieval & verified citations."""

from __future__ import annotations

import hashlib
import json
import math
import re
from collections import Counter
from typing import Any

import httpx

from flowforge.expressions import resolve_value
from flowforge.llm import call_llm_unified

_TOKEN_RE = re.compile(r"[a-z0-9]+")
_HEADING_RE = re.compile(r"^(#{1,6}\s+.+|[A-Z][A-Za-z0-9\s\-]{2,60}:)$")
_CITE_TAG_RE = re.compile(r"\[cite:([A-Za-z0-9_\-\.]+)\]")
_QUOTE_RE = re.compile(r'"([^"]{12,})"')

RAG_NODE_SPECS: list[dict[str, Any]] = [
    {
        "type": "rag_chunker",
        "label": "RAG Document Chunker",
        "category": "Actions",
        "color": "#a855f7",
        "icon": "✂",
        "inputs": ["main"],
        "outputs": ["main", "error"],
        "description": "Split document text or PDF pages by headings with overlap, preserving page numbers and headings.",
        "fields": [
            {"name": "text_field", "label": "Text field (or auto-uses `pages` list from Extract File)", "kind": "text", "default": "text"},
            {"name": "doc_name_field", "label": "Document name field", "kind": "text", "default": "file_name"},
            {"name": "chunk_size", "label": "Target chunk size (characters)", "kind": "number", "default": 600},
            {"name": "chunk_overlap", "label": "Chunk overlap (characters)", "kind": "number", "default": 100},
        ],
    },
    {
        "type": "rag_index",
        "label": "RAG Vector Store Index",
        "category": "Actions",
        "color": "#9333ea",
        "icon": "📚",
        "inputs": ["main"],
        "outputs": ["main", "error"],
        "description": "Embed chunks (local hash, Ollama, or sentence-transformers BGE) and index into FlowForge SQLite store.",
        "fields": [
            {"name": "collection", "label": "Collection name", "kind": "text", "default": "policies"},
            {"name": "embedding_provider", "label": "Embedding provider (auto uses BGE when installed, else local_hash with warning)", "kind": "select", "options": ["auto", "local_hash", "ollama", "sentence_transformers"], "default": "auto"},
            {"name": "embedding_model", "label": "Embedding model (for auto / ollama / sentence_transformers)", "kind": "text", "default": "BAAI/bge-small-en-v1.5"},
            {"name": "ollama_base_url", "label": "Ollama base URL (if provider=ollama)", "kind": "text", "default": "http://127.0.0.1:11434"},
            {"name": "clear_existing", "label": "Clear collection before indexing", "kind": "boolean", "default": False},
        ],
    },
    {
        "type": "rag_retrieve",
        "label": "RAG Hybrid Retriever",
        "category": "Actions",
        "color": "#7c3aed",
        "icon": "🔎",
        "inputs": ["main"],
        "outputs": ["main", "error"],
        "description": "Hybrid BM25 + dense vector cosine search over a local SQLite RAG collection.",
        "fields": [
            {"name": "collection", "label": "Collection name", "kind": "text", "default": "policies"},
            {"name": "query", "label": "Query (supports {{ $json.query }})", "kind": "text", "default": "{{ $json.query }}"},
            {"name": "top_k", "label": "Top K chunks", "kind": "number", "default": 4},
            {"name": "alpha", "label": "Vector weight alpha (0=BM25 only, 0.5=hybrid, 1=vector only)", "kind": "number", "default": 0.5},
            {"name": "embedding_provider", "label": "Embedding provider (auto uses BGE when installed)", "kind": "select", "options": ["auto", "local_hash", "ollama", "sentence_transformers"], "default": "auto"},
            {"name": "embedding_model", "label": "Embedding model", "kind": "text", "default": "BAAI/bge-small-en-v1.5"},
            {"name": "ollama_base_url", "label": "Ollama base URL", "kind": "text", "default": "http://127.0.0.1:11434"},
        ],
    },
    {
        "type": "rag_answer",
        "label": "RAG Answer (Cited + Checked)",
        "category": "Actions",
        "color": "#6d28d9",
        "icon": "📑",
        "inputs": ["main"],
        "outputs": ["auto", "review"],
        "description": "Answer from retrieved chunks with [cite:chunk_id] & verbatim quotes; verifies every citation in code and routes to auto or review.",
        "fields": [
            {"name": "provider", "label": "LLM Provider", "kind": "select", "options": ["ollama", "gemini", "anthropic", "openai", "azure_openai", "openai_compatible"], "default": "ollama"},
            {"name": "model", "label": "Model", "kind": "text", "default": "llama3.2"},
            {"name": "api_key", "label": "API Key (blank for Ollama)", "kind": "text", "default": ""},
            {"name": "base_url", "label": "Base URL (optional)", "kind": "text", "default": ""},
            {"name": "query", "label": "Question (supports {{ $json.query }})", "kind": "text", "default": "{{ $json.query }}"},
            {"name": "pre_generated_answer", "label": "Optional pre-generated answer (for deterministic offline citation checking)", "kind": "textarea", "default": ""},
        ],
    },
]

RAG_TYPES = {s["type"] for s in RAG_NODE_SPECS}

_ST_MODEL_CACHE: dict[str, Any] = {}


def _tokenize(text: str) -> list[str]:
    return _TOKEN_RE.findall((text or "").lower())


def _normalize_match(text: str) -> str:
    return re.sub(r"\s+", " ", re.sub(r"[^\w\s%.,-]", "", (text or "").lower())).strip()


def embed_local_hash(text: str, dim: int = 256) -> list[float]:
    """Deterministic zero-dependency L2-normalized feature-hashing vector (word + char trigrams)."""
    vec = [0.0] * dim
    tokens = _tokenize(text)
    features: list[str] = list(tokens)
    for tok in tokens:
        if len(tok) >= 4:
            for i in range(len(tok) - 2):
                features.append(f"c:{tok[i:i+3]}")
    for i in range(len(tokens) - 1):
        features.append(f"b:{tokens[i]}_{tokens[i+1]}")
    for feat in features:
        h = hashlib.blake2b(feat.encode("utf-8"), digest_size=8).digest()
        idx = int.from_bytes(h[:4], "little") % dim
        sign = 1.0 if (h[4] & 1) == 0 else -1.0
        vec[idx] += sign
    norm = math.sqrt(sum(v * v for v in vec)) or 1.0
    return [round(v / norm, 6) for v in vec]


def resolve_embedding_provider(requested: str = "auto") -> tuple[str, str | None]:
    """U6: Automatically select BGE (sentence-transformers) when installed; warn on local_hash fallback."""
    import importlib.util
    import os

    prov = (requested or "auto").strip().lower()
    if prov == "auto":
        offline_forced = os.getenv("FLOWFORGE_OFFLINE_EMBEDDINGS", "").strip() in ("1", "true", "yes")
        if not offline_forced and importlib.util.find_spec("sentence_transformers") is not None:
            return "sentence_transformers", None
        return (
            "local_hash",
            "sentence-transformers not installed; using local_hash fallback embeddings (install sentence-transformers for BAAI/bge-small-en-v1.5).",
        )
    if prov == "local_hash":
        return (
            "local_hash",
            "Using local_hash fallback embeddings (switch to auto / sentence_transformers for BAAI/bge-small-en-v1.5).",
        )
    return prov, None


async def embed_texts(
    texts: list[str],
    *,
    provider: str = "auto",
    model: str = "BAAI/bge-small-en-v1.5",
    ollama_base_url: str = "http://127.0.0.1:11434",
) -> list[list[float]]:
    prov, _ = resolve_embedding_provider(provider)
    if prov == "local_hash":
        return [embed_local_hash(t) for t in texts]
    if prov == "sentence_transformers":
        try:
            from sentence_transformers import SentenceTransformer  # type: ignore
        except ImportError as exc:
            raise ImportError(
                "sentence-transformers is not installed. Run `pip install sentence-transformers` or use embedding_provider='local_hash' / 'ollama'."
            ) from exc
        if model not in _ST_MODEL_CACHE:
            _ST_MODEL_CACHE[model] = SentenceTransformer(model)
        embs = _ST_MODEL_CACHE[model].encode(texts, normalize_embeddings=True)
        return [[float(x) for x in row] for row in embs]
    if prov == "ollama":
        root = (ollama_base_url or "http://127.0.0.1:11434").rstrip("/")
        out: list[list[float]] = []
        async with httpx.AsyncClient(timeout=30.0) as client:
            for t in texts:
                r = await client.post(f"{root}/api/embeddings", json={"model": model or "nomic-embed-text", "prompt": t})
                r.raise_for_status()
                vec = r.json().get("embedding") or []
                norm = math.sqrt(sum(v * v for v in vec)) or 1.0
                out.append([round(float(v) / norm, 6) for v in vec])
        return out
    raise ValueError(f"Unsupported embedding provider: {prov}")


def chunk_document(
    *,
    text: str = "",
    pages: list[str] | None = None,
    doc_name: str = "document",
    chunk_size: int = 600,
    chunk_overlap: int = 100,
) -> list[dict[str, Any]]:
    """Split text or PDF pages by headings with overlap, retaining page numbers & heading context."""
    csize = max(80, int(chunk_size or 600))
    overlap = max(0, min(int(chunk_overlap or 100), csize // 2))
    page_list = [(idx + 1, p) for idx, p in enumerate(pages)] if pages else [(1, text)]

    chunks: list[dict[str, Any]] = []
    cur_heading = "Introduction"
    seq = 0
    doc_slug = re.sub(r"[^a-z0-9]+", "_", (doc_name or "doc").lower()).strip("_")[:24] or "doc"

    for page_num, ptext in page_list:
        lines = (ptext or "").splitlines()
        sections: list[tuple[str, str]] = []
        buf: list[str] = []
        for ln in lines:
            stripped = ln.strip()
            if _HEADING_RE.match(stripped):
                if buf:
                    sections.append((cur_heading, "\n".join(buf).strip()))
                    buf = []
                cur_heading = stripped.lstrip("#").strip().rstrip(":")
            else:
                buf.append(ln)
        if buf:
            sections.append((cur_heading, "\n".join(buf).strip()))

        for heading, sec_text in sections:
            if not sec_text:
                continue
            start = 0
            while start < len(sec_text):
                end = min(len(sec_text), start + csize)
                piece = sec_text[start:end].strip()
                if piece:
                    seq += 1
                    chunks.append(
                        {
                            "chunk_id": f"{doc_slug}_p{page_num}_c{seq}",
                            "doc_name": doc_name,
                            "page": page_num,
                            "heading": heading,
                            "text": piece,
                        }
                    )
                if end >= len(sec_text):
                    break
                start = max(start + 1, end - overlap)
    return chunks


def _cosine(a: list[float], b: list[float]) -> float:
    if not a or not b or len(a) != len(b):
        return 0.0
    dot = sum(x * y for x, y in zip(a, b))
    na = math.sqrt(sum(x * x for x in a))
    nb = math.sqrt(sum(y * y for y in b))
    if na == 0.0 or nb == 0.0:
        return 0.0
    return dot / (na * nb)


def hybrid_search(
    chunks: list[dict[str, Any]],
    query: str,
    query_vec: list[float],
    *,
    top_k: int = 4,
    alpha: float = 0.5,
) -> list[dict[str, Any]]:
    """Rank chunks via BM25 + vector cosine similarity fusion."""
    if not chunks:
        return []
    q_tokens = _tokenize(query)
    doc_tokens = [_tokenize(f"{c.get('heading', '')} {c.get('text', '')}") for c in chunks]
    n_docs = len(chunks)
    avgdl = sum(len(dt) for dt in doc_tokens) / max(1, n_docs)

    # Document frequencies for BM25
    df: Counter[str] = Counter()
    for dt in doc_tokens:
        for tok in set(dt):
            df[tok] += 1

    k1, b = 1.5, 0.75
    bm25_raw: list[float] = []
    vec_raw: list[float] = []
    for dt, ch in zip(doc_tokens, chunks):
        tf = Counter(dt)
        dl = len(dt) or 1
        score_bm25 = 0.0
        for qt in q_tokens:
            if qt not in tf:
                continue
            idf = math.log((n_docs - df[qt] + 0.5) / (df[qt] + 0.5) + 1.0)
            score_bm25 += idf * (tf[qt] * (k1 + 1.0)) / (tf[qt] + k1 * (1.0 - b + b * dl / max(1.0, avgdl)))
        bm25_raw.append(score_bm25)
        vec_raw.append(max(0.0, _cosine(query_vec, ch.get("vector") or [])))

    max_bm = max(bm25_raw) if any(bm25_raw) else 1.0
    max_vc = max(vec_raw) if any(vec_raw) else 1.0
    w_vec = min(max(float(alpha), 0.0), 1.0)

    scored: list[dict[str, Any]] = []
    for ch, bm, vc in zip(chunks, bm25_raw, vec_raw):
        nbm = bm / max_bm if max_bm > 0 else 0.0
        nvc = vc / max_vc if max_vc > 0 else 0.0
        fused = w_vec * nvc + (1.0 - w_vec) * nbm
        scored.append(
            {
                "chunk_id": ch["chunk_id"],
                "doc_name": ch.get("doc_name", ""),
                "page": ch.get("page", 1),
                "heading": ch.get("heading", ""),
                "text": ch.get("text", ""),
                "score": round(fused, 4),
                "bm25_score": round(bm, 4),
                "vector_score": round(vc, 4),
            }
        )
    scored.sort(key=lambda r: r["score"], reverse=True)
    return scored[: max(1, int(top_k or 4))]


def verify_citations(answer: str, retrieved_chunks: list[dict[str, Any]]) -> tuple[bool, dict[str, Any]]:
    """A5 deterministic citation check: every cited ID and quoted passage must exist in retrieved chunks."""
    by_id = {str(c.get("chunk_id")): c for c in (retrieved_chunks or [])}
    cited_ids = _CITE_TAG_RE.findall(answer or "")
    quotes = _QUOTE_RE.findall(answer or "")
    errors: list[str] = []

    if not cited_ids and not quotes:
        errors.append("Answer contains no [cite:chunk_id] references or verbatim quotes.")

    for cid in cited_ids:
        if cid not in by_id:
            errors.append(f"Cited chunk '{cid}' does not exist in retrieved chunks.")

    norm_corpus = {cid: _normalize_match(c.get("text", "")) for cid, c in by_id.items()}
    verified_quotes: list[dict[str, Any]] = []
    for q in quotes:
        nq = _normalize_match(q)
        matched_in = [cid for cid, body in norm_corpus.items() if nq and nq in body]
        if not matched_in:
            errors.append(f"Quoted passage not found in retrieved context: \"{q[:80]}\"")
        else:
            verified_quotes.append({"quote": q, "matched_chunks": matched_in})

    return len(errors) == 0, {
        "citations_valid": len(errors) == 0,
        "cited_chunk_ids": list(dict.fromkeys(cited_ids)),
        "verified_quotes": verified_quotes,
        "citation_errors": errors,
    }


async def execute_rag_node(
    node: dict[str, Any],
    items: list[dict[str, Any]],
    node_outputs: dict[str, list[dict[str, Any]]],
    secrets_map: dict[str, str],
    *,
    store: Any = None,
    workflow: dict[str, Any] | None = None,
    execution_id: str = "",
) -> dict[str, list[dict[str, Any]]]:
    ntype = node["type"]
    cfg = node.get("config") or {}

    def _res(val: Any, item: dict[str, Any], idx: int = 0, field_name: str = "") -> Any:
        return resolve_value(
            val, item, node_outputs, secrets_map, items=items, run_index=idx, workflow=workflow, execution_id=execution_id, field_name=field_name
        )

    if ntype == "rag_chunker":
        tfield = str(cfg.get("text_field") or "text")
        dfield = str(cfg.get("doc_name_field") or "file_name")
        csize = int(cfg.get("chunk_size") or 600)
        overlap = int(cfg.get("chunk_overlap") or 100)
        out: list[dict[str, Any]] = []
        for it in items:
            dname = str(it.get(dfield) or it.get("doc_name") or "document")
            pages = it.get("pages") if isinstance(it.get("pages"), list) else None
            text = str(it.get(tfield) or "")
            out.extend(chunk_document(text=text, pages=pages, doc_name=dname, chunk_size=csize, chunk_overlap=overlap))
        return {"main": out}

    if ntype == "rag_index":
        if store is None:
            raise RuntimeError("RAG Vector Store Index requires a Store instance")
        collection = str(cfg.get("collection") or "policies").strip()
        req_prov = str(cfg.get("embedding_provider") or "auto")
        eff_prov, emb_warn = resolve_embedding_provider(req_prov)
        emb_model = str(cfg.get("embedding_model") or "BAAI/bge-small-en-v1.5")
        ollama_url = str(cfg.get("ollama_base_url") or "http://127.0.0.1:11434")
        if bool(cfg.get("clear_existing", False)):
            store.delete_rag_collection(collection)
        texts = [f"{it.get('heading', '')}\n{it.get('text', '')}".strip() for it in items]
        vecs = await embed_texts(texts, provider=eff_prov, model=emb_model, ollama_base_url=ollama_url)
        rows = []
        for it, vec in zip(items, vecs):
            rows.append({**it, "vector": vec})
        count = store.upsert_rag_chunks(collection, rows)
        out_rec: dict[str, Any] = {"collection": collection, "indexed_chunks": count, "embedding_provider": eff_prov}
        if emb_warn:
            out_rec["embedding_warning"] = emb_warn
        return {"main": [out_rec]}

    if ntype == "rag_retrieve":
        if store is None:
            raise RuntimeError("RAG Hybrid Retriever requires a Store instance")
        collection = str(cfg.get("collection") or "policies").strip()
        top_k = int(cfg.get("top_k") or 4)
        alpha = float(cfg.get("alpha") if cfg.get("alpha") is not None else 0.5)
        req_prov = str(cfg.get("embedding_provider") or "auto")
        eff_prov, emb_warn = resolve_embedding_provider(req_prov)
        emb_model = str(cfg.get("embedding_model") or "BAAI/bge-small-en-v1.5")
        ollama_url = str(cfg.get("ollama_base_url") or "http://127.0.0.1:11434")
        stored_chunks = store.list_rag_chunks(collection)
        out = []
        for idx, it in enumerate(items):
            q = str(_res(cfg.get("query", "{{ $json.query }}"), it, idx, "query")).strip()
            q_vec = (await embed_texts([q], provider=eff_prov, model=emb_model, ollama_base_url=ollama_url))[0]
            hits = hybrid_search(stored_chunks, q, q_vec, top_k=top_k, alpha=alpha)
            rec = {**it, "query": q, "collection": collection, "embedding_provider": eff_prov, "retrieved_chunks": hits, "retrieved_count": len(hits)}
            if emb_warn:
                rec["embedding_warning"] = emb_warn
            out.append(rec)
        return {"main": out}

    if ntype == "rag_answer":
        provider = str(cfg.get("provider") or "ollama")
        model = str(cfg.get("model") or "llama3.2").strip()
        base_url = str(cfg.get("base_url") or "")
        auto_out: list[dict[str, Any]] = []
        review_out: list[dict[str, Any]] = []
        for idx, it in enumerate(items):
            q = str(_res(cfg.get("query", "{{ $json.query }}"), it, idx, "query")).strip()
            retrieved = it.get("retrieved_chunks") or []
            pre_ans = str(_res(cfg.get("pre_generated_answer", ""), it, idx, "pre_generated_answer")).strip()
            usage = None
            if pre_ans:
                answer = pre_ans
            else:
                api_key = str(_res(cfg.get("api_key", ""), it, idx, "api_key")).strip()
                ctx_lines = [
                    f"[{c['chunk_id']} | p.{c.get('page', 1)} | {c.get('heading', '')}]\n{c.get('text', '')}"
                    for c in retrieved
                ]
                sys_p = (
                    "Answer the question ONLY using the provided context chunks. "
                    'Include [cite:<chunk_id>] tags and exact verbatim quotes in double quotes "..." for every claim.'
                )
                usr_p = f"Context:\n" + "\n\n".join(ctx_lines) + f"\n\nQuestion: {q}"
                res = await call_llm_unified(
                    provider=provider, model=model, user_prompt=usr_p, system_prompt=sys_p, api_key=api_key, base_url=base_url
                )
                answer = res["text"]
                usage = res["usage"]

            ok, details = verify_citations(answer, retrieved)
            rec = {**it, "query": q, "answer": answer, **details}
            if usage:
                rec["llm_usage"] = usage
            (auto_out if ok else review_out).append(rec)
        return {"auto": auto_out, "review": review_out}

    raise ValueError(f"Unknown RAG node type: {ntype}")
