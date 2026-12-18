"""U6: 30-question retrieval quality & citation verification benchmark gated in CI."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from flowforge.rag import embed_local_hash, hybrid_search, verify_citations

DEFAULT_FIXTURE = Path(__file__).resolve().parent.parent / "tests" / "fixtures" / "rag_eval_30q.json"


def run_retrieval_eval(
    fixture_path: Path | None = None,
    *,
    min_recall_at_5: float = 0.85,
    min_citation_pass: float = 1.0,
) -> dict[str, Any]:
    """Evaluate hybrid BM25+vector recall@5 and deterministic citation pass/reject rates over 30 questions."""
    path = Path(fixture_path) if fixture_path is not None else DEFAULT_FIXTURE
    doc = json.loads(path.read_text(encoding="utf-8"))
    corpus = doc["corpus"]
    questions = doc["questions"]

    indexed = []
    for c in corpus:
        indexed.append(
            {
                "chunk_id": c["chunk_id"],
                "doc_name": c.get("doc_name", "handbook.md"),
                "page": int(c.get("page", 1)),
                "heading": c.get("heading", ""),
                "text": c["text"],
                "vector": embed_local_hash(f"{c.get('heading', '')}\n{c['text']}"),
            }
        )

    recall_hits = 0
    citation_passes = 0
    hallucination_rejects = 0
    missed: list[dict[str, Any]] = []

    for q in questions:
        query = q["question"]
        expected_id = q["expected_chunk_id"]
        qvec = embed_local_hash(query)
        top5 = hybrid_search(indexed, query, qvec, top_k=5, alpha=0.5)
        top5_ids = [h["chunk_id"] for h in top5]

        if expected_id in top5_ids:
            recall_hits += 1
        else:
            missed.append({"id": q["id"], "question": query, "expected": expected_id, "got": top5_ids})

        # Grounded cited answer must pass verify_citations
        good_ans = f'Per policy [cite:{expected_id}], "{q["quote"]}"'
        ok_good, _ = verify_citations(good_ans, top5 if expected_id in top5_ids else [c for c in indexed if c["chunk_id"] == expected_id])
        if ok_good:
            citation_passes += 1

        # Hallucinated quote/ID must be rejected
        bad_ans = f'Per [cite:hallucinated_99], "Totally fabricated policy rule that does not exist anywhere."'
        ok_bad, _ = verify_citations(bad_ans, top5)
        if not ok_bad:
            hallucination_rejects += 1

    total = max(1, len(questions))
    recall_at_5 = round(recall_hits / total, 4)
    citation_pass_rate = round(citation_passes / total, 4)
    hallucination_rejection_rate = round(hallucination_rejects / total, 4)
    gate_passed = (
        recall_at_5 >= min_recall_at_5
        and citation_pass_rate >= min_citation_pass
        and hallucination_rejection_rate >= 1.0
    )
    return {
        "total_questions": len(questions),
        "recall_at_5": recall_at_5,
        "citation_pass_rate": citation_pass_rate,
        "hallucination_rejection_rate": hallucination_rejection_rate,
        "min_recall_at_5": min_recall_at_5,
        "min_citation_pass": min_citation_pass,
        "gate_passed": gate_passed,
        "missed": missed,
    }
