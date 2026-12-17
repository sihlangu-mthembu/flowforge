"""A1: Unified multi-provider LLM layer with token, cost, and latency telemetry.

Supports:
  - ollama            (local, free — http://127.0.0.1:11434)
  - gemini            (Google Gemini REST API)
  - anthropic         (Anthropic Messages API)
  - openai            (OpenAI Chat Completions API)
  - azure_openai      (Azure OpenAI Chat Completions)
  - openai_compatible (Bedrock gateway, vLLM, Groq, OpenRouter, LM Studio, etc.)
"""

from __future__ import annotations

import time
from typing import Any

import httpx

# Approximate USD per 1M tokens (input, output) for local cost estimation. Ollama is $0.
_PRICING_PER_1M: dict[str, tuple[float, float]] = {
    "gemini-2.5-flash": (0.15, 0.60),
    "gemini-2.5-pro": (1.25, 10.00),
    "gemini-2.0-flash": (0.10, 0.40),
    "gpt-4o": (2.50, 10.00),
    "gpt-4o-mini": (0.15, 0.60),
    "claude-3-5-sonnet": (3.00, 15.00),
    "claude-3-7-sonnet": (3.00, 15.00),
    "claude-sonnet-4": (3.00, 15.00),
    "claude-3-5-haiku": (0.80, 4.00),
}


def estimate_cost_usd(provider: str, model: str, prompt_tokens: int, completion_tokens: int) -> float:
    if provider == "ollama":
        return 0.0
    m = (model or "").lower()
    for prefix, (in_rate, out_rate) in _PRICING_PER_1M.items():
        if prefix in m:
            return round((prompt_tokens * in_rate + completion_tokens * out_rate) / 1_000_000.0, 6)
    return 0.0


async def call_llm_unified(
    *,
    provider: str,
    model: str,
    user_prompt: str,
    system_prompt: str = "",
    api_key: str = "",
    base_url: str = "",
    timeout_s: float = 60.0,
) -> dict[str, Any]:
    """Execute one LLM request across any supported provider and return text + usage/cost/latency."""
    prov = (provider or "gemini").strip().lower()
    mdl = (model or "gemini-2.5-flash").strip()
    key = (api_key or "").strip()

    if prov != "ollama" and not key:
        raise ValueError(
            f"Provider '{prov}' requires an API key (use {{{{ $secret.KEY }}}} or switch provider to 'ollama' for free local models)."
        )

    t0 = time.perf_counter()
    prompt_tokens = 0
    completion_tokens = 0
    text = ""

    async with httpx.AsyncClient(timeout=timeout_s) as client:
        if prov == "ollama":
            root = (base_url or "http://127.0.0.1:11434").rstrip("/")
            msgs = []
            if system_prompt:
                msgs.append({"role": "system", "content": system_prompt})
            msgs.append({"role": "user", "content": user_prompt})
            resp = await client.post(
                f"{root}/api/chat",
                json={"model": mdl, "messages": msgs, "stream": False},
            )
            resp.raise_for_status()
            data = resp.json()
            text = ((data.get("message") or {}).get("content") or "").strip()
            prompt_tokens = int(data.get("prompt_eval_count") or 0)
            completion_tokens = int(data.get("eval_count") or 0)

        elif prov == "gemini":
            url = f"https://generativelanguage.googleapis.com/v1beta/models/{mdl}:generateContent"
            payload: dict[str, Any] = {"contents": [{"role": "user", "parts": [{"text": user_prompt}]}]}
            if system_prompt:
                payload["systemInstruction"] = {"parts": [{"text": system_prompt}]}
            resp = await client.post(url, headers={"x-goog-api-key": key}, json=payload)
            resp.raise_for_status()
            data = resp.json()
            text = data["candidates"][0]["content"]["parts"][0]["text"].strip()
            um = data.get("usageMetadata") or {}
            prompt_tokens = int(um.get("promptTokenCount") or 0)
            completion_tokens = int(um.get("candidatesTokenCount") or 0)

        elif prov == "anthropic":
            root = (base_url or "https://api.anthropic.com").rstrip("/")
            body: dict[str, Any] = {
                "model": mdl,
                "max_tokens": 2048,
                "messages": [{"role": "user", "content": user_prompt}],
            }
            if system_prompt:
                body["system"] = system_prompt
            resp = await client.post(
                f"{root}/v1/messages",
                headers={"x-api-key": key, "anthropic-version": "2023-06-01", "Content-Type": "application/json"},
                json=body,
            )
            resp.raise_for_status()
            data = resp.json()
            parts = [b.get("text", "") for b in (data.get("content") or []) if b.get("type") == "text"]
            text = "\n".join(parts).strip()
            um = data.get("usage") or {}
            prompt_tokens = int(um.get("input_tokens") or 0)
            completion_tokens = int(um.get("output_tokens") or 0)

        elif prov == "azure_openai":
            if not base_url:
                raise ValueError("Azure OpenAI requires base_url (e.g. https://<res>.openai.azure.com/openai/deployments/<dep>/chat/completions?api-version=2024-06-01)")
            msgs = []
            if system_prompt:
                msgs.append({"role": "system", "content": system_prompt})
            msgs.append({"role": "user", "content": user_prompt})
            resp = await client.post(base_url, headers={"api-key": key}, json={"messages": msgs})
            resp.raise_for_status()
            data = resp.json()
            text = data["choices"][0]["message"]["content"].strip()
            um = data.get("usage") or {}
            prompt_tokens = int(um.get("prompt_tokens") or 0)
            completion_tokens = int(um.get("completion_tokens") or 0)

        else:
            # openai / openai_compatible / bedrock_gateway
            root = (base_url or "https://api.openai.com/v1").rstrip("/")
            msgs = []
            if system_prompt:
                msgs.append({"role": "system", "content": system_prompt})
            msgs.append({"role": "user", "content": user_prompt})
            resp = await client.post(
                f"{root}/chat/completions",
                headers={"Authorization": f"Bearer {key}"},
                json={"model": mdl, "messages": msgs},
            )
            resp.raise_for_status()
            data = resp.json()
            text = data["choices"][0]["message"]["content"].strip()
            um = data.get("usage") or {}
            prompt_tokens = int(um.get("prompt_tokens") or 0)
            completion_tokens = int(um.get("completion_tokens") or 0)

    latency_ms = round((time.perf_counter() - t0) * 1000, 1)
    total_tokens = prompt_tokens + completion_tokens
    cost_usd = estimate_cost_usd(prov, mdl, prompt_tokens, completion_tokens)
    return {
        "text": text,
        "provider": prov,
        "model": mdl,
        "usage": {
            "provider": prov,
            "model": mdl,
            "prompt_tokens": prompt_tokens,
            "completion_tokens": completion_tokens,
            "total_tokens": total_tokens,
            "cost_usd": cost_usd,
            "latency_ms": latency_ms,
        },
    }
